//! KIP-932 share fetch (ADR 0026, step 2): `ShareFetch` (78) and
//! `ShareAcknowledge` (79) over `camus-share`, after Kafka 4.4.0's
//! `SharePartitionManager` and `KafkaApis` as recorded in
//! `docs/kafka-share-fetch-port.md` (section numbers below refer to it).
//!
//! A preview: served only with `CAMUS_SHARE_FETCH_PREVIEW=1`, and never
//! listed in `ApiVersions`. Share state lives in memory until step 2b logs
//! it through the WAL, so a restart or leader change forgets acquisitions
//! and acks.
//!
//! - A share-partition lives on the broker that leads its partition: the
//!   WAL shard leader for a `wal` topic, the metadata leader for an `r2`
//!   one, as `Metadata` reports.
//! - Lock timeouts are applied whenever a share-partition is touched, and on
//!   every pass of a waiting fetch, so no record a client can see is past
//!   its lock.
//! - Memory: at most [`MAX_SESSIONS`] sessions of at most
//!   [`MAX_SESSION_PARTITIONS`] partitions, and at most
//!   [`MAX_SHARE_PARTITIONS`] share-partitions, each capped by
//!   `camus_share::max_runs`. A group's share-partitions are dropped when
//!   its last session here closes, or when this broker stops leading them.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use camus_metadata::group_config::{self, OffsetReset};
use camus_metadata::Topic;
use camus_protocol::batch;
use camus_protocol::messages::share_acknowledge_response::{
    LeaderIdAndEpoch as AckLeader, NodeEndpoint as AckEndpoint, PartitionData as AckPartition,
    ShareAcknowledgeTopicResponse,
};
use camus_protocol::messages::share_fetch_response::{
    AcquiredRecords, LeaderIdAndEpoch, NodeEndpoint, PartitionData, ShareFetchableTopicResponse,
};
use camus_protocol::messages::{
    BrokerId, RequestHeader, ShareAcknowledgeRequest, ShareAcknowledgeResponse, ShareFetchRequest,
    ShareFetchResponse,
};
use camus_protocol::protocol::{Decodable, StrBytes};
use camus_share::{
    validate_acks, AckBatch, AckContext, AcquireMode, FetchContext, Limits, LogBatch, SessionKey,
    Sessions, SharePartition,
};
use uuid::Uuid;

use super::{auth, frame_of, frame_of_shared, Caller, Kafka, Reply, Watching, MAX_FRAME};

const CORRUPT_MESSAGE: i16 = 2;
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const LEADER_NOT_AVAILABLE: i16 = 5;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;
const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
const GROUP_AUTHORIZATION_FAILED: i16 = 30;
const INVALID_REQUEST: i16 = 42;
const UNKNOWN_TOPIC_ID: i16 = 100;
const OFFSET_OUT_OF_RANGE: i16 = 1;

/// `group.share.max.share.sessions`, Kafka's default.
pub(super) const MAX_SESSIONS: usize = 2000;
/// Partitions one session may hold; Kafka has no such cap.
pub(super) const MAX_SESSION_PARTITIONS: usize = 10_000;
/// Share-partitions this broker holds at once; Kafka has no such cap. A new
/// one past it answers `LEADER_NOT_AVAILABLE`, which clients retry.
pub(super) const MAX_SHARE_PARTITIONS: usize = 1_000;

/// The fetch version `fetch_partition` reads as: past preferred read
/// replicas, which share fetch never uses (it passes no rack anyway).
const READ_VERSION: i16 = 17;

/// Whether the preview is on: `CAMUS_SHARE_FETCH_PREVIEW=1`.
pub(super) fn preview() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("CAMUS_SHARE_FETCH_PREVIEW").as_deref() == Ok("1"))
}

type Key = (String, Uuid, i32);
/// A partition's ack result: its code and, when this broker does not lead
/// it, `(leader id, leader epoch)`.
type AckOutcome = (camus_share::Partition, i16, Option<(i32, i32)>);
type Shared = Arc<tokio::sync::Mutex<SharePartition>>;

/// Share sessions and share-partitions on this broker.
pub(super) struct ShareState {
    sessions: Mutex<Sessions>,
    partitions: Mutex<HashMap<Key, Shared>>,
}

impl ShareState {
    pub(super) fn new() -> Self {
        Self {
            sessions: Mutex::new(Sessions::new(MAX_SESSIONS, MAX_SESSION_PARTITIONS)),
            partitions: Mutex::new(HashMap::new()),
        }
    }

    fn get(&self, key: &Key) -> Option<Shared> {
        self.partitions.lock().ok()?.get(key).cloned()
    }

    fn drop_key(&self, key: &Key) {
        if let Ok(mut partitions) = self.partitions.lock() {
            partitions.remove(key);
        }
    }

    fn drop_group(&self, group: &str) {
        if let Ok(mut partitions) = self.partitions.lock() {
            partitions.retain(|(owner, ..), _| owner != group);
        }
    }
}

/// A group's share settings (section 7.2).
struct GroupShare {
    limits: Limits,
    reset: OffsetReset,
    isolation: i8,
}

/// What one partition's fetch produced.
struct Fetched {
    row: PartitionData,
    records: usize,
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn lock_ms(limits: &Limits) -> i32 {
    i32::try_from(limits.lock.as_millis()).unwrap_or(i32::MAX)
}

/// The fetched bytes trimmed to the log batches spanning the acquired
/// offsets (section 4.4); a single batch is returned whole.
fn slice_records(
    records: &Bytes,
    infos: &[batch::BatchInfo],
    first: i64,
    last: i64,
) -> Option<Bytes> {
    if infos.len() <= 1 {
        return Some(records.clone());
    }
    let mut start = None;
    let mut end = 0usize;
    let mut cursor = 0usize;
    for info in infos {
        let next = cursor + info.len;
        if info.last_offset >= first && info.base_offset <= last {
            start.get_or_insert(cursor);
            end = next;
        }
        cursor = next;
    }
    let start = start?;
    records.get(start..end).map(|_| records.slice(start..end))
}

impl Kafka {
    fn group_share(&self, group: &str) -> GroupShare {
        let raw = self
            .node
            .read_local(&group_config::key(group))
            .ok()
            .flatten();
        let overrides = group_config::parse(raw.as_deref()).unwrap_or_default();
        let get = |name: &str| group_config::value(&overrides, name);
        let int = |name: &str| get(name).parse::<i64>().unwrap_or(0);
        GroupShare {
            limits: Limits {
                lock: Duration::from_millis(
                    u64::try_from(int("share.record.lock.duration.ms")).unwrap_or(30_000),
                ),
                delivery_limit: u16::try_from(int("share.delivery.count.limit")).unwrap_or(5),
                max_locks: usize::try_from(int("share.partition.max.record.locks")).unwrap_or(2000),
                renew_enabled: get("share.renew.acknowledge.enable") == "true",
            },
            reset: group_config::offset_reset(&get("share.auto.offset.reset"))
                .unwrap_or(OffsetReset::Latest),
            isolation: i8::from(get("share.isolation.level") == "read_committed"),
        }
    }

    /// Whether this broker holds `partition`'s share-partitions: it leads
    /// the partition, as `Metadata` reports.
    fn owns_share_partition(&self, topic: &Topic, partition: i32) -> bool {
        if topic.durability == "wal" {
            self.leads_wal(topic, partition)
        } else {
            self.leader()
        }
    }

    /// `(leader id, leader epoch)` for a `NOT_LEADER_OR_FOLLOWER` answer
    /// (section 5.5).
    fn share_leader(&self, topic: &Topic, partition: i32) -> (i32, i32) {
        let leader = if topic.durability == "wal" {
            self.shard_view(self.partition_shard(topic, partition))
                .leader
                .and_then(|id| i32::try_from(id).ok())
        } else {
            self.node
                .raft
                .metrics()
                .borrow()
                .current_leader
                .and_then(|id| i32::try_from(id).ok())
        };
        (leader.unwrap_or(-1), self.partition_epoch(topic, partition))
    }

    /// `(host, port, rack)` of broker `id`.
    fn share_endpoint(&self, id: i32) -> Option<(StrBytes, i32, Option<StrBytes>)> {
        self.broker_list()
            .into_iter()
            .find(|broker| broker.node_id.0 == id)
            .map(|broker| (broker.host, broker.port, broker.rack))
    }

    /// A topic id's stored topic, or the partition error (section 5.4).
    fn share_topic(&self, topic_id: &Uuid, partition: i32, caller: &Caller) -> Result<Topic, i16> {
        let Some(name) = self.topic_name_by_id(topic_id) else {
            return Err(UNKNOWN_TOPIC_ID);
        };
        if !self.allows(caller, auth::TOPIC, &name, auth::READ) {
            return Err(TOPIC_AUTHORIZATION_FAILED);
        }
        match self.topic(&name) {
            Some(topic) if partition >= 0 && partition < topic.partitions => Ok(topic),
            _ => Err(UNKNOWN_TOPIC_OR_PARTITION),
        }
    }

    /// `group`'s share-partition for a partition, created at the offset
    /// `share.auto.offset.reset` gives when missing (section 3.6).
    async fn share_partition(
        &self,
        group: &str,
        topic: &Topic,
        topic_id: Uuid,
        partition: i32,
        settings: &GroupShare,
    ) -> Result<Shared, i16> {
        let key: Key = (group.to_string(), topic_id, partition);
        if let Some(found) = self.share.get(&key) {
            return Ok(found);
        }
        let timestamp = match settings.reset {
            OffsetReset::Earliest => -2,
            OffsetReset::Latest => -1,
            OffsetReset::ByDuration(ms) => now_ms().saturating_sub(ms),
        };
        // Latest is the high watermark even for read_committed groups.
        let mut row = self
            .list_one(Some(topic), partition, -1, timestamp, 0)
            .await;
        if row.error_code == 0 && row.offset < 0 {
            row = self.list_one(Some(topic), partition, -1, -1, 0).await;
        }
        if row.error_code != 0 {
            return Err(row.error_code);
        }
        let mut partitions = self
            .share
            .partitions
            .lock()
            .map_err(|_| LEADER_NOT_AVAILABLE)?;
        if let Some(found) = partitions.get(&key) {
            return Ok(Arc::clone(found));
        }
        if partitions.len() >= MAX_SHARE_PARTITIONS {
            return Err(LEADER_NOT_AVAILABLE);
        }
        let created: Shared = Arc::new(tokio::sync::Mutex::new(SharePartition::new(row.offset)));
        partitions.insert(key, Arc::clone(&created));
        Ok(created)
    }

    /// Apply one partition's acknowledgements (sections 2.3–2.5). `Ok`
    /// carries nothing; the error is the partition's ack code.
    #[allow(clippy::too_many_arguments)]
    async fn share_acknowledge_partition(
        &self,
        group: &str,
        member: &str,
        topic_id: Uuid,
        partition: i32,
        acks: &[AckBatch],
        max_type: i8,
        is_renew_ack: bool,
        settings: &GroupShare,
        caller: &Caller,
    ) -> Result<(), (i16, Option<(i32, i32)>)> {
        let topic = self
            .share_topic(&topic_id, partition, caller)
            .map_err(|code| (code, None))?;
        if acks.is_empty() {
            return Ok(());
        }
        validate_acks(acks, max_type, is_renew_ack).map_err(|code| (code, None))?;
        if !self.owns_share_partition(&topic, partition) {
            self.share
                .drop_key(&(group.to_string(), topic_id, partition));
            return Err((
                NOT_LEADER_OR_FOLLOWER,
                Some(self.share_leader(&topic, partition)),
            ));
        }
        // Acks never create a share-partition.
        let Some(shared) = self.share.get(&(group.to_string(), topic_id, partition)) else {
            return Err((UNKNOWN_TOPIC_OR_PARTITION, None));
        };
        let mut state = shared.lock().await;
        let now = Instant::now();
        if let Some(expired) = state.expire(&settings.limits, now) {
            state.apply(expired);
        }
        let update = state
            .acknowledge(member, acks, &settings.limits, now)
            .map_err(|code| (code, None))?;
        state.apply(update);
        Ok(())
    }

    /// Acquire from one partition (sections 4, 5.4). `None` when the
    /// partition is skipped: at its in-flight cap.
    #[allow(clippy::too_many_arguments)]
    async fn share_fetch_partition(
        &self,
        group: &str,
        member: &str,
        topic: &Topic,
        topic_id: Uuid,
        partition: i32,
        settings: &GroupShare,
        budget: usize,
        max_bytes: i32,
        mode: AcquireMode,
        batch_size: usize,
    ) -> Option<Fetched> {
        let mut row = PartitionData::default();
        row.partition_index = partition;
        if !self.owns_share_partition(topic, partition) {
            self.share
                .drop_key(&(group.to_string(), topic_id, partition));
            let (leader_id, leader_epoch) = self.share_leader(topic, partition);
            row.error_code = NOT_LEADER_OR_FOLLOWER;
            row.current_leader = LeaderIdAndEpoch::default()
                .with_leader_id(leader_id)
                .with_leader_epoch(leader_epoch);
            return Some(Fetched { row, records: 0 });
        }
        let shared = match self
            .share_partition(group, topic, topic_id, partition, settings)
            .await
        {
            Ok(shared) => shared,
            Err(code) => {
                row.error_code = code;
                return Some(Fetched { row, records: 0 });
            }
        };
        let mut state = shared.lock().await;
        let now = Instant::now();
        if let Some(expired) = state.expire(&settings.limits, now) {
            state.apply(expired);
        }
        if !state.can_acquire(&settings.limits) {
            return None;
        }
        let read = self
            .fetch_partition(
                Some(topic),
                partition,
                -1,
                state.next_fetch_offset(),
                max_bytes,
                settings.isolation,
                "",
                READ_VERSION,
            )
            .await;
        if read.error_code == OFFSET_OUT_OF_RANGE {
            // The log was trimmed past the start: move it, return nothing
            // this time (section 3.5).
            state.reset_start(read.log_start_offset);
            return Some(Fetched { row, records: 0 });
        }
        if read.error_code != 0 {
            row.error_code = read.error_code;
            return Some(Fetched { row, records: 0 });
        }
        let Some(records) = read.records.filter(|records| !records.is_empty()) else {
            return Some(Fetched { row, records: 0 });
        };
        let Ok(infos) = batch::inspect(&records, MAX_FRAME) else {
            row.error_code = CORRUPT_MESSAGE;
            return Some(Fetched { row, records: 0 });
        };
        let batches: Vec<LogBatch> = infos
            .iter()
            .map(|info| LogBatch {
                base: info.base_offset,
                last: info.last_offset,
            })
            .collect();
        let acquired = state.acquire(
            member,
            &batches,
            budget,
            mode,
            batch_size,
            &settings.limits,
            Instant::now(),
        );
        let (Some(first), Some(last)) = (acquired.first(), acquired.last()) else {
            return Some(Fetched { row, records: 0 });
        };
        row.records = slice_records(&records, &infos, first.first, last.last);
        let count = acquired
            .iter()
            .map(|range| usize::try_from(range.last - range.first + 1).unwrap_or(0))
            .sum();
        row.acquired_records = acquired
            .iter()
            .map(|range| {
                AcquiredRecords::default()
                    .with_first_offset(range.first)
                    .with_last_offset(range.last)
                    .with_delivery_count(i16::try_from(range.delivery_count).unwrap_or(i16::MAX))
            })
            .collect();
        Some(Fetched {
            row,
            records: count,
        })
    }

    /// Return `member`'s records on `partitions` as its session ends, and
    /// drop the group's share-partitions when it was the group's last
    /// session here (sections 1.5, 1.6, 3.10).
    async fn share_release(
        &self,
        key: &SessionKey,
        partitions: Vec<camus_share::Partition>,
        group_empty: bool,
    ) {
        let settings = self.group_share(&key.group);
        for (topic_id, partition) in partitions {
            let Some(shared) = self.share.get(&(key.group.clone(), topic_id, partition)) else {
                continue;
            };
            let mut state = shared.lock().await;
            if let Some(update) = state.release_member(&key.member, &settings.limits) {
                state.apply(update);
            }
        }
        if group_empty {
            self.share.drop_group(&key.group);
        }
    }

    /// A connection closed: end the share session it opened last.
    pub(super) async fn share_disconnected(&self, connection: u64) {
        let ended = self
            .share
            .sessions
            .lock()
            .ok()
            .and_then(|mut sessions| sessions.disconnect(connection));
        if let Some((key, partitions, empty)) = ended {
            self.share_release(&key, partitions, empty).await;
        }
    }

    pub(super) async fn share_fetch(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
        connection: u64,
    ) -> Reply {
        let version = header.request_api_version;
        let Ok(request) = ShareFetchRequest::decode(buf, version) else {
            return Reply::Close;
        };
        let refuse = |code: i16| {
            let mut response = ShareFetchResponse::default();
            response.error_code = code;
            frame_of(version, header.correlation_id, &response)
        };
        let group = request
            .group_id
            .as_ref()
            .map(|id| id.0.to_string())
            .unwrap_or_default();
        let member = request
            .member_id
            .as_ref()
            .map(|id| id.to_string())
            .unwrap_or_default();
        if group.is_empty() || member.is_empty() {
            return refuse(INVALID_REQUEST);
        }
        // A renew-only fetch fetches nothing (section 2.6).
        if request.is_renew_ack
            && (request.max_bytes != 0
                || request.min_bytes != 0
                || request.max_records != 0
                || request.max_wait_ms != 0)
        {
            return refuse(INVALID_REQUEST);
        }
        if !self.allows(caller, auth::GROUP, &group, auth::READ) {
            return refuse(GROUP_AUTHORIZATION_FAILED);
        }
        let key = SessionKey {
            group: group.clone(),
            member: member.clone(),
        };
        let listed: Vec<camus_share::Partition> = request
            .topics
            .iter()
            .flat_map(|topic| {
                topic
                    .partitions
                    .iter()
                    .map(move |partition| (topic.topic_id, partition.partition_index))
            })
            .collect();
        let forgotten: Vec<camus_share::Partition> = request
            .forgotten_topics_data
            .iter()
            .flat_map(|topic| {
                topic
                    .partitions
                    .iter()
                    .map(move |partition| (topic.topic_id, *partition))
            })
            .collect();
        let has_acks = request.topics.iter().any(|topic| {
            topic
                .partitions
                .iter()
                .any(|partition| !partition.acknowledgement_batches.is_empty())
        });
        let epoch = request.share_session_epoch;
        let context = match self.share.sessions.lock() {
            Ok(mut sessions) => {
                sessions.fetch(&key, connection, epoch, &listed, &forgotten, has_acks)
            }
            Err(_) => Err(LEADER_NOT_AVAILABLE),
        };
        let context = match context {
            Ok(context) => context,
            Err(code) => {
                if code == camus_share::codes::SHARE_SESSION_LIMIT_REACHED {
                    // Kafka answers this after `max_wait_ms` (section 1.3).
                    let wait = u64::try_from(request.max_wait_ms.max(0)).unwrap_or(0);
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                }
                return refuse(code);
            }
        };
        let settings = self.group_share(&group);

        // Acknowledgements first; their results bypass the session filter
        // (section 2.7).
        let max_type = if version >= 2 { 4 } else { 3 };
        let mut acked: Vec<AckOutcome> = Vec::new();
        for topic in &request.topics {
            for partition in &topic.partitions {
                if partition.acknowledgement_batches.is_empty() {
                    continue;
                }
                let acks: Vec<AckBatch> = partition
                    .acknowledgement_batches
                    .iter()
                    .map(|ack| AckBatch {
                        first: ack.first_offset,
                        last: ack.last_offset,
                        types: ack.acknowledge_types.clone(),
                    })
                    .collect();
                let result = self
                    .share_acknowledge_partition(
                        &group,
                        &member,
                        topic.topic_id,
                        partition.partition_index,
                        &acks,
                        max_type,
                        request.is_renew_ack,
                        &settings,
                        caller,
                    )
                    .await;
                let (code, leader) = match result {
                    Ok(()) => (0, None),
                    Err((code, leader)) => (code, leader),
                };
                acked.push(((topic.topic_id, partition.partition_index), code, leader));
            }
        }

        let mut to_fetch = match &context {
            FetchContext::Full { partitions } | FetchContext::Incremental { partitions } => {
                partitions.clone()
            }
            FetchContext::Final => Vec::new(),
        };
        if request.is_renew_ack || request.max_records <= 0 || request.max_bytes <= 0 {
            to_fetch.clear();
        }
        // Round robin by session epoch: budgets are spent in this order
        // (section 5.1).
        if !to_fetch.is_empty() {
            let len = to_fetch.len();
            let turn = usize::try_from(epoch.max(0)).unwrap_or(0) % len;
            to_fetch.rotate_left(turn);
        }
        let mode = if request.share_acquire_mode == 1 {
            AcquireMode::RecordLimit
        } else {
            AcquireMode::BatchOptimized
        };
        let batch_size = usize::try_from(request.batch_size.max(0)).unwrap_or(0);
        let max_bytes = request.max_bytes.max(0);
        let min_bytes = request.min_bytes.max(0).min(max_bytes);
        let deadline = Instant::now()
            + Duration::from_millis(u64::try_from(request.max_wait_ms.max(0)).unwrap_or(0));

        let mut watching = Watching::new(self);
        let mut fetched: Vec<(camus_share::Partition, PartitionData)>;
        loop {
            fetched = Vec::new();
            let mut budget = usize::try_from(request.max_records.max(0)).unwrap_or(0);
            let mut acquired_bytes = 0usize;
            let mut failed = false;
            let share = if to_fetch.is_empty() {
                0
            } else {
                max_bytes / i32::try_from(to_fetch.len()).unwrap_or(i32::MAX).max(1)
            };
            for (index, (topic_id, partition)) in to_fetch.iter().enumerate() {
                let topic = match self.share_topic(topic_id, *partition, caller) {
                    Ok(topic) => topic,
                    Err(code) => {
                        let mut row = PartitionData::default();
                        row.partition_index = *partition;
                        row.error_code = code;
                        fetched.push(((*topic_id, *partition), row));
                        failed = true;
                        continue;
                    }
                };
                watching.add((topic.name.clone(), *partition));
                if budget == 0 {
                    continue;
                }
                // The remainder goes to the first partition (section 5.2).
                let bytes = if index == 0 {
                    share + (max_bytes - share * i32::try_from(to_fetch.len()).unwrap_or(1))
                } else {
                    share
                };
                let Some(result) = self
                    .share_fetch_partition(
                        &group,
                        &member,
                        &topic,
                        *topic_id,
                        *partition,
                        &settings,
                        budget,
                        bytes.max(1),
                        mode,
                        batch_size,
                    )
                    .await
                else {
                    continue;
                };
                budget = budget.saturating_sub(result.records);
                acquired_bytes += result
                    .row
                    .records
                    .as_ref()
                    .map_or(0, |records| records.len());
                failed |= result.row.error_code != 0;
                fetched.push(((*topic_id, *partition), result.row));
            }
            let done = failed
                || acquired_bytes > 0
                || min_bytes == 0
                || to_fetch.is_empty()
                || Instant::now() >= deadline;
            if done {
                break;
            }
            let wait = deadline
                .saturating_duration_since(Instant::now())
                .min(super::FETCH_RECHECK);
            tokio::select! {
                _ = watching.wake.notified() => {}
                _ = tokio::time::sleep(wait) => {}
            }
        }
        drop(watching);

        // Which fetched partitions the response carries (section 1.3).
        let sent: Option<HashSet<camus_share::Partition>> = match &context {
            FetchContext::Incremental { .. } => {
                let results: Vec<(camus_share::Partition, bool, bool)> = fetched
                    .iter()
                    .map(|(partition, row)| {
                        (
                            *partition,
                            row.records
                                .as_ref()
                                .is_some_and(|records| !records.is_empty()),
                            row.error_code != 0,
                        )
                    })
                    .collect();
                let kept = match self.share.sessions.lock() {
                    Ok(mut sessions) => sessions.respond(&key, epoch, &results),
                    Err(_) => Err(LEADER_NOT_AVAILABLE),
                };
                match kept {
                    Ok(kept) => Some(kept.into_iter().collect()),
                    Err(code) => return refuse(code),
                }
            }
            _ => None,
        };
        let mut rows: Vec<(camus_share::Partition, PartitionData)> = fetched
            .into_iter()
            .filter(|(partition, _)| sent.as_ref().is_none_or(|kept| kept.contains(partition)))
            .collect();
        let mut leaders: Vec<i32> = Vec::new();
        for (partition, code, leader) in acked {
            if let Some(leader) = leader {
                leaders.push(leader.0);
            }
            if let Some((_, row)) = rows.iter_mut().find(|(other, _)| *other == partition) {
                row.acknowledge_error_code = code;
                continue;
            }
            let mut row = PartitionData::default();
            row.partition_index = partition.1;
            row.acknowledge_error_code = code;
            if let Some((leader_id, leader_epoch)) = leader {
                row.current_leader = LeaderIdAndEpoch::default()
                    .with_leader_id(leader_id)
                    .with_leader_epoch(leader_epoch);
            }
            rows.push((partition, row));
        }

        let mut response = ShareFetchResponse::default();
        response.acquisition_lock_timeout_ms = lock_ms(&settings.limits);
        for (partition, row) in rows {
            if row.error_code == NOT_LEADER_OR_FOLLOWER {
                leaders.push(row.current_leader.leader_id);
            }
            match response
                .responses
                .iter_mut()
                .find(|topic| topic.topic_id == partition.0)
            {
                Some(topic) => topic.partitions.push(row),
                None => response.responses.push(
                    ShareFetchableTopicResponse::default()
                        .with_topic_id(partition.0)
                        .with_partitions(vec![row]),
                ),
            }
        }
        leaders.sort_unstable();
        leaders.dedup();
        for id in leaders.into_iter().filter(|id| *id >= 0) {
            if let Some((host, port, rack)) = self.share_endpoint(id) {
                response.node_endpoints.push(
                    NodeEndpoint::default()
                        .with_node_id(BrokerId(id))
                        .with_host(host)
                        .with_port(port)
                        .with_rack(rack),
                );
            }
        }

        if context == FetchContext::Final {
            let ended = self
                .share
                .sessions
                .lock()
                .ok()
                .and_then(|mut sessions| sessions.release(&key));
            if let Some((partitions, empty)) = ended {
                self.share_release(&key, partitions, empty).await;
            }
        }
        let shared: Vec<Bytes> = response
            .responses
            .iter()
            .flat_map(|topic| topic.partitions.iter())
            .filter_map(|row| row.records.clone())
            .filter(|records| !records.is_empty())
            .collect();
        frame_of_shared(version, header.correlation_id, &response, &shared)
    }

    pub(super) async fn share_acknowledge(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let version = header.request_api_version;
        let Ok(request) = ShareAcknowledgeRequest::decode(buf, version) else {
            return Reply::Close;
        };
        let refuse = |code: i16| {
            let mut response = ShareAcknowledgeResponse::default();
            response.error_code = code;
            frame_of(version, header.correlation_id, &response)
        };
        let group = request
            .group_id
            .as_ref()
            .map(|id| id.0.to_string())
            .unwrap_or_default();
        let member = request
            .member_id
            .as_ref()
            .map(|id| id.to_string())
            .unwrap_or_default();
        if group.is_empty() || member.is_empty() {
            return refuse(INVALID_REQUEST);
        }
        if !self.allows(caller, auth::GROUP, &group, auth::READ) {
            return refuse(GROUP_AUTHORIZATION_FAILED);
        }
        let key = SessionKey {
            group: group.clone(),
            member: member.clone(),
        };
        let context = match self.share.sessions.lock() {
            Ok(mut sessions) => sessions.acknowledge(&key, request.share_session_epoch),
            Err(_) => Err(LEADER_NOT_AVAILABLE),
        };
        let context = match context {
            Ok(context) => context,
            Err(code) => return refuse(code),
        };
        let settings = self.group_share(&group);
        let max_type = if version >= 2 { 4 } else { 3 };
        let mut response = ShareAcknowledgeResponse::default();
        if version >= 2 {
            response.acquisition_lock_timeout_ms = lock_ms(&settings.limits);
        }
        let mut leaders: Vec<i32> = Vec::new();
        for topic in &request.topics {
            let mut rows = Vec::new();
            for partition in &topic.partitions {
                let acks: Vec<AckBatch> = partition
                    .acknowledgement_batches
                    .iter()
                    .map(|ack| AckBatch {
                        first: ack.first_offset,
                        last: ack.last_offset,
                        types: ack.acknowledge_types.clone(),
                    })
                    .collect();
                let mut row = AckPartition::default();
                row.partition_index = partition.partition_index;
                if let Err((code, leader)) = self
                    .share_acknowledge_partition(
                        &group,
                        &member,
                        topic.topic_id,
                        partition.partition_index,
                        &acks,
                        max_type,
                        request.is_renew_ack,
                        &settings,
                        caller,
                    )
                    .await
                {
                    row.error_code = code;
                    if let Some((leader_id, leader_epoch)) = leader {
                        row.current_leader = AckLeader::default()
                            .with_leader_id(leader_id)
                            .with_leader_epoch(leader_epoch);
                        leaders.push(leader_id);
                    }
                }
                rows.push(row);
            }
            response.responses.push(
                ShareAcknowledgeTopicResponse::default()
                    .with_topic_id(topic.topic_id)
                    .with_partitions(rows),
            );
        }
        leaders.sort_unstable();
        leaders.dedup();
        for id in leaders.into_iter().filter(|id| *id >= 0) {
            if let Some((host, port, rack)) = self.share_endpoint(id) {
                response.node_endpoints.push(
                    AckEndpoint::default()
                        .with_node_id(BrokerId(id))
                        .with_host(host)
                        .with_port(port)
                        .with_rack(rack),
                );
            }
        }
        if context == AckContext::Final {
            let ended = self
                .share
                .sessions
                .lock()
                .ok()
                .and_then(|mut sessions| sessions.release(&key));
            if let Some((partitions, empty)) = ended {
                self.share_release(&key, partitions, empty).await;
            }
        }
        frame_of(version, header.correlation_id, &response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_are_trimmed_to_the_acquired_batches() {
        let records = Bytes::from_static(b"aaaabbbbcccc");
        let info = |base_offset: i64, last_offset: i64| batch::BatchInfo {
            len: 4,
            base_offset,
            last_offset,
            records: 1,
            base_timestamp: 0,
            max_timestamp: 0,
            transactional: false,
        };
        let infos = [info(0, 4), info(5, 9), info(10, 14)];
        assert_eq!(
            slice_records(&records, &infos, 6, 9),
            Some(Bytes::from_static(b"bbbb"))
        );
        assert_eq!(
            slice_records(&records, &infos, 3, 11),
            Some(Bytes::from_static(b"aaaabbbbcccc"))
        );
        assert_eq!(
            slice_records(&records, &infos[..1], 2, 3),
            Some(Bytes::from_static(b"aaaabbbbcccc")),
            "a single batch is returned whole"
        );
    }
}
