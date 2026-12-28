//! KIP-932 share fetch (ADR 0026, step 2): `ShareFetch` (78) and
//! `ShareAcknowledge` (79) over `camus-share`, after Kafka 4.4.0's
//! `SharePartitionManager` and `KafkaApis` as recorded in
//! `docs/kafka-share-fetch-port.md` (section numbers below refer to it).
//!
//! A preview: served only with `CAMUS_SHARE_FETCH_PREVIEW=1`, and never
//! listed in `ApiVersions`. Share state is logged, in the WAL shard for a
//! `wal` topic and in the metadata group for an `r2` one, and never kept
//! unlogged.
//!
//! - A share-partition lives on the broker that leads its partition: the
//!   WAL shard leader for a `wal` topic, the metadata leader for an `r2`
//!   one, as `Metadata` reports.
//! - Lock timeouts are applied whenever a share-partition is touched, and on
//!   every pass of a waiting fetch, so no record a client can see is past
//!   its lock.
//! - One fetch at a time reads a share-partition, as with Kafka's fetch
//!   lock; another fetch skips it. Its state lock is never held across a
//!   log read, so acks and session ends do not wait for one.
//! - A share-partition outlives its sessions, so a group that reconnects
//!   carries on where it was. It is rebuilt when the partition's leader
//!   epoch moves, since another broker may have served the group meanwhile.
//! - Memory: at most [`MAX_SESSIONS`] sessions of at most
//!   [`MAX_SESSION_PARTITIONS`] partitions (24 bytes each, so 480 MB at the
//!   extreme), with group ids of at most [`MAX_GROUP_ID_BYTES`] and member
//!   ids of at most [`MAX_MEMBER_ID_CHARS`]; and at most
//!   [`MAX_SHARE_PARTITIONS`] share-partitions, each capped by
//!   `camus_share::max_runs`. At the cap, one whose group has no session
//!   here is evicted to make room.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use camus_metadata::group_config::{self, OffsetReset};
use camus_metadata::share_state;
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
    validate_acks, AckBatch, AckContext, AcquireMode, FetchContext, Limits, LogBatch, LoggedRange,
    SessionKey, Sessions, SharePartition, Update,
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
const UNKNOWN_SERVER_ERROR: i16 = -1;
const REQUEST_TIMED_OUT: i16 = 7;

/// `group.share.max.share.sessions`, Kafka's default.
pub(super) const MAX_SESSIONS: usize = 2000;
/// Partitions one session may hold; Kafka has no such cap.
pub(super) const MAX_SESSION_PARTITIONS: usize = 10_000;
/// Share-partitions this broker holds at once; Kafka has no such cap. Past
/// it, one whose group has no session here makes room; if none does, a new
/// one answers `LEADER_NOT_AVAILABLE`, which clients retry.
pub(super) const MAX_SHARE_PARTITIONS: usize = 1_000;
/// Kafka's member id limit (`KafkaApis.isMemberIdValid`).
pub(super) const MAX_MEMBER_ID_CHARS: usize = 36;
/// Group ids Camus keeps; Kafka has no such cap.
pub(super) const MAX_GROUP_ID_BYTES: usize = 255;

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
type Shared = Arc<Entry>;

/// One share-partition with its fetch lock and its log progress.
pub(super) struct Entry {
    state: tokio::sync::Mutex<SharePartition>,
    /// Held by the one fetch reading this share-partition.
    fetching: AtomicBool,
    /// The partition's leader epoch when this was built.
    epoch: i32,
    /// The WAL shard's Raft term when this was built, 0 for an `r2` topic.
    /// Under another term this may be stale, so it logs nothing and is
    /// rebuilt from the log.
    term: u64,
    /// The group name its state is logged under: the group, its incarnation
    /// and the partition's reset epoch (ADR 0026, step 3).
    log_group: String,
    /// Updates queued to the WAL so far, numbered from 1. Bumped under the
    /// state lock, in the order they were queued.
    queued: AtomicU64,
    /// Which queued updates committed, and the first that failed.
    logged: tokio::sync::watch::Sender<Progress>,
    /// The summary last published for describe: start, completed, high
    /// watermark.
    published: Mutex<Option<(i64, u64, i64)>>,
}

/// Which of a share-partition's queued updates are known committed.
#[derive(Debug, Default)]
pub(super) struct Progress {
    /// Every update up to this one committed.
    committed_through: u64,
    /// Committed updates past a gap, waiting for the ones before them. At
    /// most [`MAX_UPDATES_IN_FLIGHT`].
    ahead: BTreeSet<u64>,
    /// The first update that failed, and its code. Nothing at or past it
    /// counts as committed, and the share-partition is rebuilt.
    failed: Option<(u64, i16)>,
    /// Updates whose outcome, commit or failure, is known.
    resolved: u64,
    /// Being replaced: nothing more is logged from this state.
    retired: bool,
}

impl Progress {
    fn committed(&mut self, seq: u64) {
        if seq <= self.committed_through {
            return;
        }
        self.ahead.insert(seq);
        while self.ahead.remove(&(self.committed_through + 1)) {
            self.committed_through += 1;
        }
    }

    fn fail(&mut self, seq: u64, code: i16) {
        if self.failed.is_none_or(|(first, _)| seq < first) {
            self.failed = Some((seq, code));
        }
    }

    /// Whether every update up to `seq` committed: `Some(Ok)`, or one of
    /// them failed: `Some(Err)`. `None` while that is not known yet.
    fn outcome(&self, seq: u64) -> Option<Result<(), i16>> {
        if let Some((first, code)) = self.failed {
            if first <= seq {
                return Some(Err(code));
            }
        }
        (self.committed_through >= seq).then_some(Ok(()))
    }
}

/// How often share-partition owners publish summaries for describe.
pub(super) const SUMMARY_INTERVAL: Duration = Duration::from_secs(2);

/// Summary rows per metadata command.
const SUMMARY_BATCH: usize = 256;

/// Most updates a share-partition has queued and not seen committed. Past
/// it, new ones are refused with a retriable error until the WAL catches
/// up, so a shard without a quorum cannot pile up waiting tasks.
const MAX_UPDATES_IN_FLIGHT: u64 = 1024;

/// How long a rebuild waits for the state it replaces to settle, holding a
/// build lock, before it answers a retriable error and tries again later.
const RETIRE_WAIT: Duration = Duration::from_secs(2);

/// How long a reply waits for its update to commit before it answers
/// `REQUEST_TIMED_OUT`, as a produce does without a quorum.
const COMMIT_WAIT: Duration = Duration::from_secs(15);

impl Entry {
    fn new(state: SharePartition, epoch: i32, term: u64, log_group: String) -> Self {
        Self {
            state: tokio::sync::Mutex::new(state),
            fetching: AtomicBool::new(false),
            epoch,
            term,
            log_group,
            queued: AtomicU64::new(0),
            logged: tokio::sync::watch::Sender::new(Progress::default()),
            published: Mutex::new(None),
        }
    }

    /// A logged update failed, or this is being replaced: rebuild it from
    /// the log before using it, and log nothing more from it.
    fn failed(&self) -> bool {
        let progress = self.logged.borrow();
        progress.failed.is_some() || progress.retired
    }

    /// Every update queued from this state has a known outcome.
    fn settled(&self) -> bool {
        self.logged.borrow().resolved >= self.queued.load(Ordering::Acquire)
    }

    /// Stop logging from this state and wait until every update it queued
    /// has a known outcome. A rebuild reads the log only after this, so it
    /// sees every update this state logged (ADR 0026, "Logging").
    async fn retire(&self) -> Result<(), i16> {
        self.logged.send_modify(|progress| progress.retired = true);
        // A caller inside `share_log` holds the state lock until its update
        // is numbered; once this lock is ours, the count is final.
        drop(self.state.lock().await);
        let queued = self.queued.load(Ordering::Acquire);
        let mut progress = self.logged.subscribe();
        let settled = tokio::time::timeout(
            RETIRE_WAIT,
            progress.wait_for(|progress| progress.resolved >= queued),
        )
        .await
        .is_ok_and(|seen| seen.is_ok());
        if settled {
            Ok(())
        } else {
            Err(LEADER_NOT_AVAILABLE)
        }
    }

    /// Wait until every update up to `seq` has committed.
    async fn committed(&self, seq: u64) -> Result<(), i16> {
        let mut progress = self.logged.subscribe();
        let waited = tokio::time::timeout(
            COMMIT_WAIT,
            progress.wait_for(|progress| progress.outcome(seq).is_some()),
        )
        .await;
        match waited {
            Ok(Ok(seen)) => seen.outcome(seq).unwrap_or(Err(UNKNOWN_SERVER_ERROR)),
            Ok(Err(_)) => Err(UNKNOWN_SERVER_ERROR),
            Err(_) => Err(REQUEST_TIMED_OUT),
        }
    }
}

/// Share metrics (ADR 0026, step 2c): fixed counters and gauges, the
/// Prometheus form of Kafka's share meters. `docs/metrics.md` lists them.
pub mod metrics {
    use std::sync::atomic::AtomicU64;

    pub static FETCH_REQUESTS: AtomicU64 = AtomicU64::new(0);
    pub static FETCH_FAILED: AtomicU64 = AtomicU64::new(0);
    pub static ACK_REQUESTS: AtomicU64 = AtomicU64::new(0);
    pub static ACK_FAILED: AtomicU64 = AtomicU64::new(0);
    /// Acknowledged records by type: accept, release, reject, renew. GAP
    /// is left out, as in Kafka.
    pub static ACKS: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
    pub static ACQUIRED: AtomicU64 = AtomicU64::new(0);
    pub static LOCK_TIMEOUTS: AtomicU64 = AtomicU64::new(0);
    pub static PARTITIONS_REFUSED: AtomicU64 = AtomicU64::new(0);
    pub static PARTITIONS: AtomicU64 = AtomicU64::new(0);
    pub static SESSIONS: AtomicU64 = AtomicU64::new(0);
    /// Share-partitions logged on the WAL shards this broker leads, as the
    /// last sweep counted.
    pub static LOGGED: AtomicU64 = AtomicU64::new(0);
    /// Stale share-partitions the sweep removed from WAL shards.
    pub static SWEPT: AtomicU64 = AtomicU64::new(0);
}

/// Count acknowledged records by type, once their acks took effect: only
/// offsets the acks changed (`changed`), so skipped ones do not count.
/// A renew changes no logged state, so renews count as requested.
fn count_acks(acks: &[AckBatch], changed: &[camus_share::Change]) {
    let overlap = |first: i64, last: i64| -> u64 {
        changed
            .iter()
            .map(|change| {
                let low = first.max(change.first);
                let high = last.min(change.last);
                u64::try_from(high - low + 1).unwrap_or(0)
            })
            .sum()
    };
    for ack in acks {
        let segment = |first: i64, last: i64, ty: i8| {
            let records = if ty == 4 {
                u64::try_from(last - first + 1).unwrap_or(0)
            } else {
                overlap(first, last)
            };
            count_ack(ty, records);
        };
        match ack.types.as_slice() {
            [ty] => segment(ack.first, ack.last, *ty),
            types => {
                for (offset, ty) in (ack.first..=ack.last).zip(types) {
                    segment(offset, offset, *ty);
                }
            }
        }
    }
}

fn count_ack(ty: i8, records: u64) {
    if let Some(counter) = usize::try_from(ty - 1)
        .ok()
        .and_then(|index| metrics::ACKS.get(index))
    {
        counter.fetch_add(records, Ordering::Relaxed);
    }
}

/// Whether every metadata member applies `ShareDrop` and `ShareStale`, as
/// the capability gate last found: the sweep runs only then.
pub static SHARE_SWEEPS: AtomicBool = AtomicBool::new(false);

/// Keys offered to one drop or judgement.
const SWEEP_BATCH: usize = 1024;

/// How often the sweep runs: `CAMUS_SHARE_SWEEP_MS`, a minute by default.
pub(super) fn sweep_interval() -> Duration {
    let ms = std::env::var("CAMUS_SHARE_SWEEP_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(60_000);
    Duration::from_millis(ms)
}

/// Whether every metadata member applies `ShareUpdate`, as the capability
/// gate last found: until then `r2` share-partitions are refused.
pub static SHARE_META_LOG: AtomicBool = AtomicBool::new(false);

/// Where a share-partition's updates are logged (ADR 0026, step 2b).
enum LogTarget {
    /// A `wal` topic's WAL shard.
    Wal(Arc<camus_wal::Shard>),
    /// The metadata group, for an `r2` topic.
    Meta,
}

/// Resolves when a queued share update commits, or with its error code.
type Committing = std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), i16>> + Send>>;

/// The partition code for a failed share update.
fn write_code(err: &camus_wal::WriteError) -> i16 {
    match err {
        camus_wal::WriteError::NotLeader => NOT_LEADER_OR_FOLLOWER,
        _ => UNKNOWN_SERVER_ERROR,
    }
}

/// Releases a share-partition's fetch lock when dropped.
struct FetchLock<'a>(&'a AtomicBool);

impl Drop for FetchLock<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Share sessions and share-partitions on this broker.
pub(super) struct ShareState {
    sessions: Mutex<Sessions>,
    partitions: Mutex<HashMap<Key, Shared>>,
    /// Builds of one share-partition run one at a time, so a rebuild waits
    /// for the state it replaces and two never race. Striped, so the cost is
    /// fixed whatever the number of share-partitions.
    builds: [tokio::sync::Mutex<()>; BUILD_STRIPES],
}

/// Locks builds are spread over.
const BUILD_STRIPES: usize = 64;

impl ShareState {
    pub(super) fn new() -> Self {
        Self {
            sessions: Mutex::new(Sessions::new(MAX_SESSIONS, MAX_SESSION_PARTITIONS)),
            builds: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
            partitions: Mutex::new(HashMap::new()),
        }
    }

    fn build_lock(&self, key: &Key) -> &tokio::sync::Mutex<()> {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        let stripe = usize::try_from(hasher.finish() % BUILD_STRIPES as u64).unwrap_or(0);
        &self.builds[stripe]
    }

    fn get(&self, key: &Key) -> Option<Shared> {
        self.partitions.lock().ok()?.get(key).cloned()
    }

    fn drop_key(&self, key: &Key) {
        if let Ok(mut partitions) = self.partitions.lock() {
            partitions.remove(key);
            metrics::PARTITIONS.store(partitions.len() as u64, Ordering::Relaxed);
        }
    }

    fn count_sessions(&self) {
        if let Ok(sessions) = self.sessions.lock() {
            metrics::SESSIONS.store(sessions.len() as u64, Ordering::Relaxed);
        }
    }

    /// At the cap, drop one share-partition whose group has no session
    /// here, of any such group. Sessions are read without holding both
    /// locks at once.
    fn make_room(&self) {
        let groups: Vec<String> = match self.partitions.lock() {
            Ok(partitions) if partitions.len() >= MAX_SHARE_PARTITIONS => {
                let mut groups: Vec<String> =
                    partitions.keys().map(|(group, ..)| group.clone()).collect();
                groups.sort_unstable();
                groups.dedup();
                groups
            }
            _ => return,
        };
        let idle: HashSet<String> = match self.sessions.lock() {
            Ok(sessions) => groups
                .into_iter()
                .filter(|group| !sessions.has_group(group))
                .collect(),
            Err(_) => return,
        };
        if idle.is_empty() {
            return;
        }
        if let Ok(mut partitions) = self.partitions.lock() {
            // Evicted only if nothing holds its state and nothing it queued
            // is in flight, and retired first, so nothing more is logged
            // from it: a rebuild must see everything it logged.
            let evict = partitions
                .iter()
                .filter(|((group, ..), _)| idle.contains(group))
                .find_map(|(key, entry)| {
                    let _held = entry.state.try_lock().ok()?;
                    if !entry.settled() {
                        return None;
                    }
                    entry.logged.send_modify(|progress| progress.retired = true);
                    Some(key.clone())
                });
            if let Some(evict) = evict {
                partitions.remove(&evict);
                metrics::PARTITIONS.store(partitions.len() as u64, Ordering::Relaxed);
            }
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
    /// The log read failed, which ends a waiting fetch (section 5.3).
    read_failed: bool,
}

impl Fetched {
    fn empty(row: PartitionData) -> Self {
        Self {
            row,
            records: 0,
            read_failed: false,
        }
    }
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

/// The member id, if Kafka would take it (`KafkaApis.isMemberIdValid`:
/// set, at most 36 characters), and the group id within Camus' cap.
fn valid_ids(group: &str, member: Option<&StrBytes>) -> Option<String> {
    let member = member?.to_string();
    let fits = !member.is_empty()
        && member.chars().count() <= MAX_MEMBER_ID_CHARS
        && group.len() <= MAX_GROUP_ID_BYTES;
    fits.then_some(member)
}

/// The aborted ranges in a `read_committed` read: each abort marker, which
/// takes an aborted batch's last offset, and the hole before it, back to
/// the previous batch or the read's start. A hole that also spans compacted
/// offsets holds no records there, so archiving it loses nothing.
fn aborted_ranges(records: &Bytes, infos: &[batch::BatchInfo], from: i64) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    let mut cursor = 0usize;
    let mut previous: Option<i64> = None;
    for info in infos {
        let raw = records.get(cursor..).unwrap_or_default();
        if batch::is_control(raw) {
            let start = previous.map_or(from, |last| last + 1).max(from);
            if start < info.base_offset {
                out.push((start, info.base_offset - 1));
            }
        }
        previous = Some(info.last_offset);
        cursor += info.len;
    }
    out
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

    /// Which state of `group` a partition is on (ADR 0026, step 3): the log
    /// group name, from the group's incarnation and the partition's reset
    /// epoch, and the offset a reset asked the next state to start at.
    fn share_generation(
        &self,
        group: &str,
        topic: &Topic,
        partition: i32,
    ) -> Result<(String, Option<i64>), i16> {
        // No share group record, or one this broker has not applied yet: no
        // state is built, as Kafka initializes a share-partition only once
        // its group coordinator has. Clients retry.
        let read = |key: &str| self.node.read_local(key).map_err(|err| err.to_string());
        let incarnation = share_state::incarnation_of(&read, group)
            .map_err(|_| LEADER_NOT_AVAILABLE)?
            .ok_or(LEADER_NOT_AVAILABLE)?;
        // A reset row written for an earlier group of this name is ignored.
        let reset = self
            .node
            .read_local(&share_state::reset_key(group, &topic.id, partition))
            .map_err(|_| LEADER_NOT_AVAILABLE)?
            .and_then(|raw| serde_json::from_str::<share_state::ResetRow>(&raw).ok())
            .filter(|row| row.incarnation == incarnation)
            .unwrap_or_default();
        // A start of -1 is Kafka's "uninitialized": the reset policy.
        Ok((
            share_state::log_group(group, incarnation, reset.epoch),
            reset.start.filter(|start| *start >= 0),
        ))
    }

    /// `group`'s share-partition for a partition. When it is missing, or a
    /// logged update failed, it is rebuilt from the WAL's logged state, or
    /// created at the offset `share.auto.offset.reset` gives when nothing is
    /// logged (sections 3.6, 6.1).
    async fn share_partition(
        &self,
        group: &str,
        topic: &Topic,
        topic_id: Uuid,
        partition: i32,
        settings: &GroupShare,
    ) -> Result<Shared, i16> {
        let key: Key = (group.to_string(), topic_id, partition);
        let target = self.share_target(topic, partition)?;
        if let Some(found) = self.share.get(&key) {
            if self.share_current(&found, group, topic, partition) {
                return Ok(found);
            }
        }
        let _build = self.share.build_lock(&key).lock().await;
        if let Some(found) = self.share.get(&key) {
            if self.share_current(&found, group, topic, partition) {
                return Ok(found);
            }
            // The leader moved since, or a write failed: retire the old
            // state, let everything it queued resolve, then rebuild.
            found.retire().await?;
            self.share.drop_key(&key);
        }
        let epoch = self.partition_epoch(topic, partition);
        let term = self.target_term(&target);
        let (log_group, reset_start) = self.share_generation(group, topic, partition)?;
        let logged = self
            .target_state(&target, topic, &log_group, topic_id, partition)
            .await?;
        let state = match (logged, reset_start) {
            (Some(logged), _) => logged.restore(),
            // The first state after an offset alter starts where it said.
            (None, Some(start)) => SharePartition::new(start),
            (None, None) => {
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
                SharePartition::new(row.offset)
            }
        };
        self.share.make_room();
        let mut partitions = self
            .share
            .partitions
            .lock()
            .map_err(|_| LEADER_NOT_AVAILABLE)?;
        if partitions.len() >= MAX_SHARE_PARTITIONS && !partitions.contains_key(&key) {
            metrics::PARTITIONS_REFUSED.fetch_add(1, Ordering::Relaxed);
            return Err(LEADER_NOT_AVAILABLE);
        }
        let created: Shared = Arc::new(Entry::new(state, epoch, term, log_group));
        partitions.insert(key, Arc::clone(&created));
        metrics::PARTITIONS.store(partitions.len() as u64, Ordering::Relaxed);
        Ok(created)
    }

    /// Where this partition's share updates are logged: its WAL shard for
    /// a `wal` topic, the metadata group for an `r2` one. Until that log
    /// takes share updates, just after a restart or while a member is on an
    /// older release, the partition is refused with a retriable error:
    /// share state is never kept unlogged.
    fn share_target(&self, topic: &Topic, partition: i32) -> Result<LogTarget, i16> {
        if topic.durability != "wal" {
            return if SHARE_META_LOG.load(Ordering::Acquire) {
                Ok(LogTarget::Meta)
            } else {
                Err(LEADER_NOT_AVAILABLE)
            };
        }
        match self.wal_of(topic, partition) {
            Some(shard) if shard.share_logging() => Ok(LogTarget::Wal(shard)),
            Some(_) => Err(LEADER_NOT_AVAILABLE),
            None => Err(NOT_LEADER_OR_FOLLOWER),
        }
    }

    /// The log's current Raft term, which fences stale state.
    fn target_term(&self, target: &LogTarget) -> u64 {
        match target {
            LogTarget::Wal(shard) => shard.term(),
            LogTarget::Meta => self.node.raft.metrics().borrow().current_term,
        }
    }

    /// A share-partition's logged state, read once leadership is confirmed,
    /// so every committed update is in it.
    async fn target_state(
        &self,
        target: &LogTarget,
        topic: &Topic,
        group: &str,
        topic_id: Uuid,
        partition: i32,
    ) -> Result<Option<camus_share::Logged>, i16> {
        match target {
            LogTarget::Wal(shard) => shard
                .share_state(group, topic_id.as_bytes(), partition)
                .await
                .map_err(|err| write_code(&err)),
            LogTarget::Meta => {
                self.node
                    .linearizable()
                    .await
                    .map_err(|_| NOT_LEADER_OR_FOLLOWER)?;
                // A read error or a row that does not parse is an error, not
                // "nothing logged": that would restart the group at
                // share.auto.offset.reset and skip records.
                let raw = self
                    .node
                    .read_local(&share_state::key(&topic.id, partition, group))
                    .map_err(|_| LEADER_NOT_AVAILABLE)?;
                match raw {
                    None => Ok(None),
                    Some(raw) => share_state::parse(Some(&raw))
                        .map(Some)
                        .ok_or(UNKNOWN_SERVER_ERROR),
                }
            }
        }
    }

    /// Queue one update to the log, in call order, and return what resolves
    /// when it commits.
    #[allow(clippy::too_many_arguments)]
    async fn target_submit(
        &self,
        target: &LogTarget,
        topic: &Topic,
        group: &str,
        topic_id: Uuid,
        partition: i32,
        start: i64,
        ranges: Vec<LoggedRange>,
        term: u64,
    ) -> Result<Committing, i16> {
        match target {
            LogTarget::Wal(shard) => {
                let pending = shard
                    .submit_share(
                        group.to_string(),
                        *topic_id.as_bytes(),
                        partition,
                        start,
                        ranges,
                        term,
                    )
                    .await
                    .map_err(|err| write_code(&err))?;
                Ok(Box::pin(async move {
                    match pending.wait().await {
                        Ok(response) if response.error_code == 0 => Ok(()),
                        Ok(response) => Err(response.error_code),
                        Err(err) => Err(write_code(&err)),
                    }
                }))
            }
            LogTarget::Meta => {
                if !self.leader() {
                    return Err(NOT_LEADER_OR_FOLLOWER);
                }
                let committing = self
                    .node
                    .enqueue(camus_metadata::Command::ShareUpdate {
                        group: group.to_string(),
                        topic_id: topic.id.clone(),
                        partition,
                        start,
                        ranges,
                        term,
                    })
                    .await
                    .map_err(|_| NOT_LEADER_OR_FOLLOWER)?;
                Ok(Box::pin(async move {
                    match committing.await {
                        Ok(response) if response.error_code == 0 => Ok(()),
                        Ok(response) => Err(response.error_code),
                        Err(_) => Err(NOT_LEADER_OR_FOLLOWER),
                    }
                }))
            }
        }
    }

    /// Whether `entry` still describes the partition: built under its
    /// leader epoch, its log's term and the group's current state, with no
    /// failed update.
    fn share_current(&self, entry: &Entry, group: &str, topic: &Topic, partition: i32) -> bool {
        let term = match self.share_target(topic, partition) {
            Ok(target) => self.target_term(&target),
            Err(_) => return false,
        };
        let current = self
            .share_generation(group, topic, partition)
            .is_ok_and(|(log_group, _)| log_group == entry.log_group);
        entry.epoch == self.partition_epoch(topic, partition)
            && entry.term == term
            && current
            && !entry.failed()
    }

    /// Queue `update` to the WAL and apply it, while the caller holds the
    /// share-partition's state (ADR 0026, "Logging"). Returns the update's
    /// number to wait on, or `None` when nothing was logged. A failed queue
    /// leaves the state as it was, unless `keep` says to apply it anyway,
    /// as Kafka keeps a lock expiry whose write failed.
    #[allow(clippy::too_many_arguments)]
    async fn share_log(
        &self,
        entry: &Shared,
        state: &mut SharePartition,
        topic: &Topic,
        topic_id: Uuid,
        partition: i32,
        update: Update,
        keep: bool,
    ) -> Result<Option<u64>, i16> {
        if update.changes.is_empty() {
            // Nothing to log: a renew restarts locks only.
            return if state.apply(update) {
                Ok(None)
            } else {
                Err(UNKNOWN_SERVER_ERROR)
            };
        }
        let target = match self.share_target(topic, partition) {
            Ok(target) => target,
            Err(code) => {
                if keep {
                    state.apply(update);
                }
                return Err(code);
            }
        };
        // Retired or failed state may differ from the log: log nothing from
        // it. It is being, or will be, rebuilt.
        if entry.failed() {
            if keep {
                state.apply(update);
            }
            return Err(LEADER_NOT_AVAILABLE);
        }
        // Built under another term, this state may be stale: log nothing
        // from it, and rebuild it from the log.
        let stale = entry.term != self.target_term(&target);
        let in_flight = entry
            .queued
            .load(Ordering::Acquire)
            .saturating_sub(entry.logged.borrow().committed_through);
        if stale || in_flight >= MAX_UPDATES_IN_FLIGHT {
            if stale {
                entry
                    .logged
                    .send_modify(|progress| progress.fail(0, NOT_LEADER_OR_FOLLOWER));
            }
            if keep {
                state.apply(update);
            }
            return Err(if stale {
                NOT_LEADER_OR_FOLLOWER
            } else {
                LEADER_NOT_AVAILABLE
            });
        }
        let ranges: Vec<LoggedRange> = update.changes.iter().map(LoggedRange::from).collect();
        let queued = self
            .target_submit(
                &target,
                topic,
                &entry.log_group,
                topic_id,
                partition,
                update.start,
                ranges,
                entry.term,
            )
            .await;
        let committing = match queued {
            Ok(committing) => committing,
            Err(code) => {
                if keep {
                    state.apply(update);
                }
                return Err(code);
            }
        };
        let seq = entry.queued.fetch_add(1, Ordering::AcqRel) + 1;
        if !state.apply(update) {
            // The log has it and memory does not: rebuild from the log.
            entry
                .logged
                .send_modify(|progress| progress.fail(seq, UNKNOWN_SERVER_ERROR));
        }
        // Waited on in its own task, so a caller that goes away cannot leave
        // a fetch waiting on this update forever.
        let progress = Arc::clone(entry);
        tokio::spawn(async move {
            let outcome = committing.await;
            progress.logged.send_modify(|progress| {
                match outcome {
                    Ok(()) => progress.committed(seq),
                    Err(code) => progress.fail(seq, code),
                }
                progress.resolved += 1;
            });
        });
        Ok(Some(seq))
    }

    /// Lock timeouts due by now, logged and applied (section 3.8).
    async fn share_expire(
        &self,
        entry: &Shared,
        state: &mut SharePartition,
        topic: &Topic,
        topic_id: Uuid,
        partition: i32,
        settings: &GroupShare,
    ) {
        if let Some(expired) = state.expire(&settings.limits, Instant::now()) {
            let records: i64 = expired
                .changes
                .iter()
                .map(|change| change.last - change.first + 1)
                .sum();
            metrics::LOCK_TIMEOUTS
                .fetch_add(u64::try_from(records).unwrap_or(0), Ordering::Relaxed);
            // As in Kafka, an expiry whose write fails still stands here. If
            // the failure marks the share-partition, it is rebuilt from the
            // log, without the expiry.
            let _ = self
                .share_log(entry, state, topic, topic_id, partition, expired, true)
                .await;
        }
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
        // KafkaApis checks the batches before the topic (section 2.3).
        validate_acks(acks, max_type, is_renew_ack).map_err(|code| (code, None))?;
        let topic = self
            .share_topic(&topic_id, partition, caller)
            .map_err(|code| (code, None))?;
        if acks.is_empty() {
            return Ok(());
        }
        let key: Key = (group.to_string(), topic_id, partition);
        // Acks never create a share-partition, and one this broker does not
        // lead, or built under an older leader epoch, is not there: Kafka
        // answers UNKNOWN_TOPIC_OR_PARTITION (section 2.3).
        if !self.owns_share_partition(&topic, partition) {
            self.share.drop_key(&key);
            return Err((UNKNOWN_TOPIC_OR_PARTITION, None));
        }
        let shared = match self.share.get(&key) {
            Some(shared) if self.share_current(&shared, group, &topic, partition) => shared,
            _ => return Err((UNKNOWN_TOPIC_OR_PARTITION, None)),
        };
        let changed;
        let seq = {
            let mut state = shared.state.lock().await;
            self.share_expire(&shared, &mut state, &topic, topic_id, partition, settings)
                .await;
            let update = state
                .acknowledge(member, acks, &settings.limits, Instant::now())
                .map_err(|code| (code, None))?;
            changed = update.changes.clone();
            self.share_log(
                &shared, &mut state, &topic, topic_id, partition, update, false,
            )
            .await
            .map_err(|code| (code, None))?
        };
        // Answered once the acks are on a WAL majority (ADR 0005).
        if let Some(seq) = seq {
            shared.committed(seq).await.map_err(|code| (code, None))?;
        }
        count_acks(acks, &changed);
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
        may_exceed: bool,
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
            return Some(Fetched::empty(row));
        }
        let shared = match self
            .share_partition(group, topic, topic_id, partition, settings)
            .await
        {
            Ok(shared) => shared,
            Err(code) => {
                row.error_code = code;
                return Some(Fetched::empty(row));
            }
        };
        // Another fetch is reading this share-partition: skip it, as
        // Kafka's fetch lock does (section 5.3).
        if shared.fetching.swap(true, Ordering::AcqRel) {
            return None;
        }
        let _reading = FetchLock(&shared.fetching);
        let from = {
            let mut state = shared.state.lock().await;
            self.share_expire(&shared, &mut state, topic, topic_id, partition, settings)
                .await;
            if !state.can_acquire(&settings.limits) {
                return None;
            }
            state.next_fetch_offset()
        };
        let read = self
            .fetch_partition(
                Some(topic),
                partition,
                -1,
                from,
                max_bytes,
                settings.isolation,
                "",
                READ_VERSION,
            )
            .await;
        if read.error_code == OFFSET_OUT_OF_RANGE {
            // The log was trimmed past the start: move it, return nothing
            // this time (section 3.5).
            shared.state.lock().await.reset_start(read.log_start_offset);
            return Some(Fetched::empty(row));
        }
        if read.error_code != 0 {
            row.error_code = read.error_code;
            return Some(Fetched {
                row,
                records: 0,
                read_failed: true,
            });
        }
        let Some(records) = read.records.filter(|records| !records.is_empty()) else {
            return Some(Fetched::empty(row));
        };
        // Only the first partition with data may go past its share of
        // `max_bytes`, to return one whole batch (section 5.2).
        if !may_exceed && records.len() > usize::try_from(max_bytes).unwrap_or(0) {
            return Some(Fetched::empty(row));
        }
        let Ok(infos) = batch::inspect(&records, MAX_FRAME) else {
            row.error_code = CORRUPT_MESSAGE;
            return Some(Fetched {
                row,
                records: 0,
                read_failed: true,
            });
        };
        let batches: Vec<LogBatch> = infos
            .iter()
            .map(|info| LogBatch {
                base: info.base_offset,
                last: info.last_offset,
            })
            .collect();
        let mut state = shared.state.lock().await;
        // Retired or failed since this fetch found it: a rebuild may hand
        // these records out, so this state gives none.
        if shared.failed() {
            return Some(Fetched::empty(row));
        }
        let acquired = state.acquire(
            member,
            &batches,
            budget,
            mode,
            batch_size,
            &settings.limits,
            Instant::now(),
        );
        // A read_committed read puts an abort marker at an aborted batch's
        // last offset and leaves a hole before it: those offsets are
        // archived, in memory only, and not handed out (section 4.5).
        let acquired = if settings.isolation == 1 {
            let aborted = aborted_ranges(&records, &infos, from);
            state.archive_aborted(member, &aborted, acquired)
        } else {
            acquired
        };
        // Every update queued so far, which may have freed these records.
        let barrier = shared.queued.load(Ordering::Acquire);
        drop(state);
        let (Some(first), Some(last)) = (acquired.first(), acquired.last()) else {
            return Some(Fetched::empty(row));
        };
        // No record goes out before the release or expiry that freed it is
        // durable (ADR 0026, "Logging"). If that write failed, these stay
        // with the share-partition, which is rebuilt from the log.
        if barrier > 0 {
            if let Err(code) = shared.committed(barrier).await {
                row.error_code = code;
                return Some(Fetched::empty(row));
            }
        }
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
        metrics::ACQUIRED.fetch_add(count as u64, Ordering::Relaxed);
        Some(Fetched {
            row,
            records: count,
            read_failed: false,
        })
    }

    /// Return `member`'s records on `partitions` as its session ends
    /// (sections 1.6, 3.10), logged. The share-partitions stay, so the
    /// group carries on where it was.
    async fn share_release(&self, key: &SessionKey, partitions: Vec<camus_share::Partition>) {
        let settings = self.group_share(&key.group);
        for (topic_id, partition) in partitions {
            let Some(shared) = self.share.get(&(key.group.clone(), topic_id, partition)) else {
                continue;
            };
            let Some(topic) = self
                .topic_name_by_id(&topic_id)
                .and_then(|name| self.topic(&name))
            else {
                continue;
            };
            // Stale state, from before a leader change, must not overwrite
            // what another leader logged.
            if !self.share_current(&shared, &key.group, &topic, partition) {
                continue;
            }
            // Nobody waits for this: a failed write leaves the records
            // acquired until their locks run out, as in Kafka.
            let mut state = shared.state.lock().await;
            if let Some(update) = state.release_member(&key.member, &settings.limits) {
                let _ = self
                    .share_log(
                        &shared, &mut state, &topic, topic_id, partition, update, false,
                    )
                    .await;
            }
        }
    }

    /// Publish what changed in the share-partitions this broker holds, for
    /// `DescribeShareGroupOffsets` on the metadata leader (ADR 0026, step
    /// 3): at most [`SUMMARY_BATCH`] rows per metadata command.
    pub(super) async fn share_summaries(&self) {
        let entries: Vec<(Key, Shared)> = match self.share.partitions.lock() {
            Ok(partitions) => partitions
                .iter()
                .map(|(key, entry)| (key.clone(), Arc::clone(entry)))
                .collect(),
            Err(_) => return,
        };
        let mut rows = Vec::new();
        for ((group, topic_id, partition), entry) in entries {
            let Some(topic) = self
                .topic_name_by_id(&topic_id)
                .and_then(|name| self.topic(&name))
            else {
                continue;
            };
            // Stale state, after a leader change or a reset, must not
            // overwrite the current owner's summary.
            if !self.share_current(&entry, &group, &topic, partition) {
                continue;
            }
            let Ok(state) = entry.state.try_lock() else {
                continue;
            };
            let (start, completed) = (state.start(), state.completed());
            drop(state);
            let high_watermark = self
                .partition_state(&topic, partition)
                .map_or(0, |part| part.next_offset)
                .max(self.wal_end(&topic, partition));
            let summary = (start, completed, high_watermark);
            let unchanged = entry
                .published
                .lock()
                .is_ok_and(|published| *published == Some(summary));
            if unchanged {
                continue;
            }
            let Ok(value) = serde_json::to_string(&share_state::SummaryRow {
                log_group: entry.log_group.clone(),
                start,
                completed,
                high_watermark,
            }) else {
                continue;
            };
            let put = camus_metadata::Command::Put {
                key: share_state::summary_key(&group, &topic.id, partition),
                value,
            };
            rows.push((put, entry, summary));
        }
        while !rows.is_empty() {
            let batch: Vec<_> = rows.drain(..rows.len().min(SUMMARY_BATCH)).collect();
            let commands = batch.iter().map(|(put, ..)| put.clone()).collect();
            if self
                .meta_apply(camus_metadata::Command::Batch(commands))
                .await
                .is_ok()
            {
                for (_, entry, summary) in batch {
                    if let Ok(mut published) = entry.published.lock() {
                        *published = Some(summary);
                    }
                }
            }
        }
    }

    /// Remove share state that is stale (ADR 0026, step 3): rows whose
    /// topic is gone or whose group was created again or reset since. The
    /// metadata group judges every key at its point in the log, so a live
    /// row is never removed, and a stale one can never become live again.
    pub(super) async fn share_sweep(&self) {
        if !SHARE_SWEEPS.load(Ordering::Acquire) {
            return;
        }
        let read = |key: &str| self.node.read_local(key).map_err(|err| err.to_string());
        if self.leader() {
            // Paged, and only keys that look stale here are offered: the
            // apply judges each again at its point in the log.
            for prefix in ["share/", "share-summary/", "share-reset/"] {
                let end = format!("{prefix}\u{10ffff}");
                let mut from = prefix.to_string();
                loop {
                    let page = self
                        .node
                        .scan_range_local(&from, &end, SWEEP_BATCH)
                        .unwrap_or_default();
                    let full = page.len() == SWEEP_BATCH;
                    if let Some((last, _)) = page.last() {
                        from = format!("{last}\u{0}");
                    }
                    let keys: Vec<String> = page
                        .into_iter()
                        .map(|(key, _)| key)
                        .filter(|key| {
                            share_state::drop_stale(&read, std::slice::from_ref(key)).is_ok_and(
                                |outcome| {
                                    matches!(outcome, share_state::Outcome::Change { ref del, .. } if !del.is_empty())
                                },
                            )
                        })
                        .collect();
                    if !keys.is_empty() {
                        let _ = self
                            .node
                            .apply(camus_metadata::Command::ShareDrop { keys })
                            .await;
                    }
                    if !full {
                        break;
                    }
                }
            }
        }
        let mut rows = 0u64;
        for (_, shard) in self.wal.all() {
            if !shard.is_leader() {
                continue;
            }
            let keys = shard.share_keys();
            rows += keys.len() as u64;
            // Only keys that look stale on this replica are sent to be judged.
            let suspects: Vec<_> = keys
                .into_iter()
                .filter(|(_, topic_id, partition, log_group)| {
                    share_state::stale(
                        &read,
                        &Uuid::from_bytes(*topic_id).to_string(),
                        *partition,
                        log_group,
                    )
                    .unwrap_or(false)
                })
                .collect();
            for chunk in suspects.chunks(SWEEP_BATCH) {
                let candidates: Vec<(String, i32, String)> = chunk
                    .iter()
                    .map(|(_, topic_id, partition, log_group)| {
                        (
                            Uuid::from_bytes(*topic_id).to_string(),
                            *partition,
                            log_group.clone(),
                        )
                    })
                    .collect();
                let Ok(judged) = self
                    .meta_apply(camus_metadata::Command::ShareStale { keys: candidates })
                    .await
                else {
                    continue;
                };
                let positions: Vec<usize> = judged
                    .value
                    .and_then(|value| serde_json::from_str(&value).ok())
                    .unwrap_or_default();
                let stale: Vec<String> = positions
                    .iter()
                    .filter_map(|position| chunk.get(*position).map(|key| key.0.clone()))
                    .collect();
                if !stale.is_empty() && shard.drop_shares(stale.clone()).await.is_ok() {
                    rows = rows.saturating_sub(stale.len() as u64);
                    metrics::SWEPT.fetch_add(stale.len() as u64, Ordering::Relaxed);
                }
            }
        }
        metrics::LOGGED.store(rows, Ordering::Relaxed);
    }

    /// A connection closed: end the share session it opened last.
    pub(super) async fn share_disconnected(&self, connection: u64) {
        let ended = self
            .share
            .sessions
            .lock()
            .ok()
            .and_then(|mut sessions| sessions.disconnect(connection));
        if let Some((key, partitions, _)) = ended {
            self.share_release(&key, partitions).await;
            self.share.count_sessions();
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
        metrics::FETCH_REQUESTS.fetch_add(1, Ordering::Relaxed);
        let refuse = |code: i16| {
            metrics::FETCH_FAILED.fetch_add(1, Ordering::Relaxed);
            let mut response = ShareFetchResponse::default();
            response.error_code = code;
            frame_of(version, header.correlation_id, &response)
        };
        // KafkaApis' order: a null group, the group ACL, the member id, then
        // a renew-only fetch's fields (section 5.6).
        let Some(group) = request.group_id.as_ref().map(|id| id.0.to_string()) else {
            return refuse(INVALID_REQUEST);
        };
        if !self.allows(caller, auth::GROUP, &group, auth::READ) {
            return refuse(GROUP_AUTHORIZATION_FAILED);
        }
        let Some(member) = valid_ids(&group, request.member_id.as_ref()) else {
            return refuse(INVALID_REQUEST);
        };
        // A renew-only fetch fetches nothing (section 2.6).
        if request.is_renew_ack
            && (request.max_bytes != 0
                || request.min_bytes != 0
                || request.max_records != 0
                || request.max_wait_ms != 0)
        {
            return refuse(INVALID_REQUEST);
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
                // An epoch 0 refusal may have closed the old session.
                self.share.count_sessions();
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
            let mut read_failed = false;
            let mut valid = 0usize;
            let count = i32::try_from(to_fetch.len()).unwrap_or(i32::MAX).max(1);
            let share = max_bytes / count;
            for (index, (topic_id, partition)) in to_fetch.iter().enumerate() {
                let topic = match self.share_topic(topic_id, *partition, caller) {
                    Ok(topic) => topic,
                    Err(code) => {
                        let mut row = PartitionData::default();
                        row.partition_index = *partition;
                        row.error_code = code;
                        fetched.push(((*topic_id, *partition), row));
                        continue;
                    }
                };
                watching.add((topic.name.clone(), *partition));
                if budget == 0 {
                    continue;
                }
                // An even share each, the remainder to the first; with fewer
                // bytes than partitions, one byte to as many as there are
                // bytes (section 5.2).
                let index = i32::try_from(index).unwrap_or(i32::MAX);
                let bytes = if share == 0 {
                    i32::from(index < max_bytes)
                } else if index == 0 {
                    share + (max_bytes - share * count)
                } else {
                    share
                };
                if bytes == 0 {
                    continue;
                }
                let Some(result) = self
                    .share_fetch_partition(
                        &group,
                        &member,
                        &topic,
                        *topic_id,
                        *partition,
                        &settings,
                        budget,
                        bytes,
                        mode,
                        batch_size,
                        acquired_bytes == 0,
                    )
                    .await
                else {
                    valid += 1;
                    continue;
                };
                budget = budget.saturating_sub(result.records);
                acquired_bytes += result
                    .row
                    .records
                    .as_ref()
                    .map_or(0, |records| records.len());
                read_failed |= result.read_failed;
                if result.row.error_code == 0 {
                    valid += 1;
                }
                fetched.push(((*topic_id, *partition), result.row));
            }
            // Erroneous partitions do not end the wait, a failed log read
            // does, and so does having nothing valid to wait on
            // (sections 5.3, 5.4).
            let done = read_failed
                || acquired_bytes > 0
                || min_bytes == 0
                || valid == 0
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
            if let Some((partitions, _)) = ended {
                self.share_release(&key, partitions).await;
            }
        }
        self.share.count_sessions();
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
        metrics::ACK_REQUESTS.fetch_add(1, Ordering::Relaxed);
        let refuse = |code: i16| {
            metrics::ACK_FAILED.fetch_add(1, Ordering::Relaxed);
            let mut response = ShareAcknowledgeResponse::default();
            response.error_code = code;
            frame_of(version, header.correlation_id, &response)
        };
        let Some(group) = request.group_id.as_ref().map(|id| id.0.to_string()) else {
            return refuse(INVALID_REQUEST);
        };
        if !self.allows(caller, auth::GROUP, &group, auth::READ) {
            return refuse(GROUP_AUTHORIZATION_FAILED);
        }
        let Some(member) = valid_ids(&group, request.member_id.as_ref()) else {
            return refuse(INVALID_REQUEST);
        };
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
            if let Some((partitions, _)) = ended {
                self.share_release(&key, partitions).await;
            }
        }
        self.share.count_sessions();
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
    #[test]
    fn a_later_commit_never_hides_an_earlier_failure() {
        let mut progress = Progress::default();
        progress.committed(2);
        assert_eq!(progress.outcome(1), None, "1 is not known yet");
        assert_eq!(progress.outcome(2), None, "2 waits for 1");
        progress.fail(1, NOT_LEADER_OR_FOLLOWER);
        progress.committed(3);
        assert_eq!(progress.outcome(1), Some(Err(NOT_LEADER_OR_FOLLOWER)));
        assert_eq!(progress.outcome(3), Some(Err(NOT_LEADER_OR_FOLLOWER)));
        let mut progress = Progress::default();
        progress.committed(2);
        progress.committed(1);
        assert_eq!(progress.outcome(2), Some(Ok(())));
        assert!(progress.ahead.is_empty());
    }

    #[tokio::test]
    async fn a_retired_entry_waits_for_its_queued_updates() -> Result<(), i16> {
        let entry = Arc::new(Entry::new(SharePartition::new(0), 0, 1, "g".into()));
        entry.queued.store(2, Ordering::Release);
        entry.logged.send_modify(|progress| {
            progress.committed(1);
            progress.resolved = 1;
        });
        assert!(!entry.settled());
        let waiting = {
            let entry = Arc::clone(&entry);
            tokio::spawn(async move { entry.retire().await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(entry.failed(), "nothing more is logged from it");
        assert!(!waiting.is_finished(), "update 2 is still in flight");
        entry.logged.send_modify(|progress| {
            progress.committed(2);
            progress.resolved = 2;
        });
        waiting.await.map_err(|_| UNKNOWN_SERVER_ERROR)??;
        assert!(entry.settled());
        Ok(())
    }

    #[tokio::test]
    async fn eviction_retires_and_never_takes_held_or_unsettled_state() {
        let state = ShareState::new();
        let entry = |queued: u64| {
            let made = Arc::new(Entry::new(SharePartition::new(0), 0, 1, "g".into()));
            made.queued.store(queued, Ordering::Release);
            made
        };
        let held = entry(0);
        let unsettled = entry(1);
        let idle = entry(0);
        let guard = held.state.lock().await;
        if let Ok(mut partitions) = state.partitions.lock() {
            partitions.insert(("g".into(), Uuid::nil(), 0), Arc::clone(&held));
            partitions.insert(("g".into(), Uuid::nil(), 1), Arc::clone(&unsettled));
            partitions.insert(("g".into(), Uuid::nil(), 2), Arc::clone(&idle));
            for index in 3..MAX_SHARE_PARTITIONS {
                let busy = entry(1);
                partitions.insert(("busy".into(), Uuid::nil(), index as i32), busy);
            }
        }
        // No group has a session, so all are idle; only `idle` may go.
        state.make_room();
        drop(guard);
        assert!(state.get(&("g".into(), Uuid::nil(), 0)).is_some(), "held");
        assert!(
            state.get(&("g".into(), Uuid::nil(), 1)).is_some(),
            "in flight"
        );
        assert!(
            state.get(&("g".into(), Uuid::nil(), 2)).is_none(),
            "evicted"
        );
        assert!(idle.failed(), "retired, so nothing more is logged from it");
        assert!(!held.failed() && !unsettled.failed());
    }
}
