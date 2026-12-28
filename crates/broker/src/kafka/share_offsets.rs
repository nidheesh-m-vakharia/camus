//! KIP-932 share group offsets (ADR 0026, step 3):
//! `DescribeShareGroupOffsets` (90), `AlterShareGroupOffsets` (91) and
//! `DeleteShareGroupOffsets` (92), on the metadata leader, after Kafka
//! 4.4.0's `KafkaApis` and group coordinator for order and error codes.
//!
//! - Describe reads the summary rows share-partition owners publish every
//!   few seconds, so it can lag the live state by that much. Kafka's own
//!   persisted start lags by one write.
//! - Alter and delete write a reset row per partition. It bumps the
//!   partition's reset epoch, and with it the name its state is logged
//!   under. The owner then sees its state as stale, retires it, and starts
//!   fresh at the altered offset, or at `share.auto.offset.reset` after a
//!   delete. That matches Kafka's fresh start, with no inter-broker call.

use bytes::Bytes;
use camus_metadata::share_state::{self, ResetRow, SummaryRow};
use camus_metadata::{Command, Topic};
use camus_protocol::messages::alter_share_group_offsets_response::{
    AlterShareGroupOffsetsResponsePartition, AlterShareGroupOffsetsResponseTopic,
};
use camus_protocol::messages::delete_share_group_offsets_response::DeleteShareGroupOffsetsResponseTopic;
use camus_protocol::messages::describe_share_group_offsets_response::{
    DescribeShareGroupOffsetsResponseGroup, DescribeShareGroupOffsetsResponsePartition,
    DescribeShareGroupOffsetsResponseTopic,
};
use camus_protocol::messages::{
    AlterShareGroupOffsetsRequest, AlterShareGroupOffsetsResponse, DeleteShareGroupOffsetsRequest,
    DeleteShareGroupOffsetsResponse, DescribeShareGroupOffsetsRequest,
    DescribeShareGroupOffsetsResponse, RequestHeader, TopicName,
};
use camus_protocol::protocol::{Decodable, StrBytes};
use uuid::Uuid;

use super::{auth, frame_of, Caller, Kafka, Reply};

const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const INVALID_GROUP_ID: i16 = 24;
const NON_EMPTY_GROUP: i16 = 68;
const GROUP_ID_NOT_FOUND: i16 = 69;
/// Kafka's message for `UNKNOWN_TOPIC_OR_PARTITION`.
const UNKNOWN_TOPIC_MESSAGE: &str = "This server does not host this topic-partition.";

fn text(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_string())
}

fn topic_uuid(topic: &Topic) -> Uuid {
    Uuid::parse_str(&topic.id).unwrap_or_else(|_| Uuid::nil())
}

/// One partition's described offset: start and lag, or `-1`s.
struct Described {
    start: i64,
    lag: i64,
}

impl Kafka {
    /// A share group's incarnation as stored, or `None` without a share
    /// group record.
    fn share_incarnation(&self, group: &str) -> Option<u64> {
        let read = |key: &str| self.node.read_local(key).map_err(|err| err.to_string());
        share_state::incarnation_of(&read, group).ok().flatten()
    }

    /// A partition's reset row for this incarnation of `group`, if any.
    fn share_reset(
        &self,
        group: &str,
        topic: &Topic,
        partition: i32,
        incarnation: u64,
    ) -> Option<ResetRow> {
        self.node
            .read_local(&share_state::reset_key(group, &topic.id, partition))
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str::<ResetRow>(&raw).ok())
            .filter(|row| row.incarnation == incarnation)
    }

    /// A partition's summary row, if it describes the group's current state.
    fn share_summary(
        &self,
        group: &str,
        topic: &Topic,
        partition: i32,
        log_group: &str,
    ) -> Option<SummaryRow> {
        self.node
            .read_local(&share_state::summary_key(group, &topic.id, partition))
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str::<SummaryRow>(&raw).ok())
            .filter(|row| row.log_group == log_group)
    }

    /// What describe reports for one partition: Kafka's `-1`s when the
    /// group has no state there, else the start and
    /// `high watermark - start - completed`.
    fn share_described(&self, group: &str, topic: &Topic, partition: i32) -> Described {
        let Some(incarnation) = self.share_incarnation(group) else {
            return Described { start: -1, lag: -1 };
        };
        let reset = self.share_reset(group, topic, partition, incarnation);
        let log_group =
            share_state::log_group(group, incarnation, reset.map_or(0, |row| row.epoch));
        if let Some(row) = self.share_summary(group, topic, partition, &log_group) {
            let lag =
                row.high_watermark - row.start - i64::try_from(row.completed).unwrap_or(i64::MAX);
            return Described {
                start: row.start,
                lag: if lag < 0 { -1 } else { lag },
            };
        }
        match reset.and_then(|row| row.start) {
            // Altered, and not fetched since: the altered start.
            Some(start) => {
                // The sealed end, or this broker's WAL end when it holds the
                // shard; a lag past either is not known yet.
                let high_watermark = self
                    .partition_state(topic, partition)
                    .map_or(0, |part| part.next_offset)
                    .max(self.wal_end(topic, partition));
                let lag = high_watermark - start;
                Described {
                    start,
                    lag: if lag < 0 { -1 } else { lag },
                }
            }
            None => Described { start: -1, lag: -1 },
        }
    }

    pub(super) async fn describe_share_group_offsets(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let version = header.request_api_version;
        let Ok(request) = DescribeShareGroupOffsetsRequest::decode(buf, version) else {
            return Reply::Close;
        };
        let mut response = DescribeShareGroupOffsetsResponse::default();
        for wanted in &request.groups {
            let group = wanted.group_id.0.to_string();
            let mut out = DescribeShareGroupOffsetsResponseGroup::default()
                .with_group_id(wanted.group_id.clone());
            if !self.allows(caller, auth::GROUP, &group, auth::DESCRIBE) {
                out.error_code = auth::GROUP_FAILED;
                response.groups.push(out);
                continue;
            }
            if let Err(code) = self.coordinating().await {
                out.error_code = code;
                response.groups.push(out);
                continue;
            }
            // Every topic and partition the group has state on, or the ones
            // asked for.
            let topics: Vec<(String, Option<Vec<i32>>)> = match &wanted.topics {
                Some(topics) => topics
                    .iter()
                    .map(|topic| {
                        (
                            topic.topic_name.0.to_string(),
                            Some(topic.partitions.clone()),
                        )
                    })
                    .collect(),
                None => self.share_group_topics(&group),
            };
            for (name, partitions) in topics {
                let mut row = DescribeShareGroupOffsetsResponseTopic::default()
                    .with_topic_name(TopicName(text(&name)));
                let listed = wanted.topics.is_some();
                if !self.allows(caller, auth::TOPIC, &name, auth::DESCRIBE) {
                    if !listed {
                        continue;
                    }
                    for partition in partitions.unwrap_or_default() {
                        row.partitions.push(
                            DescribeShareGroupOffsetsResponsePartition::default()
                                .with_partition_index(partition)
                                .with_start_offset(-1)
                                .with_leader_epoch(-1)
                                .with_lag(-1)
                                .with_error_code(auth::TOPIC_FAILED)
                                .with_error_message(Some(text("Topic authorization failed."))),
                        );
                    }
                    response_topic(&mut out, row);
                    continue;
                }
                let Some(topic) = self.topic(&name) else {
                    for partition in partitions.unwrap_or_default() {
                        row.partitions.push(
                            DescribeShareGroupOffsetsResponsePartition::default()
                                .with_partition_index(partition)
                                .with_start_offset(-1)
                                .with_lag(-1),
                        );
                    }
                    response_topic(&mut out, row);
                    continue;
                };
                row.topic_id = topic_uuid(&topic);
                let indexes = partitions.unwrap_or_else(|| {
                    (0..topic.partitions)
                        .filter(|partition| {
                            self.share_described(&group, &topic, *partition).start >= 0
                        })
                        .collect()
                });
                if !listed && indexes.is_empty() {
                    continue;
                }
                for partition in indexes {
                    let described = if partition >= 0 && partition < topic.partitions {
                        self.share_described(&group, &topic, partition)
                    } else {
                        Described { start: -1, lag: -1 }
                    };
                    row.partitions.push(
                        DescribeShareGroupOffsetsResponsePartition::default()
                            .with_partition_index(partition)
                            .with_start_offset(described.start)
                            .with_leader_epoch(if described.start >= 0 {
                                self.partition_epoch(&topic, partition)
                            } else {
                                0
                            })
                            .with_lag(described.lag),
                    );
                }
                response_topic(&mut out, row);
            }
            response.groups.push(out);
        }
        frame_of(version, header.correlation_id, &response)
    }

    /// The topics `group` has share state on, from its summary and reset
    /// rows, by name.
    fn share_group_topics(&self, group: &str) -> Vec<(String, Option<Vec<i32>>)> {
        let mut ids: Vec<String> = Vec::new();
        for prefix in share_state::group_prefixes(group) {
            for (key, _) in self.node.scan_local(&prefix).unwrap_or_default() {
                let Some(id) = key
                    .strip_prefix(&prefix)
                    .and_then(|rest| rest.split('/').next())
                else {
                    continue;
                };
                if !ids.iter().any(|known| known == id) {
                    ids.push(id.to_string());
                }
            }
        }
        ids.into_iter()
            .filter_map(|id| Uuid::parse_str(&id).ok())
            .filter_map(|id| self.topic_name_by_id(&id))
            .map(|name| (name, None))
            .collect()
    }

    pub(super) async fn alter_share_group_offsets(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let version = header.request_api_version;
        let Ok(request) = AlterShareGroupOffsetsRequest::decode(buf, version) else {
            return Reply::Close;
        };
        let refuse = |code: i16, message: Option<String>| {
            let mut response = AlterShareGroupOffsetsResponse::default();
            response.error_code = code;
            response.error_message = message.map(StrBytes::from_string);
            frame_of(version, header.correlation_id, &response)
        };
        let group = request.group_id.0.to_string();
        // Kafka's order: the group ACL (READ), then the coordinator, which
        // checks it is active before the group id.
        if !self.allows(caller, auth::GROUP, &group, auth::READ) {
            return refuse(auth::GROUP_FAILED, None);
        }
        if let Err(code) = self.coordinating().await {
            return refuse(code, None);
        }
        if group.is_empty() {
            return refuse(INVALID_GROUP_ID, None);
        }
        if !super::SHARE_SWEEPS.load(std::sync::atomic::Ordering::Acquire) {
            return refuse(COORDINATOR_NOT_AVAILABLE, None);
        }
        // Topics are checked first, as KafkaApis does, and only valid
        // partitions go on to the group.
        let mut response = AlterShareGroupOffsetsResponse::default();
        let mut entries: Vec<(String, i32, Option<i64>)> = Vec::new();
        for wanted in &request.topics {
            let name = wanted.topic_name.0.to_string();
            let mut row = AlterShareGroupOffsetsResponseTopic::default()
                .with_topic_name(wanted.topic_name.clone());
            let refused = |code: i16, message: &str| {
                wanted
                    .partitions
                    .iter()
                    .map(|partition| {
                        AlterShareGroupOffsetsResponsePartition::default()
                            .with_partition_index(partition.partition_index)
                            .with_error_code(code)
                            .with_error_message(Some(text(message)))
                    })
                    .collect()
            };
            if !self.allows(caller, auth::TOPIC, &name, auth::READ) {
                row.partitions = refused(auth::TOPIC_FAILED, "Topic authorization failed.");
                response.responses.push(row);
                continue;
            }
            let Some(topic) = self.topic(&name) else {
                row.partitions = refused(UNKNOWN_TOPIC_OR_PARTITION, UNKNOWN_TOPIC_MESSAGE);
                response.responses.push(row);
                continue;
            };
            row.topic_id = topic_uuid(&topic);
            for partition in &wanted.partitions {
                let index = partition.partition_index;
                let mut result =
                    AlterShareGroupOffsetsResponsePartition::default().with_partition_index(index);
                if index < 0 || index >= topic.partitions {
                    result.error_code = UNKNOWN_TOPIC_OR_PARTITION;
                    result.error_message = Some(text(UNKNOWN_TOPIC_MESSAGE));
                } else {
                    // Kafka does not check the start offset either; -1 means
                    // the reset policy.
                    entries.push((topic.id.clone(), index, Some(partition.start_offset)));
                }
                row.partitions.push(result);
            }
            response.responses.push(row);
        }
        if entries.is_empty() {
            return frame_of(version, header.correlation_id, &response);
        }
        // Gets or creates the group, as Kafka does.
        let incarnation = match self.share_offsets_target(&group, true).await {
            Ok(incarnation) => incarnation,
            Err((code, message)) => return refuse(code, message),
        };
        let command = Command::ShareReset {
            group,
            incarnation,
            entries,
        };
        match self.node.apply(command).await {
            Ok(applied) if applied.error_code == 0 => {
                frame_of(version, header.correlation_id, &response)
            }
            _ => refuse(COORDINATOR_NOT_AVAILABLE, None),
        }
    }

    /// The group the offset APIs act on: its incarnation, once it is an
    /// empty share group. With `create`, a missing group is created.
    async fn share_offsets_target(
        &self,
        group: &str,
        create: bool,
    ) -> Result<u64, (i16, Option<String>)> {
        match self.coordinator.share_offsets_group(group, create).await {
            Ok((_, members)) if members > 0 => Err((
                NON_EMPTY_GROUP,
                Some(format!("Group {group} is not empty.")),
            )),
            Ok((incarnation, _)) => Ok(incarnation),
            Err(GROUP_ID_NOT_FOUND) => {
                let message = if self
                    .coordinator
                    .list()
                    .iter()
                    .any(|listed| listed.id == group)
                {
                    format!("Group {group} is not a share group.")
                } else {
                    format!("Group {group} not found.")
                };
                Err((GROUP_ID_NOT_FOUND, Some(message)))
            }
            Err(code) => Err((code, None)),
        }
    }

    pub(super) async fn delete_share_group_offsets(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let version = header.request_api_version;
        let Ok(request) = DeleteShareGroupOffsetsRequest::decode(buf, version) else {
            return Reply::Close;
        };
        let refuse = |code: i16, message: Option<String>| {
            let mut response = DeleteShareGroupOffsetsResponse::default();
            response.error_code = code;
            response.error_message = message.map(StrBytes::from_string);
            frame_of(version, header.correlation_id, &response)
        };
        let group = request.group_id.0.to_string();
        if !self.allows(caller, auth::GROUP, &group, auth::DELETE) {
            return refuse(auth::GROUP_FAILED, None);
        }
        if let Err(code) = self.coordinating().await {
            return refuse(code, None);
        }
        if group.is_empty() {
            return refuse(INVALID_GROUP_ID, None);
        }
        if !super::SHARE_SWEEPS.load(std::sync::atomic::Ordering::Acquire) {
            return refuse(COORDINATOR_NOT_AVAILABLE, None);
        }
        let incarnation = match self.share_offsets_target(&group, false).await {
            Ok(incarnation) => incarnation,
            Err((code, message)) => return refuse(code, message),
        };
        let mut response = DeleteShareGroupOffsetsResponse::default();
        let mut entries: Vec<(String, i32, Option<i64>)> = Vec::new();
        for wanted in &request.topics {
            let name = wanted.topic_name.0.to_string();
            let mut row = DeleteShareGroupOffsetsResponseTopic::default()
                .with_topic_name(wanted.topic_name.clone());
            if !self.allows(caller, auth::TOPIC, &name, auth::READ) {
                row.error_code = auth::TOPIC_FAILED;
                row.error_message = Some(text("Topic authorization failed."));
                response.responses.push(row);
                continue;
            }
            let Some(topic) = self.topic(&name) else {
                row.error_code = UNKNOWN_TOPIC_OR_PARTITION;
                row.error_message = Some(text(UNKNOWN_TOPIC_MESSAGE));
                response.responses.push(row);
                continue;
            };
            row.topic_id = topic_uuid(&topic);
            let has_state = (0..topic.partitions)
                .any(|partition| self.share_described(&group, &topic, partition).start >= 0);
            if !has_state {
                row.error_code = UNKNOWN_TOPIC_OR_PARTITION;
                row.error_message = Some(text("There is no offset information to delete."));
                response.responses.push(row);
                continue;
            }
            entries
                .extend((0..topic.partitions).map(|partition| (topic.id.clone(), partition, None)));
            response.responses.push(row);
        }
        if entries.is_empty() {
            return frame_of(version, header.correlation_id, &response);
        }
        let command = Command::ShareReset {
            group,
            incarnation,
            entries,
        };
        match self.node.apply(command).await {
            Ok(applied) if applied.error_code == 0 => {
                frame_of(version, header.correlation_id, &response)
            }
            _ => refuse(COORDINATOR_NOT_AVAILABLE, None),
        }
    }
}

fn response_topic(
    out: &mut DescribeShareGroupOffsetsResponseGroup,
    row: DescribeShareGroupOffsetsResponseTopic,
) {
    out.topics.push(row);
}
