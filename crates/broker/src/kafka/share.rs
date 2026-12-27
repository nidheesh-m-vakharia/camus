//! KIP-932 share groups (ADR 0026): `ShareGroupHeartbeat` (76) and
//! `ShareGroupDescribe` (77), on the metadata leader's coordinator, after
//! Kafka 4.4.0's `KafkaApis` for authorization and errors.

use std::time::Instant;

use bytes::Bytes;
use camus_coordinator::ShareHeartbeat;
use camus_protocol::messages::share_group_describe_response::{
    Assignment as DescribedAssignment, DescribedGroup, Member, TopicPartitions as DescribedTopic,
};
use camus_protocol::messages::share_group_heartbeat_response::{Assignment, TopicPartitions};
use camus_protocol::messages::{
    RequestHeader, ShareGroupDescribeRequest, ShareGroupDescribeResponse,
    ShareGroupHeartbeatRequest, ShareGroupHeartbeatResponse,
};
use camus_protocol::protocol::{Decodable, StrBytes};
use uuid::Uuid;

use super::{auth, frame_of, topic_name, Caller, Kafka, Reply};

const GROUP_ID_NOT_FOUND: i16 = 69;
/// Kafka's answer while the coordinator cannot serve the group yet; clients
/// retry it.
const COORDINATOR_NOT_AVAILABLE: i16 = 15;

/// Whether every metadata member serves share groups, as the capability
/// gate last found. A coordinator on an older release would load a share
/// group's record as a classic group, so none is served until then.
pub static SHARE_GROUPS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn text(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_string())
}

impl Kafka {
    pub(super) async fn share_group_heartbeat(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = ShareGroupHeartbeatRequest::decode(buf, header.request_api_version)
        else {
            return Reply::Close;
        };
        let heartbeat = ShareHeartbeat {
            group: request.group_id.0.to_string(),
            member_id: request.member_id.to_string(),
            member_epoch: request.member_epoch,
            rack_id: request.rack_id.map(|id| id.to_string()),
            subscribed_topics: request
                .subscribed_topic_names
                .map(|names| names.iter().map(|name| name.0.to_string()).collect()),
            client_id: header
                .client_id
                .as_ref()
                .map(|id| id.to_string())
                .unwrap_or_default(),
            client_host: format!("/{}", caller.host),
            session_timeout_ms: None,
            heartbeat_interval_ms: None,
        };
        let mut heartbeat = heartbeat;
        // The group's own share.session.timeout.ms and
        // share.heartbeat.interval.ms, when it sets them (ADR 0026).
        if let Ok(Some(raw)) = self
            .node
            .read_local(&camus_metadata::group_config::key(&heartbeat.group))
        {
            if let Ok(overrides) = camus_metadata::group_config::parse(Some(&raw)) {
                let int = |name: &str| overrides.get(name).and_then(|value| value.parse().ok());
                heartbeat.session_timeout_ms = int("share.session.timeout.ms");
                heartbeat.heartbeat_interval_ms = int("share.heartbeat.interval.ms");
            }
        }
        // Kafka needs READ on the group and DESCRIBE on each named topic.
        let denied = heartbeat.subscribed_topics.as_ref().is_some_and(|names| {
            names
                .iter()
                .any(|name| !self.allows(caller, auth::TOPIC, name, auth::DESCRIBE))
        });
        let gate = if !self.allows(caller, auth::GROUP, &heartbeat.group, auth::READ) {
            Err(auth::GROUP_FAILED)
        } else if denied {
            Err(auth::TOPIC_FAILED)
        } else if !SHARE_GROUPS.load(std::sync::atomic::Ordering::Acquire) {
            Err(COORDINATOR_NOT_AVAILABLE)
        } else {
            self.coordinating().await
        };
        let answer = match gate {
            Err(code) => camus_coordinator::ShareHeartbeatResponse {
                error: code,
                message: None,
                member_id: heartbeat.member_id.clone(),
                member_epoch: -1,
                heartbeat_interval_ms: 0,
                assignment: None,
            },
            // Every topic, not only those this caller may describe: the
            // target is the group's, and members with different rights
            // would otherwise move it back and forth. The caller's own
            // topics were checked above.
            Ok(()) => {
                let topics = self.group_topics();
                self.coordinator
                    .share_heartbeat(heartbeat, &topics, Instant::now())
                    .await
            }
        };
        let mut response = ShareGroupHeartbeatResponse::default();
        response.error_code = answer.error;
        response.error_message = answer.message.map(|value| text(&value));
        response.member_id = Some(text(&answer.member_id));
        response.member_epoch = answer.member_epoch;
        response.heartbeat_interval_ms = answer.heartbeat_interval_ms;
        response.assignment = answer.assignment.map(|topics| {
            let mut assignment = Assignment::default();
            assignment.topic_partitions = topics
                .into_iter()
                .map(|(id, partitions)| {
                    let mut row = TopicPartitions::default();
                    row.topic_id = id;
                    row.partitions = partitions;
                    row
                })
                .collect();
            assignment
        });
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    pub(super) async fn share_group_describe(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = ShareGroupDescribeRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let gate = self.coordinating().await.err().unwrap_or(0);
        let mut response = ShareGroupDescribeResponse::default();
        for id in request.group_ids {
            let mut out = DescribedGroup::default();
            out.group_id = id.clone();
            out.authorized_operations = i32::MIN;
            let name = id.0.to_string();
            if !self.allows(caller, auth::GROUP, &name, auth::DESCRIBE) {
                out.error_code = auth::GROUP_FAILED;
            } else if gate != 0 {
                out.error_code = gate;
            } else if let Some(group) = self.coordinator.describe_share(&name) {
                out.group_state = text(&group.state_label);
                out.group_epoch = group.group_epoch;
                out.assignment_epoch = group.assignment_epoch;
                out.assignor_name = text(&group.assignor);
                out.members = group
                    .members
                    .into_iter()
                    .map(|(record, target)| {
                        let mut member = Member::default();
                        member.member_id = text(&record.member_id);
                        member.rack_id = record.rack_id.as_deref().map(text);
                        member.member_epoch = record.member_epoch;
                        member.client_id = text(&record.client_id);
                        member.client_host = text(&record.client_host);
                        member.subscribed_topic_names = record
                            .subscribed_topics
                            .iter()
                            .map(|topic| topic_name(topic))
                            .collect();
                        member.assignment = self.share_assignment(target);
                        member
                    })
                    .collect();
            } else {
                out.error_code = GROUP_ID_NOT_FOUND;
                out.error_message = Some(text(&format!(
                    "Group {name} is not a share group or does not exist."
                )));
            }
            response.groups.push(out);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    fn share_assignment(
        &self,
        topics: std::collections::BTreeMap<String, Vec<i32>>,
    ) -> DescribedAssignment {
        let mut out = DescribedAssignment::default();
        for (id, mut partitions) in topics {
            let Ok(uuid) = Uuid::parse_str(&id) else {
                continue;
            };
            partitions.sort_unstable();
            let mut row = DescribedTopic::default();
            row.topic_id = uuid;
            row.topic_name = topic_name(&self.topic_name_by_id(&uuid).unwrap_or_default());
            row.partitions = partitions;
            out.topic_partitions.push(row);
        }
        out
    }
}
