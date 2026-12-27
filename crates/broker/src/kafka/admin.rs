//! Phase 4 admin APIs.
//!
//! CreatePartitions, AlterConfigs, and IncrementalAlterConfigs run on the
//! metadata leader. Another broker answers `NOT_CONTROLLER`. DeleteRecords
//! runs on the partition leader, which forwards the log-start change.
//! OffsetDelete runs on the group coordinator. DescribeCluster is answered
//! by any broker.

use bytes::Bytes;
use camus_metadata::{
    Command, ConfigChange, ConfigEdit, Item, OffsetDrop, PartitionIncrease, RecordCut, Topic,
};
use camus_protocol::messages::alter_configs_response::AlterConfigsResponse as AlterResponse;
use camus_protocol::messages::create_partitions_response::{
    CreatePartitionsResponse, CreatePartitionsTopicResult,
};
use camus_protocol::messages::delete_records_response::{
    DeleteRecordsPartitionResult, DeleteRecordsResponse, DeleteRecordsTopicResult,
};
use camus_protocol::messages::describe_cluster_response::{
    DescribeClusterBroker, DescribeClusterResponse,
};
use camus_protocol::messages::incremental_alter_configs_response::IncrementalAlterConfigsResponse;
use camus_protocol::messages::offset_delete_response::{
    OffsetDeleteResponse, OffsetDeleteResponsePartition, OffsetDeleteResponseTopic,
};
use camus_protocol::messages::{
    AlterConfigsRequest, BrokerId, CreatePartitionsRequest, DeleteRecordsRequest,
    DescribeClusterRequest, IncrementalAlterConfigsRequest, OffsetDeleteRequest,
};
use camus_protocol::protocol::{Decodable, StrBytes};

use super::{auth, frame_of, Caller, Kafka, Reply};

const NOT_LEADER: i16 = 6;
const NOT_COORDINATOR: i16 = 16;
const NOT_CONTROLLER: i16 = 41;

impl Kafka {
    pub(super) fn describe_cluster(
        &self,
        header: &super::RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = DescribeClusterRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let mut response = DescribeClusterResponse::default();
        if !self.allows(caller, auth::CLUSTER, auth::CLUSTER_NAME, auth::DESCRIBE) {
            response.error_code = auth::CLUSTER_FAILED;
            return frame_of(header.request_api_version, header.correlation_id, &response);
        }
        response.endpoint_type = request.endpoint_type;
        response.cluster_id = StrBytes::from_static_str("camus");
        let leader = self
            .node
            .raft
            .metrics()
            .borrow()
            .current_leader
            .map(|id| id as i32);
        response.controller_id = BrokerId(leader.unwrap_or(-1));
        response.brokers = self
            .broker_list()
            .into_iter()
            .map(|broker| {
                let mut row = DescribeClusterBroker::default();
                row.broker_id = broker.node_id;
                row.host = broker.host;
                row.port = broker.port;
                row.rack = broker.rack;
                row
            })
            .collect();
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    pub(super) async fn create_partitions(
        &self,
        header: &super::RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = CreatePartitionsRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        if !self.leader() {
            return self.partition_error_response(&request, header, NOT_CONTROLLER);
        }
        let allowed: Vec<bool> = request
            .topics
            .iter()
            .map(|topic| self.allows(caller, auth::TOPIC, topic.name.0.as_str(), auth::ALTER))
            .collect();
        let topics: Vec<PartitionIncrease> = request
            .topics
            .iter()
            .zip(&allowed)
            .filter(|(_, allowed)| **allowed)
            .map(|(topic, _)| PartitionIncrease {
                name: topic.name.0.to_string(),
                count: topic.count,
                assigned: topic
                    .assignments
                    .as_ref()
                    .is_some_and(|rows| !rows.is_empty()),
            })
            .collect();
        let items = if topics.is_empty() {
            Vec::new()
        } else {
            items_of(
                self.node
                    .apply(Command::CreatePartitions { topics })
                    .await
                    .ok(),
            )
        };
        let mut response = CreatePartitionsResponse::default();
        for (topic, item) in request
            .topics
            .iter()
            .zip(merge(&allowed, items, auth::TOPIC_FAILED))
        {
            let mut row = CreatePartitionsTopicResult::default();
            row.name = topic.name.clone();
            row.error_code = item.code;
            row.error_message = mirror_message(item.code);
            response.results.push(row);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    fn partition_error_response(
        &self,
        request: &CreatePartitionsRequest,
        header: &super::RequestHeader,
        code: i16,
    ) -> Reply {
        let mut response = CreatePartitionsResponse::default();
        for topic in &request.topics {
            let mut row = CreatePartitionsTopicResult::default();
            row.name = topic.name.clone();
            row.error_code = code;
            response.results.push(row);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    pub(super) async fn alter_configs(
        &self,
        header: &super::RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = AlterConfigsRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        if !self.leader() {
            return configs_error(&request, header, NOT_CONTROLLER, false);
        }
        let denials: Vec<Option<i16>> = request
            .resources
            .iter()
            .map(|resource| {
                self.config_denial(caller, resource.resource_type, &resource.resource_name)
            })
            .collect();
        let allowed: Vec<bool> = denials.iter().map(Option::is_none).collect();
        let changes = request
            .resources
            .iter()
            .zip(&allowed)
            .filter(|(_, allowed)| **allowed)
            .map(|(resource, _)| ConfigChange {
                resource_type: resource.resource_type,
                name: resource.resource_name.to_string(),
                validate_only: request.validate_only,
                edits: resource
                    .configs
                    .iter()
                    .map(|config| ConfigEdit {
                        name: config.name.to_string(),
                        op: 0,
                        value: config.value.as_ref().map(|value| value.to_string()),
                    })
                    .collect(),
                replace: true,
            })
            .collect::<Vec<_>>();
        let (items, messages) = self.apply_config_changes(&denials, changes).await;
        configs_from(&request, header, items, messages)
    }

    /// Why a config change for this resource is refused before it reaches
    /// the metadata group, if it is. Kafka needs ALTER_CONFIGS on the topic
    /// or group. A group change also waits until every metadata member
    /// applies group configs, or members would store different things.
    /// Other resource types are left to the metadata command, which rejects
    /// them.
    fn config_denial(&self, caller: &Caller, resource_type: i8, name: &str) -> Option<i16> {
        match resource_type {
            auth::TOPIC if !self.allows(caller, auth::TOPIC, name, auth::ALTER_CONFIGS) => {
                Some(auth::TOPIC_FAILED)
            }
            camus_metadata::GROUP_CONFIG_RESOURCE => {
                if !self.allows(caller, auth::GROUP, name, auth::ALTER_CONFIGS) {
                    Some(auth::GROUP_FAILED)
                } else if !super::GROUP_CONFIGS.load(std::sync::atomic::Ordering::Acquire) {
                    Some(camus_metadata::mirror::INVALID_REQUEST)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Commit the allowed config changes and return one item and message per
    /// request row, with each refused row's own code.
    async fn apply_config_changes(
        &self,
        denials: &[Option<i16>],
        changes: Vec<ConfigChange>,
    ) -> (Vec<Item>, Vec<Option<String>>) {
        let allowed: Vec<bool> = denials.iter().map(Option::is_none).collect();
        let checked = self.config_messages(&changes);
        // Group changes have their own command (ADR 0026); the results go
        // back in request order.
        let is_group: Vec<bool> = changes
            .iter()
            .map(|change| change.resource_type == camus_metadata::GROUP_CONFIG_RESOURCE)
            .collect();
        let (groups, others): (Vec<ConfigChange>, Vec<ConfigChange>) = changes
            .into_iter()
            .partition(|change| change.resource_type == camus_metadata::GROUP_CONFIG_RESOURCE);
        let mut group_items = self.config_items(groups, true).await.into_iter();
        let mut other_items = self.config_items(others, false).await.into_iter();
        let unavailable = Item { code: 6, low: 0 };
        let items: Vec<Item> = is_group
            .iter()
            .map(|group| {
                let next = if *group {
                    group_items.next()
                } else {
                    other_items.next()
                };
                next.unwrap_or(Item {
                    code: unavailable.code,
                    low: 0,
                })
            })
            .collect();
        let mut checked = checked.into_iter();
        let messages = allowed
            .iter()
            .map(|ok| if *ok { checked.next().flatten() } else { None })
            .collect();
        let merged = merge(&allowed, items, auth::TOPIC_FAILED)
            .into_iter()
            .zip(denials)
            .map(|(item, denied)| match denied {
                Some(code) => Item {
                    code: *code,
                    low: 0,
                },
                None => item,
            })
            .collect();
        (merged, messages)
    }

    /// Commit `changes` as one command, `AlterGroupConfigs` for groups and
    /// `AlterConfigs` otherwise, and return one item per change.
    async fn config_items(&self, changes: Vec<ConfigChange>, groups: bool) -> Vec<Item> {
        if changes.is_empty() {
            return Vec::new();
        }
        let wanted = changes.len();
        let command = if groups {
            Command::AlterGroupConfigs { changes }
        } else {
            Command::AlterConfigs { changes }
        };
        let items = items_of(self.node.apply(command).await.ok());
        if items.len() == wanted {
            items
        } else {
            vec![Item { code: 6, low: 0 }; wanted]
        }
    }

    /// Why each change would be rejected, checked against this broker's copy
    /// of the topic. The metadata group returns only the code.
    fn config_messages(&self, changes: &[ConfigChange]) -> Vec<Option<String>> {
        changes
            .iter()
            .map(|change| {
                if change.resource_type == camus_metadata::GROUP_CONFIG_RESOURCE {
                    let key = camus_metadata::group_config::key(&change.name);
                    let raw = self.node.read_local(&key).ok().flatten();
                    let overrides = camus_metadata::group_config::parse(raw.as_deref()).ok()?;
                    return camus_metadata::group_config::apply(
                        &overrides,
                        &change.edits,
                        change.replace,
                    )
                    .err()
                    .map(|rejected| rejected.message);
                }
                let topic = self.topic(&change.name)?;
                camus_metadata::config::apply_change(&topic, &change.edits, change.replace)
                    .err()
                    .map(|rejected| rejected.message)
            })
            .collect()
    }

    pub(super) async fn incremental_alter_configs(
        &self,
        header: &super::RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = IncrementalAlterConfigsRequest::decode(buf, header.request_api_version)
        else {
            return Reply::Close;
        };
        if !self.leader() {
            return incremental_error(&request, header, NOT_CONTROLLER);
        }
        let denials: Vec<Option<i16>> = request
            .resources
            .iter()
            .map(|resource| {
                self.config_denial(caller, resource.resource_type, &resource.resource_name)
            })
            .collect();
        let allowed: Vec<bool> = denials.iter().map(Option::is_none).collect();
        let changes = request
            .resources
            .iter()
            .zip(&allowed)
            .filter(|(_, allowed)| **allowed)
            .map(|(resource, _)| ConfigChange {
                resource_type: resource.resource_type,
                name: resource.resource_name.to_string(),
                validate_only: request.validate_only,
                edits: resource
                    .configs
                    .iter()
                    .map(|config| ConfigEdit {
                        name: config.name.to_string(),
                        op: config.config_operation,
                        value: config.value.as_ref().map(|value| value.to_string()),
                    })
                    .collect(),
                replace: false,
            })
            .collect::<Vec<_>>();
        let (items, messages) = self.apply_config_changes(&denials, changes).await;
        let mut response = IncrementalAlterConfigsResponse::default();
        for ((resource, item), message) in request.resources.iter().zip(items).zip(messages) {
            let mut row = camus_protocol::messages::incremental_alter_configs_response::AlterConfigsResourceResponse::default();
            row.resource_type = resource.resource_type;
            row.resource_name = resource.resource_name.clone();
            row.error_code = item.code;
            if item.code == camus_metadata::config::INVALID_CONFIG {
                row.error_message = message.map(StrBytes::from_string);
            } else {
                row.error_message = mirror_message(item.code);
            }
            response.responses.push(row);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    pub(super) async fn delete_records(
        &self,
        header: &super::RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = DeleteRecordsRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let mut cuts = Vec::new();
        let mut local: Vec<Option<Item>> = Vec::new();
        for topic in &request.topics {
            let stored = self.topic(topic.name.0.as_str());
            let allowed = self.allows(caller, auth::TOPIC, topic.name.0.as_str(), auth::DELETE);
            for partition in &topic.partitions {
                if !allowed {
                    local.push(Some(Item {
                        code: auth::TOPIC_FAILED,
                        low: -1,
                    }));
                    continue;
                }
                if stored.is_none() {
                    local.push(Some(Item { code: 3, low: -1 }));
                    continue;
                }
                let led = stored
                    .as_ref()
                    .is_some_and(|found| self.leads_partition(found, partition.partition_index));
                if !led {
                    local.push(Some(Item {
                        code: NOT_LEADER,
                        low: -1,
                    }));
                    continue;
                }
                local.push(None);
                // Kafka lets DeleteRecords reach the high watermark, so the
                // cut may include records still only in the WAL.
                let high_watermark = stored
                    .as_ref()
                    .and_then(|stored| self.high_watermark(stored, partition.partition_index))
                    .unwrap_or(-1);
                cuts.push(RecordCut {
                    topic: topic.name.0.to_string(),
                    partition: partition.partition_index,
                    offset: partition.offset,
                    high_watermark,
                });
            }
        }
        let applied = if cuts.is_empty() {
            Vec::new()
        } else {
            match self.meta_apply(Command::DeleteRecords { cuts }).await {
                Ok(response) => items_of(Some(response)),
                Err(_) => {
                    return records_error(&request, header, NOT_LEADER);
                }
            }
        };
        let mut applied = applied.into_iter();
        let mut response = DeleteRecordsResponse::default();
        let mut cursor = local.into_iter();
        for topic in &request.topics {
            let mut row = DeleteRecordsTopicResult::default();
            row.name = topic.name.clone();
            for partition in &topic.partitions {
                let item = match cursor.next().flatten() {
                    Some(item) => item,
                    None => applied.next().unwrap_or(Item { code: 1, low: -1 }),
                };
                let mut part = DeleteRecordsPartitionResult::default();
                part.partition_index = partition.partition_index;
                part.low_watermark = item.low;
                part.error_code = item.code;
                row.partitions.push(part);
            }
            response.topics.push(row);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    /// This broker leads the partition: the leader of its WAL shard for a
    /// `wal` topic, the metadata leader for an `r2` topic.
    pub(super) fn leads_partition(&self, topic: &Topic, partition: i32) -> bool {
        if topic.durability == "wal" {
            self.leads_wal(topic, partition)
        } else {
            self.leader()
        }
    }

    pub(super) async fn offset_delete(
        &self,
        header: &super::RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = OffsetDeleteRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        if !self.allows(
            caller,
            auth::GROUP,
            request.group_id.0.as_str(),
            auth::DELETE,
        ) {
            let mut response = OffsetDeleteResponse::default();
            response.error_code = auth::GROUP_FAILED;
            return frame_of(header.request_api_version, header.correlation_id, &response);
        }
        if !self.leader() {
            let mut response = OffsetDeleteResponse::default();
            response.error_code = NOT_COORDINATOR;
            return frame_of(header.request_api_version, header.correlation_id, &response);
        }
        let readable: Vec<bool> = request
            .topics
            .iter()
            .map(|topic| self.allows(caller, auth::TOPIC, topic.name.0.as_str(), auth::READ))
            .collect();
        let forget = OffsetDrop {
            group: request.group_id.0.to_string(),
            topics: request
                .topics
                .iter()
                .zip(&readable)
                .filter(|(_, readable)| **readable)
                .map(|(topic, _)| {
                    (
                        topic.name.0.to_string(),
                        topic
                            .partitions
                            .iter()
                            .map(|partition| partition.partition_index)
                            .collect(),
                    )
                })
                .collect(),
        };
        let applied = self.node.apply(Command::OffsetDelete { forget }).await;
        let mut items = items_of(applied.ok()).into_iter();
        let mut response = OffsetDeleteResponse::default();
        let mut missing = false;
        for (topic, readable) in request.topics.iter().zip(&readable) {
            let mut row = OffsetDeleteResponseTopic::default();
            row.name = topic.name.clone();
            for partition in &topic.partitions {
                let item = if *readable {
                    items.next().unwrap_or(Item { code: 69, low: 0 })
                } else {
                    Item {
                        code: auth::TOPIC_FAILED,
                        low: 0,
                    }
                };
                if item.code == 69 {
                    missing = true;
                }
                let mut part = OffsetDeleteResponsePartition::default();
                part.partition_index = partition.partition_index;
                part.error_code = item.code;
                row.partitions.push(part);
            }
            response.topics.push(row);
        }
        if missing {
            response.error_code = 69;
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }
}

fn items_of(response: Option<camus_metadata::Response>) -> Vec<Item> {
    let Some(response) = response else {
        return Vec::new();
    };
    if response.error_code != 0 {
        return Vec::new();
    }
    response
        .value
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default()
}

/// One item per request row: the command's items for allowed rows, in order,
/// and `denied` for the rest. A command answer of the wrong length counts as
/// `NOT_LEADER_OR_FOLLOWER` for every allowed row, as [`items_or`] does.
fn merge(allowed: &[bool], items: Vec<Item>, denied: i16) -> Vec<Item> {
    let wanted = allowed.iter().filter(|ok| **ok).count();
    let mut items = if items.len() == wanted {
        items
    } else {
        vec![Item { code: 6, low: 0 }; wanted]
    }
    .into_iter();
    allowed
        .iter()
        .map(|ok| match ok {
            true => items.next().unwrap_or(Item { code: 6, low: 0 }),
            false => Item {
                code: denied,
                low: 0,
            },
        })
        .collect()
}

fn items_or<T>(rows: &[T], items: Vec<Item>) -> Vec<Item> {
    if items.len() == rows.len() {
        items
    } else {
        rows.iter().map(|_| Item { code: 6, low: 0 }).collect()
    }
}

fn configs_error(
    request: &AlterConfigsRequest,
    header: &super::RequestHeader,
    code: i16,
    _incremental: bool,
) -> Reply {
    let mut response = AlterResponse::default();
    for resource in &request.resources {
        let mut row =
            camus_protocol::messages::alter_configs_response::AlterConfigsResourceResponse::default(
            );
        row.resource_type = resource.resource_type;
        row.resource_name = resource.resource_name.clone();
        row.error_code = code;
        response.responses.push(row);
    }
    frame_of(header.request_api_version, header.correlation_id, &response)
}

/// The message for a change the metadata group refused on a mirror topic.
/// `POLICY_VIOLATION` comes back only for that (ADR 0018).
fn mirror_message(code: i16) -> Option<StrBytes> {
    (code == camus_metadata::mirror::POLICY_VIOLATION).then(|| {
        StrBytes::from_static_str(
            "The topic is a mirror. Only retention.ms and retention.bytes may change.",
        )
    })
}

fn configs_from(
    request: &AlterConfigsRequest,
    header: &super::RequestHeader,
    items: Vec<Item>,
    messages: Vec<Option<String>>,
) -> Reply {
    let items = items_or(&request.resources, items);
    let mut response = AlterResponse::default();
    for ((resource, item), message) in request.resources.iter().zip(items).zip(messages) {
        let mut row =
            camus_protocol::messages::alter_configs_response::AlterConfigsResourceResponse::default(
            );
        row.resource_type = resource.resource_type;
        row.resource_name = resource.resource_name.clone();
        row.error_code = item.code;
        if item.code == camus_metadata::config::INVALID_CONFIG {
            row.error_message = message.map(StrBytes::from_string);
        } else {
            row.error_message = mirror_message(item.code);
        }
        response.responses.push(row);
    }
    frame_of(header.request_api_version, header.correlation_id, &response)
}

fn incremental_error(
    request: &IncrementalAlterConfigsRequest,
    header: &super::RequestHeader,
    code: i16,
) -> Reply {
    let mut response = IncrementalAlterConfigsResponse::default();
    for resource in &request.resources {
        let mut row = camus_protocol::messages::incremental_alter_configs_response::AlterConfigsResourceResponse::default();
        row.resource_type = resource.resource_type;
        row.resource_name = resource.resource_name.clone();
        row.error_code = code;
        response.responses.push(row);
    }
    frame_of(header.request_api_version, header.correlation_id, &response)
}

fn records_error(
    request: &DeleteRecordsRequest,
    header: &super::RequestHeader,
    code: i16,
) -> Reply {
    let mut response = DeleteRecordsResponse::default();
    for topic in &request.topics {
        let mut row = DeleteRecordsTopicResult::default();
        row.name = topic.name.clone();
        for partition in &topic.partitions {
            let mut part = DeleteRecordsPartitionResult::default();
            part.partition_index = partition.partition_index;
            part.low_watermark = -1;
            part.error_code = code;
            row.partitions.push(part);
        }
        response.topics.push(row);
    }
    frame_of(header.request_api_version, header.correlation_id, &response)
}
