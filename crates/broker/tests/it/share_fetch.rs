//! KIP-932 share fetch (ADR 0026): members acquire records with
//! `ShareFetch`, settle them with `ShareAcknowledge`, and a released or
//! abandoned record goes to another member with its delivery count raised;
//! share group offsets are described, altered and deleted.

use std::net::TcpStream;
use std::time::{Duration, Instant};

use crate::support;

use camus_protocol::messages::alter_share_group_offsets_request::{
    AlterShareGroupOffsetsRequestPartition, AlterShareGroupOffsetsRequestTopic,
};
use camus_protocol::messages::alter_share_group_offsets_response::AlterShareGroupOffsetsResponse;
use camus_protocol::messages::delete_groups_response::DeleteGroupsResponse;
use camus_protocol::messages::delete_share_group_offsets_request::DeleteShareGroupOffsetsRequestTopic;
use camus_protocol::messages::delete_share_group_offsets_response::DeleteShareGroupOffsetsResponse;
use camus_protocol::messages::describe_share_group_offsets_request::{
    DescribeShareGroupOffsetsRequestGroup, DescribeShareGroupOffsetsRequestTopic,
};
use camus_protocol::messages::describe_share_group_offsets_response::DescribeShareGroupOffsetsResponse;
use camus_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource, AlterableConfig,
};
use camus_protocol::messages::incremental_alter_configs_response::IncrementalAlterConfigsResponse;
use camus_protocol::messages::metadata_request::MetadataRequestTopic;
use camus_protocol::messages::metadata_response::MetadataResponse;
use camus_protocol::messages::share_acknowledge_request::{
    AcknowledgePartition, AcknowledgeTopic, AcknowledgementBatch as AckBatch,
};
use camus_protocol::messages::share_acknowledge_response::ShareAcknowledgeResponse;
use camus_protocol::messages::share_fetch_request::{FetchPartition, FetchTopic};
use camus_protocol::messages::share_fetch_response::ShareFetchResponse;
use camus_protocol::messages::share_group_heartbeat_response::ShareGroupHeartbeatResponse;
use camus_protocol::messages::{
    AlterShareGroupOffsetsRequest, DeleteGroupsRequest, DeleteShareGroupOffsetsRequest,
    DescribeShareGroupOffsetsRequest, ShareGroupHeartbeatRequest,
};
use camus_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, GroupId, IncrementalAlterConfigsRequest,
    MetadataRequest, ShareAcknowledgeRequest, ShareFetchRequest, TopicName,
};
use camus_protocol::protocol::StrBytes;
use support::{
    connect, create_topic, create_wal_topic, init, kafka_addr, partition_leader, produce, recv,
    send, single, wait_settled, Node, Opts, TOPIC,
};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;
/// `(first, last, delivery count)` of each acquired range.
type Ranges = Vec<(i64, i64, i16)>;

const GROUP: &str = "workers";
const ACCEPT: i8 = 1;
const RELEASE: i8 = 2;
const REJECT: i8 = 3;
const INVALID_REQUEST: i16 = 42;
const INVALID_RECORD_STATE: i16 = 121;
const SHARE_SESSION_NOT_FOUND: i16 = 122;
const INVALID_SHARE_SESSION_EPOCH: i16 = 123;
const NOT_LEADER_OR_FOLLOWER: i16 = 6;
const UNKNOWN_TOPIC_ID: i16 = 100;
const LEADER_NOT_AVAILABLE: i16 = 5;

fn preview() -> Opts {
    Opts::default()
}

/// One broker with the preview on, once its shard logs share updates: until
/// then a `wal` topic answers LEADER_NOT_AVAILABLE, which clients retry.
fn logged_single(dir: &std::path::Path) -> Result<Node, Box<dyn std::error::Error>> {
    let node = single(dir, preview());
    wait_share_logging(&node)?;
    Ok(node)
}

fn topic_id(addr: &str) -> Result<Uuid, Box<dyn std::error::Error>> {
    let mut stream = connect(addr);
    send(
        &mut stream,
        ApiKey::Metadata,
        12,
        &MetadataRequest::default().with_topics(Some(vec![MetadataRequestTopic::default()
            .with_name(Some(TopicName(StrBytes::from_static_str(TOPIC))))])),
    );
    let metadata = recv::<MetadataResponse>(&mut stream, 12);
    Ok(metadata.topics.first().ok_or("no topic")?.topic_id)
}

/// One member's connection; its share session lives as long as it does.
struct Member {
    stream: TcpStream,
    id: &'static str,
    epoch: i32,
}

impl Member {
    /// A member that has joined `workers` with a share heartbeat, as a share
    /// consumer does before it fetches: the group must exist.
    fn new(addr: &str, id: &'static str) -> Self {
        let _ = heartbeat(addr, id, 0);
        Self::unjoined(addr, id)
    }

    /// A member that has not joined: for brokers where share groups are not
    /// served yet.
    fn unjoined(addr: &str, id: &'static str) -> Self {
        Self {
            stream: connect(addr),
            id,
            epoch: 0,
        }
    }

    /// Leave `workers`, so the group can be empty.
    fn leave(&self, addr: &str) -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(heartbeat(addr, self.id, -1)?, 0);
        Ok(())
    }

    /// `ShareFetch` v1 on partition 0, carrying `acks`, waiting up to
    /// `wait_ms`. The epoch moves on after a fetch the broker accepted.
    fn fetch(&mut self, topic: Uuid, acks: &[(i64, i64, i8)], wait_ms: i32) -> ShareFetchResponse {
        let partition = FetchPartition::default()
            .with_partition_index(0)
            .with_acknowledgement_batches(batches(acks));
        let request = ShareFetchRequest::default()
            .with_group_id(Some(GroupId(StrBytes::from_static_str(GROUP))))
            .with_member_id(Some(StrBytes::from_static_str(self.id)))
            .with_share_session_epoch(self.epoch)
            .with_max_wait_ms(wait_ms)
            .with_min_bytes(1)
            .with_max_bytes(1 << 20)
            .with_max_records(500)
            .with_batch_size(500)
            .with_topics(vec![FetchTopic::default()
                .with_topic_id(topic)
                .with_partitions(vec![partition])]);
        send(&mut self.stream, ApiKey::ShareFetch, 1, &request);
        let response = recv::<ShareFetchResponse>(&mut self.stream, 1);
        if response.error_code == 0 && self.epoch >= 0 {
            self.epoch = if self.epoch == i32::MAX {
                1
            } else {
                self.epoch + 1
            };
        }
        response
    }

    /// `ShareAcknowledge` v1 on partition 0.
    fn acknowledge(&mut self, topic: Uuid, acks: &[(i64, i64, i8)]) -> ShareAcknowledgeResponse {
        let partition = AcknowledgePartition::default()
            .with_partition_index(0)
            .with_acknowledgement_batches(
                acks.iter()
                    .map(|(first, last, ty)| {
                        AckBatch::default()
                            .with_first_offset(*first)
                            .with_last_offset(*last)
                            .with_acknowledge_types(vec![*ty])
                    })
                    .collect(),
            );
        let request = ShareAcknowledgeRequest::default()
            .with_group_id(Some(GroupId(StrBytes::from_static_str(GROUP))))
            .with_member_id(Some(StrBytes::from_static_str(self.id)))
            .with_share_session_epoch(self.epoch)
            .with_topics(vec![AcknowledgeTopic::default()
                .with_topic_id(topic)
                .with_partitions(vec![partition])]);
        send(&mut self.stream, ApiKey::ShareAcknowledge, 1, &request);
        let response = recv::<ShareAcknowledgeResponse>(&mut self.stream, 1);
        if response.error_code == 0 && self.epoch > 0 {
            self.epoch += 1;
        }
        response
    }
}

fn batches(
    acks: &[(i64, i64, i8)],
) -> Vec<camus_protocol::messages::share_fetch_request::AcknowledgementBatch> {
    acks.iter()
        .map(|(first, last, ty)| {
            camus_protocol::messages::share_fetch_request::AcknowledgementBatch::default()
                .with_first_offset(*first)
                .with_last_offset(*last)
                .with_acknowledge_types(vec![*ty])
        })
        .collect()
}

/// `(first, last, delivery count)` of each acquired range.
fn acquired(response: &ShareFetchResponse) -> Vec<(i64, i64, i16)> {
    response
        .responses
        .iter()
        .flat_map(|topic| &topic.partitions)
        .flat_map(|partition| &partition.acquired_records)
        .map(|range| (range.first_offset, range.last_offset, range.delivery_count))
        .collect()
}

fn ack_code(response: &ShareFetchResponse) -> Option<i16> {
    response
        .responses
        .iter()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.acknowledge_error_code)
        .next()
}

fn ack_result(response: &ShareAcknowledgeResponse) -> Option<i16> {
    response
        .responses
        .iter()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.error_code)
        .next()
}

/// Fetch until something is acquired or `limit` passes.
fn fetch_until(
    member: &mut Member,
    topic: Uuid,
    limit: Duration,
) -> Result<Ranges, Box<dyn std::error::Error>> {
    let deadline = Instant::now() + limit;
    loop {
        let response = member.fetch(topic, &[], 200);
        if response.error_code != 0 {
            return Err(format!("share fetch failed: {}", response.error_code).into());
        }
        let got = acquired(&response);
        if !got.is_empty() || Instant::now() > deadline {
            return Ok(got);
        }
    }
}

#[test]
fn members_acquire_acknowledge_and_redeliver_records() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;

    // The first fetch opens the session and the share-partition, at the
    // log end: nothing to read yet.
    let mut a = Member::new(&addr, "member-a");
    let opened = a.fetch(topic, &[], 0);
    assert_eq!(opened.error_code, 0, "{opened:?}");
    assert!(acquired(&opened).is_empty());
    assert!(opened.acquisition_lock_timeout_ms == 30_000);
    for value in ["one", "two", "three"] {
        assert_eq!(produce(&addr, value).0, 0);
    }
    assert_eq!(
        fetch_until(&mut a, topic, Duration::from_secs(10))?,
        vec![(0, 2, 1)]
    );

    // Another member finds them all held.
    let mut b = Member::new(&addr, "member-b");
    assert_eq!(b.fetch(topic, &[], 0).error_code, 0);
    assert!(acquired(&b.fetch(topic, &[], 100)).is_empty());

    // Accept one, release one, reject one.
    let acked = a.acknowledge(topic, &[(0, 0, ACCEPT), (1, 1, RELEASE), (2, 2, REJECT)]);
    assert_eq!((acked.error_code, ack_result(&acked)), (0, Some(0)));

    // The released record goes to b, delivered a second time.
    assert_eq!(
        fetch_until(&mut b, topic, Duration::from_secs(5))?,
        vec![(1, 1, 2)]
    );
    // a no longer holds it.
    let stolen = a.acknowledge(topic, &[(1, 1, ACCEPT)]);
    assert_eq!(ack_result(&stolen), Some(INVALID_RECORD_STATE));

    // b's connection closes: its records go back, delivered a third time.
    drop(b);
    assert_eq!(
        fetch_until(&mut a, topic, Duration::from_secs(5))?,
        vec![(1, 1, 3)]
    );
    // An ack riding on a fetch.
    let settled = a.fetch(topic, &[(1, 1, ACCEPT)], 0);
    assert_eq!(ack_code(&settled), Some(0));

    // Epoch -1 closes the session; it cannot be used again.
    a.epoch = -1;
    assert_eq!(a.fetch(topic, &[], 0).error_code, 0);
    a.epoch = 5;
    assert_eq!(a.fetch(topic, &[], 0).error_code, SHARE_SESSION_NOT_FOUND);
    Ok(())
}

#[test]
fn share_sessions_check_their_epochs() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    let mut member = Member::new(&addr, "member-a");
    // Acknowledgements cannot open a session.
    assert_eq!(
        member.fetch(topic, &[(0, 0, ACCEPT)], 0).error_code,
        INVALID_REQUEST
    );
    assert_eq!(member.fetch(topic, &[], 0).error_code, 0);
    member.epoch = 7;
    assert_eq!(
        member.fetch(topic, &[], 0).error_code,
        INVALID_SHARE_SESSION_EPOCH
    );
    member.epoch = 1;
    assert_eq!(member.fetch(topic, &[], 0).error_code, 0);
    Ok(())
}

/// The share APIs are advertised, with Kafka's version ranges, and
/// `share.version` is finalized at level 1: share groups, without the
/// dead-letter queue level 2 would claim.
#[test]
fn share_apis_are_advertised_with_share_version_1() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = single(dir.path(), Opts::default());
    let addr = kafka_addr(&node);
    let mut stream = connect(&addr);
    send(
        &mut stream,
        ApiKey::ApiVersions,
        3,
        &ApiVersionsRequest::default(),
    );
    let versions = recv::<ApiVersionsResponse>(&mut stream, 3);
    for (key, min, max) in [
        (ApiKey::ShareFetch, 1, 2),
        (ApiKey::ShareAcknowledge, 1, 2),
        (ApiKey::DescribeShareGroupOffsets, 0, 1),
        (ApiKey::AlterShareGroupOffsets, 0, 0),
        (ApiKey::DeleteShareGroupOffsets, 0, 0),
    ] {
        let api = versions
            .api_keys
            .iter()
            .find(|api| api.api_key == key as i16)
            .ok_or(format!("{key:?} is not advertised"))?;
        assert_eq!((api.min_version, api.max_version), (min, max), "{key:?}");
    }
    let finalized = versions
        .finalized_features
        .iter()
        .find(|feature| feature.name.as_str() == "share.version")
        .ok_or("share.version is not finalized")?;
    assert_eq!(
        (finalized.min_version_level, finalized.max_version_level),
        (1, 1)
    );
    Ok(())
}

/// Set one of `workers`' group configs, once group configs are served.
fn set_group_config(
    addr: &str,
    name: &'static str,
    value: &'static str,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let mut stream = connect(addr);
        let mut resource = AlterConfigsResource::default();
        resource.resource_type = 32;
        resource.resource_name = StrBytes::from_static_str(GROUP);
        resource.configs = vec![AlterableConfig::default()
            .with_name(StrBytes::from_static_str(name))
            .with_config_operation(0)
            .with_value(Some(StrBytes::from_static_str(value)))];
        send(
            &mut stream,
            ApiKey::IncrementalAlterConfigs,
            1,
            &IncrementalAlterConfigsRequest::default().with_resources(vec![resource]),
        );
        let response = recv::<IncrementalAlterConfigsResponse>(&mut stream, 1);
        let code = response.responses.first().map_or(-1, |row| row.error_code);
        if code == 0 {
            return Ok(());
        }
        // INVALID_REQUEST until every metadata member applies group configs.
        if code != INVALID_REQUEST || Instant::now() > deadline {
            return Err(format!("group config refused: {code}").into());
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// A record whose lock runs out goes back to the group, and the next fetch
/// delivers it again, to anyone (Kafka's lowest lock, 15 s).
#[test]
fn a_record_whose_lock_runs_out_is_delivered_again() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    set_group_config(&addr, "share.record.lock.duration.ms", "15000")?;
    let mut a = Member::new(&addr, "member-a");
    let opened = a.fetch(topic, &[], 0);
    assert_eq!(opened.acquisition_lock_timeout_ms, 15_000);
    assert_eq!(produce(&addr, "one").0, 0);
    let taken = Instant::now();
    assert_eq!(
        fetch_until(&mut a, topic, Duration::from_secs(10))?,
        vec![(0, 0, 1)]
    );
    // a keeps its connection and never acknowledges.
    let mut b = Member::new(&addr, "member-b");
    assert_eq!(b.fetch(topic, &[], 0).error_code, 0);
    let again = fetch_until(&mut b, topic, Duration::from_secs(25))?;
    assert_eq!(again, vec![(0, 0, 2)]);
    assert!(
        taken.elapsed() >= Duration::from_secs(15),
        "not before the lock ran out: {:?}",
        taken.elapsed()
    );
    // a's lock is gone: its late ack is refused.
    let late = a.acknowledge(topic, &[(0, 0, ACCEPT)]);
    assert_eq!(ack_result(&late), Some(INVALID_RECORD_STATE));
    Ok(())
}

/// A group whose only member drops off carries on where it was: the
/// unacknowledged record and the ones produced since all reach the next
/// member, none skipped.
#[test]
fn a_group_that_reconnects_carries_on_where_it_was() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    let mut a = Member::new(&addr, "member-a");
    assert_eq!(a.fetch(topic, &[], 0).error_code, 0);
    assert_eq!(produce(&addr, "one").0, 0);
    assert_eq!(
        fetch_until(&mut a, topic, Duration::from_secs(10))?,
        vec![(0, 0, 1)]
    );
    drop(a);
    for value in ["two", "three"] {
        assert_eq!(produce(&addr, value).0, 0);
    }
    // The session-opening fetch already finds them.
    let mut c = Member::new(&addr, "member-c");
    assert_eq!(
        fetch_until(&mut c, topic, Duration::from_secs(10))?,
        vec![(0, 0, 2), (1, 2, 1)]
    );
    Ok(())
}

/// A fetch with `min_bytes` waits for data, and answers as soon as a record
/// arrives.
#[test]
fn a_fetch_waits_for_records_and_answers_when_one_arrives() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    let mut a = Member::new(&addr, "member-a");
    assert_eq!(a.fetch(topic, &[], 0).error_code, 0);
    let started = Instant::now();
    let producer = {
        let addr = addr.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(500));
            produce(&addr, "late").0
        })
    };
    let response = a.fetch(topic, &[], 5_000);
    let waited = started.elapsed();
    assert_eq!(producer.join().map_err(|_| "producer panicked")?, 0);
    assert_eq!(acquired(&response), vec![(0, 0, 1)]);
    assert!(
        waited >= Duration::from_millis(400),
        "it waited: {waited:?}"
    );
    assert!(
        waited < Duration::from_secs(4),
        "it answered early: {waited:?}"
    );
    Ok(())
}

/// A partition of an unknown topic in the session is answered with its
/// error but does not cut the wait short.
#[test]
fn an_unknown_topic_does_not_end_the_wait() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    assert_eq!(heartbeat(&addr, "member-a", 0)?, 0);
    let mut stream = connect(&addr);
    let unknown = Uuid::from_u128(42);
    let request = ShareFetchRequest::default()
        .with_group_id(Some(GroupId(StrBytes::from_static_str(GROUP))))
        .with_member_id(Some(StrBytes::from_static_str("member-a")))
        .with_share_session_epoch(0)
        .with_max_wait_ms(1_000)
        .with_min_bytes(1)
        .with_max_bytes(1 << 20)
        .with_max_records(500)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic_id(topic)
                .with_partitions(vec![FetchPartition::default().with_partition_index(0)]),
            FetchTopic::default()
                .with_topic_id(unknown)
                .with_partitions(vec![FetchPartition::default().with_partition_index(0)]),
        ]);
    let started = Instant::now();
    send(&mut stream, ApiKey::ShareFetch, 1, &request);
    let response = recv::<ShareFetchResponse>(&mut stream, 1);
    let waited = started.elapsed();
    assert_eq!(response.error_code, 0);
    let code = response
        .responses
        .iter()
        .find(|row| row.topic_id == unknown)
        .and_then(|row| row.partitions.first())
        .map(|partition| partition.error_code);
    assert_eq!(code, Some(UNKNOWN_TOPIC_ID));
    assert!(
        waited >= Duration::from_millis(900),
        "it waited: {waited:?}"
    );
    Ok(())
}

/// A broker that does not lead the partition says which one does.
#[test]
fn a_broker_that_does_not_lead_names_the_leader() -> TestResult {
    let root = tempfile::tempdir()?;
    let nodes: Vec<Node> = (1..=3)
        .map(|id| Node::with(id, &root.path().join(format!("node-{id}")), preview()))
        .collect();
    init(&nodes, &[1, 2, 3]);
    let meta = wait_settled(&nodes.iter().collect::<Vec<_>>());
    let controller = nodes
        .iter()
        .find(|node| node.id == meta)
        .ok_or("no metadata leader")?;
    create_wal_topic(&kafka_addr(controller));
    for node in &nodes {
        wait_share_logging(node)?;
    }
    let (leader, leader_addr) = partition_leader(&kafka_addr(&nodes[0]), None);
    let topic = topic_id(&leader_addr)?;
    let follower = nodes
        .iter()
        .find(|node| node.id != leader)
        .ok_or("no follower")?;
    // The follower applies the new topic's metadata on its own time; until
    // then it would rightly answer UNKNOWN_TOPIC_ID.
    let known = Instant::now() + Duration::from_secs(10);
    while topic_id(&kafka_addr(follower))? != topic {
        if Instant::now() > known {
            return Err("the follower never learned the topic".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut member = Member::new(&kafka_addr(follower), "member-a");
    let response = member.fetch(topic, &[], 0);
    assert_eq!(response.error_code, 0);
    let partition = response
        .responses
        .first()
        .and_then(|topic| topic.partitions.first())
        .ok_or("no partition")?;
    assert_eq!(partition.error_code, NOT_LEADER_OR_FOLLOWER);
    assert_eq!(partition.current_leader.leader_id, leader);
    assert!(response
        .node_endpoints
        .iter()
        .any(|endpoint| endpoint.node_id.0 == leader));
    let mut at_leader = Member::new(&leader_addr, "member-a");
    let served = at_leader.fetch(topic, &[], 0);
    let code = served
        .responses
        .first()
        .and_then(|topic| topic.partitions.first())
        .map(|partition| partition.error_code);
    assert_eq!((served.error_code, code), (0, Some(0)));
    Ok(())
}

/// Wait until `node` logs share updates on its shards (ADR 0026, step 2b).
fn wait_share_logging(node: &Node) -> Result<(), Box<dyn std::error::Error>> {
    wait_gauge(node, "camus_share_logging_shards")
}

/// Wait until gauge `name` on `node` is above zero.
fn wait_gauge(node: &Node, name: &str) -> Result<(), Box<dyn std::error::Error>> {
    let prefix = format!("{name} ");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let body = reqwest::blocking::get(format!("http://{}/metrics", node.http))
            .ok()
            .and_then(|response| response.text().ok())
            .unwrap_or_default();
        let on = body
            .lines()
            .find_map(|line| line.strip_prefix(prefix.as_str()))
            .and_then(|value| value.trim().parse::<u64>().ok())
            .is_some_and(|shards| shards > 0);
        if on {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err("share updates were never logged".into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Accept, release and reject three records, so the log holds every kind.
fn settle_three(addr: &str, topic: Uuid) -> TestResult {
    let mut a = Member::new(addr, "member-a");
    assert_eq!(a.fetch(topic, &[], 0).error_code, 0);
    for value in ["one", "two", "three"] {
        assert_eq!(produce(addr, value).0, 0);
    }
    assert_eq!(
        fetch_until(&mut a, topic, Duration::from_secs(10))?,
        vec![(0, 2, 1)]
    );
    let acked = a.acknowledge(topic, &[(0, 0, ACCEPT), (1, 1, RELEASE), (2, 2, REJECT)]);
    assert_eq!((acked.error_code, ack_result(&acked)), (0, Some(0)));
    a.leave(addr)?;
    Ok(())
}

/// Acknowledgements are in the WAL before they are answered, so a broker
/// restart keeps them: the accepted and rejected records stay settled, and
/// the released one comes back at its logged delivery count.
#[test]
fn acknowledgements_survive_a_restart() -> TestResult {
    let dir = tempfile::tempdir()?;
    let mut node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    settle_three(&addr, topic)?;
    assert_eq!(produce(&addr, "four").0, 0);

    node.restart();
    wait_settled(&[&node]);
    wait_share_logging(&node)?;
    let addr = kafka_addr(&node);
    let mut c = Member::new(&addr, "member-c");
    assert_eq!(
        fetch_until(&mut c, topic, Duration::from_secs(15))?,
        vec![(1, 1, 2), (3, 3, 1)]
    );
    Ok(())
}

/// The shard leader dies after the acknowledgements; the new one rebuilds
/// the share-partition from the WAL and hands out only what is unsettled.
#[test]
fn a_new_shard_leader_rebuilds_share_state_from_the_wal() -> TestResult {
    let root = tempfile::tempdir()?;
    let mut nodes: Vec<Node> = (1..=3)
        .map(|id| Node::with(id, &root.path().join(format!("node-{id}")), preview()))
        .collect();
    init(&nodes, &[1, 2, 3]);
    let meta = wait_settled(&nodes.iter().collect::<Vec<_>>());
    let controller = nodes
        .iter()
        .find(|node| node.id == meta)
        .ok_or("no metadata leader")?;
    create_wal_topic(&kafka_addr(controller));
    for node in &nodes {
        wait_share_logging(node)?;
    }
    let (leader, leader_addr) = partition_leader(&kafka_addr(&nodes[0]), None);
    let topic = topic_id(&leader_addr)?;
    settle_three(&leader_addr, topic)?;

    let gone = nodes
        .iter()
        .position(|node| node.id == leader)
        .ok_or("leader not found")?;
    nodes[gone].kill();
    let survivor = nodes
        .iter()
        .find(|node| node.id != leader)
        .ok_or("no survivor")?;
    let (_, new_leader) = partition_leader(&kafka_addr(survivor), Some(leader));
    let mut c = Member::new(&new_leader, "member-c");
    assert_eq!(
        fetch_until(&mut c, topic, Duration::from_secs(15))?,
        vec![(1, 1, 2)]
    );
    Ok(())
}

/// While a shard does not log share updates, as when a member is on an
/// older release, a `wal` topic is refused with a retriable error rather
/// than served from memory, which a restart would forget.
#[test]
fn a_wal_topic_is_refused_until_its_shard_logs_share_updates() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = single(
        dir.path(),
        preview().env("CAMUS_FAILPOINT", "no-stamp-capability"),
    );
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    let mut a = Member::unjoined(&addr, "member-a");
    let response = a.fetch(topic, &[], 0);
    assert_eq!(response.error_code, 0);
    let code = response
        .responses
        .first()
        .and_then(|topic| topic.partitions.first())
        .map(|partition| partition.error_code);
    assert_eq!(code, Some(LEADER_NOT_AVAILABLE));
    Ok(())
}

/// `r2` topics log share state in the metadata group: a restart keeps the
/// acknowledgements, as on `wal` topics. Needs MinIO.
#[test]
fn r2_acknowledgements_survive_a_restart() -> TestResult {
    if std::env::var("CAMUS_MINIO").ok().as_deref() != Some("1") {
        support::skipped("r2 share state; set CAMUS_MINIO=1");
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let mut node = Node::with(1, root.path(), preview());
    init(std::slice::from_ref(&node), &[1]);
    wait_settled(&[&node]);
    let addr = kafka_addr(&node);
    create_topic(&addr, "r2");
    partition_leader(&addr, None);
    wait_gauge(&node, "camus_share_metadata_logging")?;
    let topic = topic_id(&addr)?;
    settle_three(&addr, topic)?;
    assert_eq!(produce(&addr, "four").0, 0);

    node.restart();
    wait_settled(&[&node]);
    wait_gauge(&node, "camus_share_metadata_logging")?;
    let addr = kafka_addr(&node);
    let mut c = Member::new(&addr, "member-c");
    assert_eq!(
        fetch_until(&mut c, topic, Duration::from_secs(15))?,
        vec![(1, 1, 2), (3, 3, 1)]
    );
    Ok(())
}

/// A transactional batch of `count` records for producer `producer`, from
/// sequence `sequence`.
fn txn_batch(
    count: i32,
    producer: i64,
    epoch: i16,
    sequence: i32,
) -> Result<bytes::Bytes, Box<dyn std::error::Error>> {
    use camus_protocol::records::{
        Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
        NO_PARTITION_LEADER_EPOCH,
    };
    let records: Vec<Record> = (0..count)
        .map(|index| Record {
            transactional: true,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: NO_PARTITION_LEADER_EPOCH,
            producer_id: producer,
            producer_epoch: epoch,
            sequence: sequence + index,
            timestamp_type: TimestampType::Creation,
            offset: i64::from(index),
            timestamp: 9,
            key: Some(bytes::Bytes::from_static(b"k")),
            value: Some(bytes::Bytes::from(format!("v{}", sequence + index))),
            headers: Default::default(),
        })
        .collect();
    let mut buf = bytes::BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        &records,
        &RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        },
    )?;
    Ok(buf.freeze())
}

/// A `read_committed` share group never gets aborted records: their offsets
/// are archived and left out of `acquired_records`, and only the abort
/// marker, at the aborted batch's last offset, is acquired for a gap ack.
#[test]
fn a_read_committed_group_never_gets_aborted_records() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    read_committed_case(&kafka_addr(&node))
}

/// The same on an `r2` topic, whose share state is in the metadata group.
/// Needs MinIO.
#[test]
fn an_r2_read_committed_group_never_gets_aborted_records() -> TestResult {
    if std::env::var("CAMUS_MINIO").ok().as_deref() != Some("1") {
        support::skipped("r2 read_committed share fetch; set CAMUS_MINIO=1");
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let node = r2_single(root.path())?;
    read_committed_case(&kafka_addr(&node))
}

/// One broker with an `r2` `TOPIC`, once its share state is logged.
fn r2_single(dir: &std::path::Path) -> Result<Node, Box<dyn std::error::Error>> {
    let node = Node::with(1, dir, preview());
    init(std::slice::from_ref(&node), &[1]);
    wait_settled(&[&node]);
    let addr = kafka_addr(&node);
    create_topic(&addr, "r2");
    partition_leader(&addr, None);
    wait_gauge(&node, "camus_share_metadata_logging")?;
    Ok(node)
}

fn read_committed_case(addr: &str) -> TestResult {
    let addr = addr.to_string();
    let topic = topic_id(&addr)?;
    set_group_config(&addr, "share.isolation.level", "read_committed")?;
    let mut a = Member::new(&addr, "member-a");
    assert_eq!(a.fetch(topic, &[], 0).error_code, 0);

    let mut stream = connect(&addr);
    let started = crate::txn::init_producer(&mut stream, 1, 60_000, None);
    assert_eq!(started.error_code, 0);
    let (producer, epoch) = (started.producer_id.0, started.producer_epoch);
    // Offset 0 committed, 1..=3 aborted (marker at 3), 4 committed.
    let mut sequence = 0;
    for (round, (count, commit)) in [(1, true), (3, false), (1, true)].into_iter().enumerate() {
        let base = 10 * (i32::try_from(round)? + 1);
        crate::txn::add_partition(&mut stream, base, producer, epoch);
        crate::txn::produce(
            &mut stream,
            base + 1,
            txn_batch(count, producer, epoch, sequence)?,
            producer,
        );
        crate::txn::end(&mut stream, base + 2, producer, epoch, commit);
        sequence += count;
    }
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let response = a.fetch(topic, &[], 200);
        got.extend(acquired(&response));
        if got.iter().any(|(_, last, _)| *last >= 4) {
            break;
        }
    }
    assert_eq!(got, vec![(0, 0, 1), (3, 4, 1)]);
    let settled = a.acknowledge(topic, &[(0, 0, ACCEPT), (3, 3, 0), (4, 4, ACCEPT)]);
    assert_eq!(ack_result(&settled), Some(0));
    Ok(())
}

/// The share metrics count what happened: acknowledgements by type,
/// acquired records, and requests.
#[test]
fn share_metrics_count_acknowledgements_and_records() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    settle_three(&addr, topic)?;
    let body = reqwest::blocking::get(format!("http://{}/metrics", node.http))?.text()?;
    let value = |series: &str| -> Option<u64> {
        body.lines()
            .find_map(|line| line.strip_prefix(series))
            .and_then(|rest| rest.trim().parse().ok())
    };
    for kind in ["accept", "release", "reject"] {
        let series = format!("camus_share_record_acknowledgements_total{{type=\"{kind}\"}} ");
        assert_eq!(value(&series), Some(1), "{kind}");
    }
    assert!(value("camus_share_acquired_records_total ").is_some_and(|n| n >= 3));
    assert!(value("camus_share_fetch_requests_total ").is_some_and(|n| n >= 2));
    assert!(value("camus_share_acknowledge_requests_total ").is_some_and(|n| n >= 1));
    assert_eq!(value("camus_share_partitions "), Some(1));
    Ok(())
}

/// While a metadata member has not said it applies share updates, an `r2`
/// topic is refused with a retriable error rather than served from memory.
#[test]
fn an_r2_topic_is_refused_until_metadata_logs_share_updates() -> TestResult {
    let root = tempfile::tempdir()?;
    let node = Node::with(
        1,
        root.path(),
        preview().env("CAMUS_FAILPOINT", "no-stamp-capability"),
    );
    init(std::slice::from_ref(&node), &[1]);
    wait_settled(&[&node]);
    let addr = kafka_addr(&node);
    create_topic(&addr, "r2");
    let topic = topic_id(&addr)?;
    let mut a = Member::unjoined(&addr, "member-a");
    let response = a.fetch(topic, &[], 0);
    assert_eq!(response.error_code, 0);
    let code = response
        .responses
        .first()
        .and_then(|topic| topic.partitions.first())
        .map(|partition| partition.error_code);
    assert_eq!(code, Some(LEADER_NOT_AVAILABLE));
    Ok(())
}

/// The metadata leader, which leads `r2` share-partitions, dies after the
/// acknowledgements; the new one rebuilds from the metadata log. Needs
/// MinIO.
#[test]
fn a_new_metadata_leader_rebuilds_r2_share_state() -> TestResult {
    if std::env::var("CAMUS_MINIO").ok().as_deref() != Some("1") {
        support::skipped("r2 share failover; set CAMUS_MINIO=1");
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let mut nodes: Vec<Node> = (1..=3)
        .map(|id| Node::with(id, &root.path().join(format!("node-{id}")), preview()))
        .collect();
    init(&nodes, &[1, 2, 3]);
    let meta = wait_settled(&nodes.iter().collect::<Vec<_>>());
    let leader = nodes
        .iter()
        .position(|node| node.id == meta)
        .ok_or("no metadata leader")?;
    let leader_addr = kafka_addr(&nodes[leader]);
    create_topic(&leader_addr, "r2");
    partition_leader(&leader_addr, None);
    for node in &nodes {
        wait_gauge(node, "camus_share_metadata_logging")?;
    }
    let topic = topic_id(&leader_addr)?;
    settle_three(&leader_addr, topic)?;

    nodes[leader].kill();
    // An r2 partition is led by the metadata leader: wait for one that is
    // not the broker just killed. Right after the kill the survivors still
    // agree on it, so waiting for agreement alone is not enough.
    let survivor = nodes
        .iter()
        .find(|node| node.id != meta)
        .ok_or("no survivor")?;
    let (_, new_leader) = partition_leader(&kafka_addr(survivor), Some(meta));
    let mut c = Member::new(&new_leader, "member-c");
    assert_eq!(
        fetch_until(&mut c, topic, Duration::from_secs(20))?,
        vec![(1, 1, 2)]
    );
    Ok(())
}

const NON_EMPTY_GROUP: i16 = 68;
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;

/// One `ShareGroupHeartbeat` v1 for `member` of `workers`: join with epoch
/// 0, leave with -1. Retries while share groups are not served yet.
fn heartbeat(
    addr: &str,
    member: &'static str,
    epoch: i32,
) -> Result<i16, Box<dyn std::error::Error>> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let mut stream = connect(addr);
        let request = ShareGroupHeartbeatRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str(GROUP)))
            .with_member_id(StrBytes::from_static_str(member))
            .with_member_epoch(epoch)
            .with_subscribed_topic_names(
                (epoch == 0).then(|| vec![TopicName(StrBytes::from_static_str(TOPIC))]),
            );
        send(&mut stream, ApiKey::ShareGroupHeartbeat, 1, &request);
        let code = recv::<ShareGroupHeartbeatResponse>(&mut stream, 1).error_code;
        if code != COORDINATOR_NOT_AVAILABLE || Instant::now() > deadline {
            return Ok(code);
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// `workers`' described `(start, lag)` for partition 0 of `TOPIC`.
fn described(addr: &str) -> Result<(i64, i64), Box<dyn std::error::Error>> {
    let mut stream = connect(addr);
    let request = DescribeShareGroupOffsetsRequest::default().with_groups(vec![
        DescribeShareGroupOffsetsRequestGroup::default()
            .with_group_id(GroupId(StrBytes::from_static_str(GROUP)))
            .with_topics(Some(vec![DescribeShareGroupOffsetsRequestTopic::default()
                .with_topic_name(TopicName(StrBytes::from_static_str(TOPIC)))
                .with_partitions(vec![0])])),
    ]);
    send(&mut stream, ApiKey::DescribeShareGroupOffsets, 1, &request);
    let response = recv::<DescribeShareGroupOffsetsResponse>(&mut stream, 1);
    let group = response.groups.first().ok_or("no group")?;
    if group.error_code != 0 {
        return Err(format!("describe failed: {}", group.error_code).into());
    }
    let partition = group
        .topics
        .first()
        .and_then(|topic| topic.partitions.first())
        .ok_or("no partition")?;
    Ok((partition.start_offset, partition.lag))
}

/// Poll describe until it reports `want`, since owners publish summaries
/// every few seconds.
fn described_until(addr: &str, want: (i64, i64)) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let got = described(addr)?;
        if got == want {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!("described {got:?}, wanted {want:?}").into());
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// `AlterShareGroupOffsets` on partition 0: `(top-level, partition)` codes.
fn alter(addr: &str, start: i64) -> (i16, Option<i16>) {
    let mut stream = connect(addr);
    let request = AlterShareGroupOffsetsRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(GROUP)))
        .with_topics(vec![AlterShareGroupOffsetsRequestTopic::default()
            .with_topic_name(TopicName(StrBytes::from_static_str(TOPIC)))
            .with_partitions(vec![
                AlterShareGroupOffsetsRequestPartition::default()
                    .with_partition_index(0)
                    .with_start_offset(start),
            ])]);
    send(&mut stream, ApiKey::AlterShareGroupOffsets, 0, &request);
    let response = recv::<AlterShareGroupOffsetsResponse>(&mut stream, 0);
    let partition = response
        .responses
        .first()
        .and_then(|topic| topic.partitions.first())
        .map(|partition| partition.error_code);
    (response.error_code, partition)
}

/// `DeleteShareGroupOffsets` on `TOPIC`: `(top-level, topic code, message)`.
fn delete_offsets(addr: &str) -> (i16, Option<i16>, Option<String>) {
    let mut stream = connect(addr);
    let request = DeleteShareGroupOffsetsRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(GROUP)))
        .with_topics(vec![DeleteShareGroupOffsetsRequestTopic::default()
            .with_topic_name(TopicName(StrBytes::from_static_str(TOPIC)))]);
    send(&mut stream, ApiKey::DeleteShareGroupOffsets, 0, &request);
    let response = recv::<DeleteShareGroupOffsetsResponse>(&mut stream, 0);
    let topic = response.responses.first();
    (
        response.error_code,
        topic.map(|topic| topic.error_code),
        topic.and_then(|topic| topic.error_message.as_ref().map(|text| text.to_string())),
    )
}

/// Describe reports the start offset and the lag after acknowledgements:
/// the high watermark less the start and the finished records past it.
#[test]
fn describe_reports_the_start_and_the_lag() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    assert_eq!(described(&addr)?, (-1, -1), "no state yet");
    // 0 accepted, 1 released, 2 rejected: the start is 1, and 2 is finished.
    settle_three(&addr, topic)?;
    assert_eq!(produce(&addr, "four").0, 0);
    // High watermark 4, start 1, one finished past it.
    described_until(&addr, (1, 2))?;
    Ok(())
}

/// Alter is refused while a member is joined; on an empty group it moves
/// the start, and the next fetch begins there.
#[test]
fn alter_moves_the_start_of_an_empty_group() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    for value in ["a", "b", "c", "d", "e"] {
        assert_eq!(produce(&addr, value).0, 0);
    }
    assert_eq!(heartbeat(&addr, "member-a", 0)?, 0);
    assert_eq!(alter(&addr, 3).0, NON_EMPTY_GROUP);
    assert_eq!(heartbeat(&addr, "member-a", -1)?, 0);
    assert_eq!(alter(&addr, 3), (0, Some(0)));
    described_until(&addr, (3, 2))?;
    let mut a = Member::new(&addr, "member-b");
    assert_eq!(
        fetch_until(&mut a, topic, Duration::from_secs(10))?,
        vec![(3, 4, 1)]
    );
    Ok(())
}

/// Alter on a group that does not exist creates it, as Kafka does.
#[test]
fn alter_creates_a_missing_group() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    for value in ["a", "b", "c"] {
        assert_eq!(produce(&addr, value).0, 0);
    }
    assert_eq!(alter(&addr, 1), (0, Some(0)));
    let mut a = Member::new(&addr, "member-a");
    assert_eq!(
        fetch_until(&mut a, topic, Duration::from_secs(10))?,
        vec![(1, 2, 1)]
    );
    Ok(())
}

/// Delete forgets the group's state on a topic: the next fetch starts at
/// share.auto.offset.reset. A topic the group never read is refused.
#[test]
fn delete_restarts_the_group_at_its_reset_policy() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    assert_eq!(heartbeat(&addr, "member-a", 0)?, 0);
    assert_eq!(heartbeat(&addr, "member-a", -1)?, 0);
    let (_, code, message) = delete_offsets(&addr);
    assert_eq!(code, Some(UNKNOWN_TOPIC_OR_PARTITION));
    assert_eq!(
        message.as_deref(),
        Some("There is no offset information to delete.")
    );

    set_group_config(&addr, "share.auto.offset.reset", "earliest")?;
    settle_three(&addr, topic)?;
    described_until(&addr, (1, 1))?;
    assert_eq!(delete_offsets(&addr), (0, Some(0), None));
    described_until(&addr, (-1, -1))?;
    let mut b = Member::new(&addr, "member-b");
    assert_eq!(
        fetch_until(&mut b, topic, Duration::from_secs(10))?,
        vec![(0, 2, 1)],
        "everything again, never delivered"
    );
    Ok(())
}

/// A share group deleted and created again under the same id starts fresh,
/// never at its predecessor's position.
#[test]
fn a_share_group_created_again_starts_fresh() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = logged_single(dir.path())?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    assert_eq!(heartbeat(&addr, "member-a", 0)?, 0);
    assert_eq!(heartbeat(&addr, "member-a", -1)?, 0);
    set_group_config(&addr, "share.auto.offset.reset", "earliest")?;
    settle_three(&addr, topic)?;
    let mut stream = connect(&addr);
    send(
        &mut stream,
        ApiKey::DeleteGroups,
        2,
        &DeleteGroupsRequest::default()
            .with_groups_names(vec![GroupId(StrBytes::from_static_str(GROUP))]),
    );
    let deleted = recv::<DeleteGroupsResponse>(&mut stream, 2);
    assert_eq!(
        deleted.results.first().map(|result| result.error_code),
        Some(0)
    );

    assert_eq!(heartbeat(&addr, "member-c", 0)?, 0);
    set_group_config(&addr, "share.auto.offset.reset", "earliest")?;
    let mut c = Member::new(&addr, "member-c");
    assert_eq!(
        fetch_until(&mut c, topic, Duration::from_secs(10))?,
        vec![(0, 2, 1)],
        "the new group starts at the log start"
    );
    Ok(())
}

/// The gauge `name` on `node`, once it reads `want`.
fn wait_gauge_at(node: &Node, name: &str, want: u64) -> Result<(), Box<dyn std::error::Error>> {
    let prefix = format!("{name} ");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let body = reqwest::blocking::get(format!("http://{}/metrics", node.http))
            .ok()
            .and_then(|response| response.text().ok())
            .unwrap_or_default();
        let value = body
            .lines()
            .find_map(|line| line.strip_prefix(prefix.as_str()))
            .and_then(|value| value.trim().parse::<u64>().ok());
        if value == Some(want) {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err(format!("{name} is {value:?}, wanted {want}").into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The sweep removes share state an offset delete replaced, and keeps the
/// live state.
#[test]
fn the_sweep_removes_replaced_share_state() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = single(dir.path(), preview().env("CAMUS_SHARE_SWEEP_MS", "300"));
    wait_share_logging(&node)?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    // Delete needs the group to exist and be empty.
    assert_eq!(heartbeat(&addr, "member-a", 0)?, 0);
    assert_eq!(heartbeat(&addr, "member-a", -1)?, 0);
    set_group_config(&addr, "share.auto.offset.reset", "earliest")?;
    settle_three(&addr, topic)?;
    wait_gauge_at(&node, "camus_share_logged_partitions", 1)?;
    described_until(&addr, (1, 1))?;
    assert_eq!(delete_offsets(&addr), (0, Some(0), None));
    // A fetch after the delete logs the partition under its new name.
    let mut b = Member::new(&addr, "member-b");
    let got = fetch_until(&mut b, topic, Duration::from_secs(10))?;
    assert!(!got.is_empty());
    let first = got.first().map(|range| range.0).unwrap_or(-1);
    b.acknowledge(topic, &[(first, first, ACCEPT)]);
    // The replaced state goes; the live state stays.
    wait_gauge_at(&node, "camus_share_swept_partitions_total", 1)?;
    wait_gauge_at(&node, "camus_share_logged_partitions", 1)?;
    Ok(())
}

/// An empty share group keeps its position past offset retention: it has no
/// committed offsets, and its record holds the incarnation its state is
/// logged under, so it never expires, as in Kafka.
#[test]
fn an_empty_share_group_survives_offset_retention() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = single(
        dir.path(),
        preview()
            .env("CAMUS_OFFSETS_RETENTION_MS", "300")
            .env("CAMUS_OFFSETS_RETENTION_CHECK_INTERVAL_MS", "100"),
    );
    wait_share_logging(&node)?;
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    set_group_config(&addr, "share.auto.offset.reset", "earliest")?;
    settle_three(&addr, topic)?;
    // Several retention passes with the group empty.
    std::thread::sleep(Duration::from_secs(2));
    let mut c = Member::new(&addr, "member-c");
    assert_eq!(
        fetch_until(&mut c, topic, Duration::from_secs(10))?,
        vec![(1, 1, 2)],
        "only the released record, as before"
    );
    Ok(())
}

/// librdkafka's preview share consumer (2.15 and later), built from
/// `tests/c/share_roundtrip.c` with `pkg-config rdkafka`. `None` when
/// librdkafka is missing or older, so the test skips.
fn librdkafka_share_consumer(out: &std::path::Path) -> Option<std::path::PathBuf> {
    let version = std::process::Command::new("pkg-config")
        .args(["--modversion", "rdkafka"])
        .output()
        .ok()?;
    let version = String::from_utf8_lossy(&version.stdout).trim().to_string();
    let mut parts = version
        .split('.')
        .map(|part| part.parse::<u32>().unwrap_or(0));
    let (major, minor) = (parts.next()?, parts.next()?);
    if (major, minor) < (2, 15) {
        return None;
    }
    let flags = std::process::Command::new("pkg-config")
        .args(["--cflags", "--libs", "rdkafka"])
        .output()
        .ok()?;
    let flags = String::from_utf8_lossy(&flags.stdout).to_string();
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/c/share_roundtrip.c");
    let binary = out.join("share_roundtrip");
    let built = std::process::Command::new("cc")
        .arg(&source)
        .arg("-o")
        .arg(&binary)
        .args(flags.split_whitespace())
        .status()
        .ok()?;
    built.success().then_some(binary)
}

/// Two librdkafka share consumers on one partition read every record
/// exactly once between them (ADR 0026).
#[test]
fn librdkafka_share_consumers_read_every_record_once() -> TestResult {
    let dir = tempfile::tempdir()?;
    let Some(consumer) = librdkafka_share_consumer(dir.path()) else {
        support::skipped("librdkafka share consumer; needs librdkafka 2.15+ and pkg-config");
        return Ok(());
    };
    let node = logged_single(&dir.path().join("broker"))?;
    let addr = kafka_addr(&node);
    let produced: Vec<String> = (0..20).map(|index| format!("rec-{index}")).collect();
    for value in &produced {
        assert_eq!(produce(&addr, value).0, 0);
    }
    set_group_config(&addr, "share.auto.offset.reset", "earliest")?;
    let children = (0..2)
        .map(|_| {
            std::process::Command::new(&consumer)
                .args([addr.as_str(), TOPIC, GROUP, "20", "8"])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut read = Vec::new();
    let mut errors = String::new();
    for child in children {
        let output = child.wait_with_output()?;
        read.extend(
            String::from_utf8_lossy(&output.stdout)
                .lines()
                .filter(|line| line.starts_with("rec-"))
                .map(str::to_string),
        );
        errors.push_str(&String::from_utf8_lossy(&output.stderr));
    }
    read.sort();
    let mut want = produced;
    want.sort();
    assert_eq!(read, want, "every record exactly once:\n{errors}");
    Ok(())
}
