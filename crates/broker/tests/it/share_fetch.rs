//! KIP-932 share fetch, step 2 of ADR 0026, served as a preview with
//! `CAMUS_SHARE_FETCH_PREVIEW=1`: members acquire records with `ShareFetch`,
//! settle them with `ShareAcknowledge`, and a released or abandoned record
//! goes to another member with its delivery count raised.

use std::net::TcpStream;
use std::time::{Duration, Instant};

use crate::support;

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
use camus_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, GroupId, IncrementalAlterConfigsRequest,
    MetadataRequest, ShareAcknowledgeRequest, ShareFetchRequest, TopicName,
};
use camus_protocol::protocol::StrBytes;
use support::{connect, kafka_addr, produce, recv, send, single, Opts, TOPIC};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error>>;
/// `(first, last, delivery count)` of each acquired range.
type Ranges = Vec<(i64, i64, i16)>;

const GROUP: &str = "workers";
const ACCEPT: i8 = 1;
const RELEASE: i8 = 2;
const REJECT: i8 = 3;
const UNSUPPORTED_VERSION: i16 = 35;
const INVALID_REQUEST: i16 = 42;
const INVALID_RECORD_STATE: i16 = 121;
const SHARE_SESSION_NOT_FOUND: i16 = 122;
const INVALID_SHARE_SESSION_EPOCH: i16 = 123;

fn preview() -> Opts {
    Opts::default().env("CAMUS_SHARE_FETCH_PREVIEW", "1")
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
    fn new(addr: &str, id: &'static str) -> Self {
        Self {
            stream: connect(addr),
            id,
            epoch: 0,
        }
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
    let node = single(dir.path(), preview());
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
    let node = single(dir.path(), preview());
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

#[test]
fn share_fetch_stays_unadvertised() -> TestResult {
    // With the preview on, it is served but not listed.
    let dir = tempfile::tempdir()?;
    let node = single(dir.path(), preview());
    let addr = kafka_addr(&node);
    let mut stream = connect(&addr);
    send(
        &mut stream,
        ApiKey::ApiVersions,
        3,
        &ApiVersionsRequest::default(),
    );
    let versions = recv::<ApiVersionsResponse>(&mut stream, 3);
    for key in [ApiKey::ShareFetch, ApiKey::ShareAcknowledge] {
        assert!(
            !versions
                .api_keys
                .iter()
                .any(|api| api.api_key == key as i16),
            "{key:?} is advertised"
        );
    }
    drop(node);

    // Without it, it is not served.
    let dir = tempfile::tempdir()?;
    let node = single(dir.path(), Opts::default());
    let addr = kafka_addr(&node);
    let topic = topic_id(&addr)?;
    let mut member = Member::new(&addr, "member-a");
    assert_eq!(member.fetch(topic, &[], 0).error_code, UNSUPPORTED_VERSION);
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
    let node = single(dir.path(), preview());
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
