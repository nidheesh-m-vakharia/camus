//! `clock.stamps` turns on per-batch clock stamps in WAL shards (ADR 0018,
//! phase 3). With it on, every appended batch is counted as stamped, or as
//! unstamped when the host gives no clock reading, which is the case off
//! Linux with glibc. With it off, nothing is counted and nothing changes.

use crate::support;

use support::{kafka_addr, produce, single, Opts};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// The unlabelled series `name` on the broker at `http`.
fn series(http: &str, name: &str) -> Result<u64, Box<dyn std::error::Error>> {
    let metrics = reqwest::blocking::Client::new()
        .get(format!("http://{http}/metrics"))
        .send()?
        .text()?;
    Ok(metrics
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .ok_or_else(|| format!("no series {name}"))?
        .parse()?)
}

/// Stamped plus unstamped batches on the broker at `http`.
fn counted(http: &str) -> Result<u64, Box<dyn std::error::Error>> {
    let metrics = reqwest::blocking::Client::new()
        .get(format!("http://{http}/metrics"))
        .send()?
        .text()?;
    let mut total = 0;
    for name in [
        "camus_wal_stamped_batches_total",
        "camus_wal_unstamped_batches_total",
    ] {
        total += metrics
            .lines()
            .find_map(|line| line.strip_prefix(&format!("{name} ")))
            .ok_or_else(|| format!("no series {name}"))?
            .parse::<u64>()?;
    }
    Ok(total)
}

#[test]
fn stamps_count_every_batch_only_when_turned_on() -> TestResult {
    let on_dir = tempfile::tempdir()?;
    let on = single(
        on_dir.path(),
        Opts::default().env("CAMUS_CLOCK_STAMPS", "true"),
    );
    let off_dir = tempfile::tempdir()?;
    let off = single(off_dir.path(), Opts::default());
    // The shard stamps once its members, here this broker alone, have said
    // in metadata that they read stamped entries.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while series(&on.http, "camus_wal_stamping_shards")? == 0 {
        if std::time::Instant::now() > deadline {
            return Err("the shard never started stamping".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    for node in [&on, &off] {
        let addr = kafka_addr(node);
        for at in 0..5 {
            assert_eq!(produce(&addr, &format!("record-{at}")), (0, at));
        }
    }
    assert_eq!(
        counted(&on.http)?,
        5,
        "every batch is stamped or counted unstamped"
    );
    assert_eq!(
        counted(&off.http)?,
        0,
        "nothing is stamped with the setting off"
    );
    assert_eq!(series(&off.http, "camus_wal_stamping_shards")?, 0);
    Ok(())
}

/// A shard does not stamp while one of its members has not said it reads
/// stamped entries, as a broker on an older release never does, and starts
/// once every member has.
#[test]
fn a_shard_with_an_older_member_does_not_stamp() -> TestResult {
    let dirs = [
        tempfile::tempdir()?,
        tempfile::tempdir()?,
        tempfile::tempdir()?,
    ];
    let opts = |older: bool| {
        let opts = Opts::default().env("CAMUS_CLOCK_STAMPS", "true");
        if older {
            opts.env("CAMUS_FAILPOINT", "no-stamp-capability")
        } else {
            opts
        }
    };
    let mut nodes: Vec<support::Node> = dirs
        .iter()
        .zip(1..)
        .map(|(dir, id)| support::Node::with(id, dir.path(), opts(id == 3)))
        .collect();
    support::init(&nodes, &[1, 2, 3]);
    support::wait_settled(&nodes.iter().collect::<Vec<_>>());
    let stamping = |nodes: &[support::Node]| -> Result<u64, Box<dyn std::error::Error>> {
        let mut total = 0;
        for node in nodes {
            total += series(&node.http, "camus_wal_stamping_shards")?;
        }
        Ok(total)
    };
    // Every broker but the older one has said so: give that time to land.
    std::thread::sleep(std::time::Duration::from_secs(4));
    assert_eq!(
        stamping(&nodes)?,
        0,
        "an older member keeps the shard unstamped"
    );
    for node in &nodes {
        assert_eq!(
            series(&node.http, "camus_stamped_objects")?,
            0,
            "an older member keeps objects unstamped"
        );
    }

    let older = nodes.get_mut(2).ok_or("three nodes")?;
    older.restart_with(opts(false));
    support::wait_settled(&nodes.iter().collect::<Vec<_>>());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while stamping(&nodes)? == 0 {
        if std::time::Instant::now() > deadline {
            return Err("the shard never started stamping after the upgrade".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    Ok(())
}

/// The frontier under `key` on the broker at `http`, once one is written.
fn frontier(http: &str, key: &str) -> Result<Option<i64>, Box<dyn std::error::Error>> {
    Ok(support::read_key(http, key)
        .map(|raw| raw.parse::<i64>())
        .transpose()?)
}

/// Wait until the frontier under `key` passes `above`, returning it.
fn frontier_past(http: &str, key: &str, above: i64) -> Result<i64, Box<dyn std::error::Error>> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        if let Some(at) = frontier(http, key)?.filter(|at| *at > above) {
            return Ok(at);
        }
        if std::time::Instant::now() > deadline {
            return Err(format!("{key} never passed {above}").into());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

/// Unix microseconds now.
fn now_us() -> Result<i64, Box<dyn std::error::Error>> {
    Ok(i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_micros(),
    )?)
}

/// A WAL shard's frontier stops below a batch that cannot upload, while the
/// `r2` frontier, with nothing buffered, follows the clock.
#[test]
fn a_frontier_holds_below_an_unsealed_batch() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = single(
        dir.path(),
        Opts::default()
            .s3("http://127.0.0.1:9")
            .env("CAMUS_CLOCK_STAMPS", "true")
            .env("CAMUS_FAILPOINT", "assumed-clock"),
    );
    let wal = camus_metadata::frontier_key(Some(0));
    let r2 = camus_metadata::frontier_key(None);
    let started = now_us()?;
    frontier_past(&node.http, &wal, started)?;
    frontier_past(&node.http, &r2, started)?;

    let addr = kafka_addr(&node);
    assert_eq!(produce(&addr, "stuck"), (0, 0));
    // The assumed bound is 1 ms: the batch's stamp is at most this.
    let stamped_by = now_us()? + 1_000;
    let reports = series(&node.http, "camus_frontier_reports_total")?;
    frontier_past(&node.http, &r2, stamped_by)?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while series(&node.http, "camus_frontier_reports_total")? < reports + 4 {
        if std::time::Instant::now() > deadline {
            return Err("frontier reports stopped".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let held = frontier(&node.http, &wal)?.ok_or("no wal frontier")?;
    assert!(
        held <= stamped_by,
        "the wal frontier {held} passed the unsealed batch, stamped by {stamped_by}"
    );
    Ok(())
}

/// Produce `value` to `topic` partition 0, returning the error code.
fn produce_to(addr: &str, topic: &'static str, value: &str) -> i16 {
    use camus_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    use camus_protocol::messages::produce_response::ProduceResponse;
    use camus_protocol::messages::{ApiKey, ProduceRequest, TopicName};
    use camus_protocol::protocol::StrBytes;
    let mut stream = support::connect(addr);
    let mut data = TopicProduceData::default();
    data.name = TopicName(StrBytes::from_static_str(topic));
    data.partition_data = vec![PartitionProduceData::default()
        .with_index(0)
        .with_records(Some(support::batch(value)))];
    support::send(
        &mut stream,
        ApiKey::Produce,
        9,
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![data]),
    );
    support::recv::<ProduceResponse>(&mut stream, 9).responses[0].partition_responses[0].error_code
}

/// With every broker reading stamped objects, `wal` and `r2` uploads write
/// footer version 2 with each batch's stamp, and publish each extent with
/// the range of its batches' stamps.
#[test]
fn uploads_carry_stamps_into_footers_and_extents() -> TestResult {
    if std::env::var("CAMUS_MINIO").ok().as_deref() != Some("1") {
        support::skipped("stamped objects test; set CAMUS_MINIO=1");
        return Ok(());
    }
    let prefix = format!("stamped-objects-{}/", std::process::id());
    let dir = tempfile::tempdir()?;
    let node = single(
        dir.path(),
        Opts::default()
            .env("CAMUS_CLOCK_STAMPS", "true")
            .env("CAMUS_FAILPOINT", "assumed-clock")
            .env("CAMUS_S3_PREFIX", &prefix),
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while series(&node.http, "camus_stamped_objects")? == 0
        || series(&node.http, "camus_wal_stamping_shards")? == 0
    {
        if std::time::Instant::now() > deadline {
            return Err("stamping never started".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let addr = kafka_addr(&node);
    support::create_topic_named(&addr, "events", "r2", 1);
    for at in 0..5 {
        assert_eq!(produce(&addr, &format!("wal-{at}")), (0, at));
        assert_eq!(produce_to(&addr, "events", &format!("r2-{at}")), 0);
    }
    support::wait_sealed(&node.http, 5);

    let bucket = camus_storage::Bucket::connect(&camus_storage::BucketConfig {
        endpoint: "http://127.0.0.1:9100".into(),
        bucket: "camus".into(),
        region: "us-east-1".into(),
        access_key: "camus".into(),
        secret_key: "camus-dev-secret".into(),
        prefix,
        virtual_hosted: false,
    })?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut highest = i64::MIN;
    for topic in [support::TOPIC, "events"] {
        let raw = support::read_key(&node.http, &camus_metadata::topic_storage_key(topic))
            .ok_or("no topic")?;
        let id = camus_metadata::parse_topic(&raw)?.id;
        let extents = support::scan_keys(&node.http, &format!("ext/{id}/"));
        assert!(!extents.is_empty(), "{topic} has extents");
        for (_, raw) in extents {
            let extent: camus_metadata::Extent = serde_json::from_str(&raw)?;
            let stamps = extent
                .stamps
                .ok_or_else(|| format!("{topic} extent unstamped: {raw}"))?;
            assert!(stamps.min <= stamps.max);
            let (body, _) = runtime.block_on(bucket.get_tail(&extent.key, 64 << 20))?;
            let footer = camus_uploader::decode_footer(&body)?;
            assert!(
                footer.iter().all(|entry| entry.stamp.is_some()),
                "{topic}: every footer entry is stamped"
            );
            highest = highest.max(stamps.max);
        }
    }
    // Every batch is published, so both frontiers move past their stamps.
    for key in [
        camus_metadata::frontier_key(Some(0)),
        camus_metadata::frontier_key(None),
    ] {
        frontier_past(&node.http, &key, highest)?;
    }
    Ok(())
}

/// Set `name` to `value` on `topic` through `IncrementalAlterConfigs`.
fn set_config(
    addr: &str,
    topic: &'static str,
    name: &'static str,
    value: &'static str,
) -> Result<(), Box<dyn std::error::Error>> {
    use camus_protocol::messages::incremental_alter_configs_request::{
        AlterConfigsResource, AlterableConfig,
    };
    use camus_protocol::messages::incremental_alter_configs_response::IncrementalAlterConfigsResponse;
    use camus_protocol::messages::{ApiKey, IncrementalAlterConfigsRequest};
    use camus_protocol::protocol::StrBytes;
    let mut stream = support::connect(addr);
    let mut resource = AlterConfigsResource::default();
    resource.resource_type = 2;
    resource.resource_name = StrBytes::from_static_str(topic);
    resource.configs = vec![AlterableConfig::default()
        .with_name(StrBytes::from_static_str(name))
        .with_config_operation(0)
        .with_value(Some(StrBytes::from_static_str(value)))];
    support::send(
        &mut stream,
        ApiKey::IncrementalAlterConfigs,
        1,
        &IncrementalAlterConfigsRequest::default().with_resources(vec![resource]),
    );
    let response = support::recv::<IncrementalAlterConfigsResponse>(&mut stream, 1);
    let code = response
        .responses
        .first()
        .map(|result| result.error_code)
        .ok_or("no result")?;
    if code != 0 {
        return Err(format!("setting {name} on {topic}: {code}").into());
    }
    Ok(())
}

/// With `mirror.commit.wait`, every acked produce to a `wal` or an `r2`
/// topic is held until the clock's earliest has passed its stamp. A topic
/// without it never waits.
#[test]
fn a_waiting_topic_holds_each_ack_until_the_clock_passes_its_stamp() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = single(
        dir.path(),
        Opts::default()
            .env("CAMUS_CLOCK_STAMPS", "true")
            .env("CAMUS_FAILPOINT", "assumed-clock"),
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while series(&node.http, "camus_wal_stamping_shards")? == 0 {
        if std::time::Instant::now() > deadline {
            return Err("the shard never started stamping".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let addr = kafka_addr(&node);
    // Not waiting: no ack is held.
    for at in 0..3 {
        assert_eq!(produce(&addr, &format!("plain-{at}")), (0, at));
    }
    assert_eq!(series(&node.http, "camus_mirror_commit_waits_total")?, 0);

    set_config(&addr, support::TOPIC, "mirror.commit.wait", "true")?;
    for at in 3..6 {
        assert_eq!(produce(&addr, &format!("waited-{at}")), (0, at));
    }
    assert_eq!(series(&node.http, "camus_mirror_commit_waits_total")?, 3);
    // An `r2` ack needs the upload.
    if std::env::var("CAMUS_MINIO").ok().as_deref() == Some("1") {
        support::create_topic_named(&addr, "events", "r2", 1);
        set_config(&addr, "events", "mirror.commit.wait", "true")?;
        assert_eq!(produce_to(&addr, "events", "r2-waited"), 0);
        assert_eq!(series(&node.http, "camus_mirror_commit_waits_total")?, 4);
    }
    Ok(())
}

/// One idempotent batch of `value` from `producer` at `sequence`.
fn idempotent_batch(
    value: &str,
    producer: i64,
    epoch: i16,
    sequence: i32,
) -> Result<bytes::Bytes, Box<dyn std::error::Error>> {
    use camus_protocol::records::{
        Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
    };
    let records = vec![Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: -1,
        producer_id: producer,
        producer_epoch: epoch,
        sequence,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        timestamp: 9,
        key: Some(bytes::Bytes::from_static(b"k")),
        value: Some(bytes::Bytes::copy_from_slice(value.as_bytes())),
        headers: Default::default(),
    }];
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

/// Produce `batch` to `topic` partition 0: `(error code, base offset)`.
fn produce_raw(addr: &str, topic: &'static str, batch: bytes::Bytes) -> (i16, i64) {
    use camus_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
    use camus_protocol::messages::produce_response::ProduceResponse;
    use camus_protocol::messages::{ApiKey, ProduceRequest, TopicName};
    use camus_protocol::protocol::StrBytes;
    let mut stream = support::connect(addr);
    let mut data = TopicProduceData::default();
    data.name = TopicName(StrBytes::from_static_str(topic));
    data.partition_data = vec![PartitionProduceData::default()
        .with_index(0)
        .with_records(Some(batch))];
    support::send(
        &mut stream,
        ApiKey::Produce,
        9,
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![data]),
    );
    let response = support::recv::<ProduceResponse>(&mut stream, 9);
    let partition = &response.responses[0].partition_responses[0];
    (partition.error_code, partition.base_offset)
}

/// An idempotent retry on a waiting `r2` topic is acked at the original's
/// offset, and waits too: on the original's extent stamp, which a new
/// leader's fresh stamp could be below.
#[test]
fn an_r2_replay_on_a_waiting_topic_still_waits() -> TestResult {
    if std::env::var("CAMUS_MINIO").ok().as_deref() != Some("1") {
        support::skipped("r2 replay wait test; set CAMUS_MINIO=1");
        return Ok(());
    }
    use camus_protocol::messages::{ApiKey, InitProducerIdRequest, InitProducerIdResponse};
    let dir = tempfile::tempdir()?;
    let node = single(
        dir.path(),
        Opts::default()
            .env("CAMUS_CLOCK_STAMPS", "true")
            .env("CAMUS_FAILPOINT", "assumed-clock")
            .env(
                "CAMUS_S3_PREFIX",
                &format!("r2-replay-{}/", std::process::id()),
            ),
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while series(&node.http, "camus_stamped_objects")? == 0 {
        if std::time::Instant::now() > deadline {
            return Err("stamped objects never opened".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let addr = kafka_addr(&node);
    support::create_topic_named(&addr, "events", "r2", 1);
    set_config(&addr, "events", "mirror.commit.wait", "true")?;
    let mut stream = support::connect(&addr);
    support::send(
        &mut stream,
        ApiKey::InitProducerId,
        4,
        &InitProducerIdRequest::default().with_transaction_timeout_ms(60_000),
    );
    let started = support::recv::<InitProducerIdResponse>(&mut stream, 4);
    assert_eq!(started.error_code, 0);
    let batch = idempotent_batch("once", started.producer_id.0, started.producer_epoch, 0)?;
    assert_eq!(produce_raw(&addr, "events", batch.clone()), (0, 0));
    let waits = series(&node.http, "camus_mirror_commit_waits_total")?;
    assert_eq!(produce_raw(&addr, "events", batch), (0, 0), "a replay");
    assert_eq!(
        series(&node.http, "camus_mirror_commit_waits_total")?,
        waits + 1,
        "the replay waited"
    );
    Ok(())
}
