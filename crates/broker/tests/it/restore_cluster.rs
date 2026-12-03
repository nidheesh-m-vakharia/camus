//! Wipe the broker disk and rebuild sealed data plus snapshot metadata from
//! object storage.

use crate::support;

use std::time::Duration;

use support::{
    create_wal_topic, init, kafka_addr, produce, read_all, read_key, wait_sealed, Node, Opts,
};

#[test]
fn a_wiped_disk_restores_sealed_data_and_snapshot_metadata() {
    if std::env::var("CAMUS_MINIO").ok().as_deref() != Some("1") {
        support::skipped("cluster restore test; set CAMUS_MINIO=1");
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let prefix = format!("restore-{}/", std::process::id());
    let opts = Opts::default()
        .env("CAMUS_META_SNAPSHOT_MS", "200")
        .env("CAMUS_S3_PREFIX", &prefix);
    let node = Node::with(1, root.path(), opts.clone());
    init(std::slice::from_ref(&node), &[1]);
    let client = reqwest::blocking::Client::new();
    let written = client
        .post(format!("http://{}/admin/write", node.http))
        .json(&serde_json::json!({"key": "snap-probe", "value": "kept"}))
        .send()
        .unwrap();
    assert!(written.status().is_success(), "{}", written.text().unwrap());
    create_wal_topic(&kafka_addr(&node));
    let (code, offset) = produce(&kafka_addr(&node), "sealed");
    assert_eq!(code, 0, "produce failed");
    assert_eq!(offset, 0);
    wait_sealed(&node.http, 1);
    std::thread::sleep(Duration::from_secs(2));

    let dir = node.dir.clone();
    drop(node);
    std::fs::remove_dir_all(&dir).unwrap();
    let node = Node::with(1, &dir, opts);
    init(std::slice::from_ref(&node), &[1]);

    let restored = client
        .post(format!("http://{}/admin/restore-cluster", node.http))
        .json(&serde_json::json!({"i_accept_data_loss": true}))
        .send()
        .unwrap();
    assert!(
        restored.status().is_success(),
        "{}",
        restored.text().unwrap()
    );
    assert_eq!(read_key(&node.http, "snap-probe").as_deref(), Some("kept"));
    assert_eq!(read_all(&kafka_addr(&node), 1), vec!["sealed".to_string()]);
}

/// The unlabelled series `name` on the broker at `http`.
fn series(http: &str, name: &str) -> Result<u64, Box<dyn std::error::Error>> {
    let metrics = reqwest::blocking::get(format!("http://{http}/metrics"))?.text()?;
    Ok(metrics
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .ok_or_else(|| format!("no series {name}"))?
        .parse()?)
}

/// Wait until `series` on `http` reads at least `at_least`.
fn wait_series(http: &str, name: &str, at_least: u64) -> Result<u64, Box<dyn std::error::Error>> {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let value = series(http, name)?;
        if value >= at_least {
            return Ok(value);
        }
        if std::time::Instant::now() > deadline {
            return Err(format!("{name} stayed at {value}").into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// With stamped objects on, extents a restore rebuilds from footers take
/// back the stamps the footers kept (ADR 0018, phase 3).
#[test]
fn a_restore_restamps_extents_from_their_footers() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("CAMUS_MINIO").ok().as_deref() != Some("1") {
        support::skipped("stamped restore test; set CAMUS_MINIO=1");
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let prefix = format!("restore-stamps-{}/", std::process::id());
    let opts = Opts::default()
        .env("CAMUS_META_SNAPSHOT_MS", "3000")
        .env("CAMUS_S3_PREFIX", &prefix)
        .env("CAMUS_CLOCK_STAMPS", "true")
        .env("CAMUS_FAILPOINT", "assumed-clock");
    let node = Node::with(1, root.path(), opts.clone());
    init(std::slice::from_ref(&node), &[1]);
    wait_series(&node.http, "camus_stamped_objects", 1)?;
    wait_series(&node.http, "camus_wal_stamping_shards", 1)?;
    create_wal_topic(&kafka_addr(&node));
    support::partition_leader(&kafka_addr(&node), None);
    // Once the stored snapshot holds the topic, and right after it, so the
    // next one is seconds away and the extent sealed now is only in its
    // footer.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        // Before the first snapshot the route answers an error in text.
        let response =
            reqwest::blocking::get(format!("http://{}/admin/verify-snapshot", node.http))?;
        let verified: serde_json::Value = if response.status().is_success() {
            response.json()?
        } else {
            serde_json::Value::Null
        };
        if verified["topics"]
            .as_u64()
            .is_some_and(|topics| topics >= 1)
        {
            break;
        }
        if std::time::Instant::now() > deadline {
            return Err(format!("no snapshot holds the topic: {verified}").into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(produce(&kafka_addr(&node), "stamped"), (0, 0));
    wait_sealed(&node.http, 1);

    let dir = node.dir.clone();
    drop(node);
    std::fs::remove_dir_all(&dir)?;
    let node = Node::with(1, &dir, opts);
    init(std::slice::from_ref(&node), &[1]);
    wait_series(&node.http, "camus_stamped_objects", 1)?;
    let restored: serde_json::Value = reqwest::blocking::Client::new()
        .post(format!("http://{}/admin/restore-cluster", node.http))
        .json(&serde_json::json!({"i_accept_data_loss": true}))
        .send()?
        .json()?;
    assert!(
        restored["extents"]
            .as_u64()
            .is_some_and(|extents| extents >= 1),
        "the extent came from its footer: {restored}"
    );
    assert_eq!(restored["stamped"], restored["extents"], "{restored}");
    let raw = read_key(
        &node.http,
        &camus_metadata::topic_storage_key(support::TOPIC),
    )
    .ok_or("no topic")?;
    let id = camus_metadata::parse_topic(&raw)?.id;
    for (_, raw) in support::scan_keys(&node.http, &format!("ext/{id}/")) {
        let extent: camus_metadata::Extent = serde_json::from_str(&raw)?;
        assert!(extent.stamps.is_some(), "restored unstamped: {raw}");
    }
    assert_eq!(read_all(&kafka_addr(&node), 1), vec!["stamped".to_string()]);
    Ok(())
}
