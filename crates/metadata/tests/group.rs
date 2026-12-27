use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use camus_metadata::{BasicNode, MetadataNode, NodeId, SharedRouter};

fn voters(ids: &[NodeId]) -> BTreeMap<NodeId, BasicNode> {
    ids.iter()
        .map(|id| {
            (
                *id,
                BasicNode {
                    addr: format!("mem-{id}"),
                },
            )
        })
        .collect()
}

async fn wait_until<F, Fut>(mut probe: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..100 {
        if probe().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread")]
async fn single_node_write_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let node = MetadataNode::open(1, dir.path(), "127.0.0.1:1")
        .await
        .unwrap();
    node.initialize(voters(&[1])).await.unwrap();
    let wrote = wait_until(|| async { node.write("topic", "events").await.is_ok() }).await;
    assert!(wrote, "leader did not accept a write");
    assert_eq!(node.read_local("topic").unwrap().as_deref(), Some("events"));
    node.shutdown().await.unwrap();
    drop(node);
    // Raft's tasks can still hold the database for a moment after shutdown.
    let mut node = None;
    for _ in 0..50 {
        match MetadataNode::open(1, dir.path(), "127.0.0.1:1").await {
            Ok(opened) => {
                node = Some(opened);
                break;
            }
            Err(err) if err.to_string().contains("already open") => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(err) => panic!("{err}"),
        }
    }
    let node = node.expect("the database stayed locked after shutdown");
    assert_eq!(node.read_local("topic").unwrap().as_deref(), Some("events"));
    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn two_groups_do_not_share_writes() {
    let root = tempfile::tempdir().unwrap();
    let router = Arc::new(SharedRouter::default());
    let mut nodes = Vec::new();
    for group in ["alpha", "beta"] {
        for id in [1, 2] {
            let dir = root.path().join(format!("{group}-{id}"));
            let node = MetadataNode::open_in_process(id, &dir, group, router.clone())
                .await
                .unwrap();
            node.register_in_process(group, id, &router);
            nodes.push((group, id, node));
        }
    }

    let alpha = nodes
        .iter()
        .find(|(group, id, _)| *group == "alpha" && *id == 1)
        .unwrap();
    let beta = nodes
        .iter()
        .find(|(group, id, _)| *group == "beta" && *id == 1)
        .unwrap();
    alpha.2.initialize(voters(&[1, 2])).await.unwrap();
    beta.2.initialize(voters(&[1, 2])).await.unwrap();

    let wrote = wait_until(|| async { alpha.2.write("only-alpha", "yes").await.is_ok() }).await;
    assert!(wrote, "alpha did not elect a leader");
    assert_eq!(
        alpha.2.read_local("only-alpha").unwrap().as_deref(),
        Some("yes")
    );

    let beta_has_it = nodes
        .iter()
        .filter(|(group, _, _)| *group == "beta")
        .any(|(_, _, node)| node.read_local("only-alpha").unwrap().is_some());
    assert!(!beta_has_it);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_replica_stores_the_same_topic_id() {
    let root = tempfile::tempdir().unwrap();
    let router = Arc::new(SharedRouter::default());
    let mut nodes = Vec::new();
    for id in [1, 2, 3] {
        let dir = root.path().join(format!("n{id}"));
        let node = MetadataNode::open_in_process(id, &dir, "meta", router.clone())
            .await
            .unwrap();
        node.register_in_process("meta", id, &router);
        nodes.push(node);
    }
    nodes[0].initialize(voters(&[1, 2, 3])).await.unwrap();
    let created = wait_until(|| async {
        for node in &nodes {
            if node
                .create_topic("events", 1, "wal", Vec::new())
                .await
                .is_ok()
            {
                return true;
            }
        }
        false
    })
    .await;
    assert!(created, "no leader took the create");
    let key = camus_metadata::topic_storage_key("events");
    let all_applied = wait_until(|| async {
        nodes
            .iter()
            .all(|node| node.read_local(&key).unwrap().is_some())
    })
    .await;
    assert!(all_applied);
    let ids: std::collections::BTreeSet<String> = nodes
        .iter()
        .map(|node| {
            camus_metadata::parse_topic(&node.read_local(&key).unwrap().unwrap())
                .unwrap()
                .id
        })
        .collect();
    assert_eq!(ids.len(), 1, "replicas disagree on the topic id: {ids:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_group_loses_its_offsets_a_retention_after_it_emptied() {
    use camus_metadata::groups::{
        group_key, offset_key, GroupRecord, MemberRecord, OffsetCommit, OffsetRecord,
    };
    use camus_metadata::Command;

    let dir = tempfile::tempdir().unwrap();
    let node = MetadataNode::open(1, dir.path(), "127.0.0.1:1")
        .await
        .unwrap();
    node.initialize(voters(&[1])).await.unwrap();
    assert!(wait_until(|| async { node.write("ready", "1").await.is_ok() }).await);

    let save =
        |empty_since_ms: i64, members: Vec<MemberRecord>, generation: i32| Command::SaveGroup {
            group: "readers".into(),
            record: GroupRecord {
                generation,
                protocol_type: Some("consumer".into()),
                members,
                empty_since_ms,
                ..GroupRecord::default()
            },
        };
    let expire = |now_ms: i64| Command::ExpireOffsets {
        group: "readers".into(),
        now_ms,
        retention_ms: 1_000,
    };
    let member = MemberRecord {
        member_id: "m".into(),
        ..MemberRecord::default()
    };
    assert_eq!(
        node.group_write(save(-1, vec![member], 1)).await.unwrap(),
        0
    );
    let commit = Command::CommitOffsets {
        group: "readers".into(),
        generation: 1,
        member_id: "m".into(),
        offsets: vec![OffsetCommit {
            topic_id: "topic-1".into(),
            partition: 0,
            record: OffsetRecord {
                offset: 5,
                leader_epoch: -1,
                metadata: None,
                commit_timestamp: 1_000,
            },
        }],
    };
    assert_eq!(node.group_write(commit).await.unwrap(), 0);
    let offset = offset_key("readers", "topic-1", 0);

    node.group_write(expire(10_000_000)).await.unwrap();
    assert!(
        node.read_local(&offset).unwrap().is_some(),
        "members keep offsets"
    );

    node.group_write(save(2_000, Vec::new(), 2)).await.unwrap();
    node.group_write(save(2_800, Vec::new(), 2)).await.unwrap();
    node.group_write(expire(2_900)).await.unwrap();
    assert!(
        node.read_local(&offset).unwrap().is_some(),
        "a re-save while empty does not restart the clock, and 900 ms is not enough"
    );
    node.group_write(expire(3_000)).await.unwrap();
    assert!(node.read_local(&offset).unwrap().is_none());
    assert!(node.read_local(&group_key("readers")).unwrap().is_none());
    node.shutdown().await.unwrap();
}

/// A follower slower than one heartbeat for a moment, with the third voter
/// down, must not fail a linearizable read on a leader that still leads.
/// openraft's leadership check waits one heartbeat interval for each reply,
/// so the read retries while the only problem is a missing quorum.
#[tokio::test(flavor = "multi_thread")]
async fn a_briefly_slow_follower_does_not_fail_a_linearizable_read(
) -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let router = Arc::new(SharedRouter::default());
    let mut nodes = Vec::new();
    for id in [1, 2, 3] {
        let dir = root.path().join(format!("n{id}"));
        let node = MetadataNode::open_in_process(id, &dir, "meta", router.clone()).await?;
        node.register_in_process("meta", id, &router);
        nodes.push((id, node));
    }
    nodes[0].1.initialize(voters(&[1, 2, 3])).await?;
    let led = wait_until(|| async {
        for (_, node) in &nodes {
            if node.linearizable().await.is_ok() {
                return true;
            }
        }
        false
    })
    .await;
    assert!(led, "no leader");
    let leader_id = nodes[0]
        .1
        .raft
        .metrics()
        .borrow()
        .current_leader
        .ok_or("no leader")?;
    let leader = &nodes
        .iter()
        .find(|(id, _)| *id == leader_id)
        .ok_or("leader not found")?
        .1;
    let mut followers = nodes
        .iter()
        .map(|(id, _)| *id)
        .filter(|id| *id != leader_id);
    let down = followers.next().ok_or("no follower")?;
    let slow = followers.next().ok_or("no second follower")?;
    router.remove("meta", down);
    // Slower than the 200 ms heartbeat for 600 ms, well inside an election.
    router.slow(
        "meta",
        slow,
        std::time::Instant::now() + Duration::from_millis(600),
        Duration::from_millis(300),
    );
    leader.linearizable().await?;
    for (_, node) in &nodes {
        node.shutdown().await?;
    }
    Ok(())
}

/// With no quorum at all, the read still fails, once an election timeout
/// has passed, so a leader cut off from its voters stops serving.
#[tokio::test(flavor = "multi_thread")]
async fn a_leader_without_a_quorum_fails_a_linearizable_read_in_bounded_time(
) -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let router = Arc::new(SharedRouter::default());
    let mut nodes = Vec::new();
    for id in [1, 2, 3] {
        let dir = root.path().join(format!("n{id}"));
        let node = MetadataNode::open_in_process(id, &dir, "meta", router.clone()).await?;
        node.register_in_process("meta", id, &router);
        nodes.push((id, node));
    }
    nodes[0].1.initialize(voters(&[1, 2, 3])).await?;
    let led = wait_until(|| async {
        for (_, node) in &nodes {
            if node.linearizable().await.is_ok() {
                return true;
            }
        }
        false
    })
    .await;
    assert!(led, "no leader");
    let leader_id = nodes[0]
        .1
        .raft
        .metrics()
        .borrow()
        .current_leader
        .ok_or("no leader")?;
    for (id, _) in &nodes {
        if *id != leader_id {
            router.remove("meta", *id);
        }
    }
    let leader = &nodes
        .iter()
        .find(|(id, _)| *id == leader_id)
        .ok_or("leader not found")?
        .1;
    let started = std::time::Instant::now();
    let refused = leader.linearizable().await;
    let waited = started.elapsed();
    let message = refused.err().map(|err| err.to_string()).unwrap_or_default();
    assert!(
        message.contains("quorum"),
        "the deadline ended it, not a vote: {message}"
    );
    assert!(
        waited >= Duration::from_millis(1900),
        "it waited: {waited:?}"
    );
    assert!(waited < Duration::from_secs(4), "bounded: {waited:?}");
    for (_, node) in &nodes {
        node.shutdown().await?;
    }
    Ok(())
}

/// A leader deposed while its read is retrying stops at once: the higher
/// vote ends the read with an error instead of waiting out the deadline.
#[tokio::test(flavor = "multi_thread")]
async fn a_deposed_leader_stops_retrying_a_linearizable_read_at_once(
) -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let router = Arc::new(SharedRouter::default());
    let mut nodes = Vec::new();
    for id in [1, 2, 3] {
        let dir = root.path().join(format!("n{id}"));
        let node = MetadataNode::open_in_process(id, &dir, "meta", router.clone()).await?;
        node.register_in_process("meta", id, &router);
        nodes.push((id, node));
    }
    nodes[0].1.initialize(voters(&[1, 2, 3])).await?;
    let led = wait_until(|| async {
        for (_, node) in &nodes {
            if node.linearizable().await.is_ok() {
                return true;
            }
        }
        false
    })
    .await;
    assert!(led, "no leader");
    let old = nodes[0]
        .1
        .raft
        .metrics()
        .borrow()
        .current_leader
        .ok_or("no leader")?;
    let deposed = &nodes
        .iter()
        .find(|(id, _)| *id == old)
        .ok_or("leader not found")?
        .1;
    // Cut the leader off until the others elect another.
    router.remove("meta", old);
    let elected = wait_until(|| async {
        nodes.iter().any(|(id, node)| {
            *id != old
                && node
                    .raft
                    .metrics()
                    .borrow()
                    .current_leader
                    .is_some_and(|l| l != old)
        })
    })
    .await;
    assert!(elected, "no new leader");
    // Still cut off, its read retries; reconnected, it meets the new term.
    let started = std::time::Instant::now();
    let read = deposed.linearizable();
    let reconnect = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        deposed.register_in_process("meta", old, &router);
    };
    let (refused, ()) = tokio::join!(read, reconnect);
    let waited = started.elapsed();
    assert!(refused.is_err(), "a deposed leader must not read");
    assert!(
        waited < Duration::from_millis(1500),
        "stopped before the deadline: {waited:?}"
    );
    for (_, node) in &nodes {
        node.shutdown().await?;
    }
    Ok(())
}
