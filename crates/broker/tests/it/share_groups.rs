//! KIP-932 share groups, step 1 of ADR 0026: membership and admin. Members
//! join with `ShareGroupHeartbeat`, share a partition when there are more of
//! them than partitions, show in `ShareGroupDescribe` and `ListGroups`, and
//! the group can be deleted once they leave.

use crate::support;

use camus_protocol::messages::share_group_heartbeat_response::ShareGroupHeartbeatResponse;
use camus_protocol::messages::{
    ApiKey, DeleteGroupsRequest, DeleteGroupsResponse, GroupId, ListGroupsRequest,
    ListGroupsResponse, ShareGroupDescribeRequest, ShareGroupDescribeResponse,
    ShareGroupHeartbeatRequest, TopicName,
};
use camus_protocol::protocol::StrBytes;
use support::{connect, kafka_addr, recv, send, single, Opts};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const GROUP: &str = "workers";
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const GROUP_ID_NOT_FOUND: i16 = 69;

fn group_id() -> GroupId {
    GroupId(StrBytes::from_static_str(GROUP))
}

/// One `ShareGroupHeartbeat` v1 for `member`.
fn heartbeat(
    addr: &str,
    member: &'static str,
    epoch: i32,
    topics: Option<&[&'static str]>,
) -> ShareGroupHeartbeatResponse {
    let mut stream = connect(addr);
    let request = ShareGroupHeartbeatRequest::default()
        .with_group_id(group_id())
        .with_member_id(StrBytes::from_static_str(member))
        .with_member_epoch(epoch)
        .with_subscribed_topic_names(topics.map(|names| {
            names
                .iter()
                .map(|name| TopicName(StrBytes::from_static_str(name)))
                .collect()
        }));
    send(&mut stream, ApiKey::ShareGroupHeartbeat, 1, &request);
    recv::<ShareGroupHeartbeatResponse>(&mut stream, 1)
}

fn partitions(response: &ShareGroupHeartbeatResponse) -> Vec<i32> {
    response
        .assignment
        .iter()
        .flat_map(|assignment| &assignment.topic_partitions)
        .flat_map(|topic| topic.partitions.clone())
        .collect()
}

#[test]
fn members_join_share_a_partition_and_the_group_can_be_deleted() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = single(dir.path(), Opts::default());
    let addr = kafka_addr(&node);
    // Served once every metadata member says it serves share groups.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    let first = loop {
        let joined = heartbeat(&addr, "member-a", 0, Some(&[support::TOPIC]));
        if joined.error_code != COORDINATOR_NOT_AVAILABLE {
            break joined;
        }
        if std::time::Instant::now() > deadline {
            return Err("share groups were never served".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    };
    assert_eq!(first.error_code, 0, "{first:?}");
    assert_eq!(partitions(&first), vec![0]);
    assert!(first.heartbeat_interval_ms > 0);

    let second = heartbeat(&addr, "member-b", 0, Some(&[support::TOPIC]));
    assert_eq!(second.error_code, 0);
    assert_eq!(partitions(&second), vec![0], "the one partition is shared");
    assert!(second.member_epoch > first.member_epoch);

    let mut stream = connect(&addr);
    send(
        &mut stream,
        ApiKey::ShareGroupDescribe,
        1,
        &ShareGroupDescribeRequest::default().with_group_ids(vec![group_id()]),
    );
    let described = recv::<ShareGroupDescribeResponse>(&mut stream, 1);
    let group = described.groups.first().ok_or("no group described")?;
    assert_eq!(group.error_code, 0);
    assert_eq!(group.group_state.as_str(), "Stable");
    assert_eq!(group.assignor_name.as_str(), "simple");
    assert_eq!(group.members.len(), 2);

    send(
        &mut stream,
        ApiKey::ListGroups,
        5,
        &ListGroupsRequest::default().with_types_filter(vec![StrBytes::from_static_str("share")]),
    );
    let listed = recv::<ListGroupsResponse>(&mut stream, 5);
    let names: Vec<&str> = listed
        .groups
        .iter()
        .map(|group| group.group_id.0.as_str())
        .collect();
    assert_eq!(names, vec![GROUP]);

    for member in ["member-a", "member-b"] {
        let left = heartbeat(&addr, member, -1, None);
        assert_eq!((left.error_code, left.member_epoch), (0, -1), "{member}");
    }
    send(
        &mut stream,
        ApiKey::DeleteGroups,
        2,
        &DeleteGroupsRequest::default().with_groups_names(vec![group_id()]),
    );
    let deleted = recv::<DeleteGroupsResponse>(&mut stream, 2);
    assert_eq!(
        deleted.results.first().map(|result| result.error_code),
        Some(0)
    );
    send(
        &mut stream,
        ApiKey::ShareGroupDescribe,
        1,
        &ShareGroupDescribeRequest::default().with_group_ids(vec![group_id()]),
    );
    let gone = recv::<ShareGroupDescribeResponse>(&mut stream, 1);
    assert_eq!(
        gone.groups.first().map(|group| group.error_code),
        Some(GROUP_ID_NOT_FOUND)
    );
    Ok(())
}
