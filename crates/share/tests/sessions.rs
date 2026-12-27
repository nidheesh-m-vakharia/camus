//! Share sessions against Kafka 4.4.0's rules
//! (`docs/kafka-share-fetch-port.md` section 1).

use camus_share::codes::{
    INVALID_REQUEST, INVALID_SHARE_SESSION_EPOCH, SHARE_SESSION_LIMIT_REACHED,
    SHARE_SESSION_NOT_FOUND,
};
use camus_share::{AckContext, FetchContext, Partition, SessionKey, Sessions};
use uuid::Uuid;

fn key(group: &str, member: &str) -> SessionKey {
    SessionKey {
        group: group.into(),
        member: member.into(),
    }
}

fn partition(index: i32) -> Partition {
    (Uuid::from_u128(7), index)
}

type TestResult = Result<(), i16>;

#[test]
fn epochs_open_order_and_close_a_session() -> TestResult {
    let mut sessions = Sessions::new(10, 100);
    let a = key("g", "a");
    assert_eq!(
        sessions.fetch(&a, 1, 0, &[partition(0)], &[], true),
        Err(INVALID_REQUEST),
        "an epoch 0 fetch may not carry acks"
    );
    assert_eq!(
        sessions.fetch(&a, 1, 0, &[partition(0), partition(0)], &[], false)?,
        FetchContext::Full {
            partitions: vec![partition(0)]
        }
    );
    assert_eq!(
        sessions.fetch(&a, 1, 2, &[], &[], false),
        Err(INVALID_SHARE_SESSION_EPOCH)
    );
    // Adds come before forgets, and every session partition is fetched.
    assert_eq!(
        sessions.fetch(
            &a,
            1,
            1,
            &[partition(1), partition(2)],
            &[partition(0)],
            false
        )?,
        FetchContext::Incremental {
            partitions: vec![partition(1), partition(2)]
        }
    );
    // ShareAcknowledge shares the counter but cannot open a session.
    assert_eq!(
        sessions.acknowledge(&a, 0),
        Err(INVALID_SHARE_SESSION_EPOCH)
    );
    assert_eq!(sessions.acknowledge(&a, 2)?, AckContext::Incremental);
    assert_eq!(
        sessions.fetch(&a, 1, 3, &[], &[], false).map(|_| ()),
        Ok(())
    );
    // Epoch -1 is not compared; the caller then releases the session.
    assert_eq!(
        sessions.fetch(&a, 1, -1, &[], &[], false)?,
        FetchContext::Final
    );
    assert_eq!(
        sessions.release(&a),
        Some((vec![partition(1), partition(2)], true)),
        "the group's last session"
    );
    assert_eq!(
        sessions.fetch(&a, 1, 4, &[], &[], false),
        Err(SHARE_SESSION_NOT_FOUND)
    );
    assert_eq!(sessions.acknowledge(&a, -1), Err(SHARE_SESSION_NOT_FOUND));
    Ok(())
}

#[test]
fn incremental_responses_send_only_what_changed() -> TestResult {
    let mut sessions = Sessions::new(10, 100);
    let a = key("g", "a");
    sessions.fetch(&a, 1, 0, &[partition(0), partition(1)], &[], false)?;
    sessions.fetch(&a, 1, 1, &[partition(2)], &[], false)?;
    // 2 is new to the session, 0 has records, 1 has nothing.
    let sent = sessions.respond(
        &a,
        1,
        &[
            (partition(0), true, false),
            (partition(1), false, false),
            (partition(2), false, false),
        ],
    )?;
    assert_eq!(sent, vec![partition(0), partition(2)]);
    // 0 returned records, so it is fetched last next time.
    assert_eq!(
        sessions.fetch(&a, 1, 2, &[], &[], false)?,
        FetchContext::Incremental {
            partitions: vec![partition(1), partition(2), partition(0)]
        }
    );
    // An error is sent, and sent once more after it clears.
    let sent = sessions.respond(&a, 2, &[(partition(1), false, true)])?;
    assert_eq!(sent, vec![partition(1)]);
    sessions.fetch(&a, 1, 3, &[], &[], false)?;
    let sent = sessions.respond(
        &a,
        3,
        &[(partition(1), false, false), (partition(2), false, false)],
    )?;
    assert_eq!(sent, vec![partition(1)]);
    Ok(())
}

#[test]
fn a_response_overtaken_by_another_request_is_refused() -> TestResult {
    let mut sessions = Sessions::new(10, 100);
    let a = key("g", "a");
    sessions.fetch(&a, 1, 0, &[partition(0)], &[], false)?;
    sessions.fetch(&a, 1, 1, &[], &[], false)?;
    sessions.acknowledge(&a, 2)?;
    assert_eq!(
        sessions.respond(&a, 1, &[(partition(0), true, false)]),
        Err(INVALID_SHARE_SESSION_EPOCH)
    );
    Ok(())
}

#[test]
fn sessions_are_capped_and_never_evicted() -> TestResult {
    let mut sessions = Sessions::new(1, 2);
    sessions.fetch(&key("g", "a"), 1, 0, &[], &[], false)?;
    assert_eq!(
        sessions.fetch(&key("g", "b"), 2, 0, &[], &[], false),
        Err(SHARE_SESSION_LIMIT_REACHED)
    );
    // Reopening replaces the member's own session.
    sessions.fetch(&key("g", "a"), 1, 0, &[partition(0)], &[], false)?;
    assert_eq!(sessions.len(), 1);
    // The per-session partition cap.
    assert_eq!(
        sessions.fetch(
            &key("g", "a"),
            1,
            1,
            &[partition(1), partition(2)],
            &[],
            false
        ),
        Err(INVALID_REQUEST)
    );
    Ok(())
}

#[test]
fn a_closed_connection_ends_only_the_session_it_still_owns() -> TestResult {
    let mut sessions = Sessions::new(10, 100);
    let a = key("g", "a");
    let b = key("g", "b");
    sessions.fetch(&a, 1, 0, &[partition(0)], &[], false)?;
    sessions.fetch(&b, 3, 0, &[partition(1)], &[], false)?;
    // a reopens on connection 2, so connection 1 closing is stale.
    sessions.fetch(&a, 2, 0, &[partition(0)], &[], false)?;
    assert_eq!(sessions.disconnect(1), None);
    assert_eq!(
        sessions.disconnect(2),
        Some((a.clone(), vec![partition(0)], false))
    );
    assert_eq!(
        sessions.disconnect(3),
        Some((b, vec![partition(1)], true)),
        "the group's last session on this broker"
    );
    assert!(sessions.is_empty());
    Ok(())
}
