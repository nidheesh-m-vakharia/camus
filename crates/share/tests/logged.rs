//! A share-partition rebuilt from its log (ADR 0026, step 2b) matches
//! Kafka 4.4.0 after a failover: settled records stay settled, released
//! ones come back at their logged count, and records that were out when
//! the log was written are available again, never delivered.

use std::time::{Duration, Instant};

use camus_share::{
    AckBatch, AcquireMode, Acquired, Limits, LogBatch, Logged, LoggedRange, SharePartition,
};

fn limits() -> Limits {
    Limits {
        lock: Duration::from_secs(30),
        delivery_limit: 5,
        max_locks: 2000,
        renew_enabled: true,
    }
}

fn take(partition: &mut SharePartition, member: &str, last: i64) -> Vec<(i64, i64, u16)> {
    partition
        .acquire(
            member,
            &[LogBatch { base: 0, last }],
            1000,
            AcquireMode::BatchOptimized,
            1000,
            &limits(),
            Instant::now(),
        )
        .iter()
        .map(
            |Acquired {
                 first,
                 last,
                 delivery_count,
             }| (*first, *last, *delivery_count),
        )
        .collect()
}

/// Apply acks and log the update, as the broker does.
fn ack_and_log(
    partition: &mut SharePartition,
    logged: &mut Logged,
    member: &str,
    acks: &[(i64, i64, i8)],
) -> Result<(), i16> {
    let acks: Vec<AckBatch> = acks
        .iter()
        .map(|(first, last, ty)| AckBatch {
            first: *first,
            last: *last,
            types: vec![*ty],
        })
        .collect();
    let update = partition.acknowledge(member, &acks, &limits(), Instant::now())?;
    let ranges: Vec<LoggedRange> = update.changes.iter().map(LoggedRange::from).collect();
    logged.apply(update.start, &ranges);
    if partition.apply(update) {
        Ok(())
    } else {
        Err(-1)
    }
}

#[test]
fn a_rebuilt_share_partition_keeps_what_was_logged() -> Result<(), i16> {
    let mut live = SharePartition::new(0);
    let mut logged = Logged::new(0);
    assert_eq!(take(&mut live, "a", 9), vec![(0, 9, 1)]);
    ack_and_log(
        &mut live,
        &mut logged,
        "a",
        &[(0, 2, 1), (3, 4, 2), (5, 5, 3)],
    )?;
    assert_eq!(logged.start, 3);

    // The leader changes: 6..=9 were out and never logged.
    let mut rebuilt = logged.restore();
    assert_eq!(rebuilt.start(), 3);
    assert_eq!(rebuilt.end(), 6);
    assert_eq!(
        take(&mut rebuilt, "b", 9),
        vec![(3, 4, 2), (6, 9, 1)],
        "released at their count, the rejected one skipped, the unlogged ones fresh"
    );
    Ok(())
}

#[test]
fn a_fully_settled_log_starts_past_everything() -> Result<(), i16> {
    let mut live = SharePartition::new(0);
    let mut logged = Logged::new(0);
    take(&mut live, "a", 4);
    ack_and_log(&mut live, &mut logged, "a", &[(0, 4, 1)])?;
    assert_eq!(logged, Logged::new(5));
    let rebuilt = logged.restore();
    assert_eq!((rebuilt.start(), rebuilt.in_flight()), (5, 0));
    Ok(())
}

#[test]
fn updates_overwrite_and_trim() {
    let range = |first, last, state, count| LoggedRange {
        first,
        last,
        state,
        count,
    };
    let mut logged = Logged::new(0);
    logged.apply(0, &[range(2, 9, 0, 1)]);
    logged.apply(0, &[range(4, 5, 2, 1)]);
    assert_eq!(
        logged.ranges,
        vec![range(2, 3, 0, 1), range(4, 5, 2, 1), range(6, 9, 0, 1)]
    );
    // The start moves into a range: it is cut there.
    logged.apply(3, &[range(6, 9, 0, 1)]);
    assert_eq!(
        logged.ranges,
        vec![range(3, 3, 0, 1), range(4, 5, 2, 1), range(6, 9, 0, 1)]
    );
    // Equal neighbours merge.
    logged.apply(3, &[range(4, 5, 0, 1)]);
    assert_eq!(logged.ranges, vec![range(3, 9, 0, 1)]);
}

#[test]
fn the_log_form_round_trips_through_postcard() -> Result<(), postcard::Error> {
    let mut logged = Logged::new(7);
    logged.apply(
        7,
        &[LoggedRange {
            first: 8,
            last: 12,
            state: 4,
            count: 5,
        }],
    );
    let bytes = postcard::to_stdvec(&logged)?;
    assert_eq!(postcard::from_bytes::<Logged>(&bytes)?, logged);
    Ok(())
}

#[test]
fn the_start_never_moves_back_and_changes_split_ranges_in_one_pass() {
    let range = |first, last, state, count| LoggedRange {
        first,
        last,
        state,
        count,
    };
    let mut logged = Logged::new(0);
    logged.apply(0, &[range(0, 19, 0, 1)]);
    // Several sorted changes in one update, inside and across ranges.
    logged.apply(
        0,
        &[range(2, 3, 2, 1), range(5, 5, 4, 1), range(18, 25, 0, 2)],
    );
    assert_eq!(
        logged.ranges,
        vec![
            range(0, 1, 0, 1),
            range(2, 3, 2, 1),
            range(4, 4, 0, 1),
            range(5, 5, 4, 1),
            range(6, 17, 0, 1),
            range(18, 25, 0, 2),
        ]
    );
    logged.apply(6, &[]);
    // A stale update's lower start is ignored.
    logged.apply(2, &[]);
    assert_eq!(logged.start, 6);
    assert_eq!(logged.ranges, vec![range(6, 17, 0, 1), range(18, 25, 0, 2)]);
}

#[test]
fn a_change_before_a_later_range_leaves_that_range_where_it_was() {
    let range = |first, last, state, count| LoggedRange {
        first,
        last,
        state,
        count,
    };
    let mut logged = Logged::new(0);
    logged.apply(0, &[range(10, 12, 0, 1), range(20, 22, 2, 1)]);
    logged.apply(0, &[range(1, 2, 4, 3), range(15, 15, 2, 1)]);
    assert_eq!(
        logged.ranges,
        vec![
            range(1, 2, 4, 3),
            range(10, 12, 0, 1),
            range(15, 15, 2, 1),
            range(20, 22, 2, 1),
        ]
    );
}

/// The one-pass merge matches a per-offset model over many random updates.
#[test]
fn the_merge_matches_a_per_offset_model() {
    // A small deterministic generator, so a failure reproduces.
    let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = move |bound: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % bound
    };
    for _ in 0..2_000 {
        let mut logged = Logged::new(0);
        // Offset -> (state, count), the model.
        let mut model: std::collections::BTreeMap<i64, (u8, u16)> = Default::default();
        let mut start = 0i64;
        for _ in 0..8 {
            let mut changes = Vec::new();
            let mut at = i64::try_from(next(6)).unwrap_or(0);
            for _ in 0..next(4) {
                let first = at + i64::try_from(next(5)).unwrap_or(0);
                let last = first + i64::try_from(next(6)).unwrap_or(0);
                let state = [0u8, 2, 4][usize::try_from(next(3)).unwrap_or(0)];
                let count = u16::try_from(next(3)).unwrap_or(0);
                changes.push(LoggedRange {
                    first,
                    last,
                    state,
                    count,
                });
                at = last + 1;
            }
            let moved = start + i64::try_from(next(3)).unwrap_or(0);
            for change in &changes {
                for offset in change.first..=change.last {
                    model.insert(offset, (change.state, change.count));
                }
            }
            start = start.max(moved);
            model.retain(|offset, _| *offset >= start);
            logged.apply(moved, &changes);
            let mut seen: std::collections::BTreeMap<i64, (u8, u16)> = Default::default();
            for range in &logged.ranges {
                assert!(range.first >= logged.start && range.first <= range.last);
                for offset in range.first..=range.last {
                    assert!(seen.insert(offset, (range.state, range.count)).is_none());
                }
            }
            assert_eq!(logged.start, start);
            assert_eq!(seen, model, "changes {changes:?}");
            // Adjacent equal ranges are merged.
            for pair in logged.ranges.windows(2) {
                if let [a, b] = pair {
                    assert!(!(a.last + 1 == b.first && a.state == b.state && a.count == b.count));
                }
            }
        }
    }
}
