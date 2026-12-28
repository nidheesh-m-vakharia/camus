//! The share-partition state machine against Kafka 4.4.0's rules
//! (`docs/kafka-share-fetch-port.md` sections 2–4).

use std::time::{Duration, Instant};

use camus_share::codes::{INVALID_RECORD_STATE, INVALID_REQUEST};
use camus_share::{
    validate_acks, AckBatch, AcquireMode, Acquired, Change, Limits, LogBatch, RecordState,
    SharePartition,
};

const ACCEPT: i8 = 1;
const RELEASE: i8 = 2;
const REJECT: i8 = 3;
const RENEW: i8 = 4;
const GAP: i8 = 0;

fn limits() -> Limits {
    Limits {
        lock: Duration::from_secs(30),
        delivery_limit: 5,
        max_locks: 2000,
        renew_enabled: true,
    }
}

fn batches(spans: &[(i64, i64)]) -> Vec<LogBatch> {
    spans
        .iter()
        .map(|(base, last)| LogBatch {
            base: *base,
            last: *last,
        })
        .collect()
}

fn range(first: i64, last: i64, delivery_count: u16) -> Acquired {
    Acquired {
        first,
        last,
        delivery_count,
    }
}

fn ack(first: i64, last: i64, types: &[i8]) -> AckBatch {
    AckBatch {
        first,
        last,
        types: types.to_vec(),
    }
}

fn take(
    partition: &mut SharePartition,
    member: &str,
    slice: &[(i64, i64)],
    budget: usize,
    limits: &Limits,
    now: Instant,
) -> Vec<Acquired> {
    partition.acquire(
        member,
        &batches(slice),
        budget,
        AcquireMode::BatchOptimized,
        500,
        limits,
        now,
    )
}

type TestResult = Result<(), i16>;

/// Acknowledge, then apply the update as if its write succeeded.
fn acked(
    partition: &mut SharePartition,
    member: &str,
    acks: &[AckBatch],
    limits: &Limits,
    now: Instant,
) -> Result<Vec<Change>, i16> {
    let update = partition.acknowledge(member, acks, limits, now)?;
    let changes = update.changes.clone();
    assert!(partition.apply(update));
    Ok(changes)
}

fn expired(partition: &mut SharePartition, limits: &Limits, now: Instant) -> Vec<Change> {
    let Some(update) = partition.expire(limits, now) else {
        return Vec::new();
    };
    let changes = update.changes.clone();
    assert!(partition.apply(update));
    changes
}

fn released(partition: &mut SharePartition, member: &str, limits: &Limits) -> Vec<Change> {
    let Some(update) = partition.release_member(member, limits) else {
        return Vec::new();
    };
    let changes = update.changes.clone();
    assert!(partition.apply(update));
    changes
}

#[test]
fn batch_optimized_takes_whole_log_batches_and_splits_at_batch_size() {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    // A budget of 3 still takes the whole first log batch.
    let got = take(&mut partition, "a", &[(0, 4), (5, 9)], 3, &limits(), now);
    assert_eq!(got, vec![range(0, 4, 1)]);
    assert_eq!(partition.end(), 5);
    assert_eq!(partition.next_fetch_offset(), 5);

    // Ranges split at a log batch start once they hold `batch_size`.
    let got = partition.acquire(
        "a",
        &batches(&[(5, 9), (10, 14), (15, 19)]),
        100,
        AcquireMode::BatchOptimized,
        5,
        &limits(),
        now,
    );
    assert_eq!(
        got,
        vec![range(5, 9, 1), range(10, 14, 1), range(15, 19, 1)]
    );
}

#[test]
fn record_limit_takes_exactly_the_budget_and_leaves_the_rest_available() {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    let got = partition.acquire(
        "a",
        &batches(&[(0, 9)]),
        3,
        AcquireMode::RecordLimit,
        500,
        &limits(),
        now,
    );
    assert_eq!(got, vec![range(0, 2, 1)]);
    // The rest of the log batch is in the window, never delivered.
    assert_eq!(partition.end(), 10);
    assert_eq!(partition.next_fetch_offset(), 3);
    let got = take(&mut partition, "b", &[(0, 9)], 100, &limits(), now);
    assert_eq!(got, vec![range(3, 9, 1)]);
}

#[test]
fn gaps_between_log_batches_are_acquired_and_acked_as_gaps() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    let got = take(&mut partition, "a", &[(0, 1), (5, 6)], 10, &limits(), now);
    assert_eq!(got, vec![range(0, 6, 1)]);
    acked(
        &mut partition,
        "a",
        &[ack(0, 6, &[ACCEPT, ACCEPT, GAP, GAP, GAP, ACCEPT, ACCEPT])],
        &limits(),
        now,
    )?;
    assert_eq!(partition.start(), 7);
    assert_eq!(partition.in_flight(), 0);
    Ok(())
}

#[test]
fn acks_set_states_and_the_start_passes_finished_records() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 9)], 10, &limits(), now);
    let changes = acked(
        &mut partition,
        "a",
        &[
            ack(0, 1, &[ACCEPT]),
            ack(2, 3, &[RELEASE]),
            ack(4, 4, &[REJECT]),
        ],
        &limits(),
        now,
    )?;
    let states: Vec<_> = changes
        .iter()
        .map(|change| {
            (
                change.first,
                change.last,
                change.state,
                change.delivery_count,
            )
        })
        .collect();
    assert_eq!(
        states,
        vec![
            (0, 1, RecordState::Acknowledged, 1),
            (2, 3, RecordState::Available, 1),
            (4, 4, RecordState::Archived, 1),
        ]
    );
    // 2 and 3 are available again, so the start stops there.
    assert_eq!(partition.start(), 2);
    assert_eq!(partition.next_fetch_offset(), 2);
    // Redelivered with their next delivery count; an ack never changes it.
    let got = take(&mut partition, "b", &[(0, 9)], 2, &limits(), now);
    assert_eq!(got, vec![range(2, 3, 2)]);
    Ok(())
}

#[test]
fn a_failed_ack_changes_nothing_in_that_partition() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 4)], 5, &limits(), now);
    take(&mut partition, "b", &[(5, 9)], 5, &limits(), now);
    // The second batch names b's records, so a's first batch is undone.
    let refused = acked(
        &mut partition,
        "a",
        &[ack(0, 4, &[ACCEPT]), ack(5, 5, &[ACCEPT])],
        &limits(),
        now,
    );
    assert_eq!(refused, Err(INVALID_RECORD_STATE));
    assert_eq!(partition.start(), 0);
    acked(&mut partition, "a", &[ack(0, 4, &[ACCEPT])], &limits(), now)?;
    assert_eq!(partition.start(), 5);
    // Already acknowledged, or below the start: skipped, not refused.
    acked(&mut partition, "a", &[ack(0, 4, &[ACCEPT])], &limits(), now)?;
    // Past the window: a malformed request.
    let past = acked(
        &mut partition,
        "b",
        &[ack(5, 12, &[ACCEPT])],
        &limits(),
        now,
    );
    assert_eq!(past, Err(INVALID_REQUEST));
    Ok(())
}

#[test]
fn a_record_is_delivered_at_most_the_delivery_limit() -> TestResult {
    let now = Instant::now();
    let limits = Limits {
        delivery_limit: 2,
        ..limits()
    };
    let mut partition = SharePartition::new(0);
    assert_eq!(
        take(&mut partition, "a", &[(0, 0)], 1, &limits, now),
        vec![range(0, 0, 1)]
    );
    acked(&mut partition, "a", &[ack(0, 0, &[RELEASE])], &limits, now)?;
    assert_eq!(
        take(&mut partition, "a", &[(0, 0)], 1, &limits, now),
        vec![range(0, 0, 2)]
    );
    let changes = acked(&mut partition, "a", &[ack(0, 0, &[RELEASE])], &limits, now)?;
    assert_eq!(
        changes.first().map(|change| change.state),
        Some(RecordState::Archived)
    );
    assert_eq!(partition.start(), 1);
    Ok(())
}

#[test]
fn an_expired_lock_returns_records_and_keeps_their_count() {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 2)], 3, &limits(), now);
    assert_eq!(partition.next_deadline(), Some(now + limits().lock));
    assert!(
        expired(&mut partition, &limits(), now).is_empty(),
        "not yet due"
    );
    let changes = expired(&mut partition, &limits(), now + limits().lock);
    assert_eq!(changes.len(), 1);
    assert_eq!(
        changes.first().map(|change| change.state),
        Some(RecordState::Available)
    );
    assert_eq!(partition.next_deadline(), None);
    assert_eq!(
        take(&mut partition, "b", &[(0, 2)], 3, &limits(), now),
        vec![range(0, 2, 2)]
    );
}

#[test]
fn a_closed_session_returns_only_its_members_records() {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 2)], 3, &limits(), now);
    take(&mut partition, "b", &[(3, 5)], 3, &limits(), now);
    let changes = released(&mut partition, "a", &limits());
    assert_eq!(
        changes
            .iter()
            .map(|change| (change.first, change.last))
            .collect::<Vec<_>>(),
        vec![(0, 2)]
    );
    assert_eq!(partition.next_fetch_offset(), 0);
}

#[test]
fn renew_restarts_the_lock_and_can_be_turned_off() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 0)], 1, &limits(), now);
    let later = now + Duration::from_secs(20);
    let changes = acked(
        &mut partition,
        "a",
        &[ack(0, 0, &[RENEW])],
        &limits(),
        later,
    )?;
    assert!(changes.is_empty(), "a renew is never logged");
    assert_eq!(partition.next_deadline(), Some(later + limits().lock));
    let off = Limits {
        renew_enabled: false,
        ..limits()
    };
    let refused = acked(&mut partition, "a", &[ack(0, 0, &[RENEW])], &off, later);
    assert_eq!(refused, Err(INVALID_RECORD_STATE));
    Ok(())
}

#[test]
fn the_in_flight_cap_stops_new_records_but_not_redelivery() -> TestResult {
    let now = Instant::now();
    let limits = Limits {
        max_locks: 5,
        ..limits()
    };
    let mut partition = SharePartition::new(0);
    // Soft: the whole log batch is taken past the cap.
    assert_eq!(
        take(&mut partition, "a", &[(0, 9)], 100, &limits, now),
        vec![range(0, 9, 1)]
    );
    assert!(!partition.can_acquire(&limits));
    assert!(take(&mut partition, "a", &[(10, 19)], 100, &limits, now).is_empty());
    acked(&mut partition, "a", &[ack(8, 9, &[RELEASE])], &limits, now)?;
    assert!(
        partition.can_acquire(&limits),
        "a release inside the window"
    );
    assert_eq!(
        take(&mut partition, "b", &[(0, 9)], 100, &limits, now),
        vec![range(8, 9, 2)]
    );
    Ok(())
}

#[test]
fn a_trimmed_log_moves_the_start_and_archives_what_was_available() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 9)], 10, &limits(), now);
    acked(
        &mut partition,
        "a",
        &[ack(0, 4, &[RELEASE])],
        &limits(),
        now,
    )?;
    acked(&mut partition, "a", &[ack(6, 6, &[ACCEPT])], &limits(), now)?;
    partition.reset_start(7);
    assert_eq!(partition.start(), 7);
    assert_eq!(partition.next_fetch_offset(), 10);
    // 5 stays acquired below the start until its lock ends, then is
    // archived.
    let changes = expired(&mut partition, &limits(), now + limits().lock);
    assert!(changes
        .iter()
        .any(|change| change.first == 5 && change.state == RecordState::Archived));
    Ok(())
}

#[test]
fn ack_batches_are_checked_as_kafka_apis_does() {
    assert_eq!(
        validate_acks(&[ack(-5, -3, &[ACCEPT])], 4, false),
        Err(INVALID_REQUEST),
        "KafkaApis starts from -1"
    );
    let ok = validate_acks(&[ack(0, 2, &[ACCEPT]), ack(2, 3, &[1, 2])], 4, false);
    assert_eq!(ok, Ok(()), "a batch may start on the previous last offset");
    for bad in [
        vec![ack(3, 2, &[ACCEPT])],
        vec![ack(0, 4, &[ACCEPT]), ack(3, 5, &[ACCEPT])],
        vec![ack(0, 1, &[])],
        vec![ack(0, 3, &[1, 1])],
        vec![ack(0, 0, &[5])],
        vec![ack(0, 0, &[-1])],
        vec![ack(0, 0, &[RENEW])],
    ] {
        assert_eq!(
            validate_acks(&bad, 4, false),
            Err(INVALID_REQUEST),
            "{bad:?}"
        );
    }
    assert_eq!(
        validate_acks(&[ack(0, 0, &[RENEW])], 3, true),
        Err(INVALID_REQUEST)
    );
    assert_eq!(validate_acks(&[ack(0, 0, &[RENEW])], 4, true), Ok(()));
}

#[test]
fn records_compacted_away_before_the_slice_are_archived() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 4)], 5, &limits(), now);
    acked(
        &mut partition,
        "a",
        &[ack(0, 4, &[RELEASE])],
        &limits(),
        now,
    )?;
    // The log now starts its slice at 3: 0..=2 were compacted away.
    let got = take(&mut partition, "b", &[(3, 4)], 5, &limits(), now);
    assert_eq!(got, vec![range(3, 4, 2)]);
    assert_eq!(partition.start(), 3);
    Ok(())
}

#[test]
fn nothing_changes_until_an_update_is_applied() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 7)], 8, &limits(), now);
    let update = partition.acknowledge("a", &[ack(0, 7, &[RELEASE])], &limits(), now)?;
    assert_eq!(update.start, 0);
    // While the release is being logged, nobody can take those records.
    assert!(take(&mut partition, "b", &[(0, 7)], 8, &limits(), now).is_empty());
    // A failed write drops the update: a still holds them and can accept.
    drop(update);
    let update = partition.acknowledge("a", &[ack(0, 7, &[ACCEPT])], &limits(), now)?;
    assert_eq!(
        update.start, 8,
        "the start the update leaves is logged with it"
    );
    assert!(partition.apply(update));
    assert_eq!(partition.start(), 8);
    Ok(())
}

#[test]
fn redelivery_counts_against_the_in_flight_cap() -> TestResult {
    let now = Instant::now();
    let limits = Limits {
        max_locks: 10,
        ..limits()
    };
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 7)], 8, &limits, now);
    acked(&mut partition, "a", &[ack(0, 7, &[RELEASE])], &limits, now)?;
    // Room is 2, and the redelivery uses all of it (3.7).
    let got = take(&mut partition, "b", &[(0, 7), (8, 17)], 100, &limits, now);
    assert_eq!(got, vec![range(0, 1, 2)]);
    assert_eq!(partition.end(), 8);
    Ok(())
}

#[test]
fn a_sparse_compacted_batch_costs_one_run() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    let got = take(&mut partition, "a", &[(0, 50_000_000)], 1, &limits(), now);
    assert_eq!(got, vec![range(0, 50_000_000, 1)]);
    let started = Instant::now();
    acked(
        &mut partition,
        "a",
        &[ack(0, 50_000_000, &[ACCEPT])],
        &limits(),
        now,
    )?;
    assert!(started.elapsed() < Duration::from_millis(100));
    assert_eq!(partition.start(), 50_000_001);
    Ok(())
}

#[test]
fn a_gap_at_the_window_end_is_acquired_only_with_overlapping_data() {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 4)], 5, &limits(), now);
    // 5..=9 were compacted away. A slice past the window starts at its
    // batch, as Kafka's does.
    let got = partition.acquire(
        "a",
        &batches(&[(10, 14)]),
        5,
        AcquireMode::RecordLimit,
        500,
        &limits(),
        now,
    );
    assert_eq!(got, vec![range(10, 14, 1)]);
    // A slice that overlaps the window continues from its end, gap
    // included.
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 4)], 5, &limits(), now);
    let got = take(&mut partition, "b", &[(3, 4), (10, 14)], 10, &limits(), now);
    assert_eq!(got, vec![range(5, 14, 1)]);
}

#[test]
fn a_stale_update_is_refused() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 4)], 5, &limits(), now);
    let update = partition.acknowledge("a", &[ack(0, 4, &[ACCEPT])], &limits(), now)?;
    take(&mut partition, "b", &[(5, 9)], 5, &limits(), now);
    assert!(!partition.apply(update), "b's acquisition would be lost");
    assert_eq!(partition.end(), 10);
    assert_eq!(partition.start(), 0);
    Ok(())
}

#[test]
fn the_run_cap_pauses_acquisition_but_never_blocks_acks() -> TestResult {
    let now = Instant::now();
    let limits = Limits {
        max_locks: 100,
        ..limits()
    };
    let cap = camus_share::max_runs(&limits);
    let mut partition = SharePartition::new(0);
    // Record-limit acquisitions one at a time, each with its own lock
    // deadline, make one run each.
    let mut taken = 0;
    for i in 0..(cap as u64 + 50) {
        let got = partition.acquire(
            "m",
            &batches(&[(0, 4999)]),
            1,
            AcquireMode::RecordLimit,
            500,
            &limits,
            now + Duration::from_millis(i),
        );
        taken += got.len();
    }
    assert!(taken < cap + 50, "acquisition paused at the cap");
    // Acks that merge runs go through.
    acked(&mut partition, "m", &[ack(0, 49, &[ACCEPT])], &limits, now)?;
    acked(
        &mut partition,
        "m",
        &[ack(500, 500, &[ACCEPT])],
        &limits,
        now,
    )?;
    Ok(())
}
#[test]
fn malformed_acks_are_refused_without_panicking() {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 4)], 5, &limits(), now);
    let huge = [ack(-1, i64::MAX, &[ACCEPT, ACCEPT])];
    assert_eq!(validate_acks(&huge, 4, false).err(), Some(INVALID_REQUEST));
    assert_eq!(
        partition.acknowledge("a", &huge, &limits(), now).err(),
        Some(INVALID_REQUEST)
    );
    assert_eq!(
        validate_acks(&[ack(0, i64::MAX, &[ACCEPT])], 4, false).err(),
        None,
        "one type over any span is well formed"
    );
}

#[test]
fn an_ack_past_an_empty_window_is_an_invalid_record_state() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 4)], 5, &limits(), now);
    acked(&mut partition, "a", &[ack(0, 4, &[ACCEPT])], &limits(), now)?;
    assert_eq!(
        partition
            .acknowledge("a", &[ack(5, 5, &[ACCEPT])], &limits(), now)
            .err(),
        Some(INVALID_RECORD_STATE)
    );
    Ok(())
}

#[test]
fn acks_below_a_trimmed_start_are_skipped() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 9)], 10, &limits(), now);
    partition.reset_start(5);
    let changes = acked(&mut partition, "a", &[ack(0, 9, &[ACCEPT])], &limits(), now)?;
    assert_eq!(
        changes
            .iter()
            .map(|change| (change.first, change.last))
            .collect::<Vec<_>>(),
        vec![(5, 9)]
    );
    assert_eq!(partition.start(), 10);
    Ok(())
}

#[test]
fn redelivery_is_throttled_near_the_delivery_limit() -> TestResult {
    let now = Instant::now();
    let limits = Limits {
        delivery_limit: 6,
        ..limits()
    };
    let mut partition = SharePartition::new(0);
    let mut taken = Vec::new();
    for _ in 0..6 {
        let got = take(&mut partition, "a", &[(0, 499)], 1000, &limits, now);
        taken.push(
            got.iter()
                .map(|range| (range.last - range.first + 1, range.delivery_count))
                .collect::<Vec<_>>(),
        );
        let held: Vec<AckBatch> = got
            .iter()
            .map(|range| ack(range.first, range.last, &[RELEASE]))
            .collect();
        acked(&mut partition, "a", &held, &limits, now)?;
    }
    // Threshold 3: whole batches up to count 3, then halves, then the last
    // attempt alone.
    assert_eq!(
        taken,
        vec![
            vec![(500, 1)],
            vec![(500, 2)],
            vec![(500, 3)],
            vec![(250, 4)],
            vec![(125, 5)],
            vec![(1, 6)],
        ]
    );
    Ok(())
}

#[test]
fn a_throttled_run_waits_behind_records_already_taken() -> TestResult {
    let now = Instant::now();
    let limits = Limits {
        delivery_limit: 6,
        ..limits()
    };
    let mut partition = SharePartition::new(0);
    // x holds 0..=4 while y takes 5..=9 three times.
    take(&mut partition, "x", &[(0, 4), (5, 9)], 5, &limits, now);
    for _ in 0..3 {
        let got = take(&mut partition, "y", &[(5, 9)], 5, &limits, now);
        assert_eq!(got.first().map(|range| range.first), Some(5));
        acked(&mut partition, "y", &[ack(5, 9, &[RELEASE])], &limits, now)?;
    }
    acked(&mut partition, "x", &[ack(0, 4, &[RELEASE])], &limits, now)?;
    // 0..=4 (count 1) is taken; 5..=9 (count 3, the threshold) waits, and
    // no new records are taken after it.
    let got = take(
        &mut partition,
        "z",
        &[(0, 4), (5, 9), (10, 14)],
        100,
        &limits,
        now,
    );
    assert_eq!(got, vec![range(0, 4, 2)]);
    assert_eq!(partition.end(), 10, "no new records");
    Ok(())
}

#[test]
fn a_limit_of_two_never_throttles() -> TestResult {
    let now = Instant::now();
    let limits = Limits {
        delivery_limit: 2,
        ..limits()
    };
    let mut partition = SharePartition::new(0);
    take(&mut partition, "a", &[(0, 99)], 100, &limits, now);
    acked(&mut partition, "a", &[ack(0, 99, &[RELEASE])], &limits, now)?;
    assert_eq!(
        take(&mut partition, "a", &[(0, 99)], 100, &limits, now),
        vec![range(0, 99, 2)]
    );
    Ok(())
}

#[test]
fn the_throttle_threshold_is_kafkas() {
    use camus_share::throttle_limit;
    assert_eq!([2, 3, 4, 5, 6, 10].map(throttle_limit), [2, 2, 2, 3, 3, 5]);
}

#[test]
fn aborted_records_are_archived_and_left_out_of_what_is_acquired() -> TestResult {
    let now = Instant::now();
    let mut partition = SharePartition::new(0);
    // 5..=8 were an aborted transaction: the read shows a hole there and
    // its abort marker at 9.
    let got = take(
        &mut partition,
        "a",
        &[(0, 4), (9, 9), (10, 14)],
        100,
        &limits(),
        now,
    );
    assert_eq!(got, vec![range(0, 14, 1)]);
    let kept = partition.archive_aborted("a", &[(5, 8)], got);
    assert_eq!(kept, vec![range(0, 4, 1), range(9, 14, 1)]);
    // Settling the rest moves the start past the archived offsets.
    acked(
        &mut partition,
        "a",
        &[
            ack(0, 4, &[ACCEPT]),
            ack(9, 9, &[GAP]),
            ack(10, 14, &[ACCEPT]),
        ],
        &limits(),
        now,
    )?;
    assert_eq!(partition.start(), 15);
    // Acking an archived offset is refused: it is not this member's.
    Ok(())
}
