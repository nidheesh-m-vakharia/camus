//! One share-partition: a share group reading one partition, on that
//! partition's leader. `docs/kafka-share-fetch-port.md` sections 2–4 give
//! Kafka 4.4.0's rules, with citations; the section numbers below refer to
//! it.
//!
//! State is a map of runs over the in-flight window `start..end`: each run
//! is a span of offsets with one record state, delivery count, owner and
//! lock deadline, like Kafka's cached batches. A run splits only where a
//! request names an offset, and adjacent equal runs merge again. An offset
//! in the window outside every run holds no record and counts as finished.
//!
//! Memory: a run is about 64 bytes. Acquisition waits while a
//! share-partition holds [`max_runs`] runs and adds at most six, and an
//! ack that would add runs past the cap is refused, so a share-partition
//! holds at most `max_runs + 6`. How many share-partitions exist is capped
//! by the broker.
//!
//! Acquisition changes state at once; it is never logged (6.2). Acks,
//! releases and lock timeouts return an [`Update`] instead, which leaves the
//! share-partition as it was until [`SharePartition::apply`]. The broker
//! queues the update's changes and start offset as one WAL entry, then
//! applies it without waiting for the commit. Replies, and fetch responses
//! that could hand out freed records, wait for the commit (ADR 0026,
//! "Logging").

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::codes;

/// A record's delivery state (3.2). `id` is what is logged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordState {
    Available,
    Acquired,
    Acknowledged,
    Archived,
}

impl RecordState {
    /// Kafka 4.4.0's persisted id: 0, 1, 2, and 4 (3 is `ARCHIVING`, for the
    /// dead-letter queue Camus does not have).
    pub fn id(self) -> u8 {
        match self {
            RecordState::Available => 0,
            RecordState::Acquired => 1,
            RecordState::Acknowledged => 2,
            RecordState::Archived => 4,
        }
    }

    /// Finished: the start offset may pass it.
    fn terminal(self) -> bool {
        matches!(self, RecordState::Acknowledged | RecordState::Archived)
    }
}

/// The group's settings that govern a share-partition (7.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// `share.record.lock.duration.ms`.
    pub lock: Duration,
    /// `share.delivery.count.limit`.
    pub delivery_limit: u16,
    /// `share.partition.max.record.locks`.
    pub max_locks: usize,
    /// `share.renew.acknowledge.enable`.
    pub renew_enabled: bool,
}

/// One whole log batch from the fetched slice: its first and last offsets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogBatch {
    pub base: i64,
    pub last: i64,
}

/// `share_acquire_mode` (4.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireMode {
    /// `0`: whole log batches; `max_records` may be exceeded to finish one.
    BatchOptimized,
    /// `1`: exactly `max_records`; the rest of the log batch stays
    /// available.
    RecordLimit,
}

/// An acquired range, as `ShareFetch` returns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Acquired {
    pub first: i64,
    pub last: i64,
    pub delivery_count: u16,
}

/// One acknowledgement batch (2.2): one type for every offset, or one per
/// offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckBatch {
    pub first: i64,
    pub last: i64,
    pub types: Vec<i8>,
}

/// A range whose state changed, as it would be logged (6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Change {
    pub first: i64,
    pub last: i64,
    pub state: RecordState,
    pub delivery_count: u16,
}

/// State changes to log as one entry: `changes`, and the start offset
/// they leave, `start`. Nothing changes until [`SharePartition::apply`],
/// which refuses an update built before the share-partition last changed.
#[derive(Debug, Clone)]
pub struct Update {
    pub changes: Vec<Change>,
    pub start: i64,
    base: u64,
    next: SharePartition,
}

/// The most runs a share-partition holds: four per in-flight record lock,
/// and at least 1,024. Each run is about 64 bytes.
pub fn max_runs(limits: &Limits) -> usize {
    limits.max_locks.saturating_mul(4).max(1024)
}

#[derive(Debug, Clone)]
struct Run {
    last: i64,
    state: RecordState,
    count: u16,
    owner: Option<Arc<str>>,
    deadline: Option<Instant>,
}

impl Run {
    fn owned_by(&self, member: &str) -> bool {
        self.state == RecordState::Acquired && self.owner.as_deref() == Some(member)
    }

    fn same(&self, other: &Run) -> bool {
        self.state == other.state
            && self.count == other.count
            && self.owner == other.owner
            && self.deadline == other.deadline
    }
}

/// One share-partition's state.
#[derive(Debug, Clone)]
pub struct SharePartition {
    /// The share-partition start offset: every record below it is finished.
    start: i64,
    /// One past the last offset ever taken into the window.
    end: i64,
    /// Keyed by first offset; no two overlap.
    runs: BTreeMap<i64, Run>,
    /// Bumped by every change, so a stale [`Update`] is refused.
    generation: u64,
}

impl SharePartition {
    /// A share-partition with no in-flight records, starting at `start`:
    /// the logged start offset, or where `share.auto.offset.reset` puts it.
    pub fn new(start: i64) -> Self {
        Self {
            start,
            end: start,
            runs: BTreeMap::new(),
            generation: 0,
        }
    }

    /// Rebuild from the log (ADR 0026, step 2b): `ranges` are the logged
    /// ranges past `start`. Offsets between `start` and the last logged one
    /// that no range covers were acquired, or never delivered, when the log
    /// was written: they are available again, never delivered. The window
    /// ends after the last logged offset.
    pub fn restore(start: i64, ranges: &[crate::LoggedRange]) -> Self {
        let mut runs = BTreeMap::new();
        let mut next = start;
        for range in ranges {
            if range.last < start || range.first > range.last {
                continue;
            }
            let first = range.first.max(next);
            if first > range.last {
                continue;
            }
            if first > next {
                runs.insert(
                    next,
                    Run {
                        last: first - 1,
                        state: RecordState::Available,
                        count: 0,
                        owner: None,
                        deadline: None,
                    },
                );
            }
            runs.insert(
                first,
                Run {
                    last: range.last,
                    state: crate::logged::state_of(range.state),
                    count: range.count,
                    owner: None,
                    deadline: None,
                },
            );
            next = range.last + 1;
        }
        let mut restored = Self {
            start,
            end: next,
            runs,
            generation: 0,
        };
        restored.advance();
        restored.coalesce();
        restored
    }

    pub fn start(&self) -> i64 {
        self.start
    }

    /// One past the last offset taken into the window.
    pub fn end(&self) -> i64 {
        self.end
    }

    /// Records past the start that are finished, acknowledged or archived:
    /// Kafka's `deliveryCompleteCount`, which describe subtracts for lag.
    pub fn completed(&self) -> u64 {
        self.runs
            .range(self.start..)
            .filter(|(_, run)| run.state.terminal())
            .map(|(offset, run)| u64::try_from(run.last - offset + 1).unwrap_or(0))
            .sum()
    }

    /// Offsets in the window, finished ones and gaps included (3.4).
    pub fn in_flight(&self) -> usize {
        if self.runs.is_empty() {
            0
        } else {
            usize::try_from(self.end - self.start).unwrap_or(usize::MAX)
        }
    }

    /// Where the next fetch reads: the first available record in the
    /// window, else the end of the window (3.4).
    pub fn next_fetch_offset(&self) -> i64 {
        self.runs
            .range(self.start..)
            .find(|(_, run)| run.state == RecordState::Available)
            .map_or(self.end, |(offset, _)| *offset)
    }

    /// Whether a fetch may acquire anything: a record to redeliver inside
    /// the window, or room under the in-flight cap (3.7).
    pub fn can_acquire(&self, limits: &Limits) -> bool {
        self.next_fetch_offset() < self.end || self.in_flight() < limits.max_locks
    }

    /// The earliest lock deadline, for the caller's timer.
    pub fn next_deadline(&self) -> Option<Instant> {
        self.runs.values().filter_map(|run| run.deadline).min()
    }

    /// Acquire for `member` from one fetched log slice, given as its whole
    /// log batches in offset order, read at [`Self::next_fetch_offset`]
    /// (4.2, 4.3). `budget` is what is left of the request's
    /// `max_records`.
    ///
    /// One allowance covers the request: the budget, capped by the room
    /// under `share.partition.max.record.locks`, or the whole budget for
    /// redelivery when there is no room (3.7). Available records in the
    /// window are redelivered first. New records take the rest, from the
    /// window's end, extended to the end of the log batch holding the last
    /// allowed offset, so whole log batches are taken; in record-limit mode
    /// the extension stays available. New ranges split at a log batch start
    /// once a range holds `batch_size` records, in batch-optimized mode.
    #[allow(clippy::too_many_arguments)]
    pub fn acquire(
        &mut self,
        member: &str,
        batches: &[LogBatch],
        budget: usize,
        mode: AcquireMode,
        batch_size: usize,
        limits: &Limits,
        now: Instant,
    ) -> Vec<Acquired> {
        let (Some(first), Some(last)) = (batches.first(), batches.last()) else {
            return Vec::new();
        };
        let slice_last = last.last;
        // At the run cap, acquisition waits for acks and lock expiry.
        if slice_last < self.start || self.runs.len() >= max_runs(limits) {
            return Vec::new();
        }
        let room = limits.max_locks.saturating_sub(self.in_flight());
        let from = self.next_fetch_offset().max(self.start);
        let allowance = if room > 0 {
            budget.min(room)
        } else if from < self.end {
            budget
        } else {
            0
        };
        let mut left = i64::try_from(allowance).unwrap_or(i64::MAX);
        if left == 0 {
            return Vec::new();
        }
        let owner: Arc<str> = Arc::from(member);
        let deadline = now + limits.lock;
        let mut out = Vec::new();
        self.generation += 1;

        // Records that compaction removed before the slice's first batch
        // are archived, in memory only (4.2 step 3).
        let compacted = first.base.min(self.end);
        if from < compacted {
            self.split(from);
            self.split(compacted);
            for (_, run) in self.runs.range_mut(from..compacted) {
                if run.state == RecordState::Available {
                    run.state = RecordState::Archived;
                }
            }
        }

        let low = from.max(first.base);
        let high = slice_last.min(self.end - 1);
        // Set when throttling ends this acquisition early.
        let mut throttled = false;
        if low <= high {
            self.split(low);
            self.split(high + 1);
            let available: Vec<i64> = self
                .runs
                .range(low..=high)
                .filter(|(_, run)| run.state == RecordState::Available)
                .map(|(offset, _)| *offset)
                .collect();
            let throttle = throttle_limit(limits.delivery_limit);
            for offset in available {
                if left == 0 {
                    break;
                }
                let Some((len, count)) = self
                    .runs
                    .get(&offset)
                    .map(|run| (run.last - offset + 1, run.count))
                else {
                    continue;
                };
                // Throttling near the delivery limit (3.9), so one poison
                // record does not take its whole batch to the limit with it.
                // A record on its last attempt goes alone; a run at or past
                // the threshold goes alone, halved each attempt. Either ends
                // this acquisition, new records included.
                let last_attempt =
                    limits.delivery_limit > 2 && count == limits.delivery_limit.saturating_sub(1);
                if last_attempt || count >= throttle {
                    throttled = true;
                    if !out.is_empty() {
                        break;
                    }
                    let batch = batches
                        .iter()
                        .find(|batch| batch.base <= offset && offset <= batch.last);
                    let cap = if last_attempt {
                        1
                    } else {
                        let size = batch.map_or(len, |batch| batch.last - batch.base + 1);
                        let shift = u32::from(count - throttle + 1);
                        size.checked_shr(shift).unwrap_or(0).max(1)
                    };
                    // Within the log batch it was halved from.
                    let in_batch = batch.map_or(len, |batch| batch.last - offset + 1);
                    let take = cap.min(left).min(len).min(in_batch);
                    if take < len {
                        self.split(offset + take);
                    }
                    if let Some(run) = self.runs.get_mut(&offset) {
                        run.state = RecordState::Acquired;
                        run.count = run.count.saturating_add(1);
                        run.owner = Some(Arc::clone(&owner));
                        run.deadline = Some(deadline);
                        out.push(Acquired {
                            first: offset,
                            last: run.last,
                            delivery_count: run.count,
                        });
                    }
                    break;
                }
                if left < len {
                    self.split(offset + left);
                }
                if let Some(run) = self.runs.get_mut(&offset) {
                    run.state = RecordState::Acquired;
                    run.count = run.count.saturating_add(1);
                    run.owner = Some(Arc::clone(&owner));
                    run.deadline = Some(deadline);
                    left -= run.last - offset + 1;
                    out.push(Acquired {
                        first: offset,
                        last: run.last,
                        delivery_count: run.count,
                    });
                }
            }
        }

        let cached = self.runs.range(self.start..).next().is_some();
        let next_batch = batches.iter().find(|batch| batch.last >= self.end);
        if let (true, true, false, Some(batch)) = (room > 0, left > 0, throttled, next_batch) {
            // A slice that overlaps the cached records continues from the
            // window's end, so a gap before the next batch is acquired too
            // (4.2 step 7). Otherwise new records start at the batch, and
            // an empty window opens there (4.2 step 5, 3.4).
            let first_new = if cached && first.base < self.end {
                self.end
            } else {
                self.end.max(batch.base)
            };
            let allowed = first_new.saturating_add(left - 1);
            let last_new = batches
                .iter()
                .find(|batch| batch.last >= allowed)
                .map_or(slice_last, |batch| batch.last);
            let acquired_last = match mode {
                AcquireMode::BatchOptimized => last_new,
                AcquireMode::RecordLimit => allowed.min(last_new),
            };
            if !cached {
                self.start = first_new;
            }
            self.runs.insert(
                first_new,
                Run {
                    last: acquired_last,
                    state: RecordState::Acquired,
                    count: 1,
                    owner: Some(owner),
                    deadline: Some(deadline),
                },
            );
            if acquired_last < last_new {
                // The rest of the log batch: in the window, never delivered.
                self.runs.insert(
                    acquired_last + 1,
                    Run {
                        last: last_new,
                        state: RecordState::Available,
                        count: 0,
                        owner: None,
                        deadline: None,
                    },
                );
            }
            self.end = last_new + 1;
            out.extend(new_ranges(
                batches,
                first_new,
                acquired_last,
                mode,
                batch_size,
            ));
        }
        self.advance();
        self.coalesce();
        out
    }

    /// Archive the offsets of aborted transactions that `member` has just
    /// acquired, for a `read_committed` group (4.5): in memory only, never
    /// logged, as in Kafka, and they are taken out of `acquired`. A rebuilt
    /// share-partition finds them available, and the next `read_committed`
    /// fetch archives them again.
    pub fn archive_aborted(
        &mut self,
        member: &str,
        aborted: &[(i64, i64)],
        acquired: Vec<Acquired>,
    ) -> Vec<Acquired> {
        if aborted.is_empty() {
            return acquired;
        }
        self.generation += 1;
        for &(first, last) in aborted {
            let first = first.max(self.start);
            if first > last {
                continue;
            }
            self.split(first);
            if let Some(after) = last.checked_add(1) {
                self.split(after);
            }
            for (_, run) in self.runs.range_mut(first..=last) {
                if run.owned_by(member) {
                    run.state = RecordState::Archived;
                    run.owner = None;
                    run.deadline = None;
                }
            }
        }
        self.advance();
        self.coalesce();
        let mut out = Vec::with_capacity(acquired.len());
        for range in acquired {
            let mut pieces = vec![(range.first, range.last)];
            for &(first, last) in aborted {
                pieces = pieces
                    .into_iter()
                    .flat_map(|(from, to)| {
                        if to < first || from > last {
                            return vec![(from, to)];
                        }
                        let mut kept = Vec::new();
                        if from < first {
                            kept.push((from, first - 1));
                        }
                        if to > last {
                            kept.push((last + 1, to));
                        }
                        kept
                    })
                    .collect();
            }
            out.extend(pieces.into_iter().map(|(first, last)| Acquired {
                first,
                last,
                delivery_count: range.delivery_count,
            }));
        }
        out
    }

    /// `member`'s acknowledgements, all or none (2.4), as an [`Update`].
    /// Offsets below the start are finished already and skipped, as are
    /// offsets outside every run. RENEW restarts locks and logs nothing.
    pub fn acknowledge(
        &self,
        member: &str,
        acks: &[AckBatch],
        limits: &Limits,
        now: Instant,
    ) -> Result<Update, i16> {
        let mut next = self.clone();
        let mut changed = Vec::new();
        for ack in acks {
            check_batch(ack, 4)?;
            if ack.last < next.start {
                continue;
            }
            // 2.4 step 3: where the batch falls against the cached runs.
            let Some(last_cached) = next.runs.last_key_value().map(|(_, run)| run.last) else {
                return Err(codes::INVALID_RECORD_STATE);
            };
            let floor = next.runs.range(..=ack.first).next_back().is_some();
            if !floor && !(ack.first <= next.start && next.start <= ack.last) {
                return Err(codes::INVALID_RECORD_STATE);
            }
            if ack.first > last_cached || ack.last > last_cached {
                return Err(codes::INVALID_REQUEST);
            }
            for (low, high, ty) in segments(ack, ack.first.max(next.start)) {
                next.split(low);
                next.split(high + 1);
                let offsets: Vec<i64> = next.runs.range(low..=high).map(|(o, _)| *o).collect();
                for offset in offsets {
                    let Some(run) = next.runs.get_mut(&offset) else {
                        continue;
                    };
                    if !run.owned_by(member) {
                        return Err(codes::INVALID_RECORD_STATE);
                    }
                    let state = match ty {
                        4 => {
                            if !limits.renew_enabled {
                                return Err(codes::INVALID_RECORD_STATE);
                            }
                            run.deadline = Some(now + limits.lock);
                            continue;
                        }
                        1 => RecordState::Acknowledged,
                        2 if run.count < limits.delivery_limit => RecordState::Available,
                        _ => RecordState::Archived,
                    };
                    run.state = state;
                    run.owner = None;
                    run.deadline = None;
                    changed.push(Change {
                        first: offset,
                        last: run.last,
                        state,
                        delivery_count: run.count,
                    });
                }
            }
        }
        next.advance();
        next.coalesce();
        // Refused only for adding runs past the cap, so acks that shrink
        // the state always go through.
        if next.runs.len() > self.runs.len().max(max_runs(limits)) {
            return Err(codes::INVALID_RECORD_STATE);
        }
        Ok(Update {
            changes: merge(changed),
            start: next.start,
            base: self.generation,
            next,
        })
    }

    /// Records whose lock ran out by `now`, returned to available or
    /// archived at the delivery limit, keeping their count (3.8). `None`
    /// if nothing is due.
    pub fn expire(&self, limits: &Limits, now: Instant) -> Option<Update> {
        self.return_where(limits, |run| run.deadline.is_some_and(|at| at <= now))
    }

    /// Every record `member` holds, returned as its session closes (3.10).
    pub fn release_member(&self, member: &str, limits: &Limits) -> Option<Update> {
        self.return_where(limits, |run| run.owned_by(member))
    }

    /// Take an [`Update`] into effect, once its entry is queued. Returns
    /// false, changing nothing, if the share-partition changed after the
    /// update was built; build it again under the same lock.
    pub fn apply(&mut self, update: Update) -> bool {
        if update.base != self.generation {
            return false;
        }
        let generation = self.generation + 1;
        *self = update.next;
        self.generation = generation;
        true
    }

    /// Move the start to `log_start` after the log was trimmed past it
    /// (3.5): available records below it are archived; acquired ones stay
    /// until their lock runs out. In memory only: the next update carries
    /// the new start.
    pub fn reset_start(&mut self, log_start: i64) {
        if log_start <= self.start {
            return;
        }
        self.generation += 1;
        self.split(log_start);
        for (_, run) in self.runs.range_mut(..log_start) {
            if run.state == RecordState::Available {
                run.state = RecordState::Archived;
            }
        }
        self.start = log_start;
        self.end = self.end.max(log_start);
        self.advance();
        self.coalesce();
    }

    fn return_where(&self, limits: &Limits, matches: impl Fn(&Run) -> bool) -> Option<Update> {
        let mut next = self.clone();
        let start = next.start;
        let mut changed = Vec::new();
        for (offset, run) in next.runs.iter_mut() {
            if run.state != RecordState::Acquired || !matches(run) {
                continue;
            }
            // Runs never straddle the start, so this run is wholly below it
            // or wholly at or past it.
            let state = if *offset < start || run.count >= limits.delivery_limit {
                RecordState::Archived
            } else {
                RecordState::Available
            };
            run.state = state;
            run.owner = None;
            run.deadline = None;
            changed.push(Change {
                first: *offset,
                last: run.last,
                state,
                delivery_count: run.count,
            });
        }
        if changed.is_empty() {
            return None;
        }
        next.advance();
        next.coalesce();
        Some(Update {
            changes: merge(changed),
            start: next.start,
            base: self.generation,
            next,
        })
    }

    /// Make `at` the first offset of a run, if a run covers it.
    fn split(&mut self, at: i64) {
        let Some((&first, run)) = self.runs.range(..at).next_back() else {
            return;
        };
        if run.last < at {
            return;
        }
        let tail = run.clone();
        if let Some(head) = self.runs.get_mut(&first) {
            head.last = at - 1;
        }
        self.runs.insert(at, tail);
    }

    /// Merge adjacent equal runs, never across the start.
    fn coalesce(&mut self) {
        let mut merged: BTreeMap<i64, Run> = BTreeMap::new();
        for (offset, run) in std::mem::take(&mut self.runs) {
            if offset != self.start {
                if let Some(mut previous) = merged.last_entry() {
                    let previous = previous.get_mut();
                    if previous.last + 1 == offset && previous.same(&run) {
                        previous.last = run.last;
                        continue;
                    }
                }
            }
            merged.insert(offset, run);
        }
        self.runs = merged;
    }

    /// Move the start past the leading finished runs and gaps (3.5).
    /// Finished runs below the start are dropped; acquired ones left below
    /// it by [`Self::reset_start`] stay until their lock ends, without
    /// holding the start back.
    fn advance(&mut self) {
        let below: Vec<i64> = self
            .runs
            .range(..self.start)
            .filter(|(_, run)| run.state.terminal())
            .map(|(offset, _)| *offset)
            .collect();
        for offset in below {
            self.runs.remove(&offset);
        }
        loop {
            let Some((&offset, run)) = self.runs.range(self.start..).next() else {
                self.start = self.start.max(self.end);
                break;
            };
            if !run.state.terminal() {
                // A gap before it holds no record.
                self.start = offset;
                break;
            }
            let last = run.last;
            self.runs.remove(&offset);
            self.start = last + 1;
        }
        self.end = self.end.max(self.start);
    }
}

/// The structure KafkaApis and `AcknowledgeType.forId` require of one
/// batch; `INVALID_REQUEST` otherwise. Offsets are client input, so the
/// span is checked without overflow.
fn check_batch(ack: &AckBatch, max_type: i8) -> Result<(), i16> {
    // One type per offset: the count must match the span, which only a
    // per-offset batch needs, so a wide single-type batch cannot overflow.
    let per_offset_fits = ack.types.len() <= 1
        || ack
            .last
            .checked_sub(ack.first)
            .is_some_and(|span| i64::try_from(ack.types.len() - 1).ok() == Some(span));
    if ack.first > ack.last
        || ack.types.is_empty()
        || !per_offset_fits
        || ack.types.iter().any(|ty| *ty < 0 || *ty > max_type)
    {
        return Err(codes::INVALID_REQUEST);
    }
    Ok(())
}

/// KafkaApis' checks on one partition's acknowledgement batches, in
/// order, before the share-partition sees them (2.3). `max_type` is 4 on
/// version 2 and 3 on version 1; RENEW needs `is_renew_ack`. Any failure
/// refuses the whole partition with `INVALID_REQUEST`.
pub fn validate_acks(acks: &[AckBatch], max_type: i8, is_renew_ack: bool) -> Result<(), i16> {
    // KafkaApis starts from -1, so a first offset below -1 is refused.
    let mut previous_last: Option<i64> = Some(-1);
    for ack in acks {
        check_batch(ack, max_type)?;
        if previous_last.is_some_and(|last| ack.first < last)
            || (!is_renew_ack && ack.types.contains(&4))
        {
            return Err(codes::INVALID_REQUEST);
        }
        previous_last = Some(ack.last);
    }
    Ok(())
}

/// One checked batch from `low` on, as spans of one type: one span for a
/// single type, else one per run of equal types.
fn segments(ack: &AckBatch, low: i64) -> Vec<(i64, i64, i8)> {
    if let [ty] = ack.types.as_slice() {
        return vec![(low, ack.last, *ty)];
    }
    let mut out: Vec<(i64, i64, i8)> = Vec::new();
    let skip = usize::try_from(low - ack.first).unwrap_or(usize::MAX);
    for (offset, ty) in (low..=ack.last).zip(ack.types.iter().skip(skip)) {
        match out.last_mut() {
            Some((_, high, last_ty)) if *last_ty == *ty => *high = offset,
            _ => out.push((offset, offset, *ty)),
        }
    }
    out
}

/// Kafka's throttle threshold, `max(2, ceil(limit / 2))` (3.9): a record
/// delivered this many times is redelivered in shrinking batches.
pub fn throttle_limit(limit: u16) -> u16 {
    limit.div_ceil(2).max(2)
}

/// A new acquisition's response ranges: split at a log batch start once
/// a range holds `batch_size` records in batch-optimized mode, else one
/// range (4.3).
fn new_ranges(
    batches: &[LogBatch],
    first: i64,
    last: i64,
    mode: AcquireMode,
    batch_size: usize,
) -> Vec<Acquired> {
    let mut out = Vec::new();
    let mut from = first;
    if mode == AcquireMode::BatchOptimized && batch_size > 0 {
        let size = i64::try_from(batch_size).unwrap_or(i64::MAX);
        for batch in batches {
            if batch.base > from && batch.base <= last && batch.base - from >= size {
                out.push(Acquired {
                    first: from,
                    last: batch.base - 1,
                    delivery_count: 1,
                });
                from = batch.base;
            }
        }
    }
    out.push(Acquired {
        first: from,
        last,
        delivery_count: 1,
    });
    out
}

/// Changed runs, sorted, with adjacent equal changes merged.
fn merge(mut changed: Vec<Change>) -> Vec<Change> {
    changed.sort_by_key(|change| change.first);
    let mut out: Vec<Change> = Vec::new();
    for change in changed {
        if let Some(last) = out.last_mut() {
            if change.first == last.last + 1
                && change.state == last.state
                && change.delivery_count == last.delivery_count
            {
                last.last = change.last;
                continue;
            }
        }
        out.push(change);
    }
    out
}
