//! A share-partition as it is logged (ADR 0026, step 2b): the start offset
//! and every range whose state a logged change set, with that state and its
//! delivery count. Kafka's share coordinator keeps the same (section 6 of
//! `docs/kafka-share-fetch-port.md`). Acquisitions are never logged, so a
//! rebuilt share-partition has nothing acquired: a record that was out when
//! the leader changed is available again at its last logged count.
//!
//! Memory: a change overwrites the ranges it covers and adjacent equal
//! ranges merge, so this holds no more ranges than the share-partition it
//! came from has runs, at 19 bytes each in the log.

use serde::{Deserialize, Serialize};

use crate::partition::{Change, RecordState, SharePartition};

/// One logged range: `state` is Kafka's persisted state id (0 available, 2
/// acknowledged, 4 archived).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoggedRange {
    pub first: i64,
    pub last: i64,
    pub state: u8,
    pub count: u16,
}

impl From<&Change> for LoggedRange {
    fn from(change: &Change) -> Self {
        Self {
            first: change.first,
            last: change.last,
            state: change.state.id(),
            count: change.delivery_count,
        }
    }
}

/// A share-partition's logged state.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Default)]
pub struct Logged {
    pub start: i64,
    /// Sorted, not overlapping, all at or past `start`.
    pub ranges: Vec<LoggedRange>,
}

impl Logged {
    pub fn new(start: i64) -> Self {
        Self {
            start,
            ranges: Vec::new(),
        }
    }

    /// Take one logged update: `changes` overwrite the ranges they cover,
    /// and everything below `start` goes.
    pub fn apply(&mut self, start: i64, changes: &[LoggedRange]) {
        let mut ranges = std::mem::take(&mut self.ranges);
        for change in changes {
            if change.first > change.last {
                continue;
            }
            let mut kept = Vec::with_capacity(ranges.len() + 2);
            for range in ranges {
                if range.last < change.first || range.first > change.last {
                    kept.push(range);
                    continue;
                }
                if range.first < change.first {
                    kept.push(LoggedRange {
                        last: change.first - 1,
                        ..range
                    });
                }
                if range.last > change.last {
                    kept.push(LoggedRange {
                        first: change.last + 1,
                        ..range
                    });
                }
            }
            kept.push(*change);
            kept.sort_by_key(|range| range.first);
            ranges = kept;
        }
        self.start = start;
        let mut merged: Vec<LoggedRange> = Vec::with_capacity(ranges.len());
        for range in ranges {
            if range.last < start {
                continue;
            }
            let range = LoggedRange {
                first: range.first.max(start),
                ..range
            };
            if let Some(previous) = merged.last_mut() {
                if previous.last + 1 == range.first
                    && previous.state == range.state
                    && previous.count == range.count
                {
                    previous.last = range.last;
                    continue;
                }
            }
            merged.push(range);
        }
        self.ranges = merged;
    }

    /// The share-partition this describes, with nothing acquired.
    pub fn restore(&self) -> SharePartition {
        SharePartition::restore(self.start, &self.ranges)
    }
}

/// The record state for a logged id. An acquired state is never logged; it
/// reads as available.
pub(crate) fn state_of(id: u8) -> RecordState {
    match id {
        2 => RecordState::Acknowledged,
        3 | 4 => RecordState::Archived,
        _ => RecordState::Available,
    }
}
