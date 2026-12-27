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

    /// Take one logged update: `changes`, sorted and not overlapping as
    /// `SharePartition` produces them, overwrite the ranges they cover, and
    /// everything below the start goes. The start only moves forward, as
    /// Kafka's share coordinator takes the larger one. One pass over both
    /// lists, since this runs in every replica's apply.
    pub fn apply(&mut self, start: i64, changes: &[LoggedRange]) {
        self.start = self.start.max(start);
        let start = self.start;
        let mut out: Vec<LoggedRange> = Vec::with_capacity(self.ranges.len() + changes.len());
        let mut push = |range: LoggedRange| {
            if range.last < start || range.first > range.last {
                return;
            }
            let range = LoggedRange {
                first: range.first.max(start),
                ..range
            };
            if let Some(previous) = out.last_mut() {
                if previous.last + 1 == range.first
                    && previous.state == range.state
                    && previous.count == range.count
                {
                    previous.last = range.last;
                    return;
                }
            }
            out.push(range);
        };
        let mut old = std::mem::take(&mut self.ranges).into_iter().peekable();
        // The part of the current old range not yet emitted.
        let mut rest: Option<LoggedRange> = None;
        for change in changes.iter().filter(|change| change.first <= change.last) {
            loop {
                let Some(range) = rest.take().or_else(|| old.next()) else {
                    break;
                };
                if range.last < change.first {
                    push(range);
                    continue;
                }
                if range.first < change.first {
                    push(LoggedRange {
                        last: change.first - 1,
                        ..range
                    });
                }
                if range.last > change.last {
                    // What is left past the change, which may be all of a
                    // range that starts after it.
                    rest = Some(LoggedRange {
                        first: range.first.max(change.last + 1),
                        ..range
                    });
                    break;
                }
                // Wholly covered from here on: dropped.
                if old.peek().is_none_or(|next| next.first > change.last) {
                    break;
                }
            }
            push(*change);
        }
        if let Some(range) = rest {
            push(range);
        }
        for range in old {
            push(range);
        }
        self.ranges = out;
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
