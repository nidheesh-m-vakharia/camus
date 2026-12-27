//! Share sessions: which partitions a member's `ShareFetch` covers on this
//! broker, and the epoch that orders its requests. Section 1 of
//! `docs/kafka-share-fetch-port.md` gives Kafka 4.4.0's rules.
//!
//! Memory: at most `max_sessions` sessions (`group.share.max.share.sessions`,
//! refused when full, never evicted), each with at most `max_partitions`
//! partitions, and one connection entry per session.

use std::collections::{HashMap, HashSet};

use uuid::Uuid;

use crate::codes;

/// A topic id and partition index.
pub type Partition = (Uuid, i32);

/// One session per member per broker.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SessionKey {
    pub group: String,
    pub member: String,
}

/// What a `ShareFetch` does, given its session epoch (1.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchContext {
    /// Epoch 0: a new session holding the request's partitions. Every
    /// partition in the result is sent.
    Full { partitions: Vec<Partition> },
    /// The session's next epoch: fetch every partition in the session, in
    /// this order, and send only what [`Sessions::respond`] keeps.
    Incremental { partitions: Vec<Partition> },
    /// Epoch -1: fetch nothing, apply the acks, then [`Sessions::release`].
    Final,
}

/// What a `ShareAcknowledge` does (1.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckContext {
    Incremental,
    /// Epoch -1: apply the acks, then [`Sessions::release`].
    Final,
}

#[derive(Debug, Clone)]
struct Cached {
    partition: Partition,
    /// Sent in the next incremental response even with nothing to say.
    update: bool,
}

#[derive(Debug, Clone)]
struct Session {
    /// The epoch the next request must carry.
    epoch: i32,
    connection: u64,
    /// In fetch order.
    partitions: Vec<Cached>,
}

/// The share sessions on this broker.
#[derive(Debug)]
pub struct Sessions {
    max_sessions: usize,
    max_partitions: usize,
    sessions: HashMap<SessionKey, Session>,
    /// The session each connection opened last, so its close releases it.
    connections: HashMap<u64, SessionKey>,
}

/// `ShareRequestMetadata.nextEpoch`: after `i32::MAX` comes 1, never 0.
fn next_epoch(epoch: i32) -> i32 {
    if epoch < 0 {
        -1
    } else if epoch == i32::MAX {
        1
    } else {
        epoch + 1
    }
}

impl Sessions {
    pub fn new(max_sessions: usize, max_partitions: usize) -> Self {
        Self {
            max_sessions,
            max_partitions,
            sessions: HashMap::new(),
            connections: HashMap::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    /// Open, check, or close `key`'s session for a `ShareFetch` on
    /// `connection` (1.3). `topics` are the request's partitions, those that
    /// only carry acks included; `forgotten` are its forgotten ones.
    pub fn fetch(
        &mut self,
        key: &SessionKey,
        connection: u64,
        epoch: i32,
        topics: &[Partition],
        forgotten: &[Partition],
        has_acks: bool,
    ) -> Result<FetchContext, i16> {
        match epoch {
            0 => {
                if has_acks {
                    return Err(codes::INVALID_REQUEST);
                }
                let mut seen = HashSet::new();
                let partitions: Vec<Cached> = topics
                    .iter()
                    .filter(|partition| seen.insert(**partition))
                    .map(|partition| Cached {
                        partition: *partition,
                        update: false,
                    })
                    .collect();
                // Camus' own cap, checked before the old session goes.
                if partitions.len() > self.max_partitions {
                    return Err(codes::INVALID_REQUEST);
                }
                // The old session goes first, without releasing its records.
                self.remove(key);
                if self.sessions.len() >= self.max_sessions {
                    return Err(codes::SHARE_SESSION_LIMIT_REACHED);
                }
                let listed = partitions.iter().map(|cached| cached.partition).collect();
                self.sessions.insert(
                    key.clone(),
                    Session {
                        epoch: next_epoch(0),
                        connection,
                        partitions,
                    },
                );
                self.connections.insert(connection, key.clone());
                Ok(FetchContext::Full { partitions: listed })
            }
            -1 => {
                if self.sessions.contains_key(key) {
                    Ok(FetchContext::Final)
                } else {
                    Err(codes::SHARE_SESSION_NOT_FOUND)
                }
            }
            _ => {
                let max = self.max_partitions;
                let session = self.check(key, epoch)?;
                let mut partitions = session.partitions.clone();
                let mut seen: HashSet<Partition> =
                    partitions.iter().map(|cached| cached.partition).collect();
                for partition in topics {
                    if seen.insert(*partition) {
                        partitions.push(Cached {
                            partition: *partition,
                            update: true,
                        });
                    }
                }
                let forgotten: HashSet<&Partition> = forgotten.iter().collect();
                partitions.retain(|cached| !forgotten.contains(&cached.partition));
                if partitions.len() > max {
                    return Err(codes::INVALID_REQUEST);
                }
                let listed = partitions.iter().map(|cached| cached.partition).collect();
                session.partitions = partitions;
                session.epoch = next_epoch(session.epoch);
                Ok(FetchContext::Incremental { partitions: listed })
            }
        }
    }

    /// Check `key`'s session for a `ShareAcknowledge` (1.4). It shares the
    /// fetch epoch and never changes the session's partitions.
    pub fn acknowledge(&mut self, key: &SessionKey, epoch: i32) -> Result<AckContext, i16> {
        match epoch {
            0 => Err(codes::INVALID_SHARE_SESSION_EPOCH),
            -1 => {
                if self.sessions.contains_key(key) {
                    Ok(AckContext::Final)
                } else {
                    Err(codes::SHARE_SESSION_NOT_FOUND)
                }
            }
            _ => {
                let session = self.check(key, epoch)?;
                session.epoch = next_epoch(session.epoch);
                Ok(AckContext::Incremental)
            }
        }
    }

    /// Which partitions an incremental response at `epoch` sends (1.3).
    /// `results` holds each fetched or acked partition: whether it has
    /// records and whether it has an error. A partition is sent if it has
    /// either, or has news since the last response. A partition that
    /// returned records moves to the back of the fetch order. Refused when
    /// another request moved the session on meanwhile.
    pub fn respond(
        &mut self,
        key: &SessionKey,
        epoch: i32,
        results: &[(Partition, bool, bool)],
    ) -> Result<Vec<Partition>, i16> {
        let Some(session) = self.sessions.get_mut(key) else {
            return Err(codes::SHARE_SESSION_NOT_FOUND);
        };
        if session.epoch != next_epoch(epoch) {
            return Err(codes::INVALID_SHARE_SESSION_EPOCH);
        }
        let mut sent = Vec::new();
        let mut back = Vec::new();
        for (partition, records, error) in results {
            let Some(at) = session
                .partitions
                .iter()
                .position(|cached| cached.partition == *partition)
            else {
                continue;
            };
            let cached = &mut session.partitions[at];
            if *records || *error || cached.update {
                sent.push(*partition);
                // An error is sent again once it clears.
                cached.update = *error;
            }
            if *records {
                back.push(*partition);
            }
        }
        for partition in back {
            if let Some(at) = session
                .partitions
                .iter()
                .position(|cached| cached.partition == partition)
            {
                let cached = session.partitions.remove(at);
                session.partitions.push(cached);
            }
        }
        Ok(sent)
    }

    /// End `key`'s session (1.6). Returns its partitions, on which the
    /// caller releases the member's records, and whether its group has no
    /// session left on this broker; `None` if there was none.
    pub fn release(&mut self, key: &SessionKey) -> Option<(Vec<Partition>, bool)> {
        let partitions = self.remove(key)?;
        Some((partitions, !self.has_group(&key.group)))
    }

    /// Whether `group` has a session on this broker. Once it has none, the
    /// caller drops the group's share-partitions (1.5).
    pub fn has_group(&self, group: &str) -> bool {
        self.sessions.keys().any(|key| key.group == group)
    }

    /// `connection` closed (1.5): end the session it opened last, unless
    /// that session was replaced since. Returns the key, its partitions,
    /// and whether its group has no session left on this broker.
    pub fn disconnect(&mut self, connection: u64) -> Option<(SessionKey, Vec<Partition>, bool)> {
        let key = self.connections.get(&connection)?.clone();
        let (partitions, empty) = self.release(&key)?;
        Some((key, partitions, empty))
    }

    fn check(&mut self, key: &SessionKey, epoch: i32) -> Result<&mut Session, i16> {
        let Some(session) = self.sessions.get_mut(key) else {
            return Err(codes::SHARE_SESSION_NOT_FOUND);
        };
        if session.epoch != epoch {
            return Err(codes::INVALID_SHARE_SESSION_EPOCH);
        }
        Ok(session)
    }

    fn remove(&mut self, key: &SessionKey) -> Option<Vec<Partition>> {
        let session = self.sessions.remove(key)?;
        if self.connections.get(&session.connection) == Some(key) {
            self.connections.remove(&session.connection);
        }
        Some(
            session
                .partitions
                .into_iter()
                .map(|cached| cached.partition)
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::next_epoch;

    #[test]
    fn epochs_wrap_to_one_and_close_at_minus_one() {
        assert_eq!(next_epoch(0), 1);
        assert_eq!(next_epoch(i32::MAX), 1);
        assert_eq!(next_epoch(-1), -1);
    }
}
