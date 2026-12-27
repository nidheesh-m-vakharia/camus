//! Linearizable reads that ride out a slow follower.
//!
//! openraft 0.9's `ensure_linearizable` confirms leadership with one round
//! of heartbeats and waits one heartbeat interval for each reply. One late
//! reply from the only other live voter fails the read with
//! `QuorumNotEnough`, though the leader still leads. A fresh round is
//! retried until an election timeout has passed: a quorum that cannot be
//! reached for that long would have elected another leader. Each round is
//! a full confirmation, so a successful read is still linearizable. Any
//! other error, such as a higher vote, is returned at once.

use std::time::Duration;

use openraft::error::{CheckIsLeaderError, RaftError};
use openraft::{LogId, Raft, RaftTypeConfig};

/// First pause between rounds, for replies that fail at once rather than
/// time out; it doubles up to half a heartbeat.
const FIRST_PAUSE: Duration = Duration::from_millis(20);

/// What openraft's leadership check fails with.
pub type CheckError<C> = RaftError<
    <C as RaftTypeConfig>::NodeId,
    CheckIsLeaderError<<C as RaftTypeConfig>::NodeId, <C as RaftTypeConfig>::Node>,
>;

/// [`Raft::ensure_linearizable`], retried while the only problem is a
/// missing quorum, for up to `patience`. Boxed: openraft's error is large.
pub async fn ensure_linearizable<C: RaftTypeConfig>(
    raft: &Raft<C>,
    patience: Duration,
) -> Result<Option<LogId<C::NodeId>>, Box<CheckError<C>>> {
    let deadline = tokio::time::Instant::now() + patience;
    let longest = Duration::from_millis(crate::quic::raft_timeouts().0 / 2);
    let mut pause = FIRST_PAUSE;
    loop {
        match raft.ensure_linearizable().await {
            Err(RaftError::APIError(CheckIsLeaderError::QuorumNotEnough(_)))
                if tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(longest);
            }
            other => return other.map_err(Box::new),
        }
    }
}

/// How long [`ensure_linearizable`] keeps trying: the longest election
/// timeout.
pub fn read_patience() -> Duration {
    Duration::from_millis(crate::quic::raft_timeouts().2)
}

/// Patience for a caller under a tight deadline of its own: two heartbeats.
pub fn short_patience() -> Duration {
    Duration::from_millis(crate::quic::raft_timeouts().0 * 2)
}
