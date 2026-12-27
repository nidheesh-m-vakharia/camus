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

/// Pause between rounds when replies fail at once rather than time out.
const RETRY_PAUSE: Duration = Duration::from_millis(20);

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
    loop {
        match raft.ensure_linearizable().await {
            Err(RaftError::APIError(CheckIsLeaderError::QuorumNotEnough(_)))
                if tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(RETRY_PAUSE).await;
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
