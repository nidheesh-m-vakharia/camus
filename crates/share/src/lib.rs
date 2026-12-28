//! KIP-932 share groups, the parts that hold state on the partition leader
//! (ADR 0026, step 2): the share-partition state machine and the share
//! session cache. Pure: no I/O and no clock of its own; callers pass time
//! in. The broker drives it, and the WAL shard replays what it logs.
//!
//! The rules follow Kafka 4.4.0's `SharePartition` and `ShareSessionCache`,
//! as recorded with citations in `docs/kafka-share-fetch-port.md`. Kafka
//! keeps cached batches that it splits into per-offset state on demand;
//! this keeps runs of offsets that split and merge as requests name
//! offsets, which gives the same record states. Redelivery splits a run at
//! the budget where Kafka would take a whole cached batch. Throttling near the delivery limit, read_committed filtering,
//! and reloading logged state come with later steps of ADR 0026.

mod logged;
mod partition;
mod session;

pub use logged::{Logged, LoggedRange};
pub use partition::{
    max_runs, throttle_limit, validate_acks, AckBatch, AcquireMode, Acquired, Change, Limits,
    LogBatch, RecordState, SharePartition, Update,
};
pub use session::{AckContext, FetchContext, Partition, SessionKey, Sessions};

/// Kafka error codes these return.
pub mod codes {
    pub const INVALID_REQUEST: i16 = 42;
    pub const INVALID_RECORD_STATE: i16 = 121;
    pub const SHARE_SESSION_NOT_FOUND: i16 = 122;
    pub const INVALID_SHARE_SESSION_EPOCH: i16 = 123;
    pub const SHARE_SESSION_LIMIT_REACHED: i16 = 133;
}
