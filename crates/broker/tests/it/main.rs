//! Every broker integration suite, in one test binary. One binary links
//! and starts once, instead of once per suite; on macOS each new binary
//! also waits for a code-signing check before it runs. Each file under
//! `it/` is the module a separate `tests/<name>.rs` binary used to be, so
//! `cargo test -p camus-broker --test it <name>::` runs one suite, and
//! nextest still runs every test in its own process.

mod support;

mod acl;
mod admin;
mod advertised;
mod authorization;
mod backpressure;
mod clients;
mod clock_stamps;
mod cluster;
mod compact;
mod compact_produce;
mod delete_records;
mod describe;
mod ecosystem;
mod epochs;
mod extent_cost;
mod extents;
mod group_configs;
mod group_failover;
mod groups;
mod latency;
mod meta_snapshot;
mod metadata_replay;
mod metrics;
mod mirror;
mod offsets;
mod ordering;
mod pipelined_throughput;
mod pipelining;
mod produce_group;
mod produce_timeout;
mod quic_control;
mod r2;
mod read_cache;
mod replay_outage;
mod restore_cluster;
mod retention;
mod sasl;
mod scram_mtls;
mod shards;
mod share_fetch;
mod share_groups;
mod stress;
mod tail_latency;
mod throughput;
mod topic_configs;
mod txn;
mod unsupported;
mod upload_isolation;
mod verify_snapshot;
mod wal;
mod wal_cluster;
mod wal_faults;
mod wal_majority;
mod wal_shards;
