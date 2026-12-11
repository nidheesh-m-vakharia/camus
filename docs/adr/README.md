# Architecture decision records

Records 0001–0013 were accepted on 2026-11-05 and are implemented, with the
amendments their files note. 0014, 0015, 0016, and 0017 are accepted. 0016
sends votes, empty heartbeats, and shard announcements over QUIC when
`CAMUS_QUIC` is `on`; it is off by default. 0018, 0019, 0020, and 0021 are
accepted. 0018 is built through phase 2; its phase 3 is accepted and being built. 0022, 0024,
0025, and 0026 are proposed.

| ADR | Title |
| --- | --- |
| [0001](0001-system-architecture.md) | System architecture and crate boundaries |
| [0002](0002-kafka-compatibility-pin.md) | Pin Apache Kafka 4.4.0 as the behavior reference |
| [0003](0003-wire-protocol.md) | Generated wire protocol, ApiVersions, errors |
| [0004](0004-metadata-raft.md) | Metadata Raft group and snapshots |
| [0005](0005-durability-and-acks.md) | `wal` and `r2` ack barriers |
| [0006](0006-wal-shards.md) | Multi-raft WAL shards and the uploader |
| [0007](0007-r2-layout-and-cost.md) | Bundled R2 objects, consistency, cost model |
| [0008](0008-failure-and-recovery.md) | Minority loss, quorum loss, restore from R2 |
| [0009](0009-offsets-and-record-batches.md) | Offsets and which batch bytes may change |
| [0010](0010-reads-retention-compaction.md) | Fetch, cache, retention, object merge |
| [0011](0011-local-log-storage.md) | Segment-file Raft log, `redb` state machine |
| [0012](0012-auth.md) | SASL/PLAIN + TLS, and opt-in dev PLAINTEXT |
| [0013](0013-delivery-phases.md) | Phases 0–5 and their acceptance tests |
| [0014](0014-multiple-wal-shards.md) | Multiple WAL shards and leadership balance |
| [0015](0015-transaction-spans.md) | Transaction spans without a metadata write per produce |
| [0016](0016-quic-control-plane.md) | QUIC for Raft control traffic |
| [0017](0017-ignored-topic-configs.md) | Accepted topic configs that do not change behavior |
| [0018](0018-multi-region-leaderless.md) | Mirror topics between regions: same offsets, copied from the source bucket |
| [0019](0019-txn-span-in-the-wal.md) | Transaction spans live in the WAL until `EndTxn` |
| [0020](0020-one-region-per-cluster.md) | One region per cluster, MirrorMaker 2 between regions |
| [0021](0021-transaction-markers.md) | Transaction markers are made at fetch, not stored |
| [0023](0023-switching-durability-mode.md) | Switching `durability.mode` on a topic that has data (proposed) |
| [0022](0022-derived-views.md) | Derived views over the log: tables, graph, vectors (proposed) |
| [0024](0024-moving-shard-voters.md) | Adding and removing brokers by moving shard voters (proposed) |
| [0025](0025-client-quotas.md) | Per-principal usage first, then Kafka client quotas (proposed) |
| [0026](0026-share-groups.md) | Share groups (KIP-932), keeping state in the WAL shard (proposed) |

Read [../PLAN.md](../PLAN.md) for the summary.
