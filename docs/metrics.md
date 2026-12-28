# Metrics

`GET /metrics` on each broker's HTTP address serves Prometheus text. Every
series is listed here with what it costs in broker memory. The Grafana
dashboard in [`deploy/grafana/camus.json`](../deploy/grafana/camus.json)
plots consumer lag, upload lag, and an estimate of R2 spend from these
series.

Nothing here allocates per record. Counters and histograms are fixed
atomics in static memory; a sample is a few relaxed adds and never takes a
lock. The per-scrape cost is the response text, which is bounded by the
caps below.

## Cardinality and memory

| Family | Labels | Series per broker | Memory |
| --- | --- | --- | --- |
| Process, Raft, sweep, snapshot | none | 12 | existing counters; Raft values are read at scrape |
| `camus_object_store_*` | `op` (5 values) | 13 | 13 atomics |
| `camus_wal_*` gauges | `shard` | 4 per open shard | read from the shard at scrape; the oldest unsealed age adds 8 bytes to each unsealed batch's in-memory index entry, which `CAMUS_WAL_DISK_LIMIT` already bounds |
| `camus_wal_upload_seconds`, `camus_wal_seal_seconds` | `shard`, `le` | 17 per open shard each | 256 shard slots plus one `overflow` slot, 66,048 bytes static for all histograms |
| `camus_produce_request_seconds`, `camus_fetch_request_seconds` | `le` | 17 each | included above |
| `camus_consumer_group_*` | `group`, `topic`, `partition` | at most 2,000 `(group, partition)` pairs, 3 series each, plus 1 | none kept; built per scrape from at most 100,000 committed-offset rows |

Shard ids at or past 256 share the `shard="overflow"` histogram series.
Shard counts are fixed at `init` and follow the core count, so this cap is
not expected to bind.

The lag caps are `LAG_SERIES` (2,000 pairs), `LAG_BYTES` (1 MiB of lag
text) and `LAG_SCAN_ROWS` (100,000 rows), all in
`crates/broker/src/metrics.rs`. The scan reads 256 rows a page, and runs on
a blocking thread so it does not hold a worker that serves produce and
fetch. Past the pair or byte cap, `camus_consumer_group_lag_series_dropped`
counts what was left out, and those pairs cost no high-watermark read. A
scrape at the caps builds at most 1 MiB of lag text plus one page of keys,
and frees it when the response is sent.

## Consumer groups

Each `(group, partition)` is reported by the broker that leads the
partition: the WAL shard leader for a `wal` topic, the metadata leader for
an `r2` topic. Summing across brokers does not double count.

| Series | Type | Meaning |
| --- | --- | --- |
| `camus_consumer_group_committed_offset{group,topic,partition}` | gauge | Next offset the group will read. |
| `camus_consumer_group_log_end_offset{group,topic,partition}` | gauge | The partition's high watermark: the sealed end, or the WAL end for a `wal` topic when that is further. |
| `camus_consumer_group_lag{group,topic,partition}` | gauge | Log end minus committed, at least 0. |
| `camus_consumer_group_lag_series_dropped` | gauge | Pairs this broker leads that were left out past the 2,000-pair or 1 MiB cap. |

Offsets of a deleted topic are not reported. A group with no committed
offset for a partition has no series for it.

## WAL shards and uploads

| Series | Type | Meaning |
| --- | --- | --- |
| `camus_wal_unsealed_bytes{shard}` | gauge | Committed WAL bytes not yet sealed into object storage. `CAMUS_WAL_DISK_LIMIT` bounds this. |
| `camus_wal_oldest_unsealed_age_seconds{shard}` | gauge | Seconds since this broker applied the oldest batch not yet sealed, or 0 when nothing is unsealed. After a restart it counts from when the shard opened, so it can read low for one upload interval. |
| `camus_wal_leader{shard}` | gauge | 1 when this broker leads the shard. |
| `camus_wal_storage_failed{shard}` | gauge | 1 when a WAL write failed and the shard stopped. |
| `camus_wal_upload_seconds{shard}` | histogram | One upload pass: putting its objects and publishing their extents to metadata. Recorded on the shard leader for passes that succeeded. |
| `camus_wal_seal_seconds{shard}` | histogram | Committing the `Seal` that drops uploaded batches from the WAL. Recorded on the shard leader. |

Upload lag is `camus_wal_unsealed_bytes` and
`camus_wal_oldest_unsealed_age_seconds` on the shard leader. Followers
report the same bytes, so use `max by (shard)` rather than `sum`.

## Object storage

Counted in `crates/storage` per call through `Bucket`. `object_store` may
retry a call internally; that counts once.

| Series | Type | Meaning |
| --- | --- | --- |
| `camus_object_store_requests_total{op}` | counter | Calls by `op`: `put`, `get`, `head`, `list`, `delete`. A list counts once however many pages it reads. |
| `camus_object_store_errors_total{op}` | counter | Calls that returned an error. A conditional put that lost is an error; a head that finds nothing is not. |
| `camus_object_store_listed_keys_total` | counter | Keys returned by lists. The store reads 1,000 keys per page. |
| `camus_object_store_put_bytes_total` | counter | Bytes written. |
| `camus_object_store_get_bytes_total` | counter | Bytes read. |

R2 bills Class A for puts and list pages and Class B for gets and heads;
deletes are free ([ADR 0007](adr/0007-r2-layout-and-cost.md)). The list
page count is about `lists + listed_keys / 1000`. The dashboard's estimate:

```
class_a_per_s = rate(requests_total{op="put"}) + rate(requests_total{op="list"})
              + rate(listed_keys_total) / 1000
class_b_per_s = rate(requests_total{op=~"get|head"})
usd_per_month = (class_a_per_s * 4.50 + class_b_per_s * 0.36) / 1e6 * 2592000
```

That is request spend before the free tier; storage is
`$0.015` per GB-month of bucket size, which `/metrics` does not measure.
`scripts/cost.py` models the whole bill.

## Requests

| Series | Type | Meaning |
| --- | --- | --- |
| `camus_produce_request_seconds` | histogram | From reading a Produce request to having its response: the WAL majority fsync, or the `r2` put and metadata commit. |
| `camus_fetch_request_seconds` | histogram | Time to answer a Fetch, including its `max.wait.ms` long poll, so an idle consumer's fetches sit near its wait. |

Histogram buckets are 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500 ms, and
1, 2.5, 5, 10 s.

## Process, Raft, and maintenance

| Series | Type | Meaning |
| --- | --- | --- |
| `camus_up` | gauge | 1 while the process serves. |
| `camus_raft_term` | gauge | Current metadata Raft term. |
| `camus_raft_leader` | gauge | 1 when this broker leads metadata. |
| `camus_raft_current_leader` | gauge | Node id of the metadata leader, or NaN. |
| `camus_raft_last_applied` | gauge | Log index of the last metadata entry this broker applied. |
| `camus_retention_cuts_total` | counter | Partitions whose log start retention moved. |
| `camus_sweeps_total` | counter | Completed orphan object sweeps. |
| `camus_sweep_objects_deleted_total` | counter | Objects the sweep deleted. |
| `camus_sweep_bytes_deleted_total` | counter | Bytes in those objects. |
| `camus_produce_hold_ms_total` | counter | Milliseconds produce waited at the WAL disk limit. |
| `camus_meta_snapshot_index` | gauge | Log index of the newest metadata snapshot in object storage. |
| `camus_meta_snapshot_unix_ms` | gauge | Unix milliseconds of that snapshot, or 0. |
| `camus_wal_stamping_shards` | gauge | WAL shards stamping entries: `clock.stamps` is on and every member has recorded that it reads stamps (ADR 0018, phase 3). 0 while an older broker is a member. |
| `camus_share_logging_shards` | gauge | WAL shards this broker holds that log share updates: every member has recorded that it reads `ShareUpdate` entries (ADR 0026, step 2b). 0 while an older broker is a member, and its `wal` share-partitions are then refused with `LEADER_NOT_AVAILABLE`. |
| `camus_share_metadata_logging` | gauge | 1 while every metadata member has recorded that it applies the metadata `ShareUpdate` command, so `r2` topics' share state is logged (ADR 0026, step 2b). 0 until then, and `r2` share-partitions are refused. |
| `camus_share_fetch_requests_total`, `camus_share_fetch_requests_failed_total` | counter | `ShareFetch` requests, and those answered with a top-level error (Kafka's `TotalShareFetchRequestsPerSec` and `FailedShareFetchRequestsPerSec`, all topics). |
| `camus_share_acknowledge_requests_total`, `camus_share_acknowledge_requests_failed_total` | counter | `ShareAcknowledge` requests, and those with a top-level error (Kafka's `TotalShareAcknowledgementRequestsPerSec` and `FailedShareAcknowledgementRequestsPerSec`). |
| `camus_share_record_acknowledgements_total{type}` | counter | Records acknowledged once their update is logged, by `type` (`accept`, `release`, `reject`, `renew`); GAP acks are left out, as in Kafka's `RecordAcknowledgementsPerSec`. 4 series. |
| `camus_share_acquired_records_total` | counter | Records acquired by share fetches. |
| `camus_share_lock_timeouts_total` | counter | Records whose acquisition lock ran out (Kafka's `AcquisitionLockTimeoutPerSec`). |
| `camus_share_partitions_refused_total` | counter | New share-partitions refused at the broker's cap of 1,000 (`LEADER_NOT_AVAILABLE`). |
| `camus_share_logged_partitions` | gauge | Share-partitions logged on the WAL shards this broker leads, as the last sweep counted. At most 65,536 per shard. |
| `camus_share_swept_partitions_total` | counter | Stale share-partitions the sweep removed from WAL shards this broker leads: their topic was deleted, or their group was created again or reset. |
| `camus_share_partitions` | gauge | Share-partitions held on this broker, at most 1,000. |
| `camus_share_sessions` | gauge | Open share sessions on this broker, at most 2,000. |
| `camus_stamped_objects` | gauge | 1 while every metadata member reads stamped objects, so uploads write footer version 2 and extent stamps (ADR 0018, phase 3). |
| `camus_frontier_reports_total` | counter | Stamp frontiers this broker wrote to metadata: one per second for each WAL shard it leads, and one for the `r2` buffer while it leads metadata, once stamped objects are on (ADR 0018, phase 3). Flat while a source has an unstamped batch or no clock reading. |
| `camus_mirror_applied_watermark_us{alias}` | gauge | On the metadata leader, per link: the lowest applied watermark of its mirror topics, in Unix microseconds. Every batch the source stamped below it is copied. A link is absent until each of its mirrors has caught up with a source snapshot that carries a watermark (ADR 0018, phase 3). |
| `camus_mirror_commit_waits_total` | counter | Produce acks held until the clock's earliest passed the batch's stamp, on topics that set `mirror.commit.wait` (ADR 0018, phase 3). |
| `camus_mirror_commit_wait_microseconds_total` | counter | Microseconds those acks were held, in all. Divide by `camus_mirror_commit_waits_total` for the mean wait, about twice the clock's error bound. |
| `camus_wal_stamped_batches_total` | counter | WAL batches proposed with a clock stamp on a stamping shard. A proposal that then fails and is retried counts again. |
| `camus_wal_unstamped_batches_total` | counter | WAL batches proposed unstamped on a stamping shard, because the clock gave no reading. A source with these cannot be part of a cross-source cut. |
| `camus_mirror_copied_bytes_total` | counter | Batch bytes the mirror copier published into mirror topics (ADR 0018). |
| `camus_mirror_stalled_partitions` | gauge | Mirror partitions the last copy round could not advance. 0 on a broker that does not lead metadata. |
| `camus_mirror_waiting_partitions` | gauge | Mirror partitions waiting at a transaction the source has not ended. One that stays up has a source that cannot end it. |
| `camus_mirror_group_offsets_synced_total` | counter | Committed offsets the mirror copier synced from a link's source into a group with no members here. |
| `camus_mirror_copy_errors_total` | counter | Mirror copy rounds, sources, or partitions that failed and will be retried. |

The snapshot gauges are set by the broker that uploaded the snapshot, so
they are 0 on a broker that has not led metadata since it started.

## Alerts

[`deploy/prometheus/camus-alerts.yml`](../deploy/prometheus/camus-alerts.yml)
has `CamusMetadataSnapshotStale`. It fires when the metadata leader has
applied entries past `camus_meta_snapshot_index` and the snapshot is more
than five minutes old, for five minutes. A snapshot is only uploaded after
metadata changes, so an idle cluster with an old snapshot does not fire it.
