# camus-share

KIP-932 share-partition state machine and share sessions, run on the
partition leader. ADR 0026; Kafka 4.4.0's rules, with citations, are in
`docs/kafka-share-fetch-port.md`.

- Pure: no I/O and no clock. Callers pass `Instant`s in, so tests drive
  time.
- Acks, releases and lock timeouts return an `Update` and change nothing.
  Hold the share-partition, log the update's `changes` with its `start` in
  one entry, then `apply` it. Drop it if the write fails, except an
  expiry, which Kafka keeps. Acquisitions and renews are never logged.
- State is runs of offsets, never one entry per offset. Runs split only
  where a request names an offset. A share-partition holds at most
  `max_runs` runs of about 64 bytes; an ack past that is refused. Sessions
  are capped by count and by partitions per session. The broker caps how
  many share-partitions exist.
- Tests: `tests/partition.rs`, `tests/sessions.rs`.
