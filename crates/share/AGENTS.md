# camus-share

KIP-932 share-partition state machine and share sessions, run on the
partition leader. ADR 0026; Kafka 4.4.0's rules, with citations, are in
`docs/kafka-share-fetch-port.md`.

- Pure: no I/O and no clock. Callers pass `Instant`s in, so tests drive
  time.
- Acks, releases and lock timeouts return an `Update` and change nothing.
  The broker queues the update's `changes` and `start` as one WAL entry,
  applies it at once, and never holds a share-partition across a commit.
  Replies wait for their entry, and fetch responses wait for the latest
  entry. A failed write drops the share-partition, which is then rebuilt
  from the log (ADR 0026, "Logging"). Acquisitions and renews are never
  logged.
- `Logged` is what the WAL keeps: the start offset and every range a
  logged change set. `restore` rebuilds a share-partition from it with
  nothing acquired, as Kafka does after a failover.
- State is runs of offsets, never one entry per offset. Runs split only
  where a request names an offset, or around aborted ranges a
  `read_committed` fetch archives. A share-partition holds at most
  `max_runs` runs of about 64 bytes; an ack past that is refused. Sessions
  are capped by count and by partitions per session. The broker caps how
  many share-partitions exist.
- Tests: `tests/partition.rs`, `tests/sessions.rs`, `tests/logged.rs`.
