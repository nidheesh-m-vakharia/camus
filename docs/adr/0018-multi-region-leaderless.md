# ADR 0018: Mirror topics between regions

Status: Accepted
Date: 2026-11-12

Note, 2026-11-14: one cluster per region, with MirrorMaker 2 between
regions, is accepted and tested as [ADR 0020](0020-one-region-per-cluster.md).
This record stays proposed for the native copy of sealed objects.

Note, 2026-11-16: accepted after the revision below. Nothing is built
yet. The phases are under Delivery.

Note, 2026-11-16: the first draft left four things open: how a
destination finds the source's sealed objects, which offsets a destination
client reads, how a produce in a non-home region reaches the home, and
what the commit-wait protects. This revision answers them. It also adds a
block index to metadata snapshots, so a destination reads only the
snapshot rows of the topics it mirrors. It changes two earlier choices.
Destination offsets now equal source offsets, and a produce to a mirror
is refused instead of forwarded. The draft's reasons are kept under
Alternatives.

## Context

A Camus cluster is one region. Metadata and each WAL shard elect inside
that region, on a 200 ms heartbeat and a 1000–2000 ms election timeout
([0016](0016-quic-control-plane.md)). A round trip into another region is
the same size as that window, so a voter set that crosses regions stalls
elections and every ack. [Issue 147](https://github.com/nidheesh-m-vakharia/camus/issues/147)
asks for that limit to be written down, and for MirrorMaker 2 to be tested
with Camus as the source. [Issue 59](https://github.com/nidheesh-m-vakharia/camus/issues/59)
already covers Apache Kafka 4.4.0 into Camus.

Offsets are a gap-free sequence assigned by one home for the partition
([0009](0009-offsets-and-record-batches.md), [0001](0001-system-architecture.md)).
An ack means a WAL majority fsync, or an R2 put plus a metadata commit
([0005](0005-durability-and-acks.md)). Sealed bytes are the object, and any
broker that can read metadata and the bucket can serve them.

Three systems get cited for a multi-region mode:

- Apache Pulsar keeps a total order inside one cluster. BookKeeper accepts
  a ledger append from one writer onto a quorum of bookies, with no storage
  leader. Geo-replication is a second cluster with its own cursors, copying
  asynchronously. The clusters do not vote together.
- Apache Cassandra and ScyllaDB take a write in any region and reconcile
  replicas with a point timestamp (last writer wins). Scylla uses Raft for
  schema and topology. The data path is still that quorum. A clock that
  runs ahead publishes a value that a slower region cannot displace.
- Google's TrueTime, from the Spanner paper (Corbett et al., OSDI 2012),
  treats the clock as an interval `[earliest, latest]` that is guaranteed
  to contain absolute time. Between synchronizations the interval widens at
  a maximum drift rate (their deployment uses 200 μs/s, on GPS and atomic
  clocks). A commit picks `s = latest` and waits until `earliest > s`
  before the timestamp is published. Drift becomes a wait, not a reorder.

Pulsar is the replication shape that can sit beside ADR 0009. TrueTime is
the clock rule. Cassandra's quorum is the failure rule worth keeping: a
dead region must not start an election somewhere else.

## Decision

A region is one Camus cluster, as in ADR 0020. It has its own metadata
Raft group, its own WAL shards, and its own bucket. No broker is a voter
in another region's group. Election timeouts stay the ones in ADR 0016.

### Mirror topics

A partition has one home region. Only that region assigns offsets.

A destination region holds the topic as a **mirror topic**. It is
read-only, and it has the source's partition count and the source's
offsets. A Kafka client in the destination fetches offset `N` and gets
the same batch the home assigned at `N`. A record's offset is the same in
every region that holds it.

An operator creates a mirror with
`camus admin mirror create --source <alias> --topic <name>`. The
destination's metadata records the topic with a new topic id and a
`mirror_of` field naming the source alias and the source topic id. A
topic that already exists in the destination cannot become a mirror.

`Produce` to a mirror topic returns `INVALID_TOPIC_EXCEPTION` (17), with
the error message "Cannot append to mirror topic `<name>` of `<alias>`".
That is what Kafka 4.4.0 returns for an append to an internal topic
(`ReplicaManager.appendToLocalLog`): the topic exists, and clients may
not write to it. The Java client does not retry it, so a producer that
points at the wrong region fails fast. Producers write to the home
region's cluster.

`DeleteRecords`, `CreatePartitions`, and `AlterConfigs` on a mirror topic
return `POLICY_VIOLATION` (44), with the same message. That is Kafka's
error when the broker refuses an admin change. Retention configs stay
alterable, because a mirror's retention is its own.

### Linking clusters

Brokers in different clusters never connect to each other. Inside a
cluster, brokers use the HTTP port for Raft, WAL shard calls, and
`/admin/*`, and QUIC when `CAMUS_QUIC` is on (ADR 0016). That port has no
authentication, so it stays on the cluster's private network. A link
between clusters is configuration on the destination only. The source
is not told that it is being mirrored, and it is not configured for it.

A link is a source alias. An operator adds one with:

```
camus admin mirror link add --alias us-east \
  --endpoint https://… --region auto --bucket camus-us-east \
  [--prefix …] [--virtual-host]
```

- The alias is 1–32 characters of `[a-z0-9-]`, and it is unique in the
  destination. It names the link in `mirror_of`, in metrics, and in the
  write errors.
- The endpoint, region, bucket, prefix, and addressing style are a
  metadata record, the same fields as the cluster's own `s3.*` settings.
  Every broker learns them through Raft.
- The access key and secret key are not stored in metadata. Snapshots are
  uploaded to the destination's bucket, so a key in metadata would end up
  in that bucket. Each broker reads `CAMUS_MIRROR_<ALIAS>_ACCESS_KEY` and
  `CAMUS_MIRROR_<ALIAS>_SECRET_KEY`, where `<ALIAS>` is the alias in upper
  case with `-` turned into `_`. That is how `CAMUS_S3_SECRET_KEY` works
  today. Keys are not logged. To rotate them, restart the brokers one at
  a time.
- The copier runs on the metadata leader, so every metadata voter needs
  the keys. A leader without them does not copy. It sets
  `camus_mirror_stalled` to 1 for each of that link's partitions and logs
  which variable is missing.
- The key should be read-only on the source bucket. Camus never writes,
  deletes, or lists through a link, so a key that can do more is not
  needed.

`link add` checks the link before it commits it. It reads the source's
`meta/snap/CURRENT` and that snapshot's trailer with the given keys, and
it refuses the link if either read fails or the snapshot is not
`CAMUSKV3`. `camus admin mirror link remove --alias` refuses while a
mirror topic still names the alias. To remove one, promote or delete
those topics first.

### Finding sealed objects

A destination does not talk to source brokers. It reads the source
bucket with a read-only credential configured for that source alias:

1. GET the source's `meta/snap/CURRENT`, then the index at the end of the
   snapshot it names (ADR 0004, and the format below). A snapshot is one
   committed state of the source's metadata. It names only published
   extents and never an orphan (ADR 0007).
2. For each mirrored partition, ranged-GET only the snapshot blocks that
   hold its rows, and take the extents from the destination's
   `sealed_end` onward.
3. Ranged-GET each extent's bytes from the source bucket. Concatenate the
   extents for one flush into one new object under the destination's own
   `bundle/{ulid}.seg` key, with the same footer format. PUT it to the
   destination bucket.
4. Commit the extents to destination metadata with the ADR 0007
   compare-and-append on `sealed_end`. The batch bytes, base offsets, and
   leader epochs are the source's, byte for byte.

The destination publishes a mirrored batch only after its own bucket holds
the bytes. That is the ADR 0005 `r2` barrier: an R2 put plus a metadata
commit. A mirror never serves bytes from the source bucket, so losing the
source region does not lose anything the destination has published.

No source broker has to be up for this. A source region whose brokers are
gone but whose bucket answers can still be drained.

### Snapshot block index

A snapshot body is the metadata rows in key order (`CAMUSKV2`). A
topic's rows are contiguous in it: `part/{topic_id}/…` for its
partitions, `ext/{topic_id}/{partition}/{end}` for its extents, and
`offset/{group}/{topic_id}/…` for one group's offsets. This ADR adds
`CAMUSKV3`: the same rows, followed by a block index and a fixed
trailer.

- A block is the rows that start in one 64 KiB stretch of the body. It
  always ends on a row boundary.
- The index lists each block's first key and byte offset.
- The trailer holds the index's offset and length, a CRC32C of the
  index, and the magic again.

The index is part of the one snapshot object. It adds no put and no
write to `CURRENT`. Its size is about one entry per 64 KiB of body,
under 1 MiB for a 1 GiB snapshot. Recovery and `decode_rows` read
`CAMUSKV3` by ignoring the index. They still read `CAMUSKV2` and the
older JSON body.

Amended 2026-11-16, before any broker wrote `CAMUSKV3`. The trailer's
CRC32C covered only the index, so a flipped byte in a row still decoded
and could be restored as wrong metadata. Each index entry now also holds
the CRC32C of its block's bytes. A copier checks only the blocks it
reads, which one CRC over the whole body would not allow. Recovery and
`decode_rows` no longer ignore the index. They check every block, and
they check that each entry starts a row with that entry's key, beginning
at the first row.

A copy reads `CURRENT`, then the trailer and index in one ranged GET of
the object's tail, then one ranged GET for each mirrored topic's run of
blocks. The bytes read follow the mirrored topics' metadata, not the
whole source cluster's. The index is capped at 4 MiB when it is read.
An index over the cap fails the copy with `camus_mirror_stalled` set to
1. The copier does not fall back to the whole body.

The copy runs on the destination's metadata leader, one task per source
alias. Its object buffer is capped at 8 MiB, the same as the flush cap.
It decodes the snapshot blocks it fetched one at a time and keeps only
the mirrored partitions' rows.

Copy lag is the source's snapshot interval plus one copy, about 30 seconds
at the ADR 0004 defaults. The source's WAL tail is not copied. Only sealed
objects are.

### Gaps and deletes at the source

- The source's compactor can replace an extent and delete the old key
  after the snapshot was read. A GET that returns 404 makes the copier
  read `CURRENT` again. The new snapshot names the replacement key, and
  the offsets in it are unchanged (ADR 0010).
- If source retention has moved the log start past the destination's
  `sealed_end`, the mirror cannot stay gap-free. That partition's copy
  stops. `camus_mirror_stalled` goes to 1, and the destination keeps
  serving what it has. `camus admin mirror reset --topic --partition`
  moves the destination's log start to the source's log start, which
  drops the destination's copy of that partition. It refuses without
  `--i-accept-data-loss`.
- A mirror's retention is its own topic config, so a destination can keep
  data longer than the source does.

### Transactions and consumer groups

Each copied extent carries the source's committed and aborted
transaction spans from the same snapshot. ADR 0021 makes markers at
fetch, so a `read_committed` consumer in the destination sees the same
records that it would see at the source. The destination's last stable
offset is its sealed end, or the start of the first span the snapshot
still shows open, whichever is lower.

Offsets are equal, so committed group offsets can be copied without
translating them. For the groups an operator lists, the copier writes the
snapshot's committed offsets into destination metadata. It does this only
while the group has no members in the destination, which is the
`sync.group.offsets.enabled` rule from MirrorMaker 2. It clamps each
offset to the destination's high watermark.

### Promotion

`camus admin mirror promote --topic <name>` stops the copy, clears
`mirror_of`, and makes the topic writable. The next produce is assigned
the destination's `next_offset`, the end of what was copied. Metadata
keeps the promoted end per partition as `promoted_at`.

Promotion is an operator action, in the same class as
`truncate-to-sealed` (ADR 0008). The destination does not promote itself
when the source goes silent. Batches the source acked and had not sealed,
or sealed after the last snapshot that was copied, exist only in the
source. If the source region comes back, its log and the promoted log
both hold offsets past `promoted_at`. That is a fork.
[Issue 151](https://github.com/nidheesh-m-vakharia/camus/issues/151) is
the check that finds it. Mirroring back into the old source has to start
from `promoted_at`, and the old source's suffix is discarded with the
same `--i-accept-data-loss` gate.

### Clocks, for promoting several partitions at one cut

Phases 1 and 2 below do not read a clock. Offsets come from the home, and
a source snapshot is already one consistent cut of every partition homed
in that region. Promoting every mirror of one source at the same snapshot
gives a consistent failover for that region.

The clock rule is for one destination that mirrors from several source
regions. An operator who wants one cut across all of them needs
timestamps that respect real-time order across homes. That is the only
thing the commit-wait is for. It is phase 3, and it uses TrueTime's rule,
not a wall-clock instant:

- The broker reads the kernel's error bound with `ntp_adjtime(2)`
  (`maxerror`, which the kernel grows by the 500 ppm tolerance each
  second between syncs). The time of a sample is the interval
  `[now − maxerror, now + maxerror]`.
- The home stamps each extent with `s = latest` when it is sealed, and
  waits until `earliest > s` before it commits the extent to metadata.
  If extent `a` commits before extent `b` is sealed, in absolute time and
  at any home, then `s_a < s_b`.
- A destination publishes `applied_s` for each source: the `s` of the
  snapshot it last finished copying. A promotion at cut `c` uses, for each
  source, only extents with `s ≤ c`. It refuses unless every source's
  `applied_s ≥ c`.
- If `ntp_adjtime` reports `TIME_ERROR` or the clock is unsynchronised,
  the home stamps nothing, and the extent is not eligible for a cross-region
  cut. Local `wal` and `r2` acks never wait on the clock. A drifted clock
  cannot move an offset.

Camus does not assume a GPS or atomic clock. Google's 1–7 ms sawtooth is
their measurement on that hardware, not a Camus target.

Amended 2026-11-25. The sketch above stamps an extent when it is sealed.
That does not give the property it states. A `wal` produce is
acknowledged at the WAL fsync, often well before its batch is sealed, so
a record acknowledged first can be stamped later than a record produced
after it in another region. The sketch also has the commit wait in front
of the metadata commit, and in `r2` mode that commit is the
acknowledgement. Both points are replaced by "Phase 3" at the end of this
record, which was accepted on the same day.

### Delivery

0. Reading `CAMUSKV3` snapshots, in one release, before any broker
   writes them. Then the writer.
1. Link add and remove, mirror create, copying from the indexed
   snapshot, the write errors above, the gap stall and reset, and
   metrics. Acceptance test: Camus to Camus with MinIO as two buckets.
   Offsets and batch bytes are equal. Killing every source broker after
   the last snapshot loses nothing the destination published. A link
   with a wrong key is refused at `link add`.
2. Transaction spans, consumer group offset sync, promotion, and the
   issue 151 fork check.
3. Clock stamping, `applied_s`, and promotion at a cut across sources.

## Consequences

- A record in the destination has the same offset, the same bytes, and the
  same `read_committed` visibility as at the source. A consumer that fails
  over keeps its committed offset without translation. This replaces the
  MirrorMaker 2 offset-sync granularity in ADR 0020 for Camus to Camus.
  Kafka to Camus and Camus to Kafka stay on MirrorMaker 2.
- The copy is asynchronous. A batch that the source acked and the
  destination has not copied is lost to the destination if the source
  region goes. The window is the snapshot interval plus one copy, plus
  the source's unsealed WAL tail. It is not an ack barrier.
- A mirror topic is read-only. Mirror topics are not a Kafka 4.4.0
  feature. The write errors, `mirror_of`, and equal offsets go in
  `docs/compatibility.md`.
- Reading the snapshot for one copy costs `2 + T + G` GETs per source:
  `CURRENT`, the snapshot tail, one range for each of the `T` mirrored
  topics, and one for each of the `G` groups whose offsets are synced.
  The GETs for batch bytes come on top. At the 30 second interval
  that is Class B, and it does not depend on partition count. Snapshot
  bytes read follow the mirrored topics' metadata and not the whole
  source cluster's, which matters on S3 where transfer between regions
  is billed. R2 does not charge egress.
- Snapshots change format to `CAMUSKV3`. A broker that only reads
  `CAMUSKV2` cannot read the new snapshot, so the reader ships one
  release before the writer.
- Object layout stays write-once (ADR 0007). A copied object is a new key
  in the destination bucket. The source key is never rewritten.
- The destination needs a read-only credential for each source bucket.
  It needs no network path to source brokers, only an HTTPS path to the
  source bucket. An operator who loses that key cannot copy until a new
  one is set on the voters.
- [Issue 141](https://github.com/nidheesh-m-vakharia/camus/issues/141)
  is still the one-region R2 measurement. Cross-region cost is not
  claimed from it.

## Alternatives

- One Raft group stretched across regions. Set aside. The election window
  is 400–800 ms, and every ack would wait on the far region. A blip there
  stops the metadata group.
- Cassandra or ScyllaDB last-writer-wins on one partition. Set aside. Two
  regions would both append, and ADR 0009 forbids a gap, a reuse, or a
  silent reorder. A point timestamp publishes the write of whichever clock
  is ahead.
- A BookKeeper ensemble spread across regions, one writer, a cross-region
  write quorum. Set aside for the same reason as stretched Raft: the ack
  waits on the far region, on every produce.
- Destination offsets of its own, under a replication cursor (the first
  draft). Set aside. A client would produce at the home, get offset `N`,
  and then fetch a different `N` in its own region. Failover would need
  offset translation again, which MirrorMaker 2 already does.
- Forwarding a produce from a non-home region to the home (the first
  draft). Set aside for now. Kafka 4.x producers are idempotent by
  default, and producer ids are per cluster. A forwarded idempotent or
  transactional produce would need the home to own the producer id that
  the destination handed out. Refusing the write is a fast, clear error.
  It can be revisited once mirrors work.
- Reading the source over a broker API instead of its bucket. Set aside.
  It needs an authenticated cross-cluster port, and it fails when the
  source brokers are down, which is the case mirroring is for.
- Reading the whole source snapshot each interval. Set aside. The bytes
  read would grow with every topic and group at the source, including
  ones that are never mirrored.
- A per-topic manifest that the source writes beside each snapshot. Set
  aside. That is an extra put per mirrored topic per snapshot, and the
  block index gets the same reads without any new writes.
- `POLICY_VIOLATION` for `Produce` on a mirror. Set aside. It is not one
  of Kafka's produce errors, and 4.4.0 already uses
  `INVALID_TOPIC_EXCEPTION` for an append to a topic that clients may not
  write.
- Listing the source bucket and reading footers, as recovery does
  (ADR 0008). Set aside. A listing cannot tell a published object from an
  orphan, and LIST is Class A.
- Assigning the next offset from a quorum of TrueTime bounds, with no home.
  A region that stops reporting blocks the log. Removing it is the same
  operator step as promoting a home, so the home region is the smaller
  rule.
- Trusting NTP as an instant. Set aside. That is the Cassandra failure the
  clock rule avoids.

## As built

Phase 0, the reader. `decode_rows` in `crates/metadata/src/machine.rs`
reads `CAMUSKV3`. Snapshot install, `camus admin restore-cluster`, and
`camus admin verify-snapshot` all go through it.

- The body is `CAMUSKV3`, then the rows exactly as after `CAMUSKV2`. Next
  comes the index, a postcard `Vec<(String, u64, u32)>`. Each entry holds
  a block's first key, that row's byte offset in the body, and the CRC32C
  of the block, which runs to the next block or to the index. Last is a
  28-byte trailer: the index offset (u64 LE), the index length (u64 LE),
  the CRC32C of the index (u32 LE), and `CAMUSKV3`.
- A row starts a new block when it begins at least 64 KiB past the start
  of the previous block. A block therefore always starts on a row.
- The reader refuses a body in any of these cases:
  - the trailer is short, or lacks its magic
  - the index does not end at the trailer
  - the index fails its CRC32C
  - the rows do not fill exactly the bytes before the index
  - the first entry is not the first row
  - an entry does not start a row, or names a different key
  - a block fails its CRC32C

  Before anything is written, install decodes and checks the whole body,
  so a refused body leaves the state machine unchanged.
- In the reader release, `build_snapshot` still wrote `CAMUSKV2`, and a
  test pinned that so a broker one release older could install every
  snapshot. The writer below changed this.

Phase 0, the writer, 2026-11-18. `build_snapshot` now writes `CAMUSKV3`
through `IndexedBody`, which streams rows from the `redb` table. A test
covers the indexed slice encoder, and it produces the same bytes. The
index holds about one entry per 64 KiB of body, and it is the only memory
added beyond the body itself. Snapshots from the release before
(`CAMUSKV2`) and the older JSON bodies still install. The writer shipped
after the reader image had been published on `main` and deployed, so a
rolling upgrade never puts a `CAMUSKV3` snapshot in front of a broker that
cannot read it.

Rollback: a broker older than the reader release cannot install a
`CAMUSKV3` snapshot. A cluster on the writer can roll back only to the
reader release or later. Rolling back further needs every voter's log to
cover its last snapshot, which is not something an operator can count on.

Phase 1, first part: links and read-only mirrors. Copying is not built.

- `crates/metadata/src/mirror.rs` holds `MirrorLink`, stored at
  `mirror/{alias}`, and the `mirror_of` field on a topic row. The commands
  `AddMirrorLink`, `RemoveMirrorLink`, and `CreateMirrorTopic` come after
  `Batch` in `Command`. The Raft log is postcard, which numbers variants by
  position, so existing entries keep their meaning.
- Adding the same link again is a no-op, so a retry succeeds.
  `POLICY_VIOLATION` is returned in three cases:
  - a different link is added under an alias that is in use
  - a link is removed while a mirror still names it
  - a link is added past the cap of 64

  An endpoint, region, bucket, or prefix longer than its limit (2048, 64,
  63, and 1024 bytes) is `INVALID_REQUEST`, and so is an alias that does
  not match `[a-z0-9-]{1,32}`.
- The metadata group enforces the read-only rule when it applies a
  command, so the rule holds whichever broker or API sends it.
  `CreatePartitions` and `DeleteRecords` on a mirror are refused, and so
  is a config change that alters the value of anything except
  `retention.ms` and `retention.bytes`. Configs are compared by value, so
  a legacy `AlterConfigs` that drops an override equal to its default is
  not a change.
- Produce is guarded twice. The broker refuses it with
  `INVALID_TOPIC_EXCEPTION`, checking its own copy of metadata. That copy
  can be behind. Picture a topic deleted and recreated under the same name
  as a mirror: a broker that has not caught up could still accept a batch.
  So `Publish` also refuses a mirror when it applies, with unknown-topic
  (3), the code a deleted topic gets. The uploader already drops a deleted
  topic's batches by topic id. Transaction span marking treats a mirror as
  a deleted topic, too.
- The broker's refusal message is fixed. It reads "Cannot append to a
  mirror topic. Produce to its source cluster." and names neither the
  topic nor the alias, since the response row already names the topic.
- The admin routes are `GET` and `POST /admin/mirror/links` and
  `DELETE /admin/mirror/links/{alias}`. The CLI commands are
  `camus admin mirror link add`, `remove`, and `list`. They return 400
  and 409 for the two refusal codes.
- Upgrade order: a broker older than this release cannot decode the three
  commands, and it drops `mirror_of` when it parses a topic row. Every
  broker must run this release before the first `link add`. A test pins
  the commands at log positions 29 to 31, after `Batch` at 28.
- `link list` reads the local broker's applied metadata, so a link just
  added through another broker can be missing for one commit.
- `crates/broker/tests/it/mirror.rs` is the end-to-end test. Only one path
  has no test: forwarding a link command from a broker that does not lead
  metadata. It uses the same leader lookup as `metadata_write`.

Phase 1, second part: reading the source.

- `crates/metadata/src/snapshot.rs` reads part of a `CAMUSKV3` body.
  `index_span` parses the trailer from the body's tail and refuses an
  index over 4 MiB. `SnapshotIndex::parse` checks the index CRC and that
  the entries are in order. `run(from, to)` names the blocks that can hold
  a key range, and `rows` checks each of those blocks against its CRC32C
  before decoding it. Trailer parsing is shared with the full-body reader
  in `machine.rs`.
- `Bucket::get_tail` reads an object's last bytes and its size in one GET.
- In the broker, `crates/broker/src/mirror.rs` opens a link's bucket with
  the `CAMUS_MIRROR_<ALIAS>_ACCESS_KEY` and `_SECRET_KEY` keys from the
  broker's environment. A missing key is an error that names the
  variable. `SourceSnapshot::open` takes two or three GETs:
  1. `CURRENT`
  2. the snapshot's last 64 KiB
  3. the index, only when the index and trailer together are over 64 KiB,
     which is a source of roughly 70 MiB or more

  After that, `rows` reads each key range with one ranged GET. A source
  whose snapshot is not `CAMUSKV3` is refused.
- Every read from a source is bounded by the bytes received, not only by
  the size the server claims:
  - `CURRENT` is at most 1 KiB, the tail 64 KiB, and the index 4 MiB with
    at most 131,072 entries, checked before decoding.
  - One `rows` run is at most 8 MiB.
  - `get_tail` and `get_exact` stop reading once a response passes the
    length asked for.
- A failed source read returns 502. The response body gives only the
  kind of failure, from `camus_storage::public_reason`, because an S3
  error body can echo the access key id and the signed string. The full
  error goes to the broker log.
- `link add` now opens the source before it commits. It returns 400 when
  this broker lacks the keys, and 502 when the source cannot be read,
  including with a wrong key.
- `camus admin mirror create --alias --topic`, or
  `POST /admin/mirror/topics`, reads the source's `topic/{name}` row and
  commits `CreateMirrorTopic`. The mirror takes the same name, the
  source's partition count and topic id in `mirror_of`, and a new id of
  its own. It returns 404 for an unknown link or source topic, and 409
  when the topic already exists here.
- `crates/broker/tests/it/mirror.rs` has a MinIO test,
  `a_mirror_is_created_from_the_source_snapshot`. It runs two brokers,
  each under its own key prefix in one bucket, and checks three things:
  that a link with a wrong secret is refused, that the link is added once
  the source has a snapshot, and that the mirror's row names the source
  topic's id.

Phase 1, third part: the copier.

- `run_copier` in `crates/broker/src/mirror.rs` runs on every broker but
  copies only while that broker leads metadata. It runs a round every
  `CAMUS_MIRROR_COPY_MS` (5 s, at least 50 ms), opening each link's source
  once per round. For each mirror partition it:
  1. reads the source's `part/` row
  2. finds the source extent that ends past the mirror's next offset,
     reading the source's extent keys a block at a time
  3. ranged-reads at most 8 MiB of that extent's batches, the largest
     batch Camus accepts. The next window of the same extent reads on from
     where the last one stopped.
  4. checks every batch's CRC with `batch::inspect`
  5. writes the whole batches into a new `bundle/{ulid}.seg` here, with
     the uploader's footer, so recovery from footers (ADR 0008) sees
     mirrors as it sees anything else
  6. commits them with `PublishMirror`. The object is put before the
     commit, as in ADR 0005.

  A partition copies at most eight windows per round. When a commit loses
  a race, the partition stops for that round. The object is left to the
  sweep.
- The planning step is the pure function `plan`, and it is
  unit-tested. It accepts a window only if every batch starts past the
  one before and ends inside the source extent, so the offsets published
  always match the bytes. Parts split wherever the leader epoch changes,
  so the mirror's epoch history matches the source's. When a window
  reaches the end of the source extent, its last part ends at the
  extent's end, not at the last batch. A source compaction can drop
  records at the tail of an extent, and this keeps those offsets
  accounted for. When every batch left in an extent is below the mirror's
  end, the copier commits a part with no bytes. That part moves the next
  offset to the extent's end and stores no extent.
- `PublishMirror` (log position 32) applies only to a mirror topic, and
  `Publish` never does. A part must start at the partition's next offset.
  A partition that holds nothing is the exception: its first part may
  start further on. In that case the copier starts at the source's log
  start, even when that falls inside a batch, as a Kafka log start can.
  So a new mirror never serves records the source has deleted. The same
  rule lets a mirror that its own retention has emptied go on from the
  source's log start, skipping only records the source no longer has.
  The copier logs that jump.
- A mirror's leader epoch is the larger of the metadata term and the
  newest source epoch it has copied. A consumer that fetched a copied
  batch can then ask `OffsetForLeaderEpoch` for that epoch. Answered with
  the term alone, a source that had failed over would look truncated to
  the consumer, and the consumer would reset.
- A partition stalls, without publishing, in five cases:
  - source retention has passed its end
  - the source's next extent starts past its end
  - the source has no such partition
  - its end falls inside a source batch
  - a batch does not fit its extent. Phase 1 also stalled on
    transactional batches; phase 2 replaced that with waiting, below.
- Metrics:
  - `camus_mirror_stalled_partitions` counts the partitions stalled in
    the last round.
  - `camus_mirror_copied_bytes_total` and `camus_mirror_copy_errors_total`
    count what was copied and what failed.

  Every series is a static atomic. Errors include a source that cannot be
  read and a failed put or commit.
- Memory is one 8 MiB window and the object built from it, one partition
  at a time. Arithmetic on a source extent's offsets is checked. Each
  round reads this cluster's topic rows to find the mirrors, which is
  bounded by the topic count, as a `Metadata` response is.
- Upgrade order: `PublishMirror` is a new command, so every metadata
  voter must run this release before a mirror is created. A voter on the
  part-one release cannot decode it.
- The acceptance test is `a_mirror_copies_the_source_and_outlives_it` in
  `crates/broker/tests/it/mirror.rs`, run with MinIO:
  1. A three-broker source produces 40 records, and a destination mirrors
     them.
  2. The mirror serves the same records at the same offsets.
  3. The source's WAL leader is killed, so the epoch rises past the
     destination's term, and 20 more records follow.
  4. A raw fetch of both logs is byte-identical.
  5. The mirror reports an epoch at least as high as the last copied
     batch's, and answers `OffsetForLeaderEpoch` for that epoch with 60.
  6. With every source broker gone, the mirror still serves all 60 and
     refuses produce.
- Not built yet: transaction spans, consumer group offsets, and promotion
  (phase 2).

Phase 1, fourth part: reset.

- `camus admin mirror reset --topic --partition --i-accept-data-loss`, or
  `POST /admin/mirror/reset`, commits `ResetMirrorPartition` (log position
  33).
- The reset moves the partition's log start up to its next offset, drops
  its extents, and prunes its transaction spans, so the partition holds
  nothing. It does not read the source. The copier's empty-partition rule
  then goes on from the later of the old end and the source's log start.
  For a stalled partition, that is the source's log start, past the gap.
  A partition that was not stalled only loses its history and goes on
  from where it was.
- The reset deletes every extent key of the partition in one apply, as
  `DeleteRecords` to the high watermark would. The partition's own
  retention bounds how many there are.
- It is refused without the flag (400), on a plain topic (400), and for
  an unknown topic or partition (404).
- The MinIO test `a_stalled_mirror_starts_again_after_a_reset` covers it:
  1. A mirror copies 40 records, and copying pauses.
  2. The source takes 20 more and deletes the records below 50.
  3. The mirror reports one stalled partition and stays at 40.
  4. After the reset, the mirror starts at 50, catches up to 60, and
     serves `record-50` first.

Phase 1 is complete. A Camus cluster can mirror another Camus cluster's
non-transactional topics with the same offsets and bytes, and keeps them
after the source is gone.

Phase 2, first part: transactions.

- The copier copies a transactional batch only once the source's snapshot
  holds a committed or aborted span over it, matched by offset and
  producer id. At the first transaction the source has not ended, the
  window stops just before it.
  - When that transaction is the window's first batch, the partition
    waits. Waiting is not a stall, so it does not count in
    `camus_mirror_stalled_partitions`.
  - A later snapshot that shows the span lets the copy go on.
  - Non-transactional records after an open transaction wait with it, as
    they wait behind the last stable offset for a `read_committed`
    consumer.
- `PublishMirror` now carries the source's committed and aborted spans
  that overlap the published offsets. Applying it adds any the partition
  does not already hold. A mirror's `read_committed` fetch then reads as
  the source's (ADR 0021): ABORT markers in place of aborted batches, and
  committed batches served. A `read_uncommitted` fetch sees everything
  copied. `PublishMirror` had not shipped, so its shape changed in place.
- The MinIO test `a_mirror_copies_ended_transactions_and_waits_at_an_open_one`
  covers this:
  1. A source writes an aborted transaction, a committed one, a plain
     record, and a transaction left open.
  2. The mirror stops at offset 3 and does not report a stall.
  3. `read_committed` gives the same records on the mirror as on the
     source.
  4. After the source commits, the mirror reaches 4.

  With the spans left out, `read_committed` on the mirror returns
  nothing, and the test fails.
- Spans travel in `PublishMirror` as `CopiedSpan`, which always writes
  `producer_id`. `Span` leaves out a `None` producer id, as spans stored
  before ADR 0015 have, and the Raft log's postcard encoding cannot skip a
  field. A test round-trips the command with a `None` span. `TxnSpan` in
  `NoteTxn` carries the same attribute. It is a latent issue for spans
  without a producer, outside this change.
- A mirror's own retention now applies. Retention used to send its cuts
  as `DeleteRecords`, which a mirror refuses, so a mirror kept every
  extent and span forever. It now sends a mirror's cuts as `TrimMirror`
  (log position 34): the same cut and span pruning, accepted only for a
  mirror. A client's `DeleteRecords` on a mirror is still refused. The
  empty-partition jump also prunes spans that end below the new start.
- `camus_mirror_waiting_partitions` counts the partitions waiting at an
  open transaction, and the copier logs once when a partition starts
  waiting. While the source's snapshot key has not changed, a waiting
  partition is not read again. That memory is capped at 65,536
  partitions and cleared when it is full.
- While a transaction is open at the source, the mirror's high watermark,
  and so `read_uncommitted` and `ListOffsets` latest, stop at that
  transaction's first batch. At the source they go past it. A source that
  can no longer end the transaction, because its brokers are gone while
  its bucket is readable, holds the partition there indefinitely. A reset
  does not move it past the transaction. Promotion (phase 2) is the way
  out.
- The MinIO test checks that the source has sealed the open
  transaction's batch, that the mirror reports one waiting partition, and
  that the gauge clears after the commit. The acceptance test also sets
  `retention.bytes` on the mirror and waits for its log start to move.
  With mirror cuts sent as `DeleteRecords`, the log start never moves and
  the test fails.

Phase 2, second part: consumer group offsets.

- `camus admin mirror groups --alias --group …`, or
  `POST /admin/mirror/groups`, commits `SetMirrorGroups` (log position
  35). That stores the link's group list at `mirror-groups/{alias}`, at
  most 256 ids of 1 to 1024 bytes each, sorted and deduplicated. An empty
  list stops the sync. Removing the link removes the list.
- Each copy round, after a link's partitions, `sync_groups` handles each
  listed group:
  1. It skips the group if it has members here, because a group consuming
     the mirror owns its own offsets.
  2. It reads the group's committed offsets from the source snapshot in
     one ranged read of its `offset/{group}/` keys.
  3. For each offset on a source topic this link mirrors, it clamps the
     offset to the mirror partition's next offset.
  4. It writes the offset only when it moves the group forward, in one
     `CommitOffsets` with no generation.

  Mirror offsets equal source offsets, so nothing is translated, and the
  sync is as fine-grained as the source's commits. MirrorMaker 2 can be up
  to `offset.lag.max` behind. A commit with no generation is refused once
  the group's members are stored, so a consumer that has joined wins. A
  classic group still in its first JoinGroup round holds its members only
  in memory, and can take one synced commit first. Its members then fetch
  that offset, as they would one committed just before they joined.
- Each synced record is stamped with this broker's clock, not the
  source's, as MirrorMaker 2's commit through the target coordinator is.
  The mirror's offset retention then counts from the sync, so a row that
  is old at the source does not expire on arrival and get written again
  every round. A group here that has been empty longer than the retention
  still expires offsets that are synced into it. That matches Kafka 4.4.0,
  which counts an empty group's retention from when it became empty.
- A clamped offset names a record the mirror does not hold yet, so it is
  written with leader epoch -1. A failed-over consumer then has no epoch
  to validate against, and never reads the clamp as truncation. An
  unclamped offset keeps its epoch, which the mirror holds.
- A successful sync tells this broker's coordinator about the group, as
  OffsetCommit does, so `ListGroups` on the mirror shows it.
- Groups sync one at a time. An error in one is logged and counted, and
  the rest go on. A group's offsets are read a snapshot block at a time,
  up to 65,536 per round, so a group with offsets on many source topics
  does not overrun a single read. A refused commit is logged.
- `camus_mirror_group_offsets_synced_total` counts the offsets written.
- The MinIO test `a_mirror_syncs_a_groups_offsets_forward_only` covers
  the sync:
  1. A listed group's source commits of 25 and then 30 appear on the
     mirror.
  2. A consumer then commits 35 on the mirror, and the source's 32 does
     not pull it back.
  3. A source commit of 1000 is clamped to the mirror's end, 40.
  4. A group list for an unknown link returns 400.

  The test also checks two more things:
  - The synced group appears in `ListGroups` on the mirror. The
    coordinator there is loaded before the sync. Without the coordinator
    notice the group is missing, and the test fails.
  - The clamped offset carries epoch -1.

  The skip for a group with members rests on the metadata group's commit
  check, which has its own tests. This test does not join a member.

Phase 2, third part: promotion and the fork check.

- `camus admin mirror promote --topic --i-accept-data-loss`, or
  `POST /admin/mirror/promote`, commits `PromoteMirror` (log position 36).
  It clears `mirror_of` and stores `promoted`: the link, the source topic
  id, and each partition's next offset at that moment as `at`. The
  copier, retention's `TrimMirror`, reset, and group sync all key on
  `mirror_of`, so they leave the topic alone. Its own retention goes
  through `DeleteRecords`, and produce and the admin APIs work as on any
  `r2` topic. Without the flag the promote returns 400, on a topic that
  is not a mirror 400, and on an unknown topic 404. Records the source
  acked and had not sealed into a snapshot this cluster read are not
  here, which is why the flag is required.
- Promotion starts a new leader epoch at each partition's promotion
  offset, one past the newest copied epoch, as a Kafka leader change
  does. A promoted topic keeps the mirror's epoch rule: its epoch is the
  larger of the metadata term and the newest epoch in its history. `r2`
  produce stamps batches with that epoch, so the first record this
  cluster writes is in the new epoch. The new epoch matters to a consumer
  that fetched records the source acked past the promotion offset, and
  then fails over keeping its position. When it asks `OffsetForLeaderEpoch`
  for the copied epoch, the answer ends at the promotion offset, and the
  consumer truncates there. Without the new epoch it would skip what this
  cluster wrote at those offsets.
- A promote that is retried, for example after its response was lost,
  changes nothing and returns 200. A partition row missing at promotion
  rejects the command, rather than failing the apply.
- The group sync commits through `SyncMirrorOffsets` (log position 37). It
  applies as a commit with no generation, but only while every topic it
  names is still a mirror. A sync that was in flight when its topic was
  promoted is refused, so it cannot write a source offset over offsets
  this cluster has since produced.
- A copy that was in flight during a promotion is refused with 3, the
  topic left the mirror set. The copier stops that topic for the round
  without counting an error. One orphan object at most is left for the
  sweep.
- Produce checks `mirror_of` after leadership. A broker that has not yet
  applied a promotion sends the producer to the leader with a retriable
  error. It does not fail the producer with `INVALID_TOPIC_EXCEPTION`.
- `camus admin mirror fork-check --topic`, or `GET
  /admin/mirror/fork-check`, is the issue 151 check. It reads only. It
  reads the old source through the link, which must still exist, and
  reports each partition's `promoted_at` and the source's end. The source
  has forked a partition when its end is past `promoted_at`: it holds
  records at offsets this cluster has since assigned again.
  - The source's end comes from its newest snapshot, which the response
    names as `source_snapshot`. Records it acked and had not yet sealed
    into that snapshot are not seen, so `forked: false` means no fork yet.
  - A partition the source has no row for is reported as unknown
    (`forked: null`, `unknown: true`).
  - The CLI exits 1 on a fork or an unknown.
- Mirroring back into the old source is not built. That cluster's topic
  already exists, and a topic that exists cannot become a mirror, so
  failing back still goes through MirrorMaker 2, or through a new topic.
- The MinIO test `a_promoted_mirror_is_writable_and_a_fork_is_reported`
  covers this:
  1. A promote without the flag returns 400.
  2. After the promote, the topic takes a produce at offset 40 and still
     serves `record-39`. A retried promote returns 200. The record at 40
     is in a newer epoch than the copied record at 39, and
     `OffsetForLeaderEpoch` for the copied epoch ends at 40. Without the
     new epoch at promotion, both records share an epoch and the test
     fails.
  3. The old source writes on to 42, and the fork check reports
     `promoted_at` 40, `source_end` 42, and a fork, while the promoted
     topic stays at 41.
  4. The link can then be removed.

## Phase 3 (proposed 2026-11-25, accepted 2026-11-25)

A destination that mirrors several source regions can promote all its
mirrors at one cut `c` that is consistent across the sources. This
section replaces the clock sketch above. It is accepted, and is being
built in the steps under "Delivery".

### What a consistent cut means

Take two records `y` and `x`, possibly from different sources.

- If `y` was acknowledged before `x` was produced, in real time, then a
  cut that keeps `x` keeps `y`.
- A cut never keeps a record without keeping every record before it in
  the same partition.

A single source snapshot already gives this for that source's own
partitions. The rest of this section is about pairs across sources.

### Stamps are per batch, taken at append

Each batch gets a stamp `s` when its partition's leader appends it. That
is the WAL shard leader for `wal`, or the `r2` buffer on the metadata
leader. The stamp is `latest`, the upper edge of the host's clock
interval at that moment, raised if needed so stamps never decrease within
a partition.

Stamping at seal does not work. An acknowledgement comes at the append,
and sealing can follow it by seconds, or by as long as R2 is down.

### The clock interval

The kernel reports its error bound through `ntp_adjtime(2)`. That is
`maxerror`, which the kernel grows by the 500 ppm tolerance each second
between syncs. A sample's interval is `[now − maxerror, now + maxerror]`.

The call lives in one small `unsafe` function behind a safe wrapper, in
`camus-raft`. That crate already holds the workspace's only `unsafe`, for
`io_uring`. The broker and the other crates keep `#![forbid(unsafe_code)]`.
On a host where the call is missing, or reports `TIME_ERROR` or an
unsynchronised clock, a batch gets no stamp. Stamps are not taken on
macOS, so development hosts mirror as before and cannot be part of a
cut.

### Acknowledgements do not wait by default

Waiting for `earliest > s` before acknowledging would give strict
ordering, but it adds up to `2 × maxerror` to every produce. That is
milliseconds on a host synced to a nearby source, and far more on one
that is not.

The default does not wait. Strictly, `y` sorts before `x` whenever `y`'s
acknowledgement comes more than `2ε` before `x`'s append. `ε` is the
larger of the two hosts' `maxerror` at their stamps.

A topic config, `mirror.commit.wait` (default `false`), turns on the wait
for that topic's produces. It is a Camus config with no Kafka
equivalent. `docs/compatibility.md` lists it.

### Where stamps are kept

- **WAL entries.** An appended batch carries its stamp in a new WAL entry
  variant. Like the metadata commands, every WAL voter must run the
  release before any broker stamps.
- **Object footers.** Today a footer lists one entry per slice, and a
  slice is one partition's run of batches. Footer v2 adds a list under
  each slice of `(batch base offset, stamp)`, one pair per batch: 16
  bytes a batch. The reader takes v1, which has no stamps, and v2. This
  keeps per-batch data out of metadata. The mirror copier reads the source footer of each
  object it copies, and writes the stamps into its own footer.
- **Extents.** Each extent gains `s_min` and `s_max` in its JSON row. A
  promotion uses these to find the few extents it must open. They travel
  in a new `PublishStamped` command, because `Publish` is in released
  logs and its postcard shape cannot change.

### What a source guarantees: its frontier

The cut needs to know that a source has published every batch stamped
below some value.

- Each WAL shard leader, and the `r2` buffer, reports a frontier `f`
  about once a second through a `Frontier { shard, f }` command. `f` is
  the smallest stamp among batches that are acknowledged and not yet
  published, or the shard's `earliest` when there are none. A batch
  appended after the report is stamped at least `latest` of a later time,
  which is above `f`.
- A source snapshot's watermark `W` is the smallest frontier across its
  shards. Every batch stamped below `W` is in that snapshot's extents.
- A shard with an unstamped batch reports no frontier, so its source's
  `W` stops moving until stamps resume. The source counts this in
  `camus_mirror_unstamped_batches_total`.
- The reports cost one small metadata entry per shard each second, and
  the group commit packs them together.

### The destination's watermark and the cut

- For each source, the copier keeps `applied_w`: the `W` of the newest
  snapshot whose extents below `W` it has copied in full. It is exported
  as `camus_mirror_applied_watermark_us{alias}`, with a label per link,
  capped by the 64-link limit.
- `camus admin mirror promote --cut c --all` checks that `c < applied_w`
  for every source a mirror names, and refuses otherwise.
- It then truncates each mirror partition to the last batch stamped at
  or below `c`. It reads the footers of the extents whose `s_min ≤ c <
  s_max`, which is at most the newest few per partition.
- It commits one `TruncateMirror` per partition, which sets
  `next_offset` and shortens the last extent. Then it promotes each
  mirror as in phase 2.
- A partition holding an unstamped batch at or below the cut refuses the
  whole promotion. It cannot be ordered.

### Costs and limits

- No acknowledgement waits on a clock unless a topic sets
  `mirror.commit.wait`.
- Each WAL entry gains 8 bytes, and each footer gains 16 bytes per batch.
- Each shard writes one metadata entry per second for its frontier.
- A promotion makes some extra GETs to read footers.
- The `2ε` window bounds how close in time two records from different
  sources can be and still be ordered by the cut, unless their topics
  wait.
- A source whose clock loses sync holds every cut at its last frontier.
  The cut is not wrong; it falls further behind. The unstamped-batch
  metric shows why.

### Alternatives

- **Stamp at seal, as sketched above.** Set aside. An early `wal`
  acknowledgement can be stamped after a later produce in another region.
- **Always wait.** Set aside as the default for the latency above, and
  kept as the per-topic option.
- **Per-batch stamps in metadata.** Set aside. One row per batch grows
  metadata with the data. Footers hold them instead.
- **Hybrid logical clocks.** Set aside. An HLC orders events that send
  messages to each other. Sources here never talk to one another, so an
  HLC adds nothing over the physical bound.
- **No phase 3.** Each source's snapshot is already a consistent cut for
  that source. Phase 3 is only worth building for an operator who must
  fail over several regions to one moment.

### Delivery

1. The clock wrapper and per-batch stamps in WAL entries and the `r2`
   buffer, with the stamp counters. Nothing reads the stamps yet.
2. Footer v2, `PublishStamped`, and the frontier reports. The copier
   carries stamps through to its footers.
3. `applied_w`, `TruncateMirror`, and `promote --cut --all`. Acceptance
   test: two MinIO sources and one destination. The test stamps with an
   injected clock, a test-only fake that implements the same interval
   interface. Records in a known real-time order across the sources, cut
   between them, must keep exactly the earlier records.
4. `mirror.commit.wait`, with a test that a waiting topic's
   acknowledgement waits until `earliest` passes its stamp.

### As built

Step 1, reader half, 2026-11-25. Stamps can be taken, stored, and read,
but no broker takes them yet.

- `camus_raft::clock` holds `Interval`, a `Clock` trait, and `Host`, which
  reads `ntp_adjtime` on Linux with glibc. That covers the shipped image,
  which is Debian. `Host` gives no reading on other hosts, on
  `TIME_ERROR`, or when `STA_UNSYNC` is set. `Fixed` is for tests. The
  `unsafe` block is the one call, and its safety comment explains why it
  is sound.
- The kernel's `maxerror` is only as honest as the time daemon that sets
  it. chrony and ntpd derive it from the root distance to their source.
  As far as we know, systemd-timesyncd, Debian's default, sets it to zero
  at each adjustment, whatever the real offset. A host that takes part in
  cuts must therefore run chrony or ntpd. The writer half will say so
  where the stamps are turned on, and a host on timesyncd must not turn
  them on.
- The WAL log gains `StampedAppends { appends, stamps }` at position 5,
  pinned by a test. It is `Appends` with one optional stamp per batch,
  and every path that handles `Appends` handles it the same way.
- Apply raises a stamp to the partition's last applied stamp. Stamps
  therefore never go back within a partition, even across leaders whose
  clocks disagree.
  - The floor is kept in a `STAMP_FLOOR` table, key by key, with a dirty
    set as `NEXT` has, so a flush costs what changed.
  - It commits in the same transaction as `last_applied`, so replay after
    a crash rebuilds it.
  - A batch rejected before it takes an offset, as corrupt, a replay, or
    a closed transaction, takes no stamp and leaves the floor where it
    was.
- Each unsealed head's stamp is kept in a `STAMPS` table under the head's
  key, outside the head's postcard row.
- Snapshots gain the stamps and the floor at the end of the body. An older
  broker reads the new body as its own shape and ignores them, and a body
  written before stamps still installs.
- `Batch.stamp` carries the stamp to the uploader. Nothing writes it to an
  object yet; that is step 2.
- A shard stamps only after `Shard::stamp_with(clock)`. The committer
  takes one reading as it forms each entry, just before the entry goes to
  Raft, so a batch's stamp is no older than its wait in the queue. It
  writes `StampedAppends` only when that reading exists. A shard never
  given a clock writes the same entries as before.
- An entry proposed but not yet applied still holds stamps below a
  frontier taken in the meantime. Step 2's frontier must therefore count
  the stamps of entries in flight, as well as those of applied,
  unpublished batches.
- The broker does not call `stamp_with` in this release. Every WAL voter
  must read `StampedAppends` before any leader writes it. The writer half
  of step 1 calls `stamp_with(Host)` and adds the stamp to the `r2`
  buffer and the unstamped-batch counter.
- Tests:
  - A shard with a scripted clock: a reading of 1100, then a clock that
    stepped back to 1000, then no reading. It stamps 1100, 1100, and
    none, and after a flush and reopen it loads those stamps from its
    tables.
  - At apply: a short stamp list leaves the later batches unstamped, a
    corrupt batch leaves the floor, and a lower stamp is raised.
  - Snapshots read both ways.
  - The variant's log position.

Step 1, writer half, 2026-11-25. Brokers stamp WAL appends, but only when
told to.

- `clock.stamps` (`CAMUS_CLOCK_STAMPS`, default `false`) gives every WAL
  shard the host clock. The step 1 plan had stamping on in this release.
  An opt-in setting replaces that, for two reasons:
  - The operator turns it on once every WAL voter runs the reader half.
    The upgrade order then rests on an action, not on two releases.
  - A host on systemd-timesyncd leaves it off.

  With it on, a host that gives no reading logs a warning at startup.
- Every shard the broker holds reaches it through `WalSlot`, both its
  first shard and any `replace` from opening, truncating, or joining. So
  `WalSlot` gives each shard the clock, and no path opens one without it.
- A shard stamps only while every member of it, voter or learner, can read
  stamped entries. Each broker on this release writes
  `capability/reads-stamped/{node}` to metadata. Each second, `gate_stamps`
  turns a shard's stamping on only while every member has that key.
  - The gate fails closed. Brokers on the reader-only release, `341820c`,
    never write the key, so they keep stamping off until they upgrade.
  - A member that joins later without the key turns it off again.

  Without the gate, the operator's "every voter reads stamps" would have
  to stay true for as long as the setting was on. An older broker that
  joined later would stop replicating at the first stamped entry, and a
  shard with a majority of those would stop taking writes.
- Stamped entries stay in a shard's log until they are sealed and purged,
  even after stamping stops. A broker built before `341820c` cannot read
  that log, so do not downgrade past it while any remain.
- Metrics:
  - `camus_wal_stamping_shards` is the number of shards stamping.
  - `camus_wal_stamped_batches_total` and
    `camus_wal_unstamped_batches_total` count batches as the committer
    proposes them on a stamping shard. A proposal that fails and is
    retried counts again.
- `r2` produce is not stamped yet. A stamp there has nowhere to go until
  footer v2 holds it, so it comes with step 2.
- `crates/broker/tests/it/clock_stamps.rs`:
  - With the setting on, once the shard is stamping, five batches count
    exactly five between stamped and unstamped. Which count they land in
    depends on the host's clock.
  - With the setting off, nothing is counted.
  - In a three-broker cluster where one broker never writes the
    capability key, a test failpoint stands in for an older release. No
    shard stamps. After that broker restarts without the failpoint, the
    shard starts stamping. With the gate ignored, the first check fails.

Step 2, first part, 2026-11-25: stamps in objects and extents.

- Footer version 2 adds the stamp to every entry, as an `i64`, with
  `i64::MIN` for none. An entry is one WAL append or one `r2` produce, so
  every batch in it shares a stamp. An object with no stamped piece still
  gets version 1, byte for byte. `decode_footer` reads both, and refuses
  any other version.
- Extents gain `stamps: { min, max }` in their JSON row. It is set only
  when every batch in the extent was stamped.
- `StampExtents` (log position 38) sets it. Each entry names the extent
  by its end and the object it must point at. The command rides in the
  same Raft entry as its publish, after it. A stamp whose publish was
  rejected, or whose extent a compaction has since replaced, changes
  nothing.
- Compaction merges batches, so their own stamps are gone. A compacted
  extent keeps the range of the extents it replaced, when all of them
  were stamped. A cut inside that range cannot place the compacted
  batches, so promotion refuses that partition at that cut.
- `r2` produce stamps each item as it joins the leader's buffer, under the
  buffer lock, and offsets follow the same order. Stamps never fall below
  the last one this leader took. They are not raised at apply as WAL
  stamps are, so across a metadata leader change they can dip by up to
  the two clocks' bounds.
- Every broker reads objects, through fetch and recovery, and every
  metadata member applies `StampExtents`. So uploads write stamps only
  while every metadata member has written
  `capability/reads-stamped-objects/{node}`. `gate_stamps` sets
  `STAMPED_OBJECTS` from that, and `camus_stamped_objects` shows it. Until
  then, objects keep footer version 1 and extents carry no stamps.
- The capability keys are never removed. Once stamping is on, a broker
  must not be downgraded to a release that does not read footer version
  2 or `StampExtents`; one would fail to read new objects and to apply
  the log. The same holds for a broker that joins later on an older
  release, since its missing key shuts the gate only after it joins.
  Upgrade every broker before it joins, as for step 1.
- Not yet:
  - A restore from footers (ADR 0008) re-stamps extents since
    2026-11-30, as below.
  - The mirror copier carries stamps since step 2's third part.
- `CAMUS_FAILPOINT=assumed-clock` stamps with the system time and an
  assumed 1 ms bound, for tests on any host.
- Tests:
  - Footers: an object without stamps is byte-identical to version 1,
    version 2 reads back, and an unknown version is refused.
  - `stamp_extents` stamps only the extent with the named object.
  - A covering range needs every part stamped.
  - `extent_stamps` gives the range of a coalesced extent and nothing for
    one with an unstamped batch.
  - `StampExtents` reads back from JSON, as a forwarded publish sends it.
  - A shard with an older member keeps `camus_stamped_objects` at 0.
  - With MinIO, `uploads_carry_stamps_into_footers_and_extents` produces
    to a `wal` topic and an `r2` topic. Every extent has a stamp range and
    every footer entry a stamp. With the gate held shut, it fails.

Step 2, second part, 2026-11-25: frontier reports.

- A frontier is a plain `Put`, not a new `Frontier` command. Every
  release applies `Put`, so this needs no capability gate. The keys are
  `frontier/wal/{shard}` and `frontier/r2`, holding Unix microseconds in
  decimal. `camus_metadata::frontier_key` names them.
- `report_frontiers` runs each second while stamped objects are on.
  Before that, extents carry no stamps, so a cut could not use a
  frontier anyway.
- WAL shard leader: `Shard::frontier` gives the lowest of three values:
  - the stamp of each partition's first unsealed batch;
  - the stamps of entries proposed and not yet applied;
  - the clock's `earliest` now.

  How it is kept correct:
  - The committer stamps an entry and records it as proposed in one hold
    of a lock. The frontier reads the clock under that same lock, so no
    entry is stamped between the reading and the count. At most
    `IN_FLIGHT` entries are held.
  - It calls `ensure_linearizable` before the reading. That waits until
    every entry from an earlier leader is applied here.
  - It calls `ensure_linearizable` again after the reading. Any later
    leader was then elected after the reading, so its batches carry
    higher stamps.
  - A report from a deposed leader can still land after a newer one. That
    is safe: a frontier only claims that batches below it are sealed, and
    sealed batches stay published, so every report stays true.
- A batch counts until it is sealed, not just published. That only
  makes the frontier lower than it could be.
- `r2`: `Kafka::r2_frontier` takes the flush lock, so no flush is in
  flight, and then takes the buffer lock. It gives the lowest buffered
  stamp, or the clock's `earliest`. The metadata leader writes it through
  its own log, never forwarded. A deposed leader's write therefore cannot
  commit after a new leader's entries, and a publish proposed earlier,
  even one that timed out, sits before the report in the log.
- An `r2` item records the metadata term its broker led in when the item
  was buffered. A flush publishes a chunk only while the broker still
  leads in that term. It checks before planning offsets and again right
  before the publish, after the slow put. Otherwise a broker could lose
  and regain leadership while holding stamped items, and then publish
  them below a frontier the leader in between had reported. The flush
  fails them with `NOT_LEADER_OR_FOLLOWER`, which producers retry. This
  holds with stamps off too, since offsets planned in an old term are
  stale anyway.
- A report never waits on another source:
  - `r2_frontier` only tries the flush lock, so a slow put skips that
    tick.
  - Each shard's frontier has one second to confirm leadership.
- Both the committer and the `r2` flush check leadership before they
  propose, not as Raft appends the entry. Suppose a proposal waits in
  openraft's queue across two elections and lands in a later term,
  with a stamp from before another leader's frontier report. Since
  2026-11-30, stamps carry their term:
  - The committer reads the term it leads in, in the same hold of the
    lock as the clock, and writes `StampedTermAppends` (WAL log position
    6). A node that does not lead as it reads stamps nothing.
  - The `r2` flush sends `StampExtentsAt` (metadata log position 42)
    with its items' term.
  - Apply keeps the stamps only when the entry is in that term. A
    proposal appended in a later term applies unstamped, so the
    frontier holds and a cut refuses rather than misplacing it. In an
    entry of the same term, the node led from the reading to the
    append. Any earlier leader's report must then have confirmed its
    leadership before this node won, so before the reading.
  - Both are gated by `capability/reads-stamp-terms/{node}`: the WAL
    variant per shard, over its members, and the metadata variant over
    every metadata member. Until then the old variants are written.
  - Tests: the WAL keeps stamps only in their own term, and apply in a
    later term stamps nothing. Metadata does the same, inside a `Batch`
    too. Both log positions are pinned.
  - `metadata_replay` now waits until a broker's capability keys stop
    changing, not for a fixed list.
- A source with an unstamped unsealed batch, an unstamped buffered item,
  or no clock reading writes nothing. Its last report stays true, and
  its `W` stops moving. `camus_wal_unstamped_batches_total` shows why.
  `camus_frontier_reports_total` counts reports.
- Tests:
  - `Heads::stamp_frontier` takes each partition's first stamp, is capped
    by the bound, and gives none while any head is unstamped.
  - A shard's frontier follows its clock and its unsealed stamps. It is
    none while an unstamped batch is unsealed, without a reading, and
    with stamping off.
  - `a_frontier_holds_below_an_unsealed_batch`: storage is unreachable.
    The `r2` frontier follows the clock, and the WAL frontier stays at or
    below the stamp of the batch that cannot upload. Making the shard
    ignore its unsealed batches fails this test.
  - With MinIO, both frontiers pass every extent's stamps once the
    uploads land.
  - Nothing tests a leader change with stamped entries in flight, or the
    `r2` term fence. Both need a fault-injected election in the middle
    of a flush.

Step 2, third part, 2026-11-25: the copier carries stamps.

- While the destination's stamped-objects gate is open and a source
  extent has a stamp range, the copier reads the footer of that
  extent's object.
  - It reads the last 1 MiB, at most about 14,500 entries, once per
    extent, so about one extra GET per source extent per partition.
  - Partitions copy one at a time, each keeping one decoded footer: about
    2.3 MiB at peak, with the raw tail live while decoding.
  - A footer that cannot be read or decoded counts as missing, so stamps
    never stop the copy.
  - A batch takes an entry's stamp only when that entry holds both its
    bytes and its offsets whole. The footer comes from another cluster,
    and a wrong stamp is worse than none.
- Each copied batch takes the stamp of the source footer entry its bytes
  lie in, matched by byte position, topic id, and partition.
- A copied run, one destination part, is still one extent. Its bytes go
  into the object as several pieces, split where the stamp changes. So
  the destination footer keeps each batch's stamp, and metadata gains
  nothing per batch. Without stamps, a run is one piece, as before.
- Each mirror extent gets the range of its pieces' stamps. When the
  footer does not stamp every copied batch, it gets the source extent's
  range instead, which covers every batch in it. That happens for a
  compacted source object, whose footer is version 1, or for a footer
  over 1 MiB.
  - `StampExtents` rides after `PublishMirror` in one `Batch`, and the
    publish result decides the round.
- A mirror's batches carry source stamps. The source's frontier vouches
  for them, through the destination's `applied_w` in step 3. The
  destination's own `frontier/*` keys cover only what it takes from its
  own producers. A mirror of a mirror would therefore need the copier
  to pass frontiers on, which nothing does yet.
- Tests:
  - Each batch takes its footer entry's stamp. Another partition's or
    another topic's entry, and a gap past every entry, give none.
  - Runs split into slices where the stamp changes. Across a compaction
    gap and the extent's tail, the slices cover the run's offsets. With
    no stamps, a run is one slice.
  - With MinIO, `a_mirror_carries_the_sources_stamps` runs a stamping
    source and a stamping destination. Every copied offset sits in a
    destination piece with its exact source stamp, and every mirror
    extent's range is the min and max of its offsets' source stamps.

Step 3, first part, 2026-11-25: applied watermarks.

- Each round, the copier reads the source snapshot's watermark `W`. That
  is the lowest of `frontier/wal/{shard}` for every shard in the
  source's layout, and `frontier/r2`. With any of them missing there is
  no `W`.
- The copier records `W` for a mirror topic only when all of these hold
  in that round, against that snapshot:
  - every partition of the topic came back caught up;
  - none was waiting at an open transaction;
  - the source topic is still the one mirrored, with as many partitions.

  Every batch stamped below `W` is in that snapshot's extents, so the
  mirror holds it.
- The record is `mirror-applied/{topic_id}`, Unix microseconds, written
  by the leader through its own log after the round's copies. It only
  rises: a lower `W` is also true, and says less.
- The watermark covers what the mirror took in. Records removed from a
  partition's start afterwards are outside it, as with Kafka retention:
  destination retention, a partition reset, or source retention that ran
  before the copy. A reset keeps the next offset, so the next round
  finds the partition caught up and the watermark stands. A cut keeps
  what is still there.
- A topic deleted or promoted since the round began gets no watermark.
  Each round also deletes the watermark of any topic that is no longer
  a mirror, so the keys stay one per mirror topic.
- A source that adds partitions, or has not reported every frontier,
  holds its mirrors' watermarks where they are.
- `camus_mirror_applied_watermark_us{alias}` is each link's lowest
  watermark over its mirror topics, on the metadata leader. It is capped
  by the 64-link limit: links not seen in a round are dropped. A link is
  absent until each of its mirrors has a watermark.
- Tests: with MinIO, `a_mirror_carries_the_sources_stamps` now waits for
  the mirror's watermark to pass every copied stamp, and for the metric
  to show it.

Step 3, second part, 2026-11-25: the cut.

- `camus admin mirror promote --cut c --all` posts to
  `/admin/mirror/cut`. Every mirror topic, from every source, keeps
  exactly the batches stamped at or below `c`, and all of them are
  promoted in one metadata entry.
- One command, `CutMirrors` (log position 39), replaces the planned
  `TruncateMirror` plus a separate promotion. A `Batch` is not atomic,
  and a separate promotion would leave a moment where producers could
  write past a cut not yet made, or a copier could copy past one already
  made. The command:
  - checks every cut first, so it applies all or none;
  - cuts each partition;
  - promotes each topic as phase 2 does, reading the cut rows.

  It refuses unless every partition of each named topic has exactly one
  cut. Each cut names its topic's id as well as its name, so a topic
  deleted and made again since the plan is refused. With `all`, a mirror
  created since the plan is refused too, rather than left uncut.
- Applying a cut to a partition:
  - extents that start at or after it are dropped;
  - the extent it falls inside keeps the front the broker names, by its
    old end and object key, with the kept byte length, latest timestamp
    and stamp range; if that extent has changed, the whole command is
    refused. An empty front is dropped, not kept as a row;
  - at most 65,536 extents are dropped per cut, over every partition,
    since every voter holds them in one apply. The planner checks this
    first, and a cut further behind its mirrors is refused;
  - leader epochs that start at or after it are dropped. The highest of
    them stays as an empty range at the cut, so promotion's new epoch is
    above every epoch the partition had. A client that read under a
    dropped epoch learns from `OffsetForLeaderEpoch` that it ends at the
    cut, and truncates;
  - the offsets of the groups the link syncs come back to the cut when
    they are past it. Without that, a group would skip what producers
    write there after promotion. Offsets other groups committed on a
    mirror are not changed: they are keyed by group, and only the synced
    list is bounded;
  - a transaction it falls inside had not ended by the cut, so its kept
    batches become an aborted span. That includes one the source later
    committed, because the commit came after the cut.
- Transactions: a span's end is just past its last data batch, and
  Camus keeps no commit time. So a transaction whose batches fall on
  both sides of the cut, in different partitions, looks the same as two
  transactions of one producer.
  - The cut would keep the half below and drop the half above.
  - The planner therefore refuses any cut where one producer has a
    committed span the cut drops in one partition and one it keeps in
    another. `--split-transactions` (`split_transactions`) accepts that
    risk.
  - A producer that writes several partitions in transactions all the
    time will need it, or a cut where it was idle.
  - Commit stamps, added 2026-11-30, narrow this to committed spans
    with no stamp. See "Transaction commit stamps".
- It is new apply logic, so it is gated. Each broker writes
  `capability/applies-mirror-cuts/{node}`, and a cut is refused with
  409 until every metadata member has. Each tick, `gate_stamps` now
  writes all of a broker's missing capability keys, not one.
- The broker plans the cut from its applied state:
  - It refuses unless every mirror's applied watermark is above `c`.
    Then every batch stamped at or below `c` was here when that
    watermark was recorded, so a broker whose state lags plans from no
    less than it needs.
  - Stamps never go back within a partition, so each partition keeps a
    prefix. It walks extents in offset order:
    - an extent whose range is at or below `c` stays;
    - the first extent whose range starts above `c` is dropped, with
      everything after it;
    - for an extent whose range spans `c`, it reads that extent's object
      footer and cuts at the first piece stamped above `c`.
  - An unstamped extent or piece before that point refuses the whole
    cut, because it cannot be placed. So does a footer that does not
    cover the extent. A mirror copied before stamps were on therefore
    cannot be cut until retention removes that data.
  - The planning reads the extents in pages of 1024, and one footer.
- The cut is ordered by source stamps, compared across sources. The `2ε`
  window and the `r2` dip from step 2 bound how close two records can be
  in time and still be ordered.
- Tests:
  - `mirror::cut`:
    - truncates, and shortens the extent the cut falls in;
    - keeps a committed span below the cut, turns one across it into an
      aborted span, and drops spans past it;
    - ends the dropped epoch at the cut, with the new epoch above it;
    - brings a synced group's offset back to the cut;
    - promotes.

    Each of these is refused and changes nothing: a missing partition, a
    cut past the end, a front naming another extent, a missing front, a
    stale topic id, a mirror left out of an `all` cut, and a second cut
    of a promoted topic.
  - The acceptance test, with MinIO,
    `a_cut_keeps_exactly_what_came_before_it_across_sources`, uses two
    sources and one destination, all on the test clock (system time
    with an assumed 1 ms bound). Records go `a0`, `b0`, `a1`, cut, `b1`,
    `a2`, 100 ms apart.
    - A cut past the copied watermark is refused and changes nothing.
    - The real cut leaves `orders` at `a0`, `a1` and `events` at `b0`.
    - Source A checks for uploads, and holds small ones, for three
      seconds, so its records share one extent and its cut is inside
      an extent, read from the footer. The test asserts the single
      extent. Source B's are dropped whole.
    - Both topics are then writable at the offsets after the cut.

Step 4, 2026-11-25: `mirror.commit.wait`.

- A topic config, default `false`, settable at creation or later. It is
  in `docs/compatibility.md` as a Camus-only config.
- With it on, a produce's ack waits until the clock's `earliest` is past
  the batch's stamp. Any batch appended after the ack, on any host, then
  takes a higher stamp, so every cut orders the two strictly, whatever
  `2ε` is.
  - On `wal`, the WAL apply returns the stamp it stored, after the
    partition floor raised it, in its in-memory result. The produce
    waits on that after the commit.
  - On `r2`, `enqueue` returns the stamp the item took. The produce
    waits on it after the publish acks, outside the flush, so the flush
    lock is never held through a wait.
- The wait is about `2 × maxerror` from the moment the stamp was taken,
  less the commit time already spent. If the wait outlives the request's
  timeout, the produce gets `REQUEST_TIMED_OUT` with the batch already
  written, as with any late ack. A batch with no stamp, from no clock
  reading or stamping off, does not wait. A cut cannot place it either
  way.
- The wait comes after a transactional batch's span is noted, so a wait
  that times out never leaves a committed batch outside its span. The
  config is read when the produce arrives, so acks cost no extra
  metadata read.
- An idempotent retry of a `wal` batch is acked as a replay. That replay
  waits on the partition's stamp floor, which is at or above the
  original's stamp, so a retry of a timed-out wait still waits long
  enough.
- An `r2` replay takes a fresh stamp, which after a metadata leader
  change can be up to `2ε` below the original's. Since 2026-11-30 the
  flush also hands back the highest stamp of the published extent that
  holds the original, which is at or above the original's stamp. The
  produce waits on the higher of the two.
  `an_r2_replay_on_a_waiting_topic_still_waits` (MinIO) checks that a
  retry is acked at the original's offset and waits. The leader change
  itself has no test.
- A stamped batch whose clock has since lost its reading waits out the
  produce timeout and answers `REQUEST_TIMED_OUT`. While the clock has
  no reading, a waiting topic acks nothing. Producers retry, and
  idempotent retries are replays as above.
- Metrics: `camus_mirror_commit_waits_total` and
  `camus_mirror_commit_wait_microseconds_total`.
- Tests: `a_waiting_topic_holds_each_ack_until_the_clock_passes_its_stamp`
  produces to a `wal` topic without the config, and nothing waits.
  With it set, each of three acks is counted once its clock passed its
  stamp. With MinIO, so does an `r2` topic's. The count rises only on
  the path that saw `earliest` past the stamp.

Phase 3 is complete: stamps, frontiers, the copier carrying stamps,
applied watermarks, the cut, and the commit wait.

A mirror of a mirror, 2026-11-30.

- Cluster C may mirror a topic that is itself a mirror on cluster B,
  of a topic on cluster A. Its batches carry A's stamps. B's own
  frontiers cover only what B takes from its producers, so they say
  nothing about these batches.
- B's applied watermark for that topic does say it: every batch A
  stamped below it is in B's mirror, as the snapshot holding the
  watermark holds it. So when the source topic is a mirror, the copier
  takes the source's `mirror-applied/{id}` row from the snapshot as the
  watermark for that topic, not the source's frontiers. A source topic
  that was promoted is not a mirror any more. Its later batches carry
  B's stamps and its frontiers apply, as for any topic.
- Test: with MinIO,
  `a_mirror_of_a_mirror_passes_the_first_sources_watermark_on` chains
  A, B and C.
  - C's watermark passes every stamp A wrote and is never past B's.
  - Taking it from B's frontiers instead fails the test, with C's
    watermark ahead of B's.

Transaction commit stamps, 2026-11-30.

- A committed span can carry the stamp of its commit: the committing
  broker's `latest` as it proposed `EndTransaction`.
  - The stamps live in the partition row's `commit_stamps` list, beside
    `txn_committed`. A span's equality, which the copier uses to hold a
    span copied twice once, does not change.
  - A stamp is pruned with its span.
- `StampSpans` (log position 40) sets them. It rides after the
  `EndTransaction` commit in one `Batch`, for every span in the commit's
  `ends`. A commit that is refused stamps nothing, and a span that
  already has a stamp keeps it.
- The copier sends `StampSpans` after `PublishMirror` for each copied
  committed span the source had stamped, so a mirror holds the source's
  commit times.
- `CutMirrorsAt` (log position 41) is `CutMirrors` with the cut's stamp.
  A committed span whose commit stamp is past the cut had not committed
  by the cut, so it becomes an aborted span. That holds in every
  partition, including one where all its batches are below the cut's
  offset. A span with no stamp is cut by offset alone, as before.
- Both are new apply logic, gated together. Each broker writes
  `capability/applies-span-stamps/{node}`. `SPAN_STAMPS` is on while
  `clock.stamps` is on here and every metadata member has that key.
  Until then, commits carry no stamps and the cut route sends
  `CutMirrors`.
- The planner's split-transaction guard now counts only kept committed
  spans without a stamp, when cuts apply at a stamp. With every commit
  stamped, a cut no longer needs `--split-transactions`.
- A commit stamp comes from the coordinator's clock and a batch's from
  its leader's, so two hosts within `2ε`. A transaction committed within
  `2ε` of the cut can still be split.
- The cut route reads the span-stamp capability of every member once,
  at the request. The split guard and the choice of `CutMirrorsAt` use
  that one answer, so a member joining in between cannot make them
  disagree.
- A commit that touches a `mirror.commit.wait` topic is acked, like a
  produce there, once the clock is past its commit stamp. The wait comes
  after the commit's WAL spans close, and is limited to 30 seconds.
- Pruning stamps and finding them in a cut build a set once per
  partition, so the commit path stays linear in the spans.
- Like extent stamps, commit stamps sit in JSON an older broker can
  read but rewrites without them. After a downgrade, or an older member
  joining, members can disagree on which spans carry stamps. Do not
  downgrade past this release once commits are stamped.
- Tests:
  - `stamp_spans` stamps only committed spans, keeps a first stamp, and
    prunes a stamp with its span.
  - `a_commit_stamps_its_spans_and_an_abort_does_not`, without MinIO: a
    committed transaction's span takes a stamp after the commit began,
    and an aborted one takes none.
  - A cut at a stamp aborts a span committed after it in every
    partition, and leaves an unstamped span as it was.
  - With MinIO, `a_cut_aborts_a_transaction_committed_after_it`: a
    transaction writes `t0`, the cut's time is taken, then it commits,
    and a plain record follows.
    - The source's commit stamp is past the cut, and it reaches the
      mirror.
    - The cut drops the plain record and keeps `t0`'s batch as aborted.
      `read_committed` shows nothing, and `read_uncommitted` shows `t0`.

Restore re-stamps extents, 2026-11-30.

- A restore (ADR 0008) rebuilds the extents past the snapshot's sealed
  end from object footers, one per footer entry. Each now takes its
  entry's stamp, from a version 2 footer. `StampExtents` rides after
  each chunk's `Publish` in one `Batch`, as on upload. This happens only
  while the stamped-objects gate is open on the restoring cluster.
- An entry without a stamp gives its extent none. Extents restored from
  the snapshot's rows keep the stamps those rows held.
- The restore response counts the stamped extents as `stamped`.
- Tests:
  - `plan_restore` gives each stamped footer entry's extent its stamp,
    and an unstamped one none.
  - With MinIO, `a_restore_restamps_extents_from_their_footers` waits
    until the stored snapshot holds the topic. It then produces, seals,
    and wipes the disk before the next snapshot, so the extent comes
    back from its footer. It checks that every restored extent has a
    stamp and that the record reads back.

