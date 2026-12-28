# ADR 0026: Share groups (KIP-932), keeping state in the WAL shard

Status: Accepted (2026-12-03), before the broker benchmarks (#136, #141),
by the project owner's decision
Date: 2026-11-16

## Context

Issue #149. In feedback, people compared Camus with job queues such as
BullMQ and Restate. A queue needs three things a Kafka consumer group does
not give:

- per-record acknowledgement;
- redelivery of a record whose consumer died;
- more consumers than partitions.

KIP-932 share groups add all three to Kafka. Several members fetch from the
same partition, and each record is locked to one member until it is
acknowledged, released, rejected, or its lock times out.

In Kafka 4.4.0 these APIs are stable. Version 0 was early access in 4.0
and was removed in 4.1. The vendored message schemas name:

| API | Key | Versions |
| --- | --- | --- |
| ShareGroupHeartbeat | 76 | 1 |
| ShareGroupDescribe | 77 | 1 |
| ShareFetch | 78 | 1–2 |
| ShareAcknowledge | 79 | 1–2 |
| DescribeShareGroupOffsets | 90 | 0–1 |
| AlterShareGroupOffsets | 91 | 0 |
| DeleteShareGroupOffsets | 92 | 0 |
| Initialize/Read/Write/DeleteShareGroupState, ReadShareGroupStateSummary | 83–87 | inter-broker only |

The Java client has `KafkaShareConsumer`, and `kafka-share-groups.sh`
manages the groups. Support in librdkafka, franz-go, and KafkaJS was not
checked for this record. Step 0 below checks it before any code is
written.

Today `FindCoordinator` refuses key type 2 (`SHARE`, which Kafka brokers
use to find a share coordinator) with `INVALID_REQUEST` (42), and keys
76–92 are absent from `ApiVersions`. A share consumer
therefore fails at startup with `UnsupportedVersionException`.

## Decision

Implement share groups in the four steps below. Accepted on 2026-12-03
ahead of the broker benchmarks (#136, #141), which this record first
waited for. Until each step lands, the current answers stay as they
are.

### Where the state lives

A share-partition is one share group reading one partition. Its state is:
- the share-partition start offset (SPSO);
- the in-flight records past the SPSO, each with its acquisition state
  (`AVAILABLE`, `ACQUIRED`, `ACKNOWLEDGED`, `ARCHIVED`), its delivery
  count, and, while acquired, its owning member and lock deadline.

Kafka keeps this state in the partition leader's memory and persists it
through a share coordinator into the internal `__share_group_state`
topic.

In Camus, the partition leader is the WAL shard leader. The state goes in
that shard's Raft log and state machine, the same way transaction spans do
(ADR 0019):

- An acknowledgement is one shard log entry. It is acknowledged to the
  client after the same WAL majority fsync that a produce waits for, so an
  acknowledged record is never redelivered after a failover.
- Acquisitions are leader-only and are not logged. Releases and lock
  expiries are logged, with each record's delivery count, as Kafka 4.4.0
  writes them to its share coordinator. A new leader loads the logged
  state, so a record in flight during a failover comes back at its last
  logged state and count, and is redelivered. A failover does not add a
  delivery attempt (corrected 2026-12-26; this record first said it did).
- When the SPSO moves past a sealed boundary, the shard leader commits it
  to metadata (`share/<group>/<topic-id>/<partition>`), in the same place
  where `sealed_end` is committed. A shard rebuilt with
  `truncate-to-sealed` resumes from that row and redelivers what came
  after it.

There is no share coordinator and no `__share_group_state` topic. Keys
83–87 stay unimplemented, because Kafka uses them only between brokers.

### Memory

Every in-flight window is bounded by `group.share.partition.max.record.locks`
(Kafka's default, 2,000 records). Each record costs about 24 bytes, so one
share-partition holds at most about 48 KiB. A shard holds at most
`SHARE_PARTITIONS` (4,096) active share-partitions, about 192 MiB in the
worst case. Past that cap, a new share-partition acquires no records: it
gets an empty `ShareFetch` partition, the same as an empty partition, until
one frees, and `camus_share_partitions_refused_total` counts it. A
share-partition that no member fetches for one lock duration frees its
window. It keeps only its SPSO and acknowledged ranges, as a compact run
list in the shard state machine.

### Membership

`ShareGroupHeartbeat` reuses the KIP-848 member and epoch machinery in
`camus-coordinator`, on the metadata leader. Kafka's share assignor may give
one partition to several members. Camus uses Kafka's `SimpleAssignor`
rule, which spreads partitions over members and shares one partition when
there are more members than partitions, so the same members see the same
assignment on either broker.

### Configs

These are supported with Kafka's names and defaults:
- the group configs `share.auto.offset.reset`,
  `share.record.lock.duration.ms` (30 s), `share.session.timeout.ms`,
  `share.heartbeat.interval.ms`, and `share.isolation.level`;
- the broker setting `group.share.delivery.count.limit` (5). A record that
  reaches it is `ARCHIVED`.

Step 0 checks the names against Kafka 4.4.0 before they are implemented.
`share.isolation.level=read_committed` uses the same last stable offset and
aborted spans as a consumer at `read_committed` (ADR 0021).

### Steps

0. **Client check.** Run `KafkaShareConsumer` and `kafka-share-groups.sh`
   against Kafka 4.4.0 in the ecosystem harness, and record which other
   clients support share groups. This sets the interop matrix.
1. **Membership and admin.** `ShareGroupHeartbeat`, `ShareGroupDescribe`,
   and share groups in `ListGroups` and `DeleteGroups`. Share consumers find
   the group coordinator with key type 0, which already works. Key type 2
   stays refused, because there is no share coordinator. Acceptance: members join, get assignments, and leave, as
   shown by `kafka-share-groups.sh --describe`.
2. **Fetch and acknowledge.** The share-partition state machine in the WAL
   shard, and `ShareFetch` and `ShareAcknowledge` v1–v2. Version 2 adds the
   acquire mode and renew acknowledgements (KIP-1206, KIP-1222). Acceptance: three members on
   one partition each receive a disjoint set of records. A killed member's
   records come back after the lock timeout. A record that is rejected or
   released, or whose lock expires, `share.delivery.count.limit` times is
   archived. A shard leader failover redelivers nothing that was
   acknowledged. The #151 checker covers every case.
3. **Offsets admin.** `DescribeShareGroupOffsets`,
   `AlterShareGroupOffsets`, `DeleteShareGroupOffsets`.

Estimate: one to two weeks for step 1, which builds on the KIP-848
coordinator; three weeks for step 2; one week for step 3.

### Step 2 design (2026-12-26)

The reference is `docs/kafka-share-fetch-port.md`, Kafka 4.4.0's share
fetch and acknowledge behaviour read from its source, with a citation for
every rule. Camus follows it except where this section says otherwise.

- **Crate.** A pure crate, `camus-share`, holds the share-partition state
  machine and the share session cache, with no I/O. The broker drives it,
  and the WAL shard replays its logged changes. This mirrors Kafka's split
  between `SharePartition` and its persister.
- **Sessions.** They are broker-local and tied to the connection, as in
  Kafka:
  - Epoch 0 opens or resets a session without releasing records.
  - Epoch -1, and a closed connection, release the member's records.
  - Leaving the group by heartbeat releases nothing.
  - At most 2,000 sessions per broker (`group.share.max.share.sessions`),
    refused beyond that, with no eviction.
- **Logging (2b).** Kafka writes these to its share coordinator; Camus
  logs the same in one WAL shard entry per partition per request:
  - every ACCEPT, RELEASE, REJECT, and GAP ack, a session release, and a
    lock expiry, each with the changed ranges' state and delivery count,
    and the share-partition start offset;
  - an ack is answered only after that entry's majority fsync;
  - acquisitions and RENEW acks are never logged.
- **Configs.** Group configs (`IncrementalAlterConfigs` on a group
  resource) are needed for `share.auto.offset.reset`,
  `share.record.lock.duration.ms`, `share.delivery.count.limit`,
  `share.partition.max.record.locks`, `share.isolation.level`, and
  `share.renew.acknowledge.enable`. They are validated and clamped to
  Kafka's broker bounds.
- **Dead-letter queue (KIP-1191).** Not supported. A group config setting
  `errors.deadletterqueue.topic.name` is refused with `INVALID_CONFIG`. If
  clients need the `share.version` feature reported, Camus reports level
  1, which tells them there is no DLQ support.
- **Order of work:**
  1. group configs;
  2. `camus-share`, with unit tests;
  3. the `ShareFetch` and `ShareAcknowledge` handlers;
  4. WAL logging, then advertising both APIs and the Java client
     acceptance test;
  5. step 2c: delivery-limit throttling near the limit, `read_committed`
     filtering, renew acks, the `record_limit` acquire mode, and metrics.

  `ShareFetch` and `ShareAcknowledge` stay out of `ApiVersions` until 4
  lands, so no client is ever given an acknowledgement a failover could
  lose.

## Consequences

- Camus serves queue workloads through ordinary Kafka clients. It gives
  per-record acknowledgement, redelivery, a delivery limit, and as many
  consumers as needed on one partition.
- Each acknowledgement costs one WAL majority fsync, batched with produce
  in the shard's group commit. That fsync already sets the latency of a
  Camus produce.
- What share groups still do not give, compared with a job queue:
  delayed jobs, priorities, and a dead-letter topic. KIP-932 archives a
  record that reaches the delivery limit and does not move it anywhere.
  These are recorded as differences, not planned.
- A failover redelivers acquired records, as on Kafka, at their last
  logged delivery count. Consumers must be
  idempotent, as they must for any at-least-once queue.

## Alternatives

- **Do not implement; point queue users at consumer groups.** Rejected.
  The feedback was specifically about having more consumers than
  partitions, and per-record retries.
- **Keep the state in metadata, like committed offsets.** Each
  acknowledgement would be a second Raft write through the metadata
  leader, the same cost ADR 0019 removed for transactions. Rejected.
- **A share coordinator and `__share_group_state` topic, as in Kafka.**
  This adds an internal topic and a coordinator role, only to persist what
  the WAL shard already replicates. Rejected.

## As built

Step 0, 2026-12-03: client check.

A single Apache Kafka 4.4.0 broker in KRaft mode ran with its defaults,
which finalise `share.version` at level 2. The 4.4.0 tools ran against
it with `NetworkClient` logging at `DEBUG`. Each tool sent these
requests, besides `ApiVersions` and `Metadata`:

| Tool and command | Requests |
| --- | --- |
| `kafka-console-share-consumer.sh` | `FindCoordinator` v6 (key type 0, the group), `ShareGroupHeartbeat` v1, `ShareFetch` v2, `ShareAcknowledge` v2 |
| `kafka-configs.sh --entity-type groups --add-config share.auto.offset.reset=earliest` | `IncrementalAlterConfigs` v1, group resource |
| `kafka-share-groups.sh --list` | `ListGroups` v5 |
| `--describe`, with `--members` or `--state` | `FindCoordinator` v6, `ShareGroupDescribe` v1, and for offsets `DescribeShareGroupOffsets` v1 |
| `--reset-offsets --to-earliest --execute` | `ShareGroupDescribe` v1, `DescribeCluster` v2, `DescribeTopicPartitions` v0, `ListOffsets` v11, `AlterShareGroupOffsets` v0 |
| `--delete-offsets` | `DeleteShareGroupOffsets` v0 |
| `--delete` | `ListGroups` v5, `DeleteGroups` v3 |

What this settles:

- A share consumer finds its coordinator with key type 0, as step 1
  assumed. Key type 2 was not sent.
- `ShareFetch` and `ShareAcknowledge` are used at version 2, so step 2
  needs v2, with KIP-1206 and KIP-1222, from the start.
- The broker's `ApiVersions` lists `share.version` among its finalised
  features. Camus must report it at level 2 when it serves these APIs.
- The group's `share.auto.offset.reset` defaults to `latest`. A
  consumer that joins after the records are written gets none until the
  group is set to `earliest`, as Kafka does.
- `IncrementalAlterConfigs` must accept group resources with the share
  configs.
- The other clients, as found on 2026-12-03:
  - librdkafka has a preview share consumer from v2.15.0 (2026-06-30),
    which its release notes say is not for production. The Python, Go
    and .NET Confluent clients wrap it.
  - franz-go has a share group client (`kgo.ShareGroup`), going by a
    third-party connector's documentation. Its own documentation was
    not checked.
  - No support was found in KafkaJS.
  - The interop matrix therefore starts with the Java client and the
    4.4.0 tools, and adds librdkafka's preview once step 2 lands.

Step 1, 2026-12-03: membership and admin.

- `ShareGroupHeartbeat` v1 and `ShareGroupDescribe` v1, on the metadata
  leader's coordinator, beside KIP-848.
- A share group is a group record with `kind: "share"`. A member joins at
  epoch 0 with its client-generated id and its topics, heartbeats at its
  epoch, and leaves at epoch -1.
  - A stale epoch is `FENCED_MEMBER_EPOCH`, and an unknown member
    `UNKNOWN_MEMBER_ID`.
  - A missing group past epoch 0, a leave included, is
    `GROUP_ID_NOT_FOUND`. An empty member id or rack id is
    `INVALID_REQUEST`.
  - Group ids are not shared between kinds, as in Kafka. A group id held
    by any other kind of group is `GROUP_ID_NOT_FOUND`, even an empty
    one or one that only holds offsets. A `ConsumerGroupHeartbeat` for a
    share group, empty or not, is `GROUP_ID_NOT_FOUND` too.
  - Classic `JoinGroup`, `SyncGroup`, `Heartbeat`, and `LeaveGroup` for a
    share group get `INCONSISTENT_GROUP_PROTOCOL`. `DescribeGroups`
    treats a share group as not a classic group. `OffsetCommit` is
    refused with `GROUP_ID_NOT_FOUND`, both live and in the metadata
    group's own check, because share groups keep no committed offsets.
- Assignment, ADR 0026's simple rule: a topic's partitions are spread
  over its subscribers in member id order, and with more members than
  partitions each member takes one, so partitions are shared.
  - The group epoch moves when members, subscriptions, or the target
    change, and every member takes the new target at once. Nothing is
    revoked first, because a share-partition may be read by several
    members.
  - The record is stored before any member hears of a change. A failed
    save puts the group back as it was before that heartbeat.
  - The target is computed over every topic, not only those the calling
    member may describe. Otherwise members with different rights would
    move the epoch back and forth. Each member's subscribed topics are
    still checked for `DESCRIBE`. The group's topic cache is replaced on
    each heartbeat, so deleted topics leave it.
- Kafka's defaults:
  - `group.share.session.timeout.ms` 45 s, with silent members expired
    by the coordinator's tick;
  - `group.share.heartbeat.interval.ms` 5 s;
  - `group.share.max.size` 200.
- `ListGroups` reports type and protocol type `share`. `DeleteGroups`
  deletes an empty share group.
- A coordinator on an older release would load a share group's record
  as a classic group. So heartbeats answer `COORDINATOR_NOT_AVAILABLE`,
  which clients retry, until every metadata member has written
  `capability/serves-share-groups/{node}`.
- Tests:
  - Coordinator:
    - three members share one partition;
    - two split four, a stale epoch is fenced, and an unknown member is
      refused;
    - leaving and expiry move partitions;
    - a failed save undoes a join;
    - a consumer group's id is refused;
    - classic `Heartbeat`, `LeaveGroup`, and commits on a share group are
      refused and change nothing, and `DescribeGroups` does not describe
      it;
    - an empty share group does not become a consumer group;
    - an offsets-only classic group does not become a share group;
    - missing groups and an empty rack id get Kafka's codes;
    - the metadata group refuses a commit for a share group.
  - Broker, `share_groups`: two members join on the wire, describe,
    list under the `share` type filter, leave, and the group is deleted.
  - Ecosystem (`CAMUS_ECOSYSTEM=1`): two `kafka-console-share-consumer.sh`
    processes join. `kafka-share-groups.sh --describe --members` lists
    both, the group is `Stable`, and once they are killed their sessions
    expire and it is `Empty`.
  - The Java client did not need `share.version` in `ApiVersions` to
    join. Step 2 rechecks this for fetching.

Step 2, group configs, 2026-12-26.

- `IncrementalAlterConfigs` and `AlterConfigs` on a group resource (type
  32) set a group's share configs. `DescribeConfigs` reports them: an
  override as source 8 (group config), and otherwise Kafka's default as
  source 5.
- The configs, defaults and bounds are Kafka 4.4.0's, from `GroupConfig`
  and its broker defaults:
  - `share.record.lock.duration.ms`: 30 s, within 15–60 s;
  - `share.delivery.count.limit`: 5, within 2–10;
  - `share.partition.max.record.locks`: 2,000, within 100–4,000;
  - `share.session.timeout.ms`: 45 s, within 45–60 s;
  - `share.heartbeat.interval.ms`: 5 s, within 5–15 s;
  - `share.isolation.level`: `read_uncommitted` or `read_committed`;
  - `share.renew.acknowledge.enable`: `true`;
  - `share.auto.offset.reset`: `latest`; also `earliest`, or
    `by_duration:` with a non-negative Java `Duration`, parsed as Kafka
    does.
- Values are trimmed before they are checked, and stored canonically:
  integers re-rendered and booleans in lower case. That is what Kafka's
  `ConfigDef` parses, so `" 50000"` is stored and used as `50000`.
- An edit outside the bounds, or a name Camus does not honor, is refused
  with `INVALID_CONFIG`, and nothing in that request changes. The names
  Camus does not honor are:
  - Kafka's consumer and streams group configs;
  - `share.assignment.interval.ms`;
  - the dead-letter configs.

  Deleting one succeeds and changes nothing, since Kafka checks only what
  remains after a delete.
- Overrides are one JSON map per group, at `group-config/{group}`.
  - They are written by their own command, `AlterGroupConfigs` (log
    position 43). `AlterConfigs` still refuses resource type 32, as every
    release did. A member on an older release then fails to decode the
    entry and stops. It does not skip it and silently hold a different
    state, which a rollback or a log replay could otherwise cause.
  - A change is sent only once every metadata member has written
    `capability/applies-group-configs/{node}`. Until then, a group config
    change answers `INVALID_REQUEST`.
- Share heartbeats take the group's `share.session.timeout.ms` and
  `share.heartbeat.interval.ms`, and a change applies from a member's
  next heartbeat. The fetch configs are used by the share fetch handlers.
- Tests:
  - Metadata:
    - Kafka's bounds are enforced;
    - an unsupported name, a dead-letter config, or a list operation is
      refused and changes nothing;
    - delete and legacy replace return defaults;
    - values are trimmed and stored canonically;
    - deleting an unsupported name succeeds and changes nothing;
    - `share.auto.offset.reset` parses as Kafka does, `by_duration`
      included.
  - Coordinator: a group's session timeout and heartbeat interval are
    used.
  - Broker, `it group_configs::`:
    - set and describe, with sources 8 and 5;
    - out-of-range and dead-letter edits are refused with their message,
      and change nothing;
    - delete returns the default;
    - with a member that has not written the capability key, a change
      answers `INVALID_REQUEST` and stores nothing.
  - Log position 43 is pinned.

Step 2, `camus-share`, 2026-12-26.

- `crates/share` holds the share-partition state machine and the share
  session cache. It's pure: callers pass time in. The handlers don't use it
  yet.
- **State.** Runs of offsets over the window `start..end`, like Kafka's
  cached batches. Each run carries one record state, delivery count,
  owner, and lock deadline.
  - A run splits only where a request names an offset, and adjacent equal
    runs merge again. So a sparse compacted batch spanning millions of
    offsets is one run.
  - An offset in the window outside every run holds no record and counts
    as finished.
  - A share-partition holds at most `max_runs` runs, plus the six one
    acquisition can add: four per in-flight record lock, and at least
    1,024, at about 64 bytes each.
    - At the cap, acquisition waits for acks and lock expiry.
    - An ack that would add runs past the cap is refused with
      `INVALID_RECORD_STATE`, while acks that shrink the state always go
      through.
    - Kafka has no such cap.
  - `apply` refuses an update built before the share-partition last
    changed, so a stale update cannot overwrite a later acquisition.
- **Logging (ADR 0005).** Acks, releases and lock timeouts return an
  `Update`, which leaves the share-partition unchanged until it is
  applied. The broker never holds a share-partition across a WAL commit:
  1. Under the share-partition's lock, the broker builds the update,
     queues its changes and resulting start offset as one entry with
     `Shard::submit`, and applies it. `submit` keeps queue order, and the
     Raft log keeps that order, so replay rebuilds the same state.
  2. It releases the lock. The next request works on the new state at
     once, and its entry joins the same group commit.
  3. A reply waits for its own entry to commit.
  4. A `ShareFetch` response also waits for the share-partition's latest
     queued entry, so no record goes out before the release or timeout
     that freed it is durable.
  5. If a write fails, the broker drops the share-partition, rebuilds it
     from the log, and answers the waiting requests with an error,
     exactly as after a leader change.

  Commits are prefix-ordered, so a later entry never commits without an
  earlier one, and no rollback is needed.
- **Compared with Kafka.**
  - Kafka marks changing records "in transition". A concurrent fetch skips
    them, and the change waits for a `WriteShareGroupState` call to the
    share coordinator. That call adds a network hop and a replicated write
    to `__share_group_state`.
  - Camus hands those records out once the change commits, and pays one
    majority fsync on the local WAL shard. That fsync is shared with every
    produce and share update in the same group commit.
  - Delivery counts stay exact through write failures, as in Kafka, and
    an acknowledgement reply still means a majority fsync.
  - A trimmed log or compaction can move the start offset in memory only;
    the next update carries the new start, as in Kafka.
- **Acquisition.**
  - One allowance covers a request: `max_records`, capped by the room
    under `share.partition.max.record.locks`. When there is no room, the
    whole budget may go to redelivery inside the window (Kafka 3.7).
  - Available records in the window are redelivered first, and a run
    splits at the budget where Kafka would take a whole cached batch. New
    records take the rest.
  - A slice that overlaps the cached records continues from the window's
    end, so a compacted gap before the next batch is acquired too, and the
    client acks it as a gap. A slice past the window starts at its first
    batch, as in Kafka. New records extend to the end of the log batch
    that holds the last allowed offset.
    `record_limit` keeps that extension available, with delivery count 0.
  - Available records that compaction removed before the slice are
    archived in memory.
- **Acks.**
  - Each partition's acks are all-or-nothing.
  - Offsets below the start are skipped, and so are offsets outside every
    run.
  - A record not acquired by the member is `INVALID_RECORD_STATE`.
  - Past the cached runs is `INVALID_REQUEST`; with nothing cached it is
    `INVALID_RECORD_STATE`.
  - RELEASE at the delivery limit archives.
  - RENEW restarts the lock, or is `INVALID_RECORD_STATE` when
    `share.renew.acknowledge.enable` is off.
  - `validate_acks` holds KafkaApis' request-level checks. Offsets are
    client input, so spans are checked without overflow.
- **Lock timeouts and closed sessions.** These return records to
  available, keeping their delivery count, or archive them at the limit
  or below the start.
- **A trimmed log.** It moves the start and archives what was available
  below it. Acquired records below it stay until their lock ends, but
  don't hold the start back. Kafka's start waits for them, which makes no
  difference to what is delivered.
- **Sessions.**
  - Epoch 0 opens or replaces a session, and refuses acks.
  - -1 closes it.
  - Other epochs must match, and ShareAcknowledge shares the counter.
    After `i32::MAX`, the epoch wraps to 1.
  - Incremental responses carry partitions with records, with an error,
    or new to the session; a cleared error is sent once more.
  - Partitions that returned records move to the back of the fetch order.
  - A response overtaken by another request is `INVALID_SHARE_SESSION_EPOCH`.
  - Closing a session, by epoch -1 or by its connection closing, reports
    when it was its group's last session on the broker, so the broker can
    drop that group's share-partitions.
  - A closed connection ends only the session it still owns.
  - Sessions are capped by count and never evicted. A session over its
    partition cap is refused with `INVALID_REQUEST`, and the old session
    is kept. Kafka has no such cap, so it goes in `docs/compatibility.md`
    once the handlers serve ShareFetch.
- **Later steps.** Throttling near the delivery limit, `read_committed`
  filtering, and rebuilding state from the log arrive with steps 2b and
  2c.
- **Tests.**
  - `tests/partition.rs`, 22 tests:
    - batches, `record_limit`, and gaps;
    - ack states, all-or-nothing, and the start;
    - the delivery limit;
    - expiry, release, and renew;
    - the in-flight cap, including redelivery;
    - a trimmed log and compaction;
    - nothing changes until an update is applied;
    - a sparse batch in one run;
    - a gap at the window's end, with and without overlapping data;
    - a stale update refused;
    - the run cap pausing acquisition but not acks;
    - malformed and overflowing acks, and Kafka's -1 starting offset;
    - an ack past an empty window;
    - acks below a trimmed start.
  - `tests/sessions.rs`, 5 tests, and a unit test for the epoch wrap:
    - epochs;
    - incremental responses;
    - an overtaken response;
    - caps, which keep the session;
    - connection close and group-empty.

Step 2, `ShareFetch` and `ShareAcknowledge` handlers, 2026-12-27.

- `crates/broker/src/kafka/share_fetch.rs` serves both APIs, v1 and v2,
  over `camus-share`.
  - They are a preview, served only with `CAMUS_SHARE_FETCH_PREVIEW=1`
    and never listed in `ApiVersions`.
  - State is in memory until step 2b logs it.
- **Ownership.** A share-partition lives on the broker that leads its
  partition, as `Metadata` reports: the WAL shard leader for a `wal`
  topic, the metadata leader for an `r2` one.
  - It is created by the first fetch, at the offset
    `share.auto.offset.reset` gives through `ListOffsets`. Latest is the
    high watermark, even for `read_committed`, as in Kafka.
  - A fetch on a broker that doesn't lead the partition answers
    `NOT_LEADER_OR_FOLLOWER`, with the leader and its endpoint, and drops
    the state.
  - An ack there answers `UNKNOWN_TOPIC_OR_PARTITION`, as Kafka does.
  - A share-partition records the partition's leader epoch. It is rebuilt
    when the epoch moves, since another broker may have served the group
    meanwhile.
- **Sessions.**
  - Each connection gets a process-unique id.
  - When a connection ends, however it ends, the session it opened last
    ends with it, and that member's records are released.
  - Epoch -1, on either API, ends the session after its acks.
  - Share-partitions outlive their sessions, so a group whose last member
    drops off carries on where it was. Kafka reloads them from its
    persister instead.
  - Member ids over Kafka's 36-character limit are refused with
    `INVALID_REQUEST`, and so are group ids over 255 bytes, which Kafka has
    no limit for.
  - Checks run in Kafka's order: a null group, the group ACL, the member
    id, then a renew-only fetch's fields. Ack batches are validated before
    the topic.
- **Fetch.**
  - Acks are applied first, and their results bypass the session filter.
  - Partitions are fetched in session order, rotated by epoch.
    - Every partition gets an even share of `max_bytes`, with the
      remainder to the first. With fewer bytes than partitions, one byte
      goes to as many partitions as there are bytes.
    - Only the first partition with data may go past its share, to return
      one whole batch.
    - `max_records` is spent in turn.
  - One fetch at a time reads a share-partition, as with Kafka's fetch
    lock, and another fetch skips it. The state lock is never held across a
    log read, so acks and session ends don't wait for one.
  - Each read goes through the normal fetch path at the share-partition's
    next fetch offset. The records are trimmed to the log batches spanning
    the acquired offsets.
  - `OFFSET_OUT_OF_RANGE` moves the start to the log start and answers
    with no records, as in Kafka.
  - A partition at its in-flight cap is left out.
  - A waiting fetch wakes on commits to its partitions, and re-checks
    every 100 ms otherwise.
  - Partition errors, like an unknown or unauthorized topic, are answered
    but don't end the wait. A failed log read does, and so does having no
    valid partition to wait on.
  - Difference from Kafka: Kafka waits until `min_bytes` of log data is
    there and then acquires, while Camus answers as soon as it has
    acquired anything. With clients' default `min_bytes` of 1, the two are
    the same.
- **Lock timeouts.** They are applied each time a share-partition is
  touched (fetch, ack, or a waiting fetch's re-check), so a record past its
  lock is never handed out or acknowledged. Nothing a client sees differs
  from Kafka's timers.
- **Memory.**
  - At most 2,000 sessions (Kafka's `group.share.max.share.sessions`), of
    at most 10,000 partitions each.
  - Each session partition takes 24 bytes, so 480 MB at the extreme.
  - At most 1,000 share-partitions per broker. At the cap, one whose
    group has no session here is evicted, losing its position until 2b. If
    none is idle, a new one answers `LEADER_NOT_AVAILABLE`, which clients
    retry.
  - Each share-partition holds at most `max_runs` + 6 runs.
- **Errors** follow section 5:
  - `INVALID_REQUEST` for a missing group or member, or for non-zero
    fields in a renew-only fetch;
  - `GROUP_AUTHORIZATION_FAILED` without READ on the group;
  - `TOPIC_AUTHORIZATION_FAILED` without READ on the topic;
  - `UNKNOWN_TOPIC_ID`;
  - `UNKNOWN_TOPIC_OR_PARTITION`, also for acks on a share-partition this
    broker doesn't hold;
  - session errors at the top level;
  - `SHARE_SESSION_LIMIT_REACHED` after `max_wait_ms`.
- **Not yet.** `read_committed` passes the isolation level to the read,
  but aborted records are not archived yet (step 2c).
- **Tests, `it share_fetch::`:**
  - acquire, accept, release, reject;
  - redelivery with the delivery count raised;
  - another member's ack is refused;
  - a closed connection releases its member's records;
  - an ack riding on a fetch;
  - epoch -1 closes the session;
  - epoch checks, and acks refused at epoch 0;
  - a record whose 15 s lock runs out goes to another member with count
    2, and the old holder's ack is refused;
  - unadvertised with the preview, `UNSUPPORTED_VERSION` without it;
  - a group that reconnects carries on with nothing skipped;
  - a fetch with `min_bytes` waits, and answers when a record arrives;
  - an unknown topic is answered without ending the wait;
  - on three brokers, a follower names the leader and its endpoint.

Step 2b, part 1: share state in the WAL for `wal` topics, 2026-12-27.

- **The logged form.** `camus_share::Logged` is a share-partition's
  logged state: its start offset, and every range a logged change set,
  with its state and delivery count. That is what Kafka's share
  coordinator keeps.
  - `restore` rebuilds a share-partition from it with nothing acquired.
    Offsets between the start and the last logged one that no range
    covers were out, or never delivered, when the log was written, and
    become available again, never delivered. As in Kafka, a failover
    loses acquisitions but never a settled record.
- **The WAL command.** `ShareUpdate` (log position 7) carries one
  share-partition's changed ranges and the start offset they leave.
  - The state machine merges them into the `shares` table, keyed by topic
    id, partition and group, and flushed with the rest. Snapshots carry it
    as a last field, so an older broker reads a new snapshot and ignores
    the field (`SnapshotDataV3`), and an older snapshot installs with no
    share state.
  - At most 65,536 share-partitions per shard; an update for a new one
    past that is refused with `UNKNOWN_SERVER_ERROR`.
- **The gate.** A shard logs share updates only once every member has
  written `capability/logs-share-updates/{node}`, since an older voter
  would stop at the entry. `camus_share_logging_shards` counts the shards
  that do. Until then, and for `r2` topics, share state stays in memory.
- **Logging, as designed above.**
  - Under the share-partition lock, the broker builds an update, queues
    it with `client_write_ff`, which keeps call order, and applies it.
  - A spawned task waits for the commit and publishes it on a watch, so
    a caller that goes away cannot strand a waiter.
  - An ack is answered when its entry commits. A fetch that acquired
    records waits for every entry queued before it, so no record goes out
    before the release or expiry that freed it is durable.
  - A failed write marks the share-partition, and its next use rebuilds it
    from the log, which is Kafka's rollback.
  - A lock expiry stands even if its write fails, as in Kafka.
- **Rebuild.** A share-partition missing on the leader, built under an
  older leader epoch or another WAL term, or marked failed, is rebuilt from
  the logged state, read after confirming leadership.
  - Builds of one share-partition run one at a time, behind 64 striped
    locks.
  - The state being replaced is retired first, so nothing more is logged
    from it.
  - The rebuild waits until every update the old state queued has resolved,
    whether committed or failed. Otherwise a rebuild in the same term could
    read the log before an acknowledged update committed, and hand those
    records out again.
  - Eviction at the share-partition cap considers every group with no
    session on the broker. It takes a share-partition only if its lock is
    free and nothing it queued is in flight, and retires it first.
  - A fetch that found state which has since been retired hands out
    nothing from it.
  - A rebuild waits at most 2 seconds for the old state to settle, then
    answers a retriable error, so a shard without a quorum doesn't hold a
    build lock. Only when nothing is
  logged does it start at `share.auto.offset.reset`.
- **Fencing.** A share-partition records the shard's Raft term when it is
  built, and `ShareUpdate` carries it. Under any other term the broker logs
  nothing from it and rebuilds it, and apply refuses an update whose entry
  landed in another term, the same on every replica. So a broker
  that loses leadership and wins it back cannot log from stale state over
  what another leader logged. The logged start only moves forward, as
  Kafka's share coordinator takes the larger start.
- **No unlogged state on `wal` topics.** While a shard does not log share
  updates, just after a restart or while a member is on an older release,
  a `wal` topic answers `LEADER_NOT_AVAILABLE`, which clients retry. Its
  state is never kept in memory only. Once a shard has logged share
  updates, a broker on an older release cannot read that log, as with
  clock stamps, so do not downgrade past this release.
- **Commit tracking.** Updates are numbered.
  - A reply is successful only when every update up to its own has
    committed, so a later commit never hides an earlier failure after a
    leader change.
  - Waits end after 15 seconds with `REQUEST_TIMED_OUT`, as produce does
    without a quorum.
  - At most 1,024 updates per share-partition wait for their commit; past
    that, new ones answer `LEADER_NOT_AVAILABLE`.
  - Ending a session does not wait for its releases.
- **Not yet: deleting logged state.** Nothing removes a share-partition's
  logged state when its topic or group is deleted, so a shard's 65,536 cap
  only fills. Camus cannot delete share groups yet. Step 3 adds a cleanup
  command with `DeleteShareGroupOffsets`, group deletion, and topic
  deletion.
- **Tests:**
  - `camus-share` `tests/logged.rs`:
    - a rebuilt share-partition keeps the logged states and counts, and
      hands out unlogged offsets fresh;
    - a fully settled log starts past everything;
    - merging and trimming;
    - the postcard round trip.
  - `camus-wal`:
    - updates merge and stop at the cap;
    - share state survives a flush and a reopen;
    - snapshots carry it both ways;
    - log position 7 is pinned.
  - Broker unit tests:
    - a later commit never hides an earlier failure;
    - a retired share-partition waits for its queued updates.
    - eviction retires what it takes, and never takes held or unsettled
      state.
  - `camus-wal`: a share update from another term is refused.
  - `camus-share`:
    - the one-pass merge matches a per-offset model over random updates;
    - a change before a later range leaves that range where it was;
    - the start never moves back.
  - `it share_fetch::`:
    - a `wal` topic is refused while its shard does not log share updates;
    - acknowledgements survive a broker restart;
    - a new shard leader, after the old one is killed, rebuilds from the
      WAL and hands out only the released record, at count 2.

Step 2b, part 2: share state for `r2` topics, 2026-12-27.

- `r2` topics log share state in the metadata group, the leader of their
  share-partitions.
  - The metadata `ShareUpdate` command (log position 44) carries the same
    logged form, start offset and term as the WAL's.
  - It is stored as JSON under `share/{topic id}/{partition}/{group}`, on
    disk and in metadata snapshots with every other key.
  - `in_term` refuses an update whose entry landed in another term.
- The broker's share code goes through one log target: the WAL shard for
  a `wal` topic, the metadata group for an `r2` one.
  - Metadata updates are queued with `MetadataNode::enqueue`, which keeps
    call order through the group commit, as `client_write_ff` does for the
    WAL.
  - The rebuild read is a linearizable metadata read.
  - Fencing, retirement, commit tracking and the fetch barrier are the
    same for both.
- Every metadata member must write `capability/applies-share-updates/{node}`
  before `r2` share-partitions are served. Until then they answer
  `LEADER_NOT_AVAILABLE`. `camus_share_metadata_logging` shows the gate.
- **Capped.** At most 65,536 share-partition rows, counted under
  `share-count`, as each WAL shard caps its own; a new row past that is
  refused with `UNKNOWN_SERVER_ERROR`. Rows are removed when their topic or
  group is deleted (step 3).
- **Unreadable rows are errors.** A stored row that doesn't parse is
  refused at apply, never overwritten. A rebuild that can't read or parse
  it answers a retriable error rather than restarting the group at
  `share.auto.offset.reset`, which would skip records.
- **Cost.** `r2` acks and expiries share the metadata group commit with
  `r2` publishes and offset commits, one command per partition per request.
  That is the class of latency an `r2` produce already pays (ADR 0005).
  Under heavy share traffic it delays those writes too. Each share-partition
  keeps at most 1,024 updates in flight.
- Share state is no longer kept in memory only, for either topic kind.
- Tests:
  - metadata: updates merge, a stale term is refused, and log position 44
    is pinned;
  - `it share_fetch::`:
    - `r2_acknowledgements_survive_a_restart`, with MinIO;
    - a new metadata leader rebuilds `r2` share state, with MinIO;
    - an `r2` topic is refused until metadata logs share updates.

Step 2c: throttling, `read_committed`, metrics, 2026-12-27.

- **Throttling near the delivery limit**, as Kafka 4.4.0 does (port doc
  3.9). The threshold is `T = max(2, ceil(limit / 2))`.
  - Redelivering an available run whose delivery count is at or past `T`
    takes it alone. It takes `max(1, size >> (count − T + 1))` records, so
    with a limit of 6 a rejected 500-record batch goes 500, 500, 500, 250,
    125.
  - A record whose next delivery is its last (`limit > 2`) goes alone.
  - A halved take stays inside the log batch it was halved from.
  - Either ends that acquisition, new records included. A throttled run
    behind records already taken waits for the next fetch.
  - One deviation: Kafka halves its cached batch, while Camus halves the log
    batch holding the run, since it keeps no cached batches.
- **`read_committed`.** Camus's read puts an abort marker at an aborted
  batch's last offset and leaves a hole before it.
  - For a `read_committed` group, the share fetch archives that hole in
    memory only, never logged, as in Kafka. It leaves those offsets out of
    `acquired_records`, and keeps the marker offset for a gap ack.
  - A hole that also spans compacted offsets holds no records there, so
    archiving it loses nothing.
  - Archiving splits runs around each aborted range, so a `read_committed`
    acquisition can add more than the usual six runs. Only this call's
    acquired offsets stay split, so the total stays within the in-flight
    record cap.
  - A rebuilt share-partition finds the offsets available, and the next
    `read_committed` fetch archives them again, as in Kafka.
- **Metrics** (`docs/metrics.md`):
  - request counters for `ShareFetch` and `ShareAcknowledge`, with
    failures;
  - acknowledged records by type, with GAP left out as in Kafka;
  - acquired records and lock timeouts;
  - refusals at the share-partition cap;
  - gauges for share-partitions and sessions.

  All are fixed series.
- **Tests:**
  - `camus-share`:
    - Kafka's exact throttle sequence;
    - a throttled run waits behind records already taken;
    - a limit of 2 never throttles;
    - the threshold values;
    - aborted offsets are archived and left out, and the start passes them.
  - `it share_fetch::`:
    - a `read_committed` group never gets aborted records, with a
      transactional producer that commits, aborts three records, and
      commits, on a `wal` topic and, with MinIO, an `r2` topic;
    - the metrics count acknowledgements and records.

Step 3: share group offsets and deleting share state, 2026-12-28.

- **Generations.** A share-partition's state is logged under a name
  `{group}/{incarnation}/{reset epoch}`, in fixed-width hex.
  - The incarnation is a random id the coordinator gives a share group
    when it creates it, and is stored on its record.
  - The reset epoch is per partition, in a reset row that alter and delete
    write.
  - A share group deleted and created again under the same id gets a new
    incarnation, so its predecessor's state is never read; that fixes the
    group inheriting the old position and delivery counts.
  - A reset row written for an earlier incarnation is ignored.
- **The owner sees the change on its next touch.** A share-partition whose
  generation no longer matches is stale. It is retired, so it waits for
  its queued updates, and rebuilt. The first state after an alter starts at
  the altered offset; after a delete, at `share.auto.offset.reset`. That is
  Kafka's "fresh start", with no inter-broker call. Between the metadata
  commit and the owner's next touch, the old state can still hand out
  records, as Kafka's cached share-partition can until its next write is
  fenced.
- **`DescribeShareGroupOffsets`** (v0-1), on the metadata leader.
  - Share-partition owners publish a summary row per partition every 2
    seconds, when it changes: start, finished records past it, high
    watermark, and its generation.
  - Describe uses a row only if it is from the current generation, and
    reports lag as `high watermark − start − finished`. An altered
    partition not fetched since reports its altered start.
  - It follows Kafka's quirks: `-1`s with no error where the group has no
    state, unknown topics with a zero id, and unauthorized listed topics
    with `TOPIC_AUTHORIZATION_FAILED`.
- **`AlterShareGroupOffsets`** (v0):
  - group READ ACL, `INVALID_GROUP_ID`, then the coordinator;
  - get-or-create the share group, as Kafka does;
  - `GROUP_ID_NOT_FOUND` "Group X is not a share group." for another kind
    of group, and `NON_EMPTY_GROUP` while members are joined;
  - per topic, READ ACL, unknown topic or partition;
  - no check on the start offset, as in Kafka.
- **`DeleteShareGroupOffsets`** (v0):
  - group DELETE ACL;
  - the group must exist as a share group and be empty;
  - per topic, READ ACL, unknown topic, or "There is no offset information
    to delete." when the group has no state there.
  - It writes reset rows that start the next state at
    `share.auto.offset.reset`.
- **The sweep**, every minute (`CAMUS_SHARE_SWEEP_MS`).
  - Stale state is state whose topic is gone, or whose group was created
    again or reset since.
  - The metadata group judges every key at its point in the log, so a
    replica's lagging view can never drop live state:
    - metadata `ShareDrop` (position 45) removes metadata rows still stale
      at apply (`r2` state, summaries, reset rows), keeping the row count;
    - metadata `ShareStale` (position 46) answers, without changing
      anything, which of a shard leader's WAL keys are stale;
    - WAL `ShareDrop` (position 8) removes those.
  - Generations only move forward, so a key judged stale never becomes
    live again.
  - All three are gated by `capability/sweeps-share-state/{node}`.
  - `camus_share_logged_partitions` and `camus_share_swept_partitions_total`
    show it working.
- **After review:**
  - A share group never expires with offset retention. It has no committed
    offsets, and its record holds its incarnation, as Kafka's share groups
    don't expire. Before this, an empty group lost its record after a
    retention pass and came back under a new incarnation, losing its
    position.
  - A share fetch for a group with no share group record answers
    `LEADER_NOT_AVAILABLE`, which clients retry. Kafka initializes a
    share-partition only once its group coordinator has. This keeps a
    broker whose metadata lags from building state under a group it hasn't
    seen yet. State for a group with no record is stale, so the sweep
    clears it.
  - Alter and delete write metadata `ShareReset` (position 47). It bumps
    each partition's reset epoch at apply, so concurrent resets never share
    an epoch, and it is refused if the group's incarnation changed.
    Emptiness is still checked against the coordinator just before.
  - An alter to `-1` means `share.auto.offset.reset`, Kafka's
    "uninitialized".
  - Stale share-partitions no longer publish summaries, so an old owner
    can't overwrite the current one's.
  - The sweep pages its scans and offers only keys that look stale locally.
    The apply judges each again.
  - Summary rows are bounded by the share-partitions their owners hold, at
    most 1,000 per broker. Reset rows are bounded by the partitions an alter
    or delete names, and the sweep removes those of deleted groups and
    topics.
  - Upgrading from a release before step 3 discards preview share state:
    it was logged under the plain group name.
- All three offset APIs are served only under the preview, until the
  advertising step.
- **Tests:**
  - metadata:
    - stale judging across topics, incarnations, resets and deleted groups;
    - log positions 45, 46 and 47 are pinned.
  - WAL: log position 8 is pinned.
  - `it share_fetch::`:
    - describe reports the start and lag;
    - alter is refused on a non-empty group and moves an empty group's
      start;
    - alter creates a missing group;
    - delete restarts at the reset policy, and refuses a topic with no
      state;
    - a group created again starts fresh;
    - the sweep removes replaced state and keeps live state;
    - an empty share group survives offset retention.

Step 4: advertised, 2026-12-28.

- `ShareFetch` and `ShareAcknowledge` (v1-2), `DescribeShareGroupOffsets`
  (v0-1), `AlterShareGroupOffsets` (v0) and `DeleteShareGroupOffsets` (v0)
  are in `ApiVersions`, and the `CAMUS_SHARE_FETCH_PREVIEW` switch is gone.
  Share state is logged for every topic, so no acknowledgement is answered
  from unlogged state.
- `ApiVersions` reports `share.version`: supported 0-1, finalized 1, with
  finalized features epoch 0.
  - Level 1 is share groups. Kafka 4.4.0 finalizes level 2, which adds the
    dead-letter queue, and Camus has no dead-letter queue.
  - This settles the step 0 note that said level 2.
  - The Java share consumer doesn't read the feature; only
    `Admin.describeFeatures` and `kafka-features.sh` show it.
  - No other feature is reported.
- **Acceptance**, `it ecosystem::share_tools_consume_once_and_manage_offsets`
  (`CAMUS_ECOSYSTEM=1`), with Kafka 4.4.0's tools against a Camus broker:
  1. `kafka-configs.sh --entity-type groups` sets
     `share.auto.offset.reset=earliest`.
  2. Three `kafka-console-share-consumer.sh` processes on a one-partition
     topic together print each of 30 records exactly once.
  3. `kafka-share-groups.sh --describe --offsets` describes the group.
  4. `--reset-offsets --to-earliest --execute` resets it, after which a
     fresh consumer reads all 30 again.
  5. `--delete-offsets` succeeds.
- The same acceptance passes on an `r2` topic
  (`ecosystem::share_tools_on_an_r2_topic`, with `CAMUS_MINIO=1`). The topic
  takes its mode from the broker default (`CAMUS_DEFAULT_DURABILITY`),
  because Kafka's tool refuses `durability.mode`.
- After the consumers exit, the CLI's reset waits until the group is empty:
  their leave heartbeats land a few seconds later.
- **librdkafka.** Its preview share consumer (librdkafka 2.15 and later)
  passes `it share_fetch::librdkafka_share_consumers_read_every_record_once`:
  - two consumers, `tests/python/share_roundtrip.py` on confluent-kafka
    2.16.1 (librdkafka 2.16.0), read each of 20 records exactly once between
    them;
  - implicit acknowledgement, a commit, then close;
  - it uses the same `target/pykafka` venv as the other librdkafka tests,
    so CI's clients job runs it.

  librdkafka has no RENEW yet, so that path is covered only by the Java
  client and the raw-protocol tests.
- **Benchmark against Kafka 4.4.0.** `it
  ecosystem::share_consumers_against_apache_kafka` runs Kafka's
  `kafka-share-consumer-perf-test.sh` against one broker of each, on an
  M4 Pro laptop (Benchmarks/README.md, 2026-12-28).
  - Camus gives a share group its first records in 0.6-0.7 s; Kafka takes
    5.2-5.4 s.
  - Camus's steady rate is 125-146k records/s; Kafka's is 188k-1.29M.
    Kafka doesn't fsync share state on a single node.
  - Camus is bound by back-to-back `F_FULLFSYNC` (3.92 ms here), at about
    590 records per fsync whatever the consumer count.
  - Growing that batch under concurrent share fetches is the follow-up.

