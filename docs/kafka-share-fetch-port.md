# KIP-932 ShareFetch / ShareAcknowledge: broker behaviour in Apache Kafka 4.4.0

The reference for ADR 0026 step 2. It records what Kafka 4.4.0's broker does,
read from its source at tag `4.4.0` (`git clone --branch 4.4.0
https://github.com/apache/kafka`). Citations are `path:line`. Path
abbreviations:

- `SP` = `core/src/main/java/kafka/server/share/SharePartition.java`
- `SPM` = `core/src/main/java/kafka/server/share/SharePartitionManager.java`
- `SPC` = `core/src/main/java/kafka/server/share/SharePartitionCache.java`
- `DSF` = `core/src/main/java/kafka/server/share/DelayedShareFetch.java`
- `SFU` = `core/src/main/java/kafka/server/share/ShareFetchUtils.java`
- `SS/` = `server/src/main/java/org/apache/kafka/server/share/`
- `KA` = `core/src/main/scala/kafka/server/KafkaApis.scala`
- `REQ/` = `clients/src/main/java/org/apache/kafka/common/requests/`
- `GC` = `group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupConfig.java`

Files marked `extra:` were outside the first checkout and were read with
`git show 4.4.0:<path>`.

## 0. Request pipeline at a glance

ShareFetch (`KA:3274-3509`), in order:

1. `share.version` feature not enabled -> whole response `UNSUPPORTED_VERSION` (`KA:3277-3280`, `KA:4339-4345`).
2. `group_id == null` -> `INVALID_REQUEST` (`KA:3284-3288`).
3. No `READ` on GROUP -> `GROUP_AUTHORIZATION_FAILED` (`KA:3291-3294`).
4. `member_id` null, empty or longer than 36 chars -> `INVALID_REQUEST` (`KA:3299-3303`, `KA:4355-4357`). The member id is NOT checked against the group coordinator's membership anywhere in the fetch/ack path.
5. v2 with `is_renew_ack=true` and any of `max_bytes`, `min_bytes`, `max_records`, `max_wait_ms` non-zero -> `INVALID_REQUEST` (`KA:3320-3345`).
6. Session context: `newContext(...)` (`KA:3349`, `SPM:518-595`). Failures are top-level errors. `SHARE_SESSION_LIMIT_REACHED` is special: the response is delayed by `max_wait_ms` on a timer, then sent (`KA:3351-3361`, `SPM:474-479`).
7. Topic `READ` ACL filter over the union of erroneous, valid and request partitions (`KA:3367-3382`).
8. Piggybacked acks, if any partition has a non-empty `acknowledgement_batches` (`KA:3305-3311`, `KA:3390-3403`).
9. Fetch, skipped entirely when v2 and `is_renew_ack` (`KA:3413-3417`).
10. Merge: ack results go into `acknowledge_error_code/message` of the matching partition; partitions with only an ack result are added with `error_code=0`, empty records (`KA:3419-3484`).
11. If epoch was `-1`, release the session and the member's acquired records after building the response (`KA:3486-3496`).
12. A failure of the combined future becomes a top-level error response (`KA:3502-3508`).

Top-level error responses (`getErrorResponse`) carry no partitions, no node endpoints and `acquisition_lock_timeout_ms=0` (`REQ/ShareFetchRequest.java:178-182`). ShareAcknowledge's error response sets only throttle and error code (`REQ/ShareAcknowledgeRequest.java:108-112`).

## 1. Share sessions

### 1.1 Epoch constants and arithmetic
- `INITIAL_EPOCH = 0` (open/reset), `FINAL_EPOCH = -1` (close) (`REQ/ShareRequestMetadata.java:27,33`).
- `nextEpoch(prev)`: `prev < 0` -> `-1`; `prev == Integer.MAX_VALUE` -> `1` (wraps to 1, never 0); else `prev + 1` (`REQ/ShareRequestMetadata.java:50-58`).
- `ShareSession.epoch` stores the epoch the broker EXPECTS NEXT. A new session is created with `nextEpoch(0) = 1` (`SS/session/ShareSessionCache.java:211-212`). After each accepted incremental request the broker sets `epoch = nextEpoch(epoch)` (`SPM:583`, `SPM:625`).
- So the client sequence is 0, 1, 2, ... and a request carrying epoch N is accepted iff `session.epoch == N`.

### 1.2 Session key and contents
- Key is `(groupId, memberId)` (`SS/session/ShareSessionKey.java`, `SPM:680-682`). One session per member per broker.
- Session holds: insertion-ordered set of `CachedSharePartition` keyed by `(topicId, partition)` (`SS/CachedSharePartition.java:123-136`), `epoch`, `connectionId`, `cachedSize` (`SS/session/ShareSession.java:39-47`).
- Each cached partition has `requiresUpdateInResponse` (`SS/CachedSharePartition.java:36`).

### 1.3 ShareFetch session rules (`SPM:518-595`)
- Epoch 0 (`SPM:538-565`):
  - If any partition carries ack batches -> `INVALID_REQUEST`. Acks are NOT allowed in an epoch-0 fetch (`SPM:539-542`).
  - Atomically under the cache lock: remove any existing session for the key (no records released for that removal), then create a new one containing exactly the request's partitions with `requiresUpdateInResponse=false` (`SPM:545-555`).
  - If the cache already holds `max_entries` sessions -> `SHARE_SESSION_LIMIT_REACHED` (`SPM:556-559`; `SS/session/ShareSessionCache.java:210,219`), sent after `max_wait_ms` (`KA:3351-3361`).
  - Context is "full": the response is not filtered, so every partition in the fetch/ack result is sent (`SS/context/ShareSessionContext.java:193-194`). Partitions the fetch skipped (fetch lock busy, at the in-flight cap) are absent even at epoch 0 (5.3).
- Epoch -1 (`SPM:532-537`):
  - Session must exist, else `SHARE_SESSION_NOT_FOUND`. The epoch is not compared and not advanced.
  - Context is `FinalContext`: no partitions are fetched (`SS/context/FinalContext.java:59-62`); acks in the request ARE processed; the response holds only ack results (`SS/context/FinalContext.java:53-57`).
  - After the response is built, `releaseSession` runs (`KA:3486-3496`, see 1.6).
- Any other epoch (`SPM:566-593`):
  - No session -> `SHARE_SESSION_NOT_FOUND`; `session.epoch != requestEpoch` -> `INVALID_SHARE_SESSION_EPOCH` (`SPM:570-579`).
  - Partitions in `topics` not yet in the session are added with `requiresUpdateInResponse=true`; ones already there are "updated" (no-op); `forgotten_topics_data` entries are removed (`SS/session/ShareSession.java:101-126`). Adds happen before forgets.
  - A partition that appears in `topics` only to carry acks is therefore added to the session too (`REQ/ShareFetchRequest.java:93-109`, `203-221`).
  - Epoch advanced before the fetch runs (`SPM:583`).
  - The fetch covers EVERY partition in the session, not just those listed in the request (`SS/context/ShareSessionContext.java:219-237`).
  - Response is incremental: a partition is included only if it has records (`records.sizeInBytes() > 0`), has an error, or `requiresUpdateInResponse` is set (cleared once sent) (`SS/CachedSharePartition.java:92-112`, `SS/context/ShareSessionContext.java:136-160`). An error sets `requiresUpdateInResponse=true` so the partition is re-sent once after the error clears. Partitions that returned records are moved to the end of the session order (`SS/context/ShareSessionContext.java:146-151`).
  - At response time, if `session.epoch != nextEpoch(requestEpoch)` (a concurrent request moved it) the response is top-level `INVALID_SHARE_SESSION_EPOCH` with no partitions (`SS/context/ShareSessionContext.java:196-205`). Note: records may already have been acquired for this request; they are then only recovered by lock timeout.
- Topic ids unknown to the metadata cache become `UNKNOWN_TOPIC_ID` partition errors (`SS/ErroneousAndValidPartitionData.java:43-53`, `SS/context/ShareSessionContext.java:230-231`).

### 1.4 ShareAcknowledge session rules (`SPM:603-628`, `KA:3680-3687`)
- Epoch 0 -> `INVALID_SHARE_SESSION_EPOCH` (an ack request can never open a session) (`SPM:604-606`).
- No session -> `SHARE_SESSION_NOT_FOUND` (`SPM:611-614`).
- Epoch -1: accepted without epoch check or bump (`SPM:616-618`); after the acks complete, `releaseSession` runs and then the response is sent (`KA:3717-3728`).
- Otherwise epoch must equal `session.epoch` (else `INVALID_SHARE_SESSION_EPOCH`), then epoch is advanced (`SPM:619-625`). ShareAcknowledge and ShareFetch share one epoch counter.
- ShareAcknowledge never adds or removes session partitions; it may ack partitions that are not in the session.

### 1.5 Limits and eviction
- Cache cap: `max_entries` = `group.share.max.share.sessions` (see section 7). No LRU and no time-based eviction: when full, new sessions are refused (`SS/session/ShareSessionCache.java:204-220`).
- A session is removed only by: an epoch-0 re-open (`SPM:546`), epoch -1 (`SPM:425`), the client connection closing (`SS/session/ShareSessionCache.java:278-296`), or the share version feature being disabled (`SPM:634-645`).
- Connection close: the cache maps `connectionId -> sessionKey` (`SS/session/ShareSessionCache.java:216`). On disconnect, if the mapping is not stale, the share-group listener's `onMemberLeave` runs (which calls `releaseSession`, releasing the member's acquired records), then the session is removed (`SS/session/ShareSessionCache.java:137-158`). A mapping goes stale when its session is removed some other way, so an old connection's close cannot kill a newer session (`SS/session/ShareSessionCache.java:172-182`).
- When a group's session count on this broker reaches 0 after a disconnect, `onGroupEmpty` drops all of that group's SharePartitions from the cache (fenced, listeners removed) (`SS/session/ShareSessionCache.java:245-261`, `SPM:946-958`). Their state is reloaded from the persister on next use.

### 1.6 releaseSession (`SPM:416-464`)
- Snapshot the session's partitions, remove the session (missing -> future fails with `SHARE_SESSION_NOT_FOUND`, which KafkaApis only logs) (`SPM:421-431`, `KA:3487-3495`).
- For each partition with a loaded SharePartition: `releaseAcquiredRecords(memberId)` (see 3.10); then poke delayed fetches for that share-partition (`SPM:438-460`).

### 1.7 Interaction with group membership
- The group coordinator's heartbeat/leave does not touch share sessions or acquired records in this code. Records held by a member that leaves via heartbeat but keeps its connection open are freed only by lock timeout, an epoch -1 request, or connection close. Member id is never validated against the group (`KA:3299-3303`).
- Acks from a member id other than the acquirer fail with `INVALID_RECORD_STATE` (2.5), so a re-joined member with a new id cannot ack its old records.

## 2. Acknowledgements

### 2.1 Acknowledge type bytes
| byte | name | resulting record state | source |
| --- | --- | --- | --- |
| 0 | GAP (not an `AcknowledgeType`; the offset holds no record, e.g. compacted or control) | ARCHIVED | `SP:150-155` |
| 1 | ACCEPT | ACKNOWLEDGED | `clients/.../AcknowledgeType.java:31`, `SP:152` |
| 2 | RELEASE | AVAILABLE, or ARCHIVED if `deliveryCount >= limit` | `AcknowledgeType.java:34`, `SP:153`, `SS/fetch/InFlightState.java:163-165` |
| 3 | REJECT | ARCHIVED (ARCHIVING if DLQ active, 2.8) | `AcknowledgeType.java:37`, `SP:154`, `SP:3360-3365` |
| 4 | RENEW (v2 only) | unchanged; lock timer restarted | `AcknowledgeType.java:40`, `SP:2359-2374`, `SP:2446-2461` |

- An ack never changes the delivery count (`DeliveryCountOps.NO_OP`) (`SP:2386-2392`, `SP:2474-2480`).
- Ack clears the owner (`memberId = ""`) for every non-RENEW type (`SP:2390`, `SP:2478`).

### 2.2 AcknowledgementBatch shape
- Fields: `first_offset`, `last_offset` (inclusive), `acknowledge_types: []int8`.
- `acknowledge_types.size() == 1` -> one type for every offset in `[first,last]`. `size > 1` -> one type per offset, and `size` must equal `last-first+1` (`KA:4210`, `SP:2140-2154`, `SP:2357`).
- A multi-entry array always forces per-offset state on the in-flight batches it touches (`SP:2244`, `SP:2250`).

### 2.3 Request-level validation (KafkaApis, per partition, before SharePartition)
`validateAcknowledgementBatches` (`KA:4185-4230`). Batches are checked in order; the first failure marks the whole partition `INVALID_REQUEST` and drops ALL its batches (`KA:3601-3602`):
- `first_offset > last_offset` (`KA:4198`).
- `first_offset < previous batch's last_offset` (`KA:4202`). Note: strictly less, so a batch may start ON the previous batch's last offset; the overlap is not rejected here.
- `acknowledge_types` null or empty (`KA:4206`).
- `size > 1` and `last-first != size-1` (`KA:4210`).
- Any type `< 0` or `> max`, with max = 4 on v2 and 3 on v1 (`KA:4195`, `KA:4214`).
- Any type 4 while the request's `is_renew_ack` is false (`KA:4218`). On v1 `is_renew_ack` is always false.
- `is_renew_ack=true` with no type-4 entries is NOT an error.

Other per-partition ack outcomes in KafkaApis:
- Unknown topic id -> `UNKNOWN_TOPIC_ID` (`KA:4086-4093`, `KA:4123-4130`).
- No topic READ -> `TOPIC_AUTHORIZATION_FAILED`; partition not in metadata -> `UNKNOWN_TOPIC_OR_PARTITION` (`KA:3609-3614`).
- Partition present with an empty batch list -> `NONE`, nothing done (`KA:3615-3617`).
- No SharePartition loaded on this broker for `(group, partition)` -> `UNKNOWN_TOPIC_OR_PARTITION` (`SPM:365`, `SPM:392-394`). After a leader move or a group-empty eviction, acks for records fetched earlier fail this way.
- Exception from SharePartition -> `Errors.forException(t)` plus its message (`SPM:494-497`). `NotLeaderOrFollower`, `FencedStateEpoch`, `GroupIdNotFound`, `UnknownTopicOrPartition` also evict the SharePartition (`SPM:368-371`, `SPM:821-832`).

### 2.4 SharePartition.acknowledge (`SP:1017-1080`)
All batches of one partition in one request are applied under one write lock. The FIRST error stops processing and rolls back every transition already started for that partition in this request (`SP:1030-1072`, `SP:2544-2567`). Per partition the request is all-or-nothing.

Per batch:
1. Non-zero type bytes validated with `AcknowledgeType.forId`; failure -> `INVALID_REQUEST` (`SP:1034-1041`).
2. `batch.last_offset < SPSO` -> batch silently skipped (already terminal) (`SP:1043-1047`).
3. Locate cached batches (`SP:2156-2203`):
   - No cached batch at or below `first_offset`: if SPSO lies inside `[first,last]`, start from SPSO's batch; else `INVALID_RECORD_STATE` "Batch record not found" (`SP:2164-2181`).
   - `first_offset` beyond the last cached offset -> `INVALID_REQUEST` (`SP:2186-2189`).
   - `last_offset` beyond the last cached offset -> `INVALID_REQUEST` (`SP:2194-2197`).
4. For each overlapping in-flight batch (`SP:2218-2282`):
   - Entirely below SPSO -> skipped (`SP:2222-2226`).
   - Batch-level state (not exploded): owner `""` -> `INVALID_RECORD_STATE`; owner != member -> `INVALID_RECORD_STATE` "Member is not the owner"; transition in progress -> `INVALID_RECORD_STATE` (`SP:2229-2240`, `SP:2289-2306`).
   - Per-offset path if not a full match, or already exploded, or per-offset types, or SPSO inside the batch (`SP:2243-2250`). Exploding requires batch state ACQUIRED, else `INVALID_RECORD_STATE` (`SP:2255-2269`).
   - Per offset in `[first,last]` and `>= SPSO` (`SP:2317-2354`): must be ACQUIRED, else `INVALID_RECORD_STATE` "not acquired"; no transition in progress; owner == member, else `INVALID_RECORD_STATE`.
   - Full-batch path: batch must be ACQUIRED, else `INVALID_RECORD_STATE` (`SP:2435-2440`).
5. Transitions use `startStateTransition` (`SS/fetch/InFlightState.java:203-210`): the new state is visible but marked in-progress with a rollback copy. In-progress offsets are not acquirable (`SP:937`, `SP:1999-2003`) and cannot be re-acked (`SP:2339-2345`).
6. Then one persister write for all changed ranges (`SP:2570-2575`); see section 6.
   - On success: commit, cancel lock timers, set `findNextFetchOffset` if any became AVAILABLE, try to advance SPSO, wake delayed fetches (`SP:2605-2631`, `SS/fetch/InFlightState.java:219-224`).
   - On failure: roll back. If the record's lock expired meanwhile it becomes AVAILABLE, or ARCHIVED if `deliveryCount >= limit`; otherwise it returns to its previous state and owner (`SP:2584-2602`, `SS/fetch/InFlightState.java:226-243`). The ack error is the write error: `IllegalStateException` -> `UNKNOWN_SERVER_ERROR`, or a mapped persister error (`SP:2879-2911`, `SP:2917-2933`).
- If nothing changed (all skipped or RENEW only), there is no write and the future completes at once (`SP:2570-2573`).

### 2.5 Acks on records this member does not hold
Every case is `INVALID_RECORD_STATE` (and rolls back the partition's other acks in the same request):
- acquired by another member (`SP:2300-2304`, `SP:2348-2354`);
- AVAILABLE because the lock expired or it was released (`SP:2294-2298`, `SP:2331-2337`);
- already ACKNOWLEDGED or ARCHIVED at or past SPSO (`SP:2331-2337`, `SP:2435-2440`);
- with a persister write still pending (`SP:2235-2239`, `SP:2339-2345`).

Offsets below SPSO are skipped silently (`SP:1043`, `SP:2222`, `SP:2322`). Offsets never fetched are `INVALID_RECORD_STATE` or `INVALID_REQUEST`, depending on position (2.4 step 3).

### 2.6 RENEW (KIP-1222) and is_renew_ack
- Allowed only on v2 with `is_renew_ack=true` (`KA:4195`, `KA:4218`).
- A ShareFetch with `is_renew_ack=true` must have `max_bytes = min_bytes = max_records = max_wait_ms = 0` (`KA:3320-3345`) and fetches nothing: the fetch result is an empty map (`KA:3413-3415`). Acks are still processed.
- Group config `share.renew.acknowledge.enable=false` (default true) -> `INVALID_RECORD_STATE` (`SP:2360-2364`, `SP:2447-2451`; `GC:90-91`).
- Effect: cancel the record's (or whole batch's) timer and schedule a fresh one of the current `share.record.lock.duration.ms` from now. State, owner and delivery count are unchanged. Nothing is persisted (`SP:2368-2374`, `SP:2452-2461`).
- RENEW mixed with other types in a per-offset array is legal. Each offset is handled by its own type (`SP:2357-2415`).

### 2.7 Where ack results appear
- ShareAcknowledge response: per-partition `error_code/error_message`; `current_leader` and `node_endpoints` for `NOT_LEADER_OR_FOLLOWER` or `FENCED_LEADER_EPOCH`; top-level `acquisition_lock_timeout_ms` (v2) = group lock duration (`KA:4153-4182`).
- ShareFetch response: piggybacked ack results go into the partition's `acknowledge_error_code/acknowledge_error_message`. The fetch `error_code` is independent. A partition with an ack result and no fetch data is added with `error_code=0` and empty records (`KA:3442-3484`). Ack results bypass the incremental-session filter: they are merged after it (`KA:3426` then `3442`).
- Ack futures complete only after the persister write. A fetch response with piggybacked acks waits for both (`KA:3423`).

### 2.8 DLQ (KIP-1191, present in 4.4.0)
- Active only when `share.version >= 2` AND the group config `errors.deadletterqueue.topic.name` is non-blank (`SP:3367-3369`; `server-common/.../ShareVersion.java:30-31,75-77`; BrokerServer passes `supportsShareGroupDLQ`, `core/src/main/scala/kafka/server/BrokerServer.scala:489`).
- When active, REJECT and delivery-limit archival go to ARCHIVING (state id 3, non-terminal). After that write, the record is enqueued to the DLQ topic, then ARCHIVED is written (`SP:2613-2642`, `SP:3403-3444`). ARCHIVING read back at load resumes phase 2 (`SP:542-548`, `SP:3378-3393`).
- The default topic name is blank, so the flow is off by default. Camus can skip it, but it must then reject the group config or document the difference. Reporting `share.version=2` tells clients that DLQ is supported.

## 3. SharePartition state machine

### 3.1 Lifecycle of the SharePartition object
- One object per `(groupId, topicIdPartition)` on the partition leader, created lazily by the first ShareFetch (`SPM:766-794`). Acks never create one (`SPM:365-394`).
- States: EMPTY -> INITIALIZING -> ACTIVE, or FAILED, or FENCED (`SP:124-145`). While INITIALIZING or FENCED, `maybeInitialize` throws `LeaderNotAvailableException` (fetch waits in purgatory). FAILED throws `IllegalStateException` (`SP:1683-1697`, `SPM:796-813`).
- Evicted (marked FENCED, removed) on: leader->follower, partition failed or deleted (`SPM:903-931`); group's last session gone (`SPM:946-958`); a `NotLeaderOrFollower`/`FencedStateEpoch`/`GroupIdNotFound`/`UnknownTopicOrPartition` from an op (`SPM:821-832`); init failure (`SPM:808-812`). The leader epoch is captured at creation (`SPM:769`, `SP:170`).

### 3.2 Record states (`SS/fetch/RecordState.java:26-31`)
`AVAILABLE=0, ACQUIRED=1, ACKNOWLEDGED=2, ARCHIVING=3, ARCHIVED=4`. These ids are what is persisted. Note ARCHIVED is 4, not 3, in 4.4.0.

Transition rules (`SS/fetch/RecordState.java:50-68`):
- same -> same is illegal;
- ACKNOWLEDGED and ARCHIVED are terminal;
- AVAILABLE -> ACQUIRED only;
- ACQUIRED -> any other state.
Terminal for SPSO purposes means ACKNOWLEDGED or ARCHIVED only (`SP:2790-2792`).

`InFlightState.tryUpdateState(newState, ops, maxDeliveryCount, member, dlq)` (`SS/fetch/InFlightState.java:150-176`):
- Refused (null) while a transition is in progress.
- If `newState == AVAILABLE && deliveryCount >= maxDeliveryCount`, `newState` becomes ARCHIVED (or ARCHIVING with DLQ).
- `deliveryCount` changes by `ops` unless the new state is ARCHIVED. `memberId` is set to `member`.
- `archive()` forces ARCHIVED, sets a terminal flag that survives rollback, and cancels the timer (`SS/fetch/InFlightState.java:183-188`).

### 3.3 Cached state structure
- `cachedState: NavigableMap<firstOffset, InFlightBatch>` with no overlaps (`SP:179`, `SP:393`).
- `InFlightBatch{firstOffset, lastOffset}` holds either one batch-level `InFlightState{state, deliveryCount, memberId, timer, rollback}` or, once "exploded", `offsetState: NavigableMap<offset, InFlightState>` (`SS/fetch/InFlightBatch.java:34-58`).
- Exploding copies the batch state to every offset. Each offset gets its own timer with the batch's remaining time (`SS/fetch/InFlightBatch.java:225-249`). An exploded batch never collapses back.
- Batches are created from acquisitions (one per `AcquiredRecords` range, 4.3) or from persisted state batches at load (`SP:530-533`).
- Other fields: `startOffset` (SPSO), `endOffset` (last offset fetched into cache), `findNextFetchOffset` flag, `persisterReadResultGapWindow`, `stateEpoch`, `deliveryCompleteCount`, and a single-holder `fetchLock` (`SP:192`, `SP:225`, `SP:277-311`).

### 3.4 Offsets
- `numInFlightRecords = endOffset - startOffset + 1` if the cache is non-empty, else 0. Terminal records and gaps inside the window count (`SP:1653-1666`).
- `nextFetchOffset()` (`SP:609-706`):
  - If `findNextFetchOffset` is false: return `endOffset` if the cache is empty or SPSO is past the last cached offset, else `endOffset + 1`.
  - If true: scan the cache for the first AVAILABLE offset with no transition in progress. Inside an active load gap window, return the gap start. If nothing is found, clear the flag and return `endOffset + 1`.
- The flag is set whenever the set of AVAILABLE records may have changed: release ack commit, lock timeout, session release, rollback to AVAILABLE, record-limit leftovers, LSO/compaction archival (`SP:614-618`, `SP:2552`, `SP:2610`, `SP:3077-3079`, `SP:1916`, `SP:1284-1286`).
- A new acquisition into an empty cache sets SPSO to its first offset (`SP:1826-1828`). It also bumps `endOffset` when the acquisition extends past it (`SP:1834-1836`). When the cache is empty and `endOffset > firstOffset`, acquisition starts at `endOffset` (`SP:1793-1796`).

### 3.5 SPSO advance (`SP:2654-2776`)
- Runs after every successful ack/release write, after lock-timeout writes (even failed ones), after DLQ phase 2, and at load (`SP:2619`, `SP:3026`, `SP:3437`, `SP:563`).
- Precondition: the offset at SPSO is in the cache, terminal, and not in transition (`SP:2739-2776`). A gap at SPSO (from load) blocks the advance (`SP:2750-2762`).
- Scan from the first cached batch: `lastAcked` = last offset of the leading run of terminal, non-transitioning offsets. The scan stops at the load gap window (`SP:2805-2839`).
- If `lastAcked` == last cached offset: `SPSO = endOffset = lastAcked + 1`, cache cleared (`SP:2672-2680`).
- Else if `lastAcked` ends a batch: SPSO = start of the next batch, or the gap start if a load gap window is active. All batches up to and including `lastAcked`'s are removed (`SP:2697-2712`, `SP:2729-2731`).
- Else (mid-batch): `SPSO = lastAcked + 1`. Only batches wholly before the containing batch are removed. A partially terminal batch stays cached until fully terminal (`SP:2713-2727`).
- SPSO also jumps to the log start offset when a fetch gets `OFFSET_OUT_OF_RANGE` (`SFU:83-98`, `SP:1254-1305`):
  - Only AVAILABLE records below the new start are archived; ACQUIRED ones stay until their timeout, when they go to ARCHIVED (`SP:3052`, `SP:3118`).
  - Not persisted immediately; the next write carries the new SPSO (`SP:1240-1243`, `SP:1299-1301`).
  - If `endOffset < new SPSO`, `endOffset = SPSO`.

### 3.6 Initial SPSO
- From the persister read: if `startOffset != -1` use it (`SP:499`, `SP:3162-3166`).
- If `-1` (uninitialized), use group config `share.auto.offset.reset` (`SP:3167-3176`):
  - `latest` (default, `GC:73-74`): `ListOffsets LATEST` at `READ_UNCOMMITTED` = high watermark, even for read_committed groups.
  - `earliest`: log start offset.
  - `by_duration:<ISO8601>`: offset for `now - duration`.
  (`core/src/main/java/kafka/server/share/ReplicaManagerPartitionMetadataProvider.java:55-87`)
- A missing offset -> `OffsetNotAvailableException` -> init FAILED -> partition error, SP evicted (`ReplicaManagerPartitionMetadataProvider.java:60-62`, `SPM:808-812`).
- Who writes `-1`: the group coordinator initializes state on assignment. Brand-new topics get `-1`; new partitions of an already-known topic get `0`. `stateEpoch` = group epoch (`group-coordinator/.../GroupMetadataManager.java:3227-3233` @4.4.0). Reading never-initialized state fails at the coordinator with `INVALID_REQUEST`, which maps to `UNKNOWN_SERVER_ERROR` (`share-coordinator/.../ShareCoordinatorShard.java:832-836`, `SP:2930-2931`).

### 3.7 Max in-flight record locks
- Limit = group `share.partition.max.record.locks`, else broker `group.share.partition.max.record.locks` (2000) (`SP:3553-3555`).
- Gate before reading the log: `canAcquireRecords()` is true if `nextFetchOffset() != endOffset + 1` (redelivery inside the window), else `numInFlightRecords < limit` (`SP:1539-1544`). A false result releases the fetch lock and skips the partition (`DSF:547-553`).
- At acquire: `maxRecordsToAcquire = min(maxFetchRecords, limit - numInFlight)`. If `<= 0` but the fetch offset is inside the window, it becomes `min(maxFetchRecords, endOffset - fetchOffset + 1)` with the last offset capped at `endOffset`; otherwise acquire nothing (`SP:1730-1776`).
- Soft: whole log batches are acquired, so the window can exceed the limit by up to one log batch (`SP:1800-1806`, `SP:747-749`).

### 3.8 Acquisition lock timeout
- Duration = group `share.record.lock.duration.ms`, else broker `group.share.record.lock.duration.ms` (30000). Read each time a timer is scheduled (`SP:2936-2942`).
- One timer per acquired batch, or per offset once exploded (`SP:976-978`, `SP:2045-2047`, `SP:1942-1955`). The deadline is from acquisition time, not from when the response is sent.
- On expiry (`SP:2972-3044`), for each ACQUIRED batch/offset in the timer's range:
  - The new state is ARCHIVED if it is below SPSO; else AVAILABLE, which becomes ARCHIVED (or ARCHIVING) if `deliveryCount >= limit`. Delivery count is unchanged. The owner is cleared (`SP:3046-3154`).
  - Records with a transition in progress (an ack write pending) are skipped. If that write later fails, rollback applies the expiry (`SS/fetch/InFlightState.java:228-234`).
  - The changed ranges are written. A write failure is logged and the in-memory change kept. Then the SPSO advance runs and delayed fetches are woken (`SP:3018-3042`).
  - The handler does not check the member id. A batch whose SPSO moved inside it is exploded first (`SP:2998-3005`).

### 3.9 Delivery count and limit
- Increments only when a record is acquired: new records start at 1 (`SP:1882`, `SP:1892`, `SP:1951`); re-acquisition `+1` (`SP:969`, `SP:2036`).
- Limit = group `share.delivery.count.limit`, else broker `group.share.delivery.count.limit` (5) (`SP:3537-3539`).
- Applied when a record would return to AVAILABLE (release ack, lock timeout, session release): `deliveryCount >= limit` -> ARCHIVED (`SS/fetch/InFlightState.java:163-165`). So a record is delivered at most `limit` times.
- Throttling near the limit (`SP:3545-3547`, `SP:917-958`, `SP:2005-2069`, `SP:2115-2137`). With `throttle = max(2, ceil(limit/2))`:
  - An AVAILABLE batch whose max delivery count is `>= throttle` is exploded and acquired alone (acquisition stops before it if other records are already acquired, and after it).
  - Within it, the number acquired is `max(1, batchOffsets >> (count - throttle + 1))`.
  - If `limit > 2`: an offset at `count == limit-1` is not added after others (it starts the next fetch), and one that reaches `count == limit` ends the acquisition, so the last attempt is delivered alone.

### 3.10 Member leaves or session closes
`releaseAcquiredRecords(memberId)` (`SP:1089-1133`), called from `releaseSession` (epoch -1 ShareFetch or ShareAcknowledge, connection close) (`SPM:446`):
- Every ACQUIRED batch/offset owned by the member -> AVAILABLE (ARCHIVED if below SPSO, or if `deliveryCount >= limit`). Delivery count is unchanged, so the aborted delivery still counts (`SP:1149-1234`).
- Persisted like an ack. On success, the cache is updated and delayed fetches are woken. On failure, rollback (`SP:1131`).
- A member that leaves the group by heartbeat but keeps its connection does NOT trigger this (1.7).

## 4. Acquisition on fetch

### 4.1 Inputs
- `share_acquire_mode` (v2; v1 is always 0): `0 = batch_optimized`, `1 = record_limit` (`extra: clients/.../internals/ShareAcquireMode.java:27-28`). It is decoded with `ShareAcquireMode.forId`, which throws `IllegalArgumentException` on other values (`SS/fetch/ShareFetch.java:101`). Kafka has no explicit validation, so an unknown mode fails the request through the generic handler (inferred: `UNKNOWN_SERVER_ERROR`).
- `max_records`: the budget for the WHOLE request. Each partition gets `max_records - acquiredSoFar`, in the round-robin partition order (`SFU:100-108`, `SFU:121`, `SPM:332-334`). `max_records == 0` -> empty response at once (`SPM:690-694`). It is a soft limit in batch_optimized mode.
- `batch_size`: target records per `AcquiredRecords` range in batch_optimized mode (`SP:1849-1886`). Not validated.
- The log slice comes from a normal leader-only log read at `nextFetchOffset()` (`DSF:548`; `server-common/.../FetchParams.java:79-80`), bounded by the per-partition byte share (5.2).

### 4.2 SharePartition.acquire (`SP:756-1006`)
1. Return nothing if the SP is not ACTIVE, the budget is `<= 0`, the slice is empty, or the slice ends before SPSO (`SP:767-784`).
2. Apply the in-flight cap (3.7) to get `maxRecordsToAcquire` and `lastOffsetToAcquire` (`SP:786-794`).
3. Compacted-topic clean-up: AVAILABLE cached batches between the fetch offset and the first returned batch's base offset are archived. This is in memory only, not persisted (`SP:803-804`, `SP:1317-1354`).
4. `baseOffset` = first batch base offset, aligned down to an overlapping cached batch or up to SPSO (`SP:811-836`).
5. No cached overlap with `[base, lastOffsetToAcquire]` -> `acquireNewBatchRecords` over the whole range (`SP:846-862`).
6. Otherwise walk the overlapping cached batches (`SP:875-985`):
   - Load gap window active: uncached gaps between cached batches are acquired as new records (`SP:885-911`).
   - A cached batch fully inside the request, batch-level, AVAILABLE, not in transition, not throttled, and (record_limit) fitting the remaining budget: acquired whole, `deliveryCount+1`, one timer, one `AcquiredRecords{first,last,count}` (`SP:962-984`).
   - Otherwise it is exploded and its AVAILABLE offsets acquired one by one (budget, throttling and last-attempt isolation apply). Consecutive offsets with equal delivery counts merge into one range (`SP:926-960`, `SP:1970-2078`, `SFU:200-231`).
   - Non-AVAILABLE batches/offsets (ACQUIRED by anyone, ACKNOWLEDGED, ARCHIVED, in transition) are skipped and never returned (`SP:937-942`, `SP:963-967`, `SP:1999-2003`).
7. If budget remains and the slice extends past the last cached batch, the tail is acquired as new records (`SP:989-997`).
8. Aborted-transaction filtering if read_committed (4.5) (`SP:861`, `SP:1000`).

### 4.3 New records (`SP:1778-1962`)
- Range `[first, last]`. If the budget is smaller than the range, `last` is extended to the END of the log batch containing `first + budget - 1`, so whole log batches are acquired (`SP:1800-1821`, `SP:2849-2866`). Inside a load gap window it is not extended past the gap (`SP:1818-1820`).
- batch_optimized: the range is split into several `AcquiredRecords`. A new range starts at a log batch base offset once that base is `>= batch_size` records past the current range's start. Splits happen only on log batch boundaries, so a range may hold more than `batch_size` records (`SP:1865-1892`).
  - Each range becomes its own cached `InFlightBatch{ACQUIRED, count=1, member, own timer}` (`SP:1925`, `SP:1938-1962`).
- record_limit: always exactly one `AcquiredRecords` (`SP:1894-1923`).
  - If the batch-aligned range is longer than the budget, one cached `InFlightBatch` covers the whole aligned range and is exploded at once.
  - Offsets `first .. first+budget-1` are ACQUIRED with count 1 and per-offset timers. The remaining offsets are AVAILABLE with count 0 (`batchCount - 1`) (`SS/fetch/InFlightBatch.java:205-217`).
  - The response range is trimmed to `first+budget-1`, and the reported count is exact (`SP:1839-1843`).
  - So in record_limit mode `max_records` is a hard limit; in batch_optimized it may be exceeded to finish a log batch.
- The response `delivery_count` for new records is 1.

### 4.4 What goes in `records` vs `acquired_records`
- `acquired_records` lists exactly the offsets now ACQUIRED by this member, as sorted, non-overlapping `{first_offset, last_offset, delivery_count}` ranges (`SFU:118-120`).
- `records` is the fetched log data, sliced at LOG BATCH granularity to the batches spanning `[first acquired offset, last acquired offset]`. Batches before the first acquired offset and after the last are dropped. If the read returned a single batch, it is returned unsliced (`SFU:140-188`).
- So `records` can contain offsets that are NOT acquired by this member: other members' records, acknowledged or archived ones, record_limit leftovers, aborted-transaction data, control batches. The client delivers only offsets inside `acquired_records`.
- No acquisition -> `records` empty and `acquired_records` empty (`SFU:113-116`).
- Log read error -> `records` empty, `acquired_records` empty, `error_code` = the read error (`SFU:72-77`).

### 4.5 Isolation (`share.isolation.level`)
- The group config sets `FetchIsolation` for the log read: read_committed reads up to the LSO, read_uncommitted up to the high watermark. Default `read_uncommitted` (`KA:3563`; `GC:83-84`).
- read_committed with aborted transactions in the slice (`SP:3179-3211`, `SP:3319-3346`):
  - Data batches of aborted transactions are found by walking batches with the aborted-txn list (producer id plus abort markers).
  - Their cached offsets are ARCHIVED at once, in memory and counted terminal (`SP:3208`), not persisted. They are removed from `acquired_records` by splitting ranges (`SP:3228-3294`).
  - Control batches (commit/abort markers) are NOT removed. Their offsets stay inside `acquired_records` and the client must ack them (the Java client is expected to ack them as GAP; client side not verified here).
- read_uncommitted: everything is acquired, aborted data included.
- minBytes uses the LSO for read_committed and the high watermark otherwise (`core/.../ReplicaManagerPartitionMetadataProvider.java:90-99`, `DSF:656-659`).

## 5. ShareFetch handling

### 5.1 Partition set and order
- Fetched partitions: `validTopicIdPartitions` from the context (epoch 0: the request's partitions; later epochs: the whole session; epoch -1: none), minus TOPIC_AUTHORIZATION_FAILED and UNKNOWN_TOPIC_OR_PARTITION ones (`KA:3519-3531`).
- Order is rotated round-robin by session epoch before processing (`SPM:332-334`). The rotation matters because `max_records` and `max_bytes` are spent in this order.
- No partitions left -> fetch result holds only the erroneous partitions (`KA:3538-3539`).

### 5.2 Bytes
- `max_bytes = min(request.max_bytes, broker fetch.max.bytes, quota window max)`; `min_bytes = min(request.min_bytes, max_bytes)` (`KA:3544-3547`).
- `max_bytes == 0` -> empty result at once (`SPM:690-694`).
- `partition_max_bytes` exists only in v0 (removed; `vendor/.../ShareFetchRequest.json:56`). v1+ split `max_bytes` UNIFORMLY across the partitions whose fetch lock was won: `max_bytes / n` each, with the remainder to one random partition. If `max_bytes < n`, 1 byte each to `max_bytes` partitions picked from a random start (`SS/fetch/PartitionMaxBytesStrategy.java:62-104`; `DSF:327-328`, `DSF:587`).
- The log read goes through `ReplicaManager.readFromLog` with those per-partition limits (`core/.../ReplicaManagerLogReader.java:126-157`).

### 5.3 Delayed share fetch (purgatory)
- Every fetch, even one that can finish at once, is a `DelayedShareFetch` with timeout `max_wait_ms` (taken as is) (`SPM:760-763`, `DSF:187`).
- Watch keys: `(group, topicId, partition)` and `(topicId, partition)` (`SPM:717-726`). Woken by acks, session releases, lock timeouts, SP init completion, SP eviction, SPSO moves, and HWM moves (`SPM:386-389`, `SPM:454-457`, `SPM:739-742`, `SP:3156-3160`).
- `tryComplete` (`DSF:427-528`):
  1. For each partition, try the SP's single fetch lock (CAS on a request uuid). Skip it if another request holds it, the SP is not ACTIVE, or `canAcquireRecords()` is false (`DSF:534-563`, `SP:1554-1565`). At most one in-flight fetch per share-partition, across all members.
  2. If none were won, wait (`DSF:499-513`).
  3. Read the log for partitions without cached offset metadata. Complete if any read errored or minBytes is satisfied; otherwise release the locks and wait (`DSF:565-588`, `DSF:759-800`).
- minBytes estimate (`DSF:608-654`): for each partition, if the fetch position is on a later segment than the end offset (HWM/LSO) or an older segment -> satisfied at once. On the same segment, add `min(endPosition - fetchPosition, partitionMaxBytes)`. Satisfied when the total `>= min_bytes`. It assumes all bytes are acquirable.
- On completion or expiry (`DSF:224-317`): if no locks are held, try to win them once more. If still none -> complete with an EMPTY map: valid partitions are simply absent (`DSF:305-309`). Otherwise read, then acquire per partition (`SFU:58-127`), then release the locks.
- Consequences:
  - With `min_bytes=0`, a won partition completes right after the read, because `0 >= 0` (`DSF:653`).
  - With `min_bytes >= 1` and no new data, the request waits until `max_wait_ms`, then returns those partitions absent or empty.
  - A partition at its in-flight cap, or whose fetch lock another request holds, is also absent.

### 5.4 Per-partition fetch errors
- `UNKNOWN_TOPIC_ID`: topic id unknown (`SS/ErroneousAndValidPartitionData.java:47-48`).
- `TOPIC_AUTHORIZATION_FAILED` / `UNKNOWN_TOPIC_OR_PARTITION`: ACL / metadata (`KA:3525-3528`).
- `NOT_LEADER_OR_FOLLOWER`: this broker is not the leader when the SP is created (`ReplicaManagerPartitionMetadataProvider.java:116-122` via `SPM:769`, `SPM:708-715`), or the log read reports it.
- `FENCED_LEADER_EPOCH`/`FENCED_STATE_EPOCH` from the persister are mapped to `NOT_LEADER_OR_FOLLOWER` (`SP:2926-2927`).
- `COORDINATOR_NOT_AVAILABLE` (persister NOT_COORDINATOR/COORDINATOR_*), `GROUP_ID_NOT_FOUND`, `UNKNOWN_TOPIC_OR_PARTITION`, `UNKNOWN_SERVER_ERROR` (anything else, including reading uninitialized state) (`SP:2917-2933`) come from SP initialization; the SP is evicted (`SPM:796-813`).
- `LeaderNotAvailable` during init is not an error: the fetch waits (`SPM:800-806`).
- Log read errors (`KAFKA_STORAGE_ERROR`, `CORRUPT_MESSAGE`, ...) are passed through with no records (`SFU:72-77`).
- `OFFSET_OUT_OF_RANGE` is swallowed: SPSO is reset to the log start offset, and the partition is returned with `error_code=0`, no records (`SFU:83-98`).
- A failure computing the earliest offset becomes that partition's error (`SFU:87-92`).
- Partition error data: `error_code`, `error_message`, empty records (`SS/fetch/ShareFetch.java:223-234`). KafkaApis drops `error_message` when rebuilding partitions (`KA:4328-4337`).
- If every partition failed SP creation/init, the request completes at once (`SPM:753-758`).
- Supported error list in the schema comment: `vendor/kafka/clients/src/main/resources/common/message/ShareFetchResponse.json:27-39`.

### 5.5 Leader hints and lock timeout in responses
- For partitions with `NOT_LEADER_OR_FOLLOWER` or `FENCED_LEADER_EPOCH`: `current_leader = {leaderId, leaderEpoch}` from metadata, and that leader's endpoint goes into top-level `node_endpoints` for the request's listener (`KA:4244-4256`). The same applies in ShareAcknowledge (`KA:4160-4173`). Other partitions leave `current_leader` at its schema defaults.
- `acquisition_lock_timeout_ms` (top level, v1+) = group `share.record.lock.duration.ms` or broker default, on every successful ShareFetch response (`KA:4277-4278`) and on ShareAcknowledge v2 (`KA:4180`). It is 0 on top-level error responses (`REQ/ShareFetchRequest.java:181`).

### 5.6 Request-level errors (top-level `error_code`, no partitions)
`UNSUPPORTED_VERSION` (feature off), `INVALID_REQUEST` (null group, bad member id, renew-ack fields non-zero, acks in an epoch-0 fetch), `GROUP_AUTHORIZATION_FAILED`, `SHARE_SESSION_NOT_FOUND`, `INVALID_SHARE_SESSION_EPOCH` (also at response time, 1.3), `SHARE_SESSION_LIMIT_REACHED` (after `max_wait_ms`), and any exception escaping the combined future (`KA:3277-3365`, `KA:3502-3508`).

### 5.7 Quotas
- If the request or bandwidth quota is violated, the fetch part of the response is replaced by an empty response carrying the throttle time. Acquired records are NOT released (they time out). Piggybacked ack results are still merged in afterwards (`KA:4301-4318`, `SS/context/ShareSessionContext.java:102-116`, `KA:3426-3484`).

## 6. Persistence

Files under `share-coordinator/src/main/java/org/apache/kafka/coordinator/share/` are not in the sparse checkout; they were read with `git show 4.4.0:<path>` and are cited as `SCS` = `ShareCoordinatorShard.java` and `PSBC` = `PersisterStateBatchCombiner.java`.

### 6.1 What is read at initialization (`SP:427-598`)
- One `ReadShareGroupState(group, topicId, partition, leaderEpoch)` (`SP:449-455`).
- The reply is `{startOffset, stateEpoch, stateBatches[{firstOffset, lastOffset, deliveryState, deliveryCount}]}` (`SCS:357-392`). It also records the new leader epoch at the coordinator, which fences writes from older leaders (`SCS:393-414`).
- SPSO = `startOffset`, or the auto-reset result if `-1` (3.6). `stateEpoch` is kept for later writes (`SP:499-500`).
- Each state batch becomes an `InFlightBatch` with its persisted state and count and NO owner, timer or lock (`SP:530-533`).
  - Invalid batches fail the init: `first < SPSO` or `last < first` (`SP:509-523`).
  - Persisted states are only AVAILABLE, ACKNOWLEDGED, ARCHIVING and ARCHIVED, because acquisitions are never written (6.2).
- `endOffset` = last batch's `lastOffset` (or SPSO if there are none) (`SP:552-566`).
- An uncovered gap between SPSO and the first batch, or between batches, opens a gap window up to `endOffset`. Gaps are treated as fetchable new records until a fetch passes `endOffset` (`SP:525-527`, `SP:557-560`, `SP:1699-1719`).
- `findNextFetchOffset = true`, so persisted AVAILABLE records are redelivered first, then an SPSO advance runs (`SP:555`, `SP:563`).
- ARCHIVING batches restart the DLQ phase 2 (`SP:542-548`, `SP:592-594`).

### 6.2 What is written, and when
`writeShareGroupState(batches)` sends one `WriteShareGroupState`: `{stateEpoch, startOffset = current SPSO, deliveryCompleteCount, leaderEpoch, stateBatches}` (`SP:2869-2877`).

| Trigger | Written? | Batches | Cite |
| --- | --- | --- | --- |
| Acquire | no | - | `SP:756-1006` |
| Ack ACCEPT/RELEASE/REJECT/GAP | yes, one write per partition per request, ack completes only on success | every changed range with its new state and count | `SP:1076-1078`, `SP:2575` |
| Ack RENEW | no | - | `SP:2460` |
| Session release (member leave/close) | yes | the member's released ranges | `SP:1131` |
| Lock timeout | yes, failure ignored | expired ranges (AVAILABLE/ARCHIVED/ARCHIVING) | `SP:3018-3036` |
| DLQ phase 2 | yes | ARCHIVED range | `SP:3429` |
| SPSO advance from acks | carried by the NEXT write: `startOffset` is read when the write is built, before the post-success advance | - | `SP:2876`, `SP:2619` |
| Log-start move, aborted-txn archive, compaction archive | no (lazy) | - | `SP:1240-1243`, `SP:3208`, `SP:1344` |

- No cross-request batching in SharePartition: each ack request makes its own write.
- At the coordinator, each write becomes one `ShareUpdate` record holding only the new batches, or a full `ShareSnapshot` every `share.coordinator.snapshot.update.records.per.snapshot` (default 500) updates (`SCS:653-706`; `share-coordinator/src/main/java/org/apache/kafka/coordinator/share/ShareCoordinatorConfig.java:58-59`).
- Coordinator rules:
  - `startOffset = max(incoming, stored)`, so it never regresses (`SCS:662`).
  - Batches are merged with the stored ones, clipped or dropped below `startOffset`. On overlap, the higher delivery count wins, then the higher state id (`PSBC:44-50`, `PSBC:83-104`).
  - A write is rejected with `FENCED_LEADER_EPOCH` if its leader epoch is below the recorded one, with `FENCED_STATE_EPOCH` if its state epoch is below, and with `INVALID_REQUEST` if the state was never initialized (`SCS:775-787`).
  - A fenced write maps to `NotLeaderOrFollower`, which evicts the SharePartition (`SP:2926-2927`, `SPM:821-832`).
- `stateEpoch` changes only when the group coordinator re-initializes state (e.g. AlterShareGroupOffsets, assignment init). That fences every live SharePartition, which then reloads.

### 6.3 What survives a leader change
The new leader builds a fresh SharePartition from 6.1 (`SPM:903-931` evicts the old one).

Survives:
- SPSO as of the last successful write. Because of the one-write lag in 6.2, it may be behind; the ACKNOWLEDGED batches at its head re-advance it at load (`SP:563`).
- Every range whose last transition was written: ACKNOWLEDGED, ARCHIVED, AVAILABLE with its delivery count (from release or timeout), ARCHIVING.
- `stateEpoch`.

Lost:
- Every acquisition: owner, lock deadline, the "acquired" state. Such records reload as their last written state, or as uncovered gaps if never written, and are redelivered.
- The delivery-count increment of an acquisition that was never followed by a write. Example: a new record is acquired (count 1), the leader dies, and the new leader delivers it again with count 1. A failover does NOT add a delivery attempt unless a release or timeout was written.
- In-memory-only archivals (log-start, aborted-txn, compaction). They are recomputed on later fetches.
- Lock-timeout transitions whose write failed.
- Sessions. They live on the old leader's broker, keyed by member, and the client opens a new one at epoch 0 with the new leader.

An acknowledged record (ack response `NONE`) is durable in `__share_group_state` and is never redelivered after a failover.

## 7. Configs (4.4.0)

`SGC` = `group-coordinator/src/main/java/org/apache/kafka/coordinator/group/modern/share/ShareGroupConfig.java` (read via `git show 4.4.0:`).

### 7.1 Broker configs (static, `SGC`)
| Name | Default | Range | Used for | Cite |
| --- | --- | --- | --- | --- |
| `group.share.record.lock.duration.ms` | 30000 | 1000..3600000 | default lock duration | `SGC:60-61,94` |
| `group.share.min.record.lock.duration.ms` | 15000 | 1000..30000 | lower bound for group override | `SGC:64-65,95` |
| `group.share.max.record.lock.duration.ms` | 60000 | 30000..3600000 | upper bound for group override | `SGC:68-69,96` |
| `group.share.delivery.count.limit` | 5 | 2..10 | default delivery limit | `SGC:48-49,91` |
| `group.share.min.delivery.count.limit` / `group.share.max.delivery.count.limit` | 2 / 10 | 2..5 / 5..25 | bounds for group override | `SGC:52-57,92-93` |
| `group.share.partition.max.record.locks` | 2000 | 100..10000 | default in-flight cap | `SGC:36-37,97` |
| `group.share.min.partition.max.record.locks` / `group.share.max.partition.max.record.locks` | 100 / 4000 | 100..2000 / 2000..10000 | bounds for group override | `SGC:40-45,98-99` |
| `group.share.max.share.sessions` | 2000 | >= 1 | share session cache size per broker | `SGC:76-77,101`; `BrokerServer.scala:277-279` |
| `share.fetch.purgatory.purge.interval.requests` | 1000 | - | purgatory purge | `SGC:72-73,100` |
| `group.share.persister.class.name` (internal) | `DefaultStatePersister` | - | persister | `SGC:80-81,102` |
| `fetch.max.bytes` | (broker) | - | caps `max_bytes` | `KA:3546` |

The defaults are wired into SharePartitionManager at `BrokerServer.scala:481-483`.

### 7.2 Group configs (dynamic, `IncrementalAlterConfigs` on GROUP; `GC`)
| Name | Default (falls back to) | Used for | Cite |
| --- | --- | --- | --- |
| `share.record.lock.duration.ms` | `group.share.record.lock.duration.ms` | lock duration; `acquisition_lock_timeout_ms` | `GC:67`, `GC:222-227`, `GC:361` |
| `share.delivery.count.limit` | `group.share.delivery.count.limit` | delivery limit | `GC:69`, `GC:228-233`, `GC:362` |
| `share.partition.max.record.locks` | `group.share.partition.max.record.locks` | in-flight cap | `GC:71`, `GC:234-239`, `GC:363` |
| `share.auto.offset.reset` | `latest` (`earliest`, `latest`, `by_duration:<ISO8601>`) | initial SPSO | `GC:73-81`, `GC:240-245` |
| `share.isolation.level` | `read_uncommitted` | fetch isolation | `GC:83-88`, `GC:246-251`, `KA:3563` |
| `share.renew.acknowledge.enable` | `true` | allow RENEW | `GC:90-92`, `GC:252-256` |
| `errors.deadletterqueue.topic.name` | blank (no DLQ) | DLQ (2.8) | `GC:123-125` |
| `errors.deadletterqueue.copy.record.enable` | - | DLQ content | `GC:127-129` |
| `share.session.timeout.ms`, `share.heartbeat.interval.ms`, `share.assignment.interval.ms` | `group.share.*` | membership only, not fetch | `GC:63-65`, `GC:94`, `GC:359-367` |

- Group values for lock duration, delivery limit and record locks are validated against the broker min/max on alter (`GC:574-591`) and clamped to them when read (`GC:842-862`).
- SharePartition reads them through `ShareGroupConfigProvider`: the group value if set, else the broker default (`extra: .../ShareGroupConfigProvider.java:44-115`).
- Lock duration is read whenever a timer is scheduled. Delivery limit and record locks are read on each use (`SP:2940`, `SP:3537-3555`). Changes therefore apply immediately to new acquisitions.
- `share.version` feature: `>= 1` enables share groups (`KA:4343-4345`); `2` also enables DLQ support (`server-common/.../ShareVersion.java:71-77`).

## 8. Notes for Camus

- Kafka's sessions are broker-local and tied to the TCP connection, not to group membership. Camus keeps session state on the shard leader the same way; nothing needs replicating.
  - An epoch-0 request resets the session without releasing records. Only epoch -1 and connection close release.
- One fetch at a time per share-partition (the fetch lock). Kafka serializes acquisition per partition and returns nothing for a partition whose lock is busy. Camus can serialize on the shard leader.
- Ack durability in Kafka = the share-coordinator write. Camus's WAL-majority-fsync ack entry is the equivalent (ADR 0026). What must be replayed:
  - ACKNOWLEDGED/ARCHIVED ranges and the SPSO.
  - Ideally AVAILABLE-with-count from release/timeout too. Kafka persists those, so the delivery count survives failover.
  - If Camus does not log releases and timeouts, record that as a difference: after failover, a released record restarts at its last persisted count (0 if never written), so across failovers it may be delivered more times than the limit.
- ADR 0026 says a failover "increments their delivery count". In Kafka 4.4.0 it does not: an acquisition is never persisted (6.3). Kafka keeps the last persisted count and the next acquire adds 1.
- RecordState ids: ARCHIVED = 4, ARCHIVING = 3. This matters only if Camus ever exposes persisted state ids, e.g. in ReadShareGroupStateSummary-like admin output.
- `DescribeShareGroupOffsets` reads the SPSO and `deliveryCompleteCount` (used for lag), which Kafka persists on every write (`SP:2876`). Camus needs both in its committed share state.

