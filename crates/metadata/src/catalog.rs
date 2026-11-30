//! Topic and extent records stored in the metadata key/value map.
//!
//! The Raft log stores the command. These helpers turn that command into
//! puts and deletes the state machine applies in one transaction. A publish
//! whose first offset is not the partition's `next_offset` is rejected, so
//! a sealed object cannot open a gap.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// A topic row.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Topic {
    /// Kafka topic name.
    pub name: String,
    /// Topic id, a UUID string.
    pub id: String,
    /// Partition count.
    pub partitions: i32,
    /// `r2` or `wal`.
    pub durability: String,
    /// Epoch written into record batches. Starts at 0.
    pub leader_epoch: i32,
    /// `retention.ms`. Kafka's 7 days. `-1` keeps data by time.
    #[serde(default = "default_retention_ms")]
    pub retention_ms: i64,
    /// `retention.bytes`. `-1` is no byte limit, matching Kafka.
    #[serde(default = "default_retention_bytes")]
    pub retention_bytes: i64,
    /// `cleanup.policy`. `delete`, `compact`, or `delete,compact`.
    #[serde(default = "default_cleanup")]
    pub cleanup_policy: String,
    /// Configs set on this topic, by name, in stored form. A name that is
    /// absent uses its default. The typed fields above mirror their entries.
    #[serde(default)]
    pub overrides: BTreeMap<String, String>,
    /// The source this topic mirrors, if it is a mirror (ADR 0018). A mirror
    /// is read-only to clients.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mirror_of: Option<crate::mirror::MirrorOf>,
    /// Where a promoted mirror stopped copying (ADR 0018). It is writable,
    /// and its batches below these offsets carry the source's epochs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promoted: Option<crate::mirror::Promoted>,
}

impl Topic {
    /// A topic with every config at its default.
    pub fn new(name: &str, id: &str, partitions: i32, durability: &str) -> Self {
        Self {
            name: name.to_string(),
            id: id.to_string(),
            partitions,
            durability: durability.to_string(),
            leader_epoch: 0,
            retention_ms: default_retention_ms(),
            retention_bytes: default_retention_bytes(),
            cleanup_policy: default_cleanup(),
            overrides: BTreeMap::new(),
            mirror_of: None,
            promoted: None,
        }
    }

    /// The value of a config, set or default. Unknown names are empty.
    pub fn config(&self, name: &str) -> String {
        match name {
            "cleanup.policy" => return self.cleanup_policy.clone(),
            "retention.ms" => return self.retention_ms.to_string(),
            "retention.bytes" => return self.retention_bytes.to_string(),
            "durability.mode" => return self.durability.clone(),
            _ => {}
        }
        if let Some(value) = self.overrides.get(name) {
            return value.clone();
        }
        crate::config::spec(name)
            .map(|spec| spec.default.to_string())
            .unwrap_or_default()
    }

    /// A numeric config, set or default.
    pub fn config_i64(&self, name: &str) -> i64 {
        self.config(name).parse().unwrap_or_default()
    }

    /// The config was set on this topic rather than left at its default.
    pub fn is_set(&self, name: &str) -> bool {
        self.overrides.contains_key(name)
    }

    /// Set a checked value, or return to the default with `None`.
    pub(crate) fn set_config(&mut self, name: &str, value: Option<String>) {
        let default = || {
            crate::config::spec(name)
                .map(|spec| spec.default.to_string())
                .unwrap_or_default()
        };
        let effective = value.clone().unwrap_or_else(default);
        match name {
            "cleanup.policy" => self.cleanup_policy = effective,
            "retention.ms" => self.retention_ms = effective.parse().unwrap_or_default(),
            "retention.bytes" => self.retention_bytes = effective.parse().unwrap_or_default(),
            "durability.mode" => self.durability = effective,
            _ => {}
        }
        match value {
            Some(value) => {
                self.overrides.insert(name.to_string(), value);
            }
            None => {
                self.overrides.remove(name);
            }
        }
    }
}

fn no_epoch() -> i32 {
    -1
}

/// Where a leader epoch's records begin in a partition.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct EpochStart {
    /// Leader epoch.
    pub epoch: i32,
    /// First offset written in it.
    pub start: i64,
}

fn default_retention_ms() -> i64 {
    604_800_000
}

fn default_retention_bytes() -> i64 {
    -1
}

fn default_cleanup() -> String {
    "delete".into()
}

/// One sealed object range for a partition.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Extent {
    /// Inclusive base offset.
    pub start: i64,
    /// Exclusive end offset.
    pub end: i64,
    /// Object key in the bucket.
    pub key: String,
    /// Byte offset of the batches inside the object.
    pub file_offset: u64,
    /// Byte length of the batches.
    pub length: u32,
    /// First batch timestamp in the range.
    pub base_timestamp: i64,
    /// Last batch timestamp in the range.
    pub max_timestamp: i64,
    /// The lowest and highest clock stamp of the batches in the range (ADR
    /// 0018, phase 3), when every batch was stamped. Absent on extents
    /// written before stamps, or with an unstamped batch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stamps: Option<StampRange>,
}

/// The lowest and highest clock stamp in an extent.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct StampRange {
    /// Lowest stamp.
    pub min: i64,
    /// Highest stamp.
    pub max: i64,
}

impl StampRange {
    /// The range covering every one of `ranges`, or `None` if any is `None`
    /// or there are none: one unstamped batch makes the whole range unknown.
    pub fn covering(ranges: impl IntoIterator<Item = Option<StampRange>>) -> Option<StampRange> {
        let mut covered: Option<StampRange> = None;
        for range in ranges {
            let range = range?;
            covered = Some(match covered {
                Some(so_far) => StampRange {
                    min: so_far.min.min(range.min),
                    max: so_far.max.max(range.max),
                },
                None => range,
            });
        }
        covered
    }
}

/// Set the stamps of one published extent.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExtentStamp {
    /// Topic name.
    pub topic: String,
    /// Partition.
    pub partition: i32,
    /// The extent's exclusive end offset, which keys it.
    pub end: i64,
    /// The object the extent must point at. A stamp for an extent that has
    /// since been replaced, or never committed, changes nothing.
    pub object_key: String,
    /// The extent's stamps.
    pub stamps: StampRange,
}

/// Per-partition offset state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Partition {
    /// Next offset to assign. Also the high watermark.
    pub next_offset: i64,
    /// Earliest offset still present.
    pub log_start: i64,
    /// Epoch copied into batches.
    pub leader_epoch: i32,
    /// Sealed ranges, in offset order, as rows written before extents had
    /// keys of their own stored them. A command that changes the partition's
    /// extents moves these to [`extent_key`]s first, so a row has either
    /// these or keys, never both. Read extents with [`extents_after`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extents: Vec<Extent>,
    /// Transactional ranges that committed. `read_committed` shows these.
    #[serde(default)]
    pub txn_committed: Vec<Span>,
    /// Transactional ranges that aborted or were fenced. Hidden from
    /// `read_committed`.
    #[serde(default)]
    pub txn_aborted: Vec<Span>,
    /// Leader epochs in order, each with the first offset sealed in it.
    /// `OffsetForLeaderEpoch` answers from this.
    #[serde(default)]
    pub epochs: Vec<EpochStart>,
    /// WAL shard the partition lives on, chosen at creation (ADR 0014).
    /// Rows written before shards had ids are on shard 0.
    #[serde(default)]
    pub shard: u32,
    /// The commit stamp of committed spans that have one (ADR 0018, phase
    /// 3), kept beside them so a span's equality does not change. At most
    /// one per span in `txn_committed`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commit_stamps: Vec<CommitStamp>,
}

impl Partition {
    /// The commit stamp of the committed span `span`, if it has one.
    pub fn commit_stamp(&self, span: &Span) -> Option<i64> {
        self.commit_stamps
            .iter()
            .find(|stamp| stamp.start == span.start && stamp.producer_id == span.producer_id)
            .map(|stamp| stamp.stamp)
    }
}

/// When a committed span's transaction committed, by the committing
/// broker's clock: `latest` as it proposed the commit.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CommitStamp {
    /// The span's start.
    pub start: i64,
    /// The span's producer.
    pub producer_id: Option<i64>,
    /// Unix microseconds.
    pub stamp: i64,
}

/// Set the commit stamp of one committed span (ADR 0018, phase 3). Every
/// field is always written, as the log is postcard.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SpanStamp {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// The span's start.
    pub start: i64,
    /// The span's producer.
    pub producer_id: Option<i64>,
    /// Unix microseconds.
    pub stamp: i64,
}

/// Give committed spans their commit stamps. A stamp for a span that is
/// not committed, or that has one, changes nothing, so it can ride after
/// the commit or copy that writes the span, in the same entry.
pub fn stamp_spans(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    stamps: &[SpanStamp],
) -> Result<Outcome, String> {
    let mut rows: BTreeMap<String, Partition> = BTreeMap::new();
    for stamp in stamps {
        let Some(raw) = get(&topic_key(&stamp.topic))? else {
            continue;
        };
        let topic = parse_topic(&raw)?;
        let key = part_key(&topic.id, stamp.partition);
        if !rows.contains_key(&key) {
            let Some(raw) = get(&key)? else {
                continue;
            };
            rows.insert(key.clone(), parse_partition(&raw)?);
        }
        let Some(state) = rows.get_mut(&key) else {
            continue;
        };
        let span = state
            .txn_committed
            .iter()
            .find(|span| span.start == stamp.start && span.producer_id == stamp.producer_id);
        let Some(span) = span.cloned() else {
            continue;
        };
        if state.commit_stamp(&span).is_none() {
            state.commit_stamps.push(CommitStamp {
                start: span.start,
                producer_id: span.producer_id,
                stamp: stamp.stamp,
            });
        }
    }
    let mut put = Vec::new();
    for (key, state) in rows {
        put.push((
            key,
            serde_json::to_string(&state).map_err(|err| err.to_string())?,
        ));
    }
    Ok(Outcome::Change {
        put,
        del: Vec::new(),
        value: None,
    })
}

/// An offset range, inclusive start, exclusive end.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Span {
    /// Inclusive.
    pub start: i64,
    /// Exclusive.
    pub end: i64,
    /// Producer this span belongs to. Absent on spans stored before ADR 0015,
    /// which match any producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_id: Option<i64>,
}

impl Span {
    /// `offset` falls in this span, and `producer_id` is the span's producer
    /// when the span names one.
    pub fn covers(&self, offset: i64, producer_id: i64) -> bool {
        self.start <= offset
            && offset < self.end
            && self.producer_id.is_none_or(|id| id == producer_id)
    }
}

/// One partition slice inside a publish command.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PublishPart {
    /// Leader epoch the part's batches were sealed with, or `-1`.
    #[serde(default = "no_epoch")]
    pub epoch: i32,
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Inclusive base offset the leader assigned.
    pub start: i64,
    /// Exclusive end.
    pub end: i64,
    /// Object key.
    pub object_key: String,
    /// Byte offset of this slice in the object.
    pub file_offset: u64,
    /// Byte length.
    pub length: u32,
    /// First timestamp.
    pub base_timestamp: i64,
    /// Last timestamp.
    pub max_timestamp: i64,
}

/// Mutations, or a Kafka error code and no mutations.
#[derive(Debug)]
pub enum Outcome {
    /// Apply these puts, then these deletes.
    Change {
        /// Keys to insert.
        put: Vec<(String, String)>,
        /// Keys to remove.
        del: Vec<String>,
        /// Extra result for the proposer, such as per-partition codes.
        value: Option<String>,
    },
    /// Do not change the map. `0` is not used here.
    Reject(i16),
}

const TOPICS: &str = "topics";

fn topic_key(name: &str) -> String {
    format!("topic/{name}")
}

pub(crate) fn id_key(id: &str) -> String {
    format!("id/{id}")
}

fn part_key(id: &str, partition: i32) -> String {
    format!("part/{id}/{partition}")
}

/// Reads up to `limit` keys in `[from, to)`, in key order. Apply functions
/// get this alongside the point read.
pub type Scan<'a> = &'a dyn Fn(&str, &str, usize) -> Result<Vec<(String, String)>, String>;

/// Key of the extent of `partition` that ends at `end`. One key per extent,
/// so the partition row stays a fixed size however much is sealed. Offsets
/// are zero-padded, so key order is offset order and the extents ending after
/// an offset are one range read.
pub fn extent_key(id: &str, partition: i32, end: i64) -> String {
    format!("ext/{id}/{partition:010}/{end:020}")
}

/// Key range of `partition`'s extents that end after `after`.
pub fn extent_range(id: &str, partition: i32, after: i64) -> (String, String) {
    (
        extent_key(id, partition, after.saturating_add(1).max(0)),
        // `0` sorts right after `/`, so this bounds the partition's keys.
        format!("ext/{id}/{partition:010}0"),
    )
}

/// Key prefix of every extent of the topic with this id.
pub fn topic_extent_prefix(id: &str) -> String {
    format!("ext/{id}/")
}

/// Up to `limit` extents of `partition` that end after `after`, in offset
/// order, from the row if it predates extent keys and from keys otherwise.
pub fn extents_after(
    scan: Scan,
    id: &str,
    partition: i32,
    state: &Partition,
    after: i64,
    limit: usize,
) -> Result<Vec<Extent>, String> {
    if !state.extents.is_empty() {
        return Ok(state
            .extents
            .iter()
            .filter(|extent| extent.end > after)
            .take(limit)
            .cloned()
            .collect());
    }
    let (from, to) = extent_range(id, partition, after);
    scan(&from, &to, limit)?
        .into_iter()
        .map(|(_, raw)| serde_json::from_str(&raw).map_err(|err| err.to_string()))
        .collect()
}

/// Drop transaction spans that end at or before the log start: no batch
/// they could match is readable any more, and a `read_committed` fetch scans
/// these lists for every transactional batch.
pub(crate) fn prune_spans(state: &mut Partition) {
    let log_start = state.log_start;
    state.txn_committed.retain(|span| span.end > log_start);
    state.txn_aborted.retain(|span| span.end > log_start);
    prune_commit_stamps(state);
}

/// Drop commit stamps whose committed span is gone.
pub(crate) fn prune_commit_stamps(state: &mut Partition) {
    if state.commit_stamps.is_empty() {
        return;
    }
    let committed: std::collections::BTreeSet<(i64, Option<i64>)> = state
        .txn_committed
        .iter()
        .map(|span| (span.start, span.producer_id))
        .collect();
    state
        .commit_stamps
        .retain(|stamp| committed.contains(&(stamp.start, stamp.producer_id)));
}

/// Move a row's legacy extents to keys of their own, keeping only those that
/// end after the log start.
pub(crate) fn migrate_extents(
    id: &str,
    partition: i32,
    state: &mut Partition,
    put: &mut Vec<(String, String)>,
) -> Result<(), String> {
    for extent in std::mem::take(&mut state.extents) {
        if extent.end > state.log_start {
            put.push(extent_put(id, partition, &extent)?);
        }
    }
    Ok(())
}

pub(crate) fn extent_put(
    id: &str,
    partition: i32,
    extent: &Extent,
) -> Result<(String, String), String> {
    Ok((
        extent_key(id, partition, extent.end),
        serde_json::to_string(extent).map_err(|err| err.to_string())?,
    ))
}

/// Keys of `partition`'s extents that end at or before `through`.
pub(crate) fn extent_keys_through(
    scan: Scan,
    id: &str,
    partition: i32,
    through: i64,
) -> Result<Vec<String>, String> {
    if through < 0 {
        return Ok(Vec::new());
    }
    let from = extent_key(id, partition, 0);
    let to = extent_key(id, partition, through + 1);
    Ok(scan(&from, &to, usize::MAX)?
        .into_iter()
        .map(|(key, _)| key)
        .collect())
}

/// Every topic name, in creation order.
pub(crate) fn topic_names(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
) -> Result<Vec<String>, String> {
    names(get(TOPICS)?)
}

fn names(raw: Option<String>) -> Result<Vec<String>, String> {
    match raw {
        None => Ok(Vec::new()),
        Some(text) => serde_json::from_str(&text).map_err(|err| err.to_string()),
    }
}

/// Metadata key of the WAL shard layout: `{"count": N}`. Absent means one
/// shard, as every cluster created before ADR 0014 has.
pub const SHARDS: &str = "wal/shards";

/// Metadata key of a stamp frontier (ADR 0018, phase 3): WAL shard
/// `shard`'s, or the `r2` buffer's for `None`. The value is Unix
/// microseconds in decimal. Every batch that source stamped below it is in
/// a published extent, so a snapshot holding the key holds those extents.
pub fn frontier_key(shard: Option<u32>) -> String {
    match shard {
        Some(shard) => format!("frontier/wal/{shard}"),
        None => "frontier/r2".into(),
    }
}

/// Metadata key of the next shard to place a partition on.
const NEXT_SHARD: &str = "wal/next-shard";

/// Places new partitions on WAL shards round-robin across the whole cluster,
/// so topics with few partitions still spread over every shard (ADR 0014).
pub(crate) struct Placer {
    count: u64,
    next: u64,
    used: bool,
}

impl Placer {
    pub(crate) fn load(
        get: &dyn Fn(&str) -> Result<Option<String>, String>,
    ) -> Result<Self, String> {
        let count = match get(SHARDS)? {
            Some(raw) => serde_json::from_str::<serde_json::Value>(&raw)
                .map_err(|err| err.to_string())?["count"]
                .as_u64()
                .unwrap_or(1)
                .max(1),
            None => 1,
        };
        let next = match get(NEXT_SHARD)? {
            Some(raw) => raw
                .parse()
                .map_err(|err: std::num::ParseIntError| err.to_string())?,
            None => 0,
        };
        Ok(Self {
            count,
            next,
            used: false,
        })
    }

    /// The shard for the next new partition.
    pub(crate) fn next(&mut self) -> u32 {
        if self.count == 1 {
            return 0;
        }
        let shard = self.next % self.count;
        self.next += 1;
        self.used = true;
        u32::try_from(shard).unwrap_or(0)
    }

    /// The counter to store, when any partition was placed on several shards.
    pub(crate) fn put(&self) -> Option<(String, String)> {
        self.used
            .then(|| (NEXT_SHARD.to_string(), self.next.to_string()))
    }
}

/// Create a topic. `partitions` must be at least 1. `durability` is `r2` or `wal`.
/// `id` is chosen by the proposer and carried in the command, so every
/// replica stores the same one. `configs` are checked here as well as by the
/// proposer, so every replica decides the same way.
pub fn create_topic(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    name: &str,
    id: &str,
    partitions: i32,
    durability: &str,
    configs: &[(String, Option<String>)],
) -> Result<Outcome, String> {
    create_topic_as(get, name, id, partitions, durability, configs, None)
}

/// [`create_topic`], with `mirror_of` set on the new topic.
pub(crate) fn create_topic_as(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    name: &str,
    id: &str,
    partitions: i32,
    durability: &str,
    configs: &[(String, Option<String>)],
    mirror_of: Option<crate::mirror::MirrorOf>,
) -> Result<Outcome, String> {
    if id.is_empty() {
        return Ok(Outcome::Reject(42));
    }
    if name.is_empty() || partitions < 1 || (durability != "r2" && durability != "wal") {
        return Ok(Outcome::Reject(40));
    }
    if get(&topic_key(name))?.is_some() {
        return Ok(Outcome::Reject(36));
    }
    let id = id.to_string();
    let mut topic = Topic::new(name, &id, partitions, durability);
    topic.mirror_of = mirror_of;
    for (config, value) in configs {
        if config == "durability.mode" {
            continue;
        }
        let edited = crate::config::edit(
            &mut topic,
            config,
            crate::config::Op::Set,
            value.as_deref(),
            true,
        );
        if let Err(rejected) = edited {
            return Ok(Outcome::Reject(rejected.code));
        }
    }
    if configs
        .iter()
        .any(|(config, _)| config == "durability.mode")
    {
        topic
            .overrides
            .insert("durability.mode".into(), durability.to_string());
    }
    let mut put = vec![
        (
            topic_key(name),
            serde_json::to_string(&topic).map_err(|err| err.to_string())?,
        ),
        (id_key(&id), name.to_string()),
    ];
    let mut placer = Placer::load(get)?;
    for partition in 0..partitions {
        let state = Partition {
            next_offset: 0,
            log_start: 0,
            leader_epoch: 0,
            extents: Vec::new(),
            txn_committed: Vec::new(),
            txn_aborted: Vec::new(),
            epochs: Vec::new(),
            shard: placer.next(),
            commit_stamps: Vec::new(),
        };
        put.push((
            part_key(&id, partition),
            serde_json::to_string(&state).map_err(|err| err.to_string())?,
        ));
    }
    put.extend(placer.put());
    let mut list = names(get(TOPICS)?)?;
    list.push(name.to_string());
    put.push((
        TOPICS.to_string(),
        serde_json::to_string(&list).map_err(|err| err.to_string())?,
    ));
    Ok(Outcome::Change {
        put,
        del: Vec::new(),
        value: None,
    })
}

/// Delete a topic by name. Missing names reject with unknown-topic (3).
pub fn delete_topic(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    scan: Scan,
    name: &str,
) -> Result<Outcome, String> {
    let Some(raw) = get(&topic_key(name))? else {
        return Ok(Outcome::Reject(3));
    };
    let topic: Topic = serde_json::from_str(&raw).map_err(|err| err.to_string())?;
    let mut del = vec![topic_key(name), id_key(&topic.id)];
    for partition in 0..topic.partitions {
        del.push(part_key(&topic.id, partition));
    }
    let prefix = topic_extent_prefix(&topic.id);
    // `0` sorts right after `/`, so this bounds the topic's keys.
    let end = format!("{}0", prefix.trim_end_matches('/'));
    del.extend(
        scan(&prefix, &end, usize::MAX)?
            .into_iter()
            .map(|(key, _)| key),
    );
    let list: Vec<String> = names(get(TOPICS)?)?
        .into_iter()
        .filter(|item| item != name)
        .collect();
    let put = vec![(
        TOPICS.to_string(),
        serde_json::to_string(&list).map_err(|err| err.to_string())?,
    )];
    Ok(Outcome::Change {
        put,
        del,
        value: None,
    })
}

/// Publish extents. Each part must begin at that partition's next offset.
/// `notes` are the producer sequences inside those extents.
pub fn publish(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    parts: &[PublishPart],
    notes: &[crate::ProducerNote],
) -> Result<Outcome, String> {
    publish_into(get, parts, notes, None)
}

/// Publish batches a mirror copier copied from its source (ADR 0018). Every
/// part's topic must be a mirror. A part may start past the partition's
/// next offset only while the partition holds nothing (`log_start` equals
/// `next_offset`): a new mirror begins at the source's log start, and the
/// offsets below it read as deleted, not as a gap. `committed` and
/// `aborted` are the source's transaction spans over the copied offsets;
/// each partition a part names gains those it does not already hold, so
/// `read_committed` on the mirror reads as on the source.
pub fn publish_mirror(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    parts: &[PublishPart],
    committed: &[Span],
    aborted: &[Span],
) -> Result<Outcome, String> {
    publish_into(get, parts, &[], Some((committed, aborted)))
}

fn publish_into(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    parts: &[PublishPart],
    notes: &[crate::ProducerNote],
    copied: Option<(&[Span], &[Span])>,
) -> Result<Outcome, String> {
    let mirror = copied.is_some();
    let mut pending: BTreeMap<(String, i32), Partition> = BTreeMap::new();
    let mut ids: BTreeMap<String, String> = BTreeMap::new();
    let mut put = Vec::new();
    for part in parts {
        if part.end < part.start {
            return Ok(Outcome::Reject(42));
        }
        let topic = match get(&topic_key(&part.topic))? {
            Some(raw) => serde_json::from_str::<Topic>(&raw).map_err(|err| err.to_string())?,
            None => return Ok(Outcome::Reject(3)),
        };
        // A mirror takes no client data, whatever a stale broker believed
        // when it accepted the batch. Unknown-topic is what a deleted topic
        // gets, so the uploader handles it the same way (ADR 0018). Only
        // the copier publishes into a mirror, and only into a mirror.
        if topic.mirror_of.is_some() != mirror {
            return Ok(Outcome::Reject(3));
        }
        if part.partition < 0 || part.partition >= topic.partitions {
            return Ok(Outcome::Reject(3));
        }
        ids.insert(part.topic.clone(), topic.id.clone());
        let key = (part.topic.clone(), part.partition);
        if !pending.contains_key(&key) {
            let raw = get(&part_key(&topic.id, part.partition))?
                .ok_or_else(|| "missing partition".to_string())?;
            let mut state: Partition = serde_json::from_str(&raw).map_err(|err| err.to_string())?;
            migrate_extents(&topic.id, part.partition, &mut state, &mut put)?;
            if let Some((committed, aborted)) = copied {
                for span in committed {
                    if !state.txn_committed.contains(span) {
                        state.txn_committed.push(span.clone());
                    }
                }
                for span in aborted {
                    if !state.txn_aborted.contains(span) {
                        state.txn_aborted.push(span.clone());
                    }
                }
            }
            pending.insert(key.clone(), state);
        }
        let Some(state) = pending.get_mut(&key) else {
            return Err("partition state was not loaded".into());
        };
        if mirror && part.start > state.next_offset && state.log_start == state.next_offset {
            state.log_start = part.start;
            state.next_offset = part.start;
            // A span copied before a reset can reach below the new start.
            prune_spans(state);
        }
        if part.start != state.next_offset {
            return Ok(Outcome::Reject(1));
        }
        // `DeleteRecords` may have moved the log start past records that were
        // still in the WAL. Their extent is not kept; the sweep removes the
        // object once nothing else points into it.
        // A copied part with no bytes covers offsets a source compaction
        // dropped: it moves the next offset and stores no extent.
        let holds_bytes = !(mirror && part.length == 0);
        if part.end > state.log_start && holds_bytes {
            let extent = Extent {
                start: part.start,
                end: part.end,
                key: part.object_key.clone(),
                file_offset: part.file_offset,
                length: part.length,
                base_timestamp: part.base_timestamp,
                max_timestamp: part.max_timestamp,
                stamps: None,
            };
            put.push(extent_put(&topic.id, part.partition, &extent)?);
        }
        state.next_offset = part.end;
        if part.epoch >= 0
            && state
                .epochs
                .last()
                .is_none_or(|last| part.epoch > last.epoch)
        {
            state.epochs.push(EpochStart {
                epoch: part.epoch,
                start: part.start,
            });
        }
    }
    for ((topic, partition), state) in pending {
        let id = ids.get(&topic).expect("topic id");
        put.push((
            part_key(id, partition),
            serde_json::to_string(&state).map_err(|err| err.to_string())?,
        ));
    }
    let sequences = crate::producers::apply_notes(get, parts, notes)?;
    match sequences {
        Outcome::Reject(code) => Ok(Outcome::Reject(code)),
        Outcome::Change {
            put: extra, del, ..
        } => {
            put.extend(extra);
            Ok(Outcome::Change {
                put,
                del,
                value: None,
            })
        }
    }
}

/// Set the stamps of published extents (ADR 0018, phase 3). Each one names
/// the extent by its end and the object it must point at, so a stamp that
/// rides behind a rejected publish, or arrives after a compaction replaced
/// the extent, changes nothing.
pub fn stamp_extents(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    stamps: &[ExtentStamp],
) -> Result<Outcome, String> {
    let mut put: Vec<(String, String)> = Vec::new();
    for stamp in stamps {
        let Some(raw) = get(&topic_key(&stamp.topic))? else {
            continue;
        };
        let topic = parse_topic(&raw)?;
        let key = extent_key(&topic.id, stamp.partition, stamp.end);
        // An extent stamped earlier in this same command.
        let earlier = put
            .iter()
            .rev()
            .find(|(at, _)| *at == key)
            .map(|(_, raw)| raw.clone());
        let Some(raw) = earlier.or(get(&key)?) else {
            continue;
        };
        let mut extent: Extent = serde_json::from_str(&raw).map_err(|err| err.to_string())?;
        if extent.key != stamp.object_key {
            continue;
        }
        extent.stamps = Some(stamp.stamps);
        put.push((
            key,
            serde_json::to_string(&extent).map_err(|err| err.to_string())?,
        ));
    }
    Ok(Outcome::Change {
        put,
        del: Vec::new(),
        value: None,
    })
}

/// Replace one sealed range with one extent.
/// `covered_start` is the first offset of that range. `None` means the
/// prefix ending at `covered_end`, which is what commands written before
/// windows stored. `next_offset` stays put, so surviving records keep the
/// offsets they had.
pub fn compact_replace(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    scan: Scan,
    topic: &str,
    partition: i32,
    covered_start: Option<i64>,
    covered_end: i64,
    object_key: &str,
    file_offset: u64,
    length: u32,
    base_timestamp: i64,
    max_timestamp: i64,
) -> Result<Outcome, String> {
    let Some(raw) = get(&topic_key(topic))? else {
        return Ok(Outcome::Reject(3));
    };
    let stored: Topic = serde_json::from_str(&raw).map_err(|err| err.to_string())?;
    if partition < 0 || partition >= stored.partitions {
        return Ok(Outcome::Reject(3));
    }
    let raw =
        get(&part_key(&stored.id, partition))?.ok_or_else(|| "missing partition".to_string())?;
    let mut state: Partition = serde_json::from_str(&raw).map_err(|err| err.to_string())?;
    let legacy = !state.extents.is_empty();
    let all = extents_after(scan, &stored.id, partition, &state, i64::MIN, usize::MAX)?;
    let range: Vec<_> = match covered_start {
        None => all
            .iter()
            .take_while(|extent| extent.end <= covered_end)
            .collect(),
        Some(start) => all
            .iter()
            .filter(|extent| extent.start >= start && extent.end <= covered_end)
            .collect(),
    };
    if range.is_empty() || range.last().is_none_or(|extent| extent.end != covered_end) {
        return Ok(Outcome::Reject(1));
    }
    if let Some(start) = covered_start {
        if range[0].start != start {
            return Ok(Outcome::Reject(1));
        }
        for pair in range.windows(2) {
            if pair[1].start != pair[0].end {
                return Ok(Outcome::Reject(1));
            }
        }
    }
    // A compaction merges batches, so their own stamps are gone; the
    // replacement keeps the range they covered, when all were stamped.
    let replacement = Extent {
        start: range[0].start,
        end: covered_end,
        key: object_key.to_string(),
        file_offset,
        length,
        base_timestamp,
        max_timestamp,
        stamps: StampRange::covering(range.iter().map(|extent| extent.stamps)),
    };
    let mut put = Vec::new();
    let mut del = Vec::new();
    let window_start = range[0].start;
    if legacy {
        // Write the extents the compaction keeps; the row drops its list.
        for extent in &all {
            if extent.end <= window_start || extent.start >= covered_end {
                put.push(extent_put(&stored.id, partition, extent)?);
            }
        }
        state.extents.clear();
        put.push((
            part_key(&stored.id, partition),
            serde_json::to_string(&state).map_err(|err| err.to_string())?,
        ));
    } else {
        // The replacement ends where the last replaced extent did, so it takes
        // that key; the others in the window go. Extents outside the window
        // stay.
        del.extend(
            range
                .iter()
                .filter(|extent| extent.end != covered_end)
                .map(|extent| extent_key(&stored.id, partition, extent.end)),
        );
    }
    put.push(extent_put(&stored.id, partition, &replacement)?);
    Ok(Outcome::Change {
        put,
        del,
        value: None,
    })
}

/// Decode a topic row.
pub fn parse_topic(raw: &str) -> Result<Topic, String> {
    serde_json::from_str(raw).map_err(|err| err.to_string())
}

/// Decode a partition row.
pub fn parse_partition(raw: &str) -> Result<Partition, String> {
    serde_json::from_str(raw).map_err(|err| err.to_string())
}

/// Key for a topic name.
pub fn topic_storage_key(name: &str) -> String {
    topic_key(name)
}

/// Key for one partition.
pub fn partition_storage_key(id: &str, partition: i32) -> String {
    part_key(id, partition)
}

/// Key whose value is the JSON list of topic names.
pub fn topic_index_key() -> &'static str {
    TOPICS
}

/// [`Scan`] over a test's map.
#[cfg(test)]
pub(crate) fn scan_map(
    map: &std::collections::HashMap<String, String>,
    from: &str,
    to: &str,
    limit: usize,
) -> Result<Vec<(String, String)>, String> {
    let mut rows: Vec<(String, String)> = map
        .iter()
        .filter(|(key, _)| key.as_str() >= from && key.as_str() < to)
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    rows.sort();
    rows.truncate(limit);
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn a_span_takes_one_commit_stamp_and_others_change_nothing() -> Result<(), String> {
        let mut map: HashMap<String, String> = HashMap::new();
        let topic = Topic::new("events", "events-id", 1, "wal");
        map.insert(
            topic_key("events"),
            serde_json::to_string(&topic).map_err(|e| e.to_string())?,
        );
        let mut state = Partition {
            next_offset: 10,
            log_start: 0,
            leader_epoch: 0,
            extents: Vec::new(),
            txn_committed: vec![Span {
                start: 2,
                end: 4,
                producer_id: Some(7),
            }],
            txn_aborted: vec![Span {
                start: 5,
                end: 6,
                producer_id: Some(8),
            }],
            epochs: Vec::new(),
            shard: 0,
            commit_stamps: Vec::new(),
        };
        map.insert(
            part_key("events-id", 0),
            serde_json::to_string(&state).map_err(|e| e.to_string())?,
        );
        let stamp = |start, producer, at| SpanStamp {
            topic: "events".into(),
            partition: 0,
            start,
            producer_id: Some(producer),
            stamp: at,
        };
        let apply = |map: &mut HashMap<String, String>, stamps: &[SpanStamp]| {
            let snapshot = map.clone();
            let get = |key: &str| Ok(snapshot.get(key).cloned());
            if let Outcome::Change { put, .. } = stamp_spans(&get, stamps)? {
                map.extend(put);
            }
            let raw = map.get(&part_key("events-id", 0)).ok_or("no row")?;
            parse_partition(raw)
        };
        // An aborted span and a span that is not there take no stamp.
        state = apply(
            &mut map,
            &[stamp(2, 7, 500), stamp(5, 8, 600), stamp(9, 7, 700)],
        )?;
        assert_eq!(
            state.commit_stamps,
            vec![CommitStamp {
                start: 2,
                producer_id: Some(7),
                stamp: 500,
            }]
        );
        // A second stamp for the same span keeps the first.
        state = apply(&mut map, &[stamp(2, 7, 900)])?;
        assert_eq!(state.commit_stamp(&state.txn_committed[0]), Some(500));
        // Pruned with its span.
        state.log_start = 5;
        prune_spans(&mut state);
        assert!(state.commit_stamps.is_empty());
        Ok(())
    }

    #[test]
    fn publish_rejects_a_gap() {
        let mut map = HashMap::new();
        let put = {
            let get = |key: &str| Ok(map.get(key).cloned());
            let Outcome::Change { put, .. } = create_topic(
                &get,
                "events",
                &uuid::Uuid::new_v4().to_string(),
                1,
                "r2",
                &[],
            )
            .unwrap() else {
                panic!("create");
            };
            put
        };
        for (key, value) in put {
            map.insert(key, value);
        }
        let get = |key: &str| Ok(map.get(key).cloned());
        let part = PublishPart {
            epoch: -1,
            topic: "events".into(),
            partition: 0,
            start: 1,
            end: 2,
            object_key: "bundle/x.seg".into(),
            file_offset: 0,
            length: 10,
            base_timestamp: 0,
            max_timestamp: 0,
        };
        match publish(&get, &[part], &[]).unwrap() {
            Outcome::Reject(1) => {}
            other => panic!("expected offset rejection, got {other:?}"),
        }
    }

    #[test]
    fn compact_replace_keeps_the_high_watermark() -> Result<(), String> {
        let mut map = HashMap::new();
        let put = {
            let get = |key: &str| Ok(map.get(key).cloned());
            let Outcome::Change { put, .. } =
                create_topic(&get, "events", "topic-1", 1, "r2", &[]).unwrap()
            else {
                panic!("create");
            };
            put
        };
        for (key, value) in put {
            map.insert(key, value);
        }
        let published = {
            let get = |key: &str| Ok(map.get(key).cloned());
            publish(
                &get,
                &[PublishPart {
                    epoch: -1,
                    topic: "events".into(),
                    partition: 0,
                    start: 0,
                    end: 3,
                    object_key: "bundle/old.seg".into(),
                    file_offset: 0,
                    length: 30,
                    base_timestamp: 1,
                    max_timestamp: 3,
                }],
                &[],
            )
            .unwrap()
        };
        let Outcome::Change { put, .. } = published else {
            panic!("publish");
        };
        for (key, value) in put {
            map.insert(key, value);
        }
        let replaced = {
            let get = |key: &str| Ok(map.get(key).cloned());
            let scan = |from: &str, to: &str, limit: usize| scan_map(&map, from, to, limit);
            compact_replace(
                &get,
                &scan,
                "events",
                0,
                None,
                3,
                "bundle/new.seg",
                0,
                12,
                1,
                3,
            )?
        };
        let Outcome::Change { put, del, .. } = replaced else {
            panic!("compact");
        };
        assert!(del.is_empty(), "the replacement takes the replaced key");
        for (key, value) in put {
            map.insert(key, value);
        }
        let state = parse_partition(&map[&partition_storage_key("topic-1", 0)]).unwrap();
        assert_eq!(state.next_offset, 3);
        let scan = |from: &str, to: &str, limit: usize| scan_map(&map, from, to, limit);
        let extents = extents_after(&scan, "topic-1", 0, &state, -1, usize::MAX).unwrap();
        assert_eq!(extents.len(), 1);
        assert_eq!(extents[0].key, "bundle/new.seg");
        assert_eq!(extents[0].end, 3);
        Ok(())
    }

    #[test]
    fn a_later_window_keeps_the_extent_before_it() -> Result<(), String> {
        let mut map = HashMap::new();
        let created = create_topic(
            &|key| Ok(map.get(key).cloned()),
            "events",
            "topic-1",
            1,
            "r2",
            &[],
        )?;
        let Outcome::Change { put, .. } = created else {
            return Err("create".into());
        };
        for (key, value) in put {
            map.insert(key, value);
        }
        let published = publish(
            &|key| Ok(map.get(key).cloned()),
            &[
                PublishPart {
                    epoch: -1,
                    topic: "events".into(),
                    partition: 0,
                    start: 0,
                    end: 2,
                    object_key: "bundle/first.seg".into(),
                    file_offset: 0,
                    length: 10,
                    base_timestamp: 1,
                    max_timestamp: 1,
                },
                PublishPart {
                    epoch: -1,
                    topic: "events".into(),
                    partition: 0,
                    start: 2,
                    end: 4,
                    object_key: "bundle/second.seg".into(),
                    file_offset: 0,
                    length: 10,
                    base_timestamp: 2,
                    max_timestamp: 2,
                },
            ],
            &[],
        )?;
        let Outcome::Change { put, .. } = published else {
            return Err("publish".into());
        };
        for (key, value) in put {
            map.insert(key, value);
        }
        let replaced = compact_replace(
            &|key| Ok(map.get(key).cloned()),
            &|from, to, limit| scan_map(&map, from, to, limit),
            "events",
            0,
            Some(2),
            4,
            "bundle/second-new.seg",
            0,
            8,
            2,
            2,
        )?;
        let Outcome::Change { put, .. } = replaced else {
            return Err("compact".into());
        };
        for (key, value) in put {
            map.insert(key, value);
        }
        let state = parse_partition(map.get(&partition_storage_key("topic-1", 0)).ok_or("row")?)?;
        let extents = extents_after(
            &|from, to, limit| scan_map(&map, from, to, limit),
            "topic-1",
            0,
            &state,
            -1,
            usize::MAX,
        )?;
        if extents.len() != 2 {
            return Err(format!("extents {}", extents.len()));
        }
        if extents[0].key != "bundle/first.seg" || extents[0].end != 2 {
            return Err("first extent changed".into());
        }
        if extents[1].key != "bundle/second-new.seg" || extents[1].start != 2 {
            return Err("second window did not land on its own range".into());
        }
        Ok(())
    }

    #[test]
    fn publish_records_where_each_epoch_starts() {
        let mut map = HashMap::new();
        let get = |key: &str| Ok(map.get(key).cloned());
        let Outcome::Change { put, .. } =
            create_topic(&get, "events", "topic-1", 1, "wal", &[]).unwrap()
        else {
            panic!("create");
        };
        for (key, value) in put {
            map.insert(key, value);
        }
        let part = |start: i64, end: i64, epoch: i32| PublishPart {
            epoch,
            topic: "events".into(),
            partition: 0,
            start,
            end,
            object_key: "bundle/a".into(),
            file_offset: 0,
            length: 1,
            base_timestamp: 0,
            max_timestamp: 0,
        };
        let get = |key: &str| Ok(map.get(key).cloned());
        let Outcome::Change { put, .. } = publish(
            &get,
            &[part(0, 2, 1), part(2, 4, 1), part(4, 6, 3), part(6, 7, -1)],
            &[],
        )
        .unwrap() else {
            panic!("publish");
        };
        let row = put
            .iter()
            .find(|(key, _)| *key == partition_storage_key("topic-1", 0))
            .unwrap();
        let state: Partition = serde_json::from_str(&row.1).unwrap();
        assert_eq!(
            state.epochs,
            vec![
                EpochStart { epoch: 1, start: 0 },
                EpochStart { epoch: 3, start: 4 }
            ]
        );
    }

    #[test]
    fn partitions_are_placed_round_robin_across_topics() {
        let shards_of = |map: &HashMap<String, String>, id: &str, count: i32| -> Vec<u32> {
            (0..count)
                .map(|partition| {
                    parse_partition(&map[&partition_storage_key(id, partition)])
                        .unwrap()
                        .shard
                })
                .collect()
        };
        let create = |map: &mut HashMap<String, String>, name: &str, id: &str, count: i32| {
            let get = |key: &str| Ok(map.get(key).cloned());
            let Outcome::Change { put, .. } =
                create_topic(&get, name, id, count, "wal", &[]).unwrap()
            else {
                panic!("create");
            };
            for (key, value) in put {
                map.insert(key, value);
            }
        };
        let mut single = HashMap::new();
        create(&mut single, "a", "id-a", 3);
        assert_eq!(shards_of(&single, "id-a", 3), vec![0, 0, 0]);
        assert!(!single.contains_key("wal/next-shard"));

        let mut three = HashMap::from([(SHARDS.to_string(), r#"{"count":3}"#.to_string())]);
        create(&mut three, "a", "id-a", 2);
        create(&mut three, "b", "id-b", 2);
        assert_eq!(shards_of(&three, "id-a", 2), vec![0, 1]);
        assert_eq!(shards_of(&three, "id-b", 2), vec![2, 0]);
    }

    fn created(partitions: i32) -> HashMap<String, String> {
        let mut map = HashMap::new();
        let get = |key: &str| Ok(map.get(key).cloned());
        let Outcome::Change { put, .. } =
            create_topic(&get, "events", "topic-1", partitions, "wal", &[]).unwrap()
        else {
            panic!("create");
        };
        for (key, value) in put {
            map.insert(key, value);
        }
        map
    }

    fn sealed(start: i64, end: i64) -> PublishPart {
        PublishPart {
            epoch: -1,
            topic: "events".into(),
            partition: 0,
            start,
            end,
            object_key: format!("bundle/{start}"),
            file_offset: 0,
            length: 1,
            base_timestamp: start,
            max_timestamp: end,
        }
    }

    fn apply(map: &mut HashMap<String, String>, outcome: Outcome) {
        let Outcome::Change { put, del, .. } = outcome else {
            panic!("rejected");
        };
        for (key, value) in put {
            map.insert(key, value);
        }
        for key in del {
            map.remove(&key);
        }
    }

    #[test]
    fn extents_live_in_keys_and_the_row_stays_small() {
        let mut map = created(1);
        let mut row_size = 0;
        for start in 0..50 {
            let get = |key: &str| Ok(map.get(key).cloned());
            let outcome = publish(&get, &[sealed(start, start + 1)], &[]).unwrap();
            apply(&mut map, outcome);
            if start == 10 {
                row_size = map[&partition_storage_key("topic-1", 0)].len();
            }
        }
        let state = parse_partition(&map[&partition_storage_key("topic-1", 0)]).unwrap();
        assert_eq!(state.next_offset, 50);
        assert!(state.extents.is_empty());
        assert_eq!(
            map[&partition_storage_key("topic-1", 0)].len(),
            row_size,
            "the row does not grow with what is sealed"
        );
        let scan = |from: &str, to: &str, limit: usize| scan_map(&map, from, to, limit);
        let page = extents_after(&scan, "topic-1", 0, &state, 9, 3).unwrap();
        let spans: Vec<_> = page
            .iter()
            .map(|extent| (extent.start, extent.end))
            .collect();
        assert_eq!(
            spans,
            vec![(9, 10), (10, 11), (11, 12)],
            "ends after 9, in order"
        );
    }

    #[test]
    fn a_legacy_row_moves_its_extents_to_keys_on_the_next_publish() {
        let mut map = created(1);
        let key = partition_storage_key("topic-1", 0);
        let mut state = parse_partition(&map[&key]).unwrap();
        state.next_offset = 2;
        state.log_start = 1;
        for (start, end) in [(0, 1), (1, 2)] {
            state.extents.push(Extent {
                start,
                end,
                key: format!("bundle/{start}"),
                file_offset: 0,
                length: 1,
                base_timestamp: 0,
                max_timestamp: 0,
                stamps: None,
            });
        }
        map.insert(key.clone(), serde_json::to_string(&state).unwrap());
        let scan = |from: &str, to: &str, limit: usize| scan_map(&map, from, to, limit);
        let read = extents_after(&scan, "topic-1", 0, &state, 1, usize::MAX).unwrap();
        assert_eq!(read.len(), 1, "a legacy row is read from the row");
        assert_eq!(read[0].start, 1);

        let get = |key: &str| Ok(map.get(key).cloned());
        let outcome = publish(&get, &[sealed(2, 3)], &[]).unwrap();
        apply(&mut map, outcome);
        let state = parse_partition(&map[&key]).unwrap();
        assert!(state.extents.is_empty(), "migrated");
        assert!(!map[&key].contains("extents"));
        let scan = |from: &str, to: &str, limit: usize| scan_map(&map, from, to, limit);
        let spans: Vec<_> = extents_after(&scan, "topic-1", 0, &state, -1, usize::MAX)
            .unwrap()
            .iter()
            .map(|extent| (extent.start, extent.end))
            .collect();
        assert_eq!(
            spans,
            vec![(1, 2), (2, 3)],
            "the one below the log start stays out"
        );
    }

    #[test]
    fn deleting_a_topic_deletes_its_extents_and_no_other() {
        let mut map = created(2);
        let get = |key: &str| Ok(map.get(key).cloned());
        let outcome = create_topic(&get, "other", "topic-10", 1, "wal", &[]).unwrap();
        apply(&mut map, outcome);
        for (topic, partition) in [("events", 0), ("events", 1), ("other", 0)] {
            let get = |key: &str| Ok(map.get(key).cloned());
            let part = PublishPart {
                topic: topic.into(),
                partition,
                ..sealed(0, 1)
            };
            let outcome = publish(&get, &[part], &[]).unwrap();
            apply(&mut map, outcome);
        }
        let get = |key: &str| Ok(map.get(key).cloned());
        let scan = |from: &str, to: &str, limit: usize| scan_map(&map, from, to, limit);
        let outcome = delete_topic(&get, &scan, "events").unwrap();
        apply(&mut map, outcome);
        let left: Vec<_> = map.keys().filter(|key| key.starts_with("ext/")).collect();
        assert_eq!(left, vec![&extent_key("topic-10", 0, 1)]);
    }

    #[test]
    fn stamps_land_only_on_the_extent_they_name() -> Result<(), String> {
        let mut map: HashMap<String, String> = HashMap::new();
        let apply = |map: &mut HashMap<String, String>, outcome: Outcome| match outcome {
            Outcome::Change { put, del, .. } => {
                for key in del {
                    map.remove(&key);
                }
                map.extend(put);
                Ok(())
            }
            Outcome::Reject(code) => Err(format!("rejected {code}")),
        };
        let snapshot = map.clone();
        let get = |key: &str| Ok(snapshot.get(key).cloned());
        apply(
            &mut map,
            create_topic(&get, "events", "topic-1", 1, "r2", &[])?,
        )?;
        let part = PublishPart {
            epoch: 0,
            topic: "events".into(),
            partition: 0,
            start: 0,
            end: 10,
            object_key: "bundle/a.seg".into(),
            file_offset: 0,
            length: 10,
            base_timestamp: 0,
            max_timestamp: 0,
        };
        let snapshot = map.clone();
        let get = |key: &str| Ok(snapshot.get(key).cloned());
        apply(&mut map, publish(&get, &[part], &[])?)?;
        let stamp = |end: i64, object_key: &str, min: i64| ExtentStamp {
            topic: "events".into(),
            partition: 0,
            end,
            object_key: object_key.into(),
            stamps: StampRange { min, max: min + 5 },
        };
        let snapshot = map.clone();
        let get = |key: &str| Ok(snapshot.get(key).cloned());
        let stamped = stamp_extents(
            &get,
            &[
                stamp(10, "bundle/other.seg", 1),
                stamp(20, "bundle/a.seg", 2),
                stamp(10, "bundle/a.seg", 100),
            ],
        )?;
        apply(&mut map, stamped)?;
        let raw = map.get(&extent_key("topic-1", 0, 10)).ok_or("no extent")?;
        let extent: Extent = serde_json::from_str(raw).map_err(|err| err.to_string())?;
        assert_eq!(extent.stamps, Some(StampRange { min: 100, max: 105 }));
        assert!(
            !map.contains_key(&extent_key("topic-1", 0, 20)),
            "no extent is made"
        );
        Ok(())
    }

    #[test]
    fn a_covering_range_needs_every_part_stamped() {
        let range = |min, max| Some(StampRange { min, max });
        assert_eq!(
            StampRange::covering([range(5, 9), range(1, 4)]),
            range(1, 9)
        );
        assert_eq!(StampRange::covering([range(5, 9), None]), None);
        assert_eq!(StampRange::covering(Vec::new()), None);
    }
}
