//! Load the newest metadata snapshot and the gap-free extent prefix in R2.
//!
//! This is the "every disk is gone" path in ADR 0008. Unsealed WAL entries
//! are not in the bucket, and metadata newer than the snapshot is not either.
//! [`verify`] runs the same plan into a scratch directory, as a restore drill.

use std::path::Path;

use camus_metadata::{
    plan_restore, rebuild, snapshot_rows, Command, MetadataNode, ObjectSlice, RestorePlan,
    REBUILD_LISTED,
};
use camus_storage::Bucket;
use uuid::Uuid;

const PUTS: usize = 128;

/// Apply `plan_restore` on the metadata leader of a fresh group.
pub async fn restore(node: &MetadataNode, bucket: &Bucket) -> anyhow::Result<serde_json::Value> {
    let metrics = node.raft.metrics().borrow().clone();
    if metrics.current_leader != Some(metrics.id) {
        anyhow::bail!("this broker does not lead metadata");
    }
    if let Some(raw) = node.read_local("topics")? {
        let names: Vec<String> = serde_json::from_str(&raw).unwrap_or_default();
        if !names.is_empty() {
            anyhow::bail!("metadata already has topics; restore starts from an empty group");
        }
    }
    let (_, plan) = load_plan(bucket).await?;
    for chunk in plan.puts.chunks(PUTS) {
        let commands = chunk
            .iter()
            .cloned()
            .map(|(key, value)| Command::Put { key, value })
            .collect();
        let response = node.apply(Command::Batch(commands)).await?;
        if response.error_code != 0 {
            anyhow::bail!("snapshot row was rejected ({})", response.error_code);
        }
    }
    // Footers keep each batch's stamp; extents take them back only while
    // every metadata member applies `StampExtents` (ADR 0018, phase 3).
    let stamping = crate::kafka::STAMPED_OBJECTS.load(std::sync::atomic::Ordering::Acquire);
    let mut stamped = 0;
    // Stamps are in publish order, so one pass takes each chunk's own.
    let mut next = 0;
    for chunk in plan.publish.chunks(PUTS) {
        let publish = Command::Publish {
            parts: chunk.to_vec(),
        };
        let mut stamps = Vec::new();
        for part in chunk {
            let Some(stamp) = plan.stamps.get(next).filter(|_| stamping) else {
                break;
            };
            if stamp.topic == part.topic
                && stamp.partition == part.partition
                && stamp.end == part.end
            {
                stamps.push(stamp.clone());
                next += 1;
            }
        }
        stamped += stamps.len();
        let error_code = if stamps.is_empty() {
            node.apply(publish).await?.error_code
        } else {
            // After the publish in one entry, so the extents exist.
            let both = node
                .apply(Command::Batch(vec![
                    publish,
                    Command::StampExtents { stamps },
                ]))
                .await?;
            both.each
                .first()
                .map_or(both.error_code, |first| first.error_code)
        };
        if error_code != 0 {
            anyhow::bail!("rebuilt extent was rejected ({error_code})");
        }
    }
    Ok(serde_json::json!({
        "rows": plan.puts.len(),
        "extents": plan.publish.len(),
        "stamped": stamped,
        "offline": plan.offline,
    }))
}

/// The newest snapshot object, and the restore plan for it and the footers.
async fn load_plan(bucket: &Bucket) -> anyhow::Result<(Snapshot, RestorePlan)> {
    let snapshot = newest_snapshot(bucket).await?;
    let rows = snapshot_rows(&snapshot.body).map_err(|err| anyhow::anyhow!(err))?;
    let mut slices = object_slices(bucket).await?;
    load_overlap_bytes(bucket, &mut slices).await;
    Ok((snapshot, plan_restore(&rows, &slices)))
}

/// Rebuild the newest snapshot and the footers into a scratch state machine
/// under `scratch`, and report what a restore would serve. Reads the bucket
/// only; the live cluster is not touched. `scratch` is removed afterwards.
pub async fn verify(bucket: &Bucket, scratch: &Path) -> anyhow::Result<serde_json::Value> {
    let (snapshot, plan) = load_plan(bucket).await?;
    let rebuilt = rebuild(scratch, &plan).await;
    let removed = std::fs::remove_dir_all(scratch);
    let rebuilt = rebuilt?;
    removed?;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0);
    Ok(serde_json::json!({
        "snapshot": snapshot.key,
        "snapshot_index": snap_index(&snapshot.key),
        "snapshot_unix_ms": snapshot.modified_ms,
        "snapshot_age_ms": now_ms.saturating_sub(snapshot.modified_ms).max(0),
        "rows": plan.puts.len(),
        "extents": plan.publish.len(),
        "topics": rebuilt.topics,
        "partitions": rebuilt.partitions,
        "offline": plan.offline.len(),
        "listed": rebuilt.listed,
        "listed_cap": REBUILD_LISTED,
    }))
}

/// A metadata snapshot object.
struct Snapshot {
    key: String,
    /// When the object was written, from the listing.
    modified_ms: i64,
    body: Vec<u8>,
}

async fn newest_snapshot(bucket: &Bucket) -> anyhow::Result<Snapshot> {
    let objects = bucket.list("meta/snap/").await?;
    if let Some((_, size, _)) = objects
        .iter()
        .find(|(key, _, _)| key == "meta/snap/CURRENT")
    {
        if let Ok(pointer) = bucket.get_range("meta/snap/CURRENT", 0..*size).await {
            if let Ok(key) = String::from_utf8(pointer.to_vec()) {
                if let Some((_, snap_size, modified_ms)) =
                    objects.iter().find(|(name, _, _)| name == &key)
                {
                    let body = bucket.get_range(&key, 0..*snap_size).await?;
                    return Ok(Snapshot {
                        key,
                        modified_ms: *modified_ms,
                        body: body.to_vec(),
                    });
                }
            }
        }
    }
    let mut snaps: Vec<_> = objects
        .iter()
        .filter(|(key, _, _)| key.ends_with(".snap"))
        .collect();
    snaps.sort_by_key(|(key, _, _)| snap_index(key));
    let Some((key, size, modified_ms)) = snaps.last() else {
        anyhow::bail!("no metadata snapshot under meta/snap/");
    };
    Ok(Snapshot {
        key: key.clone(),
        modified_ms: *modified_ms,
        body: bucket.get_range(key, 0..*size).await?.to_vec(),
    })
}

fn snap_index(key: &str) -> u64 {
    key.rsplit(['/', '-'])
        .next()
        .and_then(|name| name.strip_suffix(".snap"))
        .and_then(|index| index.parse().ok())
        .unwrap_or(0)
}

async fn object_slices(bucket: &Bucket) -> anyhow::Result<Vec<ObjectSlice>> {
    let mut slices = Vec::new();
    for prefix in ["bundle/", "seg/"] {
        for (key, size, _) in bucket.list(prefix).await? {
            if !key.ends_with(".seg") || size == 0 {
                continue;
            }
            let Ok(body) = bucket.get_range(&key, 0..size).await else {
                continue;
            };
            let Ok(entries) = camus_uploader::decode_footer(&body) else {
                continue;
            };
            for entry in entries {
                let end = entry.file_offset.saturating_add(u64::from(entry.length));
                if end > size {
                    continue;
                }
                slices.push(ObjectSlice {
                    key: key.clone(),
                    topic_id: Uuid::from_bytes(entry.topic_id).to_string(),
                    partition: entry.partition,
                    start: entry.start,
                    end: entry.end,
                    file_offset: entry.file_offset,
                    length: entry.length,
                    base_timestamp: entry.base_timestamp,
                    max_timestamp: entry.max_timestamp,
                    bytes: None,
                    stamp: entry.stamp,
                });
            }
        }
    }
    Ok(slices)
}

async fn load_overlap_bytes(bucket: &Bucket, slices: &mut [ObjectSlice]) {
    let mut groups: std::collections::BTreeMap<(String, i32, i64, i64), Vec<usize>> =
        std::collections::BTreeMap::new();
    for (index, slice) in slices.iter().enumerate() {
        groups
            .entry((
                slice.topic_id.clone(),
                slice.partition,
                slice.start,
                slice.end,
            ))
            .or_default()
            .push(index);
    }
    for indexes in groups.into_values() {
        if indexes.len() < 2 {
            continue;
        }
        for index in indexes {
            let slice = &slices[index];
            let end = slice.file_offset.saturating_add(u64::from(slice.length));
            if let Ok(bytes) = bucket.get_range(&slice.key, slice.file_offset..end).await {
                slices[index].bytes = Some(bytes.to_vec());
            }
        }
    }
}
