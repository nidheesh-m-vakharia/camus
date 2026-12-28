//! Share-partition state for `r2` topics (ADR 0026, step 2b): the same
//! logged form the WAL keeps for `wal` topics, one key per share-partition,
//! `share/{topic id}/{partition}/{group}`, as JSON. On disk in the state
//! machine, and in snapshots with every other key.

pub use crate::catalog::Outcome;

/// The term a stale share update applies with: never a real term.
pub const STALE_TERM: u64 = u64::MAX;

/// Kafka's UNKNOWN_SERVER_ERROR, for a refused update.
const REFUSED: i16 = -1;

/// The group name a share-partition's state is logged under: the group, its
/// incarnation, and the partition's reset epoch (ADR 0026, step 3), in
/// fixed-width hex so any group id parses back. A group created again, or a
/// partition whose offsets were altered or deleted, gets a new name, so its
/// old state is never read.
pub fn log_group(group: &str, incarnation: u64, reset_epoch: u32) -> String {
    format!("{group}/{incarnation:016x}/{reset_epoch:08x}")
}

/// An `AlterShareGroupOffsets` or `DeleteShareGroupOffsets` on one
/// share-partition: the next state starts at `start`, or at
/// `share.auto.offset.reset` when it is `None` (ADR 0026, step 3).
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResetRow {
    pub epoch: u32,
    pub start: Option<i64>,
    /// The group incarnation it was written for: a group created again
    /// ignores it.
    #[serde(default)]
    pub incarnation: u64,
}

/// The key of a share-partition's reset row.
pub fn reset_key(group: &str, topic_id: &str, partition: i32) -> String {
    format!(
        "share-reset/{}/{topic_id}/{partition}",
        crate::groups::hex(group)
    )
}

/// What a share-partition's owner last published for
/// `DescribeShareGroupOffsets`: its start offset, the finished records past
/// it, the partition's high watermark, and the log group it was taken under.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct SummaryRow {
    pub log_group: String,
    pub start: i64,
    pub completed: u64,
    pub high_watermark: i64,
}

/// The key of a share-partition's summary row.
pub fn summary_key(group: &str, topic_id: &str, partition: i32) -> String {
    format!(
        "share-summary/{}/{topic_id}/{partition}",
        crate::groups::hex(group)
    )
}

/// The prefix of every summary and reset row of one group.
pub fn group_prefixes(group: &str) -> [String; 2] {
    let hex = crate::groups::hex(group);
    [
        format!("share-summary/{hex}/"),
        format!("share-reset/{hex}/"),
    ]
}

/// The key of one share-partition's logged state.
pub fn key(topic_id: &str, partition: i32, group: &str) -> String {
    format!("share/{topic_id}/{partition}/{group}")
}

/// A share-partition's logged state from its stored value.
pub fn parse(raw: Option<&str>) -> Option<camus_share::Logged> {
    serde_json::from_str(raw?).ok()
}

/// Most share-partitions the metadata group logs, as each WAL shard caps
/// its own. A new one past this is refused rather than growing the table
/// and every snapshot. Rows are removed when their topic or group is
/// deleted (ADR 0026, step 3).
pub const CAP: u64 = 65_536;

/// How many share-partition rows exist, kept beside them so the cap costs no
/// scan.
const COUNT_KEY: &str = "share-count";

/// Apply one `ShareUpdate`. A stored row that cannot be read is refused,
/// never overwritten, so a broken row loses no logged ranges silently.
#[allow(clippy::too_many_arguments)]
pub fn apply(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    group: &str,
    topic_id: &str,
    partition: i32,
    start: i64,
    ranges: &[camus_share::LoggedRange],
    term: u64,
) -> Result<Outcome, String> {
    if term == STALE_TERM {
        return Ok(Outcome::Reject(REFUSED));
    }
    let key = key(topic_id, partition, group);
    let mut put = Vec::with_capacity(2);
    let mut logged = match get(&key)? {
        Some(raw) => match serde_json::from_str::<camus_share::Logged>(&raw) {
            Ok(logged) => logged,
            Err(_) => return Ok(Outcome::Reject(REFUSED)),
        },
        None => {
            let count: u64 = get(COUNT_KEY)?
                .and_then(|raw| raw.parse().ok())
                .unwrap_or(0);
            if count >= CAP {
                return Ok(Outcome::Reject(REFUSED));
            }
            put.push((COUNT_KEY.to_string(), (count + 1).to_string()));
            camus_share::Logged::new(start)
        }
    };
    logged.apply(start, ranges);
    let value = serde_json::to_string(&logged).map_err(|err| err.to_string())?;
    put.push((key, value));
    Ok(Outcome::Change {
        put,
        del: Vec::new(),
        value: None,
    })
}

/// The group name, incarnation and reset epoch a log group was named from.
pub fn parse_log_group(log_group: &str) -> Option<(&str, u64, u32)> {
    let mut parts = log_group.rsplitn(3, '/');
    let epoch = u32::from_str_radix(parts.next()?, 16).ok()?;
    let incarnation = u64::from_str_radix(parts.next()?, 16).ok()?;
    Some((parts.next()?, incarnation, epoch))
}

/// The log group `group`'s state on a partition is logged under now.
/// A share group's incarnation, or `None` when it has no share group record:
/// a group that never existed or was deleted has no live share state.
pub fn incarnation_of(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    group: &str,
) -> Result<Option<u64>, String> {
    Ok(get(&crate::groups::group_key(group))?
        .and_then(|raw| serde_json::from_str::<crate::groups::GroupRecord>(&raw).ok())
        .filter(|record| record.kind == "share")
        .map(|record| record.incarnation))
}

/// The log group `group`'s state on a partition is logged under now, or
/// `None` when the group has no share group record.
fn current_log_group(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    group: &str,
    topic_id: &str,
    partition: i32,
) -> Result<Option<String>, String> {
    let Some(incarnation) = incarnation_of(get, group)? else {
        return Ok(None);
    };
    let epoch = get(&reset_key(group, topic_id, partition))?
        .and_then(|raw| serde_json::from_str::<ResetRow>(&raw).ok())
        .filter(|row| row.incarnation == incarnation)
        .map_or(0, |row| row.epoch);
    Ok(Some(log_group(group, incarnation, epoch)))
}

/// Whether share state logged as `topic_id`, `partition`, `log_group` is
/// stale: its topic is gone, its group has no share group record, or the
/// group was created again or reset since. A share group never loses its
/// record while it exists (it does not expire), and a group created again
/// takes a fresh incarnation, so stale state never becomes live again.
pub fn stale(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    topic_id: &str,
    partition: i32,
    log_group: &str,
) -> Result<bool, String> {
    if get(&format!("id/{topic_id}"))?.is_none() {
        return Ok(true);
    }
    let Some((group, ..)) = parse_log_group(log_group) else {
        return Ok(true);
    };
    Ok(current_log_group(get, group, topic_id, partition)?.as_deref() != Some(log_group))
}

/// Apply one `ShareDrop`: remove the metadata share rows among `keys` that
/// are stale at this point of the log. `share/` rows lower the row count.
/// A summary row is stale when its state is; a reset row when its group
/// was created again or its topic is gone.
pub fn drop_stale(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    keys: &[String],
) -> Result<Outcome, String> {
    let mut del = Vec::new();
    let mut dropped_rows: u64 = 0;
    for key in keys {
        let gone = if let Some(rest) = key.strip_prefix("share/") {
            let mut parts = rest.splitn(3, '/');
            match (
                parts.next(),
                parts.next().and_then(|p| p.parse::<i32>().ok()),
                parts.next(),
            ) {
                (Some(topic_id), Some(partition), Some(log_group)) => {
                    let stale = get(key)?.is_some() && stale(get, topic_id, partition, log_group)?;
                    dropped_rows += u64::from(stale);
                    stale
                }
                _ => false,
            }
        } else if key.starts_with("share-summary/") {
            match get(key)?.and_then(|raw| serde_json::from_str::<SummaryRow>(&raw).ok()) {
                Some(row) => {
                    let mut parts = key.splitn(4, '/').skip(2);
                    match (
                        parts.next(),
                        parts.next().and_then(|p| p.parse::<i32>().ok()),
                    ) {
                        (Some(topic_id), Some(partition)) => {
                            stale(get, topic_id, partition, &row.log_group)?
                        }
                        _ => false,
                    }
                }
                None => false,
            }
        } else if key.starts_with("share-reset/") {
            match get(key)?.and_then(|raw| serde_json::from_str::<ResetRow>(&raw).ok()) {
                Some(row) => {
                    let mut parts = key.splitn(4, '/').skip(1);
                    let group = parts.next().and_then(crate::groups::unhex);
                    let topic_id = parts.next();
                    match (group, topic_id) {
                        (Some(group), Some(topic_id)) => {
                            get(&format!("id/{topic_id}"))?.is_none()
                                || incarnation_of(get, &group)? != Some(row.incarnation)
                        }
                        _ => false,
                    }
                }
                None => false,
            }
        } else {
            false
        };
        if gone {
            del.push(key.clone());
        }
    }
    let mut put = Vec::new();
    if dropped_rows > 0 {
        let count: u64 = get(COUNT_KEY)?
            .and_then(|raw| raw.parse().ok())
            .unwrap_or(0);
        put.push((
            COUNT_KEY.to_string(),
            count.saturating_sub(dropped_rows).to_string(),
        ));
    }
    Ok(Outcome::Change {
        put,
        del,
        value: None,
    })
}

/// Apply one `ShareReset` (ADR 0026, step 3): for each `(topic id,
/// partition, start)`, the next reset epoch, read and bumped here so two
/// resets never take the same one, with `start`, and the partition's summary
/// row removed. Refused when the group's incarnation is not `incarnation`.
pub fn reset(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    group: &str,
    incarnation: u64,
    entries: &[(String, i32, Option<i64>)],
) -> Result<Outcome, String> {
    if incarnation_of(get, group)? != Some(incarnation) {
        return Ok(Outcome::Reject(REFUSED));
    }
    let mut put = Vec::with_capacity(entries.len());
    let mut del = Vec::with_capacity(entries.len());
    for (topic_id, partition, start) in entries {
        let key = reset_key(group, topic_id, *partition);
        let epoch = get(&key)?
            .and_then(|raw| serde_json::from_str::<ResetRow>(&raw).ok())
            .filter(|row| row.incarnation == incarnation)
            .map_or(0, |row| row.epoch)
            .saturating_add(1);
        let row = ResetRow {
            epoch,
            start: start.filter(|start| *start >= 0),
            incarnation,
        };
        put.push((
            key,
            serde_json::to_string(&row).map_err(|err| err.to_string())?,
        ));
        del.push(summary_key(group, topic_id, *partition));
    }
    Ok(Outcome::Change {
        put,
        del,
        value: None,
    })
}

/// Apply one `ShareStale`: which of a WAL shard's share keys, given as
/// `(topic id, partition, log group)`, are stale. Changes nothing; the
/// answer is the stale positions, as JSON.
pub fn which_stale(
    get: &dyn Fn(&str) -> Result<Option<String>, String>,
    keys: &[(String, i32, String)],
) -> Result<Outcome, String> {
    let mut positions = Vec::new();
    for (position, (topic_id, partition, log_group)) in keys.iter().enumerate() {
        if stale(get, topic_id, *partition, log_group)? {
            positions.push(position);
        }
    }
    let value = serde_json::to_string(&positions).map_err(|err| err.to_string())?;
    Ok(Outcome::Change {
        put: Vec::new(),
        del: Vec::new(),
        value: Some(value),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn updates_merge_and_stale_terms_are_refused() -> Result<(), String> {
        let stored = std::cell::RefCell::new(None::<String>);
        let get = |key: &str| {
            if key == COUNT_KEY {
                Ok(None)
            } else {
                Ok(stored.borrow().clone())
            }
        };
        let range = camus_share::LoggedRange {
            first: 0,
            last: 4,
            state: 2,
            count: 1,
        };
        // The update carries the start the share-partition moved to.
        match apply(&get, "g", "t", 0, 5, &[range], 3)? {
            Outcome::Change { put, .. } => {
                let (_, value) = put
                    .into_iter()
                    .find(|(key, _)| key != COUNT_KEY)
                    .ok_or("no put")?;
                *stored.borrow_mut() = Some(value);
            }
            Outcome::Reject(code) => return Err(format!("refused {code}")),
        }
        let logged = parse(stored.borrow().as_deref()).ok_or("not stored")?;
        assert_eq!(logged.start, 5);
        assert!(logged.ranges.is_empty(), "nothing past the start is logged");
        assert!(matches!(
            apply(&get, "g", "t", 0, 0, &[range], STALE_TERM)?,
            Outcome::Reject(REFUSED)
        ));
        Ok(())
    }

    #[test]
    fn a_new_row_past_the_cap_and_a_broken_row_are_refused() -> Result<(), String> {
        let range = camus_share::LoggedRange {
            first: 0,
            last: 0,
            state: 2,
            count: 1,
        };
        let full = |key: &str| {
            Ok(if key == COUNT_KEY {
                Some(CAP.to_string())
            } else {
                None
            })
        };
        assert!(matches!(
            apply(&full, "g", "t", 0, 0, &[range], 1)?,
            Outcome::Reject(REFUSED)
        ));
        let broken = |key: &str| {
            Ok(if key == COUNT_KEY {
                Some("1".to_string())
            } else {
                Some("not json".to_string())
            })
        };
        assert!(matches!(
            apply(&broken, "g", "t", 0, 0, &[range], 1)?,
            Outcome::Reject(REFUSED)
        ));
        Ok(())
    }

    #[test]
    fn stale_state_is_judged_from_topics_groups_and_resets() -> Result<(), String> {
        use std::collections::HashMap;
        let mut kv: HashMap<String, String> = HashMap::new();
        kv.insert("id/t".into(), "orders".into());
        let record = crate::groups::GroupRecord {
            incarnation: 7,
            kind: "share".into(),
            ..Default::default()
        };
        kv.insert(
            crate::groups::group_key("g"),
            serde_json::to_string(&record).map_err(|err| err.to_string())?,
        );
        let judge = |kv: &HashMap<String, String>, log: &str| {
            let get = |key: &str| Ok(kv.get(key).cloned());
            stale(&get, "t", 0, log)
        };
        assert!(
            !judge(&kv, &log_group("g", 7, 0))?,
            "the current state is live"
        );
        assert!(judge(&kv, &log_group("g", 6, 0))?, "an earlier incarnation");
        // A reset moves the partition to epoch 1.
        let reset = ResetRow {
            epoch: 1,
            start: Some(3),
            incarnation: 7,
        };
        kv.insert(
            reset_key("g", "t", 0),
            serde_json::to_string(&reset).map_err(|err| err.to_string())?,
        );
        assert!(
            judge(&kv, &log_group("g", 7, 0))?,
            "the state before the reset"
        );
        assert!(!judge(&kv, &log_group("g", 7, 1))?);
        // The group is deleted: nothing of it is live.
        let saved = kv.remove(&crate::groups::group_key("g"));
        assert!(judge(&kv, &log_group("g", 7, 1))?);
        assert!(
            judge(&kv, &log_group("g", 0, 0))?,
            "no record, no live state"
        );
        if let Some(saved) = saved {
            kv.insert(crate::groups::group_key("g"), saved);
        }
        // The topic is deleted.
        kv.remove("id/t");
        assert!(judge(&kv, &log_group("g", 7, 1))?);
        Ok(())
    }
}
