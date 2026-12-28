//! Share-partition state for `r2` topics (ADR 0026, step 2b): the same
//! logged form the WAL keeps for `wal` topics, one key per share-partition,
//! `share/{topic id}/{partition}/{group}`, as JSON. On disk in the state
//! machine, and in snapshots with every other key.

use crate::catalog::Outcome;

/// The term a stale share update applies with: never a real term.
pub const STALE_TERM: u64 = u64::MAX;

/// Kafka's UNKNOWN_SERVER_ERROR, for a refused update.
const REFUSED: i16 = -1;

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
}
