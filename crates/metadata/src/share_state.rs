//! Share-partition state for `r2` topics (ADR 0026, step 2b): the same
//! logged form the WAL keeps for `wal` topics, one key per share-partition,
//! `share/{topic id}/{partition}/{group}`, as JSON. On disk in the state
//! machine, and in snapshots with every other key.

use crate::catalog::Outcome;

/// The term a stale share update applies with: never a real term.
pub const STALE_TERM: u64 = u64::MAX;

/// Kafka's UNKNOWN_SERVER_ERROR, for a refused update.
const REFUSED: i16 = -1;

/// The key prefix for every share-partition of a topic.
pub fn topic_prefix(topic_id: &str) -> String {
    format!("share/{topic_id}/")
}

/// The key of one share-partition's logged state.
pub fn key(topic_id: &str, partition: i32, group: &str) -> String {
    format!("share/{topic_id}/{partition}/{group}")
}

/// A share-partition's logged state from its stored value.
pub fn parse(raw: Option<&str>) -> Option<camus_share::Logged> {
    serde_json::from_str(raw?).ok()
}

/// Apply one `ShareUpdate`.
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
    let mut logged =
        parse(get(&key)?.as_deref()).unwrap_or_else(|| camus_share::Logged::new(start));
    logged.apply(start, ranges);
    let value = serde_json::to_string(&logged).map_err(|err| err.to_string())?;
    Ok(Outcome::Change {
        put: vec![(key, value)],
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
        let get = |_: &str| Ok(stored.borrow().clone());
        let range = camus_share::LoggedRange {
            first: 0,
            last: 4,
            state: 2,
            count: 1,
        };
        // The update carries the start the share-partition moved to.
        match apply(&get, "g", "t", 0, 5, &[range], 3)? {
            Outcome::Change { put, .. } => {
                let (_, value) = put.into_iter().next().ok_or("no put")?;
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
}
