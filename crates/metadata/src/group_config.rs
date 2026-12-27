//! Group configs (ADR 0026, step 2): the share-group settings a group may
//! override with `IncrementalAlterConfigs` or `AlterConfigs` on a group
//! resource. Checked against Kafka 4.4.0's `GroupConfig`: the same names,
//! defaults, and broker bounds. A group's overrides are one JSON map under
//! [`key`].
//!
//! Kafka defines more group configs, for consumer and streams groups and
//! the dead-letter queue. Camus does not honor those, so it refuses them
//! with `INVALID_CONFIG` rather than store a value that does nothing
//! (`docs/compatibility.md`).

use std::collections::BTreeMap;

use crate::config::{Op, Rejected, INVALID_CONFIG};

/// How a value is checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// An integer in `min..=max`, Kafka's broker bounds for the override.
    Int { min: i64, max: i64 },
    /// `true` or `false`.
    Bool,
    /// One of these, exactly.
    Only(&'static [&'static str]),
    /// `earliest`, `latest`, or `by_duration:<ISO 8601 duration>`.
    OffsetReset,
}

/// One group config Camus honors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Spec {
    pub name: &'static str,
    /// Kafka 4.4.0's default, from its broker setting.
    pub default: &'static str,
    pub kind: Kind,
}

/// Every group config Camus honors, in `DescribeConfigs` order.
pub const SPECS: &[Spec] = &[
    Spec {
        name: "share.auto.offset.reset",
        default: "latest",
        kind: Kind::OffsetReset,
    },
    Spec {
        name: "share.delivery.count.limit",
        default: "5",
        kind: Kind::Int { min: 2, max: 10 },
    },
    Spec {
        name: "share.heartbeat.interval.ms",
        default: "5000",
        kind: Kind::Int {
            min: 5_000,
            max: 15_000,
        },
    },
    Spec {
        name: "share.isolation.level",
        default: "read_uncommitted",
        kind: Kind::Only(&["read_committed", "read_uncommitted"]),
    },
    Spec {
        name: "share.partition.max.record.locks",
        default: "2000",
        kind: Kind::Int {
            min: 100,
            max: 4_000,
        },
    },
    Spec {
        name: "share.record.lock.duration.ms",
        default: "30000",
        kind: Kind::Int {
            min: 15_000,
            max: 60_000,
        },
    },
    Spec {
        name: "share.renew.acknowledge.enable",
        default: "true",
        kind: Kind::Bool,
    },
    Spec {
        name: "share.session.timeout.ms",
        default: "45000",
        kind: Kind::Int {
            min: 45_000,
            max: 60_000,
        },
    },
];

/// Metadata key of `group`'s config overrides: a JSON map of name to value.
pub fn key(group: &str) -> String {
    format!("group-config/{group}")
}

/// The spec for `name`, if Camus honors it.
pub fn spec(name: &str) -> Option<&'static Spec> {
    SPECS.iter().find(|spec| spec.name == name)
}

/// A group's overrides, from the stored JSON. Empty when there is none.
pub fn parse(raw: Option<&str>) -> Result<BTreeMap<String, String>, String> {
    match raw {
        Some(raw) => serde_json::from_str(raw).map_err(|err| err.to_string()),
        None => Ok(BTreeMap::new()),
    }
}

/// The value of `name` for a group with `overrides`: its override, else
/// the default. Empty for a name Camus does not honor.
pub fn value(overrides: &BTreeMap<String, String>, name: &str) -> String {
    overrides
        .get(name)
        .cloned()
        .or_else(|| spec(name).map(|spec| spec.default.to_string()))
        .unwrap_or_default()
}

/// Apply `edits` to a copy of `overrides`. Nothing changes unless every
/// edit is valid. With `replace`, as in legacy `AlterConfigs`, every
/// override not named in `edits` is dropped first.
pub fn apply(
    overrides: &BTreeMap<String, String>,
    edits: &[crate::admin::ConfigEdit],
    replace: bool,
) -> Result<BTreeMap<String, String>, Rejected> {
    let mut next = if replace {
        BTreeMap::new()
    } else {
        overrides.clone()
    };
    for edit in edits {
        let op = Op::from_code(edit.op)
            .ok_or_else(|| reject(format!("Unknown config operation {}", edit.op)))?;
        let Some(spec) = spec(&edit.name) else {
            // Kafka validates only what remains after a delete, so deleting
            // a name it would not store succeeds and changes nothing.
            if op == Op::Delete {
                continue;
            }
            return Err(reject(unknown(&edit.name)));
        };
        match op {
            Op::Set => {
                let value = canonical(spec, edit.value.as_deref().unwrap_or(""))?;
                next.insert(spec.name.to_string(), value);
            }
            Op::Delete => {
                next.remove(spec.name);
            }
            Op::Append | Op::Subtract => {
                return Err(reject(format!(
                    "Config {} is not a list, so it cannot be appended to or subtracted from",
                    spec.name
                )));
            }
        }
    }
    Ok(next)
}

fn unknown(name: &str) -> String {
    if name.starts_with("errors.deadletterqueue.") {
        format!("Unsupported group config {name}: Camus has no share-group dead-letter queue")
    } else {
        format!("Unknown or unsupported group config name: {name}")
    }
}

/// Check `value` for `spec` and return it as stored and described: trimmed
/// first, as Kafka's `ConfigDef` trims every value, with an integer
/// re-rendered and a boolean in lower case.
fn canonical(spec: &Spec, value: &str) -> Result<String, Rejected> {
    let value = value.trim();
    let invalid = || {
        reject(format!(
            "Invalid value {value} for configuration {}",
            spec.name
        ))
    };
    match spec.kind {
        Kind::Int { min, max } => {
            let number: i64 = value.parse().map_err(|_| invalid())?;
            if number < min || number > max {
                return Err(reject(format!(
                    "Invalid value {value} for configuration {}: must be between {min} and {max}",
                    spec.name
                )));
            }
            Ok(number.to_string())
        }
        Kind::Bool => {
            if value.eq_ignore_ascii_case("true") {
                Ok("true".into())
            } else if value.eq_ignore_ascii_case("false") {
                Ok("false".into())
            } else {
                Err(invalid())
            }
        }
        Kind::Only(allowed) => {
            if allowed.contains(&value) {
                Ok(value.to_string())
            } else {
                Err(invalid())
            }
        }
        Kind::OffsetReset => {
            if offset_reset(value).is_none() {
                return Err(reject(format!(
                    "Invalid value `{value}` for configuration {}. The value must be either 'earliest', 'latest' or of the format 'by_duration:<PnDTnHnMn.nS>'.",
                    spec.name
                )));
            }
            Ok(value.to_string())
        }
    }
}

fn reject(message: String) -> Rejected {
    Rejected {
        code: INVALID_CONFIG,
        message,
    }
}

/// Where a share-partition with no state starts, from
/// `share.auto.offset.reset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffsetReset {
    /// The log start offset.
    Earliest,
    /// The high watermark.
    Latest,
    /// The first offset at or after this long ago, in milliseconds.
    ByDuration(i64),
}

/// Parse `share.auto.offset.reset` as Kafka 4.4.0 does: exactly `earliest`
/// or `latest`, or `by_duration:` and a non-negative Java `Duration`.
pub fn offset_reset(value: &str) -> Option<OffsetReset> {
    match value {
        "earliest" => Some(OffsetReset::Earliest),
        "latest" => Some(OffsetReset::Latest),
        _ => {
            let millis = java_duration_millis(value.strip_prefix("by_duration:")?)?;
            (millis >= 0).then_some(OffsetReset::ByDuration(millis))
        }
    }
}

/// Milliseconds in a Java `Duration.parse` string,
/// `[-+]P[nD][T[nH][nM][n[.n]S]]` in either case, with a sign allowed on
/// the whole and on each part. `None` when it does not parse.
fn java_duration_millis(text: &str) -> Option<i64> {
    let upper = text.to_ascii_uppercase();
    let (negative, rest) = match upper.as_bytes().first()? {
        b'-' => (true, upper.get(1..)?),
        b'+' => (false, upper.get(1..)?),
        _ => (false, upper.as_str()),
    };
    let rest = rest.strip_prefix('P')?;
    let (days, time) = match rest.split_once('T') {
        Some((days, time)) => {
            if time.is_empty() {
                return None;
            }
            (days, Some(time))
        }
        None => (rest, None),
    };
    let mut total: i128 = 0;
    let mut parts = 0;
    if !days.is_empty() {
        let count: i128 = signed(days.strip_suffix('D')?)?;
        total += count * 86_400_000;
        parts += 1;
    }
    if let Some(mut time) = time {
        for (unit, millis) in [('H', 3_600_000i128), ('M', 60_000)] {
            if let Some(at) = time.find(unit) {
                let (count, after) = time.split_at(at);
                total += signed(count)? * millis;
                time = after.get(1..)?;
                parts += 1;
            }
        }
        if !time.is_empty() {
            let seconds = time.strip_suffix('S')?;
            let (whole, fraction) = match seconds.split_once(['.', ',']) {
                Some((whole, fraction)) => (whole, fraction),
                None => (seconds, ""),
            };
            if fraction.len() > 9 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            let whole_value = signed(whole)?;
            let fraction_millis: i128 = format!("{fraction:0<3}").get(..3)?.parse().ok()?;
            let sign = if whole.starts_with('-') { -1 } else { 1 };
            total += whole_value * 1_000 + sign * fraction_millis;
            parts += 1;
        }
    }
    if parts == 0 {
        return None;
    }
    let total = if negative { -total } else { total };
    i64::try_from(total).ok()
}

/// A decimal integer with an optional sign, and at least one digit.
fn signed(text: &str) -> Option<i128> {
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::ConfigEdit;

    fn set(name: &str, value: &str) -> ConfigEdit {
        ConfigEdit {
            name: name.into(),
            op: 0,
            value: Some(value.into()),
        }
    }

    #[test]
    fn share_configs_take_kafkas_bounds() -> Result<(), Rejected> {
        let none = BTreeMap::new();
        let next = apply(
            &none,
            &[
                set("share.record.lock.duration.ms", "15000"),
                set("share.delivery.count.limit", "10"),
                set("share.isolation.level", "read_committed"),
            ],
            false,
        )?;
        assert_eq!(value(&next, "share.record.lock.duration.ms"), "15000");
        assert_eq!(value(&next, "share.partition.max.record.locks"), "2000");
        for (name, bad) in [
            ("share.record.lock.duration.ms", "14999"),
            ("share.delivery.count.limit", "11"),
            ("share.partition.max.record.locks", "99"),
            ("share.session.timeout.ms", "44999"),
            ("share.heartbeat.interval.ms", "15001"),
            ("share.isolation.level", "READ_COMMITTED"),
            ("share.renew.acknowledge.enable", "yes"),
            ("share.delivery.count.limit", "five"),
        ] {
            let refused = apply(&none, &[set(name, bad)], false);
            assert_eq!(
                refused.map_err(|r| r.code),
                Err(INVALID_CONFIG),
                "{name}={bad}"
            );
        }
        Ok(())
    }

    #[test]
    fn unsupported_names_and_list_ops_are_refused_and_change_nothing() -> Result<(), Rejected> {
        let before = apply(
            &BTreeMap::new(),
            &[set("share.delivery.count.limit", "3")],
            false,
        )?;
        for edit in [
            set("errors.deadletterqueue.topic.name", "dlq"),
            set("consumer.session.timeout.ms", "45000"),
            set("no.such.config", "1"),
            ConfigEdit {
                name: "share.isolation.level".into(),
                op: 2,
                value: Some("read_committed".into()),
            },
        ] {
            let refused = apply(
                &before,
                &[set("share.delivery.count.limit", "4"), edit],
                false,
            );
            assert!(refused.is_err());
        }
        assert_eq!(value(&before, "share.delivery.count.limit"), "3");
        Ok(())
    }

    #[test]
    fn values_are_trimmed_and_stored_canonically() -> Result<(), Rejected> {
        let next = apply(
            &BTreeMap::new(),
            &[
                set("share.session.timeout.ms", " +50000 "),
                set("share.renew.acknowledge.enable", "FALSE"),
                set("share.isolation.level", " read_committed"),
                set("share.auto.offset.reset", "earliest "),
            ],
            false,
        )?;
        assert_eq!(value(&next, "share.session.timeout.ms"), "50000");
        assert_eq!(value(&next, "share.renew.acknowledge.enable"), "false");
        assert_eq!(value(&next, "share.isolation.level"), "read_committed");
        assert_eq!(value(&next, "share.auto.offset.reset"), "earliest");
        // Deleting a name Camus does not store succeeds, as in Kafka.
        let deleted = apply(
            &next,
            &[ConfigEdit {
                name: "consumer.session.timeout.ms".into(),
                op: 1,
                value: None,
            }],
            false,
        )?;
        assert_eq!(deleted, next);
        Ok(())
    }

    #[test]
    fn delete_and_replace_return_configs_to_their_defaults() -> Result<(), Rejected> {
        let set_two = apply(
            &BTreeMap::new(),
            &[
                set("share.delivery.count.limit", "3"),
                set("share.isolation.level", "read_committed"),
            ],
            false,
        )?;
        let deleted = apply(
            &set_two,
            &[ConfigEdit {
                name: "share.delivery.count.limit".into(),
                op: 1,
                value: None,
            }],
            false,
        )?;
        assert_eq!(value(&deleted, "share.delivery.count.limit"), "5");
        assert_eq!(value(&deleted, "share.isolation.level"), "read_committed");
        let replaced = apply(&set_two, &[set("share.delivery.count.limit", "4")], true)?;
        assert_eq!(
            value(&replaced, "share.isolation.level"),
            "read_uncommitted"
        );
        assert_eq!(value(&replaced, "share.delivery.count.limit"), "4");
        Ok(())
    }

    #[test]
    fn offset_reset_parses_as_kafka_does() {
        assert_eq!(offset_reset("earliest"), Some(OffsetReset::Earliest));
        assert_eq!(offset_reset("latest"), Some(OffsetReset::Latest));
        assert_eq!(
            offset_reset("by_duration:PT1H"),
            Some(OffsetReset::ByDuration(3_600_000))
        );
        assert_eq!(
            offset_reset("by_duration:P1DT2H3M4.5S"),
            Some(OffsetReset::ByDuration(
                86_400_000 + 2 * 3_600_000 + 3 * 60_000 + 4_500
            ))
        );
        assert_eq!(
            offset_reset("by_duration:pt30m"),
            Some(OffsetReset::ByDuration(1_800_000))
        );
        for bad in [
            "Earliest",
            "none",
            "by_duration",
            "by_duration:",
            "by_duration:P",
            "by_duration:PT",
            "by_duration:-PT1S",
            "by_duration:1H",
            "by_duration:PT1.1234567890S",
        ] {
            assert_eq!(offset_reset(bad), None, "{bad}");
        }
    }
}
