//! Group configs (ADR 0026, step 2): the share settings a group overrides
//! with `IncrementalAlterConfigs`, within Kafka 4.4.0's bounds, and reports
//! with `DescribeConfigs`.

use crate::support;

use camus_protocol::messages::describe_configs_request::DescribeConfigsResource;
use camus_protocol::messages::describe_configs_response::DescribeConfigsResponse;
use camus_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource, AlterableConfig,
};
use camus_protocol::messages::incremental_alter_configs_response::IncrementalAlterConfigsResponse;
use camus_protocol::messages::{ApiKey, DescribeConfigsRequest, IncrementalAlterConfigsRequest};
use camus_protocol::protocol::StrBytes;
use support::{connect, kafka_addr, recv, send, single, Opts};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const GROUP: u8 = 32;
const INVALID_REQUEST: i16 = 42;
const INVALID_CONFIG: i16 = 40;
const SOURCE_GROUP: i8 = 8;
const SOURCE_DEFAULT: i8 = 5;

/// One `IncrementalAlterConfigs` on group `workers`: `(code, message)`.
fn alter(addr: &str, edits: &[(&'static str, i8, Option<&'static str>)]) -> (i16, Option<String>) {
    let mut stream = connect(addr);
    let mut resource = AlterConfigsResource::default();
    resource.resource_type = GROUP as i8;
    resource.resource_name = StrBytes::from_static_str("workers");
    resource.configs = edits
        .iter()
        .map(|(name, op, value)| {
            AlterableConfig::default()
                .with_name(StrBytes::from_static_str(name))
                .with_config_operation(*op)
                .with_value(value.map(StrBytes::from_static_str))
        })
        .collect();
    send(
        &mut stream,
        ApiKey::IncrementalAlterConfigs,
        1,
        &IncrementalAlterConfigsRequest::default().with_resources(vec![resource]),
    );
    let response = recv::<IncrementalAlterConfigsResponse>(&mut stream, 1);
    match response.responses.first() {
        Some(row) => (
            row.error_code,
            row.error_message
                .as_ref()
                .map(|message| message.to_string()),
        ),
        None => (-1, None),
    }
}

/// `workers`' configs: `(name, value, source)`.
fn describe(addr: &str) -> Result<Vec<(String, String, i8)>, Box<dyn std::error::Error>> {
    let mut stream = connect(addr);
    let mut resource = DescribeConfigsResource::default();
    resource.resource_type = GROUP as i8;
    resource.resource_name = StrBytes::from_static_str("workers");
    send(
        &mut stream,
        ApiKey::DescribeConfigs,
        4,
        &DescribeConfigsRequest::default().with_resources(vec![resource]),
    );
    let response = recv::<DescribeConfigsResponse>(&mut stream, 4);
    let result = response.results.first().ok_or("no result")?;
    if result.error_code != 0 {
        return Err(format!("describe failed: {}", result.error_code).into());
    }
    Ok(result
        .configs
        .iter()
        .map(|config| {
            (
                config.name.to_string(),
                config
                    .value
                    .as_ref()
                    .map(|value| value.to_string())
                    .unwrap_or_default(),
                config.config_source,
            )
        })
        .collect())
}

fn find<'a>(configs: &'a [(String, String, i8)], name: &str) -> Option<(&'a str, i8)> {
    configs
        .iter()
        .find(|(config, ..)| config == name)
        .map(|(_, value, source)| (value.as_str(), *source))
}

#[test]
fn a_group_overrides_share_configs_within_kafkas_bounds() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = single(dir.path(), Opts::default());
    let addr = kafka_addr(&node);
    // Served once every metadata member applies group configs.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let (code, _) = alter(&addr, &[("share.auto.offset.reset", 0, Some("earliest"))]);
        if code != INVALID_REQUEST {
            assert_eq!(code, 0);
            break;
        }
        if std::time::Instant::now() > deadline {
            return Err("group configs were never served".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    assert_eq!(
        alter(&addr, &[("share.delivery.count.limit", 0, Some("3"))]).0,
        0
    );

    let configs = describe(&addr)?;
    assert_eq!(
        find(&configs, "share.auto.offset.reset"),
        Some(("earliest", SOURCE_GROUP))
    );
    assert_eq!(
        find(&configs, "share.delivery.count.limit"),
        Some(("3", SOURCE_GROUP))
    );
    assert_eq!(
        find(&configs, "share.record.lock.duration.ms"),
        Some(("30000", SOURCE_DEFAULT)),
        "untouched configs report Kafka's defaults"
    );

    // Outside Kafka's bounds, or a config Camus does not honor: refused,
    // with nothing changed.
    let (code, message) = alter(
        &addr,
        &[
            ("share.delivery.count.limit", 0, Some("4")),
            ("share.record.lock.duration.ms", 0, Some("1000")),
        ],
    );
    assert_eq!(code, INVALID_CONFIG);
    assert!(
        message.is_some_and(|message| message.contains("15000")),
        "the message names the bound"
    );
    let (code, message) = alter(
        &addr,
        &[("errors.deadletterqueue.topic.name", 0, Some("dlq"))],
    );
    assert_eq!(code, INVALID_CONFIG);
    assert!(message.is_some_and(|message| message.contains("dead-letter")));
    assert_eq!(
        find(&describe(&addr)?, "share.delivery.count.limit"),
        Some(("3", SOURCE_GROUP))
    );

    // Deleting an override returns the default.
    assert_eq!(
        alter(&addr, &[("share.delivery.count.limit", 1, None)]).0,
        0
    );
    assert_eq!(
        find(&describe(&addr)?, "share.delivery.count.limit"),
        Some(("5", SOURCE_DEFAULT))
    );
    Ok(())
}

/// While a metadata member has not said it applies group configs, as a
/// broker on an older release never does, a group config change is refused
/// before it reaches the metadata group.
#[test]
fn group_configs_wait_for_every_member_to_apply_them() -> TestResult {
    let dir = tempfile::tempdir()?;
    let node = single(
        dir.path(),
        Opts::default().env("CAMUS_FAILPOINT", "no-stamp-capability"),
    );
    let addr = kafka_addr(&node);
    // Past the first capability ticks, which would have opened the gate.
    std::thread::sleep(std::time::Duration::from_secs(3));
    let (code, _) = alter(&addr, &[("share.delivery.count.limit", 0, Some("3"))]);
    assert_eq!(code, INVALID_REQUEST);
    assert_eq!(
        find(&describe(&addr)?, "share.delivery.count.limit"),
        Some(("5", SOURCE_DEFAULT)),
        "nothing was stored"
    );
    Ok(())
}
