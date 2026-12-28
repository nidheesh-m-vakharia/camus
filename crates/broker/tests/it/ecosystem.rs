//! The Kafka ecosystem against Camus: the Apache Kafka 4.4.0 CLI tools, Kafka
//! Connect, Kafka Streams with `exactly_once_v2`, MirrorMaker 2 between Camus
//! and a real Apache Kafka broker in both directions and from Camus to Camus,
//! KafkaJS, confluent-kafka-go, confluent-kafka-dotnet, Schema Registry, and
//! Debezium.
//!
//! Opt-in with `CAMUS_ECOSYSTEM=1`; the first run downloads the Kafka
//! distribution into `target/kafka-dist`. A JDK is required (`JAVA_HOME`, or
//! Homebrew's `openjdk@21`), `node`/`npm` for KafkaJS, Go and librdkafka for
//! confluent-kafka-go, and the .NET SDK for confluent-kafka-dotnet. Schema
//! Registry and Debezium run in Docker and need the broker on a non-loopback
//! address, so they are a further opt-in: `CAMUS_ECOSYSTEM_DOCKER=1`.

use crate::support;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use support::{kafka_addr, single, Node, Opts};

const KAFKA: &str = "kafka_2.13-4.4.0";

fn enabled() -> bool {
    let on = std::env::var("CAMUS_ECOSYSTEM").ok().as_deref() == Some("1");
    if !on {
        eprintln!("skipping ecosystem test; set CAMUS_ECOSYSTEM=1");
    }
    on
}

fn target() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target")
}

/// The unpacked Apache Kafka distribution, downloaded on first use.
fn dist() -> PathBuf {
    let root = target().join("kafka-dist");
    let home = root.join(KAFKA);
    if home.join("bin/kafka-topics.sh").is_file() {
        return home;
    }
    std::fs::create_dir_all(&root).unwrap();
    let archive = root.join("kafka.tgz");
    let fetched = Command::new("curl")
        .args(["-sfL", "-o"])
        .arg(&archive)
        .arg(format!(
            "https://archive.apache.org/dist/kafka/4.4.0/{KAFKA}.tgz"
        ))
        .status()
        .unwrap();
    assert!(fetched.success(), "download failed");
    let unpacked = Command::new("tar")
        .arg("-xzf")
        .arg(&archive)
        .arg("-C")
        .arg(&root)
        .status()
        .unwrap();
    assert!(unpacked.success(), "unpack failed");
    home
}

fn java_home() -> String {
    if let Ok(home) = std::env::var("JAVA_HOME") {
        if !home.is_empty() {
            return home;
        }
    }
    if let Ok(output) = Command::new("java")
        .args(["-XshowSettings:properties", "-version"])
        .output()
    {
        let text = String::from_utf8_lossy(&output.stderr);
        for line in text.lines() {
            if let Some(home) = line.trim().strip_prefix("java.home = ") {
                return home.to_string();
            }
        }
    }
    "/opt/homebrew/opt/openjdk@21".into()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Run a distribution script and return its combined output. Fails the test
/// on a non-zero exit unless `allow_failure`.
fn tool(script: &str, args: &[&str], stdin: Option<&str>, allow_failure: bool) -> String {
    let mut command = Command::new(dist().join("bin").join(script));
    command
        .args(args)
        .env("JAVA_HOME", java_home())
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    if let Some(input) = stdin {
        use std::io::Write;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
    }
    let output: Output = child.wait_with_output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        allow_failure || output.status.success(),
        "{script} {args:?} failed:\n{text}"
    );
    text
}

/// A long-running distribution process, stopped when dropped.
struct Background(Child);

impl Background {
    fn start(script: &str, args: &[&str], dir: &Path, name: &str) -> Self {
        let log = std::fs::File::create(dir.join(format!("{name}.log"))).unwrap();
        let child = Command::new(dist().join("bin").join(script))
            .args(args)
            .env("JAVA_HOME", java_home())
            .env("LOG_DIR", dir.join(format!("{name}-logs")))
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        Self(child)
    }
}

impl Background {
    /// A Camus broker listening on every interface and advertising
    /// `host.docker.internal`, for clients in containers.
    fn broker(dir: &Path, port: u16, http_port: u16) -> Self {
        let log = std::fs::File::create(dir.join("broker.log")).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_camus-broker"))
            .env("CAMUS_WAL_SHARDS", "voters")
            .args(["--node-id", "1", "--http-addr"])
            .arg(format!("127.0.0.1:{http_port}"))
            .arg("--kafka-addr")
            .arg(format!("0.0.0.0:{port}"))
            .arg("--advertised-addr")
            .arg(format!("host.docker.internal:{port}"))
            .args(["--allow-non-loopback", "--dev-plaintext", "--data-dir"])
            .arg(dir.join("data"))
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        std::thread::sleep(Duration::from_secs(2));
        Self(child)
    }
}

impl Drop for Background {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for(what: &str, within: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + within;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn broker(dir: &Path) -> (Node, String) {
    let node = single(dir, Opts::default());
    let addr = kafka_addr(&node);
    (node, addr)
}

#[test]
fn cli_tools_manage_topics_groups_configs_and_records() {
    if !enabled() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let (_node, bootstrap) = broker(dir.path());
    let b = bootstrap.as_str();
    let created = tool(
        "kafka-topics.sh",
        &[
            "--bootstrap-server",
            b,
            "--create",
            "--topic",
            "cli",
            "--partitions",
            "3",
            "--config",
            "cleanup.policy=compact",
        ],
        None,
        false,
    );
    assert!(created.contains("Created topic cli"), "{created}");
    let described = tool(
        "kafka-topics.sh",
        &["--bootstrap-server", b, "--describe", "--topic", "cli"],
        None,
        false,
    );
    assert!(described.contains("PartitionCount: 3"), "{described}");
    let configs = tool(
        "kafka-configs.sh",
        &[
            "--bootstrap-server",
            b,
            "--entity-type",
            "topics",
            "--entity-name",
            "cli",
            "--describe",
        ],
        None,
        false,
    );
    assert!(configs.contains("cleanup.policy=compact"), "{configs}");
    tool(
        "kafka-configs.sh",
        &[
            "--bootstrap-server",
            b,
            "--entity-type",
            "topics",
            "--entity-name",
            "cli",
            "--alter",
            "--add-config",
            "retention.ms=60000",
        ],
        None,
        false,
    );
    let broker_configs = tool(
        "kafka-configs.sh",
        &[
            "--bootstrap-server",
            b,
            "--entity-type",
            "brokers",
            "--entity-name",
            "1",
            "--describe",
            "--all",
        ],
        None,
        false,
    );
    assert!(
        broker_configs.contains("message.max.bytes=1048588"),
        "{broker_configs}"
    );

    tool(
        "kafka-console-producer.sh",
        &[
            "--bootstrap-server",
            b,
            "--topic",
            "cli",
            "--reader-property",
            "parse.key=true",
            "--reader-property",
            "key.separator=:",
        ],
        Some("k1:v1\nk2:v2\n"),
        false,
    );
    let consumed = tool(
        "kafka-console-consumer.sh",
        &[
            "--bootstrap-server",
            b,
            "--topic",
            "cli",
            "--from-beginning",
            "--group",
            "cli-group",
            "--max-messages",
            "2",
            "--timeout-ms",
            "20000",
        ],
        None,
        false,
    );
    assert!(
        consumed.contains("v1") && consumed.contains("v2"),
        "{consumed}"
    );
    let producers = tool(
        "kafka-transactions.sh",
        &[
            "--bootstrap-server",
            b,
            "describe-producers",
            "--topic",
            "cli",
            "--partition",
            "0",
        ],
        None,
        false,
    );
    assert!(
        producers.contains("ProducerId") || producers.contains("producer"),
        "{producers}"
    );
    let groups = tool(
        "kafka-consumer-groups.sh",
        &[
            "--bootstrap-server",
            b,
            "--describe",
            "--group",
            "cli-group",
        ],
        None,
        false,
    );
    assert!(
        groups.contains("cli-group") && groups.contains("cli"),
        "{groups}"
    );
    let offsets = tool(
        "kafka-get-offsets.sh",
        &["--bootstrap-server", b, "--topic", "cli"],
        None,
        false,
    );
    assert!(offsets.contains("cli:0:"), "{offsets}");
    let plan = dir.path().join("delete.json");
    std::fs::write(
        &plan,
        r#"{"partitions":[{"topic":"cli","partition":0,"offset":0}],"version":1}"#,
    )
    .unwrap();
    let deleted = tool(
        "kafka-delete-records.sh",
        &[
            "--bootstrap-server",
            b,
            "--offset-json-file",
            plan.to_str().unwrap(),
        ],
        None,
        false,
    );
    assert!(deleted.contains("low_watermark: 0"), "{deleted}");
    let dirs = tool(
        "kafka-log-dirs.sh",
        &["--bootstrap-server", b, "--describe"],
        None,
        false,
    );
    assert!(dirs.contains("s3://"), "{dirs}");
    tool(
        "kafka-acls.sh",
        &[
            "--bootstrap-server",
            b,
            "--add",
            "--allow-principal",
            "User:bob",
            "--operation",
            "Read",
            "--topic",
            "acl-only",
        ],
        None,
        false,
    );
    let acls = tool(
        "kafka-acls.sh",
        &["--bootstrap-server", b, "--list"],
        None,
        false,
    );
    assert!(acls.contains("User:bob"), "{acls}");
    tool(
        "kafka-transactions.sh",
        &["--bootstrap-server", b, "list"],
        None,
        false,
    );
    let elected = tool(
        "kafka-leader-election.sh",
        &[
            "--bootstrap-server",
            b,
            "--election-type",
            "PREFERRED",
            "--all-topic-partitions",
        ],
        None,
        false,
    );
    assert!(
        elected.contains("Valid replica already elected"),
        "{elected}"
    );
    let versions = tool(
        "kafka-broker-api-versions.sh",
        &["--bootstrap-server", b],
        None,
        false,
    );
    assert!(versions.contains("Produce(0)"), "{versions}");
    tool(
        "kafka-consumer-groups.sh",
        &["--bootstrap-server", b, "--delete", "--group", "cli-group"],
        None,
        false,
    );
    tool(
        "kafka-topics.sh",
        &["--bootstrap-server", b, "--delete", "--topic", "cli"],
        None,
        false,
    );
}

#[test]
fn connect_copies_through_file_connectors_and_resumes() {
    if !enabled() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let (_node, bootstrap) = broker(dir.path());
    let rest = free_port();
    let properties = dir.path().join("connect.properties");
    std::fs::write(
        &properties,
        format!(
            "bootstrap.servers={bootstrap}\n\
             group.id=camus-connect\n\
             key.converter=org.apache.kafka.connect.storage.StringConverter\n\
             value.converter=org.apache.kafka.connect.storage.StringConverter\n\
             config.storage.topic=connect-configs\n\
             offset.storage.topic=connect-offsets\n\
             status.storage.topic=connect-status\n\
             config.storage.replication.factor=1\n\
             offset.storage.replication.factor=1\n\
             status.storage.replication.factor=1\n\
             listeners=http://127.0.0.1:{rest}\n\
             plugin.path={}\n\
             offset.flush.interval.ms=500\n",
            dist().join("libs/connect-file-4.4.0.jar").display()
        ),
    )
    .unwrap();
    let input = dir.path().join("in.txt");
    let output = dir.path().join("out.txt");
    std::fs::write(&input, "line-1\nline-2\nline-3\n").unwrap();
    let base = format!("http://127.0.0.1:{rest}");
    let http = reqwest::blocking::Client::new();
    let ready = |http: &reqwest::blocking::Client| {
        http.get(format!("{base}/connectors"))
            .send()
            .is_ok_and(|response| response.status().is_success())
    };
    let lines = || {
        std::fs::read_to_string(&output)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    {
        let _worker = Background::start(
            "connect-distributed.sh",
            &[properties.to_str().unwrap()],
            dir.path(),
            "connect",
        );
        wait_for("Connect REST", Duration::from_secs(60), || ready(&http));
        let configs = tool(
            "kafka-configs.sh",
            &[
                "--bootstrap-server",
                &bootstrap,
                "--entity-type",
                "topics",
                "--entity-name",
                "connect-configs",
                "--describe",
            ],
            None,
            false,
        );
        assert!(configs.contains("cleanup.policy=compact"), "{configs}");
        for (name, class, file, field) in [
            ("source", "FileStreamSource", &input, "topic"),
            ("sink", "FileStreamSink", &output, "topics"),
        ] {
            let body = serde_json::json!({
                "connector.class": class,
                "file": file.to_str().unwrap(),
                field: "lines",
                "tasks.max": "1",
            });
            let response = http
                .put(format!("{base}/connectors/{name}/config"))
                .json(&body)
                .send()
                .unwrap();
            assert!(
                response.status().is_success(),
                "{}",
                response.text().unwrap()
            );
        }
        wait_for("the sink file", Duration::from_secs(60), || {
            lines().len() >= 3
        });
        // Give the source time to commit its offset before the restart.
        std::thread::sleep(Duration::from_secs(3));
    }
    std::fs::write(&input, "line-1\nline-2\nline-3\nline-4\n").unwrap();
    let _worker = Background::start(
        "connect-distributed.sh",
        &[properties.to_str().unwrap()],
        dir.path(),
        "connect-again",
    );
    wait_for("the resumed sink", Duration::from_secs(60), || {
        lines().len() >= 4
    });
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(lines(), vec!["line-1", "line-2", "line-3", "line-4"]);
}

#[test]
fn streams_counts_words_exactly_once() {
    if !enabled() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let (_node, bootstrap) = broker(dir.path());
    let classes = dir.path().join("classes");
    std::fs::create_dir_all(&classes).unwrap();
    let classpath = format!("{}/*", dist().join("libs").display());
    let compiled = Command::new(format!("{}/bin/javac", java_home()))
        .args(["-proc:none", "-cp", &classpath, "-d"])
        .arg(&classes)
        .arg(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/ecosystem/WordCount.java"))
        .status()
        .unwrap();
    assert!(compiled.success());
    for topic in ["words-in", "words-out"] {
        tool(
            "kafka-topics.sh",
            &[
                "--bootstrap-server",
                &bootstrap,
                "--create",
                "--topic",
                topic,
                "--partitions",
                "2",
            ],
            None,
            false,
        );
    }
    let log = std::fs::File::create(dir.path().join("streams.log")).unwrap();
    let mut app = Command::new(format!("{}/bin/java", java_home()))
        .arg("-cp")
        .arg(format!("{}:{classpath}", classes.display()))
        .args(["WordCount", &bootstrap, "camus-wordcount"])
        .arg(dir.path().join("state"))
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_secs(8));
    tool(
        "kafka-console-producer.sh",
        &["--bootstrap-server", &bootstrap, "--topic", "words-in"],
        Some("the cat\nthe dog\nthe end\n"),
        false,
    );
    let mut counts = std::collections::BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    while counts.get("the").map(String::as_str) != Some("3") {
        assert!(
            Instant::now() < deadline,
            "counts never settled: {counts:?}"
        );
        let out = tool(
            "kafka-console-consumer.sh",
            &[
                "--bootstrap-server",
                &bootstrap,
                "--topic",
                "words-out",
                "--from-beginning",
                "--isolation-level",
                "read_committed",
                "--formatter-property",
                "print.key=true",
                "--timeout-ms",
                "5000",
            ],
            None,
            true,
        );
        for line in out.lines() {
            if let Some((word, count)) = line.split_once('\t') {
                counts.insert(word.to_string(), count.to_string());
            }
        }
    }
    let _ = app.kill();
    let _ = app.wait();
    assert_eq!(counts.get("cat").map(String::as_str), Some("1"));
    assert_eq!(counts.get("dog").map(String::as_str), Some("1"));
}

type Res<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn path_str(path: &Path) -> Res<&str> {
    path.to_str()
        .ok_or_else(|| format!("{} is not UTF-8", path.display()).into())
}

/// Like [`wait_for`], for a check that can fail.
fn wait_until(what: &str, within: Duration, mut done: impl FnMut() -> Res<bool>) -> Res {
    let deadline = Instant::now() + within;
    while !done()? {
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    Ok(())
}

/// A single-node Apache Kafka 4.4.0 in KRaft mode, and its bootstrap address.
fn apache_kafka(dir: &Path) -> Res<(Background, String)> {
    let (client, controller) = (free_port(), free_port());
    let bootstrap = format!("127.0.0.1:{client}");
    let properties = dir.join("server.properties");
    std::fs::write(
        &properties,
        format!(
            "process.roles=broker,controller\n\
             node.id=1\n\
             controller.quorum.voters=1@127.0.0.1:{controller}\n\
             listeners=PLAINTEXT://{bootstrap},CONTROLLER://127.0.0.1:{controller}\n\
             advertised.listeners=PLAINTEXT://{bootstrap}\n\
             controller.listener.names=CONTROLLER\n\
             listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT\n\
             log.dirs={}\n\
             offsets.topic.replication.factor=1\n\
             transaction.state.log.replication.factor=1\n\
             transaction.state.log.min.isr=1\n\
             share.coordinator.state.topic.replication.factor=1\n\
             share.coordinator.state.topic.min.isr=1\n",
            dir.join("apache-data").display()
        ),
    )?;
    let properties = path_str(&properties)?;
    let cluster = tool("kafka-storage.sh", &["random-uuid"], None, false);
    let cluster = cluster
        .lines()
        .last()
        .ok_or("kafka-storage.sh printed no cluster id")?
        .trim()
        .to_string();
    tool(
        "kafka-storage.sh",
        &["format", "-t", &cluster, "-c", properties],
        None,
        false,
    );
    let apache = Background::start("kafka-server-start.sh", &[properties], dir, "apache");
    wait_for("Apache Kafka", Duration::from_secs(60), || {
        !tool(
            "kafka-topics.sh",
            &["--bootstrap-server", &bootstrap, "--list"],
            None,
            true,
        )
        .contains("Exception")
    });
    Ok((apache, bootstrap))
}

/// The records `o1`, `o2`, ... that a console consumer printed.
fn records(out: &str) -> Vec<String> {
    out.lines()
        .map(str::trim)
        .filter(|line| {
            line.strip_prefix('o')
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        })
        .map(str::to_string)
        .collect()
}

/// The sum of `group`'s committed offsets on `topic`, from
/// `kafka-consumer-groups.sh --describe`.
fn committed(bootstrap: &str, group: &str, topic: &str) -> Res<i64> {
    let out = tool(
        "kafka-consumer-groups.sh",
        &[
            "--bootstrap-server",
            bootstrap,
            "--describe",
            "--group",
            group,
        ],
        None,
        true,
    );
    let mut sum = 0;
    for line in out.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if let [g, t, _partition, current, ..] = fields.as_slice() {
            if *g == group && *t == topic && *current != "-" {
                sum += current.parse::<i64>()?;
            }
        }
    }
    Ok(sum)
}

/// Copy `invoices` from `source` to `target` with MirrorMaker 2 in dedicated
/// mode, each given as `(alias, bootstrap)`. Checks that the records arrive,
/// that the checkpoint connector translates group `billing`'s committed
/// offsets onto the target, and that the group, failed over to the target,
/// reads only what it had not read on the source.
fn mirror_and_fail_over(dir: &Path, source: (&str, &str), target: (&str, &str)) -> Res {
    let (from, source_addr) = source;
    let (to, target_addr) = target;
    tool(
        "kafka-topics.sh",
        &[
            "--bootstrap-server",
            source_addr,
            "--create",
            "--topic",
            "invoices",
            "--partitions",
            "2",
        ],
        None,
        false,
    );
    tool(
        "kafka-console-producer.sh",
        &["--bootstrap-server", source_addr, "--topic", "invoices"],
        Some("o1\no2\no3\no4\no5\no6\n"),
        false,
    );
    let read = tool(
        "kafka-console-consumer.sh",
        &[
            "--bootstrap-server",
            source_addr,
            "--topic",
            "invoices",
            "--group",
            "billing",
            "--from-beginning",
            "--max-messages",
            "6",
            "--timeout-ms",
            "30000",
        ],
        None,
        false,
    );
    assert_eq!(records(&read).len(), 6, "{read}");
    assert_eq!(committed(source_addr, "billing", "invoices")?, 6);

    let config = dir.join("mm2.properties");
    std::fs::write(
        &config,
        format!(
            "clusters={from}, {to}\n\
             {from}.bootstrap.servers={source_addr}\n\
             {to}.bootstrap.servers={target_addr}\n\
             {from}->{to}.enabled=true\n\
             {from}->{to}.topics=invoices\n\
             {from}->{to}.groups=billing\n\
             replication.factor=1\n\
             checkpoints.topic.replication.factor=1\n\
             heartbeats.topic.replication.factor=1\n\
             offset-syncs.topic.replication.factor=1\n\
             offset.storage.replication.factor=1\n\
             status.storage.replication.factor=1\n\
             config.storage.replication.factor=1\n\
             sync.topic.acls.enabled=false\n\
             offset.lag.max=0\n\
             emit.checkpoints.interval.seconds=1\n\
             sync.group.offsets.enabled=true\n\
             sync.group.offsets.interval.seconds=1\n\
             refresh.groups.interval.seconds=1\n\
             refresh.topics.interval.seconds=1\n"
        ),
    )?;
    let _mirror = Background::start(
        "connect-mirror-maker.sh",
        &[path_str(&config)?],
        dir,
        "mirror",
    );
    let mirrored = format!("{from}.invoices");
    let mut seen = Vec::new();
    wait_until("mirrored records", Duration::from_secs(120), || {
        let out = tool(
            "kafka-console-consumer.sh",
            &[
                "--bootstrap-server",
                target_addr,
                "--topic",
                &mirrored,
                "--from-beginning",
                "--timeout-ms",
                "5000",
            ],
            None,
            true,
        );
        seen = records(&out);
        Ok(seen.len() >= 6)
    })?;
    seen.sort();
    assert_eq!(seen, ["o1", "o2", "o3", "o4", "o5", "o6"]);

    wait_until("translated group offsets", Duration::from_secs(120), || {
        Ok(committed(target_addr, "billing", &mirrored)? == 6)
    })?;
    let topics = tool(
        "kafka-topics.sh",
        &["--bootstrap-server", target_addr, "--list"],
        None,
        false,
    );
    let checkpoints = format!("{from}.checkpoints.internal");
    assert!(topics.lines().any(|t| t.trim() == checkpoints), "{topics}");
    assert!(topics.lines().any(|t| t.trim() == "heartbeats"), "{topics}");

    // Records produced after the failover point reach the target, and the
    // group resumes there at the translated offsets.
    tool(
        "kafka-console-producer.sh",
        &["--bootstrap-server", source_addr, "--topic", "invoices"],
        Some("o7\no8\n"),
        false,
    );
    let mut resumed = Vec::new();
    wait_until("records after failover", Duration::from_secs(120), || {
        let out = tool(
            "kafka-console-consumer.sh",
            &[
                "--bootstrap-server",
                target_addr,
                "--topic",
                &mirrored,
                "--group",
                "billing",
                "--consumer-property",
                "auto.offset.reset=earliest",
                "--timeout-ms",
                "5000",
            ],
            None,
            true,
        );
        resumed.extend(records(&out));
        Ok(resumed.len() >= 2)
    })?;
    resumed.sort();
    assert_eq!(resumed, ["o7", "o8"]);
    Ok(())
}

#[test]
fn mirror_maker_copies_from_apache_kafka() -> Res {
    if !enabled() {
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let (_node, camus) = broker(dir.path());
    let (_apache, apache) = apache_kafka(dir.path())?;
    mirror_and_fail_over(dir.path(), ("apache", &apache), ("camus", &camus))
}

#[test]
fn mirror_maker_copies_from_camus_to_camus() -> Res {
    if !enabled() {
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let (primary_dir, backup_dir) = (dir.path().join("primary"), dir.path().join("backup"));
    std::fs::create_dir_all(&primary_dir)?;
    std::fs::create_dir_all(&backup_dir)?;
    let (_primary, primary) = broker(&primary_dir);
    let (_backup, backup) = broker(&backup_dir);
    mirror_and_fail_over(dir.path(), ("primary", &primary), ("backup", &backup))
}

#[test]
fn mirror_maker_copies_from_camus_to_apache_kafka() -> Res {
    if !enabled() {
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let (_node, camus) = broker(dir.path());
    let (_apache, apache) = apache_kafka(dir.path())?;
    mirror_and_fail_over(dir.path(), ("camus", &camus), ("apache", &apache))
}

/// The `node_modules` directory holding KafkaJS 2, installed under
/// `target/kafkajs` when `node` cannot resolve it there. CI restores
/// `target/` from a cache that can keep the package's directory without its
/// files, so this asks `node`, not the file system.
fn kafkajs_modules() -> Res<PathBuf> {
    let modules = target().join("kafkajs");
    let node_path = modules.join("node_modules");
    let resolves = || {
        Command::new("node")
            .args(["-e", "require.resolve('kafkajs')"])
            .env("NODE_PATH", &node_path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    };
    if resolves() {
        return Ok(node_path);
    }
    match std::fs::remove_dir_all(&modules) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }
    std::fs::create_dir_all(&modules)?;
    let installed = Command::new("npm")
        .args(["install", "--silent", "--prefix"])
        .arg(&modules)
        .arg("kafkajs@2")
        .status()?;
    if !installed.success() || !resolves() {
        return Err("npm install kafkajs failed".into());
    }
    Ok(node_path)
}

#[test]
fn kafkajs_round_trips() -> Res {
    if !enabled() {
        return Ok(());
    }
    if Command::new("npm").arg("--version").output().is_err() {
        support::skipped("KafkaJS; npm is not installed");
        return Ok(());
    }
    let node_path = kafkajs_modules()?;
    let dir = tempfile::tempdir()?;
    let (_node, bootstrap) = broker(dir.path());
    let ran = Command::new("node")
        .arg(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/ecosystem/kafkajs_roundtrip.js"))
        .arg(&bootstrap)
        .env("NODE_PATH", &node_path)
        .output()?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&ran.stdout),
        String::from_utf8_lossy(&ran.stderr)
    );
    assert!(
        ran.status.success() && text.contains("kafkajs ok"),
        "{text}"
    );
    Ok(())
}

fn program(name: &str, fallbacks: &[&str]) -> Option<PathBuf> {
    if let Ok(path) = std::env::var("PATH") {
        for dir in path.split(':') {
            let candidate = PathBuf::from(dir).join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    fallbacks
        .iter()
        .map(PathBuf::from)
        .find(|path| path.is_file())
}

#[test]
fn confluent_kafka_go_round_trips() {
    if !enabled() {
        return;
    }
    let Some(go) = program("go", &["/opt/homebrew/bin/go"]) else {
        support::skipped("confluent-kafka-go; go is not installed");
        return;
    };
    let source =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/ecosystem/confluent_kafka_go");
    let pkg = Command::new("pkg-config")
        .args(["--variable=pcfiledir", "rdkafka"])
        .output();
    let mut command = Command::new(go);
    command
        .args(["run", "-tags", "dynamic", "."])
        .current_dir(&source)
        .env("CGO_ENABLED", "1");
    if let Ok(output) = pkg {
        if output.status.success() {
            let dir = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !dir.is_empty() {
                let joined = match std::env::var("PKG_CONFIG_PATH") {
                    Ok(existing) if !existing.is_empty() => format!("{dir}:{existing}"),
                    _ => dir,
                };
                command.env("PKG_CONFIG_PATH", joined);
            }
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let (_node, bootstrap) = broker(dir.path());
    let ran = command.arg(&bootstrap).output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&ran.stdout),
        String::from_utf8_lossy(&ran.stderr)
    );
    assert!(
        ran.status.success() && text.contains("confluent-kafka-go ok"),
        "{text}"
    );
}

#[test]
fn confluent_kafka_dotnet_round_trips() {
    if !enabled() {
        return;
    }
    let home = std::env::var("HOME").unwrap_or_default();
    let fallback = format!("{home}/.dotnet/dotnet");
    let Some(dotnet) = program("dotnet", &["/opt/homebrew/bin/dotnet", &fallback]) else {
        support::skipped("confluent-kafka-dotnet; dotnet is not installed");
        return;
    };
    let source =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/ecosystem/confluent_kafka_dotnet");
    let dir = tempfile::tempdir().unwrap();
    let (_node, bootstrap) = broker(dir.path());
    let ran = Command::new(dotnet)
        .args(["run", "--project"])
        .arg(&source)
        .arg("--")
        .arg(&bootstrap)
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&ran.stdout),
        String::from_utf8_lossy(&ran.stderr)
    );
    assert!(
        ran.status.success() && text.contains("confluent-kafka-dotnet ok"),
        "{text}"
    );
}

struct Container(String);

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.0])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

/// A fresh Schema Registry process. It stores nothing of its own: a restart
/// has to read `_schemas` back from the broker.
fn start_schema_registry(broker_port: u16) -> (Container, String) {
    let registry = free_port();
    let name = format!("camus-sr-{registry}");
    let started = Command::new("docker")
        .args([
            "run",
            "-d",
            "--rm",
            "--name",
            &name,
            "--add-host",
            "host.docker.internal:host-gateway",
            "-p",
        ])
        .arg(format!("{registry}:8081"))
        .args([
            "-e",
            "SCHEMA_REGISTRY_HOST_NAME=localhost",
            "-e",
            "SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081",
            "-e",
        ])
        .arg(format!(
            "SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=PLAINTEXT://host.docker.internal:{broker_port}"
        ))
        .args([
            "-e",
            "SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR=1",
            "confluentinc/cp-schema-registry:latest",
        ])
        .output()
        .unwrap();
    assert!(
        started.status.success(),
        "docker run schema-registry failed: {}",
        String::from_utf8_lossy(&started.stderr)
    );
    (Container(name), format!("http://127.0.0.1:{registry}"))
}

fn schema_registry_ready(http: &reqwest::blocking::Client, base: &str) {
    wait_for("Schema Registry", Duration::from_secs(120), || {
        http.get(format!("{base}/subjects"))
            .send()
            .is_ok_and(|response| response.status().is_success())
    });
}

/// Schema Registry in Docker. The container reaches the broker through
/// `host.docker.internal`, so the broker listens on every interface and
/// advertises that name. The registry is then thrown away and a new one must
/// load the same schema id from `_schemas`. Opt-in: `CAMUS_ECOSYSTEM_DOCKER=1`.
#[test]
fn schema_registry_stores_a_schema() {
    if !enabled() {
        return;
    }
    if std::env::var("CAMUS_ECOSYSTEM_DOCKER").ok().as_deref() != Some("1") {
        support::skipped("Schema Registry; set CAMUS_ECOSYSTEM_DOCKER=1");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let http_port = free_port();
    let _broker = Background::broker(dir.path(), port, http_port);
    let http = reqwest::blocking::Client::new();
    let init = http
        .post(format!("http://127.0.0.1:{http_port}/admin/init"))
        .json(&serde_json::json!([{"id": 1, "addr": format!("127.0.0.1:{http_port}")}]))
        .send()
        .unwrap();
    let init_status = init.status();
    assert!(init_status.is_success(), "{}", init.text().unwrap());

    let (container, base) = start_schema_registry(port);
    schema_registry_ready(&http, &base);
    let registered = http
        .post(format!("{base}/subjects/orders-value/versions"))
        .header("Content-Type", "application/vnd.schemaregistry.v1+json")
        .body(r#"{"schema":"{\"type\":\"string\"}"}"#)
        .send()
        .unwrap();
    let registered_status = registered.status();
    let registered_body = registered.text().unwrap();
    assert!(registered_status.is_success(), "{registered_body}");
    let schema_id = serde_json::from_str::<serde_json::Value>(&registered_body).unwrap()["id"]
        .as_i64()
        .expect("schema id");
    drop(container);

    let (_restarted, base) = start_schema_registry(port);
    schema_registry_ready(&http, &base);
    let loaded = http
        .get(format!("{base}/subjects/orders-value/versions/latest"))
        .send()
        .unwrap();
    let loaded_status = loaded.status();
    let loaded_body = loaded.text().unwrap();
    assert!(loaded_status.is_success(), "{loaded_body}");
    let loaded: serde_json::Value = serde_json::from_str(&loaded_body).unwrap();
    assert_eq!(loaded["id"].as_i64(), Some(schema_id), "{loaded}");
    // Schema Registry stores the canonical Avro form, not the object we posted.
    assert_eq!(loaded["schema"].as_str(), Some("\"string\""), "{loaded}");
    assert_eq!(loaded["schemaType"].as_str(), Some("AVRO"), "{loaded}");
}

type Fallible = Result<(), Box<dyn std::error::Error>>;

/// The values a `read_committed` reader sees in a topic [`write_txn_topic`]
/// wrote, in order.
const COMMITTED: [&str; 5] = ["c1", "c2", "c3", "c4", "o1"];

/// Every value [`write_txn_topic`] writes, committed or aborted.
const WRITTEN: [&str; 9] = ["c1", "c2", "c3", "a1", "a2", "c4", "a3", "o1", "a4"];

/// Create `topic` with one partition and write commit, abort, commit, abort,
/// commit, abort to it with `TxnMarkers.java`, which also checks the Java
/// consumer against it (ADR 0021).
fn write_txn_topic(dir: &Path, bootstrap: &str, topic: &str) -> Fallible {
    tool(
        "kafka-topics.sh",
        &[
            "--bootstrap-server",
            bootstrap,
            "--create",
            "--topic",
            topic,
            "--partitions",
            "1",
        ],
        None,
        false,
    );
    let classes = dir.join("txn-classes");
    std::fs::create_dir_all(&classes)?;
    let classpath = format!("{}/*", dist().join("libs").display());
    let compiled = Command::new(format!("{}/bin/javac", java_home()))
        .args(["-proc:none", "-cp", &classpath, "-d"])
        .arg(&classes)
        .arg(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/ecosystem/TxnMarkers.java"))
        .status()?;
    if !compiled.success() {
        return Err("javac TxnMarkers failed".into());
    }
    let ran = Command::new(format!("{}/bin/java", java_home()))
        .arg("-cp")
        .arg(format!("{}:{classpath}", classes.display()))
        .args(["TxnMarkers", bootstrap, topic, &format!("{topic}-java")])
        .output()?;
    let text = String::from_utf8_lossy(&ran.stdout);
    if !ran.status.success() || !text.contains("txn markers ok") {
        return Err(format!("{text}{}", String::from_utf8_lossy(&ran.stderr)).into());
    }
    Ok(())
}

/// Camus stores no transaction markers. A `read_committed` fetch puts an
/// abort marker in place of each aborted batch, so kafka-clients,
/// librdkafka, and KafkaJS skip aborted ranges and reach the end offset as
/// they do on Kafka.
#[test]
fn clients_read_a_transactional_topic_without_stored_markers() -> Fallible {
    if !enabled() {
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let (_node, bootstrap) = broker(dir.path());
    write_txn_topic(dir.path(), &bootstrap, "txn-markers")?;
    let committed = COMMITTED.join(",");

    let printed = tool(
        "kafka-console-consumer.sh",
        &[
            "--bootstrap-server",
            &bootstrap,
            "--topic",
            "txn-markers",
            "--from-beginning",
            "--isolation-level",
            "read_committed",
            "--formatter-property",
            "print.offset=true",
            "--max-messages",
            "5",
            "--timeout-ms",
            "20000",
        ],
        None,
        false,
    );
    let records: Vec<&str> = printed
        .lines()
        .filter(|line| line.starts_with("Offset:"))
        .collect();
    // Kafka would put each record one offset later per marker before it.
    assert_eq!(
        records,
        [
            "Offset:0\tc1",
            "Offset:1\tc2",
            "Offset:2\tc3",
            "Offset:5\tc4",
            "Offset:7\to1"
        ],
        "{printed}"
    );

    match program("go", &["/opt/homebrew/bin/go"]) {
        Some(go) => {
            let mut command = Command::new(go);
            command
                .args(["run", "-tags", "dynamic", "./txnmarkers"])
                .args([bootstrap.as_str(), "txn-markers", committed.as_str()])
                .current_dir(
                    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                        .join("tests/ecosystem/confluent_kafka_go"),
                )
                .env("CGO_ENABLED", "1");
            let pkg = Command::new("pkg-config")
                .args(["--variable=pcfiledir", "rdkafka"])
                .output()?;
            let pc_dir = String::from_utf8_lossy(&pkg.stdout).trim().to_string();
            if pkg.status.success() && !pc_dir.is_empty() {
                let joined = match std::env::var("PKG_CONFIG_PATH") {
                    Ok(existing) if !existing.is_empty() => format!("{pc_dir}:{existing}"),
                    _ => pc_dir,
                };
                command.env("PKG_CONFIG_PATH", joined);
            }
            let ran = command.output()?;
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&ran.stdout),
                String::from_utf8_lossy(&ran.stderr)
            );
            assert!(
                ran.status.success() && text.contains("librdkafka txn markers ok"),
                "{text}"
            );
        }
        None => support::skipped("librdkafka transaction reader; go is not installed"),
    }

    if Command::new("npm").arg("--version").output().is_err() {
        support::skipped("KafkaJS transaction reader; npm is not installed");
        return Ok(());
    }
    let node_path = kafkajs_modules()?;
    let ran = Command::new("node")
        .arg(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("tests/ecosystem/kafkajs_txn_markers.js"),
        )
        .args([bootstrap.as_str(), "txn-markers", committed.as_str()])
        .env("NODE_PATH", &node_path)
        .output()?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&ran.stdout),
        String::from_utf8_lossy(&ran.stderr)
    );
    assert!(
        ran.status.success() && text.contains("kafkajs txn markers ok"),
        "{text}"
    );
    Ok(())
}

/// MirrorMaker 2 reading a transactional topic from Camus with a
/// `read_committed` source consumer copies the committed records only.
#[test]
fn mirror_maker_copies_only_committed_records_from_camus() -> Fallible {
    if !enabled() {
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let source_dir = dir.path().join("source");
    let target_dir = dir.path().join("target");
    std::fs::create_dir_all(&source_dir)?;
    std::fs::create_dir_all(&target_dir)?;
    let (_source, source) = broker(&source_dir);
    let (_target, downstream) = broker(&target_dir);
    write_txn_topic(&source_dir, &source, "payments")?;
    let config = dir.path().join("mm2-txn.properties");
    std::fs::write(
        &config,
        format!(
            "clusters=upstream, downstream\n\
             upstream.bootstrap.servers={source}\n\
             downstream.bootstrap.servers={downstream}\n\
             upstream->downstream.enabled=true\n\
             upstream->downstream.topics=payments\n\
             upstream.consumer.isolation.level=read_committed\n\
             replication.factor=1\n\
             checkpoints.topic.replication.factor=1\n\
             heartbeats.topic.replication.factor=1\n\
             offset-syncs.topic.replication.factor=1\n\
             offset.storage.replication.factor=1\n\
             status.storage.replication.factor=1\n\
             config.storage.replication.factor=1\n\
             sync.topic.acls.enabled=false\n"
        ),
    )?;
    let config = config.to_str().ok_or("config path")?;
    let _mirror = Background::start("connect-mirror-maker.sh", &[config], dir.path(), "mirror");
    let mut seen = Vec::new();
    wait_for("mirrored transaction", Duration::from_secs(120), || {
        let out = tool(
            "kafka-console-consumer.sh",
            &[
                "--bootstrap-server",
                &downstream,
                "--topic",
                "upstream.payments",
                "--from-beginning",
                "--timeout-ms",
                "5000",
            ],
            None,
            true,
        );
        seen = out
            .lines()
            .filter(|line| WRITTEN.contains(line))
            .map(str::to_string)
            .collect();
        seen.len() >= COMMITTED.len()
    });
    seen.sort();
    let mut want: Vec<String> = COMMITTED.iter().map(|value| value.to_string()).collect();
    want.sort();
    assert_eq!(seen, want, "MirrorMaker copied an aborted record");
    Ok(())
}

/// Debezium release whose Connect worker and sample databases the tests use.
const DEBEZIUM: &str = "3.7.1.Final";

/// Run `docker` and return its stdout, or an error carrying its stderr.
fn docker(args: &[&str]) -> Res<String> {
    let output = Command::new("docker").args(args).output()?;
    if !output.status.success() {
        return Err(format!(
            "docker {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(String::from_utf8(output.stdout)?)
}

/// Poll `done` every half second until it holds or `within` runs out.
fn poll(what: &str, within: Duration, mut done: impl FnMut() -> Res<bool>) -> Res<()> {
    let deadline = Instant::now() + within;
    while !done()? {
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    Ok(())
}

/// A Docker network, removed when dropped. Declare it before the containers
/// on it so they are dropped first.
struct Network(String);

impl Drop for Network {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["network", "rm", &self.0])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

/// A Camus broker for containers, initialised, plus the network the
/// databases and the Connect worker share.
struct DebeziumSetup {
    _dir: tempfile::TempDir,
    _broker: Background,
    port: u16,
    network: Network,
}

impl DebeziumSetup {
    fn start() -> Res<Self> {
        let dir = tempfile::tempdir()?;
        let port = free_port();
        let http_port = free_port();
        let broker = Background::broker(dir.path(), port, http_port);
        let init = reqwest::blocking::Client::new()
            .post(format!("http://127.0.0.1:{http_port}/admin/init"))
            .json(&serde_json::json!([{"id": 1, "addr": format!("127.0.0.1:{http_port}")}]))
            .send()?;
        if !init.status().is_success() {
            return Err(format!("init failed: {}", init.text()?).into());
        }
        let name = format!("camus-dbz-{port}");
        docker(&["network", "create", &name])?;
        Ok(Self {
            _dir: dir,
            _broker: broker,
            port,
            network: Network(name),
        })
    }

    fn bootstrap(&self) -> String {
        format!("host.docker.internal:{}", self.port)
    }

    /// The Debezium sample Postgres (`inventory` schema, `wal_level=logical`).
    fn postgres(&self) -> Res<Container> {
        let name = format!("{}-postgres", self.network.0);
        docker(&[
            "run",
            "-d",
            "--rm",
            "--name",
            &name,
            "--network",
            &self.network.0,
            "--network-alias",
            "postgres",
            "-e",
            "POSTGRES_USER=postgres",
            "-e",
            "POSTGRES_PASSWORD=postgres",
            &format!("quay.io/debezium/example-postgres:{DEBEZIUM}"),
        ])?;
        let container = Container(name);
        poll("Postgres", Duration::from_secs(120), || {
            Ok(Command::new("docker")
                .args(["exec", &container.0, "pg_isready", "-U", "postgres"])
                .output()?
                .status
                .success())
        })?;
        Ok(container)
    }

    /// The Debezium sample MySQL (`inventory` database, binlog in row mode).
    fn mysql(&self) -> Res<Container> {
        let name = format!("{}-mysql", self.network.0);
        docker(&[
            "run",
            "-d",
            "--rm",
            "--name",
            &name,
            "--network",
            &self.network.0,
            "--network-alias",
            "mysql",
            "-e",
            "MYSQL_ROOT_PASSWORD=debezium",
            "-e",
            "MYSQL_USER=mysqluser",
            "-e",
            "MYSQL_PASSWORD=mysqlpw",
            &format!("quay.io/debezium/example-mysql:{DEBEZIUM}"),
        ])?;
        let container = Container(name);
        // The image restarts mysqld once after loading `inventory`, so wait
        // for a query against it rather than for the port.
        poll("MySQL", Duration::from_secs(180), || {
            Ok(Command::new("docker")
                .args([
                    "exec",
                    &container.0,
                    "mysql",
                    "-uroot",
                    "-pdebezium",
                    "-e",
                    "SELECT COUNT(*) FROM inventory.customers",
                ])
                .output()?
                .status
                .success())
        })?;
        Ok(container)
    }

    /// A Debezium Connect worker on the shared network that reaches the
    /// broker through `host.docker.internal`. Returns the container and its
    /// REST base URL once REST answers.
    fn worker(&self, name: &str, exactly_once: bool) -> Res<(Worker, String)> {
        let rest = free_port();
        let container = format!("{}-{name}", self.network.0);
        let bootstrap = format!("BOOTSTRAP_SERVERS={}", self.bootstrap());
        let published = format!("{rest}:8083");
        let image = format!("quay.io/debezium/connect:{DEBEZIUM}");
        let mut args = vec![
            "run",
            "-d",
            "--rm",
            "--name",
            &container,
            "--network",
            &self.network.0,
            "--add-host",
            "host.docker.internal:host-gateway",
            "-p",
            &published,
            "-e",
            &bootstrap,
            "-e",
            "GROUP_ID=camus-debezium",
            "-e",
            "CONFIG_STORAGE_TOPIC=dbz-configs",
            "-e",
            "OFFSET_STORAGE_TOPIC=dbz-offsets",
            "-e",
            "STATUS_STORAGE_TOPIC=dbz-status",
            "-e",
            "OFFSET_FLUSH_INTERVAL_MS=500",
            "-e",
            "CONNECT_KEY_CONVERTER_SCHEMAS_ENABLE=false",
            "-e",
            "CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE=false",
        ];
        if exactly_once {
            args.extend(["-e", "CONNECT_EXACTLY_ONCE_SOURCE_SUPPORT=enabled"]);
        }
        args.push(&image);
        docker(&args)?;
        let worker = Worker(Container(container));
        let base = format!("http://127.0.0.1:{rest}");
        let http = reqwest::blocking::Client::new();
        poll("Connect REST", Duration::from_secs(120), || {
            Ok(http
                .get(format!("{base}/connectors"))
                .send()
                .is_ok_and(|response| response.status().is_success()))
        })?;
        Ok((worker, base))
    }
}

/// A Connect worker container. Its log is copied to
/// `target/debezium-logs/<name>.log` before the container is removed.
struct Worker(Container);

impl Drop for Worker {
    fn drop(&mut self) {
        let dir = target().join("debezium-logs");
        let Ok(output) = Command::new("docker").args(["logs", &self.0 .0]).output() else {
            return;
        };
        if std::fs::create_dir_all(&dir).is_ok() {
            let mut log = output.stdout;
            log.extend_from_slice(&output.stderr);
            let _ = std::fs::write(dir.join(format!("{}.log", self.0 .0)), log);
        }
    }
}

/// Stop a worker with SIGTERM so it commits its source offsets on the way out.
fn stop_worker(worker: Worker) -> Res<()> {
    docker(&["stop", "-t", "30", &worker.0 .0])?;
    drop(worker);
    Ok(())
}

fn put_connector(base: &str, name: &str, config: serde_json::Value) -> Res<()> {
    let response = reqwest::blocking::Client::new()
        .put(format!("{base}/connectors/{name}/config"))
        .json(&config)
        .send()?;
    if !response.status().is_success() {
        return Err(format!("connector {name}: {}", response.text()?).into());
    }
    Ok(())
}

/// The console consumer's output for every record on `topic`, read from the
/// beginning inside `worker`: one `key<TAB>value` per record, except that a
/// pretty-printed value (Debezium's schema history) spans several lines.
fn consume(worker: &Worker, bootstrap: &str, topic: &str, read_committed: bool) -> Res<String> {
    let mut args = vec![
        "exec",
        &worker.0 .0,
        "/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server",
        bootstrap,
        "--topic",
        topic,
        "--from-beginning",
        "--timeout-ms",
        "8000",
        "--formatter-property",
        "print.key=true",
        "--formatter-property",
        "key.separator=\t",
    ];
    if read_committed {
        args.extend(["--isolation-level", "read_committed"]);
    }
    // The consumer exits non-zero when it times out on a topic that does not
    // exist yet; that reads as no events.
    let output = Command::new("docker").args(&args).output()?;
    Ok(String::from_utf8(output.stdout)?)
}

/// Every record on a Debezium change topic as `(key, value)`. A tombstone's
/// value is `None`.
fn change_events(
    worker: &Worker,
    bootstrap: &str,
    topic: &str,
    read_committed: bool,
) -> Res<Vec<(String, Option<serde_json::Value>)>> {
    let mut events = Vec::new();
    for line in consume(worker, bootstrap, topic, read_committed)?.lines() {
        let Some((key, value)) = line.split_once('\t') else {
            continue;
        };
        let value = match value {
            "null" => None,
            json => Some(
                serde_json::from_str(json)
                    .map_err(|e| format!("{topic}: {e} in record {line:?}"))?,
            ),
        };
        events.push((key.to_string(), value));
    }
    Ok(events)
}

fn ops(events: &[(String, Option<serde_json::Value>)], op: &str) -> usize {
    events
        .iter()
        .filter(|(_, value)| value.as_ref().is_some_and(|v| v["op"] == op))
        .count()
}

/// Created rows whose `after` column `column` equals `value`.
fn created(events: &[(String, Option<serde_json::Value>)], column: &str, value: &str) -> usize {
    events
        .iter()
        .filter(|(_, event)| {
            event
                .as_ref()
                .is_some_and(|v| v["op"] == "c" && v["after"][column] == value)
        })
        .count()
}

fn tombstones(events: &[(String, Option<serde_json::Value>)]) -> usize {
    events.iter().filter(|(_, value)| value.is_none()).count()
}

fn psql(postgres: &Container, sql: &str) -> Res<()> {
    docker(&[
        "exec",
        &postgres.0,
        "psql",
        "-U",
        "postgres",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        sql,
    ])?;
    Ok(())
}

fn mysql_exec(mysql: &Container, sql: &str) -> Res<()> {
    docker(&[
        "exec",
        &mysql.0,
        "mysql",
        "-uroot",
        "-pdebezium",
        "inventory",
        "-e",
        sql,
    ])?;
    Ok(())
}

fn postgres_connector() -> serde_json::Value {
    serde_json::json!({
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": "postgres",
        "database.password": "postgres",
        "database.dbname": "postgres",
        "topic.prefix": "pg",
        "table.include.list": "inventory.customers",
        "plugin.name": "pgoutput",
        "slot.name": "camus",
        "tasks.max": "1",
    })
}

fn docker_ecosystem() -> bool {
    if !enabled() {
        return false;
    }
    if std::env::var("CAMUS_ECOSYSTEM_DOCKER").ok().as_deref() != Some("1") {
        support::skipped("Debezium; set CAMUS_ECOSYSTEM_DOCKER=1");
        return false;
    }
    true
}

/// Debezium's Postgres and MySQL connectors on one Connect worker: snapshot,
/// streamed insert, update, delete and tombstone, a MySQL schema change kept
/// in the schema history topic, and a worker restart that resumes from the
/// committed offsets without a second snapshot. Opt-in:
/// `CAMUS_ECOSYSTEM_DOCKER=1`.
#[test]
fn debezium_captures_postgres_and_mysql_and_resumes() -> Res<()> {
    if !docker_ecosystem() {
        return Ok(());
    }
    let setup = DebeziumSetup::start()?;
    let bootstrap = setup.bootstrap();
    let postgres = setup.postgres()?;
    let mysql = setup.mysql()?;
    let (worker, base) = setup.worker("connect", false)?;
    put_connector(&base, "pg", postgres_connector())?;
    put_connector(
        &base,
        "my",
        serde_json::json!({
            "connector.class": "io.debezium.connector.mysql.MySqlConnector",
            "database.hostname": "mysql",
            "database.port": "3306",
            "database.user": "debezium",
            "database.password": "dbz",
            "database.server.id": "184054",
            "topic.prefix": "my",
            "database.include.list": "inventory",
            "table.include.list": "inventory.customers",
            "schema.history.internal.kafka.bootstrap.servers": bootstrap,
            "schema.history.internal.kafka.topic": "my-schema-history",
            "tasks.max": "1",
        }),
    )?;

    let pg_topic = "pg.inventory.customers";
    let my_topic = "my.inventory.customers";
    for topic in [pg_topic, my_topic] {
        poll(
            &format!("the {topic} snapshot"),
            Duration::from_secs(120),
            || Ok(ops(&change_events(&worker, &bootstrap, topic, false)?, "r") >= 4),
        )?;
    }

    psql(
        &postgres,
        "INSERT INTO inventory.customers (first_name, last_name, email) \
         VALUES ('Ada', 'Lovelace', 'ada@example.com'); \
         UPDATE inventory.customers SET last_name = 'Byron' WHERE email = 'ada@example.com'; \
         DELETE FROM inventory.customers WHERE email = 'ada@example.com';",
    )?;
    mysql_exec(
        &mysql,
        "INSERT INTO customers (first_name, last_name, email) \
         VALUES ('Ada', 'Lovelace', 'ada@example.com'); \
         UPDATE customers SET last_name = 'Byron' WHERE email = 'ada@example.com'; \
         DELETE FROM customers WHERE email = 'ada@example.com'; \
         ALTER TABLE customers ADD COLUMN tier VARCHAR(16) DEFAULT 'basic'; \
         INSERT INTO customers (first_name, last_name, email, tier) \
         VALUES ('Alan', 'Turing', 'alan@example.com', 'gold');",
    )?;
    for topic in [pg_topic, my_topic] {
        poll(&format!("{topic} changes"), Duration::from_secs(60), || {
            let events = change_events(&worker, &bootstrap, topic, false)?;
            Ok(ops(&events, "d") >= 1 && tombstones(&events) >= 1)
        })?;
        let events = change_events(&worker, &bootstrap, topic, false)?;
        assert_eq!(created(&events, "email", "ada@example.com"), 1, "{topic}");
        assert_eq!(ops(&events, "u"), 1, "{topic}");
        assert_eq!(ops(&events, "d"), 1, "{topic}");
        assert_eq!(tombstones(&events), 1, "{topic}");
        // The tombstone follows the delete event, under the same key.
        let delete = events
            .iter()
            .position(|(_, v)| v.as_ref().is_some_and(|v| v["op"] == "d"))
            .ok_or("no delete event")?;
        let (key, value) = events.get(delete + 1).ok_or("no record after delete")?;
        assert!(value.is_none(), "{topic}: {value:?}");
        assert_eq!(key, &events[delete].0, "{topic}");
    }
    poll("the gold tier row", Duration::from_secs(60), || {
        Ok(created(
            &change_events(&worker, &bootstrap, my_topic, false)?,
            "tier",
            "gold",
        ) == 1)
    })?;

    // Debezium created its schema history topic: one partition, nothing
    // ever deleted, and the ALTER is in it.
    let topics = docker(&[
        "exec",
        &worker.0 .0,
        "/kafka/bin/kafka-topics.sh",
        "--bootstrap-server",
        &bootstrap,
        "--describe",
        "--topic",
        "my-schema-history",
    ])?;
    assert!(topics.contains("PartitionCount: 1"), "{topics}");
    let configs = docker(&[
        "exec",
        &worker.0 .0,
        "/kafka/bin/kafka-configs.sh",
        "--bootstrap-server",
        &bootstrap,
        "--entity-type",
        "topics",
        "--entity-name",
        "my-schema-history",
        "--describe",
        "--all",
    ])?;
    for expected in [
        "cleanup.policy=delete",
        "retention.ms=9223372036854775807",
        "retention.bytes=-1",
    ] {
        assert!(configs.contains(expected), "{expected}:\n{configs}");
    }
    // History records are pretty-printed JSON over several lines.
    let history = consume(&worker, &bootstrap, "my-schema-history", false)?;
    assert!(
        history.contains("ADD COLUMN tier"),
        "no ALTER in the schema history:\n{history}"
    );

    // Change both databases while no worker runs. The next worker resumes
    // from the committed offsets, recovers MySQL's schema (with `tier`) from
    // the history topic, and does not snapshot again.
    std::thread::sleep(Duration::from_secs(3));
    stop_worker(worker)?;
    psql(
        &postgres,
        "INSERT INTO inventory.customers (first_name, last_name, email) \
         VALUES ('Grace', 'Hopper', 'grace@example.com');",
    )?;
    mysql_exec(
        &mysql,
        "INSERT INTO customers (first_name, last_name, email, tier) \
         VALUES ('Grace', 'Hopper', 'grace@example.com', 'silver');",
    )?;
    let (worker, _base) = setup.worker("connect-again", false)?;
    poll(
        "the changes made while stopped",
        Duration::from_secs(120),
        || {
            Ok(created(
                &change_events(&worker, &bootstrap, pg_topic, false)?,
                "email",
                "grace@example.com",
            ) >= 1
                && created(
                    &change_events(&worker, &bootstrap, my_topic, false)?,
                    "tier",
                    "silver",
                ) >= 1)
        },
    )?;
    std::thread::sleep(Duration::from_secs(3));
    for topic in [pg_topic, my_topic] {
        let events = change_events(&worker, &bootstrap, topic, false)?;
        assert_eq!(ops(&events, "r"), 4, "{topic} was snapshotted again");
        assert_eq!(created(&events, "email", "grace@example.com"), 1, "{topic}");
        assert_eq!(created(&events, "email", "ada@example.com"), 1, "{topic}");
    }
    Ok(())
}

/// Debezium Postgres with exactly-once source tasks (KIP-618): the worker
/// writes records and source offsets in one transaction, and a
/// `read_committed` reader sees each change once across a restart. Opt-in:
/// `CAMUS_ECOSYSTEM_DOCKER=1`.
#[test]
fn debezium_postgres_exactly_once() -> Res<()> {
    if !docker_ecosystem() {
        return Ok(());
    }
    let setup = DebeziumSetup::start()?;
    let bootstrap = setup.bootstrap();
    let postgres = setup.postgres()?;
    let (worker, base) = setup.worker("connect-eos", true)?;
    let mut config = postgres_connector();
    config["exactly.once.support"] = "required".into();
    put_connector(&base, "pg", config)?;

    let topic = "pg.inventory.customers";
    poll("the snapshot", Duration::from_secs(120), || {
        Ok(ops(&change_events(&worker, &bootstrap, topic, true)?, "r") >= 4)
    })?;
    psql(
        &postgres,
        "INSERT INTO inventory.customers (first_name, last_name, email) \
         VALUES ('Ada', 'Lovelace', 'ada@example.com');",
    )?;
    poll("the streamed insert", Duration::from_secs(60), || {
        Ok(created(
            &change_events(&worker, &bootstrap, topic, true)?,
            "email",
            "ada@example.com",
        ) >= 1)
    })?;

    std::thread::sleep(Duration::from_secs(3));
    stop_worker(worker)?;
    psql(
        &postgres,
        "INSERT INTO inventory.customers (first_name, last_name, email) \
         VALUES ('Grace', 'Hopper', 'grace@example.com');",
    )?;
    let (worker, _base) = setup.worker("connect-eos-again", true)?;
    poll(
        "the insert made while stopped",
        Duration::from_secs(120),
        || {
            Ok(created(
                &change_events(&worker, &bootstrap, topic, true)?,
                "email",
                "grace@example.com",
            ) >= 1)
        },
    )?;
    std::thread::sleep(Duration::from_secs(3));
    let events = change_events(&worker, &bootstrap, topic, true)?;
    assert_eq!(ops(&events, "r"), 4, "snapshotted again");
    assert_eq!(created(&events, "email", "ada@example.com"), 1);
    assert_eq!(created(&events, "email", "grace@example.com"), 1);
    Ok(())
}

/// ADR 0026 step 1 with Kafka's own tools: two console share consumers
/// join one share group, `kafka-share-groups.sh` lists them as members,
/// and once they are gone their sessions expire and the group is empty.
#[test]
fn share_consumers_join_and_show_in_kafka_share_groups() -> Res {
    if !enabled() {
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let (_node, bootstrap) = broker(dir.path());
    let describe = |flag: &str| {
        tool(
            "kafka-share-groups.sh",
            &[
                "--bootstrap-server",
                &bootstrap,
                "--describe",
                "--group",
                "workers",
                flag,
            ],
            None,
            true,
        )
    };
    let rows = |out: &str| {
        out.lines()
            .filter(|line| line.starts_with("workers"))
            .count()
    };
    let consumers: Vec<Background> = (0..2)
        .map(|at| {
            Background::start(
                "kafka-console-share-consumer.sh",
                &[
                    "--bootstrap-server",
                    &bootstrap,
                    "--topic",
                    support::TOPIC,
                    "--group",
                    "workers",
                ],
                dir.path(),
                &format!("share-consumer-{at}"),
            )
        })
        .collect();
    wait_until("two share group members", Duration::from_secs(60), || {
        Ok(rows(&describe("--members")) == 2)
    })?;
    let state = describe("--state");
    if !state.contains("Stable") {
        return Err(format!("the group is not Stable: {state}").into());
    }
    drop(consumers);
    // Killed, not closed: their sessions run out after 45 seconds.
    wait_until("the members to expire", Duration::from_secs(90), || {
        Ok(describe("--state").contains("Empty"))
    })
}

/// Run `count` console share consumers of `group` on `topic` at once, each
/// stopping after 10 idle seconds, and return every record they printed.
fn share_consumers(
    bootstrap: &str,
    topic: &str,
    group: &str,
    count: usize,
) -> Res<(Vec<String>, String)> {
    let children = (0..count)
        .map(|_| {
            Command::new(dist().join("bin").join("kafka-console-share-consumer.sh"))
                .args([
                    "--bootstrap-server",
                    bootstrap,
                    "--topic",
                    topic,
                    "--group",
                    group,
                    "--timeout-ms",
                    "10000",
                ])
                .env("JAVA_HOME", java_home())
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut printed = Vec::new();
    let mut errors = String::new();
    for child in children {
        let output = child.wait_with_output()?;
        printed.extend(
            String::from_utf8_lossy(&output.stdout)
                .lines()
                .map(str::trim)
                .filter(|line| line.starts_with("job-"))
                .map(str::to_string),
        );
        errors.push_str(&String::from_utf8_lossy(&output.stderr));
    }
    Ok((printed, errors))
}

/// Kafka 4.4.0's own share tools against Camus (ADR 0026): three console
/// share consumers read every record exactly once between them, and
/// `kafka-share-groups.sh` describes, resets and deletes the group's
/// offsets.
#[test]
fn share_tools_consume_once_and_manage_offsets() -> Res {
    if !enabled() {
        return Ok(());
    }
    share_tools_case("wal")
}

/// The same on an `r2` topic, whose share state is logged in the metadata
/// group. Needs MinIO as well.
#[test]
fn share_tools_on_an_r2_topic() -> Res {
    if !enabled() {
        return Ok(());
    }
    if std::env::var("CAMUS_MINIO").ok().as_deref() != Some("1") {
        eprintln!("skipping r2 share tools; set CAMUS_MINIO=1");
        return Ok(());
    }
    share_tools_case("r2")
}

fn share_tools_case(durability: &str) -> Res {
    let dir = tempfile::tempdir()?;
    // Kafka's tool refuses `durability.mode`, a Camus-only config, so the
    // broker's default decides the topic's mode.
    let node = single(
        dir.path(),
        Opts::default().env("CAMUS_DEFAULT_DURABILITY", durability),
    );
    let bootstrap = kafka_addr(&node);
    let b = bootstrap.as_str();
    tool(
        "kafka-topics.sh",
        &[
            "--bootstrap-server",
            b,
            "--create",
            "--topic",
            "jobs",
            "--partitions",
            "1",
        ],
        None,
        false,
    );
    let produced: Vec<String> = (0..30).map(|index| format!("job-{index}")).collect();
    tool(
        "kafka-console-producer.sh",
        &["--bootstrap-server", b, "--topic", "jobs"],
        Some(&format!("{}\n", produced.join("\n"))),
        false,
    );
    tool(
        "kafka-configs.sh",
        &[
            "--bootstrap-server",
            b,
            "--entity-type",
            "groups",
            "--entity-name",
            "workers",
            "--alter",
            "--add-config",
            "share.auto.offset.reset=earliest",
        ],
        None,
        false,
    );

    let (mut read, errors) = share_consumers(b, "jobs", "workers", 3)?;
    read.sort();
    let mut want = produced.clone();
    want.sort();
    assert_eq!(
        read, want,
        "every record exactly once across the consumers:\n{errors}"
    );

    let described = tool(
        "kafka-share-groups.sh",
        &[
            "--bootstrap-server",
            b,
            "--describe",
            "--group",
            "workers",
            "--offsets",
        ],
        None,
        false,
    );
    assert!(described.contains("jobs"), "{described}");

    // The CLI refuses unless the group is empty; the consumers left as
    // they exited.
    let started = Instant::now();
    let reset = loop {
        let reset = tool(
            "kafka-share-groups.sh",
            &[
                "--bootstrap-server",
                b,
                "--reset-offsets",
                "--to-earliest",
                "--execute",
                "--group",
                "workers",
                "--topic",
                "jobs",
            ],
            None,
            true,
        );
        if !reset.contains("is not empty") || started.elapsed() > Duration::from_secs(90) {
            break reset;
        }
        std::thread::sleep(Duration::from_millis(500));
    };
    eprintln!("the group was empty after {:?}", started.elapsed());
    assert!(!reset.contains("Error"), "{reset}");
    let (mut again, errors) = share_consumers(b, "jobs", "workers", 1)?;
    again.sort();
    assert_eq!(
        again, want,
        "after a reset to earliest, everything again:\n{errors}"
    );

    let deleted = tool(
        "kafka-share-groups.sh",
        &[
            "--bootstrap-server",
            b,
            "--delete-offsets",
            "--group",
            "workers",
            "--topic",
            "jobs",
        ],
        None,
        false,
    );
    assert!(!deleted.contains("Error"), "{deleted}");
    Ok(())
}

/// Milliseconds since midnight from the perf tool's
/// `2026-12-27 23:40:11:037`.
fn perf_millis(stamp: &str) -> Res<u64> {
    let time = stamp.trim().rsplit(' ').next().ok_or("no time")?;
    let parts: Vec<u64> = time.split(':').map(str::parse).collect::<Result<_, _>>()?;
    match parts.as_slice() {
        [hours, minutes, seconds, millis] => {
            Ok(((hours * 60 + minutes) * 60 + seconds) * 1000 + millis)
        }
        _ => Err(format!("bad perf time {stamp}").into()),
    }
}

/// One `kafka-share-consumer-perf-test.sh --show-detailed-stats` run, split
/// into the wait for the first records (seconds after the tool started)
/// and the steady rate after it (records per second). Interval rows carry
/// each consumer's running count; the last row is the whole run.
fn share_perf_phases(output: &str) -> Res<(f64, f64)> {
    let rows: Vec<Vec<&str>> = output
        .lines()
        .filter(|line| line.starts_with(|c: char| c.is_ascii_digit()) && line.contains(','))
        .map(|line| line.split(',').map(str::trim).collect())
        .collect();
    let (total, intervals) = rows.split_last().ok_or("no perf rows")?;
    let (started, ended) = (perf_millis(total[0])?, perf_millis(total[1])?);
    let records: f64 = total.get(5).ok_or("short total row")?.parse()?;
    // When the first records were in hand, and how many each consumer had
    // by then.
    let mut first = u64::MAX;
    for row in intervals {
        if row.get(5).and_then(|n| n.parse::<u64>().ok()).unwrap_or(0) > 0 {
            first = first.min(perf_millis(row[1])?);
        }
    }
    if first == u64::MAX || ended <= first {
        return Ok(((ended.saturating_sub(started)) as f64 / 1000.0, 0.0));
    }
    let mut early = std::collections::HashMap::new();
    for row in intervals {
        let consumer = row
            .get(6)
            .and_then(|tail| tail.rsplit(' ').next())
            .unwrap_or("");
        if perf_millis(row[1])? <= first {
            let count: f64 = row.get(5).ok_or("short row")?.parse()?;
            early.insert(consumer.to_string(), count);
        }
    }
    let before: f64 = early.values().sum();
    Ok((
        (first - started) as f64 / 1000.0,
        (records - before) / ((ended - first) as f64 / 1000.0),
    ))
}

/// Share consumption on Camus and on Apache Kafka 4.4.0, each a single
/// broker on this machine, measured with Kafka's own
/// `kafka-share-consumer-perf-test.sh` (ADR 0026). Each run is a fresh
/// share group reading every record from the start, acknowledging as it
/// goes; three runs per row, medians reported. "First records" is the join:
/// seconds from the tool's start until records arrive. "Steady" is the rate
/// after that. Camus logs share state with an fsync before it answers;
/// single-node Kafka writes its share-state topic to the page cache.
/// The raw tool output is printed as `RAW` lines. `CAMUS_BENCH_RECORDS`
/// (1,000,000) and
/// `CAMUS_BENCH_SHARE_CONSUMERS` (`1,8,64`) set the load.
///
/// `CAMUS_ECOSYSTEM=1 cargo test --release -p camus-broker --test it
/// ecosystem::share_consumers_against_apache_kafka -- --ignored --nocapture`
#[test]
#[ignore]
fn share_consumers_against_apache_kafka() -> Res {
    if !enabled() {
        return Ok(());
    }
    let records: u64 = std::env::var("CAMUS_BENCH_RECORDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1_000_000);
    let consumers: Vec<u32> = std::env::var("CAMUS_BENCH_SHARE_CONSUMERS")
        .unwrap_or_else(|_| "1,8,64".into())
        .split(',')
        .filter_map(|value| value.trim().parse().ok())
        .collect();
    let dir = tempfile::tempdir()?;
    std::fs::create_dir_all(dir.path().join("camus"))?;
    std::fs::create_dir_all(dir.path().join("kafka"))?;
    let camus = single(&dir.path().join("camus"), Opts::default());
    let camus_bootstrap = kafka_addr(&camus);
    let (_apache, kafka_bootstrap) = apache_kafka(&dir.path().join("kafka"))?;
    let records_text = records.to_string();
    let mut rows = Vec::new();
    for (broker, bootstrap, http) in [
        ("Camus", camus_bootstrap.as_str(), Some(camus.http.as_str())),
        ("Kafka 4.4.0", kafka_bootstrap.as_str(), None),
    ] {
        for partitions in [1u32, 16] {
            let topic = format!("bench{partitions}");
            let count = partitions.to_string();
            tool(
                "kafka-topics.sh",
                &[
                    "--bootstrap-server",
                    bootstrap,
                    "--create",
                    "--topic",
                    &topic,
                    "--partitions",
                    &count,
                ],
                None,
                false,
            );
            let servers = format!("bootstrap.servers={bootstrap}");
            tool(
                "kafka-producer-perf-test.sh",
                &[
                    "--topic",
                    &topic,
                    "--num-records",
                    &records_text,
                    "--record-size",
                    "100",
                    "--throughput",
                    "-1",
                    "--producer-props",
                    &servers,
                    "acks=all",
                ],
                None,
                false,
            );
            for threads in &consumers {
                let mut joins = Vec::new();
                let mut steady = Vec::new();
                let mut fsyncs_per_10k = Vec::new();
                for run in 0..3 {
                    let group = format!("bench-{partitions}-{threads}-{run}");
                    tool(
                        "kafka-configs.sh",
                        &[
                            "--bootstrap-server",
                            bootstrap,
                            "--entity-type",
                            "groups",
                            "--entity-name",
                            &group,
                            "--alter",
                            "--add-config",
                            "share.auto.offset.reset=earliest",
                        ],
                        None,
                        false,
                    );
                    let fsyncs = |http: Option<&str>| {
                        http.and_then(support::admin)
                            .and_then(|json| json["wal_log_fsyncs"].as_u64())
                    };
                    let before = fsyncs(http);
                    let threads_text = threads.to_string();
                    let output = tool(
                        "kafka-share-consumer-perf-test.sh",
                        &[
                            "--bootstrap-server",
                            bootstrap,
                            "--topic",
                            &topic,
                            "--group",
                            &group,
                            "--num-records",
                            &records_text,
                            "--threads",
                            &threads_text,
                            "--timeout",
                            "300000",
                            "--show-detailed-stats",
                            "--reporting-interval",
                            "500",
                        ],
                        None,
                        false,
                    );
                    println!("RAW {broker} partitions={partitions} consumers={threads} run={run}");
                    for line in output.lines().filter(|line| {
                        line.starts_with(|c: char| c.is_ascii_digit())
                            || line.starts_with("start.time")
                    }) {
                        println!("RAW {line}");
                    }
                    let (join, rate) = share_perf_phases(&output)?;
                    joins.push(join);
                    steady.push(rate);
                    if let (Some(before), Some(after)) = (before, fsyncs(http)) {
                        fsyncs_per_10k.push((after - before) as f64 * 10_000.0 / records as f64);
                    }
                }
                let median = |values: &mut Vec<f64>| {
                    values.sort_by(f64::total_cmp);
                    values[values.len() / 2]
                };
                let fsyncs = if fsyncs_per_10k.is_empty() {
                    "-".to_string()
                } else {
                    format!("{:.1}", median(&mut fsyncs_per_10k))
                };
                let join = median(&mut joins);
                let rate = median(&mut steady);
                let row = format!(
                    "| {broker} | {partitions} | {threads} | {join:.1} | {rate:.0} | {:.0}-{:.0} | {fsyncs} |",
                    steady[0],
                    steady[steady.len() - 1],
                );
                eprintln!("{row}");
                rows.push(row);
            }
        }
    }
    println!(
        "| Broker | Partitions | Consumers | First records (s) | Steady records/s | Steady range | Camus fsyncs per 10k records |"
    );
    println!("| --- | --- | --- | --- | --- | --- | --- |");
    for row in rows {
        println!("{row}");
    }
    Ok(())
}
