//! Kafka TCP listener.
//!
//! `r2` produce buffers batches in memory. A flush writes one object, then
//! commits the extent in the metadata group. The produce response is sent
//! only after that commit. `wal` produce waits for the shard Raft commit,
//! which fsyncs, and the upload to object storage happens after the ack.
//! `acks=0` does not wait and gets no response.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use camus_metadata::{
    sequence_key, Command, MetadataNode, NodeId, ProducerNote, PublishPart, Topic, TxnSpan,
};
use camus_protocol::batch::{self, BatchError};
use camus_protocol::error::ResponseError;
use camus_protocol::frame::{self, encode_response, encode_response_chunks};
use camus_protocol::idempotence::{self, Class, ProducerSeq};
use camus_protocol::messages::api_versions_response::{
    ApiVersion, ApiVersionsResponse, FinalizedFeatureKey, SupportedFeatureKey,
};
use camus_protocol::messages::create_topics_response::{
    CreatableTopicResult, CreateTopicsResponse,
};
use camus_protocol::messages::delete_topics_response::{
    DeletableTopicResult, DeleteTopicsResponse,
};
use camus_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResponse, DescribeConfigsResult,
};
use camus_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use camus_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use camus_protocol::messages::metadata_response::{
    MetadataResponse, MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use camus_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use camus_protocol::messages::{
    ApiKey, ApiVersionsRequest, BrokerId, CreateTopicsRequest, DeleteTopicsRequest,
    DescribeConfigsRequest, FetchRequest, FetchResponse, InitProducerIdRequest,
    InitProducerIdResponse, ListOffsetsRequest, ListOffsetsResponse, MetadataRequest,
    ProduceRequest, ProduceResponse, RequestHeader, SaslAuthenticateRequest,
    SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse, TopicName,
};
use camus_protocol::protocol::{decode_request_header_from_buffer, Decodable, StrBytes};
use camus_storage::Bucket;
use camus_uploader::{self, Piece};
use camus_wal::{Append, SealDrop, Shard, WriteError};
use futures::StreamExt;

use crate::slot::WalSlot;

mod acl;
mod admin;
mod describe;
mod elect;
mod epochs;
mod groups;
mod scram;
mod share;
mod share_fetch;
mod share_offsets;
mod txn;

pub use share::SHARE_GROUPS;
pub use share_fetch::metrics as share_metrics;
pub use share_fetch::SHARE_META_LOG;
pub use share_fetch::SHARE_SWEEPS;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Mutex};
use tokio_rustls::server::TlsStream;
use tokio_rustls::TlsAcceptor;
use uuid::Uuid;

const MAX_FRAME: usize = 100 * 1024 * 1024;
/// Sealed extents read from metadata at a time. Each read is one bounded
/// range of keys, so a request's cost does not grow with the partition's age.
const EXTENT_PAGE: usize = 256;
/// Transaction records read at a time when a `read_committed` ListOffsets
/// looks for open spans.
const TXN_PAGE: usize = 256;
/// Most transaction records one `read_committed` ListOffsets reads, so its
/// cost stops growing with the number of transactional ids.
const TXN_SCAN_ROWS: usize = 16_384;
/// Sealed ranges one partition's fetch reads from object storage at once.
const EXTENT_READS: usize = 4;
/// Partitions one fetch reads at once.
const FETCH_PARTITIONS: usize = 8;
/// Default memory for recently read sealed ranges, per broker.
const READ_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_BATCH: usize = batch::MAX_BATCH_CEILING;
const FLUSH_BYTES: usize = 8 * 1024 * 1024;
/// Most unsealed bytes one upload pass takes: up to four objects of
/// `FLUSH_BYTES`, put in parallel, then one publish and one seal for all.
const UPLOAD_PASS_BYTES: usize = 4 * FLUSH_BYTES;
/// Record bytes one compaction window holds. A larger prefix continues in
/// the next window (one object may exceed this).
const COMPACT_PASS_BYTES: u64 = 32 * 1024 * 1024;
/// Extents in one window. Empty extents add no bytes, so the byte cap
/// alone would not bound the window.
const COMPACT_PASS_EXTENTS: usize = 1024;
/// Objects read from one sweep listing before the next page.
const SWEEP_PAGE: usize = 1024;

/// Whether another compaction window remains after this one.
enum CompactMore {
    /// The eligible prefix is done, or this window failed.
    Stop,
    /// Compact again, starting after this offset.
    Again(i64),
}
const BUFFER_LIMIT: usize = 256 * 1024 * 1024;
/// Longest wait for a WAL seal or a metadata publish to commit. Past it the
/// pass fails and is retried, so a shard or metadata group without quorum
/// cannot stall uploads, or hold r2 produces, indefinitely.
const COMMIT_TIMEOUT: Duration = Duration::from_secs(10);
const WAL_DISK_LIMIT: u64 = 8 * 1024 * 1024 * 1024;

const CORRUPT: i16 = 2;
const UNKNOWN_TOPIC: i16 = 3;
const LEADER_NOT_AVAILABLE: i16 = 5;
const NOT_LEADER: i16 = 6;
const REQUEST_TIMED_OUT: i16 = 7;
const TOO_LARGE: i16 = 10;
const INVALID_RECORD: i16 = 87;
const INVALID_PARTITIONS: i16 = 37;
const INVALID_TOPIC: i16 = 17;
const FENCED_LEADER_EPOCH: i16 = 74;
const UNKNOWN_LEADER_EPOCH: i16 = 76;
const INVALID_TRANSACTION_TIMEOUT: i16 = 50;
const INVALID_REPLICATION_FACTOR: i16 = 38;
const INVALID_REPLICA_ASSIGNMENT: i16 = 39;
/// `DescribeConfigs` sources: set on the topic, set on the broker, default.
const CONFIG_SOURCE_TOPIC: i8 = 1;
const CONFIG_SOURCE_BROKER: i8 = 4;
const CONFIG_SOURCE_DEFAULT: i8 = 5;
/// Kafka's `GROUP_CONFIG` config source: a group's own override.
const CONFIG_SOURCE_GROUP: i8 = 8;
/// `DescribeConfigs` resource type of a broker.
const BROKER_RESOURCE: i8 = 4;
const SASL_MECHANISM: i16 = 33;
const ILLEGAL_SASL: i16 = 34;
const INVALID_CONFIG: i16 = 40;
const INVALID_REQUEST: i16 = 42;
const TXN: i16 = 48;
const STORAGE: i16 = 56;
const SASL_AUTH_FAILED: i16 = 58;

struct Item {
    topic: String,
    partition: i32,
    raw: Bytes,
    records: i32,
    base_timestamp: i64,
    max_timestamp: i64,
    /// The base offset, with, for a replay, the highest stamp of the extent
    /// that holds the original, which is at or above the original's stamp.
    ack: Option<oneshot::Sender<Result<(i64, Option<i64>), i16>>>,
    /// Set when every batch in `raw` belongs to this transaction.
    txn_id: Option<String>,
    producer_id: i64,
    producer_epoch: i16,
    /// The leader's clock stamp, taken as the item joins the buffer (ADR
    /// 0018, phase 3), when `clock.stamps` is on.
    stamp: Option<i64>,
    /// The metadata term this broker led in when the item joined the
    /// buffer, or `None` when it did not lead. Only that term may publish
    /// the item: another leader may have reported a frontier above its
    /// stamp in between.
    term: Option<u64>,
}

/// The clock `r2` produce stamps with, set at startup when `clock.stamps`
/// is on.
pub static R2_CLOCK: std::sync::OnceLock<Arc<dyn camus_raft::clock::Clock>> =
    std::sync::OnceLock::new();

/// The last `r2` stamp this broker took. Stamps never fall below it, so they
/// rise with the buffer order offsets follow. A new leader starts from its
/// own clock, which can sit below the old leader's last stamp by up to the
/// two clocks' error bounds.
static R2_FLOOR: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(i64::MIN);

/// Whether every metadata member applies `StampSpans` and `CutMirrorsAt`,
/// with `clock.stamps` on, as `gate_stamps` last found (ADR 0018, phase 3).
pub static SPAN_STAMPS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// A transaction commit's stamp, the clock's `latest` now, while span
/// stamps are on and the clock has a reading.
fn commit_stamp() -> Option<i64> {
    if !SPAN_STAMPS.load(std::sync::atomic::Ordering::Acquire) {
        return None;
    }
    Some(R2_CLOCK.get()?.now()?.latest_us)
}

/// Whether every metadata member applies group configs (ADR 0026), as the
/// capability gate last found.
pub static GROUP_CONFIGS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether every metadata member applies `StampExtentsAt`, as `gate_stamps`
/// last found (ADR 0018, phase 3).
pub static STAMP_TERMS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether `topic` sets `mirror.commit.wait`.
fn commits_wait(topic: &Topic) -> bool {
    topic.config("mirror.commit.wait") == "true"
}

/// Produces that waited for the clock before their ack, and the
/// microseconds they waited in all.
pub static COMMIT_WAITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static COMMIT_WAIT_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Hold an ack until the clock's `earliest` is past `stamp` (ADR 0018,
/// phase 3, `mirror.commit.wait`). Any batch appended after the ack then
/// carries a higher stamp, on any host, so every cut orders the two.
/// Without a clock nothing was stamped, and nothing waits. A wait that
/// outlives the produce deadline answers `REQUEST_TIMED_OUT`; the batch is
/// already committed, as with any late ack.
async fn commit_wait(stamp: i64, deadline: Instant) -> Result<(), i16> {
    use std::sync::atomic::Ordering::Relaxed;
    let Some(clock) = R2_CLOCK.get() else {
        return Ok(());
    };
    let started = Instant::now();
    loop {
        let reading = clock.now();
        if reading.is_some_and(|now| now.earliest_us > stamp) {
            COMMIT_WAITS.fetch_add(1, Relaxed);
            COMMIT_WAIT_US.fetch_add(
                u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
                Relaxed,
            );
            return Ok(());
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(REQUEST_TIMED_OUT);
        }
        // Sleep about until `earliest` passes the stamp; poll a bounded
        // while when there is no reading.
        let ahead = reading.map_or(1_000, |now| {
            stamp.saturating_sub(now.earliest_us).saturating_add(1)
        });
        let ahead = Duration::from_micros(u64::try_from(ahead.clamp(50, 100_000)).unwrap_or(50));
        tokio::time::sleep(ahead.min(left)).await;
    }
}

/// An `r2` stamp now, or `None` with stamps off or no clock reading.
fn r2_stamp() -> Option<i64> {
    let latest = R2_CLOCK.get()?.now()?.latest_us;
    let floor = R2_FLOOR.fetch_max(latest, std::sync::atomic::Ordering::AcqRel);
    Some(latest.max(floor))
}

enum Reply {
    Frame(Bytes),
    /// Header and record bytes kept as separate chunks so a fetch does not
    /// copy the records into the frame.
    Chunks(Vec<Bytes>),
    Silent,
    Close,
}

/// What handling one request gives the connection: its reply, or, for a
/// produce whose batches are queued but not yet committed, the rest of the
/// work, which may run while later requests are read and handled.
enum Handled<'a> {
    Now(Reply),
    Later(std::pin::Pin<Box<dyn std::future::Future<Output = Reply> + Send + 'a>>),
}

/// Requests a connection may have read but not answered. Kafka clients send
/// up to five unanswered produces (`max.in.flight.requests.per.connection`).
const MAX_IN_FLIGHT: usize = 5;

/// A frame cut from the bytes read so far.
enum Framed {
    Body(Bytes),
    Partial,
    Bad,
}

/// Cut one length-prefixed frame off the front of `inbound`, without copying
/// its body.
fn take_frame(inbound: &mut BytesMut) -> Framed {
    if inbound.len() < 4 {
        return Framed::Partial;
    }
    let size = i32::from_be_bytes(inbound[..4].try_into().expect("four bytes"));
    if size <= 0 || size as usize > MAX_FRAME {
        return Framed::Bad;
    }
    let size = size as usize;
    if inbound.len() < 4 + size {
        inbound.reserve(4 + size - inbound.len());
        return Framed::Partial;
    }
    let _ = inbound.split_to(4);
    Framed::Body(inbound.split_to(size).freeze())
}

enum Socket {
    Plain(TcpStream),
    Tls(TlsStream<TcpStream>),
}

impl Socket {
    /// Read what is available into `buf`. Cancel safe: a read that loses a
    /// `select!` has taken no bytes.
    async fn read_buf(&mut self, buf: &mut BytesMut) -> std::io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.read_buf(buf).await,
            Self::Tls(socket) => socket.read_buf(buf).await,
        }
    }

    async fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Plain(socket) => socket.write_all(buf).await,
            Self::Tls(socket) => socket.write_all(buf).await,
        }
    }

    async fn write_chunks(&mut self, chunks: &[Bytes]) -> std::io::Result<()> {
        match self {
            Self::Plain(socket) => write_vectored(socket, chunks).await,
            Self::Tls(socket) => {
                for chunk in chunks {
                    socket.write_all(chunk).await?;
                }
                Ok(())
            }
        }
    }
    /// `User:<subject>` from the client's TLS certificate, formatted as
    /// Kafka's default principal builder does (RFC 2253, most specific
    /// first). `None` without a client certificate.
    fn certificate_principal(&self) -> Option<String> {
        let Self::Tls(stream) = self else {
            return None;
        };
        let der = stream.get_ref().1.peer_certificates()?.first()?;
        let (_, certificate) = x509_parser::parse_x509_certificate(der.as_ref()).ok()?;
        Some(format!("User:{}", rfc2253(certificate.subject())))
    }
}

/// A distinguished name as Java's `X500Principal.getName()` prints it.
fn rfc2253(name: &x509_parser::x509::X509Name<'_>) -> String {
    let rdns: Vec<String> = name
        .iter_rdn()
        .map(|rdn| {
            rdn.iter()
                .map(|attribute| {
                    let oid = attribute.attr_type().to_id_string();
                    let key = match oid.as_str() {
                        "2.5.4.3" => "CN".to_string(),
                        "2.5.4.6" => "C".to_string(),
                        "2.5.4.7" => "L".to_string(),
                        "2.5.4.8" => "ST".to_string(),
                        "2.5.4.9" => "STREET".to_string(),
                        "2.5.4.10" => "O".to_string(),
                        "2.5.4.11" => "OU".to_string(),
                        "0.9.2342.19200300.100.1.25" => "DC".to_string(),
                        "0.9.2342.19200300.100.1.1" => "UID".to_string(),
                        other => other.to_string(),
                    };
                    let value = attribute.as_str().unwrap_or_default();
                    let mut escaped = String::new();
                    for (at, c) in value.chars().enumerate() {
                        let edge = at == 0 && (c == '#' || c == ' ')
                            || at + 1 == value.chars().count() && c == ' ';
                        if edge || matches!(c, ',' | '+' | '"' | '\\' | '<' | '>' | ';') {
                            escaped.push('\\');
                        }
                        escaped.push(c);
                    }
                    format!("{key}={escaped}")
                })
                .collect::<Vec<_>>()
                .join("+")
        })
        .collect();
    rdns.into_iter().rev().collect::<Vec<_>>().join(",")
}

/// Metadata key for shard 0's leader and voters. Phase 2 runs one shard.
/// Metadata key of a WAL shard's view, which its leader announces.
fn shard_key(shard: u32) -> String {
    format!("wal/{shard}")
}

/// Highest-term shard announcement per shard. Capped at 256 shards.
const HINT_CAP: usize = 256;

#[derive(Clone, Default)]
pub struct Hints {
    inner: Arc<std::sync::Mutex<BTreeMap<u32, (u64, NodeId, i32)>>>,
}

impl Hints {
    /// Keep `announcement` when its term is strictly higher than the one stored.
    pub fn note(&self, shard: u32, term: u64, leader: NodeId, epoch: i32) {
        let Ok(mut hints) = self.inner.lock() else {
            return;
        };
        if hints
            .get(&shard)
            .is_some_and(|(stored, _, _)| *stored >= term)
        {
            return;
        }
        if hints.len() >= HINT_CAP && !hints.contains_key(&shard) {
            if let Some(stale) = hints.keys().next().copied() {
                hints.remove(&stale);
            }
        }
        hints.insert(shard, (term, leader, epoch));
    }

    fn get(&self, shard: u32) -> Option<(u64, NodeId, i32)> {
        self.inner.lock().ok()?.get(&shard).copied()
    }
}

#[cfg(test)]
mod hint_tests {
    use super::Hints;

    #[test]
    fn a_lower_term_is_ignored() -> Result<(), String> {
        let hints = Hints::default();
        hints.note(0, 2, 1, 2);
        hints.note(0, 1, 9, 1);
        let (_, leader, epoch) = hints.get(0).ok_or("missing hint")?;
        if leader != 1 || epoch != 2 {
            return Err(format!("hint {leader} epoch {epoch}"));
        }
        Ok(())
    }
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug)]
struct ShardView {
    leader: Option<NodeId>,
    voters: Vec<NodeId>,
    /// The leader's epoch for every `wal` partition: the shard term plus
    /// the base kept across `truncate-to-sealed`.
    #[serde(default)]
    epoch: i32,
}

/// Metadata key of the amount added to a WAL shard's Raft term to get its
/// leader epoch. `truncate-to-sealed` starts a fresh shard at term 1 and
/// raises this, so epochs never go backwards.
pub fn epoch_base_key(shard: u32) -> String {
    format!("wal/{shard}/epoch-base")
}

/// One broker's Kafka endpoint.
pub struct Kafka {
    node: Arc<MetadataNode>,
    bucket: Bucket,
    /// `s3://bucket/prefix`, the directory `DescribeLogDirs` names.
    log_dir: String,
    node_id: i32,
    host: String,
    port: i32,
    flush_ms: u64,
    /// How long a quiet shard may hold an object that is still under 8 MiB.
    /// A shard that has reached half an object keeps `flush_ms`.
    quiet_ms: u64,
    /// `broker.rack`. Empty means this broker has no zone.
    rack: Option<String>,
    /// How often to compact sealed extents of `cleanup.policy=compact` topics.
    /// `0` turns compaction off. Kafka's cleaner is on by default, and so is
    /// this.
    compact_ms: u64,
    /// `wal.disk.limit`: unsealed bytes past which produce is held.
    wal_limit: u64,
    /// Kafka's `log.retention.check.interval.ms`: how often the metadata
    /// leader applies `retention.ms` and `retention.bytes`.
    retention_check_ms: u64,
    /// How often the metadata leader looks for orphaned objects.
    sweep_ms: u64,
    /// An object younger than this is never swept, so an upload waiting
    /// for its metadata commit survives (ADR 0007).
    sweep_min_age_ms: i64,
    /// Kafka's `file.delete.delay.ms`: how long an object stays after it is
    /// first seen unreferenced.
    sweep_delay_ms: i64,
    sweeper: Mutex<camus_compactor::sweep::Sweeper>,
    /// Kafka's `transaction.max.timeout.ms`.
    txn_max_timeout_ms: i64,
    /// Kafka's `transaction.abort.timed.out.transaction.cleanup.interval.ms`.
    txn_abort_interval_ms: u64,
    /// Kafka's `transactional.id.expiration.ms`.
    txn_id_expiration_ms: i64,
    /// Kafka's `transaction.remove.expired.transaction.cleanup.interval.ms`.
    txn_cleanup_interval_ms: u64,
    /// Kafka's `producer.id.expiration.ms`.
    producer_id_expiration_ms: i64,
    /// Kafka's `producer.id.expiration.check.interval.ms`.
    producer_id_check_ms: u64,
    /// Kafka's `leader.imbalance.check.interval.seconds`, in milliseconds;
    /// `0` is Kafka's `auto.leader.rebalance.enable=false`.
    leader_balance_ms: u64,
    /// Kafka's `offsets.retention.minutes`, in milliseconds.
    offsets_retention_ms: i64,
    /// Kafka's `offsets.retention.check.interval.ms`.
    offsets_check_ms: u64,
    /// `durability.mode` for a topic created without one. `wal` per ADR 0005.
    default_durability: String,
    /// Kafka's `auto.create.topics.enable`.
    auto_create_topics: bool,
    /// Kafka's `num.partitions`, for auto-created topics and CreateTopics
    /// with `-1`.
    default_partitions: i32,
    /// `message.max.bytes`: the batch limit for a topic without
    /// `max.message.bytes`. Kafka's default, 1048588.
    message_max_bytes: usize,
    require_sasl: bool,
    /// Kafka's `super.users`. The SASL user from the environment is always one,
    /// so a new cluster has someone who may create the first ACLs.
    super_users: std::collections::BTreeSet<String>,
    /// Kafka's `allow.everyone.if.no.acl.found`.
    allow_if_no_acl: bool,
    sasl_user: String,
    sasl_pass: String,
    tls: Option<TlsAcceptor>,
    wal: Arc<WalSlot>,
    /// QUIC shard announcements. A hint never outranks a stored view with a
    /// higher epoch (ADR 0016).
    hints: Hints,
    http: reqwest::Client,
    /// Classic consumer groups, coordinated while this broker leads metadata.
    coordinator: Arc<camus_coordinator::Coordinator>,
    /// The metadata term the coordinator's groups were loaded in.
    coordinator_term: Mutex<Option<u64>>,
    /// Share sessions and share-partitions (ADR 0026).
    share: share_fetch::ShareState,
    /// Topic ids seen in the WAL with no topic in metadata, and since when.
    unknown: std::sync::Mutex<BTreeMap<[u8; 16], Instant>>,
    buf: Mutex<Vec<Item>>,
    /// Bytes in `buf`.
    buffered: std::sync::atomic::AtomicUsize,
    /// Woken when a flush takes items out of `buf`.
    drained: tokio::sync::Notify,
    /// Asks the flush task for a flush before its timer.
    flush_now: tokio::sync::Notify,
    /// Fetches waiting for data, by partition. Each holds one entry per
    /// partition it waits on, removed when it returns, so this holds only
    /// fetches in flight.
    arrivals: std::sync::Mutex<Arrivals>,
    /// Recently read sealed ranges (`CAMUS_READ_CACHE_BYTES`).
    read_cache: camus_storage::ReadCache,
    /// The tier under `read_cache`, on local disk, when one is configured.
    disk_cache: Option<camus_storage::DiskCache>,
    /// Parsed ACLs and the metadata ACL version they were read at.
    acl_cache: std::sync::RwLock<Option<(u64, Arc<camus_metadata::AclSet>)>>,
    flush_lock: Mutex<()>,
}

impl Kafka {
    /// `host` and `port` are what clients should dial, not necessarily the bind address.
    pub fn new(
        node: Arc<MetadataNode>,
        bucket: Bucket,
        node_id: i32,
        host: String,
        port: i32,
        require_sasl: bool,
        sasl_user: String,
        sasl_pass: String,
        tls: Option<TlsAcceptor>,
        wal: Arc<WalSlot>,
        settings: &crate::settings::Settings,
    ) -> Self {
        let ms = |key: &str, default: u64| settings.u64(key).unwrap_or(default);
        let wal_limit = settings.u64("wal.disk.limit").unwrap_or(WAL_DISK_LIMIT);
        let flush_ms = ms("log.flush.interval.ms", 250);
        let quiet_ms = ms("log.quiet.flush.ms", 30_000);
        let rack = {
            let rack = settings.get("broker.rack");
            if rack.is_empty() {
                None
            } else {
                Some(rack.to_string())
            }
        };
        let retention_check_ms = ms("log.retention.check.interval.ms", 300_000);
        let sweep_ms = ms("log.sweep.interval.ms", 300_000);
        let sweep_min_age_ms = ms("log.sweep.min.age.ms", 3_600_000) as i64;
        let sweep_delay_ms = ms("file.delete.delay.ms", 60_000) as i64;
        // Kafka's `super.users` is a semicolon-separated principal list.
        let mut super_users: std::collections::BTreeSet<String> = settings
            .get("super.users")
            .split(';')
            .map(str::trim)
            .filter(|principal| !principal.is_empty())
            .map(str::to_string)
            .collect();
        if require_sasl && !sasl_user.is_empty() {
            super_users.insert(format!("User:{sasl_user}"));
        }
        // On the dev PLAINTEXT listener every client is `User:ANONYMOUS`, as
        // on a Kafka listener with no authorizer, so a resource no ACL names
        // stays open. An authenticated listener (SASL or mTLS) denies it.
        // An explicit file or env value wins over that listener default.
        let allow_if_no_acl = match settings.get("allow.everyone.if.no.acl.found") {
            "true" => true,
            "false" => false,
            _ => !require_sasl && tls.is_none(),
        };
        let txn_max_timeout_ms = ms("transaction.max.timeout.ms", 900_000) as i64;
        let txn_abort_interval_ms = ms("transaction.abort.interval.ms", 10_000);
        let txn_id_expiration_ms = ms("transactional.id.expiration.ms", 604_800_000) as i64;
        let txn_cleanup_interval_ms = ms("transaction.cleanup.interval.ms", 3_600_000);
        let producer_id_expiration_ms = ms("producer.id.expiration.ms", 86_400_000) as i64;
        let producer_id_check_ms = ms("producer.id.check.interval.ms", 600_000);
        let leader_balance_ms = if settings.get("auto.leader.rebalance.enable") == "false" {
            0
        } else {
            ms("leader.imbalance.check.interval.ms", 300_000)
        };
        // Kafka's setting is in minutes; `offsets.retention.ms`
        // (`CAMUS_OFFSETS_RETENTION_MS`) overrides it for tests that cannot
        // wait a minute.
        let offsets_retention_ms = settings
            .get("offsets.retention.ms")
            .parse::<i64>()
            .ok()
            .unwrap_or_else(|| {
                ms("offsets.retention.minutes", 10_080).saturating_mul(60_000) as i64
            });
        let offsets_check_ms = ms("offsets.retention.check.interval.ms", 600_000);
        let auto_create_topics = settings.get("auto.create.topics.enable") != "false";
        let default_partitions = settings
            .get("num.partitions")
            .parse::<i32>()
            .ok()
            .filter(|count| *count > 0)
            .unwrap_or(1);
        let message_max_bytes = settings
            .get("message.max.bytes")
            .parse::<usize>()
            .ok()
            .unwrap_or(camus_metadata::config::DEFAULT_MESSAGE_MAX_BYTES as usize)
            .min(batch::MAX_BATCH_CEILING);
        let compact_ms = ms("log.cleaner.backoff.ms", 300_000);
        let store = Arc::new(groups::MetadataStore {
            node: Arc::clone(&node),
        });
        let log_dir = format!(
            "s3://{}/{}",
            settings.get("s3.bucket"),
            settings.get("s3.prefix")
        );
        Self {
            node,
            bucket,
            log_dir,
            node_id,
            host,
            port,
            flush_ms,
            quiet_ms,
            rack,
            compact_ms,
            auto_create_topics,
            default_partitions,
            message_max_bytes,
            retention_check_ms,
            sweep_ms,
            sweep_min_age_ms,
            sweep_delay_ms,
            sweeper: Mutex::new(camus_compactor::sweep::Sweeper::default()),
            txn_max_timeout_ms,
            txn_abort_interval_ms,
            txn_id_expiration_ms,
            txn_cleanup_interval_ms,
            producer_id_expiration_ms,
            producer_id_check_ms,
            leader_balance_ms,
            offsets_retention_ms,
            offsets_check_ms,
            wal_limit,
            default_durability: {
                let mode = settings.get("durability.mode");
                if mode.is_empty() {
                    "wal".to_string()
                } else {
                    mode.to_string()
                }
            },
            require_sasl,
            super_users,
            allow_if_no_acl,
            sasl_user,
            sasl_pass,
            tls,
            wal,
            hints: Hints::default(),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("http client"),
            unknown: std::sync::Mutex::new(BTreeMap::new()),
            coordinator: camus_coordinator::Coordinator::new(
                store,
                groups::coordinator_config(settings),
            ),
            coordinator_term: Mutex::new(None),
            share: share_fetch::ShareState::new(),
            buf: Mutex::new(Vec::new()),
            buffered: std::sync::atomic::AtomicUsize::new(0),
            drained: tokio::sync::Notify::new(),
            flush_now: tokio::sync::Notify::new(),
            arrivals: std::sync::Mutex::new(Arrivals::new()),
            acl_cache: std::sync::RwLock::new(None),
            read_cache: camus_storage::ReadCache::new(
                settings
                    .u64("read.cache.bytes")
                    .and_then(|bytes| usize::try_from(bytes).ok())
                    .unwrap_or(READ_CACHE_BYTES),
            ),
            disk_cache: None,
            flush_lock: Mutex::new(()),
        }
    }

    /// The highest stamp of the published extent of `partition` holding
    /// `offset`, if it has stamps.
    fn published_stamp(&self, topic: &str, partition: i32, offset: i64) -> Option<i64> {
        let topic = self.topic(topic)?;
        let state = self.partition_state(&topic, partition)?;
        let scan = |from: &str, to: &str, limit: usize| {
            self.node
                .scan_range_local(from, to, limit)
                .map_err(|err| err.to_string())
        };
        camus_metadata::extents_after(&scan, &topic.id, partition, &state, offset, 1)
            .ok()?
            .into_iter()
            .next()
            .filter(|extent| extent.start <= offset)?
            .stamps
            .map(|range| range.max)
    }

    /// This cluster's bucket.
    pub fn bucket(&self) -> &Bucket {
        &self.bucket
    }

    fn leader(&self) -> bool {
        self.node.raft.metrics().borrow().current_leader == Some(self.node_id as u64)
    }

    /// The metadata term this broker leads in, or `None` when it does not
    /// lead.
    fn leading_term(&self) -> Option<u64> {
        let metrics = self.node.raft.metrics().borrow().clone();
        (metrics.current_leader == Some(self.node_id as u64)).then_some(metrics.current_term)
    }

    /// Whether this broker still leads in the term every item joined the
    /// buffer in.
    fn leads_since(&self, items: &[Item]) -> bool {
        let term = self.leading_term();
        term.is_some() && items.iter().all(|item| item.term == term)
    }

    /// The shard serving requests now.
    fn gone_long_enough(&self, id: [u8; 16]) -> bool {
        let mut unknown = self.unknown.lock().expect("unknown topics");
        let since = *unknown.entry(id).or_insert_with(Instant::now);
        since.elapsed() >= Duration::from_secs(30)
    }

    /// HTTP address of the metadata leader, when another broker leads.
    fn leader_http(&self) -> Option<String> {
        let metrics = self.node.raft.metrics().borrow().clone();
        let leader = metrics.current_leader?;
        if leader == self.node_id as u64 {
            return None;
        }
        metrics
            .membership_config
            .membership()
            .get_node(&leader)
            .map(|node| node.addr.clone())
    }

    /// Commit a put here when this broker leads metadata, else on the leader.
    async fn meta_write(&self, key: String, value: String) -> anyhow::Result<()> {
        if self.leader() {
            self.node.write(key, value).await?;
            return Ok(());
        }
        let addr = self
            .leader_http()
            .ok_or_else(|| anyhow::anyhow!("no metadata leader"))?;
        let response = self
            .http
            .post(format!("http://{addr}/admin/write"))
            .json(&serde_json::json!({ "key": key, "value": value }))
            .send()
            .await?;
        anyhow::ensure!(response.status().is_success(), "forwarded write failed");
        Ok(())
    }

    /// Commit extents here when this broker leads metadata, else on the leader.
    async fn meta_publish(
        &self,
        parts: Vec<PublishPart>,
        producers: Vec<ProducerNote>,
        notes: Vec<Command>,
    ) -> anyhow::Result<camus_metadata::Response> {
        if self.leader() {
            return self.node.publish_with(parts, producers, notes).await;
        }
        let addr = self
            .leader_http()
            .ok_or_else(|| anyhow::anyhow!("no metadata leader"))?;
        let response = self
            .http
            .post(format!("http://{addr}/admin/publish"))
            .json(&serde_json::json!({ "parts": parts, "producers": producers, "notes": notes }))
            .send()
            .await?;
        anyhow::ensure!(response.status().is_success(), "forwarded publish failed");
        Ok(response.json().await?)
    }

    /// Commit a metadata command here, or on the metadata leader.
    async fn meta_apply(
        &self,
        command: camus_metadata::Command,
    ) -> anyhow::Result<camus_metadata::Response> {
        if self.leader() {
            return self.node.apply(command).await;
        }
        let addr = self
            .leader_http()
            .ok_or_else(|| anyhow::anyhow!("no metadata leader"))?;
        let response = self
            .http
            .post(format!("http://{addr}/admin/apply"))
            .json(&command)
            .send()
            .await?;
        anyhow::ensure!(response.status().is_success(), "forwarded apply failed");
        Ok(response.json().await?)
    }

    /// The WAL shard a partition lives on (ADR 0014).
    fn partition_shard(&self, topic: &Topic, partition: i32) -> u32 {
        self.partition_state(topic, partition)
            .map(|state| state.shard)
            .unwrap_or(0)
    }

    /// The open WAL shard holding a partition, if this broker has it.
    fn wal_of(&self, topic: &Topic, partition: i32) -> Option<Arc<Shard>> {
        self.wal.shard(self.partition_shard(topic, partition))
    }

    /// This broker leads the WAL shard holding a partition.
    fn leads_wal(&self, topic: &Topic, partition: i32) -> bool {
        self.wal_of(topic, partition)
            .is_some_and(|shard| shard.is_leader())
    }

    /// The transaction already recorded a span for this partition, so a later
    /// batch does not write metadata again (ADR 0015).
    fn txn_span_open(&self, transactional_id: &str, topic: &str, partition: i32) -> bool {
        let Some(raw) = self
            .node
            .read_local(&format!("txn/{transactional_id}"))
            .ok()
            .flatten()
        else {
            return false;
        };
        camus_metadata::txn_spans(&raw).ok().is_some_and(|spans| {
            spans
                .iter()
                .any(|span| span.topic == topic && span.partition == partition)
        })
    }

    /// Spans to store in the same metadata commit as the extents being sealed.
    /// One per producer and partition, and only while the transaction is open
    /// and metadata does not already have the span.
    fn seal_span_notes(&self, batches: &[camus_wal::Batch]) -> Vec<Command> {
        let mut notes = Vec::new();
        let mut seen = BTreeSet::new();
        for batch in batches {
            let Ok(info) = camus_protocol::batch::inspect(
                &batch.bytes,
                camus_protocol::batch::MAX_BATCH_CEILING,
            ) else {
                continue;
            };
            let Ok(identities) = camus_protocol::batch::producer_batches(
                &batch.bytes,
                camus_protocol::batch::MAX_BATCH_CEILING,
            ) else {
                continue;
            };
            for (info, identity) in info.iter().zip(identities) {
                if !info.transactional || identity.producer_id < 0 {
                    continue;
                }
                if !seen.insert((batch.topic_id, batch.partition, identity.producer_id)) {
                    continue;
                }
                let Some(name) = self.topic_name_by_id(&Uuid::from_bytes(batch.topic_id)) else {
                    continue;
                };
                let Some(txn_id) = self
                    .node
                    .read_local(&format!("txn-by-producer/{}", identity.producer_id))
                    .ok()
                    .flatten()
                else {
                    continue;
                };
                let Some(raw) = self.txn_record(&txn_id) else {
                    continue;
                };
                let Ok(Some(open)) = camus_metadata::txn_open(&raw) else {
                    continue;
                };
                if open.producer_id != identity.producer_id
                    || self.txn_span_open(&txn_id, &name, batch.partition)
                {
                    continue;
                }
                let Some(topic) = self.topic(&name) else {
                    continue;
                };
                let Some((start, end)) = self.wal_of(&topic, batch.partition).and_then(|shard| {
                    shard.txn_span(&batch.topic_id, batch.partition, identity.producer_id)
                }) else {
                    continue;
                };
                notes.push(Command::NoteTxn {
                    transactional_id: txn_id,
                    producer_id: identity.producer_id,
                    producer_epoch: open.epoch,
                    span: TxnSpan {
                        topic: name,
                        partition: batch.partition,
                        start,
                        end,
                        producer_id: Some(identity.producer_id),
                    },
                    skip_published: true,
                });
            }
        }
        notes
    }

    /// A `wal` fetch can be served here when this broker holds the shard.
    /// An `r2` fetch can be served from any broker that has the metadata.
    fn can_fetch(&self, topic: &Topic, partition: i32) -> bool {
        topic.durability != "wal" || self.wal_of(topic, partition).is_some()
    }

    /// A failed read. A `wal` follower that cannot read tells the client to
    /// use the leader. Reporting storage there would look like a broken log
    /// on a broker that has lost its quorum (ADR 0008).
    fn read_failure(&self, topic: &Topic, partition: i32) -> i16 {
        if topic.durability == "wal" && !self.leads_wal(topic, partition) {
            NOT_LEADER
        } else {
            STORAGE
        }
    }

    /// Rack stored for `id`, once that broker has registered it.
    fn broker_rack(&self, id: i32) -> Option<String> {
        self.node
            .read_local(&format!("broker/{id}/rack"))
            .ok()
            .flatten()
    }

    /// A voter in the client's zone, when this broker leads the shard and
    /// the client would otherwise read across zones. Fetch v11 and later.
    fn preferred_read_replica(
        &self,
        topic: &Topic,
        partition: i32,
        client_rack: &str,
        version: i16,
    ) -> Option<i32> {
        if version < 11
            || client_rack.is_empty()
            || topic.durability != "wal"
            || !self.leads_wal(topic, partition)
            || self.rack.as_deref() == Some(client_rack)
        {
            return None;
        }
        let view = self.shard_view(self.partition_shard(topic, partition));
        for voter in view.voters {
            let Ok(id) = i32::try_from(voter) else {
                continue;
            };
            if id == self.node_id {
                continue;
            }
            if self.broker_rack(id).as_deref() == Some(client_rack) {
                return Some(id);
            }
        }
        None
    }

    /// A partition's WAL end, or 0 when this broker does not have its shard.
    fn wal_end(&self, topic: &Topic, partition: i32) -> i64 {
        self.wal_of(topic, partition)
            .map(|shard| shard.end_offset(&topic_id(topic), partition))
            .unwrap_or(0)
    }

    /// The log end from the shard leader. A leader that cannot be reached
    /// is `LEADER_NOT_AVAILABLE`, which the client retries (ADR 0015).
    async fn shard_end(&self, topic: &Topic, partition: i32) -> Result<i64, i16> {
        if self.leads_wal(topic, partition) {
            return Ok(self.wal_end(topic, partition));
        }
        let shard = self.partition_shard(topic, partition);
        let Some(leader) = self.shard_view(shard).leader else {
            return Err(LEADER_NOT_AVAILABLE);
        };
        let metrics = self.node.raft.metrics().borrow().clone();
        let Some(node) = metrics.membership_config.membership().get_node(&leader) else {
            return Err(LEADER_NOT_AVAILABLE);
        };
        let response = self
            .http
            .post(format!("http://{}/wal/{shard}/end-offset", node.addr))
            .json(&serde_json::json!({
                "topic": topic.name,
                "partition": partition,
            }))
            .send()
            .await
            .map_err(|_| LEADER_NOT_AVAILABLE)?;
        if !response.status().is_success() {
            return Err(LEADER_NOT_AVAILABLE);
        }
        let body: serde_json::Value = response.json().await.map_err(|_| LEADER_NOT_AVAILABLE)?;
        body.get("end")
            .and_then(serde_json::Value::as_i64)
            .ok_or(LEADER_NOT_AVAILABLE)
    }

    fn txn_record(&self, transactional_id: &str) -> Option<String> {
        self.node
            .read_local(&format!("txn/{transactional_id}"))
            .ok()
            .flatten()
    }

    /// This producer still has an ongoing transaction under `id`.
    fn txn_is_ongoing(&self, transactional_id: &str, producer_id: i64, epoch: i16) -> bool {
        let Some(raw) = self.txn_record(transactional_id) else {
            return false;
        };
        camus_metadata::txn_open(&raw)
            .ok()
            .flatten()
            .is_some_and(|open| open.producer_id == producer_id && open.epoch == epoch)
    }

    /// Kafka's last stable offset: the first offset of the earliest
    /// transaction still open on the partition, or the high watermark. A
    /// `read_committed` consumer that resets to the end starts here, so it
    /// still sees an open transaction that later commits.
    fn last_stable(&self, topic: &Topic, partition: i32, high_watermark: i64) -> i64 {
        let mut stable = high_watermark;
        // `wal` topics: the span stays on the shard until `EndTxn` (ADR 0019).
        if let Some(start) = self
            .wal_of(topic, partition)
            .and_then(|shard| shard.first_open_txn(&topic_id(topic), partition))
        {
            stable = stable.min(start);
        }
        // `r2` topics, and spans a seal or `NoteTxn` stored: ongoing
        // transactions in metadata, read a page at a time.
        // Past `TXN_SCAN_ROWS` the rest is not read, and an open span there
        // does not hold the offset back.
        let mut from = "txn/".to_string();
        let mut scanned = 0;
        while scanned < TXN_SCAN_ROWS {
            let want = TXN_PAGE.min(TXN_SCAN_ROWS - scanned);
            let Ok(rows) = self.node.scan_range_local(&from, "txn0", want) else {
                break;
            };
            scanned += rows.len();
            let full = rows.len() == want;
            for (key, raw) in &rows {
                from = format!("{key}\0");
                let Ok(Some(open)) = camus_metadata::txn_open(raw) else {
                    continue;
                };
                for span in open.spans {
                    if span.topic == topic.name && span.partition == partition {
                        stable = stable.min(span.start);
                    }
                }
            }
            if !full {
                return stable;
            }
        }
        tracing::warn!(
            topic = %topic.name,
            partition,
            "read_committed ListOffsets stopped after {TXN_SCAN_ROWS} transaction records"
        );
        stable
    }

    /// The open span on the shard leader, or `None` when this producer has
    /// not written one. `Err` when the leader cannot be asked.
    async fn shard_txn_span(
        &self,
        topic: &Topic,
        partition: i32,
        producer_id: i64,
    ) -> Result<Option<(i64, i64)>, i16> {
        if topic.durability != "wal" {
            return Ok(None);
        }
        if self.leads_wal(topic, partition) {
            return Ok(self
                .wal_of(topic, partition)
                .and_then(|shard| shard.txn_span(&topic_id(topic), partition, producer_id)));
        }
        let shard = self.partition_shard(topic, partition);
        let Some(leader) = self.shard_view(shard).leader else {
            return Err(LEADER_NOT_AVAILABLE);
        };
        let metrics = self.node.raft.metrics().borrow().clone();
        let Some(node) = metrics.membership_config.membership().get_node(&leader) else {
            return Err(LEADER_NOT_AVAILABLE);
        };
        let response = self
            .http
            .post(format!("http://{}/wal/{shard}/txn-span", node.addr))
            .json(&serde_json::json!({
                "topic": topic.name,
                "partition": partition,
                "producer_id": producer_id,
            }))
            .send()
            .await
            .map_err(|_| LEADER_NOT_AVAILABLE)?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(LEADER_NOT_AVAILABLE);
        }
        let body: serde_json::Value = response.json().await.map_err(|_| LEADER_NOT_AVAILABLE)?;
        let start = body.get("start").and_then(serde_json::Value::as_i64);
        let end = body.get("end").and_then(serde_json::Value::as_i64);
        match (start, end) {
            (Some(start), Some(end)) => Ok(Some((start, end))),
            _ => Err(LEADER_NOT_AVAILABLE),
        }
    }

    /// Freeze the span before EndTxn reads it. A batch that commits after
    /// this is refused by the shard and is not part of the transaction.
    async fn finish_wal_span(
        &self,
        topic: &Topic,
        partition: i32,
        producer_id: i64,
    ) -> Result<(), i16> {
        if self.leads_wal(topic, partition) {
            let Some(shard) = self.wal_of(topic, partition) else {
                return Err(LEADER_NOT_AVAILABLE);
            };
            return shard
                .finish_txn(topic_id(topic), partition, producer_id)
                .await
                .map_err(|_| LEADER_NOT_AVAILABLE);
        }
        let shard = self.partition_shard(topic, partition);
        let Some(leader) = self.shard_view(shard).leader else {
            return Err(LEADER_NOT_AVAILABLE);
        };
        let metrics = self.node.raft.metrics().borrow().clone();
        let Some(node) = metrics.membership_config.membership().get_node(&leader) else {
            return Err(LEADER_NOT_AVAILABLE);
        };
        let response = self
            .http
            .post(format!("http://{}/wal/{shard}/finish-txn", node.addr))
            .json(&serde_json::json!({
                "topic": topic.name,
                "partition": partition,
                "producer_id": producer_id,
            }))
            .send()
            .await
            .map_err(|_| LEADER_NOT_AVAILABLE)?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(LEADER_NOT_AVAILABLE)
        }
    }

    /// Drop the open span after metadata has stored it.
    async fn close_wal_span(
        &self,
        topic: &Topic,
        partition: i32,
        producer_id: i64,
    ) -> Result<(), i16> {
        if self.leads_wal(topic, partition) {
            let Some(shard) = self.wal_of(topic, partition) else {
                return Err(LEADER_NOT_AVAILABLE);
            };
            return shard
                .close_txn(topic_id(topic), partition, producer_id)
                .await
                .map_err(|_| LEADER_NOT_AVAILABLE);
        }
        let shard = self.partition_shard(topic, partition);
        let Some(leader) = self.shard_view(shard).leader else {
            return Err(LEADER_NOT_AVAILABLE);
        };
        let metrics = self.node.raft.metrics().borrow().clone();
        let Some(node) = metrics.membership_config.membership().get_node(&leader) else {
            return Err(LEADER_NOT_AVAILABLE);
        };
        let response = self
            .http
            .post(format!("http://{}/wal/{shard}/close-txn", node.addr))
            .json(&serde_json::json!({
                "topic": topic.name,
                "partition": partition,
                "producer_id": producer_id,
            }))
            .send()
            .await
            .map_err(|_| LEADER_NOT_AVAILABLE)?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(LEADER_NOT_AVAILABLE)
        }
    }

    /// Close every open span this transaction still has on a WAL shard.
    async fn close_producer_spans(
        &self,
        transactional_id: &str,
        producer_id: i64,
    ) -> Result<(), i16> {
        let Some(raw) = self.txn_record(transactional_id) else {
            return Ok(());
        };
        let partitions = camus_metadata::txn_partitions(&raw).map_err(|_| NOT_LEADER)?;
        for (name, partition) in partitions {
            let Some(topic) = self.topic(&name) else {
                continue;
            };
            if topic.durability != "wal" {
                continue;
            }
            if self
                .shard_txn_span(&topic, partition, producer_id)
                .await?
                .is_some()
            {
                self.close_wal_span(&topic, partition, producer_id).await?;
            }
        }
        Ok(())
    }

    /// One span per partition the transaction wrote. The WAL shard has the
    /// open range; a span already stored (a seal, or a `NoteTxn` from before
    /// ADR 0019) is used when the shard has none.
    async fn txn_ends(&self, transactional_id: &str) -> Result<Vec<TxnSpan>, i16> {
        let Some(raw) = self.txn_record(transactional_id) else {
            return Ok(Vec::new());
        };
        let Some(open) = camus_metadata::txn_open(&raw).map_err(|_| NOT_LEADER)? else {
            return Ok(Vec::new());
        };
        let mut ends = Vec::new();
        for (name, partition) in &open.partitions {
            let Some(topic) = self.topic(name) else {
                return Err(UNKNOWN_TOPIC);
            };
            if topic.durability == "wal" {
                self.finish_wal_span(&topic, *partition, open.producer_id)
                    .await?;
            }
            if let Some((start, end)) = self
                .shard_txn_span(&topic, *partition, open.producer_id)
                .await?
            {
                ends.push(TxnSpan {
                    topic: name.clone(),
                    partition: *partition,
                    start,
                    end,
                    producer_id: Some(open.producer_id),
                });
                continue;
            }
            let Some(span) = open
                .spans
                .iter()
                .find(|span| span.topic == *name && span.partition == *partition)
            else {
                continue;
            };
            // The stored span is the first batch's. The transaction's later
            // batches on the partition end before the log end now (ADR 0015).
            // An `r2` produce is acked after its metadata commit, so the
            // committed next offset is past every batch it acked.
            let end = if topic.durability == "wal" {
                self.shard_end(&topic, *partition).await?
            } else {
                self.partition_state(&topic, *partition)
                    .map_or(span.end, |state| state.next_offset.max(span.end))
            };
            ends.push(TxnSpan {
                end,
                producer_id: span.producer_id.or(Some(open.producer_id)),
                ..span.clone()
            });
        }
        Ok(ends)
    }

    /// Shard leader and voters as clients should see them. The shard leader
    /// records itself in metadata so brokers outside the shard can answer
    /// Metadata; until it has, this broker's own view is used.
    fn shard_view(&self, shard: u32) -> ShardView {
        let stored = self
            .node
            .read_local(&shard_key(shard))
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_else(|| self.local_shard_view(shard));
        let Some((_, leader, epoch)) = self.hints.get(shard) else {
            return stored;
        };
        if epoch <= stored.epoch {
            return stored;
        }
        ShardView {
            leader: Some(leader),
            voters: stored.voters,
            epoch,
        }
    }

    fn local_shard_view(&self, shard: u32) -> ShardView {
        let Some(wal) = self.wal.shard(shard) else {
            return ShardView {
                leader: None,
                voters: Vec::new(),
                epoch: -1,
            };
        };
        ShardView {
            leader: wal.leader(),
            voters: wal.voters(),
            epoch: self.shard_epoch(shard),
        }
    }

    /// This broker's epoch for a WAL shard: the base from metadata plus the
    /// shard's term.
    fn shard_epoch(&self, shard: u32) -> i32 {
        let base: i64 = self
            .node
            .read_local(&epoch_base_key(shard))
            .ok()
            .flatten()
            .and_then(|raw| raw.parse().ok())
            .unwrap_or(0);
        let term = self.wal.shard(shard).map(|wal| wal.term()).unwrap_or(0);
        i32::try_from(base.saturating_add(term as i64)).unwrap_or(i32::MAX)
    }

    /// The metadata group's term, the epoch of every `r2` partition.
    fn metadata_epoch(&self) -> i32 {
        i32::try_from(self.node.raft.metrics().borrow().current_term).unwrap_or(i32::MAX)
    }

    /// The leader epoch clients should see for a partition.
    fn partition_epoch(&self, topic: &Topic, partition: i32) -> i32 {
        if topic.durability == "wal" {
            self.shard_view(self.partition_shard(topic, partition))
                .epoch
        } else {
            self.r2_epoch(topic, partition)
        }
    }

    /// The epoch of an `r2` partition: the metadata group's term. A mirror's
    /// batches carry its source's epochs (ADR 0018), and a client that
    /// fetched one must find that epoch at or below the current one, or
    /// `OffsetForLeaderEpoch` reads it as truncation. So a mirror's epoch is
    /// the larger of the term and the newest epoch it copied. Both only grow.
    fn r2_epoch(&self, topic: &Topic, partition: i32) -> i32 {
        let term = self.metadata_epoch();
        // A promoted mirror keeps the source epochs of what it copied, and
        // its own batches must not go below them.
        if topic.mirror_of.is_none() && topic.promoted.is_none() {
            return term;
        }
        self.partition_state(topic, partition)
            .and_then(|state| state.epochs.last().map(|last| last.epoch))
            .map_or(term, |copied| copied.max(term))
    }

    /// Kafka's check of a client's `current_leader_epoch`: `-1` skips it, an
    /// older epoch is `FENCED_LEADER_EPOCH`, and a newer one, which this
    /// broker has not seen yet, is `UNKNOWN_LEADER_EPOCH`.
    fn check_leader_epoch(
        &self,
        topic: &Topic,
        partition: i32,
        current_leader_epoch: i32,
    ) -> Result<(), i16> {
        if current_leader_epoch < 0 {
            return Ok(());
        }
        let mine = self.leading_epoch(topic, partition);
        match current_leader_epoch.cmp(&mine) {
            std::cmp::Ordering::Less => Err(FENCED_LEADER_EPOCH),
            std::cmp::Ordering::Greater => Err(UNKNOWN_LEADER_EPOCH),
            std::cmp::Ordering::Equal => Ok(()),
        }
    }

    /// The epoch this broker leads a partition in, for checking a client's
    /// `current_leader_epoch`.
    fn leading_epoch(&self, topic: &Topic, partition: i32) -> i32 {
        if topic.durability == "wal" {
            self.shard_epoch(self.partition_shard(topic, partition))
        } else {
            self.r2_epoch(topic, partition)
        }
    }

    /// Record this broker as leader in metadata for each shard it leads, when
    /// the stored view differs.
    async fn announce_shard(&self) {
        for (id, wal) in self.wal.all() {
            // 2s, not one heartbeat: a loaded leader can be a few hundred
            // milliseconds past its last quorum ack and still be the leader.
            // A node that has never been acknowledged does not announce.
            if !wal.leads_quorum(Duration::from_secs(2)) {
                continue;
            }
            let mine = self.local_shard_view(id);
            let stored: Option<ShardView> = self
                .node
                .read_local(&shard_key(id))
                .ok()
                .flatten()
                .and_then(|raw| serde_json::from_str(&raw).ok());
            if stored.as_ref() == Some(&mine) {
                continue;
            }
            if let Ok(raw) = serde_json::to_string(&mine) {
                let _ = self.meta_write(shard_key(id), raw).await;
            }
        }
    }

    /// Tell peers this broker leads `id`, without waiting for the metadata write.
    async fn announce_quic(&self, endpoint: &camus_raft::quic::ControlEndpoint) {
        for (id, wal) in self.wal.all() {
            if !wal.is_leader() {
                continue;
            }
            let announcement = camus_raft::quic::Announcement {
                shard: id,
                term: wal.term(),
                leader: self.node_id as u64,
                epoch: self.shard_epoch(id),
            };
            let Ok(bytes) = camus_raft::codec::encode(&announcement) else {
                continue;
            };
            for voter in wal.voters() {
                if voter == self.node_id as u64 {
                    continue;
                }
                let Some(addr) = wal.voter_addr(voter) else {
                    continue;
                };
                let Ok(peer) = camus_raft::quic::ControlEndpoint::peer_socket(&addr) else {
                    continue;
                };
                let _ = endpoint.send_datagram(peer, &bytes).await;
            }
        }
    }

    fn topic(&self, name: &str) -> Option<Topic> {
        let raw = self
            .node
            .read_local(&camus_metadata::topic_storage_key(name))
            .ok()??;
        camus_metadata::parse_topic(&raw).ok()
    }

    /// Keep recently read sealed ranges on local disk too, under the memory
    /// cache.
    pub fn with_disk_cache(mut self, cache: camus_storage::DiskCache) -> Self {
        self.disk_cache = Some(cache);
        self
    }

    /// `range` of the sealed object `key`: from memory, else from local disk,
    /// else from object storage, kept in each tier it was missing from.
    async fn sealed_range(&self, key: &str, range: std::ops::Range<u64>) -> anyhow::Result<Bytes> {
        if let Some(bytes) = self.read_cache.get(key, &range) {
            return Ok(bytes);
        }
        if let Some(disk) = &self.disk_cache {
            if let Some(bytes) = disk.get(key, &range).await {
                self.read_cache.insert(key, &range, bytes.clone());
                return Ok(bytes);
            }
        }
        let bytes = self.bucket.get_range(key, range.clone()).await?;
        self.read_cache.insert(key, &range, bytes.clone());
        if let Some(disk) = &self.disk_cache {
            disk.insert(key, &range, bytes.clone());
        }
        Ok(bytes)
    }

    /// Up to `limit` sealed extents of `partition` that end after `after`, in
    /// offset order.
    fn extents_after(
        &self,
        topic: &Topic,
        partition: i32,
        state: &camus_metadata::Partition,
        after: i64,
        limit: usize,
    ) -> anyhow::Result<Vec<camus_metadata::Extent>> {
        let scan = |from: &str, to: &str, limit: usize| {
            self.node
                .scan_range_local(from, to, limit)
                .map_err(|err| err.to_string())
        };
        camus_metadata::extents_after(&scan, &topic.id, partition, state, after, limit)
            .map_err(anyhow::Error::msg)
    }

    /// Every sealed extent of `partition`, read a page at a time. For
    /// background passes over the whole partition, not request paths.
    fn all_extents(
        &self,
        topic: &Topic,
        partition: i32,
        state: &camus_metadata::Partition,
    ) -> anyhow::Result<Vec<camus_metadata::Extent>> {
        let mut all = Vec::new();
        loop {
            let after = all
                .last()
                .map_or(-1, |extent: &camus_metadata::Extent| extent.end);
            let page = self.extents_after(topic, partition, state, after, EXTENT_PAGE)?;
            let full = page.len() == EXTENT_PAGE;
            all.extend(page);
            if !full {
                return Ok(all);
            }
        }
    }

    /// The committed transaction spans cover every offset of this batch.
    fn txn_batch_committed(
        &self,
        topic_name: &str,
        partition: i32,
        producer_id: i64,
        start: i64,
        end: i64,
    ) -> bool {
        let Some(topic) = self.topic(topic_name) else {
            return false;
        };
        let Some(state) = self.partition_state(&topic, partition) else {
            return false;
        };
        (start..end).all(|offset| {
            state
                .txn_committed
                .iter()
                .any(|span| span.covers(offset, producer_id))
        })
    }

    fn partition_state(&self, topic: &Topic, partition: i32) -> Option<camus_metadata::Partition> {
        let raw = self
            .node
            .read_local(&camus_metadata::partition_storage_key(&topic.id, partition))
            .ok()??;
        camus_metadata::parse_partition(&raw).ok()
    }

    /// `Some` when every batch is one ongoing transaction on this partition.
    fn accept_txn(
        &self,
        txn_id: Option<&str>,
        info: &[camus_protocol::batch::BatchInfo],
        identities: &[camus_protocol::batch::ProducerBatch],
        topic: &str,
        partition: i32,
    ) -> Result<Option<(String, i64, i16)>, i16> {
        let any = info.iter().any(|batch| batch.transactional);
        let all = !info.is_empty() && info.iter().all(|batch| batch.transactional);
        let Some(id) = txn_id else {
            return if any { Err(TXN) } else { Ok(None) };
        };
        if !all {
            return Err(INVALID_REQUEST);
        }
        let Some(first) = identities.first() else {
            return Err(CORRUPT);
        };
        if identities.iter().any(|batch| {
            batch.producer_id != first.producer_id || batch.producer_epoch != first.producer_epoch
        }) {
            return Err(INVALID_REQUEST);
        }
        let get = |key: &str| self.node.read_local(key).map_err(|err| err.to_string());
        camus_metadata::txn_allows(
            &get,
            id,
            first.producer_id,
            first.producer_epoch,
            topic,
            partition,
        )?;
        Ok(Some((
            id.to_string(),
            first.producer_id,
            first.producer_epoch,
        )))
    }

    /// Broker settings DescribeConfigs reports for this broker, under Kafka's
    /// names: `(name, value, Kafka 4.4.0 default, ConfigType)`. They are set
    /// at startup, so all are read-only.
    fn broker_configs(&self) -> Vec<(&'static str, String, &'static str, i8)> {
        const BOOLEAN: i8 = 1;
        const STRING: i8 = 2;
        const INT: i8 = 3;
        const LONG: i8 = 5;
        let super_users: Vec<&str> = self.super_users.iter().map(String::as_str).collect();
        vec![
            ("broker.id", self.node_id.to_string(), "-1", INT),
            (
                "auto.create.topics.enable",
                self.auto_create_topics.to_string(),
                "true",
                BOOLEAN,
            ),
            (
                "num.partitions",
                self.default_partitions.to_string(),
                "1",
                INT,
            ),
            (
                "default.replication.factor",
                self.replication_factor(&self.default_durability)
                    .to_string(),
                "1",
                INT,
            ),
            (
                "message.max.bytes",
                self.message_max_bytes.to_string(),
                "1048588",
                INT,
            ),
            ("compression.type", "producer".into(), "producer", STRING),
            ("delete.topic.enable", "true".into(), "true", BOOLEAN),
            (
                "unclean.leader.election.enable",
                "false".into(),
                "false",
                BOOLEAN,
            ),
            ("log.cleanup.policy", "delete".into(), "delete", STRING),
            ("log.retention.ms", "604800000".into(), "604800000", LONG),
            ("log.retention.bytes", "-1".into(), "-1", LONG),
            (
                "log.retention.check.interval.ms",
                self.retention_check_ms.to_string(),
                "300000",
                LONG,
            ),
            (
                "log.cleaner.enable",
                (self.compact_ms > 0).to_string(),
                "true",
                BOOLEAN,
            ),
            (
                "file.delete.delay.ms",
                self.sweep_delay_ms.to_string(),
                "60000",
                LONG,
            ),
            (
                "offsets.retention.minutes",
                (self.offsets_retention_ms / 60_000).to_string(),
                "10080",
                INT,
            ),
            (
                "offsets.retention.check.interval.ms",
                self.offsets_check_ms.to_string(),
                "600000",
                LONG,
            ),
            (
                "transaction.max.timeout.ms",
                self.txn_max_timeout_ms.to_string(),
                "900000",
                INT,
            ),
            (
                "transactional.id.expiration.ms",
                self.txn_id_expiration_ms.to_string(),
                "604800000",
                INT,
            ),
            (
                "producer.id.expiration.ms",
                self.producer_id_expiration_ms.to_string(),
                "86400000",
                INT,
            ),
            (
                "allow.everyone.if.no.acl.found",
                self.allow_if_no_acl.to_string(),
                "false",
                BOOLEAN,
            ),
            ("super.users", super_users.join(";"), "", STRING),
        ]
    }

    /// The log directory DescribeLogDirs names: the bucket and key prefix.
    fn log_dir(&self) -> String {
        self.log_dir.clone()
    }

    /// The partition's high watermark: the sealed end, or the WAL end for a
    /// `wal` topic when that is further.
    fn high_watermark(&self, topic: &Topic, partition: i32) -> Option<i64> {
        let sealed = self.partition_state(topic, partition)?.next_offset;
        if topic.durability == "wal" {
            Some(sealed.max(self.wal_end(topic, partition)))
        } else {
            Some(sealed)
        }
    }

    /// The largest batch `topic` accepts: its `max.message.bytes`, or the
    /// broker's `message.max.bytes`.
    fn batch_limit(&self, topic: &Topic) -> usize {
        if topic.is_set("max.message.bytes") {
            usize::try_from(topic.config_i64("max.message.bytes")).unwrap_or(0)
        } else {
            self.message_max_bytes
        }
    }

    /// A compacting topic rejects a record with no key, with `INVALID_RECORD`
    /// as in Kafka.
    fn reject_null_key(&self, topic: &Topic, raw: &[u8]) -> Result<(), i16> {
        if !camus_protocol::compact::compacts(&topic.cleanup_policy) {
            return Ok(());
        }
        match camus_protocol::batch::has_null_key(raw, MAX_BATCH) {
            Ok(true) => Err(INVALID_RECORD),
            Ok(false) => Ok(()),
            Err(_) => Err(CORRUPT),
        }
    }

    /// Move each partition's log start past the sealed extents that
    /// `retention.ms` or `retention.bytes` no longer keeps.
    async fn enforce_retention(&self) {
        if !self.leader() {
            return;
        }
        let now = txn::now_ms();
        let mut cuts = Vec::new();
        for name in self.topic_names() {
            let Some(topic) = self.topic(&name) else {
                continue;
            };
            if !topic
                .cleanup_policy
                .split(',')
                .any(|policy| policy == "delete")
            {
                continue;
            }
            for partition in 0..topic.partitions {
                let Some(state) = self.partition_state(&topic, partition) else {
                    continue;
                };
                let Ok(extents) = self.all_extents(&topic, partition, &state) else {
                    continue;
                };
                if let Some(offset) = camus_compactor::retention::cut(
                    &extents,
                    state.log_start,
                    topic.retention_ms,
                    topic.retention_bytes,
                    now,
                ) {
                    cuts.push(camus_metadata::RecordCut {
                        topic: name.clone(),
                        partition,
                        offset,
                        high_watermark: -1,
                    });
                }
            }
        }
        // Mirrors refuse `DeleteRecords`; their own retention goes through
        // `TrimMirror` (ADR 0018).
        let (mirrors, plain): (Vec<_>, Vec<_>) = cuts.into_iter().partition(|cut| {
            self.topic(&cut.topic)
                .is_some_and(|topic| topic.mirror_of.is_some())
        });
        for (cuts, mirror) in [(plain, false), (mirrors, true)] {
            if cuts.is_empty() {
                continue;
            }
            let count = cuts.len() as u64;
            let command = if mirror {
                Command::TrimMirror { cuts }
            } else {
                Command::DeleteRecords { cuts }
            };
            match self.meta_apply(command).await {
                Ok(_) => {
                    camus_compactor::STATS
                        .retention_cuts
                        .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
                    tracing::info!(partitions = count, mirror, "retention moved log starts");
                }
                Err(err) => tracing::warn!(%err, "retention commit failed"),
            }
        }
    }

    /// Abort transactions that have been ongoing longer than their timeout.
    async fn abort_timed_out_transactions(&self) {
        if !self.leader() {
            return;
        }
        let Ok(rows) = self.node.scan_local("txn/") else {
            return;
        };
        let now = txn::now_ms();
        for (key, raw) in rows {
            let Ok(clock) = camus_metadata::txn_clock(&raw) else {
                continue;
            };
            if !clock.ongoing
                || clock.started_ms < 0
                || now.saturating_sub(clock.started_ms) <= i64::from(clock.timeout_ms)
            {
                continue;
            }
            let id = key.trim_start_matches("txn/").to_string();
            // The span lives on the WAL until now (ADR 0019). Read it before
            // the abort, then mark that range in the same commit. A span
            // already stored by a seal is left to the abort command.
            let ends = match self.txn_ends(&id).await {
                Ok(ends) => ends,
                Err(code) => {
                    tracing::warn!(transactional_id = %id, code, "could not read the open span");
                    continue;
                }
            };
            let stored = self
                .txn_record(&id)
                .and_then(|raw| camus_metadata::txn_open(&raw).ok().flatten());
            let mut commands = vec![Command::AbortTimedOutTxn {
                transactional_id: id.clone(),
                producer_id: clock.producer_id,
                producer_epoch: clock.epoch,
                now_ms: now,
            }];
            for span in &ends {
                let covered = stored.as_ref().is_some_and(|open| {
                    open.spans.iter().any(|item| {
                        item.topic == span.topic
                            && item.partition == span.partition
                            && item.start == span.start
                            && item.end == span.end
                    })
                });
                if !covered {
                    commands.push(Command::NoteTxn {
                        transactional_id: id.clone(),
                        producer_id: clock.producer_id,
                        producer_epoch: clock.epoch,
                        span: span.clone(),
                        skip_published: true,
                    });
                }
            }
            let command = if commands.len() == 1 {
                commands.remove(0)
            } else {
                Command::Batch(commands)
            };
            let Ok(response) = self.meta_apply(command).await else {
                continue;
            };
            let aborted = response.value.as_deref() == Some("1")
                || response
                    .each
                    .first()
                    .and_then(|child| child.value.as_deref())
                    == Some("1");
            if !aborted {
                continue;
            }
            tracing::info!(transactional_id = %id, "aborted a transaction past its timeout");
            for span in &ends {
                let Some(topic) = self.topic(&span.topic) else {
                    continue;
                };
                if topic.durability != "wal" {
                    continue;
                }
                if let Err(code) = self
                    .close_wal_span(&topic, span.partition, clock.producer_id)
                    .await
                {
                    tracing::warn!(transactional_id = %id, code, "the span stayed open after the abort");
                }
            }
        }
    }

    /// Remove transactional ids idle for `transactional.id.expiration.ms`.
    async fn expire_transactional_ids(&self) {
        if !self.leader() {
            return;
        }
        let Ok(rows) = self.node.scan_local("txn/") else {
            return;
        };
        let now = txn::now_ms();
        for (key, raw) in rows {
            let Ok(clock) = camus_metadata::txn_clock(&raw) else {
                continue;
            };
            let idle = clock.updated_ms < 0
                || now.saturating_sub(clock.updated_ms) >= self.txn_id_expiration_ms;
            if clock.ongoing || !idle {
                continue;
            }
            let _ = self
                .meta_apply(Command::ExpireTransactionalId {
                    transactional_id: key.trim_start_matches("txn/").to_string(),
                    producer_id: clock.producer_id,
                    producer_epoch: clock.epoch,
                    now_ms: now,
                    expiration_ms: self.txn_id_expiration_ms,
                })
                .await;
        }
    }

    /// Remove committed offsets of empty groups past `offsets.retention.minutes`.
    async fn expire_offsets(&self) {
        if !self.leader() {
            return;
        }
        let Ok(rows) = self.node.scan_local(camus_metadata::groups::group_prefix()) else {
            return;
        };
        let now = txn::now_ms();
        for (key, raw) in rows {
            let Some(group) = camus_metadata::groups::group_from_key(&key) else {
                continue;
            };
            // A share group has no committed offsets, and its record holds
            // the incarnation its share state is logged under (ADR 0026):
            // it never expires, as in Kafka.
            let share = serde_json::from_str::<camus_metadata::groups::GroupRecord>(&raw)
                .is_ok_and(|record| record.kind == "share");
            if share {
                continue;
            }
            let applied = self
                .node
                .group_write(Command::ExpireOffsets {
                    group: group.clone(),
                    now_ms: now,
                    retention_ms: self.offsets_retention_ms,
                })
                .await;
            let gone = applied.is_ok()
                && self
                    .node
                    .read_local(&key)
                    .is_ok_and(|stored| stored.is_none());
            if gone {
                self.coordinator.forget(&group);
            }
        }
    }

    /// Remove idempotent producer state Kafka would expire. Metadata decides
    /// per key; this only names the candidates.
    async fn expire_producer_state(&self) {
        if !self.leader() {
            return;
        }
        let Ok(rows) = self.node.scan_local("seq/") else {
            return;
        };
        let keys: Vec<(String, i32, i64)> = rows
            .iter()
            .filter_map(|(key, _)| {
                let rest = key.strip_prefix("seq/")?;
                let (rest, producer) = rest.rsplit_once('/')?;
                let (topic, partition) = rest.rsplit_once('/')?;
                Some((
                    topic.to_string(),
                    partition.parse().ok()?,
                    producer.parse().ok()?,
                ))
            })
            .collect();
        let now = txn::now_ms();
        for chunk in keys.chunks(500) {
            let _ = self
                .meta_apply(Command::ExpireProducers {
                    keys: chunk.to_vec(),
                    now_ms: now,
                    expiration_ms: self.producer_id_expiration_ms,
                })
                .await;
        }
    }

    /// Every object key an extent points into. Any read or parse failure is
    /// an error, because a missing reference would delete live data.
    fn referenced_objects(&self) -> anyhow::Result<std::collections::BTreeSet<String>> {
        let mut keys = std::collections::BTreeSet::new();
        let names: Vec<String> = match self.node.read_local(camus_metadata::topic_index_key())? {
            Some(raw) => serde_json::from_str(&raw)?,
            None => Vec::new(),
        };
        for name in names {
            let Some(raw) = self
                .node
                .read_local(&camus_metadata::topic_storage_key(&name))?
            else {
                continue;
            };
            let topic = camus_metadata::parse_topic(&raw).map_err(anyhow::Error::msg)?;
            for partition in 0..topic.partitions {
                let raw = self
                    .node
                    .read_local(&camus_metadata::partition_storage_key(&topic.id, partition))?
                    .ok_or_else(|| anyhow::anyhow!("{name}-{partition} has no partition row"))?;
                let state = camus_metadata::parse_partition(&raw).map_err(anyhow::Error::msg)?;
                keys.extend(
                    self.all_extents(&topic, partition, &state)?
                        .into_iter()
                        .map(|extent| extent.key),
                );
            }
        }
        Ok(keys)
    }

    /// Delete bundle objects that no extent has referenced for the delete
    /// delay. Runs on the metadata leader only.
    async fn sweep_objects(&self) -> anyhow::Result<()> {
        if !self.leader() {
            return Ok(());
        }
        // References are read before the listing. An object published after
        // that read is absent from the set; its ULID is younger than
        // `sweep_min_age_ms`, so this pass does not delete it. The listing
        // is one page at a time, so the pass does not hold every key.
        let referenced = self.referenced_objects()?;
        let mut listing = self.bucket.list_pages("bundle/");
        let mut sweeper = self.sweeper.lock().await;
        sweeper.begin();
        let stats = &camus_compactor::STATS;
        loop {
            let page = listing.next_page(SWEEP_PAGE).await?;
            if page.is_empty() {
                break;
            }
            let listed: Vec<camus_compactor::sweep::Listed> = page
                .into_iter()
                .map(|(key, size, modified_ms)| camus_compactor::sweep::Listed {
                    key,
                    size,
                    modified_ms,
                })
                .collect();
            let plan = sweeper.observe(
                &listed,
                &referenced,
                txn::now_ms(),
                self.sweep_min_age_ms,
                self.sweep_delay_ms,
            );
            for object in plan {
                if !self.leader() {
                    sweeper.finish();
                    return Ok(());
                }
                match self.bucket.delete(&object.key).await {
                    Ok(()) => {
                        stats
                            .objects_deleted
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats
                            .bytes_deleted
                            .fetch_add(object.size, std::sync::atomic::Ordering::Relaxed);
                    }
                    Err(err) => tracing::warn!(key = %object.key, %err, "orphan delete failed"),
                }
            }
        }
        sweeper.finish();
        stats
            .sweeps
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Rewrite sealed extents so each key keeps its newest record.
    async fn compact_sealed(&self) {
        if !self.leader() {
            return;
        }
        for name in self.topic_names() {
            let Some(topic) = self.topic(&name) else {
                continue;
            };
            if !camus_protocol::compact::compacts(&topic.cleanup_policy) {
                continue;
            }
            for partition in 0..topic.partitions {
                self.compact_partition(&topic, partition).await;
            }
        }
    }

    async fn compact_partition(&self, topic: &Topic, partition: i32) {
        // Each pass rewrites at most `COMPACT_PASS_BYTES` of sealed records.
        // A prefix larger than that continues on the next iteration, after
        // the range just replaced.
        let mut after = -1i64;
        loop {
            match self.compact_window(topic, partition, after).await {
                CompactMore::Stop => return,
                CompactMore::Again(end) => after = end,
            }
        }
    }

    /// Compact one byte-capped window starting after `after`.
    async fn compact_window(&self, topic: &Topic, partition: i32, after: i64) -> CompactMore {
        let Some(state) = self.partition_state(topic, partition) else {
            return CompactMore::Stop;
        };
        // `min.compaction.lag.ms`: only the leading extents whose newest
        // record is at least that old are compacted.
        let now = txn::now_ms();
        let lag = topic.config_i64("min.compaction.lag.ms");
        let mut window: Vec<camus_metadata::Extent> = Vec::new();
        let mut bytes = 0u64;
        let mut more = false;
        'scan: loop {
            let cursor = window.last().map_or(after, |extent| extent.end);
            let Ok(page) = self.extents_after(topic, partition, &state, cursor, EXTENT_PAGE) else {
                return CompactMore::Stop;
            };
            let full = page.len() == EXTENT_PAGE;
            for extent in page {
                if now.saturating_sub(extent.max_timestamp) < lag {
                    break 'scan;
                }
                let len = u64::from(extent.length);
                if !window.is_empty()
                    && (window.len() >= COMPACT_PASS_EXTENTS
                        || bytes.saturating_add(len) > COMPACT_PASS_BYTES)
                {
                    more = true;
                    break 'scan;
                }
                bytes = bytes.saturating_add(len);
                window.push(extent);
            }
            if !full {
                break;
            }
        }
        let Some(last) = window.last() else {
            return CompactMore::Stop;
        };
        let covered_start = window[0].start;
        let covered_end = last.end;
        let tombstones_before = now.saturating_sub(topic.config_i64("delete.retention.ms"));
        let mut bodies = Vec::new();
        for extent in &window {
            if extent.length == 0 {
                continue;
            }
            let end = extent.file_offset + u64::from(extent.length);
            let Ok(bytes) = self
                .bucket
                .get_range(&extent.key, extent.file_offset..end)
                .await
            else {
                return CompactMore::Stop;
            };
            bodies.push(bytes);
        }
        let committed = state.txn_committed;
        let aborted = state.txn_aborted;
        // Decoding, planning, and rebuilding run on the blocking pool, off
        // the threads that serve requests.
        let rebuilt = tokio::task::spawn_blocking(move || {
            if std::env::var("CAMUS_FAILPOINT").ok().as_deref() == Some("slow-compact") {
                if let Ok(path) = std::env::var("CAMUS_FAILPOINT_MARKER") {
                    let _ = std::fs::write(path, b"held");
                }
                std::thread::sleep(Duration::from_secs(3600));
            }
            let mut records = Vec::new();
            let mut base_timestamp = i64::MAX;
            let mut max_timestamp = i64::MIN;
            for bytes in bodies {
                let mut cursor = bytes;
                let sets =
                    camus_protocol::records::RecordBatchDecoder::decode_all(&mut cursor).ok()?;
                for set in sets {
                    for record in set.records {
                        let covers = |spans: &[camus_metadata::Span]| {
                            spans
                                .iter()
                                .any(|span| span.covers(record.offset, record.producer_id))
                        };
                        if record.transactional && !covers(&committed) && !covers(&aborted) {
                            return None;
                        }
                        if covers(&aborted) {
                            continue;
                        }
                        base_timestamp = base_timestamp.min(record.timestamp);
                        max_timestamp = max_timestamp.max(record.timestamp);
                        records.push(record);
                    }
                }
            }
            let kept = camus_protocol::compact::plan_expiring(&records, tombstones_before)?;
            let body = if kept.is_empty() {
                None
            } else {
                Some(camus_protocol::compact::rebuild(&kept).ok()?)
            };
            Some((base_timestamp, max_timestamp, body))
        })
        .await;
        let Ok(Some((mut base_timestamp, mut max_timestamp, rebuilt))) = rebuilt else {
            return CompactMore::Stop;
        };
        // When nothing survives, the prefix becomes an extent with no
        // object and no bytes. The log start stays where it is, as Kafka's
        // cleaner leaves it, and a fetch there moves on to the next record.
        let (object_key, length) = match rebuilt {
            None => (String::new(), 0),
            Some(body) => {
                let Ok(length) = u32::try_from(body.len()) else {
                    return CompactMore::Stop;
                };
                let object_key = camus_uploader::object_key();
                if self.bucket.put_new(&object_key, body).await.is_err() {
                    return CompactMore::Stop;
                }
                (object_key, length)
            }
        };
        if base_timestamp == i64::MAX {
            base_timestamp = 0;
            max_timestamp = 0;
        }
        match self
            .node
            .apply(Command::Compact {
                topic: topic.name.clone(),
                partition,
                covered_start: Some(covered_start),
                covered_end,
                object_key,
                file_offset: 0,
                length,
                base_timestamp,
                max_timestamp,
            })
            .await
        {
            Ok(response) if response.error_code == 0 && more => CompactMore::Again(covered_end),
            _ => CompactMore::Stop,
        }
    }

    /// Accept connections until the listener closes.
    /// Write a metadata snapshot to object storage on the leader. The object
    /// is `meta/snap/{term}-{index}.snap`. `meta/snap/CURRENT` names the
    /// newest one and moves at most once a second (ADR 0004).
    async fn metadata_snapshots(&self) {
        let interval_ms = std::env::var("CAMUS_META_SNAPSHOT_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(30_000);
        if interval_ms == 0 {
            return;
        }
        let every = std::env::var("CAMUS_META_SNAPSHOT_ENTRIES")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(10_000)
            .max(1);
        let interval = Duration::from_millis(interval_ms);
        let mut uploaded: Option<u64> = None;
        let mut since = Instant::now();
        let mut current_at: Option<Instant> = None;
        let mut pending: Option<String> = None;
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            if let Some(key) = pending.clone() {
                let due = current_at
                    .map(|at| at.elapsed() >= Duration::from_secs(1))
                    .unwrap_or(true);
                if due
                    && self
                        .bucket
                        .put("meta/snap/CURRENT", bytes::Bytes::from(key))
                        .await
                        .is_ok()
                {
                    current_at = Some(Instant::now());
                    pending = None;
                }
            }
            let metrics = self.node.raft.metrics().borrow().clone();
            if metrics.current_leader != Some(metrics.id) {
                continue;
            }
            let Some(applied) = metrics.last_applied.map(|id| id.index) else {
                continue;
            };
            let advanced = match uploaded {
                Some(prev) => applied > prev,
                None => applied > 0,
            };
            let by_count = uploaded.is_some_and(|prev| applied.saturating_sub(prev) >= every);
            let by_time = since.elapsed() >= interval;
            if !advanced || !(by_time || by_count) {
                continue;
            }
            let Ok(Some((term, index, body))) = self.node.snapshot_for_upload().await else {
                continue;
            };
            if uploaded.is_some_and(|prev| index <= prev) {
                continue;
            }
            let key = format!("meta/snap/{term}-{index}.snap");
            let missing = self.bucket.is_missing(&key).await.unwrap_or(true);
            if missing
                && self
                    .bucket
                    .put_new(&key, bytes::Bytes::from(body))
                    .await
                    .is_err()
            {
                tracing::warn!(%key, "metadata snapshot upload failed");
                continue;
            }
            uploaded = Some(index);
            since = Instant::now();
            META_SNAPSHOT_INDEX.store(index, std::sync::atomic::Ordering::Relaxed);
            META_SNAPSHOT_AT_MS.store(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|elapsed| elapsed.as_millis() as u64)
                    .unwrap_or(0),
                std::sync::atomic::Ordering::Relaxed,
            );
            pending = Some(key);
        }
    }

    pub async fn run(self: Arc<Self>, listener: TcpListener) {
        let snaps = Arc::clone(&self);
        tokio::spawn(async move { snaps.metadata_snapshots().await });
        tokio::spawn(crate::mirror::run_copier(
            Arc::clone(&self.node),
            self.bucket.clone(),
            Arc::clone(&self.coordinator),
        ));
        // Stale share state is swept (ADR 0026, step 3).
        let sweep = Arc::clone(&self);
        tokio::spawn(async move {
            let every = share_fetch::sweep_interval();
            loop {
                tokio::time::sleep(every).await;
                sweep.share_sweep().await;
            }
        });
        // Share-partition summaries for DescribeShareGroupOffsets (ADR 0026).
        let summaries = Arc::clone(&self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(share_fetch::SUMMARY_INTERVAL).await;
                summaries.share_summaries().await;
            }
        });
        let flush = Arc::clone(&self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(flush.flush_ms)) => {}
                    _ = flush.flush_now.notified() => {}
                }
                flush.flush().await;
                while flush.buffered.load(std::sync::atomic::Ordering::Relaxed) >= FLUSH_BYTES {
                    flush.flush().await;
                }
            }
        });
        if self.compact_ms > 0 {
            let compact = Arc::clone(&self);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(compact.compact_ms)).await;
                    compact.compact_sealed().await;
                }
            });
        }
        if self.retention_check_ms > 0 {
            let retention = Arc::clone(&self);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(retention.retention_check_ms)).await;
                    retention.enforce_retention().await;
                }
            });
        }
        if self.txn_abort_interval_ms > 0 {
            let txns = Arc::clone(&self);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(txns.txn_abort_interval_ms)).await;
                    txns.abort_timed_out_transactions().await;
                }
            });
        }
        if self.txn_cleanup_interval_ms > 0 {
            let txns = Arc::clone(&self);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(txns.txn_cleanup_interval_ms)).await;
                    txns.expire_transactional_ids().await;
                }
            });
        }
        if self.leader_balance_ms > 0 {
            let balancer = Arc::clone(&self);
            tokio::spawn(async move {
                let mut seen = std::collections::BTreeSet::new();
                loop {
                    tokio::time::sleep(Duration::from_millis(balancer.leader_balance_ms)).await;
                    balancer.balance_leaders(&mut seen).await;
                }
            });
        }
        if self.offsets_check_ms > 0 {
            let offsets = Arc::clone(&self);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(offsets.offsets_check_ms)).await;
                    offsets.expire_offsets().await;
                }
            });
        }
        if self.producer_id_check_ms > 0 {
            let producers = Arc::clone(&self);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(producers.producer_id_check_ms)).await;
                    producers.expire_producer_state().await;
                }
            });
        }
        if self.sweep_ms > 0 {
            let sweep = Arc::clone(&self);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(sweep.sweep_ms)).await;
                    if let Err(err) = sweep.sweep_objects().await {
                        tracing::warn!(%err, "object sweep skipped");
                    }
                }
            });
        }
        let upload = Arc::clone(&self);
        tokio::spawn(async move {
            let mut started = std::collections::BTreeSet::new();
            loop {
                for (id, _) in upload.wal.all() {
                    if started.insert(id) {
                        tokio::spawn(Arc::clone(&upload).upload_loop(id));
                    }
                }
                tokio::time::sleep(Duration::from_millis(upload.flush_ms)).await;
            }
        });
        tokio::spawn(groups::tick(
            Arc::clone(&self),
            Arc::clone(&self.coordinator),
        ));
        if let Some(endpoint) = camus_raft::quic::current() {
            let hints = self.hints.clone();
            endpoint
                .set_datagram_handler(move |bytes| {
                    let Ok(announcement) =
                        camus_raft::codec::decode::<camus_raft::quic::Announcement>(&bytes)
                    else {
                        return;
                    };
                    hints.note(
                        announcement.shard,
                        announcement.term,
                        announcement.leader,
                        announcement.epoch,
                    );
                })
                .await;
            let announcing = Arc::clone(&self);
            tokio::spawn(async move {
                let (heartbeat_ms, _, _) = camus_raft::quic::raft_timeouts();
                loop {
                    announcing.announce_quic(&endpoint).await;
                    tokio::time::sleep(Duration::from_millis(heartbeat_ms)).await;
                }
            });
        }
        let register = Arc::clone(&self);
        tokio::spawn(async move {
            let key = format!("broker/{}", register.node_id);
            let addr = format!("{}:{}", register.host, register.port);
            loop {
                let stored = register.node.read_local(&key).ok().flatten();
                if stored.as_deref() != Some(addr.as_str()) {
                    let _ = register.meta_write(key.clone(), addr.clone()).await;
                }
                if let Some(rack) = &register.rack {
                    let rack_key = format!("broker/{}/rack", register.node_id);
                    let stored = register.node.read_local(&rack_key).ok().flatten();
                    if stored.as_deref() != Some(rack.as_str()) {
                        let _ = register.meta_write(rack_key, rack.clone()).await;
                    }
                }
                register.announce_shard().await;
                let announce_ms = std::env::var("CAMUS_SHARD_ANNOUNCE_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(200);
                tokio::time::sleep(Duration::from_millis(announce_ms)).await;
            }
        });
        loop {
            let Ok((tcp, peer)) = listener.accept().await else {
                break;
            };
            let _ = tcp.set_nodelay(true);
            let kafka = Arc::clone(&self);
            tokio::spawn(async move {
                let socket = if let Some(acceptor) = &kafka.tls {
                    match acceptor.accept(tcp).await {
                        Ok(stream) => Socket::Tls(stream),
                        Err(err) => {
                            tracing::debug!(%err, "tls handshake failed");
                            return;
                        }
                    }
                } else {
                    Socket::Plain(tcp)
                };
                let _ = kafka.connection(socket, peer.ip().to_string()).await;
            });
        }
    }

    /// Serve one connection. However it ends, the share session it opened
    /// last ends with it, and its members' records are released (ADR 0026).
    async fn connection(&self, socket: Socket, host: String) -> anyhow::Result<()> {
        static CONNECTIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = CONNECTIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let served = self.serve(socket, host, id).await;
        self.share_disconnected(id).await;
        served
    }

    async fn serve(&self, mut socket: Socket, host: String, connection: u64) -> anyhow::Result<()> {
        // A client certificate is the principal on an mTLS listener, as on
        // Kafka's SSL listener, unless SASL is also required.
        let certified = socket.certificate_principal();
        let mut session = Session {
            connection,
            authed: !self.require_sasl,
            host,
            principal: if self.require_sasl { None } else { certified },
            mechanism: "PLAIN".into(),
            scram: None,
        };
        // Requests are read and handled in order; a produce's wait for its
        // commit may overlap the next requests, and replies go out in order.
        let mut inbound = BytesMut::with_capacity(64 * 1024);
        let mut queue: std::collections::VecDeque<Handled<'_>> = std::collections::VecDeque::new();
        loop {
            while matches!(queue.front(), Some(Handled::Now(_))) {
                let Some(Handled::Now(reply)) = queue.pop_front() else {
                    unreachable!("the front is a reply");
                };
                match reply {
                    Reply::Frame(frame) => {
                        if socket.write_all(&frame).await.is_err() {
                            return Ok(());
                        }
                    }
                    Reply::Chunks(chunks) => {
                        if socket.write_chunks(&chunks).await.is_err() {
                            return Ok(());
                        }
                    }
                    Reply::Silent => {}
                    Reply::Close => return Ok(()),
                }
            }
            let room = queue.len() < MAX_IN_FLIGHT;
            if room {
                match take_frame(&mut inbound) {
                    Framed::Body(body) => {
                        let handled = self.handle(body, &mut session).await;
                        queue.push_back(handled);
                        continue;
                    }
                    Framed::Bad => break,
                    Framed::Partial => {}
                }
            }
            enum Event {
                Read(std::io::Result<usize>),
                Done(Reply),
            }
            let waiting = matches!(queue.front(), Some(Handled::Later(_)));
            let event = tokio::select! {
                read = socket.read_buf(&mut inbound), if room => Event::Read(read),
                reply = async {
                    match queue.front_mut() {
                        Some(Handled::Later(rest)) => rest.as_mut().await,
                        _ => unreachable!("the front is waiting"),
                    }
                }, if waiting => Event::Done(reply),
            };
            match event {
                Event::Read(Ok(0)) | Event::Read(Err(_)) => break,
                Event::Read(Ok(_)) => {}
                Event::Done(reply) => {
                    if let Some(front) = queue.front_mut() {
                        *front = Handled::Now(reply);
                    }
                }
            }
        }
        Ok(())
    }

    async fn handle(&self, body: Bytes, session: &mut Session) -> Handled<'_> {
        let mut buf = body;
        let header = match decode_request_header_from_buffer(&mut buf) {
            Ok(header) => header,
            Err(_) => return Handled::Now(Reply::Close),
        };
        let Ok(key) = ApiKey::try_from(header.request_api_key) else {
            return Handled::Now(Reply::Close);
        };
        let version = header.request_api_version;
        tracing::debug!(
            api = header.request_api_key,
            version,
            correlation = header.correlation_id,
            "kafka request"
        );
        let allowed_before_auth = matches!(
            key,
            ApiKey::ApiVersions | ApiKey::SaslHandshake | ApiKey::SaslAuthenticate
        );
        if self.require_sasl && !session.authed && !allowed_before_auth {
            return Handled::Now(self.illegal_sasl(key, version, header.correlation_id));
        }
        if !frame::is_implemented(key, version) {
            return Handled::Now(unsupported(key, version, header.correlation_id));
        }
        let caller = Caller {
            principal: session
                .principal
                .clone()
                .unwrap_or_else(|| "User:ANONYMOUS".into()),
            host: session.host.clone(),
        };
        Handled::Now(match key {
            ApiKey::ApiVersions => self.api_versions(&header, &mut buf),
            ApiKey::Metadata => self.metadata(&header, &mut buf, &caller).await,
            ApiKey::CreateTopics => self.create_topics(&header, &mut buf, &caller).await,
            ApiKey::DeleteTopics => self.delete_topics(&header, &mut buf, &caller).await,
            ApiKey::DescribeConfigs => self.describe_configs(&header, &mut buf, &caller),
            ApiKey::Produce => {
                let started = Instant::now();
                return match self.produce(&header, &mut buf, &caller).await {
                    Handled::Now(reply) => {
                        crate::metrics::PRODUCE_LATENCY.record(started.elapsed());
                        Handled::Now(reply)
                    }
                    Handled::Later(rest) => Handled::Later(Box::pin(async move {
                        let reply = rest.await;
                        crate::metrics::PRODUCE_LATENCY.record(started.elapsed());
                        reply
                    })),
                };
            }
            ApiKey::Fetch => {
                let started = Instant::now();
                let reply = self.fetch(&header, &mut buf, &caller).await;
                crate::metrics::FETCH_LATENCY.record(started.elapsed());
                reply
            }
            ApiKey::ListOffsets => self.list_offsets(&header, &mut buf, &caller).await,
            ApiKey::SaslHandshake => self.sasl_handshake(&header, &mut buf, session),
            ApiKey::SaslAuthenticate => self.sasl_authenticate(&header, &mut buf, session),
            ApiKey::FindCoordinator => self.find_coordinator(&header, &mut buf, &caller).await,
            ApiKey::JoinGroup => self.join_group(&header, &mut buf, &caller).await,
            ApiKey::SyncGroup => self.sync_group(&header, &mut buf, &caller).await,
            ApiKey::Heartbeat => self.heartbeat(&header, &mut buf, &caller).await,
            ApiKey::LeaveGroup => self.leave_group(&header, &mut buf, &caller).await,
            ApiKey::OffsetCommit => self.offset_commit(&header, &mut buf, &caller).await,
            ApiKey::OffsetFetch => self.offset_fetch(&header, &mut buf, &caller).await,
            ApiKey::ListGroups => self.list_groups(&header, &mut buf, &caller).await,
            ApiKey::DescribeGroups => self.describe_groups(&header, &mut buf, &caller).await,
            ApiKey::DeleteGroups => self.delete_groups(&header, &mut buf, &caller).await,
            ApiKey::InitProducerId => self.init_producer_id(&header, &mut buf, &caller).await,
            ApiKey::CreatePartitions => self.create_partitions(&header, &mut buf, &caller).await,
            ApiKey::AlterConfigs => self.alter_configs(&header, &mut buf, &caller).await,
            ApiKey::IncrementalAlterConfigs => {
                self.incremental_alter_configs(&header, &mut buf, &caller)
                    .await
            }
            ApiKey::DeleteRecords => self.delete_records(&header, &mut buf, &caller).await,
            ApiKey::OffsetDelete => self.offset_delete(&header, &mut buf, &caller).await,
            ApiKey::DescribeCluster => self.describe_cluster(&header, &mut buf, &caller),
            ApiKey::AddPartitionsToTxn => {
                self.add_partitions_to_txn(&header, &mut buf, &caller).await
            }
            ApiKey::AddOffsetsToTxn => self.add_offsets_to_txn(&header, &mut buf, &caller).await,
            ApiKey::TxnOffsetCommit => self.txn_offset_commit(&header, &mut buf, &caller).await,
            ApiKey::EndTxn => self.end_txn(&header, &mut buf, &caller).await,
            ApiKey::DescribeTransactions => {
                self.describe_transactions(&header, &mut buf, &caller).await
            }
            ApiKey::ListTransactions => self.list_transactions(&header, &mut buf, &caller).await,
            ApiKey::DescribeAcls => self.describe_acls(&header, &mut buf, &caller).await,
            ApiKey::CreateAcls => self.create_acls(&header, &mut buf, &caller).await,
            ApiKey::DeleteAcls => self.delete_acls(&header, &mut buf, &caller).await,
            ApiKey::ConsumerGroupDescribe => {
                self.consumer_group_describe(&header, &mut buf, &caller)
                    .await
            }
            ApiKey::DescribeTopicPartitions => {
                self.describe_topic_partitions(&header, &mut buf, &caller)
                    .await
            }
            ApiKey::DescribeProducers => self.describe_producers(&header, &mut buf, &caller).await,
            ApiKey::DescribeLogDirs => self.describe_log_dirs(&header, &mut buf, &caller).await,
            ApiKey::DescribeUserScramCredentials => {
                self.describe_user_scram_credentials(&header, &mut buf, &caller)
                    .await
            }
            ApiKey::AlterUserScramCredentials => {
                self.alter_user_scram_credentials(&header, &mut buf, &caller)
                    .await
            }
            ApiKey::ElectLeaders => self.elect_leaders(&header, &mut buf, &caller).await,
            ApiKey::OffsetForLeaderEpoch => {
                self.offset_for_leader_epoch(&header, &mut buf, &caller)
                    .await
            }
            ApiKey::ConsumerGroupHeartbeat => {
                self.consumer_group_heartbeat(&header, &mut buf, &caller)
                    .await
            }
            ApiKey::ShareGroupHeartbeat => {
                self.share_group_heartbeat(&header, &mut buf, &caller).await
            }
            ApiKey::ShareGroupDescribe => {
                self.share_group_describe(&header, &mut buf, &caller).await
            }
            ApiKey::ShareFetch => {
                self.share_fetch(&header, &mut buf, &caller, session.connection)
                    .await
            }
            ApiKey::ShareAcknowledge => self.share_acknowledge(&header, &mut buf, &caller).await,
            ApiKey::DescribeShareGroupOffsets => {
                self.describe_share_group_offsets(&header, &mut buf, &caller)
                    .await
            }
            ApiKey::AlterShareGroupOffsets => {
                self.alter_share_group_offsets(&header, &mut buf, &caller)
                    .await
            }
            ApiKey::DeleteShareGroupOffsets => {
                self.delete_share_group_offsets(&header, &mut buf, &caller)
                    .await
            }
            _ => unsupported(key, version, header.correlation_id),
        })
    }

    fn illegal_sasl(&self, key: ApiKey, version: i16, correlation: i32) -> Reply {
        if key == ApiKey::Produce && frame::is_implemented(key, version) {
            let mut response = ProduceResponse::default();
            let mut topic_response = TopicProduceResponse::default();
            topic_response.name = topic_name("");
            topic_response.partition_responses = vec![partition_error(0, ILLEGAL_SASL)];
            response.responses.push(topic_response);
            return frame_of(version, correlation, &response);
        }
        error_frame(key, version, correlation, ILLEGAL_SASL)
    }

    fn api_versions(&self, header: &RequestHeader, buf: &mut Bytes) -> Reply {
        if ApiVersionsRequest::decode(buf, header.request_api_version).is_err() {
            return Reply::Close;
        }
        let mut response = ApiVersionsResponse::default();
        response.api_keys = frame::implemented_apis()
            .iter()
            .map(|api| {
                let mut version = ApiVersion::default();
                version.api_key = api.key as i16;
                version.min_version = api.min;
                version.max_version = api.max;
                version
            })
            .collect();
        // share.version 1: share groups, without the dead-letter queue that
        // level 2 means in Kafka 4.4.0 (ADR 0026). No other feature is
        // reported. The epoch only has to be stable and non-negative.
        response.supported_features = vec![SupportedFeatureKey::default()
            .with_name(StrBytes::from_static_str("share.version"))
            .with_min_version(0)
            .with_max_version(1)];
        response.finalized_features = vec![FinalizedFeatureKey::default()
            .with_name(StrBytes::from_static_str("share.version"))
            .with_min_version_level(1)
            .with_max_version_level(1)];
        response.finalized_features_epoch = 0;
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    async fn metadata(&self, header: &RequestHeader, buf: &mut Bytes, caller: &Caller) -> Reply {
        let Ok(request) = MetadataRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        // Kafka leaves out topics the caller may not describe when it lists
        // every topic, and reports them as unauthorized when they are named.
        let listing = request.topics.is_none();
        let auto_create = self.auto_create_topics
            && (header.request_api_version < 4 || request.allow_auto_topic_creation);
        let names = match request.topics {
            None => self.topic_names(),
            Some(topics) => topics
                .into_iter()
                .filter_map(|topic| {
                    let named = topic
                        .name
                        .as_ref()
                        .map(|name| name.0.to_string())
                        .filter(|name| !name.is_empty());
                    named.or_else(|| self.topic_name_by_id(&topic.topic_id))
                })
                .collect(),
        };
        let mut response = MetadataResponse::default();
        response.cluster_id = Some(StrBytes::from_static_str("camus"));
        let leader = self
            .node
            .raft
            .metrics()
            .borrow()
            .current_leader
            .map(|id| id as i32);
        response.controller_id = BrokerId(leader.unwrap_or(-1));
        response.brokers = self.broker_list();
        for name in names {
            if !listing && auto_create && self.topic(&name).is_none() {
                response.topics.push(self.auto_create(&name, caller).await);
                continue;
            }
            if self.allows(caller, auth::TOPIC, &name, auth::DESCRIBE) {
                response.topics.push(self.metadata_topic(&name, leader));
            } else if !listing {
                let mut denied = MetadataResponseTopic::default();
                denied.name = Some(topic_name(&name));
                denied.error_code = auth::TOPIC_FAILED;
                response.topics.push(denied);
            }
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    /// Create a topic a Metadata request named, as Kafka's
    /// `auto.create.topics.enable` does: with `CREATE` on the cluster or the
    /// topic, the broker's partition count, and the default durability. The
    /// first answer is `LEADER_NOT_AVAILABLE`, so the client asks again.
    async fn auto_create(&self, name: &str, caller: &Caller) -> MetadataResponseTopic {
        let mut topic = MetadataResponseTopic::default();
        topic.name = Some(topic_name(name));
        let allowed = self.allows(caller, auth::CLUSTER, auth::CLUSTER_NAME, auth::CREATE)
            || self.allows(caller, auth::TOPIC, name, auth::CREATE);
        if !allowed {
            topic.error_code = auth::TOPIC_FAILED;
            return topic;
        }
        if self.check_topic_name(name).is_err() {
            topic.error_code = INVALID_TOPIC;
            return topic;
        }
        let created = self
            .meta_apply(Command::CreateTopic {
                name: name.to_string(),
                id: Uuid::new_v4().to_string(),
                partitions: self.default_partitions,
                durability: self.default_durability.clone(),
                configs: Vec::new(),
            })
            .await;
        topic.error_code = match created {
            Ok(response) if response.error_code == 0 || response.error_code == 36 => {
                LEADER_NOT_AVAILABLE
            }
            Ok(response) => response.error_code,
            Err(_) => LEADER_NOT_AVAILABLE,
        };
        topic
    }

    fn topic_names(&self) -> Vec<String> {
        let Ok(Some(raw)) = self.node.read_local(camus_metadata::topic_index_key()) else {
            return Vec::new();
        };
        serde_json::from_str(&raw).unwrap_or_default()
    }

    fn broker_list(&self) -> Vec<MetadataResponseBroker> {
        let ids: Vec<NodeId> = self
            .node
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        ids.into_iter()
            .filter_map(|id| {
                let id = i32::try_from(id).ok()?;
                let raw = self.node.read_local(&format!("broker/{id}")).ok()??;
                let (host, port) = raw.rsplit_once(':')?;
                let port = port.parse().ok()?;
                let mut broker = MetadataResponseBroker::default();
                broker.node_id = BrokerId(id);
                broker.host = StrBytes::from_string(host.to_string());
                broker.port = port;
                broker.rack = self.broker_rack(id).map(StrBytes::from_string);
                Some(broker)
            })
            .collect()
    }

    fn metadata_topic(&self, name: &str, leader: Option<i32>) -> MetadataResponseTopic {
        let mut topic = MetadataResponseTopic::default();
        topic.name = Some(topic_name(name));
        let Some(stored) = self.topic(name) else {
            topic.error_code = UNKNOWN_TOPIC;
            topic.name = Some(topic_name(name));
            return topic;
        };
        topic.topic_id = Uuid::parse_str(&stored.id).unwrap_or_else(|_| Uuid::nil());
        for index in 0..stored.partitions {
            // A `wal` partition is led by the leader of its shard (ADR 0006,
            // ADR 0014), not by the metadata leader.
            let (leader, replicas) = if stored.durability == "wal" {
                let view = self.shard_view(self.partition_shard(&stored, index));
                let replicas: Vec<BrokerId> = view
                    .voters
                    .into_iter()
                    .filter_map(|id| i32::try_from(id).ok().map(BrokerId))
                    .collect();
                (view.leader.map(|id| id as i32), replicas)
            } else {
                (leader, leader.map(BrokerId).into_iter().collect())
            };
            let mut partition = MetadataResponsePartition::default();
            partition.partition_index = index;
            partition.error_code = if leader.is_some() {
                0
            } else {
                LEADER_NOT_AVAILABLE
            };
            partition.leader_id = BrokerId(leader.unwrap_or(-1));
            partition.leader_epoch = self.partition_epoch(&stored, index);
            if leader.is_some() {
                partition.replica_nodes = replicas.clone();
                partition.isr_nodes = replicas.clone();
            }
            topic.partitions.push(partition);
        }
        topic
    }

    /// Kafka's authorizer: super users may do anything; otherwise the ACLs
    /// decide, and a resource no ACL names follows
    /// `allow.everyone.if.no.acl.found`.
    fn allows(&self, caller: &Caller, resource_type: i8, name: &str, operation: i8) -> bool {
        if self.super_users.contains(&caller.principal) {
            return true;
        }
        self.acls().allows(
            &caller.principal,
            &caller.host,
            resource_type,
            name,
            operation,
            self.allow_if_no_acl,
        )
    }

    /// The stored ACLs, parsed once per change rather than once per check.
    fn acls(&self) -> Arc<camus_metadata::AclSet> {
        // The version is read before the ACLs, so a change racing this read
        // leaves an older version cached and is read again next time.
        let version = self.node.acl_version();
        if let Some((cached, acls)) = &*self.acl_cache.read().expect("acl cache") {
            if *cached == version {
                return Arc::clone(acls);
            }
        }
        let raw = self.node.read_local("acls").ok().flatten();
        let acls = Arc::new(camus_metadata::AclSet::parse(raw.as_deref()));
        *self.acl_cache.write().expect("acl cache") = Some((version, Arc::clone(&acls)));
        acls
    }

    async fn create_topics(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = CreateTopicsRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        if !self.leader() {
            return self.create_error(&request, header, NOT_LEADER);
        }
        let cluster_create = self.allows(caller, auth::CLUSTER, auth::CLUSTER_NAME, auth::CREATE);
        let mut response = CreateTopicsResponse::default();
        let version = header.request_api_version;
        for topic in request.topics {
            let name = topic.name.0.to_string();
            let configs: Vec<(String, Option<String>)> = topic
                .configs
                .iter()
                .map(|config| {
                    (
                        config.name.to_string(),
                        config.value.as_ref().map(|value| value.to_string()),
                    )
                })
                .collect();
            let durability = configs
                .iter()
                .find(|(config, _)| config == "durability.mode")
                .map(|(_, value)| value.clone().unwrap_or_default())
                .unwrap_or_else(|| self.default_durability.clone());
            let partitions = if topic.num_partitions == -1 {
                self.default_partitions
            } else {
                topic.num_partitions
            };
            let mut result = CreatableTopicResult::default();
            result.name = topic_name(&name);
            let mut checked =
                if cluster_create || self.allows(caller, auth::TOPIC, &name, auth::CREATE) {
                    self.check_new_topic(&name, &topic, partitions, &configs)
                } else {
                    Err((auth::TOPIC_FAILED, None))
                };
            if checked.is_ok() && !request.validate_only {
                checked = match self
                    .node
                    .create_topic(&name, partitions, durability.clone(), configs.clone())
                    .await
                {
                    Ok(created) if created.error_code == 0 => Ok(()),
                    Ok(created) => Err((created.error_code, None)),
                    Err(_) => Err((NOT_LEADER, None)),
                };
            }
            match checked {
                Ok(()) => {
                    let stored = if request.validate_only {
                        let mut draft = Topic::new(&name, "", partitions, &durability);
                        for (config, value) in &configs {
                            let _ = camus_metadata::config::edit(
                                &mut draft,
                                config,
                                camus_metadata::config::Op::Set,
                                value.as_deref(),
                                true,
                            );
                        }
                        Some(draft)
                    } else {
                        self.topic(&name)
                    };
                    result.num_partitions = partitions;
                    result.replication_factor = self.replication_factor(&durability);
                    if let Some(stored) = stored {
                        result.topic_id =
                            Uuid::parse_str(&stored.id).unwrap_or_else(|_| Uuid::nil());
                        if version >= 5 {
                            result.configs = Some(
                                self.topic_configs(&stored)
                                    .into_iter()
                                    .map(|row| {
                                        let mut out = camus_protocol::messages::create_topics_response::CreatableTopicConfigs::default();
                                        out.name = StrBytes::from_static_str(row.spec.name);
                                        out.value = Some(StrBytes::from_string(row.value));
                                        out.read_only = row.spec.create_only;
                                        out.config_source = row.source;
                                        out
                                    })
                                    .collect(),
                            );
                        }
                    }
                }
                Err((code, message)) => {
                    result.error_code = code;
                    result.error_message = message.map(StrBytes::from_string).or_else(|| {
                        (code == 36).then(|| {
                            StrBytes::from_string(format!("Topic '{name}' already exists."))
                        })
                    });
                    result.num_partitions = -1;
                    result.replication_factor = -1;
                }
            }
            response.topics.push(result);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    fn create_error(
        &self,
        request: &CreateTopicsRequest,
        header: &RequestHeader,
        code: i16,
    ) -> Reply {
        let mut response = CreateTopicsResponse::default();
        for topic in &request.topics {
            let mut result = CreatableTopicResult::default();
            result.name = topic_name(topic.name.0.as_str());
            result.error_code = code;
            response.topics.push(result);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    /// Check a CreateTopics entry the way Kafka does, with its message.
    fn check_new_topic(
        &self,
        name: &str,
        topic: &camus_protocol::messages::create_topics_request::CreatableTopic,
        partitions: i32,
        configs: &[(String, Option<String>)],
    ) -> Result<(), (i16, Option<String>)> {
        if self.topic(name).is_some() {
            return Err((36, None));
        }
        self.check_topic_name(name)?;
        if !topic.assignments.is_empty() {
            return Err((
                INVALID_REPLICA_ASSIGNMENT,
                Some("Camus places replicas itself; replica assignments are not accepted.".into()),
            ));
        }
        if partitions < 1 {
            return Err((
                INVALID_PARTITIONS,
                Some(format!(
                    "Number of partitions must be larger than 0, or -1 for the default; got {}.",
                    topic.num_partitions
                )),
            ));
        }
        let brokers = self.broker_list().len().max(1) as i16;
        if topic.replication_factor != -1
            && (topic.replication_factor < 1 || topic.replication_factor > brokers)
        {
            return Err((
                INVALID_REPLICATION_FACTOR,
                Some(format!(
                    "Replication factor must be -1 or between 1 and the {brokers} available brokers; got {}.",
                    topic.replication_factor
                )),
            ));
        }
        camus_metadata::config::check_create(configs)
            .map_err(|rejected| (rejected.code, Some(rejected.message)))
    }

    /// Kafka's topic name rules: 1 to 249 characters from `[a-zA-Z0-9._-]`,
    /// not `.` or `..`, and no collision with an existing name once `.` and
    /// `_` are treated as the same, since metric names cannot tell them apart.
    fn check_topic_name(&self, name: &str) -> Result<(), (i16, Option<String>)> {
        let invalid = |why: String| Err((INVALID_TOPIC, Some(why)));
        if name.is_empty() || name == "." || name == ".." {
            return invalid(format!("Topic name '{name}' is illegal."));
        }
        if name.len() > 249 {
            return invalid(format!(
                "Topic name '{name}' is longer than 249 characters."
            ));
        }
        if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        {
            return invalid(format!(
                "Topic name '{name}' contains a character other than ASCII alphanumerics, '.', '_', and '-'."
            ));
        }
        let folded = name.replace('.', "_");
        if let Some(existing) = self
            .topic_names()
            .into_iter()
            .find(|existing| existing != name && existing.replace('.', "_") == folded)
        {
            return invalid(format!(
                "Topic '{name}' collides with existing topic: {existing}"
            ));
        }
        Ok(())
    }

    /// The replica count Metadata reports for a topic of this durability.
    fn replication_factor(&self, durability: &str) -> i16 {
        if durability == "wal" {
            i16::try_from(self.shard_view(0).voters.len().max(1)).unwrap_or(i16::MAX)
        } else {
            1
        }
    }

    /// Every config of `topic` with its effective value and Kafka source.
    fn topic_configs(&self, topic: &Topic) -> Vec<ConfigView> {
        camus_metadata::config::SPECS
            .iter()
            .map(|spec| {
                let broker_value = match spec.name {
                    "max.message.bytes" => Some(self.message_max_bytes.to_string()),
                    "durability.mode" => Some(self.default_durability.clone()),
                    _ => None,
                };
                let (value, source) = if topic.is_set(spec.name) {
                    (topic.config(spec.name), CONFIG_SOURCE_TOPIC)
                } else if let Some(value) = broker_value.filter(|value| value != spec.default) {
                    (value, CONFIG_SOURCE_BROKER)
                } else if spec.name == "durability.mode" {
                    (topic.durability.clone(), CONFIG_SOURCE_DEFAULT)
                } else {
                    (spec.default.to_string(), CONFIG_SOURCE_DEFAULT)
                };
                ConfigView {
                    spec,
                    value,
                    source,
                }
            })
            .collect()
    }

    async fn delete_topics(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = DeleteTopicsRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let mut names: Vec<String> = request
            .topic_names
            .iter()
            .map(|name| name.0.to_string())
            .collect();
        for topic in &request.topics {
            if let Some(name) = &topic.name {
                names.push(name.0.to_string());
            } else if let Some(name) = self.topic_name_by_id(&topic.topic_id) {
                names.push(name);
            }
        }
        let mut response = DeleteTopicsResponse::default();
        for name in names {
            let code = if !self.allows(caller, auth::TOPIC, &name, auth::DELETE) {
                29
            } else if !self.leader() {
                NOT_LEADER
            } else {
                match self.node.delete_topic(&name).await {
                    Ok(result) => result.error_code,
                    Err(_) => NOT_LEADER,
                }
            };
            let mut result = DeletableTopicResult::default();
            result.name = Some(topic_name(&name));
            result.error_code = code;
            response.responses.push(result);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    fn resolve_topic(&self, name: &str, id: &Uuid, by_id: bool) -> String {
        if by_id || name.is_empty() {
            return self.topic_name_by_id(id).unwrap_or_default();
        }
        name.to_string()
    }

    fn topic_name_by_id(&self, id: &Uuid) -> Option<String> {
        self.node.read_local(&format!("id/{id}")).ok().flatten()
    }

    /// A group's share configs for `DescribeConfigs` (ADR 0026): each one
    /// Camus honors, with its override as a group config (source 8) or its
    /// default (source 5).
    fn group_configs(
        &self,
        group: &str,
        wanted: Option<&[StrBytes]>,
        synonyms: bool,
    ) -> Vec<DescribeConfigsResourceResult> {
        use camus_metadata::group_config::{self, Kind};
        let raw = self
            .node
            .read_local(&group_config::key(group))
            .ok()
            .flatten();
        let overrides = group_config::parse(raw.as_deref()).unwrap_or_default();
        let wanted = wanted.filter(|keys| !keys.is_empty());
        group_config::SPECS
            .iter()
            .filter(|spec| wanted.is_none_or(|keys| keys.iter().any(|key| key.as_str() == spec.name)))
            .map(|spec| {
                let value = group_config::value(&overrides, spec.name);
                let source = if overrides.contains_key(spec.name) {
                    CONFIG_SOURCE_GROUP
                } else {
                    CONFIG_SOURCE_DEFAULT
                };
                let mut out = DescribeConfigsResourceResult::default();
                out.name = StrBytes::from_static_str(spec.name);
                out.value = Some(StrBytes::from_string(value.clone()));
                out.config_source = source;
                // Kafka's config types: 1 boolean, 2 string, 3 int.
                out.config_type = match spec.kind {
                    Kind::Bool => 1,
                    Kind::Int { .. } => 3,
                    Kind::Only(_) | Kind::OffsetReset => 2,
                };
                if synonyms {
                    let mut synonym = camus_protocol::messages::describe_configs_response::DescribeConfigsSynonym::default();
                    synonym.name = StrBytes::from_static_str(spec.name);
                    synonym.value = Some(StrBytes::from_string(value));
                    synonym.source = source;
                    out.synonyms.push(synonym);
                }
                out
            })
            .collect()
    }

    fn describe_configs(&self, header: &RequestHeader, buf: &mut Bytes, caller: &Caller) -> Reply {
        let Ok(request) = DescribeConfigsRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let mut response = DescribeConfigsResponse::default();
        for resource in request.resources {
            let mut result = DescribeConfigsResult::default();
            result.resource_type = resource.resource_type;
            result.resource_name = resource.resource_name.clone();
            if resource.resource_type == BROKER_RESOURCE {
                let name = resource.resource_name.as_str();
                if !self.allows(
                    caller,
                    auth::CLUSTER,
                    auth::CLUSTER_NAME,
                    auth::DESCRIBE_CONFIGS,
                ) {
                    result.error_code = auth::CLUSTER_FAILED;
                } else if !name.is_empty() && name != self.node_id.to_string() {
                    result.error_code = INVALID_REQUEST;
                    result.error_message = Some(StrBytes::from_string(format!(
                        "Broker {} answers only for itself, not {name}",
                        self.node_id
                    )));
                } else {
                    let wanted = resource
                        .configuration_keys
                        .as_ref()
                        .filter(|keys| !keys.is_empty());
                    result.configs = self
                        .broker_configs()
                        .into_iter()
                        .filter(|(config, ..)| {
                            wanted.is_none_or(|keys| keys.iter().any(|key| key.as_str() == *config))
                        })
                        .map(|(config, value, kafka_default, config_type)| {
                            let mut out = DescribeConfigsResourceResult::default();
                            out.name = StrBytes::from_static_str(config);
                            out.config_source = if value == kafka_default {
                                CONFIG_SOURCE_DEFAULT
                            } else {
                                CONFIG_SOURCE_BROKER
                            };
                            out.value = Some(StrBytes::from_string(value));
                            out.read_only = true;
                            out.config_type = config_type;
                            out
                        })
                        .collect();
                }
            } else if resource.resource_type == camus_metadata::GROUP_CONFIG_RESOURCE {
                let group = resource.resource_name.as_str();
                if !self.allows(caller, auth::GROUP, group, auth::DESCRIBE_CONFIGS) {
                    result.error_code = auth::GROUP_FAILED;
                } else if group.is_empty() {
                    result.error_code = INVALID_REQUEST;
                    result.error_message =
                        Some(StrBytes::from_static_str("Group name must not be empty"));
                } else {
                    result.configs = self.group_configs(
                        group,
                        resource.configuration_keys.as_deref(),
                        request.include_synonyms,
                    );
                }
            } else if resource.resource_type != 2 {
                result.error_code = INVALID_REQUEST;
            } else if !self.allows(
                caller,
                auth::TOPIC,
                resource.resource_name.as_str(),
                auth::DESCRIBE_CONFIGS,
            ) {
                result.error_code = auth::TOPIC_FAILED;
            } else if let Some(topic) = self.topic(resource.resource_name.as_str()) {
                // Null asks for every config. An empty list is treated the
                // same way, since asking for no configs has no use.
                let wanted = resource
                    .configuration_keys
                    .as_ref()
                    .filter(|keys| !keys.is_empty());
                result.configs = self
                    .topic_configs(&topic)
                    .into_iter()
                    .filter(|row| {
                        wanted.is_none_or(|keys| keys.iter().any(|key| key.as_str() == row.spec.name))
                    })
                    .map(|row| {
                        let mut out = DescribeConfigsResourceResult::default();
                        out.name = StrBytes::from_static_str(row.spec.name);
                        out.value = Some(StrBytes::from_string(row.value.clone()));
                        out.read_only = row.spec.create_only;
                        out.config_source = row.source;
                        out.config_type = row.spec.config_type();
                        if request.include_documentation {
                            if let Some(note) = row.spec.note() {
                                out.documentation = Some(StrBytes::from_static_str(note));
                            }
                        }
                        if request.include_synonyms {
                            let mut synonym = camus_protocol::messages::describe_configs_response::DescribeConfigsSynonym::default();
                            synonym.name = StrBytes::from_static_str(row.spec.name);
                            synonym.value = Some(StrBytes::from_string(row.value));
                            synonym.source = row.source;
                            out.synonyms.push(synonym);
                        }
                        out
                    })
                    .collect();
            } else {
                result.error_code = UNKNOWN_TOPIC;
            }
            response.results.push(result);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    async fn init_producer_id(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = InitProducerIdRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let mut response = InitProducerIdResponse::default();
        response.producer_epoch = -1;
        if !self.leader() {
            response.error_code = NOT_LEADER;
            return frame_of(header.request_api_version, header.correlation_id, &response);
        }
        let transactional = request
            .transactional_id
            .as_ref()
            .filter(|id| !id.0.is_empty())
            .map(|id| id.0.to_string());
        // A transactional id needs WRITE on it. An idempotent producer needs
        // IDEMPOTENT_WRITE on the cluster or WRITE on some topic (KIP-679).
        let authorized = match &transactional {
            Some(id) => self.allows(caller, auth::TXN_ID, id, auth::WRITE),
            None => {
                self.allows(
                    caller,
                    auth::CLUSTER,
                    auth::CLUSTER_NAME,
                    auth::IDEMPOTENT_WRITE,
                ) || self
                    .topic_names()
                    .iter()
                    .any(|name| self.allows(caller, auth::TOPIC, name, auth::WRITE))
            }
        };
        if !authorized {
            response.error_code = if transactional.is_some() {
                auth::TXN_ID_FAILED
            } else {
                auth::CLUSTER_FAILED
            };
            return frame_of(header.request_api_version, header.correlation_id, &response);
        }
        if transactional.is_some()
            && (request.transaction_timeout_ms <= 0
                || i64::from(request.transaction_timeout_ms) > self.txn_max_timeout_ms)
        {
            response.error_code = INVALID_TRANSACTION_TIMEOUT;
            return frame_of(header.request_api_version, header.correlation_id, &response);
        }
        let applied = match &transactional {
            Some(id) => {
                self.node
                    .apply(Command::InitTransactionTimed {
                        transactional_id: id.clone(),
                        producer_id: request.producer_id.0,
                        producer_epoch: request.producer_epoch,
                        timeout_ms: request.transaction_timeout_ms,
                        now_ms: txn::now_ms(),
                    })
                    .await
            }
            None => {
                self.node
                    .init_producer(false, request.producer_id.0, request.producer_epoch)
                    .await
            }
        };
        match applied {
            Ok(result) if result.error_code == 0 => {
                let Some(value) = result.value else {
                    response.error_code = STORAGE;
                    return frame_of(header.request_api_version, header.correlation_id, &response);
                };
                let Some((id, epoch)) = value.split_once(',') else {
                    response.error_code = STORAGE;
                    return frame_of(header.request_api_version, header.correlation_id, &response);
                };
                response.producer_id = id.parse::<i64>().unwrap_or(-1).into();
                response.producer_epoch = epoch.parse::<i16>().unwrap_or(-1);
            }
            Ok(result) => response.error_code = result.error_code,
            Err(_) => response.error_code = NOT_LEADER,
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    /// Validate and queue every partition now, in request order; the wait for
    /// their commits is returned for the connection to run.
    async fn produce(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Handled<'_> {
        let Ok(request) = ProduceRequest::decode(buf, header.request_api_version) else {
            return Handled::Now(Reply::Close);
        };
        if request.acks != 0 && request.acks != 1 && request.acks != -1 {
            return Handled::Now(self.produce_all_error(&request, header, INVALID_REQUEST));
        }
        let txn_id = request
            .transactional_id
            .as_ref()
            .filter(|id| !id.0.is_empty())
            .map(|id| id.0.to_string());
        if let Some(id) = &txn_id {
            if !self.allows(caller, auth::TXN_ID, id, auth::WRITE) {
                return Handled::Now(self.produce_all_error(&request, header, auth::TXN_ID_FAILED));
            }
        }
        let mut response = ProduceResponse::default();
        let mut waiters = Vec::new();
        let mut held = Duration::ZERO;
        let deadline = Instant::now() + Duration::from_millis(request.timeout_ms.max(0) as u64);
        for topic in request.topic_data {
            let name = self.resolve_topic(
                topic.name.0.as_str(),
                &topic.topic_id,
                header.request_api_version >= 13,
            );
            let topic_index = response.responses.len();
            let mut topic_response = TopicProduceResponse::default();
            topic_response.name = topic_name(&name);
            topic_response.topic_id = topic.topic_id;
            let stored = self.topic(&name);
            if !self.allows(caller, auth::TOPIC, &name, auth::WRITE) {
                for partition in topic.partition_data {
                    if request.acks != 0 {
                        topic_response
                            .partition_responses
                            .push(partition_error(partition.index, 29));
                    }
                }
                response.responses.push(topic_response);
                continue;
            }
            for partition in topic.partition_data {
                match self
                    .enqueue_partition(
                        &name,
                        stored.as_ref(),
                        &partition.records,
                        partition.index,
                        request.acks,
                        request.timeout_ms,
                        txn_id.as_deref(),
                        &mut held,
                    )
                    .await
                {
                    Ok(Some(queued)) => {
                        let partition_index = topic_response.partition_responses.len();
                        topic_response
                            .partition_responses
                            .push(partition_error(partition.index, 0));
                        waiters.push((topic_index, partition_index, queued));
                    }
                    Ok(None) => {
                        if request.acks != 0 {
                            topic_response
                                .partition_responses
                                .push(partition_error(partition.index, 0));
                        }
                    }
                    Err(code) => {
                        if request.acks != 0 {
                            topic_response
                                .partition_responses
                                .push(partition_error(partition.index, code));
                        }
                    }
                }
            }
            if request.acks != 0 {
                response.responses.push(topic_response);
            }
        }
        let mut submitted = self.submit_wal(&mut waiters).await;
        if request.acks == 0 {
            return Handled::Now(Reply::Silent);
        }
        let version = header.request_api_version;
        let correlation = header.correlation_id;
        Handled::Later(Box::pin(async move {
            for ((topic_index, partition_index, queued), submitted) in
                waiters.into_iter().zip(submitted.drain(..))
            {
                let settled = match (queued, submitted) {
                    (Queued::R2(rx, stamp), _) => {
                        let wait = deadline.saturating_duration_since(Instant::now());
                        let settled = match tokio::time::timeout(wait, rx).await {
                            Ok(settled) => settled.unwrap_or(Err(NOT_LEADER)),
                            Err(_) => Err(REQUEST_TIMED_OUT),
                        };
                        // A replay waits on its original's extent too: after
                        // a leader change, its own fresh stamp can be lower.
                        match (settled, stamp) {
                            (Ok((offset, replayed)), Some(stamp)) => {
                                let stamp = replayed.map_or(stamp, |replayed| stamp.max(replayed));
                                commit_wait(stamp, deadline).await.map(|()| offset)
                            }
                            (settled, _) => settled.map(|(offset, _)| offset),
                        }
                    }
                    (Queued::Wal(produce), Some(Ok(pending))) => {
                        self.settle_wal(produce, pending).await
                    }
                    (Queued::Wal(_), Some(Err(code))) => Err(code),
                    (Queued::Wal(_), None) => Err(NOT_LEADER),
                };
                let row = &mut response.responses[topic_index].partition_responses[partition_index];
                match settled {
                    Ok(offset) => row.base_offset = offset,
                    Err(code) => {
                        row.error_code = code;
                        row.error_message = produce_message(code);
                    }
                }
            }
            // The hold already slowed this producer. Reporting it as
            // `throttle_time_ms` too would make a client that honors the throttle
            // wait a second time, so the time goes to a metric instead.
            PRODUCE_HOLD_MS.fetch_add(
                u64::try_from(held.as_millis()).unwrap_or(u64::MAX),
                std::sync::atomic::Ordering::Relaxed,
            );
            response.throttle_time_ms = 0;
            frame_of(version, correlation, &response)
        }))
    }

    /// Queue every WAL batch in `waiters`, one submission per shard in
    /// request order, so a request's partitions on one shard share a group
    /// commit instead of committing one after another. Returns one entry per
    /// waiter: `None` for r2, else the pending commit or its error code.
    async fn submit_wal(
        &self,
        waiters: &mut [(usize, usize, Queued)],
    ) -> Vec<Option<Result<camus_wal::Pending, i16>>> {
        let mut shards: Vec<(u32, Arc<Shard>, Vec<usize>)> = Vec::new();
        for (index, (_, _, queued)) in waiters.iter().enumerate() {
            let Queued::Wal(produce) = queued else {
                continue;
            };
            match shards.iter_mut().find(|(id, _, _)| *id == produce.shard_id) {
                Some((_, _, indexes)) => indexes.push(index),
                None => shards.push((produce.shard_id, produce.shard.clone(), vec![index])),
            }
        }
        let mut submitted: Vec<_> = waiters.iter().map(|_| None).collect();
        for (_, shard, indexes) in shards {
            let appends = indexes
                .iter()
                .map(|&index| match &mut waiters[index].2 {
                    Queued::Wal(produce) => produce.append.take().expect("unsubmitted append"),
                    Queued::R2(..) => unreachable!("indexes hold wal waiters"),
                })
                .collect();
            match shard.submit(appends).await {
                Ok(pending) => {
                    for (index, pending) in indexes.into_iter().zip(pending) {
                        submitted[index] = Some(Ok(pending));
                    }
                }
                Err(err) => {
                    let code = wal_error_code(&shard, err);
                    for index in indexes {
                        submitted[index] = Some(Err(code));
                    }
                }
            }
        }
        submitted
    }

    /// Wait for one submitted WAL batch, until the produce deadline, and
    /// record its transaction span once it commits.
    async fn settle_wal(
        &self,
        produce: WalProduce,
        pending: camus_wal::Pending,
    ) -> Result<i64, i16> {
        // Without a quorum the commit never comes. Kafka answers a produce
        // that outlives `timeout_ms` with REQUEST_TIMED_OUT; the entry may
        // still commit later, as in Kafka.
        let wait = produce.deadline.saturating_duration_since(Instant::now());
        let response = match tokio::time::timeout(wait, pending.wait()).await {
            Err(_) => return Err(REQUEST_TIMED_OUT),
            Ok(Err(err)) => return Err(wal_error_code(&produce.shard, err)),
            Ok(Ok(response)) => response,
        };
        if response.error_code != 0 {
            return Err(response.error_code);
        }
        self.arrived(&produce.topic, produce.partition);
        // The wait comes after the transaction is noted, so a wait that
        // times out never leaves a committed batch outside its span.
        let wait = response
            .stamp
            .filter(|_| produce.commit_wait)
            .map(|stamp| (stamp, produce.deadline));
        let offset = self.note_wal_txn(produce, response.base_offset).await?;
        if let Some((stamp, deadline)) = wait {
            commit_wait(stamp, deadline).await?;
        }
        Ok(offset)
    }

    /// Record a committed transactional batch's span, when the transaction
    /// ended before the batch committed.
    async fn note_wal_txn(&self, produce: WalProduce, base_offset: i64) -> Result<i64, i16> {
        let response = camus_wal::Response {
            base_offset,
            ..Default::default()
        };
        if let Some((id, producer, epoch)) = produce.txn {
            // The WAL apply recorded the span. Metadata hears about it at
            // EndTxn. A batch that commits after the transaction ended is
            // still aborted here, or read_committed would stop in front of it.
            if self.txn_is_ongoing(&id, producer, epoch) {
                return Ok(response.base_offset);
            }
            let start = response.base_offset;
            let end = start + i64::from(produce.records);
            // EndTxn already stored this batch. Aborting the whole open span
            // would hide the batches it committed.
            if self.txn_batch_committed(&produce.topic, produce.partition, producer, start, end) {
                return Ok(response.base_offset);
            }
            let noted = self
                .meta_apply(Command::NoteTxn {
                    transactional_id: id,
                    producer_id: producer,
                    producer_epoch: epoch,
                    span: TxnSpan {
                        topic: produce.topic,
                        partition: produce.partition,
                        start,
                        end,
                        producer_id: Some(producer),
                    },
                    skip_published: true,
                })
                .await;
            if let Some(code) = noted_error(&noted) {
                return Err(code);
            }
        }
        Ok(response.base_offset)
    }

    fn produce_all_error(
        &self,
        request: &ProduceRequest,
        header: &RequestHeader,
        code: i16,
    ) -> Reply {
        let mut response = ProduceResponse::default();
        for topic in &request.topic_data {
            let mut topic_response = TopicProduceResponse::default();
            topic_response.name = topic_name(topic.name.0.as_str());
            topic_response.topic_id = topic.topic_id;
            for partition in &topic.partition_data {
                topic_response
                    .partition_responses
                    .push(partition_error(partition.index, code));
            }
            response.responses.push(topic_response);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    /// A restore found two objects for this range whose batch bytes differ.
    fn restore_offline(&self, topic_id: &str, partition: i32) -> bool {
        self.node
            .read_local(&camus_metadata::offline_key(topic_id, partition))
            .ok()
            .flatten()
            .is_some()
    }

    async fn enqueue_partition(
        &self,
        name: &str,
        topic: Option<&Topic>,
        records: &Option<Bytes>,
        partition: i32,
        acks: i16,
        timeout_ms: i32,
        txn_id: Option<&str>,
        held: &mut Duration,
    ) -> Result<Option<Queued>, i16> {
        let Some(topic) = topic else {
            return Err(UNKNOWN_TOPIC);
        };
        if self.restore_offline(&topic.id, partition) {
            return Err(LEADER_NOT_AVAILABLE);
        }
        if topic.durability == "wal" {
            return self
                .write_wal(
                    name, topic, records, partition, acks, timeout_ms, txn_id, held,
                )
                .await;
        }
        if topic.durability != "r2" {
            return Err(INVALID_CONFIG);
        }
        if !self.leader() {
            return Err(NOT_LEADER);
        }
        // A mirror is always `r2`. Checked after leadership, so a broker
        // that has not applied a promotion yet sends the producer to the
        // leader, which has, instead of failing it for good (ADR 0018).
        if topic.mirror_of.is_some() {
            return Err(INVALID_TOPIC);
        }
        if partition < 0 || partition >= topic.partitions {
            return Err(UNKNOWN_TOPIC);
        }
        let Some(raw) = records else {
            return Ok(None);
        };
        if raw.is_empty() {
            return Ok(None);
        }
        let info = match batch::inspect(raw, self.batch_limit(topic)) {
            Ok(info) => info,
            Err(BatchError::TooLarge) => return Err(TOO_LARGE),
            Err(BatchError::Corrupt) => return Err(CORRUPT),
            Err(BatchError::Transactional) => return Err(TXN),
        };
        let identities = batch::producer_batches(raw, MAX_BATCH).map_err(|_| CORRUPT)?;
        self.reject_null_key(topic, raw)?;
        let txn = self.accept_txn(txn_id, &info, &identities, name, partition)?;
        let (tx, rx) = oneshot::channel();
        let deadline = Instant::now() + Duration::from_millis(timeout_ms.max(0) as u64);
        let waited = self
            .enqueue(
                deadline,
                Item {
                    topic: name.to_string(),
                    partition,
                    raw: raw.clone(),
                    records: info.iter().map(|batch| batch.records).sum(),
                    base_timestamp: info.first().map(|batch| batch.base_timestamp).unwrap_or(-1),
                    max_timestamp: info.last().map(|batch| batch.max_timestamp).unwrap_or(-1),
                    ack: if acks == 0 { None } else { Some(tx) },
                    txn_id: txn.as_ref().map(|(id, _, _)| id.clone()),
                    producer_id: txn.as_ref().map(|(_, id, _)| *id).unwrap_or(-1),
                    producer_epoch: txn.as_ref().map(|(_, _, epoch)| *epoch).unwrap_or(-1),
                    stamp: None,
                    term: None,
                },
            )
            .await;
        // A full `r2.buffer.limit` holds the produce in `enqueue`; report it.
        let (waited, stamp) = match waited {
            Ok(waited) => waited,
            Err(held_for) => {
                *held = (*held).max(held_for);
                return Err(REQUEST_TIMED_OUT);
            }
        };
        *held = (*held).max(waited);
        if acks == 0 {
            Ok(None)
        } else {
            let wait = stamp.filter(|_| commits_wait(topic));
            Ok(Some(Queued::R2(rx, wait)))
        }
    }

    async fn write_wal(
        &self,
        name: &str,
        topic: &Topic,
        records: &Option<Bytes>,
        partition: i32,
        acks: i16,
        timeout_ms: i32,
        txn_id: Option<&str>,
        held: &mut Duration,
    ) -> Result<Option<Queued>, i16> {
        let shard = self.partition_shard(topic, partition);
        let Some(wal) = self.wal.shard(shard) else {
            return Err(NOT_LEADER);
        };
        if wal.storage_failed() {
            return Err(STORAGE);
        }
        if !wal.is_leader() {
            return Err(NOT_LEADER);
        }
        if partition < 0 || partition >= topic.partitions {
            return Err(UNKNOWN_TOPIC);
        }
        let Some(state) = self.partition_state(topic, partition) else {
            return Err(UNKNOWN_TOPIC);
        };
        let Some(raw) = records else {
            return Ok(None);
        };
        if raw.is_empty() {
            return Ok(None);
        }
        let info = match batch::inspect(raw, self.batch_limit(topic)) {
            Ok(info) => info,
            Err(BatchError::TooLarge) => return Err(TOO_LARGE),
            Err(BatchError::Corrupt) => return Err(CORRUPT),
            Err(BatchError::Transactional) => return Err(TXN),
        };
        let identities = batch::producer_batches(raw, MAX_BATCH).map_err(|_| CORRUPT)?;
        self.reject_null_key(topic, raw)?;
        let txn = self.accept_txn(txn_id, &info, &identities, name, partition)?;
        if txn.is_some() && acks == 0 {
            return Err(INVALID_REQUEST);
        }
        let append = Append {
            topic: name.to_string(),
            partition,
            topic_id: topic_id(topic),
            epoch: self.shard_epoch(shard),
            raw: raw.clone(),
            records: info.iter().map(|batch| batch.records).sum(),
            base_timestamp: info.first().map(|batch| batch.base_timestamp).unwrap_or(-1),
            max_timestamp: info.last().map(|batch| batch.max_timestamp).unwrap_or(-1),
            floor: state.next_offset,
        };
        let mut produce = WalProduce {
            shard_id: shard,
            shard: wal,
            append: None,
            txn,
            topic: name.to_string(),
            partition,
            records: append.records,
            deadline: Instant::now() + Duration::from_millis(timeout_ms.max(0) as u64),
            commit_wait: commits_wait(topic),
        };
        // ADR 0005 backpressure: past the disk limit, hold the produce until
        // an upload seals enough, and report the hold as throttle time. The
        // batch is not appended while held, so a timeout loses nothing that
        // was acknowledged.
        let deadline = produce.deadline;
        let size = append.raw.len() as u64;
        let hold_start = Instant::now();
        // `acks=0` is held too: it is appended all the same.
        loop {
            let sealed = camus_wal::sealed();
            tokio::pin!(sealed);
            sealed.as_mut().enable();
            // `wal.disk.limit` bounds the broker's disk, so it counts every
            // shard this broker holds, not just this one (ADR 0014).
            let unsealed: u64 = self
                .wal
                .all()
                .iter()
                .map(|(_, shard)| shard.unsealed_bytes())
                .sum();
            if unsealed == 0 || unsealed + size <= self.wal_limit {
                break;
            }
            if Instant::now() >= deadline {
                *held = (*held).max(hold_start.elapsed());
                return Err(REQUEST_TIMED_OUT);
            }
            // A seal is what frees room; wait for one, not a timer.
            tokio::select! {
                _ = sealed => {}
                _ = tokio::time::sleep_until(deadline.into()) => {}
            }
        }
        *held = (*held).max(hold_start.elapsed());
        produce.append = Some(append);
        Ok(Some(Queued::Wal(produce)))
    }

    /// Split `upload` (commit order) into objects of at most `FLUSH_BYTES`,
    /// put them in parallel, and return the publish parts and seals for the
    /// objects that were stored, in order, up to the first failure. That
    /// prefix keeps every partition's ranges contiguous. The third value is
    /// `false` when any put failed; a stored object past the failure is left
    /// for the orphan sweep (ADR 0007).
    async fn put_objects(
        &self,
        upload: Vec<camus_wal::Batch>,
    ) -> (
        Vec<PublishPart>,
        Vec<ProducerNote>,
        Vec<SealDrop>,
        Vec<camus_metadata::ExtentStamp>,
        bool,
    ) {
        // Stamps go into objects and extents only while every broker reads
        // them (ADR 0018, phase 3); until then objects keep footer version 1.
        let stamping = STAMPED_OBJECTS.load(std::sync::atomic::Ordering::Acquire);
        let mut chunks: Vec<Vec<camus_wal::Batch>> = Vec::new();
        let mut size = 0usize;
        for batch in upload {
            if chunks.is_empty() || size + batch.bytes.len() > FLUSH_BYTES {
                chunks.push(Vec::new());
                size = 0;
            }
            size += batch.bytes.len();
            chunks.last_mut().expect("chunk").push(batch);
        }
        let mut puts = tokio::task::JoinSet::new();
        for (slot, chunk) in chunks.into_iter().enumerate() {
            let bucket = self.bucket.clone();
            let mut chunk = chunk;
            // Each partition's batches sit together in the object, so they
            // publish as one extent.
            chunk.sort_by_key(|batch| (batch.topic_id, batch.partition, batch.start));
            puts.spawn(async move {
                let mut heads = Vec::with_capacity(chunk.len());
                let mut notes = Vec::new();
                let mut pieces = Vec::with_capacity(chunk.len());
                for batch in chunk {
                    if let Ok(extra) =
                        producer_notes(&batch.topic, batch.partition, &batch.bytes, batch.start)
                    {
                        notes.extend(extra);
                    }
                    let stamp = batch.stamp.filter(|_| stamping);
                    heads.push((
                        batch.topic,
                        batch.topic_id,
                        batch.partition,
                        batch.start,
                        batch.end,
                        batch.base_timestamp,
                        batch.max_timestamp,
                        batch::leader_epoch(&batch.bytes),
                        stamp,
                    ));
                    pieces.push(Piece {
                        topic_id: batch.topic_id,
                        partition: batch.partition,
                        start: batch.start,
                        end: batch.end,
                        base_timestamp: batch.base_timestamp,
                        max_timestamp: batch.max_timestamp,
                        bytes: Bytes::from(batch.bytes),
                        stamp,
                    });
                }
                let (index, body) = camus_uploader::encode(&pieces);
                drop(pieces);
                let key = camus_uploader::object_key();
                let stored = bucket.put_new(&key, body).await.is_ok();
                (slot, key, heads, notes, index, stored)
            });
        }
        let mut done = Vec::new();
        while let Some(joined) = puts.join_next().await {
            if let Ok(result) = joined {
                done.push(result);
            }
        }
        done.sort_by_key(|(slot, ..)| *slot);
        let mut parts = Vec::new();
        let mut producers = Vec::new();
        let mut seals = Vec::new();
        let mut stamped = Vec::new();
        let mut all_put = true;
        for (expected, (slot, key, heads, notes, index, stored)) in done.into_iter().enumerate() {
            if !stored || slot != expected || !all_put {
                all_put = false;
                continue;
            }
            producers.extend(notes);
            for (
                (topic, topic_id, partition, start, end, base, max, epoch, stamp),
                (file_offset, length),
            ) in heads.into_iter().zip(index)
            {
                stamped.push(BatchStamp {
                    topic: topic.clone(),
                    partition,
                    object_key: key.clone(),
                    start,
                    stamp,
                });
                parts.push(PublishPart {
                    epoch,
                    topic: topic.clone(),
                    partition,
                    start,
                    end,
                    object_key: key.clone(),
                    file_offset,
                    length,
                    base_timestamp: base,
                    max_timestamp: max,
                });
                seals.push(SealDrop {
                    topic,
                    topic_id,
                    partition,
                    start,
                });
            }
        }
        let parts = coalesce(parts);
        let stamps = extent_stamps(&parts, &stamped);
        (parts, producers, seals, stamps, all_put)
    }

    /// Upload shard `id` for as long as the broker runs: a pass every upload
    /// interval, at once after a pass that filled its object, and with
    /// backoff after a failure. The shard is looked up each pass, since a
    /// truncate may replace it.
    async fn upload_loop(self: Arc<Self>, id: u32) {
        let mut failures = 0u32;
        let mut backlog = false;
        let mut quiet = QuietHold::default();
        loop {
            // A pass that filled its object leaves more behind; start the
            // next one at once so a backlog drains at R2's pace.
            let delay = if failures > 0 {
                retry_delay(failures)
            } else if backlog {
                Duration::ZERO
            } else {
                Duration::from_millis(self.flush_ms)
            };
            tokio::time::sleep(delay).await;
            let Some(wal) = self.wal.shard(id) else {
                continue;
            };
            match self.upload_shard(id, wal, &mut quiet).await {
                Upload::Failed => {
                    failures = failures.saturating_add(1);
                    backlog = false;
                    tracing::warn!(shard = id, failures, "wal upload failed; retrying");
                }
                Upload::Hold => {
                    failures = 0;
                    backlog = false;
                }
                pass => {
                    failures = 0;
                    backlog = pass == Upload::Full;
                }
            }
        }
    }

    /// One upload pass for one shard this broker leads. The shard is fixed
    /// for the whole pass, so a truncate mid-upload cannot seal into the
    /// shard that replaced it.
    async fn upload_shard(&self, id: u32, wal: Arc<Shard>, quiet: &mut QuietHold) -> Upload {
        if !wal.is_leader() {
            *quiet = QuietHold::default();
            return Upload::Done;
        }
        // Hold the whole pass, including the object put. A seal-only delay
        // would still publish, which is what a stuck quorum must not do for
        // this shard while the others continue.
        if std::env::var("CAMUS_FAILPOINT")
            .ok()
            .is_some_and(|raw| raw == format!("slow-seal:{id}"))
        {
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
        let pending = match wal.pending(UPLOAD_PASS_BYTES as u64).await {
            Ok(pending) => pending,
            Err(err) => {
                tracing::error!(%err, "reading unsealed wal batches");
                return Upload::Failed;
            }
        };
        if pending.is_empty() {
            *quiet = QuietHold::default();
            return Upload::Done;
        }
        let taken: usize = pending.iter().map(|batch| batch.bytes.len()).sum();
        let full = taken >= UPLOAD_PASS_BYTES;
        let mut ok = true;
        let mut drops = Vec::new();
        let mut upload = Vec::new();
        let mut cursor: BTreeMap<(String, i32), i64> = BTreeMap::new();
        for batch in pending {
            let topic = self
                .topic_name_by_id(&Uuid::from_bytes(batch.topic_id))
                .and_then(|name| self.topic(&name))
                .filter(|topic| topic_id(topic) == batch.topic_id);
            let Some(topic) = topic else {
                // A deleted topic's batches are dropped once the id has been
                // unknown long enough that a lagging replica is not the cause.
                if self.gone_long_enough(batch.topic_id) {
                    drops.push(SealDrop {
                        topic: batch.topic,
                        topic_id: batch.topic_id,
                        partition: batch.partition,
                        start: batch.start,
                    });
                }
                continue;
            };
            let Some(state) = self.partition_state(&topic, batch.partition) else {
                continue;
            };
            if batch.end <= state.next_offset {
                drops.push(SealDrop {
                    topic: batch.topic,
                    topic_id: batch.topic_id,
                    partition: batch.partition,
                    start: batch.start,
                });
                continue;
            }
            let key = (batch.topic.clone(), batch.partition);
            let next = cursor.get(&key).copied().unwrap_or(state.next_offset);
            if batch.start != next {
                continue;
            }
            cursor.insert(key, batch.end);
            upload.push(batch);
        }
        let queued: usize = upload.iter().map(|batch| batch.bytes.len()).sum();
        if queued == 0 {
            *quiet = QuietHold::default();
        } else {
            let started = quiet.since.get_or_insert_with(Instant::now);
            let waited = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            if !upload_due(queued, waited, self.flush_ms, self.quiet_ms) {
                return Upload::Hold;
            }
        }
        let times = crate::metrics::shard_times(id);
        if !upload.is_empty() {
            let started = Instant::now();
            let mut span_notes = self.seal_span_notes(&upload);
            let (parts, producers, seals, stamps, all_put) = self.put_objects(upload).await;
            // After the publish in the same entry, so the extents exist.
            if !stamps.is_empty() {
                span_notes.push(Command::StampExtents { stamps });
            }
            if !all_put {
                ok = false;
            }
            if !parts.is_empty() {
                let published = self.meta_publish(parts, producers, span_notes).await;
                let accepted = published.is_ok_and(|response| {
                    response.error_code == 0
                        && response.each.iter().all(|child| child.error_code == 0)
                });
                if !accepted {
                    ok = false;
                }
                if accepted && std::env::var("CAMUS_FAILPOINT").as_deref() == Ok("after-publish") {
                    // Test hook: die between the metadata commit and the WAL
                    // seal, the window ADR 0006 says a restart must survive
                    // without publishing an extent twice.
                    tracing::warn!("failpoint after-publish: aborting");
                    std::process::abort();
                }
                if accepted {
                    drops.extend(seals);
                }
            }
            if ok {
                times.upload.record(started.elapsed());
            }
        }
        let done = if !ok {
            Upload::Failed
        } else if full {
            Upload::Full
        } else {
            Upload::Done
        };
        if ok {
            *quiet = QuietHold::default();
        }
        if drops.is_empty() {
            return done;
        }
        // A shard without quorum never finishes the seal. Fail the pass so
        // this shard backs off instead of retrying on every flush interval.
        let started = Instant::now();
        match tokio::time::timeout(COMMIT_TIMEOUT, wal.seal(drops)).await {
            Ok(Ok(index)) => {
                times.seal.record(started.elapsed());
                let _ = wal.purge(index).await;
                done
            }
            _ => Upload::Failed,
        }
    }

    /// Buffer one `r2` batch. Returns how long it waited for buffer space.
    /// Buffer `item` for the next flush. Past `r2.buffer.limit`, wait for a
    /// flush to drain the buffer, until `deadline`. Returns how long it
    /// waited, or, past the deadline, `Err` with that time and nothing
    /// buffered.
    /// With the waited time, returns the stamp the item took.
    async fn enqueue(
        &self,
        deadline: Instant,
        mut item: Item,
    ) -> Result<(Duration, Option<i64>), Duration> {
        use std::sync::atomic::Ordering::Relaxed;
        let started = Instant::now();
        let size = item.raw.len();
        loop {
            let drained = self.drained.notified();
            tokio::pin!(drained);
            drained.as_mut().enable();
            let held = self.buffered.load(Relaxed);
            if held == 0 || held + size <= BUFFER_LIMIT {
                break;
            }
            tokio::select! {
                _ = drained => {}
                _ = tokio::time::sleep_until(deadline.into()) => {
                    return Err(started.elapsed());
                }
            }
        }
        let waited = started.elapsed();
        let stamp;
        {
            // Stamped under the lock, so stamps follow the buffer order that
            // offsets are assigned in.
            let mut buffer = self.buf.lock().await;
            item.stamp = r2_stamp();
            item.term = self.leading_term();
            stamp = item.stamp;
            buffer.push(item);
        }
        // A full object goes up now, from the flush task, not this producer.
        if self.buffered.fetch_add(size, Relaxed) + size >= FLUSH_BYTES {
            self.flush_now.notify_one();
        }
        Ok((waited, stamp))
    }

    /// The `r2` frontier (ADR 0018, phase 3): a stamp such that every `r2`
    /// batch this leader holds or will take with a lower stamp is
    /// published. `None` without a clock reading, or while a buffered item
    /// has no stamp.
    ///
    /// No flush is in flight while the flush lock is held, so every item
    /// taken from the buffer has been published or failed. Items are
    /// stamped under the buffer lock, so none is stamped between the
    /// reading here and the scan. A later item takes `latest` of a later
    /// time, which is above the reading's `earliest`.
    ///
    /// Only the metadata leader may report it, through its own log: a
    /// deposed leader's report cannot commit after a new leader takes
    /// items. A flush publishes only items buffered in the term it leads
    /// in, so a leader that loses and regains leadership cannot publish
    /// below a frontier reported in between.
    pub async fn r2_frontier(&self) -> Option<i64> {
        let clock = R2_CLOCK.get()?;
        // A flush can hold this through a slow put: skip the report then.
        let _gate = self.flush_lock.try_lock().ok()?;
        let buf = self.buf.lock().await;
        let earliest = clock.now()?.earliest_us;
        buf.iter()
            .try_fold(earliest, |lowest, item| Some(lowest.min(item.stamp?)))
    }

    async fn flush(&self) {
        let _gate = self.flush_lock.lock().await;
        // Stamps go into objects and extents only while every broker reads
        // them (ADR 0018, phase 3).
        let stamping = STAMPED_OBJECTS.load(std::sync::atomic::Ordering::Acquire);
        // At most `FLUSH_BYTES` (at least one item) per object, so a full
        // buffer becomes several bounded puts, not one huge one.
        let items: Vec<Item> = {
            let mut buf = self.buf.lock().await;
            let mut size = 0;
            let mut taken = 0;
            for item in buf.iter() {
                if taken > 0 && size + item.raw.len() > FLUSH_BYTES {
                    break;
                }
                size += item.raw.len();
                taken += 1;
            }
            self.buffered
                .fetch_sub(size, std::sync::atomic::Ordering::Relaxed);
            buf.drain(..taken).collect()
        };
        self.drained.notify_waiters();
        if items.is_empty() {
            return;
        }
        let fail = |items: Vec<Item>, code: i16| {
            for item in items {
                if let Some(ack) = item.ack {
                    let _ = ack.send(Err(code));
                }
            }
        };
        // An item from an earlier term of this leader's may sit below a
        // frontier another leader reported in between (ADR 0018, phase 3).
        if !self.leads_since(&items) {
            return fail(items, NOT_LEADER);
        }
        let mut next: BTreeMap<(String, i32), i64> = BTreeMap::new();
        let mut epochs: BTreeMap<(String, i32), i32> = BTreeMap::new();
        let mut ids: BTreeMap<String, [u8; 16]> = BTreeMap::new();
        for item in &items {
            let key = (item.topic.clone(), item.partition);
            if next.contains_key(&key) {
                continue;
            }
            let Some(topic) = self.topic(&item.topic) else {
                return fail(items, UNKNOWN_TOPIC);
            };
            let Some(state) = self.partition_state(&topic, item.partition) else {
                return fail(items, UNKNOWN_TOPIC);
            };
            next.insert(key.clone(), state.next_offset);
            epochs.insert(key, self.r2_epoch(&topic, item.partition));
            let id = Uuid::parse_str(&topic.id).unwrap_or_else(|_| Uuid::nil());
            ids.insert(item.topic.clone(), *id.as_bytes());
        }
        let mut sequences: BTreeMap<(String, i32), BTreeMap<i64, ProducerSeq>> = BTreeMap::new();
        // One result per item. Appends that share the object are filled in after publish.
        enum Plan {
            Replay(i64),
            Error(i16),
            Append,
        }
        let mut plans = Vec::with_capacity(items.len());
        let mut pieces = Vec::new();
        let mut notes = Vec::new();
        for item in &items {
            let identities = match batch::producer_batches(&item.raw, MAX_BATCH) {
                Ok(identities) => identities,
                Err(_) => {
                    plans.push(Plan::Error(CORRUPT));
                    continue;
                }
            };
            let key = (item.topic.clone(), item.partition);
            let known = sequences.entry(key).or_default();
            for identity in &identities {
                if identity.producer_id < 0 || known.contains_key(&identity.producer_id) {
                    continue;
                }
                if let Some(raw) = self
                    .node
                    .read_local(&sequence_key(
                        &item.topic,
                        item.partition,
                        identity.producer_id,
                    ))
                    .ok()
                    .flatten()
                {
                    if let Ok(seq) = serde_json::from_str::<ProducerSeq>(&raw) {
                        known.insert(identity.producer_id, seq);
                    }
                }
            }
            let class = match idempotence::classify(known, &identities) {
                Ok(class) => class,
                Err(code) => {
                    plans.push(Plan::Error(code));
                    continue;
                }
            };
            if let Class::Replay { base_offset } = class {
                plans.push(Plan::Replay(base_offset));
                continue;
            }
            let start = *next
                .get(&(item.topic.clone(), item.partition))
                .expect("offset");
            let epoch = *epochs
                .get(&(item.topic.clone(), item.partition))
                .expect("epoch");
            let sealed = match batch::seal(&item.raw, start, epoch, MAX_BATCH) {
                Ok(bytes) => bytes,
                Err(_) => {
                    plans.push(Plan::Error(CORRUPT));
                    continue;
                }
            };
            let end = start + i64::from(item.records);
            *next
                .get_mut(&(item.topic.clone(), item.partition))
                .expect("offset") = end;
            if let Class::Fresh = class {
                let mut at = start;
                for identity in &identities {
                    if identity.producer_id >= 0 {
                        notes.push(ProducerNote {
                            topic: item.topic.clone(),
                            partition: item.partition,
                            producer_id: identity.producer_id,
                            producer_epoch: identity.producer_epoch,
                            base_sequence: identity.base_sequence,
                            records: identity.records,
                            base_offset: at,
                        });
                        idempotence::record(
                            known.entry(identity.producer_id).or_default(),
                            identity.producer_epoch,
                            identity.base_sequence,
                            identity.records,
                            at,
                        );
                    }
                    at += i64::from(identity.records);
                }
            }
            plans.push(Plan::Append);
            pieces.push(Piece {
                topic_id: *ids.get(&item.topic).expect("id"),
                partition: item.partition,
                start,
                end,
                base_timestamp: item.base_timestamp,
                max_timestamp: item.max_timestamp,
                bytes: sealed,
                stamp: item.stamp.filter(|_| stamping),
            });
        }
        let mut span_notes = Vec::new();
        let mut noted = pieces.iter();
        for (item, plan) in items.iter().zip(&plans) {
            let Some(id) = item.txn_id.clone() else {
                if matches!(plan, Plan::Append) {
                    let _ = noted.next();
                }
                continue;
            };
            let (start, end) = match plan {
                Plan::Replay(offset) => (*offset, offset + i64::from(item.records)),
                Plan::Append => {
                    let Some(piece) = noted.next() else {
                        return fail(items, STORAGE);
                    };
                    (piece.start, piece.end)
                }
                Plan::Error(_) => continue,
            };
            if self.txn_span_open(&id, &item.topic, item.partition) {
                continue;
            }
            span_notes.push(Command::NoteTxn {
                transactional_id: id,
                producer_id: item.producer_id,
                producer_epoch: item.producer_epoch,
                span: TxnSpan {
                    topic: item.topic.clone(),
                    partition: item.partition,
                    start,
                    end,
                    producer_id: Some(item.producer_id),
                },
                skip_published: true,
            });
        }
        let mut parts = Vec::new();
        if !pieces.is_empty() {
            // Encode each partition's batches together, so they publish as one
            // extent, and map the offsets back to `pieces` order.
            let mut order: Vec<usize> = (0..pieces.len()).collect();
            order.sort_by_key(|&at| (pieces[at].topic_id, pieces[at].partition, pieces[at].start));
            let sorted: Vec<Piece> = order.iter().map(|&at| pieces[at].clone()).collect();
            let (sorted_index, body) = camus_uploader::encode(&sorted);
            drop(sorted);
            let mut index = vec![(0, 0); pieces.len()];
            for (at, located) in order.into_iter().zip(sorted_index) {
                index[at] = located;
            }
            let object_key = camus_uploader::object_key();
            if self.bucket.put_new(&object_key, body).await.is_err() {
                return fail(items, STORAGE);
            }
            let appended = items.iter().zip(&plans).filter_map(|(item, plan)| {
                if matches!(plan, Plan::Append) {
                    Some(item)
                } else {
                    None
                }
            });
            let mut stamped = Vec::new();
            for (item, (file_offset, length)) in appended.zip(index) {
                let start = pieces[parts.len()].start;
                stamped.push(BatchStamp {
                    topic: item.topic.clone(),
                    partition: item.partition,
                    object_key: object_key.clone(),
                    start,
                    stamp: item.stamp.filter(|_| stamping),
                });
                parts.push(PublishPart {
                    epoch: epochs
                        .get(&(item.topic.clone(), item.partition))
                        .copied()
                        .unwrap_or(-1),
                    topic: item.topic.clone(),
                    partition: item.partition,
                    start,
                    end: start + i64::from(item.records),
                    object_key: object_key.clone(),
                    file_offset,
                    length,
                    base_timestamp: item.base_timestamp,
                    max_timestamp: item.max_timestamp,
                });
            }
            let parts = coalesce(parts);
            let stamps = extent_stamps(&parts, &stamped);
            // After the publish in the same entry, so the extents exist.
            // With the term the items were stamped in, once every member
            // reads it, so a publish that waited out two elections lands
            // unstamped.
            if !stamps.is_empty() {
                let term = items
                    .first()
                    .and_then(|item| item.term)
                    .filter(|_| STAMP_TERMS.load(std::sync::atomic::Ordering::Acquire));
                span_notes.push(match term {
                    Some(term) => Command::StampExtentsAt { stamps, term },
                    None => Command::StampExtents { stamps },
                });
            }
            // Again after the put, which can take long enough for leadership
            // to move away and back.
            if !self.leads_since(&items) {
                return fail(items, NOT_LEADER);
            }
            let published = tokio::time::timeout(
                COMMIT_TIMEOUT,
                self.node.publish_with(parts, notes, span_notes),
            )
            .await;
            let code = match published {
                Ok(Ok(response)) => publish_note_error(&response),
                Ok(Err(_)) => Some(NOT_LEADER),
                Err(_) => Some(REQUEST_TIMED_OUT),
            };
            if let Some(code) = code {
                return fail(items, code);
            }
            for item in &items {
                self.arrived(&item.topic, item.partition);
            }
        } else {
            for command in span_notes {
                let applied = self.meta_apply(command).await;
                if let Some(code) = noted_error(&applied) {
                    return fail(items, code);
                }
            }
        }
        let mut appends = pieces.iter();
        for (item, plan) in items.into_iter().zip(plans) {
            let settled = match plan {
                Plan::Replay(offset) => Ok((
                    offset,
                    self.published_stamp(&item.topic, item.partition, offset),
                )),
                Plan::Error(code) => Err(code),
                Plan::Append => appends
                    .next()
                    .map(|piece| (piece.start, None))
                    .ok_or(STORAGE),
            };
            if let Some(ack) = item.ack {
                let _ = ack.send(settled);
            }
        }
    }

    async fn fetch(&self, header: &RequestHeader, buf: &mut Bytes, caller: &Caller) -> Reply {
        let Ok(request) = FetchRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let mut response = FetchResponse::default();
        let client_rack = request.rack_id.as_str();
        let version = header.request_api_version;
        let deadline = Instant::now() + Duration::from_millis(request.max_wait_ms.max(0) as u64);
        let min_bytes = usize::try_from(request.min_bytes.max(1)).unwrap_or(1);
        // Woken when a batch commits on one of these partitions here.
        let mut watching = Watching::new(self);
        loop {
            response.responses.clear();
            let mut bytes = 0usize;
            for topic in &request.topics {
                let name = self.resolve_topic(
                    topic.topic.0.as_str(),
                    &topic.topic_id,
                    header.request_api_version >= 13,
                );
                let mut topic_response = FetchableTopicResponse::default();
                topic_response.topic = topic_name(&name);
                topic_response.topic_id = topic.topic_id;
                let stored = self.topic(&name);
                if !self.allows(caller, auth::TOPIC, &name, auth::READ) {
                    for partition in &topic.partitions {
                        let mut row =
                            camus_protocol::messages::fetch_response::PartitionData::default();
                        row.partition_index = partition.partition;
                        row.error_code = 29;
                        topic_response.partitions.push(row);
                    }
                    response.responses.push(topic_response);
                    continue;
                }
                for partition in &topic.partitions {
                    watching.add((name.clone(), partition.partition));
                }
                // Several partitions at once, answered in request order.
                let pending: Vec<_> = topic
                    .partitions
                    .iter()
                    .map(|partition| {
                        self.fetch_partition(
                            stored.as_ref(),
                            partition.partition,
                            partition.current_leader_epoch,
                            partition.fetch_offset,
                            partition.partition_max_bytes,
                            request.isolation_level,
                            client_rack,
                            version,
                        )
                    })
                    .collect();
                let rows: Vec<PartitionData> = futures::stream::iter(pending)
                    .buffered(FETCH_PARTITIONS)
                    .collect()
                    .await;
                for row in rows {
                    bytes += row.records.as_ref().map_or(0, |records| records.len());
                    topic_response.partitions.push(row);
                }
                response.responses.push(topic_response);
            }
            let now = Instant::now();
            if bytes >= min_bytes || now >= deadline {
                break;
            }
            // A commit here wakes this at once. Data that arrives some other
            // way (published by another broker) is found by the fallback.
            let wait = deadline.saturating_duration_since(now).min(FETCH_RECHECK);
            tokio::select! {
                _ = watching.wake.notified() => {}
                _ = tokio::time::sleep(wait) => {}
            }
        }
        drop(watching);
        let shared: Vec<Bytes> = response
            .responses
            .iter()
            .flat_map(|topic| topic.partitions.iter())
            .filter_map(|part| part.records.clone())
            .filter(|records| !records.is_empty())
            .collect();
        frame_of_shared(
            header.request_api_version,
            header.correlation_id,
            &response,
            &shared,
        )
    }

    async fn fetch_partition(
        &self,
        topic: Option<&Topic>,
        partition: i32,
        current_leader_epoch: i32,
        offset: i64,
        max_bytes: i32,
        isolation: i8,
        client_rack: &str,
        version: i16,
    ) -> PartitionData {
        let mut row = PartitionData::default();
        row.partition_index = partition;
        let Some(topic) = topic else {
            row.error_code = UNKNOWN_TOPIC;
            return row;
        };
        if self.restore_offline(&topic.id, partition) {
            row.error_code = LEADER_NOT_AVAILABLE;
            return row;
        }
        if let Some(preferred) = self.preferred_read_replica(topic, partition, client_rack, version)
        {
            row.preferred_read_replica = BrokerId(preferred);
            row.error_code = 0;
            return row;
        }
        if !self.can_fetch(topic, partition) {
            row.error_code = NOT_LEADER;
            return row;
        }
        if let Err(code) = self.check_leader_epoch(topic, partition, current_leader_epoch) {
            row.error_code = code;
            return row;
        }
        let limit = max_bytes.max(0) as usize;
        // Publish seals the WAL after the metadata write. A fetch that reads
        // metadata first can miss batches sealed before the WAL read. Retry
        // when that prefix moves.
        for _ in 0..8 {
            let Some(state) = self.partition_state(topic, partition) else {
                row.error_code = UNKNOWN_TOPIC;
                return row;
            };
            let sealed = state.next_offset;
            let wal_end = self.wal_end(topic, partition);
            let high_watermark = sealed.max(wal_end);
            let mut stable = high_watermark;
            row.high_watermark = high_watermark;
            row.last_stable_offset = high_watermark;
            row.log_start_offset = state.log_start;
            row.error_code = 0;
            row.records = None;
            if offset < state.log_start || offset > high_watermark {
                row.error_code = 1;
                return row;
            }
            let mut out = RecordOut::default();
            let mut stopped = false;
            let mut after = offset;
            'extents: loop {
                let Ok(page) = self.extents_after(topic, partition, &state, after, EXTENT_PAGE)
                else {
                    row.error_code = self.read_failure(topic, partition);
                    return row;
                };
                let full = page.len() == EXTENT_PAGE;
                if let Some(last) = page.last() {
                    after = last.end;
                }
                // Up to `EXTENT_READS` reads ahead, consumed in offset order;
                // those still in flight when the fetch fills are dropped.
                // A compacted range whose records all expired has no bytes.
                let pending: Vec<_> = page
                    .iter()
                    .filter(|extent| extent.end > offset && extent.length > 0)
                    .map(|extent| {
                        let end = extent.file_offset + u64::from(extent.length);
                        self.sealed_range(&extent.key, extent.file_offset..end)
                    })
                    .collect();
                let mut reads = futures::stream::iter(pending).buffered(EXTENT_READS);
                while let Some(read) = reads.next().await {
                    let Ok(bytes) = read else {
                        row.error_code = self.read_failure(topic, partition);
                        return row;
                    };
                    let Ok(info) = batch::inspect(&bytes, MAX_FRAME) else {
                        row.error_code = CORRUPT;
                        return row;
                    };
                    let mut cursor = 0;
                    let mut span: Option<usize> = None;
                    let producers = batch::producer_batches(&bytes, MAX_FRAME).unwrap_or_default();
                    for (index, batch) in info.iter().enumerate() {
                        let next = batch.last_offset + 1;
                        let producer = producers
                            .get(index)
                            .map(|row| row.producer_id)
                            .unwrap_or(-1);
                        if isolation == 1 {
                            match txn_batch(
                                batch.base_offset,
                                producer,
                                batch.transactional,
                                &state,
                            ) {
                                TxnView::Stop => {
                                    if let Some(start) = span.take() {
                                        out.push(bytes.slice(start..cursor));
                                    }
                                    stable = stable.min(batch.base_offset);
                                    stopped = true;
                                    break 'extents;
                                }
                                TxnView::Skip => {
                                    if let Some(start) = span.take() {
                                        out.push(bytes.slice(start..cursor));
                                    }
                                    // A marker in its place moves the consumer
                                    // past the range, as in Kafka (ADR 0021).
                                    // Markers count toward the fetch size, so a
                                    // long run of aborts cannot grow it.
                                    if next > offset {
                                        if let Some(marker) = bytes
                                            .get(cursor..cursor + batch.len)
                                            .and_then(|raw| batch::abort_marker(raw).ok())
                                        {
                                            if !out.is_empty() && out.len() + marker.len() > limit {
                                                stopped = true;
                                                break 'extents;
                                            }
                                            out.push(marker);
                                        }
                                    }
                                    cursor += batch.len;
                                    continue;
                                }
                                TxnView::Take => {}
                            }
                        }
                        if next > offset && batch.base_offset < stable {
                            let already = out.len() + span.map(|start| cursor - start).unwrap_or(0);
                            if already > 0 && already + batch.len > limit {
                                if let Some(start) = span.take() {
                                    out.push(bytes.slice(start..cursor));
                                }
                                stopped = true;
                                break 'extents;
                            }
                            if span.is_none() {
                                span = Some(cursor);
                            }
                        } else if let Some(start) = span.take() {
                            out.push(bytes.slice(start..cursor));
                        }
                        cursor += batch.len;
                    }
                    if let Some(start) = span.take() {
                        out.push(bytes.slice(start..cursor));
                    }
                }
                if !full {
                    break;
                }
            }
            if !stopped && offset < stable {
                let remaining = limit.saturating_sub(out.len());
                let unsealed = match self.wal_of(topic, partition) {
                    Some(wal) => {
                        wal.read(&topic_id(topic), partition, sealed, offset, remaining)
                            .await
                    }
                    None => Ok(Vec::new()),
                };
                let extra = match unsealed {
                    Ok(extra) => extra,
                    Err(_) => {
                        row.error_code = self.read_failure(topic, partition);
                        return row;
                    }
                };
                // The WAL and metadata are separate Raft groups. This broker
                // can apply a seal, which drops batches from the WAL, before
                // it applies the publish that puts them in `sealed`. Then the
                // first unsealed batch starts past the sealed end, and
                // serving it would skip the batches in between. Serve nothing
                // from the WAL until metadata catches up; the fetch retries.
                let extra = if first_base(&extra).is_some_and(|base| base > sealed.max(offset)) {
                    Vec::new()
                } else {
                    extra
                };
                let extra = if isolation == 1 {
                    filter_txn(&extra, &state, offset, &mut stable)
                } else {
                    extra
                };
                if !extra.is_empty() && (out.is_empty() || out.len() + extra.len() <= limit) {
                    out.push(Bytes::from(extra));
                }
            }
            let moved = self
                .partition_state(topic, partition)
                .is_some_and(|later| later.next_offset != sealed);
            if isolation == 1 {
                row.high_watermark = stable;
                row.last_stable_offset = stable;
            }
            // An empty fetch is an empty record set, as from Kafka, not null:
            // librdkafka rejects a null set as a parse failure.
            row.records = Some(out.into_bytes().unwrap_or_default());
            if !moved {
                return row;
            }
        }
        row
    }

    async fn list_offsets(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        caller: &Caller,
    ) -> Reply {
        let Ok(request) = ListOffsetsRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let mut response = ListOffsetsResponse::default();
        for topic in request.topics {
            let name = topic.name.0.to_string();
            let mut topic_response = ListOffsetsTopicResponse::default();
            topic_response.name = topic_name(&name);
            let stored = self.topic(&name);
            let allowed = self.allows(caller, auth::TOPIC, &name, auth::DESCRIBE);
            for partition in topic.partitions {
                if !allowed {
                    let mut row = ListOffsetsPartitionResponse::default();
                    row.partition_index = partition.partition_index;
                    row.error_code = auth::TOPIC_FAILED;
                    row.timestamp = -1;
                    row.offset = -1;
                    topic_response.partitions.push(row);
                    continue;
                }
                let mut row = self
                    .list_one(
                        stored.as_ref(),
                        partition.partition_index,
                        partition.current_leader_epoch,
                        partition.timestamp,
                        request.isolation_level,
                    )
                    .await;
                // The epoch is in the response from v4. The encoder refuses a
                // field the version does not have, and that would close the
                // connection of a client on v1-3, such as KafkaJS.
                if header.request_api_version < 4 {
                    row.leader_epoch = -1;
                }
                topic_response.partitions.push(row);
            }
            response.topics.push(topic_response);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    async fn list_one(
        &self,
        topic: Option<&Topic>,
        partition: i32,
        current_leader_epoch: i32,
        timestamp: i64,
        isolation: i8,
    ) -> ListOffsetsPartitionResponse {
        let mut row = ListOffsetsPartitionResponse::default();
        row.partition_index = partition;
        row.timestamp = -1;
        let Some(topic) = topic else {
            row.error_code = UNKNOWN_TOPIC;
            row.offset = -1;
            return row;
        };
        if !self.can_fetch(topic, partition) {
            row.error_code = NOT_LEADER;
            row.offset = -1;
            return row;
        }
        if let Err(code) = self.check_leader_epoch(topic, partition, current_leader_epoch) {
            row.error_code = code;
            row.offset = -1;
            return row;
        }
        let Some(state) = self.partition_state(topic, partition) else {
            row.error_code = UNKNOWN_TOPIC;
            row.offset = -1;
            return row;
        };
        row.leader_epoch = self.partition_epoch(topic, partition);
        if timestamp == -2 {
            row.offset = state.log_start;
            return row;
        }
        let high_watermark = state.next_offset.max(self.wal_end(topic, partition));
        if timestamp == -1 {
            row.offset = if isolation == 1 {
                self.last_stable(topic, partition, high_watermark)
            } else {
                high_watermark
            };
            return row;
        }
        let mut after = -1;
        loop {
            let Ok(page) = self.extents_after(topic, partition, &state, after, EXTENT_PAGE) else {
                row.error_code = STORAGE;
                row.offset = -1;
                return row;
            };
            let full = page.len() == EXTENT_PAGE;
            for extent in &page {
                after = extent.end;
                if extent.max_timestamp < timestamp || extent.length == 0 {
                    continue;
                }
                let end = extent.file_offset + u64::from(extent.length);
                let Ok(bytes) = self
                    .sealed_range(&extent.key, extent.file_offset..end)
                    .await
                else {
                    row.error_code = STORAGE;
                    row.offset = -1;
                    return row;
                };
                let Ok(info) = batch::inspect(&bytes, MAX_FRAME) else {
                    row.error_code = CORRUPT;
                    row.offset = -1;
                    return row;
                };
                let mut batch_offset = extent.start;
                for batch in info {
                    if batch.max_timestamp >= timestamp {
                        // Kafka keeps a timestamp lookup only below the last
                        // offset the isolation level may read.
                        let fetchable = if isolation == 1 {
                            self.last_stable(topic, partition, high_watermark)
                        } else {
                            high_watermark
                        };
                        if batch_offset < fetchable {
                            row.offset = batch_offset;
                            row.timestamp = batch.max_timestamp;
                        } else {
                            row.offset = -1;
                        }
                        return row;
                    }
                    batch_offset += i64::from(batch.records);
                }
            }
            if !full {
                break;
            }
        }
        row.offset = -1;
        row
    }

    fn sasl_handshake(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        session: &mut Session,
    ) -> Reply {
        let Ok(request) = SaslHandshakeRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let mut response = SaslHandshakeResponse::default();
        response.mechanisms = ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"]
            .into_iter()
            .map(StrBytes::from_static_str)
            .collect();
        let mechanism = request.mechanism.to_string();
        if mechanism == "PLAIN" || scram::Mechanism::from_name(&mechanism).is_some() {
            session.mechanism = mechanism;
            session.scram = None;
        } else {
            response.error_code = SASL_MECHANISM;
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }

    fn sasl_authenticate(
        &self,
        header: &RequestHeader,
        buf: &mut Bytes,
        session: &mut Session,
    ) -> Reply {
        let Ok(request) = SaslAuthenticateRequest::decode(buf, header.request_api_version) else {
            return Reply::Close;
        };
        let mut response = SaslAuthenticateResponse::default();
        let bytes = request.auth_bytes.as_ref();
        let fail = |response: &mut SaslAuthenticateResponse| {
            response.error_code = SASL_AUTH_FAILED;
            response.error_message = Some(StrBytes::from_static_str("authentication failed"));
        };
        if let Some(mechanism) = scram::Mechanism::from_name(&session.mechanism) {
            match session.scram.take() {
                None => {
                    match scram::Exchange::start(mechanism, bytes, |user| {
                        self.scram_credential(mechanism, user)
                    }) {
                        Some((exchange, reply)) => {
                            session.scram = Some(exchange);
                            response.auth_bytes = Bytes::from(reply);
                        }
                        None => fail(&mut response),
                    }
                }
                Some(exchange) => match exchange.finish(bytes) {
                    Some((user, reply)) => {
                        session.authed = true;
                        session.principal = Some(format!("User:{user}"));
                        response.auth_bytes = Bytes::from(reply);
                    }
                    None => fail(&mut response),
                },
            }
            return frame_of(header.request_api_version, header.correlation_id, &response);
        }
        let mut parts = bytes.split(|byte| *byte == 0);
        let _authzid = parts.next();
        let user = parts.next().unwrap_or_default();
        let pass = parts.next().unwrap_or_default();
        if constant_eq(user, self.sasl_user.as_bytes())
            && constant_eq(pass, self.sasl_pass.as_bytes())
            && !self.sasl_user.is_empty()
        {
            session.authed = true;
            session.principal = Some(format!("User:{}", self.sasl_user));
        } else {
            fail(&mut response);
        }
        frame_of(header.request_api_version, header.correlation_id, &response)
    }
}

/// Milliseconds produce requests spent held at `wal.disk.limit`, in total.
pub static PRODUCE_HOLD_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Log index of the newest metadata snapshot written to object storage.
pub static META_SNAPSHOT_INDEX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Unix milliseconds when that snapshot was written. `0` means none yet.
pub static META_SNAPSHOT_AT_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Kafka ACL resource types, operations, and authorization errors.
pub(crate) mod auth {
    pub(crate) const TOPIC: i8 = 2;
    pub(crate) const GROUP: i8 = 3;
    pub(crate) const CLUSTER: i8 = 4;
    pub(crate) const TXN_ID: i8 = 5;
    pub(crate) const READ: i8 = 3;
    pub(crate) const WRITE: i8 = 4;
    pub(crate) const CREATE: i8 = 5;
    pub(crate) const DELETE: i8 = 6;
    pub(crate) const ALTER: i8 = 7;
    pub(crate) const DESCRIBE: i8 = 8;
    pub(crate) const DESCRIBE_CONFIGS: i8 = 10;
    pub(crate) const ALTER_CONFIGS: i8 = 11;
    pub(crate) const IDEMPOTENT_WRITE: i8 = 12;
    pub(crate) const CLUSTER_NAME: &str = "kafka-cluster";
    pub(crate) const TOPIC_FAILED: i16 = 29;
    pub(crate) const GROUP_FAILED: i16 = 30;
    pub(crate) const CLUSTER_FAILED: i16 = 31;
    pub(crate) const TXN_ID_FAILED: i16 = 53;
}

/// Who sent a request: the principal and the client's IP address.
pub(crate) struct Caller {
    pub(crate) principal: String,
    pub(crate) host: String,
}

/// What a connection knows about its client.
struct Session {
    /// This connection's id, unique in the process: share sessions are
    /// tied to it.
    connection: u64,
    authed: bool,
    host: String,
    /// Who the client is once authenticated: from SASL, or from its TLS
    /// certificate. `None` is `User:ANONYMOUS`.
    principal: Option<String>,
    /// The SASL mechanism from SaslHandshake.
    mechanism: String,
    /// A SCRAM exchange waiting for the client-final message.
    scram: Option<scram::Exchange>,
}

/// How an upload pass ended.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Upload {
    /// Nothing left, or everything taken fit in one object.
    Done,
    /// The object reached the size cap; more is waiting.
    Full,
    /// The put or the publish failed; back off.
    Failed,
    /// Unsealed bytes are waiting for a full object, or for the busy timer.
    Hold,
}

/// When the current quiet prefix started. Cleared after an upload.
#[derive(Default)]
struct QuietHold {
    since: Option<Instant>,
}

/// A full object uploads immediately. Half an object uploads on `flush_ms`.
/// Anything smaller waits until `quiet_ms`, so a trickle does not put four
/// times a second.
fn upload_due(pending: usize, waited_ms: u64, flush_ms: u64, quiet_ms: u64) -> bool {
    if pending == 0 {
        return false;
    }
    if pending >= FLUSH_BYTES {
        return true;
    }
    if pending >= FLUSH_BYTES / 2 && waited_ms >= flush_ms {
        return true;
    }
    waited_ms >= quiet_ms
}

/// Exponential backoff from 100ms to 5s, with up to half again as jitter so
/// several brokers do not retry R2 in step.
fn retry_delay(failures: u32) -> Duration {
    let base = 100u64.saturating_mul(1 << failures.min(6)).min(5_000);
    let noise = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| u64::from(elapsed.subsec_nanos()))
        .unwrap_or(0)
        % (base / 2 + 1);
    Duration::from_millis(base + noise)
}

fn producer_notes(
    topic: &str,
    partition: i32,
    bytes: &[u8],
    start: i64,
) -> Result<Vec<ProducerNote>, BatchError> {
    let identities = batch::producer_batches(bytes, MAX_BATCH)?;
    let mut notes = Vec::new();
    let mut at = start;
    for identity in identities {
        if identity.producer_id >= 0 {
            notes.push(ProducerNote {
                topic: topic.to_string(),
                partition,
                producer_id: identity.producer_id,
                producer_epoch: identity.producer_epoch,
                base_sequence: identity.base_sequence,
                records: identity.records,
                base_offset: at,
            });
        }
        at += i64::from(identity.records);
    }
    Ok(notes)
}

fn topic_id(topic: &Topic) -> [u8; 16] {
    Uuid::parse_str(&topic.id)
        .map(|id| *id.as_bytes())
        .unwrap_or([0; 16])
}

fn topic_name(name: &str) -> TopicName {
    TopicName(StrBytes::from_string(name.to_string()))
}

fn partition_error(index: i32, code: i16) -> PartitionProduceResponse {
    let mut row = PartitionProduceResponse::default();
    row.index = index;
    row.error_code = code;
    row.error_message = produce_message(code);
    row.base_offset = -1;
    row.log_append_time_ms = -1;
    row.log_start_offset = 0;
    row
}

/// The message Kafka sends with a produce error, where it sends one.
fn produce_message(code: i16) -> Option<StrBytes> {
    let text = match code {
        INVALID_RECORD => "Compacted topic cannot accept message without key.",
        TOO_LARGE => "The record batch is larger than the topic's max.message.bytes.",
        // Produce returns it only for a mirror topic, as Kafka 4.4.0 does for
        // an internal one (ADR 0018).
        INVALID_TOPIC => "Cannot append to a mirror topic. Produce to its source cluster.",
        _ => return None,
    };
    Some(StrBytes::from_static_str(text))
}

/// One topic config as CreateTopics and DescribeConfigs report it.
struct ConfigView {
    spec: &'static camus_metadata::config::Spec,
    value: String,
    source: i8,
}

/// Base offset of the first batch in `records`, if there is one.
fn first_base(records: &[u8]) -> Option<i64> {
    Some(i64::from_be_bytes(records.get(..8)?.try_into().ok()?))
}

/// The produce error code for a WAL write that did not commit.
fn wal_error_code(shard: &Shard, err: WriteError) -> i16 {
    match err {
        WriteError::NotLeader => NOT_LEADER,
        WriteError::Storage => STORAGE,
        WriteError::Other(_) if shard.storage_failed() => STORAGE,
        WriteError::Other(_) if !shard.is_leader() => NOT_LEADER,
        WriteError::Other(_) => STORAGE,
    }
}

/// One validated partition of a produce request, waiting to be committed.
enum Queued {
    /// Buffered for the next R2 flush, with the stamp to wait out before
    /// the ack when the topic sets `mirror.commit.wait`.
    R2(
        oneshot::Receiver<Result<(i64, Option<i64>), i16>>,
        Option<i64>,
    ),
    /// Accepted for a WAL shard; [`Kafka::submit_wal`] queues it.
    Wal(WalProduce),
}

struct WalProduce {
    shard_id: u32,
    shard: Arc<Shard>,
    /// Taken when the batch is submitted.
    append: Option<Append>,
    txn: Option<(String, i64, i16)>,
    topic: String,
    partition: i32,
    records: i32,
    deadline: Instant,
    /// The topic sets `mirror.commit.wait`, as read when the produce came.
    commit_wait: bool,
}

/// `NoteTxn` applies the abort and reports the Kafka code in `value` when the
/// batch cannot join the transaction. A normal success leaves `value` empty.
/// Fetches waiting on each partition.
type Arrivals = std::collections::HashMap<(String, i32), Vec<Arc<tokio::sync::Notify>>>;

/// Most partitions one fetch registers to be woken by. A fetch for more still
/// sees their data, at the next recheck.
const MAX_WATCHED: usize = 1024;

/// How long a waiting fetch goes without looking again, for data no local
/// commit announces.
const FETCH_RECHECK: Duration = Duration::from_millis(100);

/// One fetch's registrations, removed when it is dropped: when the fetch
/// returns, or when its connection closes mid-wait.
struct Watching<'a> {
    kafka: &'a Kafka,
    wake: Arc<tokio::sync::Notify>,
    keys: Vec<(String, i32)>,
}

impl<'a> Watching<'a> {
    fn new(kafka: &'a Kafka) -> Self {
        Self {
            kafka,
            wake: Arc::new(tokio::sync::Notify::new()),
            keys: Vec::new(),
        }
    }

    fn add(&mut self, key: (String, i32)) {
        if self.keys.len() >= MAX_WATCHED || self.keys.contains(&key) {
            return;
        }
        let mut arrivals = self.kafka.arrivals.lock().expect("arrivals");
        arrivals
            .entry(key.clone())
            .or_default()
            .push(Arc::clone(&self.wake));
        self.keys.push(key);
    }
}

impl Drop for Watching<'_> {
    fn drop(&mut self) {
        let Ok(mut arrivals) = self.kafka.arrivals.lock() else {
            return;
        };
        for key in &self.keys {
            if let Some(waiting) = arrivals.get_mut(key) {
                waiting.retain(|other| !Arc::ptr_eq(other, &self.wake));
                if waiting.is_empty() {
                    arrivals.remove(key);
                }
            }
        }
    }
}

impl Kafka {
    /// Wake every fetch waiting on this partition.
    fn arrived(&self, topic: &str, partition: i32) {
        let arrivals = self.arrivals.lock().expect("arrivals");
        if let Some(waiting) = arrivals.get(&(topic.to_string(), partition)) {
            for wake in waiting {
                wake.notify_one();
            }
        }
    }
}

/// Whether every broker reads stamped objects and `StampExtents`, as
/// `gate_stamps` last found: until it does, objects keep footer version 1
/// and extents carry no stamps (ADR 0018, phase 3).
pub static STAMPED_OBJECTS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// One uploaded batch's clock stamp, by the object it went into.
struct BatchStamp {
    topic: String,
    partition: i32,
    object_key: String,
    start: i64,
    stamp: Option<i64>,
}

/// The stamp range of each coalesced extent: the stamps of the batches in
/// it, when every one of them was stamped. An extent with an unstamped batch
/// gets none, so a cut cannot rely on it. A batch belongs to the extent its
/// start falls in, so even an empty one on a boundary is counted once.
/// Grouped by partition and object, then a binary search per extent, so the
/// work grows with the batches, not with batches times extents.
fn extent_stamps(
    parts: &[PublishPart],
    batches: &[BatchStamp],
) -> Vec<camus_metadata::ExtentStamp> {
    let mut grouped: BTreeMap<(&str, i32, &str), Vec<&BatchStamp>> = BTreeMap::new();
    for batch in batches {
        grouped
            .entry((&batch.topic, batch.partition, &batch.object_key))
            .or_default()
            .push(batch);
    }
    for group in grouped.values_mut() {
        group.sort_by_key(|batch| batch.start);
    }
    parts
        .iter()
        .filter_map(|part| {
            let group = grouped.get(&(
                part.topic.as_str(),
                part.partition,
                part.object_key.as_str(),
            ))?;
            let first = group.partition_point(|batch| batch.start < part.start);
            let inside = group
                .get(first..)?
                .iter()
                .take_while(|batch| batch.start < part.end);
            let stamps = camus_metadata::StampRange::covering(inside.map(|batch| {
                batch.stamp.map(|stamp| camus_metadata::StampRange {
                    min: stamp,
                    max: stamp,
                })
            }))?;
            Some(camus_metadata::ExtentStamp {
                topic: part.topic.clone(),
                partition: part.partition,
                end: part.end,
                object_key: part.object_key.clone(),
                stamps,
            })
        })
        .collect()
}

/// Merge parts that continue one another in the same object into one, so a
/// partition gets one extent per object rather than one per batch. Each
/// partition's parts stay in offset order.
fn coalesce(mut parts: Vec<PublishPart>) -> Vec<PublishPart> {
    parts.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
    let mut out: Vec<PublishPart> = Vec::with_capacity(parts.len());
    for part in parts {
        if let Some(last) = out.last_mut() {
            if last.topic == part.topic
                && last.partition == part.partition
                && last.epoch == part.epoch
                && last.object_key == part.object_key
                && last.end == part.start
                && last.file_offset + u64::from(last.length) == part.file_offset
            {
                if let Some(length) = last.length.checked_add(part.length) {
                    last.end = part.end;
                    last.length = length;
                    last.max_timestamp = last.max_timestamp.max(part.max_timestamp);
                    continue;
                }
            }
        }
        out.push(part);
    }
    out
}

/// A publish that carried transaction spans fails when the publish or any
/// span was rejected. An abort marker (`value` set, error code 0) is a
/// failure for the producer: the batch is in the log and not in the transaction.
fn publish_note_error(response: &camus_metadata::Response) -> Option<i16> {
    if response.each.is_empty() {
        return noted_error(&Ok(response.clone()));
    }
    for child in &response.each {
        if let Some(code) = noted_error(&Ok(child.clone())) {
            return Some(code);
        }
    }
    None
}

fn noted_error(applied: &anyhow::Result<camus_metadata::Response>) -> Option<i16> {
    match applied {
        Ok(response) if response.error_code != 0 => Some(response.error_code),
        Ok(response) => match response.value.as_deref() {
            Some(text) if !text.is_empty() => text.parse().ok(),
            _ => None,
        },
        Err(_) => Some(NOT_LEADER),
    }
}

enum TxnView {
    Take,
    Skip,
    Stop,
}

fn txn_batch(
    offset: i64,
    producer_id: i64,
    transactional: bool,
    state: &camus_metadata::Partition,
) -> TxnView {
    if !transactional {
        return TxnView::Take;
    }
    if state
        .txn_aborted
        .iter()
        .any(|span| span.covers(offset, producer_id))
    {
        return TxnView::Skip;
    }
    if state
        .txn_committed
        .iter()
        .any(|span| span.covers(offset, producer_id))
    {
        TxnView::Take
    } else {
        TxnView::Stop
    }
}

/// The `read_committed` view of WAL batches read from `offset`. An aborted
/// batch becomes an abort marker at its last offset, so the consumer moves
/// past it (ADR 0021).
fn filter_txn(
    bytes: &[u8],
    state: &camus_metadata::Partition,
    offset: i64,
    stable: &mut i64,
) -> Vec<u8> {
    let Ok(info) = batch::inspect(bytes, MAX_FRAME) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut cursor = 0;
    let producers = batch::producer_batches(bytes, MAX_FRAME).unwrap_or_default();
    for (index, batch) in info.iter().enumerate() {
        let producer = producers
            .get(index)
            .map(|row| row.producer_id)
            .unwrap_or(-1);
        match txn_batch(batch.base_offset, producer, batch.transactional, state) {
            TxnView::Stop => {
                *stable = (*stable).min(batch.base_offset);
                break;
            }
            TxnView::Skip if batch.last_offset >= offset && batch.base_offset < *stable => {
                if let Some(empty) = bytes
                    .get(cursor..cursor + batch.len)
                    .and_then(|raw| batch::abort_marker(raw).ok())
                {
                    out.extend_from_slice(&empty);
                }
            }
            TxnView::Skip => {}
            TxnView::Take if batch.base_offset < *stable => {
                out.extend_from_slice(&bytes[cursor..cursor + batch.len]);
            }
            TxnView::Take => {}
        }
        cursor += batch.len;
    }
    out
}

#[derive(Default)]
struct RecordOut {
    parts: Vec<Bytes>,
    len: usize,
}

impl RecordOut {
    fn len(&self) -> usize {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn push(&mut self, bytes: Bytes) {
        if bytes.is_empty() {
            return;
        }
        self.len += bytes.len();
        self.parts.push(bytes);
    }

    fn into_bytes(self) -> Option<Bytes> {
        match self.parts.len() {
            0 => None,
            1 => self.parts.into_iter().next(),
            _ => {
                let mut buf = BytesMut::with_capacity(self.len);
                for part in self.parts {
                    buf.extend_from_slice(&part);
                }
                Some(buf.freeze())
            }
        }
    }
}

async fn write_vectored(socket: &mut TcpStream, chunks: &[Bytes]) -> std::io::Result<()> {
    use std::io::IoSlice;
    let mut bufs: Vec<IoSlice<'_>> = chunks.iter().map(|chunk| IoSlice::new(chunk)).collect();
    let mut rest = bufs.as_mut_slice();
    while rest.iter().any(|slice| !slice.is_empty()) {
        let n = tokio::io::AsyncWriteExt::write_vectored(socket, rest).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "write closed",
            ));
        }
        IoSlice::advance_slices(&mut rest, n);
    }
    Ok(())
}

fn frame_of_shared<M>(version: i16, correlation: i32, message: &M, shared: &[Bytes]) -> Reply
where
    M: camus_protocol::protocol::Encodable + camus_protocol::protocol::HeaderVersion,
{
    match encode_response_chunks(version, correlation, message, shared) {
        Ok(chunks) => Reply::Chunks(chunks),
        Err(err) => {
            tracing::warn!(%err, version, "response encode failed");
            Reply::Close
        }
    }
}

fn frame_of<M>(version: i16, correlation: i32, message: &M) -> Reply
where
    M: camus_protocol::protocol::Encodable + camus_protocol::protocol::HeaderVersion,
{
    match encode_response(version, correlation, message) {
        Ok(frame) => Reply::Frame(frame),
        Err(err) => {
            tracing::warn!(%err, version, "response encode failed");
            Reply::Close
        }
    }
}

fn unsupported(key: ApiKey, version: i16, correlation: i32) -> Reply {
    error_frame(
        key,
        version,
        correlation,
        ResponseError::UnsupportedVersion.code(),
    )
}

fn error_frame(key: ApiKey, version: i16, correlation: i32, code: i16) -> Reply {
    match camus_protocol::unsupported::error_response(key, version, correlation, code) {
        Some(frame) => Reply::Frame(frame),
        None => Reply::Close,
    }
}

fn constant_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= a ^ b;
    }
    diff == 0
}

#[cfg(test)]
mod principal_tests {
    use super::rfc2253;

    #[test]
    fn a_subject_prints_in_reverse_encoded_order_as_java_does() {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::OrganizationName, "example");
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "alice, the admin");
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        let (_, parsed) = x509_parser::parse_x509_certificate(cert.der()).unwrap();
        // rcgen encodes CN before O. Java's `X500Principal.getName()` prints
        // the encoded RDNs last to first, so the same certificate is
        // `O=...,CN=...` there too.
        let encoded: Vec<String> = parsed
            .subject()
            .iter_rdn()
            .map(|rdn| rdn.iter().next().unwrap().attr_type().to_id_string())
            .collect();
        assert_eq!(encoded, vec!["2.5.4.3", "2.5.4.10"]);
        assert_eq!(rfc2253(parsed.subject()), "O=example,CN=alice\\, the admin");
    }
}

#[cfg(test)]
mod upload_due_tests {
    use super::{extent_stamps, upload_due, BatchStamp, PublishPart};

    const OBJECT: usize = 8 * 1024 * 1024;

    #[test]
    fn a_trickle_waits_and_a_full_object_uploads() -> Result<(), String> {
        if upload_due(100, 0, 250, 30_000) {
            return Err("a new trickle must wait".into());
        }
        if !upload_due(100, 30_000, 250, 30_000) {
            return Err("a trickle uploads at the quiet bound".into());
        }
        if !upload_due(OBJECT, 0, 250, 30_000) {
            return Err("a full object uploads immediately".into());
        }
        if upload_due(OBJECT / 2, 0, 250, 30_000) {
            return Err("half an object waits for the busy timer".into());
        }
        if !upload_due(OBJECT / 2, 250, 250, 30_000) {
            return Err("half an object uploads on the busy timer".into());
        }
        Ok(())
    }

    fn part(start: i64, end: i64) -> PublishPart {
        PublishPart {
            epoch: 0,
            topic: "orders".into(),
            partition: 0,
            start,
            end,
            object_key: "bundle/a.seg".into(),
            file_offset: 0,
            length: 10,
            base_timestamp: 0,
            max_timestamp: 0,
        }
    }

    fn batch_stamp(start: i64, stamp: Option<i64>) -> BatchStamp {
        BatchStamp {
            topic: "orders".into(),
            partition: 0,
            object_key: "bundle/a.seg".into(),
            start,
            stamp,
        }
    }

    #[test]
    fn an_extent_takes_the_range_of_its_batches_stamps() {
        let batches = [
            batch_stamp(0, Some(300)),
            batch_stamp(2, Some(100)),
            batch_stamp(5, Some(200)),
            batch_stamp(6, None),
        ];
        let stamps = extent_stamps(&[part(0, 6), part(6, 8)], &batches);
        assert_eq!(
            stamps.len(),
            1,
            "an extent with an unstamped batch gets none"
        );
        assert_eq!(
            (stamps[0].end, stamps[0].stamps),
            (6, camus_metadata::StampRange { min: 100, max: 300 })
        );
    }
}
