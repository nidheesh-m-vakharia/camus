//! Camus broker. The HTTP port carries the metadata Raft group and, under
//! `/wal/`, the WAL shard. `--kafka-addr` accepts the Kafka protocol.

#![forbid(unsafe_code)]

mod kafka;
mod metrics;
mod mirror;
mod recover;
mod settings;
mod slot;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::serve::ListenerExt;
use axum::{Json, Router};
use camus_metadata::{BasicNode, Command, MetadataNode, NodeId, ProducerNote, PublishPart};
use camus_storage::{Bucket, BucketConfig};
use camus_wal::Shard;
use clap::Parser;
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};
use serde::Deserialize;
use slot::WalSlot;
use tracing::info;

#[derive(Parser, Debug)]
#[command(name = "camus-broker")]
struct Args {
    /// Voter id. Must be unique in the metadata group.
    #[arg(long)]
    node_id: NodeId,
    /// `host:port` to bind. Use port 0 in tests; the bound address is written
    /// to `{data_dir}/listen-addr`.
    #[arg(long)]
    http_addr: String,
    /// Directory for the Raft log and the redb state machine.
    #[arg(long)]
    data_dir: PathBuf,
    /// WAL shard directory. Defaults to `{data_dir}/wal`. Put it on its own
    /// volume to keep a full WAL disk from stopping metadata.
    #[arg(long)]
    wal_dir: Option<PathBuf>,
    /// Kafka listener. PLAINTEXT needs `--dev-plaintext`. SASL_SSL needs
    /// `--tls-cert` and `--tls-key`.
    #[arg(long)]
    kafka_addr: Option<String>,
    /// `host:port` clients should connect to, as Kafka's
    /// `advertised.listeners`. Defaults to the bound address, or 127.0.0.1
    /// when bound to every interface. Needed behind NAT, in containers, and
    /// whenever clients reach the broker by another name.
    #[arg(long)]
    advertised_addr: Option<String>,
    /// PEM certificate for the SASL_SSL listener.
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    /// PEM private key for the SASL_SSL listener.
    #[arg(long)]
    tls_key: Option<PathBuf>,
    /// PEM CA bundle for client certificates. With it the TLS listener
    /// requires a certificate from that CA and, as Kafka's SSL listener, takes
    /// the principal from its subject; SASL is then off unless
    /// `--require-sasl` is set.
    #[arg(long)]
    tls_client_ca: Option<PathBuf>,
    /// Allow a PLAINTEXT Kafka listener. Refused for a non-loopback bind unless
    /// `--allow-non-loopback` is also set.
    #[arg(long, default_value_t = false)]
    dev_plaintext: bool,
    /// Allow the PLAINTEXT listener to bind outside the loopback interface.
    #[arg(long, default_value_t = false)]
    allow_non_loopback: bool,
    /// Require SASL (PLAIN or SCRAM) before any API other than ApiVersions and the SASL pair.
    #[arg(long, default_value_t = false)]
    require_sasl: bool,
    /// `camus.toml`. When omitted, `camus.toml` in the working directory is
    /// used if that file exists. Flags and `CAMUS_*` override the file.
    #[arg(long)]
    config: Option<PathBuf>,
}

/// Largest Raft RPC body the HTTP routes accept.
const RAFT_BODY_LIMIT: usize = 64 * 1024 * 1024;

/// `/admin/init` body: the peers, as before shards had ids, or the peers and
/// a shard count (ADR 0014). Without a count the count follows the cores of
/// this process, rounded up so each voter leads the same number of shards.
/// `CAMUS_WAL_SHARDS=voters` keeps one shard per voter. A positive integer
/// in that variable is the count.
#[derive(Deserialize)]
#[serde(untagged)]
enum InitBody {
    Peers(Vec<Peer>),
    Layout {
        peers: Vec<Peer>,
        #[serde(default)]
        shards: Option<u32>,
    },
}

#[derive(Deserialize)]
struct Peer {
    id: NodeId,
    addr: String,
    /// Whether this broker is a WAL shard voter. Defaults to yes. Every
    /// broker is a metadata voter.
    #[serde(default = "yes")]
    wal: bool,
}

fn yes() -> bool {
    true
}

#[derive(Deserialize)]
struct Truncate {
    #[serde(default)]
    i_accept_data_loss: bool,
    /// The WAL shard to truncate. Shard 0, the only one, when absent.
    #[serde(default)]
    shard: u32,
}

/// State for routes that touch both groups.
struct Admin {
    node: Arc<MetadataNode>,
    wal: Arc<WalSlot>,
    node_id: NodeId,
    wal_dir: PathBuf,
    http: reqwest::Client,
    truncating: tokio::sync::Mutex<()>,
    /// Held while `verify-snapshot` rebuilds, so drills do not pile up.
    verifying: tokio::sync::Mutex<()>,
    settings: settings::Settings,
    /// The Kafka listener, once it starts, for consumer lag in `/metrics`.
    kafka: std::sync::OnceLock<Arc<kafka::Kafka>>,
}

#[derive(Deserialize)]
struct Put {
    key: String,
    value: String,
}

#[derive(Deserialize)]
struct ReadQuery {
    key: String,
}

#[derive(Deserialize)]
struct ScanQuery {
    prefix: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let mut settings = settings::Settings::load(args.config.as_deref(), &flag_overrides(&args))?;
    apply_listener_defaults(&mut settings, &args);
    for line in settings.report_lines() {
        eprintln!("config {line}");
    }
    std::fs::create_dir_all(&args.data_dir)?;
    let listener = tokio::net::TcpListener::bind(&args.http_addr).await?;
    let http_bound = listener.local_addr()?;
    if camus_raft::quic::enabled() {
        if let Some(identity) = quic_identity(&args, http_bound, settings.is_true("dev.plaintext"))?
        {
            let mut quic_addr = http_bound;
            if let Some(port) = camus_raft::quic::port_override()? {
                quic_addr.set_port(port);
            }
            camus_raft::quic::ControlEndpoint::bind(quic_addr, identity)?.install()?;
        }
    }
    let node = Arc::new(MetadataNode::open(args.node_id, &args.data_dir, &args.http_addr).await?);
    let wal_explicit = {
        let dir = settings.get("wal.dir");
        if dir.is_empty() {
            None
        } else {
            Some(PathBuf::from(dir))
        }
    };
    let wal_dir = resolve_wal_dir(wal_explicit, &args.data_dir);
    std::fs::create_dir_all(&wal_dir)?;
    let wal = Arc::new(WalSlot::new(
        Shard::open(args.node_id, &wal_dir).await?,
        stamp_clock(&settings),
    ));
    warn_if_rotating_wal(&wal_dir);
    if let Some(endpoint) = camus_raft::quic::current() {
        let node_q = Arc::clone(&node);
        let wal_q = Arc::clone(&wal);
        tokio::spawn(async move {
            endpoint
                .serve(move |frame| {
                    let node_q = Arc::clone(&node_q);
                    let wal_q = Arc::clone(&wal_q);
                    async move { quic_dispatch(node_q, wal_q, frame).await }
                })
                .await;
        });
    }
    tokio::spawn(open_shards(
        Arc::clone(&node),
        Arc::clone(&wal),
        args.node_id,
        wal_dir.clone(),
    ));
    let admin = Arc::new(Admin {
        node: Arc::clone(&node),
        wal: Arc::clone(&wal),
        node_id: args.node_id,
        wal_dir,
        http: reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()?,
        truncating: tokio::sync::Mutex::new(()),
        verifying: tokio::sync::Mutex::new(()),
        settings: settings.clone(),
        kafka: std::sync::OnceLock::new(),
    });

    tokio::spawn(gate_stamps(Arc::clone(&admin)));
    tokio::spawn(report_frontiers(Arc::clone(&admin)));

    let app = Router::new()
        .route("/health", get(health))
        .route("/admin/write", post(write))
        .route("/admin/publish", post(publish))
        .route("/admin/apply", post(apply_command))
        .route("/admin/read", get(read))
        .route("/admin/scan", get(scan))
        .route("/raft-vote", post(vote))
        .route("/raft-append", post(append))
        .route("/raft-snapshot", post(snapshot))
        .with_state(Arc::clone(&node))
        .merge(
            Router::new()
                .route("/metrics", get(prometheus))
                .route("/admin/metrics", get(admin_metrics))
                .route("/admin/config", get(admin_config))
                .route("/admin/init", post(init))
                .route("/admin/truncate-to-sealed", post(truncate_to_sealed))
                .route("/admin/join-wal", post(join_wal))
                .route("/admin/add-wal-voter", post(add_wal_voter))
                .route("/admin/restore-cluster", post(restore_cluster))
                .route("/admin/verify-snapshot", get(verify_snapshot))
                .route(
                    "/admin/mirror/links",
                    get(mirror_links).post(add_mirror_link),
                )
                .route(
                    "/admin/mirror/links/{alias}",
                    axum::routing::delete(remove_mirror_link),
                )
                .route("/admin/mirror/topics", post(create_mirror_topic))
                .route("/admin/mirror/reset", post(reset_mirror_partition))
                .route("/admin/mirror/groups", post(set_mirror_groups))
                .route("/admin/mirror/promote", post(promote_mirror))
                .route("/admin/mirror/cut", post(cut_mirrors))
                .route("/admin/mirror/fork-check", get(fork_check))
                .route("/wal/{shard}/hand-over", post(shard_hand_over))
                .route("/wal/{shard}/end-offset", post(shard_end_offset))
                .route("/wal/{shard}/txn-span", post(shard_txn_span))
                .route("/wal/{shard}/finish-txn", post(shard_finish_txn))
                .route("/wal/{shard}/close-txn", post(shard_close_txn))
                .with_state(Arc::clone(&admin)),
        )
        .merge(
            Router::new()
                .route("/wal/init", post(wal_init))
                .route("/wal/raft-vote", post(wal_vote))
                .route("/wal/raft-append", post(wal_append))
                .route("/wal/raft-snapshot", post(wal_snapshot))
                .route("/wal/{shard}/init", post(shard_init))
                .route("/wal/{shard}/campaign", post(shard_campaign))
                .route("/wal/{shard}/raft-vote", post(shard_vote))
                .route("/wal/{shard}/raft-append", post(shard_append))
                .route("/wal/{shard}/raft-snapshot", post(shard_snapshot))
                .with_state(Arc::clone(&wal)),
        );

    let kafka_addr = settings.get("kafka.addr").to_string();
    if !kafka_addr.is_empty() {
        let kafka = start_kafka(
            node.clone(),
            wal,
            args.node_id,
            &kafka_addr,
            &args,
            &settings,
        )
        .await?;
        let _ = admin.kafka.set(kafka);
    }

    let bound = http_bound;
    std::fs::write(args.data_dir.join("listen-addr"), bound.to_string())?;
    info!(node_id = args.node_id, %bound, "metadata broker listening");
    // AppendEntries carries produce batches. axum's default 2 MB body limit
    // rejected a single 1 MiB client batch once JSON-encoded, and replication
    // stalled until followers elected. The shard caps an RPC well under this.
    let app = app.layer(axum::extract::DefaultBodyLimit::max(RAFT_BODY_LIMIT));
    // Raft RPCs are small request/response pairs; Nagle plus delayed ACK
    // would add tens of milliseconds to every quorum round trip.
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });
    axum::serve(listener, app).await?;
    Ok(())
}

/// Cluster CA when all three PEM files are set. `--dev-plaintext` on loopback
/// (or an unspecified bind) gets a per-process certificate. Anything else
/// leaves the endpoint off, and votes and heartbeats stay on HTTP. A TLS
/// Kafka listener without a client CA is that case: it must still reach the
/// object-storage check instead of dying here.
fn quic_identity(
    args: &Args,
    addr: SocketAddr,
    dev_plaintext: bool,
) -> anyhow::Result<Option<camus_raft::quic::Identity>> {
    if let (Some(cert), Some(key), Some(ca)) = (&args.tls_cert, &args.tls_key, &args.tls_client_ca)
    {
        let mut cert_reader = std::io::BufReader::new(std::fs::File::open(cert)?);
        let certs = rustls_pemfile::certs(&mut cert_reader).collect::<Result<Vec<_>, _>>()?;
        let mut key_reader = std::io::BufReader::new(std::fs::File::open(key)?);
        let key = rustls_pemfile::private_key(&mut key_reader)?
            .ok_or_else(|| anyhow::anyhow!("no private key in {key:?}"))?;
        let mut ca_reader = std::io::BufReader::new(std::fs::File::open(ca)?);
        let trusted = rustls_pemfile::certs(&mut ca_reader).collect::<Result<Vec<_>, _>>()?;
        return Ok(Some(camus_raft::quic::Identity::new(certs, key, trusted)?));
    }
    if dev_plaintext && (addr.ip().is_loopback() || addr.ip().is_unspecified()) {
        return Ok(Some(camus_raft::quic::Identity::loopback_dev()?));
    }
    tracing::warn!(
        "QUIC control plane is off; set --dev-plaintext on loopback, or --tls-cert, --tls-key, and --tls-client-ca"
    );
    Ok(None)
}

fn qerr(err: impl std::fmt::Display) -> camus_raft::quic::QuicError {
    std::io::Error::other(err.to_string()).into()
}

async fn quic_dispatch(
    node: Arc<MetadataNode>,
    wal: Arc<WalSlot>,
    frame: camus_raft::quic::Frame,
) -> Result<Vec<u8>, camus_raft::quic::QuicError> {
    use camus_raft::quic::{KIND_HEARTBEAT, KIND_VOTE, ROUTE_METADATA, ROUTE_WAL};
    match (frame.route, frame.kind) {
        (ROUTE_METADATA, KIND_VOTE) => {
            let req: VoteRequest<NodeId> = camus_raft::codec::decode(&frame.body).map_err(qerr)?;
            camus_raft::codec::encode(&node.raft.vote(req).await).map_err(qerr)
        }
        (ROUTE_METADATA, KIND_HEARTBEAT) => {
            let req: AppendEntriesRequest<camus_metadata::TypeConfig> =
                camus_raft::codec::decode(&frame.body).map_err(qerr)?;
            camus_raft::codec::encode(&node.raft.append_entries(req).await).map_err(qerr)
        }
        (ROUTE_WAL, KIND_VOTE) => {
            let shard = wal
                .shard(frame.shard)
                .ok_or_else(|| qerr(format!("no wal shard {}", frame.shard)))?;
            let req: VoteRequest<NodeId> = camus_raft::codec::decode(&frame.body).map_err(qerr)?;
            camus_raft::codec::encode(&shard.raft.vote(req).await).map_err(qerr)
        }
        (ROUTE_WAL, KIND_HEARTBEAT) => {
            let shard = wal
                .shard(frame.shard)
                .ok_or_else(|| qerr(format!("no wal shard {}", frame.shard)))?;
            let req: AppendEntriesRequest<camus_wal::TypeConfig> =
                camus_raft::codec::decode(&frame.body).map_err(qerr)?;
            camus_raft::codec::encode(&shard.raft.append_entries(req).await).map_err(qerr)
        }
        _ => Err(qerr("unknown quic frame")),
    }
}

async fn health() -> &'static str {
    "ok"
}

async fn prometheus(State(admin): State<Arc<Admin>>) -> String {
    use std::sync::atomic::Ordering::Relaxed;
    let node = &admin.node;
    let stats = &camus_compactor::STATS;
    let store = &camus_storage::STATS;
    let metrics = node.raft.metrics().borrow().clone();
    let leader = metrics
        .current_leader
        .map(|id| id.to_string())
        .unwrap_or_else(|| "NaN".into());
    let mut text = format!(
        "# HELP camus_up Broker process is running.\n\
         # TYPE camus_up gauge\n\
         camus_up 1\n\
         # HELP camus_raft_term Current metadata Raft term.\n\
         # TYPE camus_raft_term gauge\n\
         camus_raft_term {}\n\
         # HELP camus_raft_leader 1 when this node is the current leader.\n\
         # TYPE camus_raft_leader gauge\n\
         camus_raft_leader {}\n\
         # HELP camus_raft_current_leader Node id of the current leader, or NaN.\n\
         # TYPE camus_raft_current_leader gauge\n\
         camus_raft_current_leader {leader}\n\
         # HELP camus_raft_last_applied Log index of the last metadata entry this node applied.\n\
         # TYPE camus_raft_last_applied gauge\n\
         camus_raft_last_applied {}\n\
         # HELP camus_retention_cuts_total Partitions whose log start retention moved.\n\
         # TYPE camus_retention_cuts_total counter\n\
         camus_retention_cuts_total {}\n\
         # HELP camus_sweeps_total Completed orphan object sweeps.\n\
         # TYPE camus_sweeps_total counter\n\
         camus_sweeps_total {}\n\
         # HELP camus_sweep_objects_deleted_total Objects the orphan sweep deleted.\n\
         # TYPE camus_sweep_objects_deleted_total counter\n\
         camus_sweep_objects_deleted_total {}\n\
         # HELP camus_sweep_bytes_deleted_total Bytes in the objects the orphan sweep deleted.\n\
         # TYPE camus_sweep_bytes_deleted_total counter\n\
         camus_sweep_bytes_deleted_total {}\n\
         # HELP camus_produce_hold_ms_total Milliseconds produce requests were held at the WAL disk limit.\n\
         # TYPE camus_produce_hold_ms_total counter\n\
         camus_produce_hold_ms_total {}\n\
         # HELP camus_meta_snapshot_index Log index of the newest metadata snapshot in object storage.\n\
         # TYPE camus_meta_snapshot_index gauge\n\
         camus_meta_snapshot_index {}\n\
         # HELP camus_meta_snapshot_unix_ms Unix milliseconds of that snapshot, or 0.\n\
         # TYPE camus_meta_snapshot_unix_ms gauge\n\
         camus_meta_snapshot_unix_ms {}\n\
         # HELP camus_wal_stamping_shards WAL shards stamping entries: clock.stamps on and every member reads stamps.\n\
         # TYPE camus_wal_stamping_shards gauge\n\
         camus_wal_stamping_shards {}\n\
         # HELP camus_share_logging_shards WAL shards logging share updates: every member reads them (ADR 0026, step 2b).\n\
         # TYPE camus_share_logging_shards gauge\n\
         camus_share_logging_shards {}\n\
         # HELP camus_share_metadata_logging 1 while every metadata member applies share updates, so r2 topics' share state is logged (ADR 0026, step 2b).\n\
         # TYPE camus_share_metadata_logging gauge\n\
         camus_share_metadata_logging {}\n\
         # HELP camus_share_fetch_requests_total ShareFetch requests (Kafka's TotalShareFetchRequestsPerSec).\n\
         # TYPE camus_share_fetch_requests_total counter\n\
         camus_share_fetch_requests_total {}\n\
         # HELP camus_share_fetch_requests_failed_total ShareFetch requests answered with a top-level error.\n\
         # TYPE camus_share_fetch_requests_failed_total counter\n\
         camus_share_fetch_requests_failed_total {}\n\
         # HELP camus_share_acknowledge_requests_total ShareAcknowledge requests (Kafka's TotalShareAcknowledgementRequestsPerSec).\n\
         # TYPE camus_share_acknowledge_requests_total counter\n\
         camus_share_acknowledge_requests_total {}\n\
         # HELP camus_share_acknowledge_requests_failed_total ShareAcknowledge requests answered with a top-level error.\n\
         # TYPE camus_share_acknowledge_requests_failed_total counter\n\
         camus_share_acknowledge_requests_failed_total {}\n\
         # HELP camus_share_record_acknowledgements_total Records acknowledged, by type, once logged (Kafka's RecordAcknowledgementsPerSec; GAP left out).\n\
         # TYPE camus_share_record_acknowledgements_total counter\n\
         camus_share_record_acknowledgements_total{{type=\"accept\"}} {}\n\
         camus_share_record_acknowledgements_total{{type=\"release\"}} {}\n\
         camus_share_record_acknowledgements_total{{type=\"reject\"}} {}\n\
         camus_share_record_acknowledgements_total{{type=\"renew\"}} {}\n\
         # HELP camus_share_acquired_records_total Records acquired by share fetches.\n\
         # TYPE camus_share_acquired_records_total counter\n\
         camus_share_acquired_records_total {}\n\
         # HELP camus_share_lock_timeouts_total Records whose acquisition lock ran out (Kafka's AcquisitionLockTimeoutPerSec).\n\
         # TYPE camus_share_lock_timeouts_total counter\n\
         camus_share_lock_timeouts_total {}\n\
         # HELP camus_share_partitions_refused_total New share-partitions refused at the per-broker cap of 1,000.\n\
         # TYPE camus_share_partitions_refused_total counter\n\
         camus_share_partitions_refused_total {}\n\
         # HELP camus_share_logged_partitions Share-partitions logged on the WAL shards this broker leads, as the last sweep counted.\n\
         # TYPE camus_share_logged_partitions gauge\n\
         camus_share_logged_partitions {}\n\
         # HELP camus_share_swept_partitions_total Stale share-partitions the sweep removed from WAL shards this broker leads.\n\
         # TYPE camus_share_swept_partitions_total counter\n\
         camus_share_swept_partitions_total {}\n\
         # HELP camus_share_partitions Share-partitions held on this broker.\n\
         # TYPE camus_share_partitions gauge\n\
         camus_share_partitions {}\n\
         # HELP camus_share_sessions Open share sessions on this broker.\n\
         # TYPE camus_share_sessions gauge\n\
         camus_share_sessions {}\n\
         # HELP camus_stamped_objects 1 while every broker reads stamped objects, so uploads write footer v2 and extent stamps.\n\
         # TYPE camus_stamped_objects gauge\n\
         camus_stamped_objects {}\n\
         # HELP camus_wal_stamped_batches_total WAL batches proposed with a clock stamp (ADR 0018 phase 3).\n\
         # TYPE camus_wal_stamped_batches_total counter\n\
         camus_wal_stamped_batches_total {}\n\
         # HELP camus_wal_unstamped_batches_total WAL batches proposed unstamped on a stamping shard: the clock gave no reading.\n\
         # TYPE camus_wal_unstamped_batches_total counter\n\
         camus_wal_unstamped_batches_total {}\n\
         # HELP camus_frontier_reports_total Stamp frontiers this broker wrote to metadata, for WAL shards it leads and the r2 buffer.\n\
         # TYPE camus_frontier_reports_total counter\n\
         camus_frontier_reports_total {}\n\
         # HELP camus_mirror_commit_waits_total Produce acks held until the clock passed the batch's stamp, on topics with mirror.commit.wait.\n\
         # TYPE camus_mirror_commit_waits_total counter\n\
         camus_mirror_commit_waits_total {}\n\
         # HELP camus_mirror_commit_wait_microseconds_total Microseconds those acks were held, in all.\n\
         # TYPE camus_mirror_commit_wait_microseconds_total counter\n\
         camus_mirror_commit_wait_microseconds_total {}\n\
         # HELP camus_mirror_copied_bytes_total Batch bytes the mirror copier published into mirror topics.\n\
         # TYPE camus_mirror_copied_bytes_total counter\n\
         camus_mirror_copied_bytes_total {}\n\
         # HELP camus_mirror_stalled_partitions Mirror partitions the last copy round could not advance.\n\
         # TYPE camus_mirror_stalled_partitions gauge\n\
         camus_mirror_stalled_partitions {}\n\
         # HELP camus_mirror_waiting_partitions Mirror partitions waiting at a transaction the source has not ended.\n\
         # TYPE camus_mirror_waiting_partitions gauge\n\
         camus_mirror_waiting_partitions {}\n\
         # HELP camus_mirror_group_offsets_synced_total Committed offsets the mirror copier synced from sources.\n\
         # TYPE camus_mirror_group_offsets_synced_total counter\n\
         camus_mirror_group_offsets_synced_total {}\n\
         # HELP camus_mirror_copy_errors_total Mirror copy rounds, sources, or partitions that failed and will be retried.\n\
         # TYPE camus_mirror_copy_errors_total counter\n\
         camus_mirror_copy_errors_total {}\n\
         # HELP camus_object_store_requests_total Object-store calls by operation. A retried call or a paged list counts once.\n\
         # TYPE camus_object_store_requests_total counter\n\
         camus_object_store_requests_total{{op=\"put\"}} {}\n\
         camus_object_store_requests_total{{op=\"get\"}} {}\n\
         camus_object_store_requests_total{{op=\"head\"}} {}\n\
         camus_object_store_requests_total{{op=\"list\"}} {}\n\
         camus_object_store_requests_total{{op=\"delete\"}} {}\n\
         # HELP camus_object_store_errors_total Object-store calls that returned an error, by operation.\n\
         # TYPE camus_object_store_errors_total counter\n\
         camus_object_store_errors_total{{op=\"put\"}} {}\n\
         camus_object_store_errors_total{{op=\"get\"}} {}\n\
         camus_object_store_errors_total{{op=\"head\"}} {}\n\
         camus_object_store_errors_total{{op=\"list\"}} {}\n\
         camus_object_store_errors_total{{op=\"delete\"}} {}\n\
         # HELP camus_object_store_listed_keys_total Keys returned by lists. The store reads 1,000 per page.\n\
         # TYPE camus_object_store_listed_keys_total counter\n\
         camus_object_store_listed_keys_total {}\n\
         # HELP camus_object_store_put_bytes_total Bytes written to object storage.\n\
         # TYPE camus_object_store_put_bytes_total counter\n\
         camus_object_store_put_bytes_total {}\n\
         # HELP camus_object_store_get_bytes_total Bytes read from object storage.\n\
         # TYPE camus_object_store_get_bytes_total counter\n\
         camus_object_store_get_bytes_total {}\n",
        metrics.current_term,
        if metrics.current_leader == Some(metrics.id) {
            1
        } else {
            0
        },
        metrics.last_applied.map_or(0, |id| id.index),
        stats.retention_cuts.load(Relaxed),
        stats.sweeps.load(Relaxed),
        stats.objects_deleted.load(Relaxed),
        stats.bytes_deleted.load(Relaxed),
        kafka::PRODUCE_HOLD_MS.load(Relaxed),
        kafka::META_SNAPSHOT_INDEX.load(Relaxed),
        kafka::META_SNAPSHOT_AT_MS.load(Relaxed),
        STAMPING_SHARDS.load(Relaxed),
        SHARE_LOGGING_SHARDS.load(Relaxed),
        u64::from(kafka::SHARE_META_LOG.load(Relaxed)),
        kafka::share_metrics::FETCH_REQUESTS.load(Relaxed),
        kafka::share_metrics::FETCH_FAILED.load(Relaxed),
        kafka::share_metrics::ACK_REQUESTS.load(Relaxed),
        kafka::share_metrics::ACK_FAILED.load(Relaxed),
        kafka::share_metrics::ACKS[0].load(Relaxed),
        kafka::share_metrics::ACKS[1].load(Relaxed),
        kafka::share_metrics::ACKS[2].load(Relaxed),
        kafka::share_metrics::ACKS[3].load(Relaxed),
        kafka::share_metrics::ACQUIRED.load(Relaxed),
        kafka::share_metrics::LOCK_TIMEOUTS.load(Relaxed),
        kafka::share_metrics::PARTITIONS_REFUSED.load(Relaxed),
        kafka::share_metrics::LOGGED.load(Relaxed),
        kafka::share_metrics::SWEPT.load(Relaxed),
        kafka::share_metrics::PARTITIONS.load(Relaxed),
        kafka::share_metrics::SESSIONS.load(Relaxed),
        u64::from(kafka::STAMPED_OBJECTS.load(Relaxed)),
        camus_wal::STAMPED_BATCHES.load(Relaxed),
        camus_wal::UNSTAMPED_BATCHES.load(Relaxed),
        FRONTIER_REPORTS.load(Relaxed),
        kafka::COMMIT_WAITS.load(Relaxed),
        kafka::COMMIT_WAIT_US.load(Relaxed),
        mirror::COPIED_BYTES.load(Relaxed),
        mirror::STALLED.load(Relaxed),
        mirror::WAITING.load(Relaxed),
        mirror::GROUP_OFFSETS.load(Relaxed),
        mirror::COPY_ERRORS.load(Relaxed),
        store.puts.calls.load(Relaxed),
        store.gets.calls.load(Relaxed),
        store.heads.calls.load(Relaxed),
        store.lists.calls.load(Relaxed),
        store.deletes.calls.load(Relaxed),
        store.puts.errors.load(Relaxed),
        store.gets.errors.load(Relaxed),
        store.heads.errors.load(Relaxed),
        store.lists.errors.load(Relaxed),
        store.deletes.errors.load(Relaxed),
        store.listed.load(Relaxed),
        store.put_bytes.load(Relaxed),
        store.get_bytes.load(Relaxed),
    );
    // One series per open shard. The shard count is fixed at init.
    let shards = admin.wal.all();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0);
    let families: [(&str, &str, &str, fn(&camus_wal::Shard, NodeId, u64) -> u64); 4] = [
        (
            "camus_wal_unsealed_bytes",
            "Committed WAL bytes not yet sealed into object storage.",
            "gauge",
            |shard, _, _| shard.unsealed_bytes(),
        ),
        (
            "camus_wal_oldest_unsealed_age_seconds",
            "Seconds since this broker applied the oldest batch not yet sealed, or 0. After a restart it counts from when the shard opened.",
            "gauge",
            |shard, _, now| {
                shard
                    .oldest_unsealed_ms()
                    .map_or(0, |at| now.saturating_sub(at) / 1000)
            },
        ),
        (
            "camus_wal_leader",
            "1 when this broker leads the WAL shard.",
            "gauge",
            |shard, me, _| u64::from(shard.leader() == Some(me)),
        ),
        (
            "camus_wal_storage_failed",
            "1 when a WAL write failed and the shard stopped.",
            "gauge",
            |shard, _, _| u64::from(shard.storage_failed()),
        ),
    ];
    for (name, help, kind, value) in families {
        text.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
        for (id, shard) in &shards {
            let value = value(shard, admin.node_id, now_ms);
            text.push_str(&format!("{name}{{shard=\"{id}\"}} {value}\n"));
        }
    }
    // Aliases are `[a-z0-9-]`, safe as label values.
    text.push_str(
        "# HELP camus_mirror_applied_watermark_us Lowest applied watermark of a link's mirror topics: every batch the source stamped below it is copied (ADR 0018, phase 3).\n\
         # TYPE camus_mirror_applied_watermark_us gauge\n",
    );
    if let Ok(applied) = mirror::APPLIED.lock() {
        for (alias, watermark) in applied.iter() {
            text.push_str(&format!(
                "camus_mirror_applied_watermark_us{{alias=\"{alias}\"}} {watermark}\n"
            ));
        }
    }
    // Seal and upload times, recorded only where this broker led the shard.
    let timings: [(&str, &str, fn(&metrics::ShardTimes) -> &metrics::Histogram); 2] = [
        (
            "camus_wal_upload_seconds",
            "Time to put one upload pass's objects and publish their extents.",
            |times| &times.upload,
        ),
        (
            "camus_wal_seal_seconds",
            "Time to commit the Seal that drops uploaded batches from the WAL.",
            |times| &times.seal,
        ),
    ];
    for (name, help, pick) in timings {
        text.push_str(&format!("# HELP {name} {help}\n# TYPE {name} histogram\n"));
        for (id, _) in &shards {
            if usize::try_from(*id).is_ok_and(|id| id < metrics::SHARD_SERIES) {
                let labels = format!("shard=\"{id}\"");
                pick(metrics::shard_times(*id)).render(&mut text, name, &labels);
            }
        }
        if let Some(times) = metrics::overflow_times() {
            pick(times).render(&mut text, name, "shard=\"overflow\"");
        }
    }
    text.push_str(
        "# HELP camus_produce_request_seconds Time from reading a Produce request to its response.\n\
         # TYPE camus_produce_request_seconds histogram\n",
    );
    metrics::PRODUCE_LATENCY.render(&mut text, "camus_produce_request_seconds", "");
    text.push_str(
        "# HELP camus_fetch_request_seconds Time to answer a Fetch request, including its long poll.\n\
         # TYPE camus_fetch_request_seconds histogram\n",
    );
    metrics::FETCH_LATENCY.render(&mut text, "camus_fetch_request_seconds", "");
    if let Some(kafka) = admin.kafka.get() {
        // The lag scan reads metadata synchronously; keep it off the workers
        // that serve produce and fetch.
        let kafka = Arc::clone(kafka);
        let lag = tokio::task::spawn_blocking(move || {
            let mut lag = String::new();
            kafka.render_group_lag(&mut lag);
            lag
        })
        .await;
        if let Ok(lag) = lag {
            text.push_str(&lag);
        }
    }
    text
}

async fn admin_metrics(State(admin): State<Arc<Admin>>) -> Json<serde_json::Value> {
    let metrics = admin.node.raft.metrics().borrow().clone();
    let wal = admin.wal.get();
    let mut out = serde_json::json!({
        "id": metrics.id,
        "current_term": metrics.current_term,
        "current_leader": metrics.current_leader,
        "state": format!("{:?}", metrics.state),
        "wal_leader": wal.leader(),
        "wal_voters": wal.voters(),
        "wal_unsealed_bytes": wal.unsealed_bytes(),
        "wal_log_fsyncs": wal.log_stats().0,
        "wal_log_entries": wal.log_stats().1,
        "wal_log_bytes": wal.log_stats().2,
        "produce_count": metrics::PRODUCE_LATENCY.totals().0,
        "produce_us": metrics::PRODUCE_LATENCY.totals().1,
        "wal_storage_failed": wal.storage_failed(),
        "retention_cuts": camus_compactor::STATS.retention_cuts.load(std::sync::atomic::Ordering::Relaxed),
        "sweeps": camus_compactor::STATS.sweeps.load(std::sync::atomic::Ordering::Relaxed),
        "sweep_objects_deleted": camus_compactor::STATS.objects_deleted.load(std::sync::atomic::Ordering::Relaxed),
        "sweep_bytes_deleted": camus_compactor::STATS.bytes_deleted.load(std::sync::atomic::Ordering::Relaxed),
        "produce_hold_ms": kafka::PRODUCE_HOLD_MS.load(std::sync::atomic::Ordering::Relaxed),
        "meta_snapshot_index": kafka::META_SNAPSHOT_INDEX.load(std::sync::atomic::Ordering::Relaxed),
        "meta_snapshot_unix_ms": kafka::META_SNAPSHOT_AT_MS.load(std::sync::atomic::Ordering::Relaxed),
        "wal_shards": admin
            .wal
            .all()
            .into_iter()
            .map(|(id, shard)| serde_json::json!({
                "id": id,
                "leader": shard.leader(),
                "voters": shard.voters(),
                "unsealed_bytes": shard.unsealed_bytes(),
            }))
            .collect::<Vec<_>>(),
    });
    let log = wal.log_times();
    let load =
        |counter: &std::sync::atomic::AtomicU64| counter.load(std::sync::atomic::Ordering::Relaxed);
    if let Some(fields) = out.as_object_mut() {
        for (name, stage) in [
            ("wal_queued", &camus_wal::COMMIT_TIMES.queued),
            ("wal_committed", &camus_wal::COMMIT_TIMES.committed),
            ("wal_rpc_sent", &camus_wal::RPC_TIMES.sent),
            ("wal_rpc_handled", &camus_wal::RPC_TIMES.handled),
        ] {
            fields.insert(format!("{name}_count"), load(&stage.count).into());
            fields.insert(format!("{name}_us"), load(&stage.us).into());
            fields.insert(format!("{name}_max_us"), load(&stage.max_us).into());
            fields.insert(format!("{name}_slow"), load(&stage.slow).into());
        }
        for (name, value) in [
            ("wal_log_append_us", load(&log.append_us)),
            ("wal_log_pool_wait_us", load(&log.pool_wait_us)),
            ("wal_log_pool_wait_max_us", load(&log.pool_wait_max_us)),
            ("wal_log_pool_wait_slow", load(&log.pool_wait_slow)),
            ("wal_log_io_us", load(&log.io_us)),
            ("wal_log_io_max_us", load(&log.io_max_us)),
            ("wal_log_io_slow", load(&log.io_slow)),
        ] {
            fields.insert(name.into(), value.into());
        }
    }
    Json(out)
}

/// Shard count when init omits one. One shard per core of this process,
/// rounded up to a multiple of the voter count so each voter is the preferred
/// leader of the same number of shards, and capped at eight shards per voter.
fn default_shard_count(voters: usize, settings: &settings::Settings) -> u32 {
    let raw = settings.get("wal.shards");
    if raw == "voters" {
        return u32::try_from(voters).unwrap_or(1).max(1);
    }
    if let Ok(count) = raw.parse::<u32>() {
        if count >= 1 {
            return count;
        }
    }
    shard_count_for(
        voters,
        std::thread::available_parallelism()
            .map(|cores| u32::try_from(cores.get()).unwrap_or(1))
            .unwrap_or(1),
    )
}

/// [`default_shard_count`] without reading the environment.
fn shard_count_for(voters: usize, cores: u32) -> u32 {
    let voters = u32::try_from(voters).unwrap_or(1).max(1);
    let rounded = cores.max(voters).div_ceil(voters) * voters;
    rounded.min(voters.saturating_mul(8)).max(1)
}

/// The local disk tier of the read cache (ADR 0010): at most
/// `CAMUS_READ_DISK_CACHE_BYTES` (4 GiB) in `CAMUS_READ_DISK_CACHE_ENTRIES`
/// (65536) files. A size of 0 turns it off, and a cache that cannot be opened
/// is left off with a warning.
fn open_disk_cache(
    dir: &std::path::Path,
    settings: &settings::Settings,
) -> Option<camus_storage::DiskCache> {
    let bytes = settings
        .u64("read.disk.cache.bytes")
        .unwrap_or(4 * 1024 * 1024 * 1024);
    let entries = settings.u64("read.disk.cache.entries").unwrap_or(65_536);
    if bytes == 0 || entries == 0 {
        return None;
    }
    let entries = usize::try_from(entries).unwrap_or(usize::MAX);
    match camus_storage::DiskCache::open(dir, bytes, entries) {
        Ok(cache) => Some(cache),
        Err(err) => {
            tracing::warn!(path = %dir.display(), %err, "read disk cache is off");
            None
        }
    }
}

/// `{data_dir}/wal`, or a directory on local NVMe when that path is a
/// rotating disk and an NVMe filesystem is mounted. An explicit `--wal-dir`
/// is used as given.
fn resolve_wal_dir(explicit: Option<PathBuf>, data_dir: &std::path::Path) -> PathBuf {
    if let Some(dir) = explicit {
        return dir;
    }
    let fallback = data_dir.join("wal");
    #[cfg(target_os = "linux")]
    if device_rotates(data_dir) == Some(true) {
        if let Some(mount) = largest_nvme_mount() {
            let dir = mount.join("camus-wal");
            tracing::info!(
                path = %dir.display(),
                mount = %mount.display(),
                "WAL directory is on local NVMe"
            );
            return dir;
        }
    }
    fallback
}

/// Log when the WAL directory sits on a rotating disk. The produce ack waits
/// for that disk.
fn warn_if_rotating_wal(path: &std::path::Path) {
    if device_rotates(path) == Some(true) {
        tracing::warn!(
            path = %path.display(),
            "WAL directory is on a rotating disk; put it on local NVMe"
        );
    }
}

/// `Some(true)` when `path` (or the nearest existing parent) is on a rotating
/// disk. `None` when the device cannot be read, including off Linux.
fn device_rotates(path: &std::path::Path) -> Option<bool> {
    #[cfg(target_os = "linux")]
    {
        let mut cursor = path.to_path_buf();
        let meta = loop {
            if let Ok(meta) = std::fs::metadata(&cursor) {
                break meta;
            }
            if !cursor.pop() {
                return None;
            }
        };
        use std::os::unix::fs::MetadataExt;
        let dev = meta.dev();
        // glibc's encoding of a device id. Partitions expose `queue` on the
        // parent disk, so both paths are tried.
        let major = ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff);
        let minor = (dev & 0xff) | ((dev >> 12) & !0xff);
        let queue = format!("/sys/dev/block/{major}:{minor}/queue/rotational");
        let parent = format!("/sys/dev/block/{major}:{minor}/../queue/rotational");
        let text = std::fs::read_to_string(&queue).or_else(|_| std::fs::read_to_string(&parent));
        return text.ok().map(|text| text.trim() == "1");
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        None
    }
}

/// Mount point of the largest non-rotating NVMe filesystem, skipping the
/// root and boot filesystems.
#[cfg(target_os = "linux")]
fn largest_nvme_mount() -> Option<PathBuf> {
    let table = std::fs::read_to_string("/proc/self/mounts").ok()?;
    let mut best: Option<(u64, PathBuf)> = None;
    for line in table.lines() {
        let mut fields = line.split_whitespace();
        let Some(spec) = fields.next() else { continue };
        let Some(mount) = fields.next() else { continue };
        let mount = mount.replace("\\040", " ");
        let fstype = fields.next().unwrap_or("");
        if !spec.starts_with("/dev/nvme") {
            continue;
        }
        if matches!(
            fstype,
            "tmpfs" | "devtmpfs" | "overlay" | "squashfs" | "autofs"
        ) {
            continue;
        }
        if mount == "/" || mount.starts_with("/boot") || mount.starts_with("/snap") {
            continue;
        }
        let path = PathBuf::from(&mount);
        if device_rotates(&path) != Some(false) {
            continue;
        }
        let bytes = nvme_disk_bytes(spec);
        if best.as_ref().is_none_or(|(have, _)| bytes > *have) {
            best = Some((bytes, path));
        }
    }
    best.map(|(_, path)| path)
}

/// Whole-disk size in bytes for `/dev/nvme0n1` or `/dev/nvme0n1p2`.
#[cfg(target_os = "linux")]
fn nvme_disk_bytes(spec: &str) -> u64 {
    let name = spec.trim_start_matches("/dev/");
    let disk = name.split('p').next().unwrap_or(name);
    let sectors = std::fs::read_to_string(format!("/sys/block/{disk}/size")).unwrap_or_default();
    sectors
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        .saturating_mul(512)
}

/// Where shard `shard` keeps its log: shard 0 in `wal_dir`, as before shards
/// had ids, and shard `n` beside it in `<wal_dir>-shards/<n>` (ADR 0014).
fn shard_dir(wal_dir: &std::path::Path, shard: u32) -> PathBuf {
    if shard == 0 {
        return wal_dir.to_path_buf();
    }
    let name = wal_dir
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "wal".into());
    wal_dir
        .with_file_name(format!("{name}-shards"))
        .join(shard.to_string())
}

/// The clock WAL shards stamp appends with, when `clock.stamps` is on
/// (ADR 0018, phase 3). Use it only on a host whose time daemon reports a
/// real error bound: chrony or ntpd, not systemd-timesyncd, which this cannot
/// tell apart. A shard stamps only while every member reads stamped entries;
/// see [`gate_stamps`].
fn stamp_clock(settings: &settings::Settings) -> Option<Arc<dyn camus_raft::clock::Clock>> {
    use camus_raft::clock::Clock;
    if !settings.is_true("clock.stamps") {
        return None;
    }
    if camus_raft::clock::Host.now().is_none() {
        tracing::warn!(
            "clock.stamps is on, but this host gives no clock reading yet: not Linux with \
             glibc, or the clock is not synchronised. Batches go unstamped until it is; \
             camus_wal_unstamped_batches_total counts them"
        );
    }
    // Test hook: the system time with an assumed 1 ms bound, so tests stamp
    // on any host.
    let clock: Arc<dyn camus_raft::clock::Clock> =
        if std::env::var("CAMUS_FAILPOINT").as_deref() == Ok("assumed-clock") {
            Arc::new(camus_raft::clock::Assumed { error_us: 1_000 })
        } else {
            Arc::new(camus_raft::clock::Host)
        };
    // `r2` produce stamps with the same clock.
    let _ = kafka::R2_CLOCK.set(Arc::clone(&clock));
    Some(clock)
}

/// Metadata key a broker writes once it runs a release that reads stamped
/// WAL entries (ADR 0018, phase 3).
fn reads_stamps_key(node: NodeId) -> String {
    format!("capability/reads-stamped/{node}")
}

/// Metadata key a broker writes once it reads footer version 2 and
/// `StampExtents` (ADR 0018, phase 3).
fn reads_stamped_objects_key(node: NodeId) -> String {
    format!("capability/reads-stamped-objects/{node}")
}

/// This broker applies `ShareUpdate` WAL entries (ADR 0026, step 2b). A
/// shard logs share updates only once every member has said so: a member on
/// an older release would stop replicating at the first one.
fn logs_share_updates_key(node: NodeId) -> String {
    format!("capability/logs-share-updates/{node}")
}

/// This broker applies the metadata `ShareUpdate` command (ADR 0026, step
/// 2b), which logs `r2` topics' share state. Sent only once every metadata
/// member has said so.
fn applies_share_updates_key(node: NodeId) -> String {
    format!("capability/applies-share-updates/{node}")
}

/// This broker applies the share sweep's commands: metadata `ShareDrop` and
/// `ShareStale`, and WAL `ShareDrop` (ADR 0026, step 3).
fn sweeps_share_state_key(node: NodeId) -> String {
    format!("capability/sweeps-share-state/{node}")
}

/// Metadata key a broker writes once it reads WAL `StampedTermAppends` and
/// applies metadata `StampExtentsAt` (ADR 0018, phase 3).
fn reads_stamp_terms_key(node: NodeId) -> String {
    format!("capability/reads-stamp-terms/{node}")
}

/// Metadata key a broker writes once it applies group configs in
/// `AlterConfigs` (ADR 0026).
fn applies_group_configs_key(node: NodeId) -> String {
    format!("capability/applies-group-configs/{node}")
}

/// Metadata key a broker writes once its coordinator serves share groups
/// (ADR 0026).
fn serves_share_groups_key(node: NodeId) -> String {
    format!("capability/serves-share-groups/{node}")
}

/// Metadata key a broker writes once it applies `CutMirrors` (ADR 0018,
/// phase 3). A cut is refused until every metadata member has it.
fn applies_cuts_key(node: NodeId) -> String {
    format!("capability/applies-mirror-cuts/{node}")
}

/// Metadata key a broker writes once it applies `StampSpans` and
/// `CutMirrorsAt` (ADR 0018, phase 3).
fn applies_span_stamps_key(node: NodeId) -> String {
    format!("capability/applies-span-stamps/{node}")
}

/// Shards whose entries are being stamped, as `gate_stamps` last set them.
static STAMPING_SHARDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Shards this broker holds that log share updates (ADR 0026, step 2b).
static SHARE_LOGGING_SHARDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Say in metadata that this broker reads stamped entries, then each second
/// let each shard stamp only while every member of it, voter or learner, has
/// said so. A member on an older release cannot read a stamped entry and
/// would stop replicating at the first one, so a shard with one stops
/// stamping, including when such a member joins later. Brokers on the
/// release that only reads stamps never say so, which keeps this closed
/// until they upgrade.
async fn gate_stamps(admin: Arc<Admin>) {
    let mine = [
        reads_stamps_key(admin.node_id),
        reads_stamped_objects_key(admin.node_id),
        applies_cuts_key(admin.node_id),
        applies_span_stamps_key(admin.node_id),
        reads_stamp_terms_key(admin.node_id),
        serves_share_groups_key(admin.node_id),
        applies_group_configs_key(admin.node_id),
        logs_share_updates_key(admin.node_id),
        applies_share_updates_key(admin.node_id),
        sweeps_share_state_key(admin.node_id),
    ];
    let clock_on = admin.settings.is_true("clock.stamps");
    let has = |key: String| admin.node.read_local(&key).ok().flatten().is_some();
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        // Test hook: act as a broker on an older release, which never says it
        // reads stamped entries.
        let older = std::env::var("CAMUS_FAILPOINT").as_deref() == Ok("no-stamp-capability");
        let missing: Vec<&String> = mine
            .iter()
            .filter(|key| !older && !has((*key).clone()))
            .collect();
        if !missing.is_empty() {
            for key in missing {
                if let Err(err) = metadata_write(&admin, key, "1").await {
                    tracing::debug!(%err, key, "recording what this broker reads");
                }
            }
            continue;
        }
        // Objects and extents are read by every broker, through recovery
        // and fetch, and `StampExtents` by every metadata member: all of
        // them must say they read stamped objects.
        let members: Vec<NodeId> = admin
            .node
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .nodes()
            .map(|(id, _)| *id)
            .collect();
        let objects = clock_on
            && !members.is_empty()
            && members
                .iter()
                .all(|member| has(reads_stamped_objects_key(*member)));
        kafka::STAMPED_OBJECTS.store(objects, std::sync::atomic::Ordering::Release);
        let spans = clock_on
            && !members.is_empty()
            && members
                .iter()
                .all(|member| has(applies_span_stamps_key(*member)));
        kafka::SPAN_STAMPS.store(spans, std::sync::atomic::Ordering::Release);
        let terms = objects
            && members
                .iter()
                .all(|member| has(reads_stamp_terms_key(*member)));
        kafka::STAMP_TERMS.store(terms, std::sync::atomic::Ordering::Release);
        let share = !members.is_empty()
            && members
                .iter()
                .all(|member| has(serves_share_groups_key(*member)));
        kafka::SHARE_GROUPS.store(share, std::sync::atomic::Ordering::Release);
        let group_configs = !members.is_empty()
            && members
                .iter()
                .all(|member| has(applies_group_configs_key(*member)));
        kafka::GROUP_CONFIGS.store(group_configs, std::sync::atomic::Ordering::Release);
        let share_meta = !members.is_empty()
            && members
                .iter()
                .all(|member| has(applies_share_updates_key(*member)));
        kafka::SHARE_META_LOG.store(share_meta, std::sync::atomic::Ordering::Release);
        let sweeps = !members.is_empty()
            && members
                .iter()
                .all(|member| has(sweeps_share_state_key(*member)));
        kafka::SHARE_SWEEPS.store(sweeps, std::sync::atomic::Ordering::Release);
        let mut stamping = 0;
        let mut share_logging = 0;
        for (_, shard) in admin.wal.all() {
            let members = shard.members();
            let all_read = !members.is_empty()
                && members.iter().all(|member| {
                    admin
                        .node
                        .read_local(&reads_stamps_key(*member))
                        .ok()
                        .flatten()
                        .is_some()
                });
            shard.set_stamping(all_read);
            shard.set_stamp_terms(
                all_read
                    && members
                        .iter()
                        .all(|member| has(reads_stamp_terms_key(*member))),
            );
            let logs_shares = !members.is_empty()
                && members
                    .iter()
                    .all(|member| has(logs_share_updates_key(*member)));
            shard.set_share_logging(logs_shares);
            shard.set_share_drops(
                !members.is_empty()
                    && members
                        .iter()
                        .all(|member| has(sweeps_share_state_key(*member))),
            );
            share_logging += u64::from(logs_shares);
            stamping += u64::from(all_read && clock_on);
        }
        STAMPING_SHARDS.store(stamping, std::sync::atomic::Ordering::Relaxed);
        SHARE_LOGGING_SHARDS.store(share_logging, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Frontiers this broker has written to metadata.
static FRONTIER_REPORTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Each second, write the stamp frontier of every WAL shard this broker
/// leads, and of the `r2` buffer while it leads metadata (ADR 0018, phase
/// 3). Only while stamped objects are on: before that, extents carry no
/// stamps for a cut to place batches by. A source whose frontier has no
/// value, for want of a clock reading or for an unstamped batch, writes
/// nothing, and its last report stays true.
async fn report_frontiers(admin: Arc<Admin>) {
    let reported = || FRONTIER_REPORTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        if !kafka::STAMPED_OBJECTS.load(std::sync::atomic::Ordering::Acquire) {
            continue;
        }
        for (id, shard) in admin.wal.all() {
            if !shard.is_leader() {
                continue;
            }
            // A shard that cannot confirm its leadership in time skips this
            // report rather than hold the others back.
            let frontier =
                tokio::time::timeout(std::time::Duration::from_secs(1), shard.frontier()).await;
            let Ok(Some(frontier)) = frontier else {
                continue;
            };
            let key = camus_metadata::frontier_key(Some(id));
            match metadata_write(&admin, &key, &frontier.to_string()).await {
                Ok(()) => {
                    reported();
                }
                Err(err) => tracing::debug!(shard = id, %err, "reporting a wal frontier"),
            }
        }
        // Written here, never forwarded: only this leader's own log orders
        // the report after the publishes it vouches for.
        let leads = admin.node.raft.metrics().borrow().current_leader == Some(admin.node_id);
        let Some(kafka) = admin.kafka.get().filter(|_| leads) else {
            continue;
        };
        let Some(frontier) = kafka.r2_frontier().await else {
            continue;
        };
        match admin
            .node
            .write(camus_metadata::frontier_key(None), frontier.to_string())
            .await
        {
            Ok(_) => {
                reported();
            }
            Err(err) => tracing::debug!(%err, "reporting the r2 frontier"),
        }
    }
}

/// Open every shard in the stored layout that this broker has not opened
/// yet. A shard this broker is not a voter of stays empty.
async fn open_shards(
    node: Arc<MetadataNode>,
    wal: Arc<WalSlot>,
    node_id: NodeId,
    wal_dir: PathBuf,
) {
    loop {
        let count = node
            .read_local(camus_metadata::SHARDS)
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
            .and_then(|layout| layout["count"].as_u64())
            .unwrap_or(1);
        for shard in 1..u32::try_from(count).unwrap_or(1) {
            if wal.shard(shard).is_some() {
                continue;
            }
            let dir = shard_dir(&wal_dir, shard);
            match Shard::open_shard(node_id, &dir, shard).await {
                Ok(opened) => {
                    wal.replace(shard, opened);
                    tracing::info!(shard, "opened wal shard");
                }
                Err(err) => tracing::warn!(shard, %err, "opening wal shard"),
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// Each shard's voters: every WAL voter for a one-shard cluster, as before
/// shards had ids; otherwise `min(3, voters)` of them, starting at a
/// different voter for each shard so each is the first, preferred, voter of
/// some shard (ADR 0014).
fn shard_voters(voters: &[NodeId], shards: u32) -> Vec<Vec<NodeId>> {
    if shards <= 1 {
        return vec![voters.to_vec()];
    }
    let each = voters.len().min(3);
    (0..shards as usize)
        .map(|shard| {
            (0..each)
                .map(|offset| voters[(shard + offset) % voters.len()])
                .collect()
        })
        .collect()
}

/// Create the metadata group from every peer and the WAL shards from the
/// peers marked `wal`. Each `addr` is that broker's HTTP address; both
/// groups' RPC goes there. Each shard is initialized on its first voter.
async fn init(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<InitBody>,
) -> Result<StatusCode, (StatusCode, String)> {
    let (peers, shards) = match body {
        InitBody::Peers(peers) => (peers, None),
        InitBody::Layout { peers, shards } => (peers, shards),
    };
    let mut nodes = BTreeMap::new();
    let mut voters = Vec::new();
    for peer in peers {
        let node = BasicNode { addr: peer.addr };
        if peer.wal {
            voters.push(peer.id);
        }
        nodes.insert(peer.id, node);
    }
    if voters.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "no wal voter".into()));
    }
    voters.sort_unstable();
    let count = shards.unwrap_or_else(|| default_shard_count(voters.len(), &admin.settings));
    let layout = shard_voters(&voters, count);
    // A second init of a group that already exists succeeds and changes
    // nothing. openraft's NotAllowed means the log is already in motion.
    if let Err(err) = admin.node.initialize(nodes.clone()).await {
        if err.to_string().contains("not allowed to initialize") {
            return Ok(StatusCode::OK);
        }
        return Err((StatusCode::CONFLICT, err.to_string()));
    }
    if count > 1 {
        let raw = serde_json::json!({ "count": count, "voters": layout }).to_string();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while let Err(err) = metadata_write(&admin, camus_metadata::SHARDS, &raw).await {
            if std::time::Instant::now() > deadline {
                return Err((StatusCode::SERVICE_UNAVAILABLE, err.to_string()));
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    // Initialize each shard on every voter, with the same membership, so
    // any majority of them can elect even if one dies before it first
    // leads. A broker opens a new shard once it sees the layout, so retry
    // until it has; a voter that is already initialized answers 409. Then
    // the first voter campaigns, so it usually leads the shard.
    for (shard, members) in layout.iter().enumerate() {
        let map: BTreeMap<NodeId, BasicNode> =
            members.iter().map(|id| (*id, nodes[id].clone())).collect();
        let path = if shard == 0 {
            "wal/init".to_string()
        } else {
            format!("wal/{shard}/init")
        };
        for member in members {
            let addr = &nodes[member].addr;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let sent = admin
                    .http
                    .post(format!("http://{addr}/{path}"))
                    .json(&map)
                    .send()
                    .await;
                match sent {
                    Ok(response)
                        if response.status().is_success()
                            || response.status() == StatusCode::CONFLICT =>
                    {
                        break
                    }
                    Ok(response)
                        if response.status() != StatusCode::NOT_FOUND
                            || std::time::Instant::now() > deadline =>
                    {
                        let status = StatusCode::from_u16(response.status().as_u16())
                            .unwrap_or(StatusCode::BAD_GATEWAY);
                        return Err((status, response.text().await.unwrap_or_default()));
                    }
                    Err(err) if std::time::Instant::now() > deadline => {
                        return Err((StatusCode::BAD_GATEWAY, err.to_string()));
                    }
                    _ => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
                }
            }
        }
    }
    // A voter that granted a vote before its own initialize refuses it and
    // learns the membership from the leader instead. Return only once every
    // voter of every shard has it, so any majority can elect even if the
    // first leader dies at once.
    for (shard, members) in layout.iter().enumerate() {
        for member in members {
            let addr = &nodes[member].addr;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                let formed = admin
                    .http
                    .get(format!("http://{addr}/admin/metrics"))
                    .send()
                    .await
                    .ok();
                let formed = match formed {
                    Some(response) => response
                        .json::<serde_json::Value>()
                        .await
                        .ok()
                        .and_then(|metrics| {
                            metrics["wal_shards"].as_array().and_then(|shards| {
                                shards
                                    .iter()
                                    .find(|row| row["id"].as_u64() == Some(shard as u64))
                                    .map(|row| {
                                        row["voters"].as_array().map_or(0, Vec::len)
                                            == members.len()
                                    })
                            })
                        })
                        .unwrap_or(false),
                    None => false,
                };
                if formed {
                    break;
                }
                if std::time::Instant::now() > deadline {
                    return Err((
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("wal shard {shard} has no membership on broker {member}"),
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }
    // A campaign sent before the shard was open is dropped. Ask the
    // preferred voter again, and wait out a leader lease between attempts,
    // until that voter actually leads.
    if layout.len() > 1 {
        for (shard, members) in layout.iter().enumerate() {
            let preferred = members[0];
            let addr = &nodes[&preferred].addr;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                if shard_leader_is(&admin, addr, shard as u64, preferred).await {
                    break;
                }
                let _ = admin
                    .http
                    .post(format!("http://{addr}/wal/{shard}/campaign"))
                    .send()
                    .await;
                if std::time::Instant::now() > deadline {
                    return Err((
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("wal shard {shard} never elected broker {preferred}"),
                    ));
                }
                tokio::time::sleep(std::time::Duration::from_millis(400)).await;
            }
        }
    }
    Ok(StatusCode::OK)
}

/// True when `addr` reports `leader` for `shard`.
async fn shard_leader_is(admin: &Admin, addr: &str, shard: u64, leader: NodeId) -> bool {
    let Ok(response) = admin
        .http
        .get(format!("http://{addr}/admin/metrics"))
        .send()
        .await
    else {
        return false;
    };
    let Ok(metrics) = response.json::<serde_json::Value>().await else {
        return false;
    };
    metrics["wal_shards"]
        .as_array()
        .and_then(|shards| shards.iter().find(|row| row["id"].as_u64() == Some(shard)))
        .and_then(|row| row["leader"].as_u64())
        == Some(leader)
}

async fn wal_init(
    State(wal): State<Arc<WalSlot>>,
    Json(nodes): Json<BTreeMap<NodeId, BasicNode>>,
) -> Result<StatusCode, (StatusCode, String)> {
    initialize_shard(&wal, 0, nodes).await
}

async fn shard_init(
    State(wal): State<Arc<WalSlot>>,
    axum::extract::Path(shard): axum::extract::Path<u32>,
    Json(nodes): Json<BTreeMap<NodeId, BasicNode>>,
) -> Result<StatusCode, (StatusCode, String)> {
    initialize_shard(&wal, shard, nodes).await
}

/// Make this broker campaign for a shard. Only the shard's leader asks,
/// after checking this broker has every entry (ADR 0014).
async fn shard_campaign(
    State(wal): State<Arc<WalSlot>>,
    axum::extract::Path(shard): axum::extract::Path<u32>,
) -> Result<StatusCode, (StatusCode, String)> {
    let Some(opened) = wal.shard(shard) else {
        return Err((StatusCode::NOT_FOUND, format!("no wal shard {shard}")));
    };
    opened
        .campaign()
        .await
        .map(|()| StatusCode::OK)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))
}

#[derive(Deserialize)]
struct HandOver {
    to: NodeId,
}

/// On a shard's leader: hand the shard to voter `to` when it has caught up,
/// by asking it to campaign. `409` when this broker does not lead the shard
/// or `to` is behind.
async fn shard_hand_over(
    State(admin): State<Arc<Admin>>,
    axum::extract::Path(shard): axum::extract::Path<u32>,
    Json(body): Json<HandOver>,
) -> Result<StatusCode, (StatusCode, String)> {
    let Some(opened) = admin.wal.shard(shard) else {
        return Err((StatusCode::NOT_FOUND, format!("no wal shard {shard}")));
    };
    if body.to == admin.node_id {
        return Ok(StatusCode::OK);
    }
    // Replication metrics lag the moment leadership is won. Give the target
    // a moment to match the log before refusing.
    let caught_up = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if !opened.is_leader() {
            return Err((StatusCode::CONFLICT, "not the shard leader".into()));
        }
        if opened.follower_caught_up(body.to) {
            break;
        }
        if tokio::time::Instant::now() >= caught_up {
            return Err((StatusCode::CONFLICT, format!("voter {} is behind", body.to)));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let addr = opened
        .voter_addr(body.to)
        .ok_or_else(|| (StatusCode::CONFLICT, format!("{} is not a voter", body.to)))?;
    // openraft 0.9 has no leadership transfer, and followers that heard from
    // a leader within its lease refuse votes, so one campaign can end in an
    // election someone else wins. Campaign again, past the lease, until `to`
    // leads.
    for _ in 0..6 {
        if opened.leader() == Some(body.to) {
            return Ok(StatusCode::OK);
        }
        let _ = admin
            .http
            .post(format!("http://{addr}/wal/{shard}/campaign"))
            .send()
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    if opened.leader() == Some(body.to) {
        Ok(StatusCode::OK)
    } else {
        Err((
            StatusCode::GATEWAY_TIMEOUT,
            format!("voter {} did not take shard {shard}", body.to),
        ))
    }
}

#[derive(Deserialize)]
struct EndOffset {
    topic: String,
    partition: i32,
}

/// On a shard's leader: the next offset of one partition, which `EndTxn`
/// uses as the exclusive end of that partition's span (ADR 0015).
async fn shard_end_offset(
    State(admin): State<Arc<Admin>>,
    axum::extract::Path(shard): axum::extract::Path<u32>,
    Json(body): Json<EndOffset>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let Some(opened) = admin.wal.shard(shard) else {
        return Err((StatusCode::NOT_FOUND, format!("no wal shard {shard}")));
    };
    if !opened.is_leader() {
        return Err((StatusCode::CONFLICT, "not the shard leader".into()));
    }
    let Some(raw) = admin
        .node
        .read_local(&camus_metadata::topic_storage_key(&body.topic))
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?
    else {
        return Err((StatusCode::NOT_FOUND, format!("no topic {}", body.topic)));
    };
    let topic = camus_metadata::parse_topic(&raw)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err))?;
    let id = uuid::Uuid::parse_str(&topic.id)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;
    let end = opened.end_offset(id.as_bytes(), body.partition);
    Ok(Json(serde_json::json!({ "end": end })))
}

#[derive(Deserialize)]
struct TxnSpanQuery {
    topic: String,
    partition: i32,
    producer_id: i64,
}

fn topic_id_of(admin: &Admin, topic: &str) -> Result<uuid::Uuid, (StatusCode, String)> {
    let Some(raw) = admin
        .node
        .read_local(&camus_metadata::topic_storage_key(topic))
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?
    else {
        return Err((StatusCode::NOT_FOUND, format!("no topic {topic}")));
    };
    let topic = camus_metadata::parse_topic(&raw)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err))?;
    uuid::Uuid::parse_str(&topic.id)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))
}

/// On a shard's leader: the open transaction span for one producer.
async fn shard_txn_span(
    State(admin): State<Arc<Admin>>,
    axum::extract::Path(shard): axum::extract::Path<u32>,
    Json(body): Json<TxnSpanQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let Some(opened) = admin.wal.shard(shard) else {
        return Err((StatusCode::NOT_FOUND, format!("no wal shard {shard}")));
    };
    if !opened.is_leader() {
        return Err((StatusCode::CONFLICT, "not the shard leader".into()));
    }
    let id = topic_id_of(&admin, &body.topic)?;
    let Some((start, end)) = opened.txn_span(id.as_bytes(), body.partition, body.producer_id)
    else {
        return Err((StatusCode::NOT_FOUND, "no open span".into()));
    };
    Ok(Json(serde_json::json!({ "start": start, "end": end })))
}

/// On a shard's leader: freeze the span so a later batch is not part of it.
async fn shard_finish_txn(
    State(admin): State<Arc<Admin>>,
    axum::extract::Path(shard): axum::extract::Path<u32>,
    Json(body): Json<TxnSpanQuery>,
) -> Result<StatusCode, (StatusCode, String)> {
    let Some(opened) = admin.wal.shard(shard) else {
        return Err((StatusCode::NOT_FOUND, format!("no wal shard {shard}")));
    };
    if !opened.is_leader() {
        return Err((StatusCode::CONFLICT, "not the shard leader".into()));
    }
    let id = topic_id_of(&admin, &body.topic)?;
    opened
        .finish_txn(*id.as_bytes(), body.partition, body.producer_id)
        .await
        .map_err(|err| (StatusCode::CONFLICT, err.to_string()))?;
    Ok(StatusCode::NO_CONTENT)
}

/// On a shard's leader: forget the open span after metadata has stored it.
async fn shard_close_txn(
    State(admin): State<Arc<Admin>>,
    axum::extract::Path(shard): axum::extract::Path<u32>,
    Json(body): Json<TxnSpanQuery>,
) -> Result<StatusCode, (StatusCode, String)> {
    let Some(opened) = admin.wal.shard(shard) else {
        return Err((StatusCode::NOT_FOUND, format!("no wal shard {shard}")));
    };
    if !opened.is_leader() {
        return Err((StatusCode::CONFLICT, "not the shard leader".into()));
    }
    let id = topic_id_of(&admin, &body.topic)?;
    opened
        .close_txn(*id.as_bytes(), body.partition, body.producer_id)
        .await
        .map_err(|err| (StatusCode::CONFLICT, err.to_string()))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn initialize_shard(
    wal: &WalSlot,
    shard: u32,
    nodes: BTreeMap<NodeId, BasicNode>,
) -> Result<StatusCode, (StatusCode, String)> {
    let Some(opened) = wal.shard(shard) else {
        return Err((StatusCode::NOT_FOUND, format!("no wal shard {shard} yet")));
    };
    opened
        .initialize(nodes)
        .await
        .map(|_| StatusCode::OK)
        .map_err(|err| (StatusCode::CONFLICT, err.to_string()))
}

/// ADR 0008 majority loss: replace this survivor's shard with a fresh
/// one-voter shard. Acknowledged entries that metadata had not sealed are
/// gone; each partition resumes at its sealed end. The old WAL directory is
/// moved aside, not deleted.
///
/// Refused without `i_accept_data_loss`, and refused while the shard still
/// has a leader that can reach a quorum, because then nothing is lost and a
/// second shard would split the partitions.
async fn truncate_to_sealed(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<Truncate>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if !body.i_accept_data_loss {
        return Err((
            StatusCode::BAD_REQUEST,
            "truncate-to-sealed drops acknowledged offsets that are not sealed; \
             pass i_accept_data_loss to run it"
                .into(),
        ));
    }
    let _one = admin.truncating.lock().await;
    let me = admin.node_id;
    let Some(old) = admin.wal.shard(body.shard) else {
        return Err((
            StatusCode::NOT_FOUND,
            format!("node {me} has no wal shard {}", body.shard),
        ));
    };
    if !old.voters().contains(&me) {
        return Err((
            StatusCode::CONFLICT,
            format!("node {me} is not a wal voter"),
        ));
    }
    let leader = old.leader();
    let healthy = if leader == Some(me) {
        old.leads_quorum(std::time::Duration::from_secs(2))
    } else if leader.is_some() {
        // A follower keeps naming a dead leader until its own election
        // timeout fires, so a leader it still names may already be gone.
        // Give it one full election timeout to drop that leader before
        // calling the shard healthy.
        let (_, _, election_max) = camus_raft::quic::raft_timeouts();
        let until = tokio::time::Instant::now()
            + std::time::Duration::from_millis(election_max + election_max / 4);
        loop {
            let now = old.leader();
            if now.is_none() || tokio::time::Instant::now() >= until {
                break now.is_some();
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    } else {
        false
    };
    if healthy {
        return Err((
            StatusCode::CONFLICT,
            "the wal shard has a working leader; restore a lost voter instead".into(),
        ));
    }
    let addr = admin
        .node
        .raft
        .metrics()
        .borrow()
        .membership_config
        .membership()
        .get_node(&me)
        .map(|node| node.addr.clone())
        .ok_or_else(|| (StatusCode::CONFLICT, format!("node {me} has no address")))?;
    let internal = |err: anyhow::Error| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    // The fresh shard starts at term 1. Raise the epoch base past every epoch
    // the old shard used first, so clients see the truncation as a new epoch
    // and OffsetForLeaderEpoch can tell them where their history ended.
    let base: i64 = admin
        .node
        .read_local(&kafka::epoch_base_key(body.shard))
        .ok()
        .flatten()
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(0);
    let raised = base.saturating_add(old.term() as i64);
    // The brokers that took the shard down may have taken the metadata
    // leader with them. Nothing has changed yet and the write is idempotent,
    // so retry it while the metadata group elects a new leader.
    let (_, _, election_max) = camus_raft::quic::raft_timeouts();
    let until = tokio::time::Instant::now() + std::time::Duration::from_millis(election_max * 4);
    loop {
        match metadata_write(
            &admin,
            &kafka::epoch_base_key(body.shard),
            &raised.to_string(),
        )
        .await
        {
            Ok(()) => break,
            Err(_) if tokio::time::Instant::now() < until => {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err(err) => return Err((StatusCode::SERVICE_UNAVAILABLE, err.to_string())),
        }
    }
    let _ = old.raft.shutdown().await;
    let dir = shard_dir(&admin.wal_dir, body.shard);
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis())
        .unwrap_or_default();
    let name = dir
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "wal".into());
    let aside = dir.with_file_name(format!("{name}.truncated-{stamp}"));
    std::fs::rename(&dir, &aside).map_err(|err| internal(err.into()))?;
    let fresh = Shard::open_shard(me, &dir, body.shard)
        .await
        .map_err(internal)?;
    fresh
        .initialize(BTreeMap::from([(me, BasicNode { addr })]))
        .await
        .map_err(internal)?;
    admin.wal.replace(body.shard, fresh);
    tracing::warn!(node_id = me, aside = %aside.display(), "wal shard truncated to sealed");
    Ok(Json(serde_json::json!({
        "voters": [me],
        "moved_aside": aside.display().to_string(),
    })))
}

#[derive(Deserialize)]
struct JoinWal {
    /// The old shard directory is moved aside only when this is set. A fresh
    /// node waits to be added; it does not initialize a membership of its own.
    #[serde(default)]
    replace: bool,
    #[serde(default)]
    shard: u32,
}

/// Drop this broker's copy of a shard and open an empty one that can be
/// added to a membership. Used after `truncate-to-sealed`, when this broker
/// still holds the old membership.
async fn join_wal(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<JoinWal>,
) -> Result<StatusCode, (StatusCode, String)> {
    if !body.replace {
        return Err((
            StatusCode::BAD_REQUEST,
            "join-wal replaces this broker's shard; pass replace".into(),
        ));
    }
    let _held = admin.truncating.lock().await;
    let Some(old) = admin.wal.shard(body.shard) else {
        return Err((
            StatusCode::NOT_FOUND,
            format!("no wal shard {}", body.shard),
        ));
    };
    let internal = |err: anyhow::Error| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    let _ = old.raft.shutdown().await;
    let dir = shard_dir(&admin.wal_dir, body.shard);
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis())
        .unwrap_or_default();
    let name = dir
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "wal".into());
    let aside = dir.with_file_name(format!("{name}.joined-{stamp}"));
    std::fs::rename(&dir, &aside).map_err(|err| internal(err.into()))?;
    let fresh = Shard::open_shard(admin.node_id, &dir, body.shard)
        .await
        .map_err(internal)?;
    admin.wal.replace(body.shard, fresh);
    Ok(StatusCode::OK)
}

#[derive(Deserialize)]
struct AddWalVoter {
    id: NodeId,
    /// `host:port` of the broker being added, as stored in a membership.
    addr: String,
    #[serde(default)]
    shard: u32,
}

/// On the shard leader: wipe `id`'s old shard, replicate this shard's log to
/// it, and make it a voter.
async fn add_wal_voter(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<AddWalVoter>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if body.id == admin.node_id {
        return Err((
            StatusCode::BAD_REQUEST,
            "a broker does not add itself".into(),
        ));
    }
    let Some(opened) = admin.wal.shard(body.shard) else {
        return Err((
            StatusCode::NOT_FOUND,
            format!("no wal shard {}", body.shard),
        ));
    };
    if !opened.is_leader() {
        return Err((StatusCode::CONFLICT, "not the shard leader".into()));
    }
    let join = admin
        .http
        .post(format!("http://{}/admin/join-wal", body.addr))
        .json(&serde_json::json!({ "replace": true, "shard": body.shard }))
        .send()
        .await
        .map_err(|err| (StatusCode::BAD_GATEWAY, err.to_string()))?;
    if !join.status().is_success() {
        let status =
            StatusCode::from_u16(join.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
        return Err((status, join.text().await.unwrap_or_default()));
    }
    // The fresh shard is listening before join returns, and the first
    // append can still arrive before it is ready to take a learner.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    let mut last = String::new();
    loop {
        if opened.voters().contains(&body.id) {
            break;
        }
        match opened
            .add_voter(
                body.id,
                BasicNode {
                    addr: body.addr.clone(),
                },
            )
            .await
        {
            Ok(()) => break,
            Err(err) if std::time::Instant::now() < deadline => {
                last = err.to_string();
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err(err) => return Err((StatusCode::BAD_GATEWAY, err.to_string())),
        }
    }
    if !opened.voters().contains(&body.id) {
        return Err((StatusCode::BAD_GATEWAY, last));
    }
    Ok(Json(serde_json::json!({ "voters": opened.voters() })))
}

/// The metadata leader's HTTP address, or `None` when this node leads.
fn metadata_leader(admin: &Admin) -> anyhow::Result<Option<String>> {
    let metrics = admin.node.raft.metrics().borrow().clone();
    let leader = metrics
        .current_leader
        .ok_or_else(|| anyhow::anyhow!("no metadata leader"))?;
    if leader == metrics.id {
        return Ok(None);
    }
    metrics
        .membership_config
        .membership()
        .get_node(&leader)
        .map(|node| Some(node.addr.clone()))
        .ok_or_else(|| anyhow::anyhow!("metadata leader has no address"))
}

/// Write one metadata key here when this node leads the group, otherwise
/// through the leader's `/admin/write`.
async fn metadata_write(admin: &Admin, key: &str, value: &str) -> anyhow::Result<()> {
    let Some(addr) = metadata_leader(admin)? else {
        admin.node.write(key, value).await?;
        return Ok(());
    };
    let response = admin
        .http
        .post(format!("http://{addr}/admin/write"))
        .json(&serde_json::json!({ "key": key, "value": value }))
        .send()
        .await?;
    anyhow::ensure!(response.status().is_success(), "metadata write failed");
    Ok(())
}

/// Commit `command` here when this node leads the group, otherwise through
/// the leader's `/admin/apply`.
async fn metadata_apply(
    admin: &Admin,
    command: Command,
) -> anyhow::Result<camus_metadata::Response> {
    let Some(addr) = metadata_leader(admin)? else {
        return admin.node.apply(command).await;
    };
    let response = admin
        .http
        .post(format!("http://{addr}/admin/apply"))
        .json(&command)
        .send()
        .await?;
    anyhow::ensure!(
        response.status().is_success(),
        "metadata leader refused the command: {}",
        response.status()
    );
    Ok(response.json().await?)
}

/// Every mirror link (ADR 0018), as JSON, from this broker's applied
/// metadata: a link just added through another broker may lag by a commit.
/// At most `MAX_LINKS` exist.
async fn mirror_links(
    State(admin): State<Arc<Admin>>,
) -> Result<Json<Vec<camus_metadata::mirror::MirrorLink>>, (StatusCode, String)> {
    let rows = admin
        .node
        .scan_local(camus_metadata::mirror::links_prefix())
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
    rows.iter()
        .map(|(_, raw)| serde_json::from_str(raw))
        .collect::<Result<Vec<_>, _>>()
        .map(Json)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))
}

/// Add a mirror link. Its keys are not part of it: each broker reads them
/// from `CAMUS_MIRROR_<ALIAS>_ACCESS_KEY` and `_SECRET_KEY`. The link is
/// committed only after this broker reads the source's `CURRENT` and an
/// indexed snapshot's trailer and index with those keys.
async fn add_mirror_link(
    State(admin): State<Arc<Admin>>,
    Json(link): Json<camus_metadata::mirror::MirrorLink>,
) -> Result<StatusCode, (StatusCode, String)> {
    let what = format!("link {}", link.alias);
    if !camus_metadata::mirror::valid_alias(&link.alias) {
        return mirror_outcome(&admin, Command::AddMirrorLink { link }, &what).await;
    }
    source_snapshot(&link).await?;
    mirror_outcome(&admin, Command::AddMirrorLink { link }, &what).await
}

/// Open `link`'s source and its newest snapshot: 400 when this broker lacks
/// the keys, 502 when the source cannot be read.
async fn source_snapshot(
    link: &camus_metadata::mirror::MirrorLink,
) -> Result<mirror::SourceSnapshot, (StatusCode, String)> {
    let bucket = mirror::open_link(link).map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            format!("link {}: {err}", link.alias),
        )
    })?;
    mirror::SourceSnapshot::open(bucket)
        .await
        .map_err(|err| source_error(&link.alias, &err))
}

/// A 502 for a failed source read. The detail goes to the log; the response
/// gets only what [`camus_storage::public_reason`] allows, since a store
/// error can echo the remote server's response body.
fn source_error(alias: &str, err: &anyhow::Error) -> (StatusCode, String) {
    tracing::warn!(
        alias,
        error = format!("{err:#}"),
        "cannot read a mirror source"
    );
    (
        StatusCode::BAD_GATEWAY,
        format!(
            "link {alias}: cannot read the source: {}",
            camus_storage::public_reason(err)
        ),
    )
}

#[derive(Deserialize)]
struct MirrorPromote {
    topic: String,
    #[serde(default)]
    i_accept_data_loss: bool,
}

/// Make a mirror topic writable and stop copying it. Records the source
/// acked and had not sealed into a snapshot this cluster read are not
/// here, so it is refused without `i_accept_data_loss`.
async fn promote_mirror(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<MirrorPromote>,
) -> Result<StatusCode, (StatusCode, String)> {
    if !body.i_accept_data_loss {
        return Err((
            StatusCode::BAD_REQUEST,
            "records the source has not sealed are not here; pass i_accept_data_loss".into(),
        ));
    }
    let what = format!("mirror {}", body.topic);
    let response = metadata_apply(&admin, Command::PromoteMirror { topic: body.topic })
        .await
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
    match response.error_code {
        0 => Ok(StatusCode::OK),
        3 => Err((StatusCode::NOT_FOUND, format!("{what}: no such topic"))),
        camus_metadata::mirror::INVALID_REQUEST => Err((
            StatusCode::BAD_REQUEST,
            format!("{what}: not a mirror topic"),
        )),
        code => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{what}: error code {code}"),
        )),
    }
}

#[derive(Deserialize)]
struct MirrorCutBody {
    /// The cut, in Unix microseconds.
    cut: i64,
    #[serde(default)]
    i_accept_data_loss: bool,
    /// Cut even where a transaction may fall on both sides.
    #[serde(default)]
    split_transactions: bool,
}

/// Promote every mirror topic at one consistent cut (ADR 0018, phase 3):
/// each partition keeps the batches its source stamped at or below `cut`,
/// across every source. Refused unless every mirror is copied past the cut
/// and every batch that could be at or below it is stamped, and until
/// every metadata member applies cuts.
async fn cut_mirrors(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<MirrorCutBody>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if !body.i_accept_data_loss {
        return Err((
            StatusCode::BAD_REQUEST,
            "a cut drops what each mirror holds past it; pass i_accept_data_loss".into(),
        ));
    }
    let members: Vec<NodeId> = admin
        .node
        .raft
        .metrics()
        .borrow()
        .membership_config
        .membership()
        .nodes()
        .map(|(id, _)| *id)
        .collect();
    let has = |key: String| admin.node.read_local(&key).ok().flatten().is_some();
    // Read once: the plan and the command must agree on whether commit
    // stamps decide which transactions the cut keeps.
    let at_stamp = !members.is_empty()
        && members
            .iter()
            .all(|member| has(applies_span_stamps_key(*member)));
    let missing: Vec<NodeId> = members
        .into_iter()
        .filter(|member| !has(applies_cuts_key(*member)))
        .collect();
    if !missing.is_empty() {
        return Err((
            StatusCode::CONFLICT,
            format!("metadata members {missing:?} do not apply cuts yet; upgrade them first"),
        ));
    }
    let kafka = admin
        .kafka
        .get()
        .ok_or((StatusCode::SERVICE_UNAVAILABLE, "not serving yet".into()))?;
    let planned = mirror::plan_cut(
        &admin.node,
        kafka.bucket(),
        body.cut,
        body.split_transactions,
        at_stamp,
    )
    .await
    .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, format!("{err:#}")))?;
    let cuts = planned.map_err(|why| (StatusCode::CONFLICT, why))?;
    let report: Vec<serde_json::Value> = cuts
        .iter()
        .map(|cut| {
            serde_json::json!({
                "topic": cut.topic,
                "partition": cut.partition,
                "end": cut.end,
            })
        })
        .collect();
    // Every member applies cuts at a stamp: commits after it are aborted.
    let command = if at_stamp {
        Command::CutMirrorsAt {
            cuts,
            all: true,
            at: body.cut,
        }
    } else {
        Command::CutMirrors { cuts, all: true }
    };
    let response = metadata_apply(&admin, command)
        .await
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
    match response.error_code {
        0 => Ok(Json(
            serde_json::json!({ "cut": body.cut, "partitions": report }),
        )),
        code => Err((
            StatusCode::CONFLICT,
            format!("the cut changed under the plan (code {code}); try again"),
        )),
    }
}

#[derive(Deserialize)]
struct ForkQuery {
    topic: String,
}

/// For a promoted mirror, each partition's offset at promotion and the old
/// source's end, read through the link. A source that went past the
/// promotion has records at offsets this cluster assigned again: a fork
/// (issue 151). Reads only.
///
/// The source's end is from its newest snapshot, named in the response, so
/// records it acked and had not sealed into that snapshot are not counted:
/// `forked: false` means none yet. A partition the source has no row for is
/// unknown, `forked: null`.
async fn fork_check(
    State(admin): State<Arc<Admin>>,
    Query(query): Query<ForkQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let raw = admin
        .node
        .read_local(&camus_metadata::topic_storage_key(&query.topic))
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, format!("no topic {}", query.topic)))?;
    let topic = camus_metadata::parse_topic(&raw)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err))?;
    let Some(promoted) = topic.promoted else {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("{} was not promoted from a mirror", query.topic),
        ));
    };
    let alias = promoted.of.alias.clone();
    let raw = admin
        .node
        .read_local(&camus_metadata::mirror::link_key(&alias))
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("link {alias} is gone; add it again to check the source"),
            )
        })?;
    let link: camus_metadata::mirror::MirrorLink = serde_json::from_str(&raw)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;
    let source = source_snapshot(&link).await?;
    let mut partitions = Vec::new();
    let mut forked = false;
    let mut unknown = false;
    for (partition, at) in promoted.at.iter().enumerate() {
        let key = camus_metadata::partition_storage_key(&promoted.of.topic_id, partition as i32);
        let end = match source
            .row(&key)
            .await
            .map_err(|err| source_error(&alias, &err))?
        {
            Some(raw) => Some(
                camus_metadata::parse_partition(&raw)
                    .map_err(|err| (StatusCode::BAD_GATEWAY, err))?
                    .next_offset,
            ),
            None => None,
        };
        let past = end.map(|end| end > *at);
        forked |= past == Some(true);
        unknown |= past.is_none();
        partitions.push(serde_json::json!({
            "partition": partition,
            "promoted_at": at,
            "source_end": end,
            "forked": past,
        }));
    }
    Ok(Json(serde_json::json!({
        "topic": query.topic,
        "alias": alias,
        "source_snapshot": source.key(),
        "forked": forked,
        "unknown": unknown,
        "partitions": partitions,
    })))
}

#[derive(Deserialize)]
struct MirrorGroups {
    alias: String,
    groups: Vec<String>,
}

/// Set the consumer groups whose offsets the copier syncs from a link's
/// source. An empty list stops syncing.
async fn set_mirror_groups(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<MirrorGroups>,
) -> Result<StatusCode, (StatusCode, String)> {
    let alias = body.alias.clone();
    let command = Command::SetMirrorGroups {
        alias: body.alias,
        groups: body.groups,
    };
    let response = metadata_apply(&admin, command)
        .await
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
    match response.error_code {
        0 => Ok(StatusCode::OK),
        camus_metadata::mirror::INVALID_REQUEST => Err((
            StatusCode::BAD_REQUEST,
            format!(
                "link {alias}: the link must exist, with at most {} groups of 1-1024 bytes",
                camus_metadata::mirror::MAX_GROUPS
            ),
        )),
        code => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("link {alias}: error code {code}"),
        )),
    }
}

#[derive(Deserialize)]
struct MirrorReset {
    topic: String,
    partition: i32,
    #[serde(default)]
    i_accept_data_loss: bool,
}

/// Drop a stalled mirror partition's copy so the copier starts it again at
/// the source's log start. Refused without `i_accept_data_loss`.
async fn reset_mirror_partition(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<MirrorReset>,
) -> Result<StatusCode, (StatusCode, String)> {
    if !body.i_accept_data_loss {
        return Err((
            StatusCode::BAD_REQUEST,
            "a reset drops what the mirror holds; pass i_accept_data_loss".into(),
        ));
    }
    let what = format!("mirror {} partition {}", body.topic, body.partition);
    let command = Command::ResetMirrorPartition {
        topic: body.topic,
        partition: body.partition,
    };
    let response = metadata_apply(&admin, command)
        .await
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
    match response.error_code {
        0 => Ok(StatusCode::OK),
        3 => Err((
            StatusCode::NOT_FOUND,
            format!("{what}: no such topic or partition"),
        )),
        camus_metadata::mirror::INVALID_REQUEST => Err((
            StatusCode::BAD_REQUEST,
            format!("{what}: not a mirror topic"),
        )),
        code => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{what}: error code {code}"),
        )),
    }
}

#[derive(Deserialize)]
struct MirrorCreate {
    alias: String,
    topic: String,
}

/// Create a mirror of the source topic `topic` under the same name. The
/// partition count and the source topic id come from the source's newest
/// snapshot.
async fn create_mirror_topic(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<MirrorCreate>,
) -> Result<StatusCode, (StatusCode, String)> {
    let raw = admin
        .node
        .read_local(&camus_metadata::mirror::link_key(&body.alias))
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?
        .ok_or_else(|| (StatusCode::NOT_FOUND, format!("no link {}", body.alias)))?;
    let link: camus_metadata::mirror::MirrorLink = serde_json::from_str(&raw)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;
    let source = source_snapshot(&link).await?;
    let topic = source
        .topic(&body.topic)
        .await
        .map_err(|err| source_error(&body.alias, &err))?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("{} has no topic {}", body.alias, body.topic),
            )
        })?;
    let command = Command::CreateMirrorTopic {
        name: body.topic.clone(),
        id: uuid::Uuid::new_v4().to_string(),
        partitions: topic.partitions,
        of: camus_metadata::mirror::MirrorOf {
            alias: body.alias,
            topic_id: topic.id,
        },
    };
    mirror_outcome(&admin, command, &format!("mirror {}", body.topic)).await
}

/// Remove a mirror link that no mirror topic names.
async fn remove_mirror_link(
    State(admin): State<Arc<Admin>>,
    axum::extract::Path(alias): axum::extract::Path<String>,
) -> Result<StatusCode, (StatusCode, String)> {
    let what = format!("link {alias}");
    mirror_outcome(&admin, Command::RemoveMirrorLink { alias }, &what).await
}

/// Commit a mirror command and map its code: 400 for a malformed request,
/// 409 for a conflict or a link in use.
async fn mirror_outcome(
    admin: &Admin,
    command: Command,
    what: &str,
) -> Result<StatusCode, (StatusCode, String)> {
    let response = metadata_apply(admin, command)
        .await
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
    match response.error_code {
        0 => Ok(StatusCode::OK),
        camus_metadata::mirror::INVALID_REQUEST => Err((
            StatusCode::BAD_REQUEST,
            format!("{what}: alias must be 1-32 of [a-z0-9-], endpoint and bucket set, and a mirror needs its link"),
        )),
        camus_metadata::mirror::POLICY_VIOLATION => Err((
            StatusCode::CONFLICT,
            format!("{what}: the alias names another bucket, or a mirror topic still uses it"),
        )),
        36 => Err((StatusCode::CONFLICT, format!("{what}: the topic exists"))),
        code => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{what}: error code {code}"),
        )),
    }
}

async fn write(
    State(node): State<Arc<MetadataNode>>,
    Json(body): Json<Put>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let response = node
        .write(body.key, body.value)
        .await
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
    Ok(Json(serde_json::json!({ "previous": response.value })))
}

#[derive(Deserialize)]
struct PublishBody {
    parts: Vec<PublishPart>,
    #[serde(default)]
    producers: Vec<ProducerNote>,
    /// Transaction spans stored in the same commit as the extents.
    #[serde(default)]
    notes: Vec<Command>,
}

/// Commit a metadata command for a broker that does not lead the group.
async fn apply_command(
    State(node): State<Arc<MetadataNode>>,
    Json(command): Json<Command>,
) -> Result<Json<camus_metadata::Response>, (StatusCode, String)> {
    node.apply(command)
        .await
        .map(Json)
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))
}

/// Commit extents on behalf of a WAL shard leader that does not lead metadata.
async fn publish(
    State(node): State<Arc<MetadataNode>>,
    Json(body): Json<PublishBody>,
) -> Result<Json<camus_metadata::Response>, (StatusCode, String)> {
    node.publish_with(body.parts, body.producers, body.notes)
        .await
        .map(Json)
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))
}

async fn read(
    State(node): State<Arc<MetadataNode>>,
    Query(query): Query<ReadQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let value = node
        .read_local(&query.key)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;
    Ok(Json(serde_json::json!({ "value": value })))
}

/// Every locally applied key under `prefix`, as `[[key, value], ...]`.
async fn scan(
    State(node): State<Arc<MetadataNode>>,
    Query(query): Query<ScanQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let rows = node
        .scan_local(&query.prefix)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;
    Ok(Json(serde_json::json!(rows)))
}

/// Decode a postcard Raft RPC body, or answer 400.
fn rpc_body<T: serde::de::DeserializeOwned>(
    body: &axum::body::Bytes,
) -> Result<T, axum::response::Response> {
    camus_raft::codec::decode(body).map_err(|err| {
        axum::response::IntoResponse::into_response((StatusCode::BAD_REQUEST, err.to_string()))
    })
}

/// Encode a Raft RPC result as postcard.
fn rpc_reply<T: serde::Serialize>(value: &T) -> axum::response::Response {
    match camus_raft::codec::encode(value) {
        Ok(bytes) => axum::response::IntoResponse::into_response((
            [(
                axum::http::header::CONTENT_TYPE,
                camus_raft::codec::CONTENT_TYPE,
            )],
            bytes,
        )),
        Err(err) => axum::response::IntoResponse::into_response((
            StatusCode::INTERNAL_SERVER_ERROR,
            err.to_string(),
        )),
    }
}

fn raft_http_blocked() -> bool {
    matches!(
        std::env::var("CAMUS_BLOCK_RAFT_HTTP").as_deref(),
        Ok("1") | Ok("on") | Ok("true")
    )
}

async fn vote(
    State(node): State<Arc<MetadataNode>>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    if raft_http_blocked() {
        return axum::response::IntoResponse::into_response((
            StatusCode::SERVICE_UNAVAILABLE,
            "raft http blocked",
        ));
    }
    let req: VoteRequest<NodeId> = match rpc_body(&body) {
        Ok(req) => req,
        Err(reply) => return reply,
    };
    rpc_reply(&node.raft.vote(req).await)
}

async fn append(
    State(node): State<Arc<MetadataNode>>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    let req: AppendEntriesRequest<camus_metadata::TypeConfig> = match rpc_body(&body) {
        Ok(req) => req,
        Err(reply) => return reply,
    };
    if raft_http_blocked() && req.entries.is_empty() {
        return axum::response::IntoResponse::into_response((
            StatusCode::SERVICE_UNAVAILABLE,
            "raft http blocked",
        ));
    }
    rpc_reply(&node.raft.append_entries(req).await)
}

async fn snapshot(
    State(node): State<Arc<MetadataNode>>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    let req: InstallSnapshotRequest<camus_metadata::TypeConfig> = match rpc_body(&body) {
        Ok(req) => req,
        Err(reply) => return reply,
    };
    rpc_reply(&node.raft.install_snapshot(req).await)
}

/// Shard `id`, or a 404 when this broker does not have it open.
fn open_shard(wal: &WalSlot, id: u32) -> Result<Arc<Shard>, axum::response::Response> {
    use axum::response::IntoResponse;
    wal.shard(id)
        .ok_or_else(|| (StatusCode::NOT_FOUND, format!("no wal shard {id}")).into_response())
}

async fn vote_on(wal: &WalSlot, id: u32, body: &axum::body::Bytes) -> axum::response::Response {
    if raft_http_blocked() {
        return axum::response::IntoResponse::into_response((
            StatusCode::SERVICE_UNAVAILABLE,
            "raft http blocked",
        ));
    }
    let shard = match open_shard(wal, id) {
        Ok(shard) => shard,
        Err(reply) => return reply,
    };
    let req: VoteRequest<NodeId> = match rpc_body(body) {
        Ok(req) => req,
        Err(reply) => return reply,
    };
    if !accepts_from(&shard, req.vote.leader_id().voted_for()) {
        return outsider();
    }
    rpc_reply(&shard.raft.vote(req).await)
}

async fn append_on(wal: &WalSlot, id: u32, body: &axum::body::Bytes) -> axum::response::Response {
    let shard = match open_shard(wal, id) {
        Ok(shard) => shard,
        Err(reply) => return reply,
    };
    let req: AppendEntriesRequest<camus_wal::TypeConfig> = match rpc_body(body) {
        Ok(req) => req,
        Err(reply) => return reply,
    };
    if !accepts_from(&shard, req.vote.leader_id().voted_for()) {
        return outsider();
    }
    if raft_http_blocked() && req.entries.is_empty() {
        return axum::response::IntoResponse::into_response((
            StatusCode::SERVICE_UNAVAILABLE,
            "raft http blocked",
        ));
    }
    let carries = !req.entries.is_empty();
    let started = std::time::Instant::now();
    let result = shard.raft.append_entries(req).await;
    if carries {
        camus_wal::RPC_TIMES.handled(started.elapsed());
    }
    rpc_reply(&result)
}

/// A shard that already has members ignores Raft RPC from anyone else.
/// `truncate-to-sealed` leaves the removed brokers running the old shard at
/// a higher term. Feeding that into the new leader steps it down and can
/// panic the Raft core, which `add-wal-voter` then reports as 502.
/// A shard with no members yet is waiting to be added and still accepts them.
fn accepts_from(shard: &Shard, from: Option<NodeId>) -> bool {
    let metrics_ref = shard.raft.metrics();
    let metrics = metrics_ref.borrow();
    let membership = metrics.membership_config.membership();
    let no_voters = membership.voter_ids().next().is_none();
    let no_learners = membership.learner_ids().next().is_none();
    let open = no_voters && no_learners;
    if open {
        return true;
    }
    from.is_some_and(|id| membership.get_node(&id).is_some())
}

fn outsider() -> axum::response::Response {
    axum::response::IntoResponse::into_response((
        StatusCode::CONFLICT,
        "not a member of this shard",
    ))
}

async fn snapshot_on(wal: &WalSlot, id: u32, body: &axum::body::Bytes) -> axum::response::Response {
    let shard = match open_shard(wal, id) {
        Ok(shard) => shard,
        Err(reply) => return reply,
    };
    let req: InstallSnapshotRequest<camus_wal::TypeConfig> = match rpc_body(body) {
        Ok(req) => req,
        Err(reply) => return reply,
    };
    if !accepts_from(&shard, req.vote.leader_id().voted_for()) {
        return outsider();
    }
    rpc_reply(&shard.raft.install_snapshot(req).await)
}

/// Shard 0's routes from before shards had ids. They stay so brokers of
/// both versions can replicate during a rolling upgrade (ADR 0014).
async fn wal_vote(
    State(wal): State<Arc<WalSlot>>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    vote_on(&wal, 0, &body).await
}

async fn wal_append(
    State(wal): State<Arc<WalSlot>>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    append_on(&wal, 0, &body).await
}

async fn wal_snapshot(
    State(wal): State<Arc<WalSlot>>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    snapshot_on(&wal, 0, &body).await
}

async fn shard_vote(
    State(wal): State<Arc<WalSlot>>,
    axum::extract::Path(id): axum::extract::Path<u32>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    vote_on(&wal, id, &body).await
}

async fn shard_append(
    State(wal): State<Arc<WalSlot>>,
    axum::extract::Path(id): axum::extract::Path<u32>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    append_on(&wal, id, &body).await
}

async fn shard_snapshot(
    State(wal): State<Arc<WalSlot>>,
    axum::extract::Path(id): axum::extract::Path<u32>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    snapshot_on(&wal, id, &body).await
}

async fn start_kafka(
    node: Arc<MetadataNode>,
    wal: Arc<WalSlot>,
    node_id: NodeId,
    kafka_addr: &str,
    args: &Args,
    settings: &settings::Settings,
) -> anyhow::Result<Arc<kafka::Kafka>> {
    let tls = match (&args.tls_cert, &args.tls_key) {
        (Some(cert), Some(key)) => Some(load_tls(cert, key, args.tls_client_ca.as_deref())?),
        (None, None) => None,
        _ => anyhow::bail!("--tls-cert and --tls-key are set together"),
    };
    let dev_plaintext = settings.is_true("dev.plaintext");
    if tls.is_none() && !dev_plaintext {
        anyhow::bail!("Kafka listener requires --dev-plaintext or a TLS certificate");
    }
    let bind: SocketAddr = kafka_addr.parse()?;
    if tls.is_none() && !bind.ip().is_loopback() && !settings.is_true("allow.non.loopback") {
        anyhow::bail!("non-loopback PLAINTEXT requires --allow-non-loopback");
    }
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let bound = listener.local_addr()?;
    std::fs::write(args.data_dir.join("kafka-addr"), bound.to_string())?;
    let advertised = settings.get("advertised.listeners");
    let (host, port) = if advertised.is_empty() {
        advertised_kafka(bind, bound.port())
    } else {
        let (host, port) = advertised
            .rsplit_once(':')
            .ok_or_else(|| anyhow::anyhow!("advertised.listeners must be host:port"))?;
        (unbracket(host).to_string(), port.parse()?)
    };
    let loopback = host
        .parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback());
    if loopback && !bind.ip().is_loopback() {
        tracing::warn!(
            "Kafka listener on {bind} advertises {host}:{port}, which only reaches clients on this host; set --advertised-addr or CAMUS_ADVERTISED_HOST"
        );
    }
    // The MinIO fallbacks are for development. A broker serving TLS must be
    // told where its log lives instead of silently using a local stand-in.
    if !dev_plaintext {
        let names = ["s3.endpoint", "s3.bucket", "s3.access_key", "s3.secret_key"];
        let missing: Vec<&str> = names
            .into_iter()
            .filter(|key| {
                settings.source_of(key) == settings::Source::Default || settings.get(key).is_empty()
            })
            .map(|key| settings.env_name(key))
            .collect();
        if !missing.is_empty() {
            anyhow::bail!(
                "object storage is not configured; set {} (the MinIO defaults apply only with --dev-plaintext)",
                missing.join(", ")
            );
        }
    }
    let bucket = open_bucket(settings)?;
    let user = settings.get("sasl.username").to_string();
    let password = settings.get("sasl.password").to_string();
    // TLS alone means SASL_SSL. With a client CA it is Kafka's SSL listener,
    // where the certificate is the identity.
    let require_sasl =
        settings.is_true("require.sasl") || (tls.is_some() && args.tls_client_ca.is_none());
    if require_sasl && (user.is_empty() || password.is_empty()) {
        anyhow::bail!("SASL requires CAMUS_SASL_USER and CAMUS_SASL_PASSWORD");
    }
    let kafka = kafka::Kafka::new(
        node,
        bucket,
        i32::try_from(node_id)?,
        host,
        port,
        require_sasl,
        user,
        password,
        tls,
        wal,
        settings,
    );
    let kafka = Arc::new(
        match open_disk_cache(&args.data_dir.join("read-cache"), settings) {
            Some(cache) => kafka.with_disk_cache(cache),
            None => kafka,
        },
    );
    info!(%bound, sasl = require_sasl, "kafka listener");
    tokio::spawn(Arc::clone(&kafka).run(listener));
    Ok(kafka)
}

fn open_bucket(settings: &settings::Settings) -> anyhow::Result<Bucket> {
    Bucket::connect(&BucketConfig {
        endpoint: settings.get("s3.endpoint").to_string(),
        bucket: settings.get("s3.bucket").to_string(),
        region: settings.get("s3.region").to_string(),
        access_key: settings.get("s3.access_key").to_string(),
        secret_key: settings.get("s3.secret_key").to_string(),
        prefix: settings.get("s3.prefix").to_string(),
        virtual_hosted: settings.is_true("s3.virtual_host"),
    })
}

async fn restore_cluster(
    State(admin): State<Arc<Admin>>,
    Json(body): Json<Truncate>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if !body.i_accept_data_loss {
        return Err((
            StatusCode::BAD_REQUEST,
            "restore-cluster drops the unsealed WAL and metadata newer than the snapshot. \
             Pass i_accept_data_loss."
                .into(),
        ));
    }
    let bucket = open_bucket(&admin.settings)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;
    match recover::restore(&admin.node, &bucket).await {
        Ok(body) => Ok(Json(body)),
        Err(err) => {
            let text = err.to_string();
            let status = if text.contains("does not lead") || text.contains("already has topics") {
                StatusCode::CONFLICT
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            Err((status, text))
        }
    }
}

/// Rebuild the newest snapshot and the object footers in a scratch
/// directory and report what `restore-cluster` would serve. Any broker can
/// answer; it reads the bucket and changes nothing in the cluster.
async fn verify_snapshot(
    State(admin): State<Arc<Admin>>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let Ok(_held) = admin.verifying.try_lock() else {
        return Err((
            StatusCode::CONFLICT,
            "a snapshot check is already running on this broker".into(),
        ));
    };
    let bucket = open_bucket(&admin.settings)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis())
        .unwrap_or_default();
    let scratch =
        std::env::temp_dir().join(format!("camus-verify-snapshot-{}-{stamp}", admin.node_id));
    recover::verify(&bucket, &scratch)
        .await
        .map(Json)
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))
}

/// `allow.everyone.if.no.acl.found` follows the listener when nobody set it:
/// open on dev PLAINTEXT, closed once SASL or TLS is on.
fn apply_listener_defaults(settings: &mut settings::Settings, args: &Args) {
    if !settings.get("allow.everyone.if.no.acl.found").is_empty() {
        return;
    }
    let tls = args.tls_cert.is_some() && args.tls_key.is_some();
    let require_sasl = settings.is_true("require.sasl") || (tls && args.tls_client_ca.is_none());
    let open = !require_sasl && !tls;
    settings.set(
        "allow.everyone.if.no.acl.found",
        if open { "true" } else { "false" },
        settings::Source::Default,
    );
}

/// Flags that were passed. A bool flag that stayed at its default does not
/// override the file.
fn flag_overrides(args: &Args) -> BTreeMap<String, String> {
    let mut flags = BTreeMap::new();
    flags.insert("node.id".to_string(), args.node_id.to_string());
    flags.insert("http.addr".to_string(), args.http_addr.clone());
    flags.insert("data.dir".to_string(), args.data_dir.display().to_string());
    if let Some(dir) = &args.wal_dir {
        flags.insert("wal.dir".to_string(), dir.display().to_string());
    }
    if let Some(addr) = &args.kafka_addr {
        flags.insert("kafka.addr".to_string(), addr.clone());
    }
    if let Some(addr) = &args.advertised_addr {
        flags.insert("advertised.listeners".to_string(), addr.clone());
    }
    if args.dev_plaintext {
        flags.insert("dev.plaintext".to_string(), "true".to_string());
    }
    if args.allow_non_loopback {
        flags.insert("allow.non.loopback".to_string(), "true".to_string());
    }
    if args.require_sasl {
        flags.insert("require.sasl".to_string(), "true".to_string());
    }
    flags
}

#[derive(Deserialize)]
struct ConfigQuery {
    topic: Option<String>,
}

/// Effective broker settings, or one topic's stored config next to what is enforced.
async fn admin_config(
    State(admin): State<Arc<Admin>>,
    Query(query): Query<ConfigQuery>,
) -> Result<String, (StatusCode, String)> {
    match query.topic {
        Some(name) => topic_config(&admin, &name),
        None => Ok(format!("{}\n", admin.settings.report_lines().join("\n"))),
    }
}

fn topic_config(admin: &Admin, name: &str) -> Result<String, (StatusCode, String)> {
    let raw = admin
        .node
        .read_local(&camus_metadata::topic_storage_key(name))
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
    let Some(raw) = raw else {
        return Err((StatusCode::NOT_FOUND, format!("unknown topic {name}")));
    };
    let topic = camus_metadata::parse_topic(&raw)
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err))?;
    let mut lines = Vec::new();
    for spec in camus_metadata::config::SPECS {
        let stored = topic.overrides.get(spec.name).cloned().unwrap_or_else(|| {
            if spec.name == "durability.mode" {
                topic.durability.clone()
            } else {
                spec.default.to_string()
            }
        });
        let line = match spec.effect {
            camus_metadata::config::Effect::Applied => format!("{}={stored} enforced", spec.name),
            camus_metadata::config::Effect::Accepted => {
                let why = spec.note().unwrap_or("stored only");
                format!("{}={stored} {why}", spec.name)
            }
        };
        lines.push(line);
    }
    Ok(format!("{}\n", lines.join("\n")))
}

/// Host and port clients should dial. `CAMUS_ADVERTISED_HOST` wins. On
/// Railway, the public TCP proxy is used when that pair is unset, and the
/// private domain on the bound port when there is no proxy either.
fn advertised_kafka(bind: SocketAddr, bound_port: u16) -> (String, i32) {
    let env = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
    let port = env("CAMUS_ADVERTISED_PORT");
    let (host, port) =
        match env("CAMUS_ADVERTISED_HOST").or_else(|| env("RAILWAY_TCP_PROXY_DOMAIN")) {
            Some(host) => (Some(host), port.or_else(|| env("RAILWAY_TCP_PROXY_PORT"))),
            None => (env("RAILWAY_PRIVATE_DOMAIN"), port),
        };
    advertised_endpoint(bind, bound_port, host.as_deref(), port.as_deref())
}

/// `[::1]` as `::1`. Kafka's Metadata carries the host and port apart, so
/// an IPv6 host is sent without brackets, as Kafka sends it.
fn unbracket(host: &str) -> &str {
    let host = host.trim();
    host.strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host)
}

fn advertised_endpoint(
    bind: SocketAddr,
    bound_port: u16,
    host: Option<&str>,
    port: Option<&str>,
) -> (String, i32) {
    let host = host.map(unbracket).filter(|value| !value.is_empty());
    let port = port
        .and_then(|value| value.trim().parse().ok())
        .filter(|port: &i32| *port > 0);
    if let Some(host) = host {
        return (host.to_string(), port.unwrap_or(i32::from(bound_port)));
    }
    let host = if bind.ip().is_unspecified() {
        "127.0.0.1".to_string()
    } else {
        bind.ip().to_string()
    };
    (host, i32::from(bound_port))
}

fn load_tls(
    cert_path: &std::path::Path,
    key_path: &std::path::Path,
    client_ca: Option<&std::path::Path>,
) -> anyhow::Result<tokio_rustls::TlsAcceptor> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cert_file = std::fs::File::open(cert_path)?;
    let mut cert_reader = std::io::BufReader::new(cert_file);
    let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader).collect::<Result<_, _>>()?;
    let key_file = std::fs::File::open(key_path)?;
    let mut key_reader = std::io::BufReader::new(key_file);
    let key = rustls_pemfile::private_key(&mut key_reader)?
        .ok_or_else(|| anyhow::anyhow!("no private key in {key_path:?}"))?;
    let builder = rustls::ServerConfig::builder();
    let config = match client_ca {
        None => builder.with_no_client_auth().with_single_cert(certs, key)?,
        Some(path) => {
            let mut roots = rustls::RootCertStore::empty();
            let mut reader = std::io::BufReader::new(std::fs::File::open(path)?);
            for cert in rustls_pemfile::certs(&mut reader) {
                roots.add(cert?)?;
            }
            anyhow::ensure!(!roots.is_empty(), "no CA certificate in {path:?}");
            let verifier =
                rustls::server::WebPkiClientVerifier::builder(std::sync::Arc::new(roots))
                    .build()?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)?
        }
    };
    Ok(tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config)))
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::{advertised_endpoint, shard_count_for, unbracket};

    #[test]
    fn shard_count_follows_cores_and_shares_them_across_voters() {
        assert_eq!(shard_count_for(3, 8), 9);
        assert_eq!(shard_count_for(3, 1), 3);
        assert_eq!(shard_count_for(1, 10), 8);
        assert_eq!(shard_count_for(3, 100), 24);
    }

    #[test]
    fn unspecified_bind_advertises_loopback() {
        let bind: SocketAddr = "0.0.0.0:9092".parse().unwrap();
        assert_eq!(
            advertised_endpoint(bind, 9092, None, None),
            ("127.0.0.1".into(), 9092)
        );
    }

    #[test]
    fn ipv6_binds_advertise_their_address_without_brackets() -> anyhow::Result<()> {
        let bind: SocketAddr = "[::]:9092".parse()?;
        assert_eq!(
            advertised_endpoint(bind, 9092, None, None),
            ("127.0.0.1".into(), 9092)
        );
        let bind: SocketAddr = "[fd12::7]:9092".parse()?;
        assert_eq!(
            advertised_endpoint(bind, 9092, None, None),
            ("fd12::7".into(), 9092)
        );
        assert_eq!(
            advertised_endpoint(bind, 9092, Some("[fd12::8]"), None),
            ("fd12::8".into(), 9092)
        );
        Ok(())
    }

    #[test]
    fn unbracket_strips_only_a_matched_pair() {
        assert_eq!(unbracket("[::1]"), "::1");
        assert_eq!(
            unbracket(" camus.railway.internal "),
            "camus.railway.internal"
        );
        assert_eq!(unbracket("[::1"), "[::1");
    }

    #[test]
    fn railway_proxy_replaces_the_bind_address() {
        let bind: SocketAddr = "0.0.0.0:9092".parse().unwrap();
        assert_eq!(
            advertised_endpoint(bind, 9092, Some("roundhouse.proxy.rlwy.net"), Some("15140")),
            ("roundhouse.proxy.rlwy.net".into(), 15140)
        );
    }
}
