//! Running a whole server: storage, the Raft log and node, and the client
//! listeners, from start to a clean stop.
//!
//! The `roodb` program runs this in the foreground, and on Windows also
//! under the service control manager. Both pass a stop request and a sink
//! for the server's lifecycle: the foreground logs it, the service reports
//! it to the service control manager.

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::catalog::Catalog;
use crate::io::{IoBackend, IoEngine};
use crate::raft::{Durability, LogStore, LogStoreConfig, RaftNode};
use crate::server::listener::RooDbServer;
use crate::storage::schema_version::{check_schema_version, SchemaVersionStatus};
use crate::storage::{LsmConfig, LsmEngine, StorageEngine};
use crate::tls::{RaftTlsConfig, TlsConfig};

/// Everything a server needs to start, as the operator configured it.
#[derive(Debug, Clone, PartialEq)]
pub struct ServerSettings {
    /// Address to listen on (client, TDS and Raft ports).
    pub bind: IpAddr,
    pub port: u16,
    /// Also accept TDS (SQL Server protocol) clients on this port.
    pub tds_port: Option<u16>,
    pub data_dir: PathBuf,
    pub io_backend: IoBackend,
    pub durability: Durability,
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub raft_ca_cert_path: PathBuf,
    /// Raft addresses of members of the cluster to join, for a node that
    /// starts with an empty data directory.
    pub join: Vec<String>,
    /// Port for traffic between nodes (default: port + 1000).
    pub raft_port: Option<u16>,
    /// Host name or address at which other nodes reach this one (default:
    /// the bind address).
    pub advertise_host: Option<String>,
    /// MiB of log that may accumulate before memory is written to tables.
    pub log_budget_mb: u64,
    /// Size in MiB of the files the log is kept in.
    pub log_segment_mb: u64,
    /// Maximum encoded size in MiB accepted for a single transaction.
    pub max_tx_mb: u64,
    /// Threads that serve client connections; 0 means one per core.
    pub connection_threads: usize,
    /// Async runtime worker threads; 0 means one per core.
    pub worker_threads: usize,
    /// Unified LSM memory budget in MiB (block cache + memtables).
    pub cache_mb: usize,
    /// Directory `LOAD DATA INFILE` is restricted to (`None` = disabled,
    /// `Some("")` = unrestricted, `Some(dir)` = confined to `dir`).
    pub secure_file_priv: Option<String>,
    /// Rows processed per online DDL backfill batch.
    pub ddl_backfill_batch_size: usize,
    /// Refuse to start if the data directory uses an older on-disk format
    /// instead of migrating it automatically.
    pub no_migrate: bool,
    /// Make `SYSDATE()` behave identically to `NOW()`.
    pub sysdate_is_now: bool,
}

/// Where a running server has got to. Reported in this order, each once;
/// a server that fails reports no further state, and `run` returns the
/// error instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lifecycle {
    /// Opening storage, replaying the log, joining or forming the cluster.
    Starting,
    /// Every listener is bound and the node is part of its cluster:
    /// clients are being accepted.
    Ready,
    /// Asked to stop: no longer accepting; Raft and storage are closing.
    Stopping,
    /// Storage is closed; nothing more will be written.
    Stopped,
}

/// What kind of failure stopped a server. Each has its own exit code, so
/// that an operator (or the service control manager's event log) can tell
/// them apart without reading the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunErrorKind {
    /// The settings are wrong or inconsistent.
    Config,
    /// The data directory holds no database: `roodb_init` has not run.
    NotInitialized,
    /// A certificate or key could not be loaded.
    Tls,
    /// The data directory or the log could not be opened, read or closed.
    Storage,
    /// A port could not be bound.
    Network,
    /// The node could not form, join or rejoin its cluster.
    Cluster,
}

impl RunErrorKind {
    /// The process exit code (and Windows service-specific exit code) for
    /// this kind of failure. 1 stays the code for anything else.
    pub fn exit_code(self) -> u8 {
        match self {
            RunErrorKind::Config => 2,
            RunErrorKind::NotInitialized => 3,
            RunErrorKind::Tls => 4,
            RunErrorKind::Storage => 5,
            RunErrorKind::Network => 6,
            RunErrorKind::Cluster => 7,
        }
    }
}

/// Why a server could not start, or did not stop cleanly.
#[derive(Debug)]
pub struct RunError {
    pub kind: RunErrorKind,
    pub message: String,
}

impl RunError {
    pub fn new(kind: RunErrorKind, message: impl Into<String>) -> Self {
        RunError {
            kind,
            message: message.into(),
        }
    }
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RunError {}

/// An adapter for `map_err`: the error, described, as a `RunError` of
/// `kind`, its message prefixed with `what` failed.
fn fail<E: fmt::Display>(kind: RunErrorKind, what: &'static str) -> impl FnOnce(E) -> RunError {
    move |e| RunError::new(kind, format!("{what}: {e}"))
}

/// The file in the data directory that holds this node's ID.
const NODE_ID_FILE: &str = "NODE_ID";

/// The node ID recorded in the data directory, if there is one.
fn stored_node_id(data_dir: &Path) -> Result<Option<u64>, RunError> {
    match std::fs::read_to_string(data_dir.join(NODE_ID_FILE)) {
        Ok(text) => Ok(Some(text.trim().parse().map_err(|_| {
            RunError::new(
                RunErrorKind::Storage,
                format!("{NODE_ID_FILE} in the data directory does not hold a node ID"),
            )
        })?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(RunError::new(
            RunErrorKind::Storage,
            format!("cannot read {NODE_ID_FILE}: {e}"),
        )),
    }
}

/// Record this node's ID in the data directory, durably: a node must never
/// come back under another identity.
fn store_node_id(data_dir: &Path, id: u64) -> Result<(), RunError> {
    use std::io::Write;
    let write = || -> std::io::Result<()> {
        let path = data_dir.join(NODE_ID_FILE);
        let temporary = data_dir.join(format!("{NODE_ID_FILE}.tmp"));
        let mut file = std::fs::File::create(&temporary)?;
        writeln!(file, "{id}")?;
        file.sync_all()?;
        std::fs::rename(&temporary, &path)?;
        // Not every platform can open a directory (Windows cannot, this
        // way); where it cannot, a rename is as durable as it gets.
        match std::fs::File::open(data_dir) {
            Ok(dir) => dir.sync_all(),
            Err(_) => Ok(()),
        }
    };
    write().map_err(fail(RunErrorKind::Storage, "cannot record the node ID"))
}

/// Check the settings for contradictions, and work out the Raft port.
fn raft_port(settings: &ServerSettings) -> Result<u16, RunError> {
    let config = |message: String| RunError::new(RunErrorKind::Config, message);
    let port = settings.port;
    let raft_port = match settings.raft_port {
        Some(raft_port) => raft_port,
        None => port.checked_add(1000).ok_or_else(|| {
            config("the port is too high: the Raft port is port + 1000".to_string())
        })?,
    };
    if raft_port == port {
        return Err(config(format!(
            "the Raft port must differ from the client port ({port})"
        )));
    }
    if let Some(tds_port) = settings.tds_port {
        if tds_port == port || tds_port == raft_port {
            return Err(config(format!(
                "the TDS port {tds_port} collides with the client port {port} or the Raft port {raft_port}"
            )));
        }
    }
    Ok(raft_port)
}

/// Build the server's multi-threaded Tokio runtime. `worker_threads == 0`
/// uses Tokio's default (one worker thread per CPU core).
pub fn build_runtime(worker_threads: usize) -> std::io::Result<tokio::runtime::Runtime> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if worker_threads > 0 {
        builder.worker_threads(worker_threads);
    }
    builder.build()
}

/// Run a server until `stop` completes (or the node is removed from its
/// cluster), then stop it cleanly: stop accepting, close the connections,
/// shut Raft down, and flush and close storage.
///
/// `status` is told each `Lifecycle` state as it is reached; it is called
/// on the task running the server, so it must not block for long. A start
/// that fails part way undoes what it did (Raft is shut down, storage
/// closed) before the error is returned.
pub async fn run(
    settings: ServerSettings,
    stop: impl std::future::Future<Output = ()>,
    mut status: impl FnMut(Lifecycle),
) -> Result<(), RunError> {
    status(Lifecycle::Starting);
    tracing::info!(port = settings.port, data_dir = ?settings.data_dir, "Starting RooDB");
    let raft_port = raft_port(&settings)?;

    // Client connections: TLS without client certificates. Raft: mutual TLS.
    let tls_error = |what: String| {
        move |e: crate::tls::TlsError| {
            RunError::new(
                RunErrorKind::Tls,
                format!("{what}: {e} (roodb_init --generate-tls makes a set)"),
            )
        }
    };
    let tls = TlsConfig::from_files(&settings.cert_path, &settings.key_path)
        .await
        .map_err(tls_error(format!(
            "cannot load the server certificate {} or key {}",
            settings.cert_path.display(),
            settings.key_path.display()
        )))?;
    let raft_tls = RaftTlsConfig::from_files_with_ca(
        &settings.cert_path,
        &settings.key_path,
        &settings.raft_ca_cert_path,
    )
    .await
    .map_err(tls_error(format!(
        "cannot load the CA certificate {}",
        settings.raft_ca_cert_path.display()
    )))?;

    let io = IoEngine::new(settings.io_backend)
        .map_err(fail(RunErrorKind::Storage, "cannot start the I/O engine"))?;
    tracing::info!(backend = %io.backend(), "I/O engine started");
    let storage_config = LsmConfig {
        dir: settings.data_dir.clone(),
        total_cache_bytes: settings.cache_mb.max(8).saturating_mul(1024 * 1024),
        migrate: !settings.no_migrate,
        ..Default::default()
    };
    let storage: Arc<dyn StorageEngine> = Arc::new(
        LsmEngine::open(io.clone(), storage_config)
            .await
            .map_err(fail(
                RunErrorKind::Storage,
                "cannot open the data directory",
            ))?,
    );

    let opened = Opened {
        raft_port,
        io,
        storage: storage.clone(),
        tls,
        raft_tls,
    };
    let ran = run_node(&settings, opened, stop, &mut status).await;

    // Nothing from here on is needed for correctness - a killed server
    // recovers from its log - but closing in order writes memory out to
    // tables, so the next start has next to nothing to replay.
    let closed = storage
        .close()
        .await
        .map_err(fail(RunErrorKind::Storage, "cannot close storage cleanly"));
    ran?;
    closed?;
    tracing::info!("Shutdown complete");
    status(Lifecycle::Stopped);
    Ok(())
}

/// What `run` has loaded and opened before the Raft node starts.
struct Opened {
    raft_port: u16,
    io: IoEngine,
    storage: Arc<dyn StorageEngine>,
    tls: TlsConfig,
    raft_tls: RaftTlsConfig,
}

/// The parts a node serves clients with, once Raft runs.
struct Node {
    id: u64,
    raft: Arc<RaftNode>,
    storage: Arc<dyn StorageEngine>,
    catalog: Arc<RwLock<Catalog>>,
}

/// Start the Raft node on open storage, serve clients until asked to stop,
/// and shut the node down again, whether serving began or not.
async fn run_node(
    settings: &ServerSettings,
    opened: Opened,
    stop: impl std::future::Future<Output = ()>,
    status: &mut impl FnMut(Lifecycle),
) -> Result<(), RunError> {
    let Opened {
        raft_port,
        io,
        storage,
        tls,
        raft_tls,
    } = opened;
    let data_dir = &settings.data_dir;
    let bind = settings.bind;

    // Who this node is. The first node of a cluster is initialised by
    // roodb_init and is node 1. Any other starts with nothing, asks the
    // cluster named by `join` to admit it, and is told its ID. Either way
    // the ID is recorded, and a restart goes by the record.
    let advertised_raft_addr = format!(
        "{}:{raft_port}",
        settings
            .advertise_host
            .clone()
            .unwrap_or_else(|| bind.to_string())
    );
    let initialized = match check_schema_version(&storage).await.map_err(fail(
        RunErrorKind::Storage,
        "cannot read the data directory",
    ))? {
        SchemaVersionStatus::Uninitialized => false,
        SchemaVersionStatus::Current => true,
        SchemaVersionStatus::Newer { stored, expected } => {
            return Err(RunError::new(
                RunErrorKind::Storage,
                format!(
                    "data directory {} has format version {stored}, which is newer than format \
                     version {expected} supported by this build; upgrade to a newer RooDB build \
                     that supports format {stored}",
                    data_dir.display()
                ),
            ));
        }
        SchemaVersionStatus::Older { stored, expected } => {
            return Err(RunError::new(
                RunErrorKind::Storage,
                format!(
                    "data directory {} has format version {stored}, which is older than format \
                     version {expected} supported by this build; migrate it with roodb_init \
                     --migrate or start roodb without --no-migrate",
                    data_dir.display()
                ),
            ));
        }
        SchemaVersionStatus::Malformed { len } => {
            return Err(RunError::new(
                RunErrorKind::Storage,
                format!(
                    "data directory {} has a malformed format version marker \
                     ({len} bytes, expected 4)",
                    data_dir.display()
                ),
            ));
        }
    };
    let (node_id, joining) = match stored_node_id(data_dir)? {
        Some(id) => (id, false),
        None if settings.join.is_empty() => {
            if !initialized {
                return Err(RunError::new(
                    RunErrorKind::NotInitialized,
                    format!(
                        "the data directory {} holds no database: run roodb_init first, \
                         or give --join to join an existing cluster",
                        data_dir.display()
                    ),
                ));
            }
            store_node_id(data_dir, 1)?;
            (1, false)
        }
        None => {
            if initialized {
                return Err(RunError::new(
                    RunErrorKind::Config,
                    "--join was given, but the data directory already holds a database \
                     of its own; a node joins with an empty data directory",
                ));
            }
            if crate::raft::is_unspecified_address(&advertised_raft_addr) {
                return Err(RunError::new(
                    RunErrorKind::Config,
                    format!(
                        "this node would tell the others to reach it at {advertised_raft_addr}, \
                         which is no address they can use: give --advertise-host (or bind to \
                         an address)"
                    ),
                ));
            }
            let id = RaftNode::request_membership(&raft_tls, &settings.join, &advertised_raft_addr)
                .await
                .map_err(fail(RunErrorKind::Cluster, "cannot join the cluster"))?;
            store_node_id(data_dir, id)?;
            tracing::info!(node_id = id, "Admitted to the cluster");
            (id, true)
        }
    };

    let catalog = Arc::new(RwLock::new(Catalog::with_system_tables()));

    // The Raft log: the server's write-ahead log.
    let log_store = LogStore::open(
        io,
        LogStoreConfig {
            segment_bytes: settings.log_segment_mb.max(1) << 20,
            ..LogStoreConfig::for_data_dir(data_dir, settings.durability)
        },
    )
    .await
    .map_err(fail(RunErrorKind::Storage, "cannot open the log"))?;
    tracing::info!(durability = %settings.durability, "Raft log opened");

    // The Raft node. Node 1 starts as the only member of its cluster
    // unless its membership says otherwise; a node that joined is one of
    // several from the start.
    let started_alone = node_id == 1 && !joining;
    let mut raft_node = RaftNode::new(
        node_id,
        SocketAddr::new(bind, raft_port),
        raft_tls,
        storage.clone(),
        catalog.clone(),
        log_store,
        started_alone,
    )
    .await
    .map_err(fail(RunErrorKind::Cluster, "cannot start the Raft node"))?;
    raft_node.set_advertised_addr(advertised_raft_addr);
    raft_node.set_log_budget(settings.log_budget_mb.max(1) << 20);
    raft_node.set_max_tx_bytes(settings.max_tx_mb.max(1) << 20);
    let listening = raft_node.start_rpc_server().await.map_err(fail(
        RunErrorKind::Network,
        "cannot listen on the Raft port",
    ));
    let node = Node {
        id: node_id,
        raft: Arc::new(raft_node),
        storage,
        catalog,
    };

    let served = match listening {
        Ok(()) => serve(settings, raft_port, &node, tls, stop, status).await,
        Err(e) => Err(e),
    };
    if let Err(e) = node.raft.shutdown().await {
        tracing::warn!(error = %e, "Raft shutdown reported an error");
    }
    served
}

/// Bring the Raft node into its cluster, then serve clients until asked
/// to stop (or removed from the cluster).
async fn serve(
    settings: &ServerSettings,
    raft_port: u16,
    node: &Node,
    tls: TlsConfig,
    stop: impl std::future::Future<Output = ()>,
    status: &mut impl FnMut(Lifecycle),
) -> Result<(), RunError> {
    let raft_node = &node.raft;
    let node_id = node.id;
    if raft_node.is_alone() {
        raft_node
            .bootstrap_single_node()
            .await
            .map_err(fail(RunErrorKind::Cluster, "cannot start the cluster"))?;
        tracing::info!(raft_port, node_id, "Running as a single-node cluster");
    } else {
        raft_node
            .wait_until_ready()
            .await
            .map_err(fail(RunErrorKind::Cluster, "cannot rejoin the cluster"))?;
        tracing::info!(raft_port, node_id, "Running as a member of a cluster");
    }

    let bind = settings.bind;
    let mut server = RooDbServer::new(
        SocketAddr::new(bind, settings.port),
        tls,
        node.storage.clone(),
        node.catalog.clone(),
        raft_node.clone(),
    );
    if let Some(tds_port) = settings.tds_port {
        server = server.enable_tds(SocketAddr::new(bind, tds_port));
    }
    let server = server
        .connection_threads(settings.connection_threads)
        .secure_file_priv(settings.secure_file_priv.clone())
        .data_dir(&settings.data_dir)
        .ddl_backfill_batch_size(settings.ddl_backfill_batch_size)
        .sysdate_is_now(settings.sysdate_is_now)
        .bind()
        .await
        .map_err(fail(RunErrorKind::Network, "cannot listen for clients"))?;

    // A node that is taken out of its cluster stops, as if asked to.
    let removed = Arc::new(tokio::sync::Notify::new());
    {
        let removed = removed.clone();
        raft_node.watch_removal(move || {
            tracing::warn!("This node has been removed from its cluster: stopping");
            removed.notify_one();
        });
    }

    status(Lifecycle::Ready);
    let served = server
        .serve_until(async {
            tokio::select! {
                () = stop => {}
                () = removed.notified() => {}
            }
        })
        .await
        .map_err(fail(RunErrorKind::Network, "serving clients failed"));
    status(Lifecycle::Stopping);
    tracing::info!("Shutting down");
    served
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::schema_version::{write_schema_version, CURRENT_SCHEMA_VERSION};
    use std::net::Ipv4Addr;

    #[tokio::test]
    async fn startup_refuses_mismatched_schema_version_without_writing() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let cert_dir = dir.path().join("certs");
        std::fs::create_dir_all(&cert_dir).unwrap();

        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_path = cert_dir.join("server.crt");
        let key_path = cert_dir.join("server.key");
        std::fs::write(&cert_path, cert.cert.pem()).unwrap();
        std::fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();

        let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
        let storage: Arc<dyn StorageEngine> = Arc::new(
            LsmEngine::open(
                io,
                LsmConfig {
                    dir: data_dir.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
        let stored_ver = CURRENT_SCHEMA_VERSION + 7;
        write_schema_version(&storage, stored_ver).await.unwrap();
        storage.close().await.unwrap();

        let settings = ServerSettings {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 0,
            tds_port: None,
            data_dir: data_dir.clone(),
            io_backend: IoBackend::from_env().unwrap(),
            durability: Durability::Os,
            cert_path: cert_path.clone(),
            key_path,
            raft_ca_cert_path: cert_path,
            join: Vec::new(),
            raft_port: Some(1),
            advertise_host: None,
            log_budget_mb: 16,
            log_segment_mb: 1,
            max_tx_mb: 64,
            connection_threads: 1,
            worker_threads: 1,
            cache_mb: 16,
            secure_file_priv: None,
            ddl_backfill_batch_size: crate::server::ddl_jobs::DEFAULT_DDL_BACKFILL_BATCH_SIZE,
            no_migrate: false,
            sysdate_is_now: false,
        };

        let err = run(settings, std::future::pending(), |_| {})
            .await
            .expect_err("startup must refuse mismatched schema version");
        assert_eq!(err.kind, RunErrorKind::Storage);
        assert!(
            err.message.contains(&stored_ver.to_string())
                && err.message.contains(&CURRENT_SCHEMA_VERSION.to_string()),
            "error message should name both stored and expected versions: {}",
            err.message
        );
        assert!(
            !data_dir.join(NODE_ID_FILE).exists(),
            "startup must not write node_id on schema version mismatch"
        );
    }
}
