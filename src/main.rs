//! RooDB server binary

use std::net::IpAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use tracing_subscriber::EnvFilter;

use roodb::io::IoBackend;
use roodb::raft::Durability;
use roodb::server::startup::{self, Lifecycle, ServerSettings};

#[derive(Parser)]
#[command(version = env!("CARGO_PKG_VERSION"))]
#[command(about = "RooDB distributed SQL database server")]
struct Cli {
    /// Address to listen on (client and Raft ports)
    #[arg(long, default_value = "0.0.0.0", env = "ROODB_BIND")]
    bind: IpAddr,
    #[arg(long, default_value = "3307", env = "ROODB_PORT")]
    port: u16,
    /// Also accept TDS (SQL Server protocol) clients on this port
    #[arg(long, env = "ROODB_TDS_PORT")]
    tds_port: Option<u16>,
    #[arg(long, default_value = "./data", env = "ROODB_DATA_DIR")]
    data_dir: PathBuf,
    /// File I/O backend: auto (io_uring where available), uring, or posix
    #[arg(long, default_value = "auto", env = "ROODB_IO_BACKEND")]
    io_backend: IoBackend,
    /// When a commit is acknowledged: os (once written; survives a server
    /// crash) or fsync (once flushed to stable storage; survives power loss)
    #[arg(long, default_value = "os", env = "ROODB_DURABILITY")]
    durability: Durability,
    #[arg(long, default_value = "./certs/server.crt", env = "ROODB_CERT_PATH")]
    cert_path: PathBuf,
    #[arg(long, default_value = "./certs/server.key", env = "ROODB_KEY_PATH")]
    key_path: PathBuf,
    #[arg(long, default_value = "./certs/ca.crt", env = "ROODB_CA_CERT_PATH")]
    raft_ca_cert_path: PathBuf,
    /// Join the cluster that the node at this address (host:port of its
    /// Raft port) belongs to, instead of running alone. Several may be
    /// given, separated by commas. Used on an empty data directory; a node
    /// that has joined once remembers its cluster.
    #[arg(long, value_delimiter = ',', env = "ROODB_JOIN")]
    join: Vec<String>,
    /// Port for traffic between the nodes of a cluster (default: port + 1000)
    #[arg(long, env = "ROODB_RAFT_PORT")]
    raft_port: Option<u16>,
    /// Host name or address at which the other nodes reach this one
    /// (default: the bind address)
    #[arg(long, env = "ROODB_ADVERTISE_HOST")]
    advertise_host: Option<String>,
    /// How much log (in MiB) may accumulate before memory is written out
    /// to table files so that the log can be shortened. It bounds the disk
    /// the log uses and the work a restart has to replay.
    #[arg(long, default_value = "256", env = "ROODB_LOG_BUDGET_MB")]
    log_budget_mb: u64,
    /// Size (in MiB) of the files the log is kept in. The log is shortened
    /// a whole file at a time.
    #[arg(long, default_value = "64", env = "ROODB_LOG_SEGMENT_MB")]
    log_segment_mb: u64,
    /// Threads that serve client connections; 0 means one per core. Each
    /// connection is served on one of them.
    #[arg(long, default_value = "0", env = "ROODB_CONNECTION_THREADS")]
    connection_threads: usize,
}

impl Cli {
    fn into_settings(self) -> ServerSettings {
        let Cli {
            bind,
            port,
            tds_port,
            data_dir,
            io_backend,
            durability,
            cert_path,
            key_path,
            raft_ca_cert_path,
            join,
            raft_port,
            advertise_host,
            log_budget_mb,
            log_segment_mb,
            connection_threads,
        } = self;
        ServerSettings {
            bind,
            port,
            tds_port,
            data_dir,
            io_backend,
            durability,
            cert_path,
            key_path,
            raft_ca_cert_path,
            join,
            raft_port,
            advertise_host,
            log_budget_mb,
            log_segment_mb,
            connection_threads,
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let settings = Cli::parse().into_settings();
    let result = startup::run(settings, shutdown_signal(), |state| {
        tracing::info!(?state, "Server lifecycle");
        if state == Lifecycle::Stopping {
            // Flushing can take a while. A second request means "now":
            // everything acknowledged is already in the log, so exiting
            // here loses nothing.
            tokio::spawn(async {
                shutdown_signal().await;
                tracing::warn!("Second stop request: exiting without flushing");
                std::process::exit(1);
            });
        }
    })
    .await;
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(error = %e, "RooDB stopped");
            eprintln!("ERROR: {e}");
            ExitCode::from(e.kind.exit_code())
        }
    }
}

/// Completes when the process is asked to stop: SIGINT or SIGTERM on Unix;
/// Ctrl-C, Ctrl-Break, closing the console window, or the system shutting
/// down on Windows.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let (Ok(mut interrupt), Ok(mut terminate)) = (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
        ) else {
            tracing::warn!("cannot listen for termination signals; stop with kill");
            return std::future::pending().await;
        };
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(windows)]
    {
        use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};
        let (Ok(mut c), Ok(mut brk), Ok(mut close), Ok(mut shutdown)) =
            (ctrl_c(), ctrl_break(), ctrl_close(), ctrl_shutdown())
        else {
            tracing::warn!("cannot listen for console stop events");
            return std::future::pending().await;
        };
        tokio::select! {
            _ = c.recv() => {}
            _ = brk.recv() => {}
            _ = close.recv() => {}
            _ = shutdown.recv() => {}
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
