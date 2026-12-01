//! RooDB database initialization binary
//!
//! Usage: roodb_init [--config FILE] [--data-dir DIR] [--generate-tls [--tls-san NAME]...]
//!
//! Exit codes:
//!   0 - Success (initialized or already initialized)
//!   2 - No password configured
//!   3 - Storage error
//!   4 - Configuration error (config file)
//!   5 - TLS files could not be generated

use std::sync::Arc;

use clap::Parser;

use roodb::config::{CommonArgs, CommonSettings};
use roodb::init::tls_files::{self, Generated, TlsFiles};
use roodb::init::{initialize_database, InitConfig, InitError};
use roodb::io::IoEngine;
use roodb::storage::schema_version::is_initialized;
use roodb::storage::{LsmConfig, LsmEngine, StorageEngine};

#[derive(Parser)]
#[command(version = env!("CARGO_PKG_VERSION"))]
#[command(about = "Initialize RooDB database")]
struct Cli {
    #[command(flatten)]
    common: CommonArgs,
    /// Also write a CA certificate, a server certificate signed by it and
    /// the server's key, at the configured paths, unless they exist
    #[arg(long)]
    generate_tls: bool,
    /// A further host name or IP address the generated server certificate
    /// is valid for (besides localhost, 127.0.0.1 and ::1); repeat or
    /// separate with commas
    #[arg(long, value_delimiter = ',', requires = "generate_tls")]
    tls_san: Vec<String>,
}

#[tokio::main]
async fn main() {
    // Parse CLI args
    let cli = Cli::parse();
    let CommonSettings {
        data_dir,
        io_backend,
        cert_path,
        key_path,
        raft_ca_cert_path,
    } = match CommonSettings::from_args(cli.common) {
        Ok(settings) => settings,
        Err(e) => {
            eprintln!("ERROR: {e}");
            std::process::exit(4);
        }
    };

    eprintln!("RooDB initialization");

    if cli.generate_tls {
        let files = TlsFiles {
            ca_cert: raft_ca_cert_path,
            cert: cert_path,
            key: key_path,
        };
        match tls_files::generate(&files, &cli.tls_san) {
            Ok(Generated::Written) => {
                eprintln!("TLS files written:");
                eprintln!("  CA certificate:     {}", files.ca_cert.display());
                eprintln!("  server certificate: {}", files.cert.display());
                eprintln!("  server key:         {}", files.key.display());
                eprintln!("Clients that verify the server trust the CA certificate.");
            }
            Ok(Generated::AlreadyPresent) => {
                eprintln!("TLS files exist already, left as they are");
            }
            Err(e) => {
                eprintln!("ERROR: {e}");
                std::process::exit(5);
            }
        }
    }

    eprintln!("Data directory: {}", data_dir.display());

    // Open storage engine
    let io = match IoEngine::new(io_backend) {
        Ok(io) => io,
        Err(e) => {
            eprintln!("ERROR: Failed to start the I/O engine: {}", e);
            std::process::exit(3);
        }
    };
    let storage_config = LsmConfig {
        dir: data_dir,
        ..Default::default()
    };
    let storage: Arc<dyn StorageEngine> = match LsmEngine::open(io, storage_config).await {
        Ok(engine) => Arc::new(engine),
        Err(e) => {
            eprintln!("ERROR: Failed to open storage: {}", e);
            std::process::exit(3);
        }
    };

    // Check if already initialized
    match is_initialized(&storage).await {
        Ok(true) => {
            eprintln!("Database already initialized, nothing to do");
            let _ = storage.close().await;
            std::process::exit(0); // Idempotent: success if already done
        }
        Ok(false) => {
            // Continue with initialization
        }
        Err(e) => {
            eprintln!("ERROR: Failed to check initialization status: {}", e);
            let _ = storage.close().await;
            std::process::exit(3);
        }
    }

    // Read configuration from environment
    let config = InitConfig::from_env();

    // Determine password
    let password = match config.determine_password() {
        Ok(p) => p,
        Err(InitError::Config(msg)) => {
            eprintln!("ERROR: {}", msg);
            let _ = storage.close().await;
            std::process::exit(2);
        }
        Err(e) => {
            eprintln!("ERROR: {}", e);
            let _ = storage.close().await;
            std::process::exit(2);
        }
    };

    // Initialize database
    match initialize_database(&storage, &password).await {
        Ok(()) => {
            eprintln!("Database initialized successfully");
            eprintln!("Root user 'root'@'%' created with ALL PRIVILEGES");
        }
        Err(e) => {
            eprintln!("ERROR: Failed to initialize database: {}", e);
            let _ = storage.close().await;
            std::process::exit(3);
        }
    }

    // Close storage
    if let Err(e) = storage.close().await {
        eprintln!("WARNING: Failed to close storage cleanly: {}", e);
    }

    std::process::exit(0);
}
