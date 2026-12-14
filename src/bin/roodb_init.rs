//! RooDB database initialization and offline migration binary
//!
//! Usage: roodb_init [--config FILE] [--data-dir DIR]
//!                   [--generate-tls [--tls-san NAME]...]
//!                   [--migrate]
//!
//! Exit codes:
//!   0 - Success (initialized, already initialized, or migrated)
//!   2 - No password configured
//!   3 - Storage or migration error
//!   4 - Configuration error (config file)
//!   5 - TLS files could not be generated

use std::sync::Arc;

use clap::Parser;

use roodb::config::{CommonArgs, CommonSettings};
use roodb::init::tls_files::{self, Generated, TlsFiles};
use roodb::init::{initialize_database, InitConfig, InitError};
use roodb::io::IoEngine;
use roodb::storage::migration::{migrate_data_dir, MigrationOutcome, MigrationPolicy};
use roodb::storage::schema_version::{check_schema_version, SchemaVersionStatus};
use roodb::storage::{LsmConfig, LsmEngine, StorageEngine};

#[derive(Parser)]
#[command(version = env!("CARGO_PKG_VERSION"))]
#[command(about = "Initialize or migrate a RooDB data directory")]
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
    /// Migrate an existing data directory to the current on-disk format
    /// without starting the server (idempotent if already current; refuses
    /// uninitialized or newer-format directories)
    #[arg(long, conflicts_with = "generate_tls")]
    migrate: bool,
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

    if cli.migrate {
        run_migrate(data_dir, io_backend).await;
        return;
    }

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

    // Open storage engine without automatic migration so an operator running
    // plain `roodb_init` against an older or newer directory gets a clear
    // error instead of mutating it unexpectedly.
    let io = match IoEngine::new(io_backend) {
        Ok(io) => io,
        Err(e) => {
            eprintln!("ERROR: Failed to start the I/O engine: {}", e);
            std::process::exit(3);
        }
    };
    let storage_config = LsmConfig {
        dir: data_dir.clone(),
        migrate: false,
        ..Default::default()
    };
    let storage: Arc<dyn StorageEngine> = match LsmEngine::open(io, storage_config).await {
        Ok(engine) => Arc::new(engine),
        Err(e) => {
            eprintln!("ERROR: Failed to open storage: {}", e);
            std::process::exit(3);
        }
    };

    // Check if already initialized (and verify stored format version marker).
    match check_schema_version(&storage).await {
        Ok(SchemaVersionStatus::Current) => {
            eprintln!("Database already initialized, nothing to do");
            let _ = storage.close().await;
            std::process::exit(0); // Idempotent: success if already done
        }
        Ok(SchemaVersionStatus::Uninitialized) => {
            // Continue with initialization
        }
        Ok(SchemaVersionStatus::Newer { stored, expected }) => {
            eprintln!(
                "ERROR: Data directory {} has format version {stored}, which is newer than \
                 format version {expected} supported by this build; upgrade to a newer RooDB \
                 build that supports format {stored}",
                data_dir.display()
            );
            let _ = storage.close().await;
            std::process::exit(3);
        }
        Ok(SchemaVersionStatus::Older { stored, expected }) => {
            eprintln!(
                "ERROR: Data directory {} has format version {stored}, which is older than \
                 format version {expected} supported by this build; run roodb_init --migrate",
                data_dir.display()
            );
            let _ = storage.close().await;
            std::process::exit(3);
        }
        Ok(SchemaVersionStatus::Malformed { len }) => {
            eprintln!(
                "ERROR: Data directory {} has a malformed format version marker ({len} bytes, \
                 expected 4)",
                data_dir.display()
            );
            let _ = storage.close().await;
            std::process::exit(3);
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

async fn run_migrate(data_dir: std::path::PathBuf, io_backend: roodb::io::IoBackend) {
    eprintln!("RooDB data directory migration");
    eprintln!("Data directory: {}", data_dir.display());

    let io = match IoEngine::new(io_backend) {
        Ok(io) => io,
        Err(e) => {
            eprintln!("ERROR: Failed to start the I/O engine: {e}");
            std::process::exit(3);
        }
    };

    match migrate_data_dir(&io, &data_dir, MigrationPolicy::Auto).await {
        Ok(MigrationOutcome::Empty) => {
            eprintln!(
                "ERROR: Data directory {} is not initialized (no MANIFEST found); \
                 run roodb_init without --migrate first",
                data_dir.display()
            );
            std::process::exit(3);
        }
        Ok(MigrationOutcome::Current { version }) => {
            verify_migrated_schema(&io, &data_dir, None, version).await;
            eprintln!("Data directory is already at format version {version}, nothing to do");
            std::process::exit(0);
        }
        Ok(MigrationOutcome::Migrated { from, to, steps }) => {
            for step_to in &steps {
                eprintln!("Migrated step {} -> {}", step_to - 1, step_to);
            }
            verify_migrated_schema(&io, &data_dir, Some(from), to).await;
            eprintln!("Data directory migrated from format version {from} to {to}");
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("ERROR: Failed to migrate data directory: {e}");
            std::process::exit(3);
        }
    }
}

async fn verify_migrated_schema(
    io: &IoEngine,
    data_dir: &std::path::Path,
    migrated_from: Option<u32>,
    target: u32,
) {
    let storage: Arc<dyn StorageEngine> = match LsmEngine::open(
        io.clone(),
        LsmConfig {
            dir: data_dir.to_path_buf(),
            migrate: false,
            ..Default::default()
        },
    )
    .await
    {
        Ok(engine) => Arc::new(engine),
        Err(e) => {
            eprintln!("ERROR: Failed to open migrated storage: {e}");
            std::process::exit(3);
        }
    };

    match check_schema_version(&storage).await {
        Ok(SchemaVersionStatus::Current) => {}
        Ok(SchemaVersionStatus::Uninitialized) => {
            if migrated_from.is_none() {
                eprintln!(
                    "ERROR: Data directory {} is not initialized (missing format version marker); \
                     run roodb_init without --migrate first",
                    data_dir.display()
                );
                let _ = storage.close().await;
                std::process::exit(3);
            }
        }
        Ok(SchemaVersionStatus::Newer { stored, expected }) => {
            eprintln!(
                "ERROR: Data directory {} has format version {stored}, which is newer than \
                 format version {expected} supported by this build; upgrade to a newer RooDB \
                 build that supports format {stored}",
                data_dir.display()
            );
            let _ = storage.close().await;
            std::process::exit(3);
        }
        Ok(SchemaVersionStatus::Older { stored, expected }) => {
            eprintln!(
                "ERROR: Data directory {} still has format version {stored} (expected {expected})",
                data_dir.display()
            );
            let _ = storage.close().await;
            std::process::exit(3);
        }
        Ok(SchemaVersionStatus::Malformed { len }) => {
            eprintln!(
                "ERROR: Data directory {} has a malformed format version marker ({len} bytes, \
                 expected 4)",
                data_dir.display()
            );
            let _ = storage.close().await;
            std::process::exit(3);
        }
        Err(e) => {
            eprintln!("ERROR: Failed to verify format version {target}: {e}");
            let _ = storage.close().await;
            std::process::exit(3);
        }
    }

    if let Err(e) = storage.close().await {
        eprintln!("WARNING: Failed to close storage cleanly: {e}");
    }
}
