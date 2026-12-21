//! Settings for `roodb` and `roodb_init`, from flags, the environment and
//! a TOML config file, in that order of precedence, over built-in
//! defaults.
//!
//! Every setting has a flag (`--data-dir`), an environment variable
//! (`ROODB_DATA_DIR`) and a key in the config file (`data_dir`). The file
//! is named by `--config` or `ROODB_CONFIG`; without one, flags, the
//! environment and the defaults decide, as they always have. Unknown keys
//! in the file are errors, so that a misspelt setting is not silently
//! ignored. Relative paths in the file are relative to the file's own
//! directory, so a config file and the directories it names can be moved
//! together and a server started from any working directory finds them.

use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use clap::Args;
use serde::{Deserialize, Deserializer};

use crate::io::IoBackend;
use crate::logging::LogSettings;
use crate::raft::Durability;
use crate::server::startup::ServerSettings;

/// Settings both programs take.
#[derive(Args, Debug, Default, Clone)]
pub struct CommonArgs {
    /// Config file (TOML). Flags and environment variables override it.
    #[arg(long, env = "ROODB_CONFIG")]
    pub config: Option<PathBuf>,
    /// Data directory [default: ./data]
    #[arg(long, env = "ROODB_DATA_DIR")]
    pub data_dir: Option<PathBuf>,
    /// File I/O backend: auto (io_uring where available), uring, or posix
    /// [default: auto]
    #[arg(long, env = "ROODB_IO_BACKEND")]
    pub io_backend: Option<IoBackend>,
    /// Server certificate (PEM) [default: ./certs/server.crt]
    #[arg(long, env = "ROODB_CERT_PATH")]
    pub cert_path: Option<PathBuf>,
    /// Server private key (PEM) [default: ./certs/server.key]
    #[arg(long, env = "ROODB_KEY_PATH")]
    pub key_path: Option<PathBuf>,
    /// CA certificate the nodes of a cluster trust (PEM)
    /// [default: ./certs/ca.crt]
    #[arg(long, env = "ROODB_CA_CERT_PATH")]
    pub raft_ca_cert_path: Option<PathBuf>,
}

/// Settings only the server takes.
#[derive(Args, Debug, Default, Clone)]
pub struct ServerArgs {
    #[command(flatten)]
    pub common: CommonArgs,
    /// Address to listen on (client, TDS and Raft ports) [default: 0.0.0.0]
    #[arg(long, env = "ROODB_BIND")]
    pub bind: Option<IpAddr>,
    /// Port for MySQL-protocol clients [default: 3307]
    #[arg(long, env = "ROODB_PORT")]
    pub port: Option<u16>,
    /// Also accept TDS (SQL Server protocol) clients on this port
    #[arg(long, env = "ROODB_TDS_PORT")]
    pub tds_port: Option<u16>,
    /// When a commit is acknowledged: fsync (once flushed to stable storage;
    /// survives power loss) or os (once written; survives a server crash)
    /// [default: fsync]
    #[arg(long, env = "ROODB_DURABILITY")]
    pub durability: Option<Durability>,
    /// Join the cluster that the node at this address (host:port of its
    /// Raft port) belongs to, instead of running alone. Several may be
    /// given, separated by commas. Used on an empty data directory; a node
    /// that has joined once remembers its cluster.
    #[arg(long, value_delimiter = ',', env = "ROODB_JOIN")]
    pub join: Option<Vec<String>>,
    /// Port for traffic between the nodes of a cluster (default: port + 1000)
    #[arg(long, env = "ROODB_RAFT_PORT")]
    pub raft_port: Option<u16>,
    /// Host name or address at which the other nodes reach this one
    /// (default: the bind address)
    #[arg(long, env = "ROODB_ADVERTISE_HOST")]
    pub advertise_host: Option<String>,
    /// How much log (in MiB) may accumulate before memory is written out
    /// to table files so that the log can be shortened. It bounds the disk
    /// the log uses and the work a restart has to replay. [default: 256]
    #[arg(long, env = "ROODB_LOG_BUDGET_MB")]
    pub log_budget_mb: Option<u64>,
    /// Size (in MiB) of the files the log is kept in. The log is shortened
    /// a whole file at a time. [default: 64]
    #[arg(long, env = "ROODB_LOG_SEGMENT_MB")]
    pub log_segment_mb: Option<u64>,
    /// Maximum encoded size (in MiB) accepted for a single transaction
    /// proposal; clamped to 1..=1024 MiB. [default: 64]
    #[arg(long, env = "ROODB_MAX_TX_MB")]
    pub max_tx_mb: Option<u64>,
    /// Threads that serve client connections; 0 means one per core. Each
    /// connection is served on one of them. [default: 0]
    #[arg(long, env = "ROODB_CONNECTION_THREADS")]
    pub connection_threads: Option<usize>,
    /// Async runtime worker threads; 0 means one per core. [default: 0]
    #[arg(long, env = "ROODB_WORKER_THREADS")]
    pub worker_threads: Option<usize>,
    /// Unified LSM memory budget (in MiB) shared between the block cache and
    /// memtables; minimum 8 MiB. [default: 128]
    #[arg(long, env = "ROODB_CACHE_MB")]
    pub cache_mb: Option<usize>,
    /// Log to this file, rotated daily (the date goes between its name and
    /// extension), instead of standard output
    #[arg(long, env = "ROODB_LOG_FILE")]
    pub log_file: Option<PathBuf>,
    /// How many daily log files to keep [default: 14]
    #[arg(long, env = "ROODB_LOG_KEEP_DAYS")]
    pub log_keep_days: Option<usize>,
    /// What to log: a level (error, warn, info, debug, trace) or per-module
    /// directives such as roodb=debug,info [default: error]
    #[arg(long, env = "RUST_LOG")]
    pub log_level: Option<String>,
    /// Directory `LOAD DATA INFILE` is restricted to. Empty string allows any
    /// directory; unset (NULL, the default) disables `LOAD DATA INFILE`.
    #[arg(long, env = "ROODB_SECURE_FILE_PRIV")]
    pub secure_file_priv: Option<String>,
    /// Rows processed per online DDL index backfill batch [default: 256]
    #[arg(long, env = "ROODB_DDL_BACKFILL_BATCH_SIZE")]
    pub ddl_backfill_batch_size: Option<usize>,
    /// Refuse to start if the data directory uses an older on-disk format
    /// instead of migrating it automatically [default: false]
    #[arg(
        long,
        env = "ROODB_NO_MIGRATE",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub no_migrate: Option<bool>,
    /// Make `SYSDATE()` behave identically to `NOW()` (using statement/session
    /// timestamp instead of wall-clock time at function invocation) [default: false]
    #[arg(
        long,
        env = "ROODB_SYSDATE_IS_NOW",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub sysdate_is_now: Option<bool>,
}

/// Everything the server program resolves.
#[derive(Debug, Clone, PartialEq)]
pub struct Settings {
    pub server: ServerSettings,
    pub log: LogSettings,
}

/// The config file. Every key is optional.
#[derive(Deserialize, Debug, Default, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ConfigFile {
    pub data_dir: Option<PathBuf>,
    #[serde(default, deserialize_with = "from_str_opt")]
    pub io_backend: Option<IoBackend>,
    pub cert_path: Option<PathBuf>,
    pub key_path: Option<PathBuf>,
    pub raft_ca_cert_path: Option<PathBuf>,
    pub bind: Option<IpAddr>,
    pub port: Option<u16>,
    pub tds_port: Option<u16>,
    #[serde(default, deserialize_with = "from_str_opt")]
    pub durability: Option<Durability>,
    pub join: Option<Vec<String>>,
    pub raft_port: Option<u16>,
    pub advertise_host: Option<String>,
    pub log_budget_mb: Option<u64>,
    pub log_segment_mb: Option<u64>,
    pub max_tx_mb: Option<u64>,
    pub connection_threads: Option<usize>,
    pub worker_threads: Option<usize>,
    pub cache_mb: Option<usize>,
    pub log_file: Option<PathBuf>,
    pub log_keep_days: Option<usize>,
    pub log_level: Option<String>,
    pub secure_file_priv: Option<String>,
    pub ddl_backfill_batch_size: Option<usize>,
    pub no_migrate: Option<bool>,
    pub sysdate_is_now: Option<bool>,
}

/// Deserialize a value through its `FromStr`, as its flag is parsed.
fn from_str_opt<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: FromStr,
    T::Err: std::fmt::Display,
{
    let text = String::deserialize(deserializer)?;
    text.parse().map(Some).map_err(serde::de::Error::custom)
}

/// A config file that cannot be read or does not make sense.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read the config file {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("config file {path}: {message}")]
    Parse { path: PathBuf, message: String },
}

impl ConfigFile {
    /// Read and parse the config file at `path`; relative paths in it are
    /// made relative to the file's directory.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let mut file = Self::parse(&text).map_err(|message| ConfigError::Parse {
            path: path.to_path_buf(),
            message,
        })?;
        let base = path.parent().unwrap_or(Path::new(""));
        file.resolve_paths(base);
        Ok(file)
    }

    /// Parse config file text.
    pub fn parse(text: &str) -> Result<Self, String> {
        toml::from_str(text).map_err(|e| e.message().to_string())
    }

    /// Make the relative paths in the file relative to `base`.
    fn resolve_paths(&mut self, base: &Path) {
        for path in [
            &mut self.data_dir,
            &mut self.cert_path,
            &mut self.key_path,
            &mut self.raft_ca_cert_path,
            &mut self.log_file,
        ]
        .into_iter()
        .flatten()
        {
            if path.is_relative() {
                *path = base.join(&*path);
            }
        }
        if let Some(ref mut dir) = self.secure_file_priv {
            if !dir.is_empty() && Path::new(dir.as_str()).is_relative() {
                *dir = base.join(dir.as_str()).to_string_lossy().into_owned();
            }
        }
    }

    /// The file named by `--config` / `ROODB_CONFIG`, or an empty one.
    fn for_args(common: &CommonArgs) -> Result<Self, ConfigError> {
        match &common.config {
            Some(path) => Self::load(path),
            None => Ok(Self::default()),
        }
    }
}

/// What both programs resolve: where the data and the certificates are.
#[derive(Debug, Clone, PartialEq)]
pub struct CommonSettings {
    pub data_dir: PathBuf,
    pub io_backend: IoBackend,
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub raft_ca_cert_path: PathBuf,
}

impl CommonSettings {
    fn resolve(args: CommonArgs, file: &ConfigFile) -> Self {
        CommonSettings {
            data_dir: args
                .data_dir
                .or_else(|| file.data_dir.clone())
                .unwrap_or_else(|| PathBuf::from("./data")),
            io_backend: args
                .io_backend
                .or(file.io_backend)
                .unwrap_or(IoBackend::Auto),
            cert_path: args
                .cert_path
                .or_else(|| file.cert_path.clone())
                .unwrap_or_else(|| PathBuf::from("./certs/server.crt")),
            key_path: args
                .key_path
                .or_else(|| file.key_path.clone())
                .unwrap_or_else(|| PathBuf::from("./certs/server.key")),
            raft_ca_cert_path: args
                .raft_ca_cert_path
                .or_else(|| file.raft_ca_cert_path.clone())
                .unwrap_or_else(|| PathBuf::from("./certs/ca.crt")),
        }
    }

    /// The settings `roodb_init` works with.
    pub fn from_args(args: CommonArgs) -> Result<Self, ConfigError> {
        let file = ConfigFile::for_args(&args)?;
        Ok(Self::resolve(args, &file))
    }
}

impl ServerArgs {
    /// The server's settings: each from its flag, else its environment
    /// variable, else the config file, else the default.
    pub fn resolve(self) -> Result<Settings, ConfigError> {
        let file = ConfigFile::for_args(&self.common)?;
        Ok(self.resolve_with(&file))
    }

    fn resolve_with(self, file: &ConfigFile) -> Settings {
        let log = LogSettings {
            file: self.log_file.or_else(|| file.log_file.clone()),
            keep_days: self.log_keep_days.or(file.log_keep_days).unwrap_or(14),
            level: self
                .log_level
                .or_else(|| file.log_level.clone())
                .unwrap_or_else(|| "error".to_string()),
        };
        let common = CommonSettings::resolve(self.common, file);
        let server = ServerSettings {
            bind: self
                .bind
                .or(file.bind)
                .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
            port: self.port.or(file.port).unwrap_or(3307),
            tds_port: self.tds_port.or(file.tds_port),
            data_dir: common.data_dir,
            io_backend: common.io_backend,
            durability: self
                .durability
                .or(file.durability)
                .unwrap_or(Durability::Fsync),
            cert_path: common.cert_path,
            key_path: common.key_path,
            raft_ca_cert_path: common.raft_ca_cert_path,
            join: self.join.or_else(|| file.join.clone()).unwrap_or_default(),
            raft_port: self.raft_port.or(file.raft_port),
            advertise_host: self.advertise_host.or_else(|| file.advertise_host.clone()),
            log_budget_mb: self.log_budget_mb.or(file.log_budget_mb).unwrap_or(256),
            log_segment_mb: self.log_segment_mb.or(file.log_segment_mb).unwrap_or(64),
            max_tx_mb: self
                .max_tx_mb
                .or(file.max_tx_mb)
                .unwrap_or(crate::raft::DEFAULT_MAX_TX_BYTES >> 20)
                .clamp(1, 1024),
            connection_threads: self
                .connection_threads
                .or(file.connection_threads)
                .unwrap_or(0),
            worker_threads: self.worker_threads.or(file.worker_threads).unwrap_or(0),
            cache_mb: self
                .cache_mb
                .or(file.cache_mb)
                .unwrap_or(crate::storage::lsm::engine::DEFAULT_TOTAL_CACHE_BYTES / (1024 * 1024))
                .max(8),
            secure_file_priv: self
                .secure_file_priv
                .or_else(|| file.secure_file_priv.clone()),
            ddl_backfill_batch_size: self
                .ddl_backfill_batch_size
                .or(file.ddl_backfill_batch_size)
                .unwrap_or(crate::server::ddl_jobs::DEFAULT_DDL_BACKFILL_BATCH_SIZE)
                .max(1),
            no_migrate: self.no_migrate.or(file.no_migrate).unwrap_or(false),
            sysdate_is_now: self.sysdate_is_now.or(file.sysdate_is_now).unwrap_or(false),
        };
        Settings { server, log }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_unchanged_without_a_file() {
        let Settings {
            server: settings,
            log,
        } = ServerArgs::default().resolve().unwrap();
        assert_eq!(log.file, None);
        assert_eq!(log.level, "error");
        assert_eq!(settings.bind, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(settings.port, 3307);
        assert_eq!(settings.data_dir, PathBuf::from("./data"));
        assert_eq!(settings.cert_path, PathBuf::from("./certs/server.crt"));
        assert_eq!(settings.io_backend, IoBackend::Auto);
        assert_eq!(settings.durability, Durability::Fsync);
        assert_eq!(settings.worker_threads, 0);
        assert_eq!(settings.cache_mb, 128);
        assert!(!settings.no_migrate);
        assert!(settings.join.is_empty());
    }

    #[test]
    fn no_migrate_resolves_from_flag_and_config_file() {
        let file = ConfigFile::parse("no_migrate = true\n").unwrap();
        let settings = ServerArgs::default().resolve_with(&file).server;
        assert!(settings.no_migrate);

        let args = ServerArgs {
            no_migrate: Some(false),
            ..Default::default()
        };
        let settings = args.resolve_with(&file).server;
        assert!(!settings.no_migrate);

        let flag_only = ServerArgs {
            no_migrate: Some(true),
            ..Default::default()
        };
        let settings = flag_only.resolve_with(&ConfigFile::default()).server;
        assert!(settings.no_migrate);
    }

    #[test]
    fn resource_sizing_options_resolve_and_clamp() {
        let file = ConfigFile::parse("worker_threads = 4\ncache_mb = 2\n").unwrap();
        let settings = ServerArgs::default().resolve_with(&file).server;
        assert_eq!(settings.worker_threads, 4);
        assert_eq!(settings.cache_mb, 8);

        let args = ServerArgs {
            worker_threads: Some(2),
            cache_mb: Some(32),
            ..Default::default()
        };
        let settings = args.resolve_with(&file).server;
        assert_eq!(settings.worker_threads, 2);
        assert_eq!(settings.cache_mb, 32);
    }

    #[test]
    fn a_flag_beats_the_file_and_the_file_beats_the_default() {
        let file = ConfigFile::parse(
            "port = 4000\nbind = \"127.0.0.1\"\ndurability = \"fsync\"\njoin = [\"a:1\", \"b:2\"]",
        )
        .unwrap();
        let args = ServerArgs {
            port: Some(5000),
            ..Default::default()
        };
        let settings = args.resolve_with(&file).server;
        assert_eq!(settings.port, 5000);
        assert_eq!(settings.bind, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(settings.durability, Durability::Fsync);
        assert_eq!(settings.join, vec!["a:1".to_string(), "b:2".to_string()]);
        assert_eq!(settings.log_budget_mb, 256);
    }

    #[test]
    fn unknown_keys_and_bad_values_are_errors() {
        let err = ConfigFile::parse("prot = 3307").unwrap_err();
        assert!(err.contains("prot"), "{err}");
        let err = ConfigFile::parse("io_backend = \"floppy\"").unwrap_err();
        assert!(err.contains("floppy"), "{err}");
        assert!(ConfigFile::parse("port = \"many\"").is_err());
        assert!(ConfigFile::parse("port = 70000").is_err());
    }

    #[test]
    fn relative_paths_in_the_file_are_relative_to_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("roodb.toml");
        let absolute = dir.path().join("elsewhere").join("server.key");
        std::fs::write(
            &path,
            format!(
                "data_dir = \"data\"\ncert_path = \"certs/server.crt\"\nkey_path = {:?}\n\
                 log_file = \"logs/roodb.log\"\nlog_level = \"info\"\n",
                absolute.to_str().unwrap()
            ),
        )
        .unwrap();
        let file = ConfigFile::load(&path).unwrap();
        assert_eq!(file.data_dir, Some(dir.path().join("data")));
        assert_eq!(
            file.cert_path,
            Some(dir.path().join("certs").join("server.crt"))
        );
        assert_eq!(file.key_path, Some(absolute));
        assert_eq!(
            file.log_file,
            Some(dir.path().join("logs").join("roodb.log"))
        );
        assert_eq!(file.log_level.as_deref(), Some("info"));
    }

    #[test]
    fn a_missing_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let args = CommonArgs {
            config: Some(dir.path().join("nope.toml")),
            ..Default::default()
        };
        assert!(matches!(
            CommonSettings::from_args(args),
            Err(ConfigError::Read { .. })
        ));
    }
}
