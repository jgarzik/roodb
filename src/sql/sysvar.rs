//! Typed MySQL 8.0 System Variable Registry.
//!
//! Centralizes system variable metadata (scope, mutability, type, default),
//! read/write scope validation (MySQL errors 1193, 1228, 1229, 1231, 1232, 1238),
//! and `SET` assignment parsing so `SELECT @@var`, general expressions containing
//! `@@var`, `SET`, and `SHOW [GLOBAL|SESSION] VARIABLES` share a single source
//! of truth.

use std::collections::HashMap;

use crate::catalog::DataType;
use crate::collation::{CharsetId, CollationId};
use crate::sql::SqlMode;

/// Effective read/write scope for a system variable reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SysVarScope {
    Global,
    Session,
}

/// Allowed scopes of a system variable definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VarScopeSpec {
    GlobalOnly,
    SessionOnly,
    Both,
}

/// Whether a system variable can be changed at runtime via `SET`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VarMutability {
    ReadOnly,
    Dynamic,
}

/// Value type & bounds of a system variable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SysVarKind {
    Bool,
    Uint { min: u64, max: u64 },
    String,
    SqlMode,
    Charset,
    NullableCharset,
    Collation,
    IsolationLevel,
    CompletionType,
    Timestamp,
}

/// Runtime value stored for compatibility system variables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SysVarValue {
    Bool(bool),
    Uint(u64),
    String(String),
    Null,
}

impl SysVarValue {
    /// Format for `SHOW VARIABLES` (`ON`/`OFF` for booleans, decimal for uints).
    pub fn to_show_string(&self) -> String {
        match self {
            Self::Bool(true) => "ON".to_string(),
            Self::Bool(false) => "OFF".to_string(),
            Self::Uint(n) => n.to_string(),
            Self::String(s) => s.clone(),
            Self::Null => String::new(),
        }
    }
}

/// Static specification of a registered system variable.
#[derive(Debug, Clone, Copy)]
pub struct SysVarSpec {
    pub name: &'static str,
    pub scope: VarScopeSpec,
    pub mutability: VarMutability,
    pub kind: SysVarKind,
}

/// Every registered MySQL 8.0 system variable in RooDB.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SysVar {
    ActivateAllRolesOnLogin,
    AutoIncrementIncrement,
    AutoIncrementOffset,
    Autocommit,
    BlockEncryptionMode,
    CharacterSetClient,
    CharacterSetConnection,
    CharacterSetDatabase,
    CharacterSetFilesystem,
    CharacterSetResults,
    CharacterSetServer,
    CharacterSetSystem,
    CollationConnection,
    CollationDatabase,
    CollationServer,
    CompletionType,
    CteMaxRecursionDepth,
    DefaultCollationForUtf8mb4,
    DefaultStorageEngine,
    DefaultTmpStorageEngine,
    DivPrecisionIncrement,
    ErrorCount,
    ExplicitDefaultsForTimestamp,
    ForeignKeyChecks,
    GroupConcatMaxLen,
    HaveOpenssl,
    HaveSsl,
    Identity,
    InformationSchemaStatsExpiry,
    InnodbDeadlockDetect,
    InnodbFilePerTable,
    InnodbLockWaitTimeout,
    InnodbStatsPersistent,
    InnodbStrictMode,
    InsertId,
    InteractiveTimeout,
    JoinBufferSize,
    LastInsertId,
    LcTimeNames,
    License,
    EventScheduler,
    LocalInfile,
    LockWaitTimeout,
    LowerCaseTableNames,
    MaxAllowedPacket,
    MaxConnections,
    MaxErrorCount,
    MaxHeapTableSize,
    MaxSpRecursionDepth,
    NetBufferLength,
    NetReadTimeout,
    NetWriteTimeout,
    OptimizerPruneLevel,
    OptimizerSearchDepth,
    OptimizerSwitch,
    Port,
    ProtocolVersion,
    PseudoThreadId,
    RandSeed1,
    RandSeed2,
    ReadOnly,
    SecureFilePriv,
    Socket,
    SortBufferSize,
    SqlAutoIsNull,
    SqlBigSelects,
    SqlBufferResult,
    SqlLogOff,
    SqlMode,
    SqlNotes,
    SqlQuoteShowCreate,
    SqlSafeUpdates,
    SqlSelectLimit,
    SqlWarnings,
    SuperReadOnly,
    SystemTimeZone,
    TimeZone,
    Timestamp,
    TmpTableSize,
    TransactionIsolation,
    TransactionReadOnly,
    UniqueChecks,
    Version,
    VersionComment,
    WaitTimeout,
    WarningCount,
}

impl SysVar {
    /// All system variables in deterministic alphabetical order (for `SHOW VARIABLES`).
    pub const ALL: &'static [SysVar] = &[
        Self::ActivateAllRolesOnLogin,
        Self::AutoIncrementIncrement,
        Self::AutoIncrementOffset,
        Self::Autocommit,
        Self::BlockEncryptionMode,
        Self::CharacterSetClient,
        Self::CharacterSetConnection,
        Self::CharacterSetDatabase,
        Self::CharacterSetFilesystem,
        Self::CharacterSetResults,
        Self::CharacterSetServer,
        Self::CharacterSetSystem,
        Self::CollationConnection,
        Self::CollationDatabase,
        Self::CollationServer,
        Self::CompletionType,
        Self::CteMaxRecursionDepth,
        Self::DefaultCollationForUtf8mb4,
        Self::DefaultStorageEngine,
        Self::DefaultTmpStorageEngine,
        Self::DivPrecisionIncrement,
        Self::ErrorCount,
        Self::EventScheduler,
        Self::ExplicitDefaultsForTimestamp,
        Self::ForeignKeyChecks,
        Self::GroupConcatMaxLen,
        Self::HaveOpenssl,
        Self::HaveSsl,
        Self::Identity,
        Self::InformationSchemaStatsExpiry,
        Self::InnodbDeadlockDetect,
        Self::InnodbFilePerTable,
        Self::InnodbLockWaitTimeout,
        Self::InnodbStatsPersistent,
        Self::InnodbStrictMode,
        Self::InsertId,
        Self::InteractiveTimeout,
        Self::JoinBufferSize,
        Self::LastInsertId,
        Self::LcTimeNames,
        Self::License,
        Self::LocalInfile,
        Self::LockWaitTimeout,
        Self::LowerCaseTableNames,
        Self::MaxAllowedPacket,
        Self::MaxConnections,
        Self::MaxErrorCount,
        Self::MaxHeapTableSize,
        Self::MaxSpRecursionDepth,
        Self::NetBufferLength,
        Self::NetReadTimeout,
        Self::NetWriteTimeout,
        Self::OptimizerPruneLevel,
        Self::OptimizerSearchDepth,
        Self::OptimizerSwitch,
        Self::Port,
        Self::ProtocolVersion,
        Self::PseudoThreadId,
        Self::RandSeed1,
        Self::RandSeed2,
        Self::ReadOnly,
        Self::SecureFilePriv,
        Self::Socket,
        Self::SortBufferSize,
        Self::SqlAutoIsNull,
        Self::SqlBigSelects,
        Self::SqlBufferResult,
        Self::SqlLogOff,
        Self::SqlMode,
        Self::SqlNotes,
        Self::SqlQuoteShowCreate,
        Self::SqlSafeUpdates,
        Self::SqlSelectLimit,
        Self::SqlWarnings,
        Self::SuperReadOnly,
        Self::SystemTimeZone,
        Self::TimeZone,
        Self::Timestamp,
        Self::TmpTableSize,
        Self::TransactionIsolation,
        Self::TransactionReadOnly,
        Self::UniqueChecks,
        Self::Version,
        Self::VersionComment,
        Self::WaitTimeout,
        Self::WarningCount,
    ];

    /// Look up a system variable by SQL name (case-insensitive).
    ///
    /// Removed MySQL 5.7 names (`tx_isolation`, `tx_read_only`) intentionally
    /// return `None` so callers emit MySQL 1193.
    pub fn lookup(name: &str) -> Option<Self> {
        let lower = name.trim().to_ascii_lowercase();
        match lower.as_str() {
            "activate_all_roles_on_login" => Some(Self::ActivateAllRolesOnLogin),
            "auto_increment_increment" => Some(Self::AutoIncrementIncrement),
            "auto_increment_offset" => Some(Self::AutoIncrementOffset),
            "autocommit" => Some(Self::Autocommit),
            "block_encryption_mode" => Some(Self::BlockEncryptionMode),
            "character_set_client" => Some(Self::CharacterSetClient),
            "character_set_connection" => Some(Self::CharacterSetConnection),
            "character_set_database" => Some(Self::CharacterSetDatabase),
            "character_set_filesystem" => Some(Self::CharacterSetFilesystem),
            "character_set_results" => Some(Self::CharacterSetResults),
            "character_set_server" => Some(Self::CharacterSetServer),
            "character_set_system" => Some(Self::CharacterSetSystem),
            "collation_connection" => Some(Self::CollationConnection),
            "collation_database" => Some(Self::CollationDatabase),
            "collation_server" => Some(Self::CollationServer),
            "completion_type" => Some(Self::CompletionType),
            "cte_max_recursion_depth" => Some(Self::CteMaxRecursionDepth),
            "default_collation_for_utf8mb4" => Some(Self::DefaultCollationForUtf8mb4),
            "default_storage_engine" | "storage_engine" => Some(Self::DefaultStorageEngine),
            "default_tmp_storage_engine" => Some(Self::DefaultTmpStorageEngine),
            "div_precision_increment" => Some(Self::DivPrecisionIncrement),
            "error_count" => Some(Self::ErrorCount),
            "explicit_defaults_for_timestamp" => Some(Self::ExplicitDefaultsForTimestamp),
            "foreign_key_checks" => Some(Self::ForeignKeyChecks),
            "group_concat_max_len" => Some(Self::GroupConcatMaxLen),
            "have_openssl" => Some(Self::HaveOpenssl),
            "have_ssl" => Some(Self::HaveSsl),
            "identity" => Some(Self::Identity),
            "information_schema_stats_expiry" => Some(Self::InformationSchemaStatsExpiry),
            "innodb_deadlock_detect" => Some(Self::InnodbDeadlockDetect),
            "innodb_file_per_table" => Some(Self::InnodbFilePerTable),
            "innodb_lock_wait_timeout" => Some(Self::InnodbLockWaitTimeout),
            "innodb_stats_persistent" => Some(Self::InnodbStatsPersistent),
            "innodb_strict_mode" => Some(Self::InnodbStrictMode),
            "insert_id" => Some(Self::InsertId),
            "interactive_timeout" => Some(Self::InteractiveTimeout),
            "join_buffer_size" => Some(Self::JoinBufferSize),
            "last_insert_id" => Some(Self::LastInsertId),
            "lc_time_names" => Some(Self::LcTimeNames),
            "license" => Some(Self::License),
            "event_scheduler" => Some(Self::EventScheduler),
            "local_infile" => Some(Self::LocalInfile),
            "lock_wait_timeout" => Some(Self::LockWaitTimeout),
            "lower_case_table_names" => Some(Self::LowerCaseTableNames),
            "max_allowed_packet" => Some(Self::MaxAllowedPacket),
            "max_connections" => Some(Self::MaxConnections),
            "max_error_count" => Some(Self::MaxErrorCount),
            "max_heap_table_size" => Some(Self::MaxHeapTableSize),
            "max_sp_recursion_depth" => Some(Self::MaxSpRecursionDepth),
            "net_buffer_length" => Some(Self::NetBufferLength),
            "net_read_timeout" => Some(Self::NetReadTimeout),
            "net_write_timeout" => Some(Self::NetWriteTimeout),
            "optimizer_prune_level" => Some(Self::OptimizerPruneLevel),
            "optimizer_search_depth" => Some(Self::OptimizerSearchDepth),
            "optimizer_switch" => Some(Self::OptimizerSwitch),
            "port" => Some(Self::Port),
            "protocol_version" => Some(Self::ProtocolVersion),
            "pseudo_thread_id" => Some(Self::PseudoThreadId),
            "rand_seed1" => Some(Self::RandSeed1),
            "rand_seed2" => Some(Self::RandSeed2),
            "read_only" => Some(Self::ReadOnly),
            "secure_file_priv" => Some(Self::SecureFilePriv),
            "socket" => Some(Self::Socket),
            "sort_buffer_size" => Some(Self::SortBufferSize),
            "sql_auto_is_null" => Some(Self::SqlAutoIsNull),
            "sql_big_selects" => Some(Self::SqlBigSelects),
            "sql_buffer_result" => Some(Self::SqlBufferResult),
            "sql_log_off" => Some(Self::SqlLogOff),
            "sql_mode" => Some(Self::SqlMode),
            "sql_notes" => Some(Self::SqlNotes),
            "sql_quote_show_create" => Some(Self::SqlQuoteShowCreate),
            "sql_safe_updates" => Some(Self::SqlSafeUpdates),
            "sql_select_limit" => Some(Self::SqlSelectLimit),
            "sql_warnings" => Some(Self::SqlWarnings),
            "super_read_only" => Some(Self::SuperReadOnly),
            "system_time_zone" => Some(Self::SystemTimeZone),
            "time_zone" => Some(Self::TimeZone),
            "timestamp" => Some(Self::Timestamp),
            "tmp_table_size" => Some(Self::TmpTableSize),
            "transaction_isolation" => Some(Self::TransactionIsolation),
            "transaction_read_only" => Some(Self::TransactionReadOnly),
            "unique_checks" => Some(Self::UniqueChecks),
            "version" => Some(Self::Version),
            "version_comment" => Some(Self::VersionComment),
            "wait_timeout" => Some(Self::WaitTimeout),
            "warning_count" => Some(Self::WarningCount),
            _ => None,
        }
    }

    /// Static specification of this variable.
    pub const fn spec(self) -> SysVarSpec {
        use SysVarKind::*;
        use VarMutability::*;
        use VarScopeSpec::*;
        match self {
            Self::ActivateAllRolesOnLogin => SysVarSpec {
                name: "activate_all_roles_on_login",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::AutoIncrementIncrement => SysVarSpec {
                name: "auto_increment_increment",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 1, max: 65535 },
            },
            Self::AutoIncrementOffset => SysVarSpec {
                name: "auto_increment_offset",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 1, max: 65535 },
            },
            Self::Autocommit => SysVarSpec {
                name: "autocommit",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::BlockEncryptionMode => SysVarSpec {
                name: "block_encryption_mode",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::CharacterSetClient => SysVarSpec {
                name: "character_set_client",
                scope: Both,
                mutability: Dynamic,
                kind: Charset,
            },
            Self::CharacterSetConnection => SysVarSpec {
                name: "character_set_connection",
                scope: Both,
                mutability: Dynamic,
                kind: Charset,
            },
            Self::CharacterSetDatabase => SysVarSpec {
                name: "character_set_database",
                scope: Both,
                mutability: Dynamic,
                kind: Charset,
            },
            Self::CharacterSetFilesystem => SysVarSpec {
                name: "character_set_filesystem",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::CharacterSetResults => SysVarSpec {
                name: "character_set_results",
                scope: Both,
                mutability: Dynamic,
                kind: NullableCharset,
            },
            Self::CharacterSetServer => SysVarSpec {
                name: "character_set_server",
                scope: Both,
                mutability: Dynamic,
                kind: Charset,
            },
            Self::CharacterSetSystem => SysVarSpec {
                name: "character_set_system",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::CollationConnection => SysVarSpec {
                name: "collation_connection",
                scope: Both,
                mutability: Dynamic,
                kind: Collation,
            },
            Self::CollationDatabase => SysVarSpec {
                name: "collation_database",
                scope: Both,
                mutability: Dynamic,
                kind: Collation,
            },
            Self::CollationServer => SysVarSpec {
                name: "collation_server",
                scope: Both,
                mutability: Dynamic,
                kind: Collation,
            },
            Self::CompletionType => SysVarSpec {
                name: "completion_type",
                scope: Both,
                mutability: Dynamic,
                kind: CompletionType,
            },
            Self::CteMaxRecursionDepth => SysVarSpec {
                name: "cte_max_recursion_depth",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: 4_294_967_295,
                },
            },
            Self::DefaultCollationForUtf8mb4 => SysVarSpec {
                name: "default_collation_for_utf8mb4",
                scope: Both,
                mutability: Dynamic,
                kind: Collation,
            },
            Self::DefaultStorageEngine => SysVarSpec {
                name: "default_storage_engine",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::DefaultTmpStorageEngine => SysVarSpec {
                name: "default_tmp_storage_engine",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::DivPrecisionIncrement => SysVarSpec {
                name: "div_precision_increment",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 30 },
            },
            Self::ErrorCount => SysVarSpec {
                name: "error_count",
                scope: SessionOnly,
                mutability: ReadOnly,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::ExplicitDefaultsForTimestamp => SysVarSpec {
                name: "explicit_defaults_for_timestamp",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::ForeignKeyChecks => SysVarSpec {
                name: "foreign_key_checks",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::GroupConcatMaxLen => SysVarSpec {
                name: "group_concat_max_len",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 4,
                    max: u64::MAX,
                },
            },
            Self::HaveOpenssl => SysVarSpec {
                name: "have_openssl",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::HaveSsl => SysVarSpec {
                name: "have_ssl",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::Identity => SysVarSpec {
                name: "identity",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::InformationSchemaStatsExpiry => SysVarSpec {
                name: "information_schema_stats_expiry",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: 31_536_000,
                },
            },
            Self::InnodbDeadlockDetect => SysVarSpec {
                name: "innodb_deadlock_detect",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::InnodbFilePerTable => SysVarSpec {
                name: "innodb_file_per_table",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::InnodbLockWaitTimeout => SysVarSpec {
                name: "innodb_lock_wait_timeout",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: 1_073_741_824,
                },
            },
            Self::InnodbStatsPersistent => SysVarSpec {
                name: "innodb_stats_persistent",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::InnodbStrictMode => SysVarSpec {
                name: "innodb_strict_mode",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::InsertId => SysVarSpec {
                name: "insert_id",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::InteractiveTimeout => SysVarSpec {
                name: "interactive_timeout",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: 31_536_000,
                },
            },
            Self::JoinBufferSize => SysVarSpec {
                name: "join_buffer_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 128,
                    max: u64::MAX,
                },
            },
            Self::LastInsertId => SysVarSpec {
                name: "last_insert_id",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::LcTimeNames => SysVarSpec {
                name: "lc_time_names",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::License => SysVarSpec {
                name: "license",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::EventScheduler => SysVarSpec {
                name: "event_scheduler",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::LocalInfile => SysVarSpec {
                name: "local_infile",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::LockWaitTimeout => SysVarSpec {
                name: "lock_wait_timeout",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: 31_536_000,
                },
            },
            Self::LowerCaseTableNames => SysVarSpec {
                name: "lower_case_table_names",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Uint { min: 0, max: 2 },
            },
            Self::MaxAllowedPacket => SysVarSpec {
                name: "max_allowed_packet",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1024,
                    max: 1_073_741_824,
                },
            },
            Self::MaxConnections => SysVarSpec {
                name: "max_connections",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: 100_000,
                },
            },
            Self::MaxErrorCount => SysVarSpec {
                name: "max_error_count",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 65535 },
            },
            Self::MaxHeapTableSize => SysVarSpec {
                name: "max_heap_table_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 16384,
                    max: u64::MAX,
                },
            },
            Self::MaxSpRecursionDepth => SysVarSpec {
                name: "max_sp_recursion_depth",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 255 },
            },
            Self::NetBufferLength => SysVarSpec {
                name: "net_buffer_length",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1024,
                    max: 1_048_576,
                },
            },
            Self::NetReadTimeout => SysVarSpec {
                name: "net_read_timeout",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: 31_536_000,
                },
            },
            Self::NetWriteTimeout => SysVarSpec {
                name: "net_write_timeout",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: 31_536_000,
                },
            },
            Self::OptimizerPruneLevel => SysVarSpec {
                name: "optimizer_prune_level",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 1 },
            },
            Self::OptimizerSearchDepth => SysVarSpec {
                name: "optimizer_search_depth",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 62 },
            },
            Self::OptimizerSwitch => SysVarSpec {
                name: "optimizer_switch",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::Port => SysVarSpec {
                name: "port",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Uint { min: 0, max: 65535 },
            },
            Self::ProtocolVersion => SysVarSpec {
                name: "protocol_version",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Uint { min: 0, max: 255 },
            },
            Self::PseudoThreadId => SysVarSpec {
                name: "pseudo_thread_id",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::RandSeed1 => SysVarSpec {
                name: "rand_seed1",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::RandSeed2 => SysVarSpec {
                name: "rand_seed2",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::ReadOnly => SysVarSpec {
                name: "read_only",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Bool,
            },
            Self::SecureFilePriv => SysVarSpec {
                name: "secure_file_priv",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::Socket => SysVarSpec {
                name: "socket",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::SortBufferSize => SysVarSpec {
                name: "sort_buffer_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 32768,
                    max: u64::MAX,
                },
            },
            Self::SqlAutoIsNull => SysVarSpec {
                name: "sql_auto_is_null",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SqlBigSelects => SysVarSpec {
                name: "sql_big_selects",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SqlBufferResult => SysVarSpec {
                name: "sql_buffer_result",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SqlLogOff => SysVarSpec {
                name: "sql_log_off",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SqlMode => SysVarSpec {
                name: "sql_mode",
                scope: Both,
                mutability: Dynamic,
                kind: SqlMode,
            },
            Self::SqlNotes => SysVarSpec {
                name: "sql_notes",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SqlQuoteShowCreate => SysVarSpec {
                name: "sql_quote_show_create",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SqlSafeUpdates => SysVarSpec {
                name: "sql_safe_updates",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SqlSelectLimit => SysVarSpec {
                name: "sql_select_limit",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::SqlWarnings => SysVarSpec {
                name: "sql_warnings",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SuperReadOnly => SysVarSpec {
                name: "super_read_only",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Bool,
            },
            Self::SystemTimeZone => SysVarSpec {
                name: "system_time_zone",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::TimeZone => SysVarSpec {
                name: "time_zone",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::Timestamp => SysVarSpec {
                name: "timestamp",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: Timestamp,
            },
            Self::TmpTableSize => SysVarSpec {
                name: "tmp_table_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1024,
                    max: u64::MAX,
                },
            },
            Self::TransactionIsolation => SysVarSpec {
                name: "transaction_isolation",
                scope: Both,
                mutability: Dynamic,
                kind: IsolationLevel,
            },
            Self::TransactionReadOnly => SysVarSpec {
                name: "transaction_read_only",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::UniqueChecks => SysVarSpec {
                name: "unique_checks",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::Version => SysVarSpec {
                name: "version",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::VersionComment => SysVarSpec {
                name: "version_comment",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::WaitTimeout => SysVarSpec {
                name: "wait_timeout",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: 31_536_000,
                },
            },
            Self::WarningCount => SysVarSpec {
                name: "warning_count",
                scope: SessionOnly,
                mutability: ReadOnly,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
        }
    }

    /// Canonical lowercase SQL name.
    #[inline]
    pub const fn sql_name(self) -> &'static str {
        self.spec().name
    }

    /// SQL expression result type for `@@var` inside general expressions.
    pub const fn data_type(self) -> DataType {
        match self.spec().kind {
            SysVarKind::Bool => DataType::BigInt,
            SysVarKind::Uint { .. } => DataType::BigIntUnsigned,
            SysVarKind::Timestamp => DataType::Double,
            SysVarKind::String
            | SysVarKind::SqlMode
            | SysVarKind::Charset
            | SysVarKind::NullableCharset
            | SysVarKind::Collation
            | SysVarKind::IsolationLevel
            | SysVarKind::CompletionType => DataType::Varchar(255),
        }
    }

    /// Whether this variable can legally evaluate to `NULL`.
    pub const fn is_nullable(self) -> bool {
        matches!(self, Self::SecureFilePriv | Self::CharacterSetResults)
    }

    /// Whether this variable should appear in `SHOW GLOBAL VARIABLES` or
    /// `SHOW SESSION VARIABLES` (matches MySQL 8.0: `SESSION` lists all,
    /// `GLOBAL` excludes session-only variables).
    pub const fn visible_in_show(self, global: bool) -> bool {
        if global {
            !matches!(self.spec().scope, VarScopeSpec::SessionOnly)
        } else {
            // Session-only internal pseudo-vars (`identity`, `insert_id`, `last_insert_id`,
            // `pseudo_thread_id`, `rand_seed1`, `rand_seed2`, `timestamp`, `warning_count`,
            // `error_count`) are omitted from `SHOW VARIABLES` in MySQL 8.0.
            !matches!(self.spec().scope, VarScopeSpec::SessionOnly)
        }
    }

    /// Validate a read (`SELECT @@[scope.]var`) and return its effective scope.
    pub fn resolve_read_scope(
        self,
        explicit: Option<SysVarScope>,
    ) -> Result<SysVarScope, (u16, &'static str, String)> {
        let spec = self.spec();
        match (explicit, spec.scope) {
            (None, VarScopeSpec::GlobalOnly) => Ok(SysVarScope::Global),
            (None, VarScopeSpec::SessionOnly | VarScopeSpec::Both) => Ok(SysVarScope::Session),
            (Some(SysVarScope::Session), VarScopeSpec::GlobalOnly) => Err((
                1238,
                "HY000",
                format!("Variable '{}' is a GLOBAL variable", spec.name),
            )),
            (Some(SysVarScope::Global), VarScopeSpec::SessionOnly) => Err((
                1238,
                "HY000",
                format!("Variable '{}' is a SESSION variable", spec.name),
            )),
            (Some(s), _) => Ok(s),
        }
    }

    /// Validate a write (`SET [scope] var = ...`) and return its effective scope.
    pub fn resolve_write_scope(
        self,
        explicit: Option<SysVarScope>,
    ) -> Result<SysVarScope, (u16, &'static str, String)> {
        let spec = self.spec();
        if spec.mutability == VarMutability::ReadOnly {
            return Err((
                1238,
                "HY000",
                format!("Variable '{}' is a read only variable", spec.name),
            ));
        }
        match (explicit, spec.scope) {
            (Some(SysVarScope::Session) | None, VarScopeSpec::GlobalOnly) => Err((
                1229,
                "HY000",
                format!(
                    "Variable '{}' is a GLOBAL variable and should be set with SET GLOBAL",
                    spec.name
                ),
            )),
            (Some(SysVarScope::Global), VarScopeSpec::SessionOnly) => Err((
                1228,
                "HY000",
                format!(
                    "Variable '{}' is a SESSION variable and can't be used with SET GLOBAL",
                    spec.name
                ),
            )),
            (Some(s), _) => Ok(s),
            (None, _) => Ok(SysVarScope::Session),
        }
    }

    /// Default value for compatibility variables stored in the compat map.
    pub fn compat_default(self) -> Option<SysVarValue> {
        Some(match self {
            Self::BlockEncryptionMode => SysVarValue::String("aes-128-ecb".to_string()),
            Self::CharacterSetFilesystem => SysVarValue::String("binary".to_string()),
            Self::CharacterSetSystem => SysVarValue::String("utf8mb3".to_string()),
            Self::CteMaxRecursionDepth => SysVarValue::Uint(1000),
            Self::DefaultCollationForUtf8mb4 => {
                SysVarValue::String(CollationId::DEFAULT.sql_name().to_string())
            }
            Self::DefaultStorageEngine => SysVarValue::String("RooDB".to_string()),
            Self::DefaultTmpStorageEngine => SysVarValue::String("RooDB".to_string()),
            Self::DivPrecisionIncrement => SysVarValue::Uint(4),
            Self::ExplicitDefaultsForTimestamp => SysVarValue::Bool(true),
            Self::GroupConcatMaxLen => SysVarValue::Uint(1024),
            Self::InformationSchemaStatsExpiry => SysVarValue::Uint(86400),
            Self::InnodbFilePerTable => SysVarValue::Bool(true),
            Self::InnodbStatsPersistent => SysVarValue::Bool(true),
            Self::InnodbStrictMode => SysVarValue::Bool(true),
            Self::InteractiveTimeout => SysVarValue::Uint(28800),
            Self::JoinBufferSize => SysVarValue::Uint(262_144),
            Self::LcTimeNames => SysVarValue::String("en_US".to_string()),
            Self::License => SysVarValue::String("MIT".to_string()),
            Self::EventScheduler => SysVarValue::Bool(false),
            Self::LocalInfile => SysVarValue::Bool(false),
            Self::MaxAllowedPacket => SysVarValue::Uint(67_108_864),
            Self::MaxConnections => SysVarValue::Uint(151),
            Self::MaxHeapTableSize => SysVarValue::Uint(16_777_216),
            Self::MaxSpRecursionDepth => SysVarValue::Uint(0),
            Self::NetBufferLength => SysVarValue::Uint(16_384),
            Self::NetReadTimeout => SysVarValue::Uint(30),
            Self::NetWriteTimeout => SysVarValue::Uint(60),
            Self::OptimizerPruneLevel => SysVarValue::Uint(1),
            Self::OptimizerSearchDepth => SysVarValue::Uint(62),
            Self::OptimizerSwitch => SysVarValue::String(
                "index_merge=on,index_merge_union=on,index_merge_sort_union=on,\
                 index_merge_intersection=on,engine_condition_pushdown=on,\
                 index_condition_pushdown=on,mrr=on,mrr_cost_based=on,\
                 block_nested_loop=on,batched_key_access=off,materialization=on,\
                 semijoin=on,loosescan=on,firstmatch=on,duplicateweedout=on,\
                 subquery_materialization_cost_based=on,use_index_extensions=on,\
                 condition_fanout_filter=on,derived_merge=on"
                    .to_string(),
            ),
            Self::Port => SysVarValue::Uint(3307),
            Self::ProtocolVersion => SysVarValue::Uint(10),
            Self::Socket => SysVarValue::String("/tmp/roodb.sock".to_string()),
            Self::SortBufferSize => SysVarValue::Uint(262_144),
            Self::SqlAutoIsNull => SysVarValue::Bool(false),
            Self::SqlBigSelects => SysVarValue::Bool(true),
            Self::SqlBufferResult => SysVarValue::Bool(false),
            Self::SqlLogOff => SysVarValue::Bool(false),
            Self::SqlNotes => SysVarValue::Bool(true),
            Self::SqlQuoteShowCreate => SysVarValue::Bool(true),
            Self::SqlSafeUpdates => SysVarValue::Bool(false),
            Self::SqlSelectLimit => SysVarValue::Uint(u64::MAX),
            Self::SqlWarnings => SysVarValue::Bool(false),
            Self::TmpTableSize => SysVarValue::Uint(16_777_216),
            Self::UniqueChecks => SysVarValue::Bool(true),
            Self::WaitTimeout => SysVarValue::Uint(28800),
            _ => return None,
        })
    }

    /// Reserved key used to pass a live system variable value into `EvalCtx::vars`
    /// when a compiled query plan references `@@var` inside an expression.
    pub fn slot_key(scope: SysVarScope, var: SysVar) -> String {
        let tag = match scope {
            SysVarScope::Global => 'g',
            SysVarScope::Session => 's',
        };
        format!("\0sv:{tag}:{}", var.sql_name())
    }
}

/// Server-wide dynamic system variable defaults shared across all connections.
#[derive(Debug, Clone)]
pub struct GlobalSysVars {
    pub sql_mode: SqlMode,
    pub max_error_count: usize,
    pub auto_increment_increment: u64,
    pub auto_increment_offset: u64,
    pub collation_connection: CollationId,
    pub character_set_client: CharsetId,
    pub character_set_results: Option<CharsetId>,
    pub character_set_server: CharsetId,
    pub collation_server: CollationId,
    pub time_zone: String,
    pub compat: HashMap<SysVar, SysVarValue>,
}

impl Default for GlobalSysVars {
    fn default() -> Self {
        Self {
            sql_mode: SqlMode::DEFAULT,
            max_error_count: crate::sql::DEFAULT_MAX_ERROR_COUNT,
            auto_increment_increment: 1,
            auto_increment_offset: 1,
            collation_connection: CollationId::DEFAULT,
            character_set_client: CharsetId::Utf8mb4,
            character_set_results: Some(CharsetId::Utf8mb4),
            character_set_server: CharsetId::Utf8mb4,
            collation_server: CollationId::DEFAULT,
            time_zone: "SYSTEM".to_string(),
            compat: HashMap::new(),
        }
    }
}

impl GlobalSysVars {
    /// Read a compatibility variable's global value, falling back to its default.
    pub fn get_compat(&self, var: SysVar) -> SysVarValue {
        self.compat
            .get(&var)
            .cloned()
            .or_else(|| var.compat_default())
            .unwrap_or(SysVarValue::Null)
    }
}

/// One parsed item in a `SET` assignment list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedSetItem {
    /// `@user_var = <expr_sql>`
    UserVar { raw_name: String, expr_sql: String },
    /// `[GLOBAL|SESSION|LOCAL] name = <expr_sql>` or `@@[scope.]name = <expr_sql>`
    SysVar {
        explicit_scope: Option<SysVarScope>,
        name: String,
        expr_sql: String,
    },
}

/// Parse a `SET ...` statement's comma-separated assignment list into typed items.
///
/// Handles user variables (`@x`), system variables (`name`, `GLOBAL name`,
/// `SESSION name`, `LOCAL name`, `@@name`, `@@GLOBAL.name`, `@@SESSION.name`,
/// `@@LOCAL.name`, including optional spaces after `@@`), `=` and `:=`, and
/// sticky keyword scopes (`SET GLOBAL a = 1, b = 2`).
///
/// Returns `None` if the SQL does not start with `SET ` or is a special form
/// (`SET TRANSACTION`, `SET NAMES`, `SET CHARACTER SET`, `SET CHARSET`,
/// `SET PASSWORD`, `SET ROLE`, `SET DEFAULT ROLE`).
pub fn parse_set_assignments(sql: &str) -> Result<Option<Vec<ParsedSetItem>>, String> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let Some(after_set) = trimmed
        .get(..3)
        .filter(|s| s.eq_ignore_ascii_case("SET"))
        .map(|_| &trimmed[3..])
        .filter(|rest| rest.starts_with(char::is_whitespace))
        .map(str::trim_start)
    else {
        return Ok(None);
    };
    if after_set.is_empty() {
        return Err("You have an error in your SQL syntax near 'SET'".to_string());
    }
    // Special SET forms handled elsewhere.
    let first_word = after_set
        .split(|c: char| c.is_whitespace() || c == '(' || c == '=' || c == ':')
        .next()
        .unwrap_or("");
    if [
        "TRANSACTION",
        "NAMES",
        "CHARACTER",
        "CHARSET",
        "PASSWORD",
        "ROLE",
        "DEFAULT",
    ]
    .iter()
    .any(|kw| first_word.eq_ignore_ascii_case(kw))
    {
        return Ok(None);
    }

    let raw_items = split_top_level_commas(after_set);
    let mut items = Vec::with_capacity(raw_items.len());
    let mut sticky_scope: Option<SysVarScope> = None;

    for raw in raw_items {
        let part = raw.trim();
        if part.is_empty() {
            return Err("You have an error in your SQL syntax near ','".to_string());
        }
        let Some((lhs, rhs)) = split_assignment_op(part) else {
            return Err(format!(
                "You have an error in your SQL syntax near '{part}'"
            ));
        };
        let lhs = lhs.trim();
        let rhs = rhs.trim();
        if lhs.is_empty() || rhs.is_empty() {
            return Err(format!(
                "You have an error in your SQL syntax near '{part}'"
            ));
        }

        if let Some(after_at_at) = lhs.strip_prefix("@@") {
            let after_at_at = after_at_at.trim_start();
            let (explicit_scope, var_name) = if let Some((sc, nm)) = after_at_at.split_once('.') {
                let sc_trim = sc.trim();
                let scope = if sc_trim.eq_ignore_ascii_case("GLOBAL") {
                    SysVarScope::Global
                } else if sc_trim.eq_ignore_ascii_case("SESSION")
                    || sc_trim.eq_ignore_ascii_case("LOCAL")
                {
                    SysVarScope::Session
                } else {
                    return Err(format!("You have an error in your SQL syntax near '{lhs}'"));
                };
                (Some(scope), nm.trim())
            } else {
                (None, after_at_at)
            };
            let var_name = strip_backticks(var_name);
            if var_name.is_empty() {
                return Err(format!("You have an error in your SQL syntax near '{lhs}'"));
            }
            items.push(ParsedSetItem::SysVar {
                explicit_scope,
                name: var_name.to_string(),
                expr_sql: rhs.to_string(),
            });
        } else if lhs.starts_with('@') {
            items.push(ParsedSetItem::UserVar {
                raw_name: lhs.to_string(),
                expr_sql: rhs.to_string(),
            });
        } else {
            let (explicit_scope, var_name) = if let Some(rest) = strip_leading_kw(lhs, "GLOBAL") {
                sticky_scope = Some(SysVarScope::Global);
                (Some(SysVarScope::Global), rest)
            } else if let Some(rest) = strip_leading_kw(lhs, "SESSION") {
                sticky_scope = Some(SysVarScope::Session);
                (Some(SysVarScope::Session), rest)
            } else if let Some(rest) = strip_leading_kw(lhs, "LOCAL") {
                sticky_scope = Some(SysVarScope::Session);
                (Some(SysVarScope::Session), rest)
            } else {
                (sticky_scope, lhs)
            };
            let var_name = strip_backticks(var_name.trim());
            if var_name.is_empty() {
                return Err(format!("You have an error in your SQL syntax near '{lhs}'"));
            }
            items.push(ParsedSetItem::SysVar {
                explicit_scope,
                name: var_name.to_string(),
                expr_sql: rhs.to_string(),
            });
        }
    }

    Ok(Some(items))
}

fn strip_leading_kw<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let head = s.get(..kw.len())?;
    if !head.eq_ignore_ascii_case(kw) {
        return None;
    }
    let rest = &s[kw.len()..];
    if rest.starts_with(char::is_whitespace) {
        Some(rest.trim_start())
    } else {
        None
    }
}

fn strip_backticks(s: &str) -> &str {
    s.strip_prefix('`')
        .and_then(|inner| inner.strip_suffix('`'))
        .unwrap_or(s)
}

/// Split `s` on commas outside quotes and parentheses.
fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let bytes = s.as_bytes();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
        } else {
            match b {
                b'\'' | b'"' | b'`' => quote = Some(b),
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                b',' if depth == 0 => {
                    parts.push(&s[start..i]);
                    start = i + 1;
                }
                _ => {}
            }
        }
        i += 1;
    }
    parts.push(&s[start..]);
    parts
}

/// Split `lhs = rhs` or `lhs := rhs` at the first top-level `=` or `:=`.
fn split_assignment_op(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
        } else {
            match b {
                b'\'' | b'"' | b'`' => quote = Some(b),
                b':' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                    return Some((&s[..i], &s[i + 2..]));
                }
                b'=' => {
                    return Some((&s[..i], &s[i + 1..]));
                }
                _ => {}
            }
        }
        i += 1;
    }
    None
}

/// Parse a boolean system variable value (MySQL 8.0: `ON`/`OFF`/`TRUE`/`FALSE`/`1`/`0`).
pub fn parse_bool_sysvar(var_name: &str, raw: &str) -> Result<bool, (u16, &'static str, String)> {
    let trimmed = raw.trim().trim_matches(|c| c == '\'' || c == '"');
    match trimmed.to_ascii_uppercase().as_str() {
        "ON" | "TRUE" | "1" => Ok(true),
        "OFF" | "FALSE" | "0" => Ok(false),
        _ => Err((
            1231,
            "42000",
            format!("Variable '{var_name}' can't be set to the value of '{trimmed}'"),
        )),
    }
}

/// Parse an unsigned integer system variable value within `[min, max]`,
/// clamping with a warning note or rejecting non-integers with MySQL 1232.
pub fn parse_uint_sysvar(
    var_name: &str,
    raw: &str,
    min: u64,
    max: u64,
) -> Result<(u64, Option<String>), (u16, &'static str, String)> {
    let trimmed = raw.trim();
    if let Ok(v) = trimmed.parse::<i128>() {
        if v < min as i128 {
            return Ok((
                min,
                Some(format!("Truncated incorrect {var_name} value: '{trimmed}'")),
            ));
        }
        if v > max as i128 {
            return Ok((
                max,
                Some(format!("Truncated incorrect {var_name} value: '{trimmed}'")),
            ));
        }
        return Ok((v as u64, None));
    }
    Err((
        1232,
        "42000",
        format!("Incorrect argument type to variable '{var_name}'"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_sorted_and_roundtrip_lookup() {
        for pair in SysVar::ALL.windows(2) {
            assert!(
                pair[0].sql_name() < pair[1].sql_name(),
                "SysVar::ALL not strictly sorted: {} >= {}",
                pair[0].sql_name(),
                pair[1].sql_name()
            );
        }
        for &v in SysVar::ALL {
            assert_eq!(SysVar::lookup(v.sql_name()), Some(v));
            assert_eq!(SysVar::lookup(&v.sql_name().to_uppercase()), Some(v));
        }
        assert_eq!(SysVar::lookup("tx_isolation"), None);
        assert_eq!(SysVar::lookup("tx_read_only"), None);
        assert_eq!(SysVar::lookup("nonexistent_var"), None);
    }

    #[test]
    fn scope_and_mutability_checks() {
        // Global-only dynamic
        assert_eq!(
            SysVar::InnodbDeadlockDetect.resolve_read_scope(None),
            Ok(SysVarScope::Global)
        );
        assert_eq!(
            SysVar::InnodbDeadlockDetect
                .resolve_read_scope(Some(SysVarScope::Session))
                .unwrap_err()
                .0,
            1238
        );
        assert_eq!(
            SysVar::InnodbDeadlockDetect
                .resolve_write_scope(None)
                .unwrap_err()
                .0,
            1229
        );
        assert_eq!(
            SysVar::InnodbDeadlockDetect.resolve_write_scope(Some(SysVarScope::Global)),
            Ok(SysVarScope::Global)
        );

        // Session-only read-only
        assert_eq!(
            SysVar::WarningCount.resolve_read_scope(None),
            Ok(SysVarScope::Session)
        );
        assert_eq!(
            SysVar::WarningCount
                .resolve_read_scope(Some(SysVarScope::Global))
                .unwrap_err()
                .0,
            1238
        );
        assert_eq!(
            SysVar::WarningCount
                .resolve_write_scope(Some(SysVarScope::Session))
                .unwrap_err()
                .0,
            1238
        );

        // Session-only dynamic
        assert_eq!(
            SysVar::Timestamp
                .resolve_write_scope(Some(SysVarScope::Global))
                .unwrap_err()
                .0,
            1228
        );
        assert_eq!(
            SysVar::Timestamp.resolve_write_scope(None),
            Ok(SysVarScope::Session)
        );
    }

    #[test]
    fn parse_set_assignments_forms() {
        let items = parse_set_assignments(
            "SET @@ GLOBAL.autocommit = 1, @a := 'x,y', GLOBAL auto_increment_increment = 5, auto_increment_offset = 2",
        )
        .unwrap()
        .unwrap();
        assert_eq!(items.len(), 4);
        assert_eq!(
            items[0],
            ParsedSetItem::SysVar {
                explicit_scope: Some(SysVarScope::Global),
                name: "autocommit".to_string(),
                expr_sql: "1".to_string(),
            }
        );
        assert_eq!(
            items[1],
            ParsedSetItem::UserVar {
                raw_name: "@a".to_string(),
                expr_sql: "'x,y'".to_string(),
            }
        );
        assert_eq!(
            items[2],
            ParsedSetItem::SysVar {
                explicit_scope: Some(SysVarScope::Global),
                name: "auto_increment_increment".to_string(),
                expr_sql: "5".to_string(),
            }
        );
        assert_eq!(
            items[3],
            ParsedSetItem::SysVar {
                explicit_scope: Some(SysVarScope::Global),
                name: "auto_increment_offset".to_string(),
                expr_sql: "2".to_string(),
            }
        );

        assert!(parse_set_assignments("SET NAMES utf8mb4")
            .unwrap()
            .is_none());
        assert!(parse_set_assignments("SET ROLE ALL").unwrap().is_none());
    }
}
