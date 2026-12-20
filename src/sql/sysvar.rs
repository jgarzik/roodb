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
    /// Readable at both GLOBAL and SESSION scope, writable only at GLOBAL scope
    /// (`SET SESSION` fails with MySQL 1621 `ER_VARIABLE_IS_READONLY`).
    SessionReadOnly,
    Dynamic,
}

/// Value type & bounds of a system variable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SysVarKind {
    Bool,
    Uint { min: u64, max: u64 },
    String,
    Enum(&'static [&'static str]),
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
    AutomaticSpPrivileges,
    BackLog,
    Basedir,
    BigTables,
    BindAddress,
    BinlogFormat,
    BlockEncryptionMode,
    CharacterSetClient,
    CharacterSetConnection,
    CharacterSetDatabase,
    CharacterSetFilesystem,
    CharacterSetResults,
    CharacterSetServer,
    CharacterSetSystem,
    CharacterSetsDir,
    CollationConnection,
    CollationDatabase,
    CollationServer,
    CompletionType,
    ConcurrentInsert,
    ConnectionMemoryLimit,
    CteMaxRecursionDepth,
    Datadir,
    DefaultCollationForUtf8mb4,
    DefaultPasswordLifetime,
    DefaultStorageEngine,
    DefaultTmpStorageEngine,
    DefaultWeekFormat,
    DivPrecisionIncrement,
    EnforceGtidConsistency,
    ErrorCount,
    EventScheduler,
    ExpireLogsDays,
    ExplainFormat,
    ExternalUser,
    ExplicitDefaultsForTimestamp,
    ForeignKeyChecks,
    FtStopwordFile,
    GeneralLog,
    GeneralLogFile,
    GeneratedRandomPasswordLength,
    GroupConcatMaxLen,
    GtidExecuted,
    GtidMode,
    GtidNext,
    GtidPurged,
    HaveCrypt,
    HaveDynamicLoading,
    HaveGeometry,
    HaveOpenssl,
    HaveProfiling,
    HaveQueryCache,
    HaveSsl,
    HaveSymlink,
    HistogramGenerationMaxMemSize,
    HostCacheSize,
    Hostname,
    Identity,
    InformationSchemaStatsExpiry,
    InitConnect,
    InnodbBufferPoolSize,
    InnodbDeadlockDetect,
    InnodbDefaultRowFormat,
    InnodbFastShutdown,
    InnodbFilePerTable,
    InnodbLockWaitTimeout,
    InnodbPageSize,
    InnodbParallelReadThreads,
    InnodbStatsAutoRecalc,
    InnodbStatsPersistent,
    InnodbStatsPersistentSamplePages,
    InnodbStatsTransientSamplePages,
    InnodbStrictMode,
    InsertId,
    InteractiveTimeout,
    InternalTmpMemStorageEngine,
    JoinBufferSize,
    LastInsertId,
    LcMessages,
    LcMessagesDir,
    LcTimeNames,
    License,
    LocalInfile,
    LockWaitTimeout,
    LogBin,
    LogBinTrustFunctionCreators,
    LogBinTrustRoutineCreators,
    LogErrorServices,
    LogErrorVerbosity,
    LogOutput,
    LogReplicaUpdates,
    LogTimestamps,
    LongQueryTime,
    LowPriorityUpdates,
    LowerCaseTableNames,
    MasterInfoRepository,
    MaxAllowedPacket,
    MaxConnections,
    MaxErrorCount,
    MaxExecutionTime,
    MaxHeapTableSize,
    MaxJoinSize,
    MaxSpRecursionDepth,
    MaxUserConnections,
    MyisamSortBufferSize,
    NetBufferLength,
    NetReadTimeout,
    NetWriteTimeout,
    New,
    OfflineMode,
    OldAlterTable,
    OpenFilesLimit,
    OptimizerMaxSubgraphPairs,
    OptimizerPruneLevel,
    OptimizerSearchDepth,
    OptimizerSwitch,
    EndMarkersInJson,
    OptimizerTrace,
    OptimizerTraceMaxMemSize,
    ParserMaxMemSize,
    PartialRevokes,
    PidFile,
    PluginDir,
    Port,
    ProtocolCompressionAlgorithms,
    ProtocolVersion,
    ProxyUser,
    PseudoReplicaMode,
    PseudoThreadId,
    RandSeed1,
    RandSeed2,
    RangeOptimizerMaxMemSize,
    ReadBufferSize,
    ReadOnly,
    ReadRndBufferSize,
    RegexpStackLimit,
    RegexpTimeLimit,
    RelayLog,
    RelayLogBasename,
    RelayLogIndex,
    RelayLogInfoFile,
    RelayLogInfoRepository,
    SecureFilePriv,
    ServerId,
    ServerUuid,
    SessionTrackSchema,
    SessionTrackStateChange,
    SessionTrackSystemVariables,
    ShowCreateTableVerbosity,
    ShowOldTemporals,
    SkipNameResolve,
    SlowQueryLog,
    SlowQueryLogFile,
    Socket,
    SortBufferSize,
    SqlAutoIsNull,
    SqlBigSelects,
    SqlBufferResult,
    SqlGenerateInvisiblePrimaryKey,
    SqlLogBin,
    SqlLogOff,
    SqlMode,
    SqlNotes,
    SqlQuoteShowCreate,
    SqlRequirePrimaryKey,
    SqlSafeUpdates,
    SqlSelectLimit,
    SqlWarnings,
    SslCa,
    SslCert,
    SslCipher,
    SslCrl,
    SslCrlpath,
    SslKey,
    SuperReadOnly,
    SystemTimeZone,
    TableDefinitionCache,
    TableOpenCache,
    TableOpenCacheInstances,
    TemptableMaxRam,
    ThreadCacheSize,
    ThreadHandling,
    TimeZone,
    Timestamp,
    TlsVersion,
    TmpTableSize,
    Tmpdir,
    TransactionIsolation,
    TransactionReadOnly,
    UniqueChecks,
    UpdatableViewsWithLimit,
    Version,
    VersionComment,
    VersionCompileMachine,
    VersionCompileOs,
    WaitTimeout,
    WarningCount,
    WindowingUseHighPrecision,
    XaDetachOnPrepare,
}

impl SysVar {
    /// All system variables in deterministic alphabetical order (for `SHOW VARIABLES`).
    pub const ALL: &'static [SysVar] = &[
        Self::ActivateAllRolesOnLogin,
        Self::AutoIncrementIncrement,
        Self::AutoIncrementOffset,
        Self::Autocommit,
        Self::AutomaticSpPrivileges,
        Self::BackLog,
        Self::Basedir,
        Self::BigTables,
        Self::BindAddress,
        Self::BinlogFormat,
        Self::BlockEncryptionMode,
        Self::CharacterSetClient,
        Self::CharacterSetConnection,
        Self::CharacterSetDatabase,
        Self::CharacterSetFilesystem,
        Self::CharacterSetResults,
        Self::CharacterSetServer,
        Self::CharacterSetSystem,
        Self::CharacterSetsDir,
        Self::CollationConnection,
        Self::CollationDatabase,
        Self::CollationServer,
        Self::CompletionType,
        Self::ConcurrentInsert,
        Self::ConnectionMemoryLimit,
        Self::CteMaxRecursionDepth,
        Self::Datadir,
        Self::DefaultCollationForUtf8mb4,
        Self::DefaultPasswordLifetime,
        Self::DefaultStorageEngine,
        Self::DefaultTmpStorageEngine,
        Self::DefaultWeekFormat,
        Self::DivPrecisionIncrement,
        Self::EndMarkersInJson,
        Self::EnforceGtidConsistency,
        Self::ErrorCount,
        Self::EventScheduler,
        Self::ExpireLogsDays,
        Self::ExplainFormat,
        Self::ExplicitDefaultsForTimestamp,
        Self::ExternalUser,
        Self::ForeignKeyChecks,
        Self::FtStopwordFile,
        Self::GeneralLog,
        Self::GeneralLogFile,
        Self::GeneratedRandomPasswordLength,
        Self::GroupConcatMaxLen,
        Self::GtidExecuted,
        Self::GtidMode,
        Self::GtidNext,
        Self::GtidPurged,
        Self::HaveCrypt,
        Self::HaveDynamicLoading,
        Self::HaveGeometry,
        Self::HaveOpenssl,
        Self::HaveProfiling,
        Self::HaveQueryCache,
        Self::HaveSsl,
        Self::HaveSymlink,
        Self::HistogramGenerationMaxMemSize,
        Self::HostCacheSize,
        Self::Hostname,
        Self::Identity,
        Self::InformationSchemaStatsExpiry,
        Self::InitConnect,
        Self::InnodbBufferPoolSize,
        Self::InnodbDeadlockDetect,
        Self::InnodbDefaultRowFormat,
        Self::InnodbFastShutdown,
        Self::InnodbFilePerTable,
        Self::InnodbLockWaitTimeout,
        Self::InnodbPageSize,
        Self::InnodbParallelReadThreads,
        Self::InnodbStatsAutoRecalc,
        Self::InnodbStatsPersistent,
        Self::InnodbStatsPersistentSamplePages,
        Self::InnodbStatsTransientSamplePages,
        Self::InnodbStrictMode,
        Self::InsertId,
        Self::InteractiveTimeout,
        Self::InternalTmpMemStorageEngine,
        Self::JoinBufferSize,
        Self::LastInsertId,
        Self::LcMessages,
        Self::LcMessagesDir,
        Self::LcTimeNames,
        Self::License,
        Self::LocalInfile,
        Self::LockWaitTimeout,
        Self::LogBin,
        Self::LogBinTrustFunctionCreators,
        Self::LogBinTrustRoutineCreators,
        Self::LogErrorServices,
        Self::LogErrorVerbosity,
        Self::LogOutput,
        Self::LogReplicaUpdates,
        Self::LogTimestamps,
        Self::LongQueryTime,
        Self::LowPriorityUpdates,
        Self::LowerCaseTableNames,
        Self::MasterInfoRepository,
        Self::MaxAllowedPacket,
        Self::MaxConnections,
        Self::MaxErrorCount,
        Self::MaxExecutionTime,
        Self::MaxHeapTableSize,
        Self::MaxJoinSize,
        Self::MaxSpRecursionDepth,
        Self::MaxUserConnections,
        Self::MyisamSortBufferSize,
        Self::NetBufferLength,
        Self::NetReadTimeout,
        Self::NetWriteTimeout,
        Self::New,
        Self::OfflineMode,
        Self::OldAlterTable,
        Self::OpenFilesLimit,
        Self::OptimizerMaxSubgraphPairs,
        Self::OptimizerPruneLevel,
        Self::OptimizerSearchDepth,
        Self::OptimizerSwitch,
        Self::OptimizerTrace,
        Self::OptimizerTraceMaxMemSize,
        Self::ParserMaxMemSize,
        Self::PartialRevokes,
        Self::PidFile,
        Self::PluginDir,
        Self::Port,
        Self::ProtocolCompressionAlgorithms,
        Self::ProtocolVersion,
        Self::ProxyUser,
        Self::PseudoReplicaMode,
        Self::PseudoThreadId,
        Self::RandSeed1,
        Self::RandSeed2,
        Self::RangeOptimizerMaxMemSize,
        Self::ReadBufferSize,
        Self::ReadOnly,
        Self::ReadRndBufferSize,
        Self::RegexpStackLimit,
        Self::RegexpTimeLimit,
        Self::RelayLog,
        Self::RelayLogBasename,
        Self::RelayLogIndex,
        Self::RelayLogInfoFile,
        Self::RelayLogInfoRepository,
        Self::SecureFilePriv,
        Self::ServerId,
        Self::ServerUuid,
        Self::SessionTrackSchema,
        Self::SessionTrackStateChange,
        Self::SessionTrackSystemVariables,
        Self::ShowCreateTableVerbosity,
        Self::ShowOldTemporals,
        Self::SkipNameResolve,
        Self::SlowQueryLog,
        Self::SlowQueryLogFile,
        Self::Socket,
        Self::SortBufferSize,
        Self::SqlAutoIsNull,
        Self::SqlBigSelects,
        Self::SqlBufferResult,
        Self::SqlGenerateInvisiblePrimaryKey,
        Self::SqlLogBin,
        Self::SqlLogOff,
        Self::SqlMode,
        Self::SqlNotes,
        Self::SqlQuoteShowCreate,
        Self::SqlRequirePrimaryKey,
        Self::SqlSafeUpdates,
        Self::SqlSelectLimit,
        Self::SqlWarnings,
        Self::SslCa,
        Self::SslCert,
        Self::SslCipher,
        Self::SslCrl,
        Self::SslCrlpath,
        Self::SslKey,
        Self::SuperReadOnly,
        Self::SystemTimeZone,
        Self::TableDefinitionCache,
        Self::TableOpenCache,
        Self::TableOpenCacheInstances,
        Self::TemptableMaxRam,
        Self::ThreadCacheSize,
        Self::ThreadHandling,
        Self::TimeZone,
        Self::Timestamp,
        Self::TlsVersion,
        Self::TmpTableSize,
        Self::Tmpdir,
        Self::TransactionIsolation,
        Self::TransactionReadOnly,
        Self::UniqueChecks,
        Self::UpdatableViewsWithLimit,
        Self::Version,
        Self::VersionComment,
        Self::VersionCompileMachine,
        Self::VersionCompileOs,
        Self::WaitTimeout,
        Self::WarningCount,
        Self::WindowingUseHighPrecision,
        Self::XaDetachOnPrepare,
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
            "automatic_sp_privileges" => Some(Self::AutomaticSpPrivileges),
            "back_log" => Some(Self::BackLog),
            "basedir" => Some(Self::Basedir),
            "big_tables" => Some(Self::BigTables),
            "bind_address" => Some(Self::BindAddress),
            "binlog_format" => Some(Self::BinlogFormat),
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
            "concurrent_insert" => Some(Self::ConcurrentInsert),
            "cte_max_recursion_depth" => Some(Self::CteMaxRecursionDepth),
            "datadir" => Some(Self::Datadir),
            "default_collation_for_utf8mb4" => Some(Self::DefaultCollationForUtf8mb4),
            "default_password_lifetime" => Some(Self::DefaultPasswordLifetime),
            "default_storage_engine" | "storage_engine" => Some(Self::DefaultStorageEngine),
            "default_tmp_storage_engine" => Some(Self::DefaultTmpStorageEngine),
            "default_week_format" => Some(Self::DefaultWeekFormat),
            "div_precision_increment" => Some(Self::DivPrecisionIncrement),
            "error_count" => Some(Self::ErrorCount),
            "event_scheduler" => Some(Self::EventScheduler),
            "explain_format" => Some(Self::ExplainFormat),
            "external_user" => Some(Self::ExternalUser),
            "explicit_defaults_for_timestamp" => Some(Self::ExplicitDefaultsForTimestamp),
            "foreign_key_checks" => Some(Self::ForeignKeyChecks),
            "generated_random_password_length" => Some(Self::GeneratedRandomPasswordLength),
            "group_concat_max_len" => Some(Self::GroupConcatMaxLen),
            "have_crypt" => Some(Self::HaveCrypt),
            "have_dynamic_loading" => Some(Self::HaveDynamicLoading),
            "have_geometry" => Some(Self::HaveGeometry),
            "have_openssl" => Some(Self::HaveOpenssl),
            "have_profiling" => Some(Self::HaveProfiling),
            "have_query_cache" => Some(Self::HaveQueryCache),
            "have_ssl" => Some(Self::HaveSsl),
            "have_symlink" => Some(Self::HaveSymlink),
            "histogram_generation_max_mem_size" => Some(Self::HistogramGenerationMaxMemSize),
            "identity" => Some(Self::Identity),
            "information_schema_stats_expiry" => Some(Self::InformationSchemaStatsExpiry),
            "innodb_deadlock_detect" => Some(Self::InnodbDeadlockDetect),
            "innodb_default_row_format" => Some(Self::InnodbDefaultRowFormat),
            "innodb_file_per_table" => Some(Self::InnodbFilePerTable),
            "innodb_lock_wait_timeout" => Some(Self::InnodbLockWaitTimeout),
            "innodb_page_size" => Some(Self::InnodbPageSize),
            "innodb_stats_auto_recalc" => Some(Self::InnodbStatsAutoRecalc),
            "innodb_stats_persistent" => Some(Self::InnodbStatsPersistent),
            "innodb_stats_persistent_sample_pages" => Some(Self::InnodbStatsPersistentSamplePages),
            "innodb_stats_transient_sample_pages" => Some(Self::InnodbStatsTransientSamplePages),
            "innodb_strict_mode" => Some(Self::InnodbStrictMode),
            "insert_id" => Some(Self::InsertId),
            "interactive_timeout" => Some(Self::InteractiveTimeout),
            "internal_tmp_mem_storage_engine" => Some(Self::InternalTmpMemStorageEngine),
            "join_buffer_size" => Some(Self::JoinBufferSize),
            "last_insert_id" => Some(Self::LastInsertId),
            "lc_messages" => Some(Self::LcMessages),
            "lc_messages_dir" => Some(Self::LcMessagesDir),
            "lc_time_names" => Some(Self::LcTimeNames),
            "license" => Some(Self::License),
            "local_infile" => Some(Self::LocalInfile),
            "lock_wait_timeout" => Some(Self::LockWaitTimeout),
            "log_bin" => Some(Self::LogBin),
            "long_query_time" => Some(Self::LongQueryTime),
            "low_priority_updates" => Some(Self::LowPriorityUpdates),
            "lower_case_table_names" => Some(Self::LowerCaseTableNames),
            "max_allowed_packet" => Some(Self::MaxAllowedPacket),
            "max_connections" => Some(Self::MaxConnections),
            "max_error_count" => Some(Self::MaxErrorCount),
            "max_heap_table_size" => Some(Self::MaxHeapTableSize),
            "max_sp_recursion_depth" => Some(Self::MaxSpRecursionDepth),
            "max_user_connections" => Some(Self::MaxUserConnections),
            "myisam_sort_buffer_size" => Some(Self::MyisamSortBufferSize),
            "net_buffer_length" => Some(Self::NetBufferLength),
            "net_read_timeout" => Some(Self::NetReadTimeout),
            "net_write_timeout" => Some(Self::NetWriteTimeout),
            "offline_mode" => Some(Self::OfflineMode),
            "optimizer_prune_level" => Some(Self::OptimizerPruneLevel),
            "optimizer_search_depth" => Some(Self::OptimizerSearchDepth),
            "optimizer_switch" => Some(Self::OptimizerSwitch),
            "partial_revokes" => Some(Self::PartialRevokes),
            "port" => Some(Self::Port),
            "protocol_version" => Some(Self::ProtocolVersion),
            "proxy_user" => Some(Self::ProxyUser),
            "pseudo_thread_id" => Some(Self::PseudoThreadId),
            "rand_seed1" => Some(Self::RandSeed1),
            "rand_seed2" => Some(Self::RandSeed2),
            "range_optimizer_max_mem_size" => Some(Self::RangeOptimizerMaxMemSize),
            "read_only" => Some(Self::ReadOnly),
            "regexp_stack_limit" => Some(Self::RegexpStackLimit),
            "regexp_time_limit" => Some(Self::RegexpTimeLimit),
            "secure_file_priv" => Some(Self::SecureFilePriv),
            "server_id" => Some(Self::ServerId),
            "server_uuid" => Some(Self::ServerUuid),
            "show_old_temporals" => Some(Self::ShowOldTemporals),
            "slow_query_log" => Some(Self::SlowQueryLog),
            "slow_query_log_file" => Some(Self::SlowQueryLogFile),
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
            "ssl_ca" => Some(Self::SslCa),
            "ssl_cert" => Some(Self::SslCert),
            "ssl_crl" => Some(Self::SslCrl),
            "ssl_key" => Some(Self::SslKey),
            "super_read_only" => Some(Self::SuperReadOnly),
            "system_time_zone" => Some(Self::SystemTimeZone),
            "temptable_max_ram" => Some(Self::TemptableMaxRam),
            "thread_handling" => Some(Self::ThreadHandling),
            "time_zone" => Some(Self::TimeZone),
            "timestamp" => Some(Self::Timestamp),
            "tmp_table_size" => Some(Self::TmpTableSize),
            "transaction_isolation" => Some(Self::TransactionIsolation),
            "transaction_read_only" => Some(Self::TransactionReadOnly),
            "unique_checks" => Some(Self::UniqueChecks),
            "updatable_views_with_limit" => Some(Self::UpdatableViewsWithLimit),
            "version" => Some(Self::Version),
            "version_comment" => Some(Self::VersionComment),
            "version_compile_machine" => Some(Self::VersionCompileMachine),
            "version_compile_os" => Some(Self::VersionCompileOs),
            "wait_timeout" => Some(Self::WaitTimeout),
            "warning_count" => Some(Self::WarningCount),
            "windowing_use_high_precision" => Some(Self::WindowingUseHighPrecision),
            "enforce_gtid_consistency" => Some(Self::EnforceGtidConsistency),
            "general_log" => Some(Self::GeneralLog),
            "general_log_file" => Some(Self::GeneralLogFile),
            "gtid_mode" => Some(Self::GtidMode),
            "host_cache_size" => Some(Self::HostCacheSize),
            "innodb_buffer_pool_size" => Some(Self::InnodbBufferPoolSize),
            "innodb_fast_shutdown" => Some(Self::InnodbFastShutdown),
            "innodb_parallel_read_threads" => Some(Self::InnodbParallelReadThreads),
            "log_bin_trust_function_creators" => Some(Self::LogBinTrustFunctionCreators),
            "log_error_verbosity" => Some(Self::LogErrorVerbosity),
            "log_output" => Some(Self::LogOutput),
            "log_timestamps" => Some(Self::LogTimestamps),
            "max_execution_time" => Some(Self::MaxExecutionTime),
            "max_join_size" => Some(Self::MaxJoinSize),
            "open_files_limit" => Some(Self::OpenFilesLimit),
            "optimizer_max_subgraph_pairs" => Some(Self::OptimizerMaxSubgraphPairs),
            "optimizer_trace_max_mem_size" => Some(Self::OptimizerTraceMaxMemSize),
            "pid_file" => Some(Self::PidFile),
            "plugin_dir" => Some(Self::PluginDir),
            "protocol_compression_algorithms" => Some(Self::ProtocolCompressionAlgorithms),
            "skip_name_resolve" => Some(Self::SkipNameResolve),
            "ssl_cipher" => Some(Self::SslCipher),
            "ssl_crlpath" => Some(Self::SslCrlpath),
            "table_definition_cache" => Some(Self::TableDefinitionCache),
            "table_open_cache" => Some(Self::TableOpenCache),
            "table_open_cache_instances" => Some(Self::TableOpenCacheInstances),
            "xa_detach_on_prepare" => Some(Self::XaDetachOnPrepare),
            "character_sets_dir" => Some(Self::CharacterSetsDir),
            "connection_memory_limit" => Some(Self::ConnectionMemoryLimit),
            "expire_logs_days" => Some(Self::ExpireLogsDays),
            "gtid_next" => Some(Self::GtidNext),
            "log_error_services" => Some(Self::LogErrorServices),
            "log_replica_updates" | "log_slave_updates" => Some(Self::LogReplicaUpdates),
            "master_info_repository" => Some(Self::MasterInfoRepository),
            "new" => Some(Self::New),
            "end_markers_in_json" => Some(Self::EndMarkersInJson),
            "optimizer_trace" => Some(Self::OptimizerTrace),
            "pseudo_replica_mode" | "pseudo_slave_mode" => Some(Self::PseudoReplicaMode),
            "relay_log" => Some(Self::RelayLog),
            "relay_log_basename" => Some(Self::RelayLogBasename),
            "relay_log_index" => Some(Self::RelayLogIndex),
            "relay_log_info_file" => Some(Self::RelayLogInfoFile),
            "relay_log_info_repository" => Some(Self::RelayLogInfoRepository),
            "session_track_system_variables" => Some(Self::SessionTrackSystemVariables),
            "sql_log_bin" => Some(Self::SqlLogBin),
            "thread_cache_size" => Some(Self::ThreadCacheSize),
            "tls_version" => Some(Self::TlsVersion),
            "tmpdir" => Some(Self::Tmpdir),
            "ft_stopword_file" => Some(Self::FtStopwordFile),
            "gtid_executed" => Some(Self::GtidExecuted),
            "gtid_purged" => Some(Self::GtidPurged),
            "hostname" => Some(Self::Hostname),
            "init_connect" => Some(Self::InitConnect),
            "log_bin_trust_routine_creators" => Some(Self::LogBinTrustRoutineCreators),
            "old_alter_table" => Some(Self::OldAlterTable),
            "parser_max_mem_size" => Some(Self::ParserMaxMemSize),
            "read_buffer_size" => Some(Self::ReadBufferSize),
            "read_rnd_buffer_size" => Some(Self::ReadRndBufferSize),
            "session_track_schema" => Some(Self::SessionTrackSchema),
            "session_track_state_change" => Some(Self::SessionTrackStateChange),
            "show_create_table_verbosity" => Some(Self::ShowCreateTableVerbosity),
            "sql_generate_invisible_primary_key" => Some(Self::SqlGenerateInvisiblePrimaryKey),
            "sql_require_primary_key" => Some(Self::SqlRequirePrimaryKey),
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
            Self::AutomaticSpPrivileges => SysVarSpec {
                name: "automatic_sp_privileges",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::BackLog => SysVarSpec {
                name: "back_log",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Uint { min: 1, max: 65535 },
            },
            Self::BindAddress => SysVarSpec {
                name: "bind_address",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::ExternalUser => SysVarSpec {
                name: "external_user",
                scope: SessionOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::ProxyUser => SysVarSpec {
                name: "proxy_user",
                scope: SessionOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::UpdatableViewsWithLimit => SysVarSpec {
                name: "updatable_views_with_limit",
                scope: Both,
                mutability: Dynamic,
                kind: SysVarKind::Enum(&["NO", "YES"]),
            },
            Self::Basedir => SysVarSpec {
                name: "basedir",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::BigTables => SysVarSpec {
                name: "big_tables",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::BinlogFormat => SysVarSpec {
                name: "binlog_format",
                scope: Both,
                mutability: Dynamic,
                kind: String,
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
            Self::ConcurrentInsert => SysVarSpec {
                name: "concurrent_insert",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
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
            Self::Datadir => SysVarSpec {
                name: "datadir",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::DefaultCollationForUtf8mb4 => SysVarSpec {
                name: "default_collation_for_utf8mb4",
                scope: Both,
                mutability: Dynamic,
                kind: Collation,
            },
            Self::DefaultPasswordLifetime => SysVarSpec {
                name: "default_password_lifetime",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 65535 },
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
            Self::DefaultWeekFormat => SysVarSpec {
                name: "default_week_format",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 7 },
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
            Self::ExplainFormat => SysVarSpec {
                name: "explain_format",
                scope: Both,
                mutability: Dynamic,
                kind: String,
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
            Self::GeneratedRandomPasswordLength => SysVarSpec {
                name: "generated_random_password_length",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 5, max: 255 },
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
            Self::HaveCrypt => SysVarSpec {
                name: "have_crypt",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::HaveDynamicLoading => SysVarSpec {
                name: "have_dynamic_loading",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::HaveGeometry => SysVarSpec {
                name: "have_geometry",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::HaveOpenssl => SysVarSpec {
                name: "have_openssl",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::HaveProfiling => SysVarSpec {
                name: "have_profiling",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::HaveQueryCache => SysVarSpec {
                name: "have_query_cache",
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
            Self::HaveSymlink => SysVarSpec {
                name: "have_symlink",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::HistogramGenerationMaxMemSize => SysVarSpec {
                name: "histogram_generation_max_mem_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1_000_000,
                    max: u64::MAX,
                },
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
            Self::InnodbDefaultRowFormat => SysVarSpec {
                name: "innodb_default_row_format",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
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
            Self::InnodbPageSize => SysVarSpec {
                name: "innodb_page_size",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Uint {
                    min: 4096,
                    max: 65536,
                },
            },
            Self::InnodbStatsAutoRecalc => SysVarSpec {
                name: "innodb_stats_auto_recalc",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::InnodbStatsPersistent => SysVarSpec {
                name: "innodb_stats_persistent",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::InnodbStatsPersistentSamplePages => SysVarSpec {
                name: "innodb_stats_persistent_sample_pages",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: u64::MAX,
                },
            },
            Self::InnodbStatsTransientSamplePages => SysVarSpec {
                name: "innodb_stats_transient_sample_pages",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: u64::MAX,
                },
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
            Self::InternalTmpMemStorageEngine => SysVarSpec {
                name: "internal_tmp_mem_storage_engine",
                scope: Both,
                mutability: Dynamic,
                kind: String,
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
            Self::LcMessages => SysVarSpec {
                name: "lc_messages",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::LcMessagesDir => SysVarSpec {
                name: "lc_messages_dir",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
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
            Self::LogBin => SysVarSpec {
                name: "log_bin",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Bool,
            },
            Self::LongQueryTime => SysVarSpec {
                name: "long_query_time",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: 31_536_000,
                },
            },
            Self::LowPriorityUpdates => SysVarSpec {
                name: "low_priority_updates",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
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
                mutability: VarMutability::SessionReadOnly,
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
            Self::MaxUserConnections => SysVarSpec {
                name: "max_user_connections",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: 4_294_967_295,
                },
            },
            Self::MyisamSortBufferSize => SysVarSpec {
                name: "myisam_sort_buffer_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 4096,
                    max: u64::MAX,
                },
            },
            Self::NetBufferLength => SysVarSpec {
                name: "net_buffer_length",
                scope: Both,
                mutability: VarMutability::SessionReadOnly,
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
            Self::OfflineMode => SysVarSpec {
                name: "offline_mode",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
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
            Self::PartialRevokes => SysVarSpec {
                name: "partial_revokes",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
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
            Self::RangeOptimizerMaxMemSize => SysVarSpec {
                name: "range_optimizer_max_mem_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::ReadOnly => SysVarSpec {
                name: "read_only",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::RegexpStackLimit => SysVarSpec {
                name: "regexp_stack_limit",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: 2_147_483_647,
                },
            },
            Self::RegexpTimeLimit => SysVarSpec {
                name: "regexp_time_limit",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: 2_147_483_647,
                },
            },
            Self::SecureFilePriv => SysVarSpec {
                name: "secure_file_priv",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::ServerId => SysVarSpec {
                name: "server_id",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: 4_294_967_295,
                },
            },
            Self::ServerUuid => SysVarSpec {
                name: "server_uuid",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::ShowOldTemporals => SysVarSpec {
                name: "show_old_temporals",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SlowQueryLog => SysVarSpec {
                name: "slow_query_log",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SlowQueryLogFile => SysVarSpec {
                name: "slow_query_log_file",
                scope: GlobalOnly,
                mutability: Dynamic,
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
            Self::SslCa => SysVarSpec {
                name: "ssl_ca",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::SslCert => SysVarSpec {
                name: "ssl_cert",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::SslCrl => SysVarSpec {
                name: "ssl_crl",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::SslKey => SysVarSpec {
                name: "ssl_key",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::SuperReadOnly => SysVarSpec {
                name: "super_read_only",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SystemTimeZone => SysVarSpec {
                name: "system_time_zone",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::TemptableMaxRam => SysVarSpec {
                name: "temptable_max_ram",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 2_097_152,
                    max: u64::MAX,
                },
            },
            Self::ThreadHandling => SysVarSpec {
                name: "thread_handling",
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
            Self::VersionCompileMachine => SysVarSpec {
                name: "version_compile_machine",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::VersionCompileOs => SysVarSpec {
                name: "version_compile_os",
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
            Self::WindowingUseHighPrecision => SysVarSpec {
                name: "windowing_use_high_precision",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::EnforceGtidConsistency => SysVarSpec {
                name: "enforce_gtid_consistency",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
            },
            Self::GeneralLog => SysVarSpec {
                name: "general_log",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::GeneralLogFile => SysVarSpec {
                name: "general_log_file",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
            },
            Self::GtidMode => SysVarSpec {
                name: "gtid_mode",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::HostCacheSize => SysVarSpec {
                name: "host_cache_size",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 65536 },
            },
            Self::InnodbBufferPoolSize => SysVarSpec {
                name: "innodb_buffer_pool_size",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Uint {
                    min: 5_242_880,
                    max: u64::MAX,
                },
            },
            Self::InnodbFastShutdown => SysVarSpec {
                name: "innodb_fast_shutdown",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 2 },
            },
            Self::InnodbParallelReadThreads => SysVarSpec {
                name: "innodb_parallel_read_threads",
                scope: Both,
                mutability: Dynamic,
                kind: Uint { min: 1, max: 256 },
            },
            Self::LogBinTrustFunctionCreators => SysVarSpec {
                name: "log_bin_trust_function_creators",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::LogErrorVerbosity => SysVarSpec {
                name: "log_error_verbosity",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint { min: 1, max: 3 },
            },
            Self::LogOutput => SysVarSpec {
                name: "log_output",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
            },
            Self::LogTimestamps => SysVarSpec {
                name: "log_timestamps",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
            },
            Self::MaxExecutionTime => SysVarSpec {
                name: "max_execution_time",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: 4_294_967_295,
                },
            },
            Self::MaxJoinSize => SysVarSpec {
                name: "max_join_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: u64::MAX,
                },
            },
            Self::OpenFilesLimit => SysVarSpec {
                name: "open_files_limit",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::OptimizerMaxSubgraphPairs => SysVarSpec {
                name: "optimizer_max_subgraph_pairs",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::OptimizerTraceMaxMemSize => SysVarSpec {
                name: "optimizer_trace_max_mem_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 0,
                    max: u64::MAX,
                },
            },
            Self::PidFile => SysVarSpec {
                name: "pid_file",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::PluginDir => SysVarSpec {
                name: "plugin_dir",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::ProtocolCompressionAlgorithms => SysVarSpec {
                name: "protocol_compression_algorithms",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
            },
            Self::SkipNameResolve => SysVarSpec {
                name: "skip_name_resolve",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Bool,
            },
            Self::SslCipher => SysVarSpec {
                name: "ssl_cipher",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::SslCrlpath => SysVarSpec {
                name: "ssl_crlpath",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::TableDefinitionCache => SysVarSpec {
                name: "table_definition_cache",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 400,
                    max: 524_288,
                },
            },
            Self::TableOpenCache => SysVarSpec {
                name: "table_open_cache",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: 524_288,
                },
            },
            Self::XaDetachOnPrepare => SysVarSpec {
                name: "xa_detach_on_prepare",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::CharacterSetsDir => SysVarSpec {
                name: "character_sets_dir",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::ConnectionMemoryLimit => SysVarSpec {
                name: "connection_memory_limit",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 2_097_152,
                    max: u64::MAX,
                },
            },
            Self::ExpireLogsDays => SysVarSpec {
                name: "expire_logs_days",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 99 },
            },
            Self::GtidNext => SysVarSpec {
                name: "gtid_next",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: String,
            },
            Self::LogErrorServices => SysVarSpec {
                name: "log_error_services",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
            },
            Self::LogReplicaUpdates => SysVarSpec {
                name: "log_replica_updates",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Bool,
            },
            Self::MasterInfoRepository => SysVarSpec {
                name: "master_info_repository",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::New => SysVarSpec {
                name: "new",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::EndMarkersInJson => SysVarSpec {
                name: "end_markers_in_json",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::OptimizerTrace => SysVarSpec {
                name: "optimizer_trace",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::PseudoReplicaMode => SysVarSpec {
                name: "pseudo_replica_mode",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::RelayLog => SysVarSpec {
                name: "relay_log",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::RelayLogBasename => SysVarSpec {
                name: "relay_log_basename",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::RelayLogIndex => SysVarSpec {
                name: "relay_log_index",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::RelayLogInfoFile => SysVarSpec {
                name: "relay_log_info_file",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::RelayLogInfoRepository => SysVarSpec {
                name: "relay_log_info_repository",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::SessionTrackSystemVariables => SysVarSpec {
                name: "session_track_system_variables",
                scope: Both,
                mutability: Dynamic,
                kind: String,
            },
            Self::SqlLogBin => SysVarSpec {
                name: "sql_log_bin",
                scope: SessionOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::TableOpenCacheInstances => SysVarSpec {
                name: "table_open_cache_instances",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: Uint { min: 1, max: 64 },
            },
            Self::ThreadCacheSize => SysVarSpec {
                name: "thread_cache_size",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Uint { min: 0, max: 16384 },
            },
            Self::TlsVersion => SysVarSpec {
                name: "tls_version",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::Tmpdir => SysVarSpec {
                name: "tmpdir",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::FtStopwordFile => SysVarSpec {
                name: "ft_stopword_file",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::GtidExecuted => SysVarSpec {
                name: "gtid_executed",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::GtidPurged => SysVarSpec {
                name: "gtid_purged",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
            },
            Self::Hostname => SysVarSpec {
                name: "hostname",
                scope: GlobalOnly,
                mutability: ReadOnly,
                kind: String,
            },
            Self::InitConnect => SysVarSpec {
                name: "init_connect",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: String,
            },
            Self::LogBinTrustRoutineCreators => SysVarSpec {
                name: "log_bin_trust_routine_creators",
                scope: GlobalOnly,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::OldAlterTable => SysVarSpec {
                name: "old_alter_table",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::ParserMaxMemSize => SysVarSpec {
                name: "parser_max_mem_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 10_000_000,
                    max: u64::MAX,
                },
            },
            Self::ReadBufferSize => SysVarSpec {
                name: "read_buffer_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 8192,
                    max: 2_147_483_647,
                },
            },
            Self::ReadRndBufferSize => SysVarSpec {
                name: "read_rnd_buffer_size",
                scope: Both,
                mutability: Dynamic,
                kind: Uint {
                    min: 1,
                    max: 2_147_483_647,
                },
            },
            Self::SessionTrackSchema => SysVarSpec {
                name: "session_track_schema",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SessionTrackStateChange => SysVarSpec {
                name: "session_track_state_change",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::ShowCreateTableVerbosity => SysVarSpec {
                name: "show_create_table_verbosity",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SqlGenerateInvisiblePrimaryKey => SysVarSpec {
                name: "sql_generate_invisible_primary_key",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
            },
            Self::SqlRequirePrimaryKey => SysVarSpec {
                name: "sql_require_primary_key",
                scope: Both,
                mutability: Dynamic,
                kind: Bool,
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
            | SysVarKind::Enum(_)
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
        matches!(
            self,
            Self::SecureFilePriv
                | Self::CharacterSetResults
                | Self::SslCrl
                | Self::SslCrlpath
                | Self::ExternalUser
                | Self::ProxyUser
        )
    }

    /// Whether this variable should appear in `SHOW GLOBAL VARIABLES` or
    /// `SHOW SESSION VARIABLES` (matches MySQL 8.0: `SESSION` lists all,
    /// `GLOBAL` excludes session-only variables).
    pub const fn visible_in_show(self, global: bool) -> bool {
        if global {
            !matches!(self.spec().scope, VarScopeSpec::SessionOnly)
        } else {
            true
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
            Self::AutomaticSpPrivileges => SysVarValue::Bool(true),
            Self::BackLog => SysVarValue::Uint(151),
            Self::BigTables => SysVarValue::Bool(false),
            Self::BinlogFormat => SysVarValue::String("ROW".to_string()),
            Self::BlockEncryptionMode => SysVarValue::String("aes-128-ecb".to_string()),
            Self::CharacterSetFilesystem => SysVarValue::String("binary".to_string()),
            Self::CharacterSetSystem => SysVarValue::String("utf8mb3".to_string()),
            Self::ConcurrentInsert => SysVarValue::String("AUTO".to_string()),
            Self::CteMaxRecursionDepth => SysVarValue::Uint(1000),
            Self::DefaultCollationForUtf8mb4 => {
                SysVarValue::String(CollationId::DEFAULT.sql_name().to_string())
            }
            Self::DefaultPasswordLifetime => SysVarValue::Uint(0),
            Self::DefaultStorageEngine => SysVarValue::String("RooDB".to_string()),
            Self::DefaultTmpStorageEngine => SysVarValue::String("RooDB".to_string()),
            Self::DefaultWeekFormat => SysVarValue::Uint(0),
            Self::DivPrecisionIncrement => SysVarValue::Uint(4),
            Self::EventScheduler => SysVarValue::Bool(false),
            Self::ExplainFormat => SysVarValue::String("TRADITIONAL".to_string()),
            Self::ExplicitDefaultsForTimestamp => SysVarValue::Bool(true),
            Self::GeneratedRandomPasswordLength => SysVarValue::Uint(20),
            Self::GroupConcatMaxLen => SysVarValue::Uint(1024),
            Self::HistogramGenerationMaxMemSize => SysVarValue::Uint(20_000_000),
            Self::InformationSchemaStatsExpiry => SysVarValue::Uint(86400),
            Self::InnodbDefaultRowFormat => SysVarValue::String("dynamic".to_string()),
            Self::InnodbFilePerTable => SysVarValue::Bool(true),
            Self::InnodbPageSize => SysVarValue::Uint(16384),
            Self::InnodbStatsAutoRecalc => SysVarValue::Bool(true),
            Self::InnodbStatsPersistent => SysVarValue::Bool(true),
            Self::InnodbStatsPersistentSamplePages => SysVarValue::Uint(20),
            Self::InnodbStatsTransientSamplePages => SysVarValue::Uint(8),
            Self::InnodbStrictMode => SysVarValue::Bool(true),
            Self::InteractiveTimeout => SysVarValue::Uint(28800),
            Self::InternalTmpMemStorageEngine => SysVarValue::String("TempTable".to_string()),
            Self::JoinBufferSize => SysVarValue::Uint(262_144),
            Self::LcMessages => SysVarValue::String("en_US".to_string()),
            Self::LcMessagesDir => SysVarValue::String(String::new()),
            Self::LcTimeNames => SysVarValue::String("en_US".to_string()),
            Self::License => SysVarValue::String("MIT".to_string()),
            Self::LocalInfile => SysVarValue::Bool(false),
            Self::LongQueryTime => SysVarValue::Uint(10),
            Self::LowPriorityUpdates => SysVarValue::Bool(false),
            Self::MaxAllowedPacket => SysVarValue::Uint(67_108_864),
            Self::MaxConnections => SysVarValue::Uint(151),
            Self::MaxHeapTableSize => SysVarValue::Uint(16_777_216),
            Self::MaxSpRecursionDepth => SysVarValue::Uint(0),
            Self::MaxUserConnections => SysVarValue::Uint(0),
            Self::MyisamSortBufferSize => SysVarValue::Uint(8_388_608),
            Self::NetBufferLength => SysVarValue::Uint(16_384),
            Self::NetReadTimeout => SysVarValue::Uint(30),
            Self::NetWriteTimeout => SysVarValue::Uint(60),
            Self::OfflineMode => SysVarValue::Bool(false),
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
            Self::PartialRevokes => SysVarValue::Bool(false),
            Self::ProtocolVersion => SysVarValue::Uint(10),
            Self::RangeOptimizerMaxMemSize => SysVarValue::Uint(8_388_608),
            Self::RegexpStackLimit => SysVarValue::Uint(8_000_000),
            Self::RegexpTimeLimit => SysVarValue::Uint(32),
            Self::ServerId => SysVarValue::Uint(1),
            Self::ShowOldTemporals => SysVarValue::Bool(false),
            Self::SlowQueryLog => SysVarValue::Bool(false),
            Self::SlowQueryLogFile => SysVarValue::String(String::new()),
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
            Self::SslCa | Self::SslCert | Self::SslKey => SysVarValue::String(String::new()),
            Self::SslCrl | Self::SslCrlpath | Self::ExternalUser | Self::ProxyUser => {
                SysVarValue::Null
            }
            Self::UpdatableViewsWithLimit => SysVarValue::String("YES".to_string()),
            Self::TemptableMaxRam => SysVarValue::Uint(1_073_741_824),
            Self::ThreadHandling => SysVarValue::String("one-thread-per-connection".to_string()),
            Self::TmpTableSize => SysVarValue::Uint(16_777_216),
            Self::UniqueChecks => SysVarValue::Bool(true),
            Self::WaitTimeout => SysVarValue::Uint(28800),
            Self::WindowingUseHighPrecision => SysVarValue::Bool(true),
            Self::EnforceGtidConsistency => SysVarValue::String("OFF".to_string()),
            Self::GeneralLog => SysVarValue::Bool(false),
            Self::GeneralLogFile => SysVarValue::String("general.log".to_string()),
            Self::GtidMode => SysVarValue::String("OFF".to_string()),
            Self::HostCacheSize => SysVarValue::Uint(279),
            Self::InnodbBufferPoolSize => SysVarValue::Uint(134_217_728),
            Self::InnodbFastShutdown => SysVarValue::Uint(1),
            Self::InnodbParallelReadThreads => SysVarValue::Uint(4),
            Self::LogBinTrustFunctionCreators => SysVarValue::Bool(true),
            Self::LogErrorVerbosity => SysVarValue::Uint(2),
            Self::LogOutput => SysVarValue::String("FILE".to_string()),
            Self::LogTimestamps => SysVarValue::String("UTC".to_string()),
            Self::MaxExecutionTime => SysVarValue::Uint(0),
            Self::MaxJoinSize => SysVarValue::Uint(u64::MAX),
            Self::OpenFilesLimit => SysVarValue::Uint(5000),
            Self::OptimizerMaxSubgraphPairs => SysVarValue::Uint(100_000),
            Self::OptimizerTraceMaxMemSize => SysVarValue::Uint(1_048_576),
            Self::PidFile | Self::PluginDir | Self::SslCipher => {
                SysVarValue::String(String::new())
            }
            Self::ProtocolCompressionAlgorithms => {
                SysVarValue::String("zlib,zstd,uncompressed".to_string())
            }
            Self::SkipNameResolve => SysVarValue::Bool(true),
            Self::TableDefinitionCache => SysVarValue::Uint(2000),
            Self::TableOpenCache => SysVarValue::Uint(4000),
            Self::TableOpenCacheInstances => SysVarValue::Uint(16),
            Self::XaDetachOnPrepare => SysVarValue::Bool(true),
            Self::ReadOnly | Self::SuperReadOnly => SysVarValue::Bool(false),
            Self::CharacterSetsDir
            | Self::RelayLog
            | Self::RelayLogBasename
            | Self::RelayLogIndex => SysVarValue::String(String::new()),
            Self::ConnectionMemoryLimit => SysVarValue::Uint(u64::MAX),
            Self::ExpireLogsDays => SysVarValue::Uint(0),
            Self::GtidNext => SysVarValue::String("AUTOMATIC".to_string()),
            Self::LogErrorServices => {
                SysVarValue::String("log_filter_internal; log_sink_internal".to_string())
            }
            Self::LogReplicaUpdates => SysVarValue::Bool(true),
            Self::MasterInfoRepository | Self::RelayLogInfoRepository => {
                SysVarValue::String("TABLE".to_string())
            }
            Self::New => SysVarValue::Bool(false),
            Self::EndMarkersInJson => SysVarValue::Bool(false),
            Self::OptimizerTrace => SysVarValue::String("enabled=off,one_line=off".to_string()),
            Self::PseudoReplicaMode => SysVarValue::Bool(false),
            Self::RelayLogInfoFile => SysVarValue::String("relay-log.info".to_string()),
            Self::FtStopwordFile => SysVarValue::String("(built-in)".to_string()),
            Self::GtidExecuted | Self::GtidPurged | Self::InitConnect => {
                SysVarValue::String(String::new())
            }
            Self::Hostname => SysVarValue::String("localhost".to_string()),
            Self::LogBinTrustRoutineCreators
            | Self::OldAlterTable
            | Self::SessionTrackStateChange
            | Self::ShowCreateTableVerbosity
            | Self::SqlGenerateInvisiblePrimaryKey
            | Self::SqlRequirePrimaryKey => SysVarValue::Bool(false),
            Self::SessionTrackSchema => SysVarValue::Bool(true),
            Self::ParserMaxMemSize => SysVarValue::Uint(u64::MAX),
            Self::ReadBufferSize => SysVarValue::Uint(131_072),
            Self::ReadRndBufferSize => SysVarValue::Uint(262_144),
            Self::SessionTrackSystemVariables => SysVarValue::String(
                "time_zone,autocommit,character_set_client,character_set_results,character_set_connection"
                    .to_string(),
            ),
            Self::SqlLogBin => SysVarValue::Bool(true),
            Self::ThreadCacheSize => SysVarValue::Uint(9),
            Self::TlsVersion => SysVarValue::String("TLSv1.2,TLSv1.3".to_string()),
            Self::Tmpdir => SysVarValue::String("/tmp".to_string()),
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
            let var_name_raw = var_name.trim();
            if !var_name_raw.starts_with('`')
                && (var_name_raw.contains('.') || var_name_raw.starts_with('@'))
            {
                return Err(format!(
                    "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near '{part}' at line 1"
                ));
            }
            let var_name = strip_backticks(var_name_raw);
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
            format!("Variable '{var_name}' can't be set to the value of '{raw}'"),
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

    #[test]
    fn all_sysvars_sorted_and_roundtrip() {
        let mut prev: Option<&str> = None;
        for &v in SysVar::ALL {
            let name = v.sql_name();
            if let Some(p) = prev {
                assert!(p < name, "SysVar::ALL not strictly sorted: {p} >= {name}");
            }
            prev = Some(name);
            assert_eq!(SysVar::lookup(name), Some(v));
        }
        // Capability probes must be GlobalOnly + ReadOnly
        for v in [
            SysVar::Basedir,
            SysVar::Datadir,
            SysVar::HaveDynamicLoading,
            SysVar::HaveProfiling,
            SysVar::LogBin,
            SysVar::ServerUuid,
            SysVar::VersionCompileMachine,
            SysVar::VersionCompileOs,
        ] {
            let spec = v.spec();
            assert_eq!(spec.scope, VarScopeSpec::GlobalOnly);
            assert_eq!(spec.mutability, VarMutability::ReadOnly);
        }
    }
}
