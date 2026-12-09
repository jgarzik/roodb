//! MySQL-compatible privilege system, lock-free ACL cache, and compile-time
//! authorization proof token.
//!
//! Implements privilege types and checking at four levels:
//! - Global: `*.*` - all databases, tables, and routines
//! - Database: `db.*` - all tables and routines in a database
//! - Table: `db.table` - a specific table or view
//! - Routine: `PROCEDURE db.name` / `FUNCTION db.name` - a specific stored routine
//!
//! Concurrency architecture:
//! - [`AclStore`] holds an `AtomicU64` generation counter (stays in Shared L1
//!   cache state across all cores on reads) and an `RwLock<Arc<AclSnapshot>>`
//!   only touched when the generation changes (rare auth DDL / `FLUSH PRIVILEGES`).
//! - Each connection session caches a pre-flattened [`EffectivePrivileges`]
//!   tagged with the generation it was compiled from. Hot-path checks execute
//!   one `AtomicU64::load(Acquire)` and `u64` bitmask test (~2 ns, zero locks,
//!   zero `Arc` refcount bouncing).
//! - Any auth DDL commit bumps `generation` immediately across leader and
//!   replicas, giving instant privilege revocation on the next statement.
//! - [`Authorized`] is a zero-sized unforgeable proof token constructible only
//!   inside this module via [`EffectivePrivileges::authorize`] or
//!   [`EffectivePrivileges::authorize_unprivileged`].

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bitflags::bitflags;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::catalog::system_tables::{
    SYSTEM_GRANTS, SYSTEM_ROLES, SYSTEM_ROLE_GRANTS, SYSTEM_USERS,
};
use crate::executor::Datum;
use crate::storage::StorageEngine;

/// A canonical MySQL account or role identifier: `'user'@'host'`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AccountId {
    pub user: String,
    pub host: String,
}

impl AccountId {
    /// Create an account identifier. Host is normalized to lowercase as in MySQL.
    pub fn new(user: impl Into<String>, host: impl Into<String>) -> Self {
        Self {
            user: user.into(),
            host: host.into().to_ascii_lowercase(),
        }
    }

    /// Default wildcard account `'user'@'%'`.
    pub fn with_any_host(user: impl Into<String>) -> Self {
        Self::new(user, "%")
    }

    /// The bootstrap superuser account `'root'@'%'`.
    pub fn root() -> Self {
        Self::new("root", "%")
    }

    /// Format as MySQL SQL account syntax `'user'@'host'`.
    pub fn format_sql(&self) -> String {
        format!(
            "'{}'@'{}'",
            self.user.replace('\'', "''"),
            self.host.replace('\'', "''")
        )
    }
}

impl fmt::Display for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.user, self.host)
    }
}

/// Security context mode for views, stored procedures, and stored functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum SqlSecurity {
    /// Execute with the privileges of the object's `DEFINER`.
    #[default]
    Definer,
    /// Execute with the privileges of the calling session (`INVOKER`).
    Invoker,
}

impl SqlSecurity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Definer => "DEFINER",
            Self::Invoker => "INVOKER",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        if s.eq_ignore_ascii_case("DEFINER") {
            Some(Self::Definer)
        } else if s.eq_ignore_ascii_case("INVOKER") {
            Some(Self::Invoker)
        } else {
            None
        }
    }
}

/// Stored routine kind for routine-level grants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RoutineKind {
    Procedure,
    Function,
}

impl RoutineKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Procedure => "PROCEDURE",
            Self::Function => "FUNCTION",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        if s.eq_ignore_ascii_case("PROCEDURE") {
            Some(Self::Procedure)
        } else if s.eq_ignore_ascii_case("FUNCTION") {
            Some(Self::Function)
        } else {
            None
        }
    }
}

/// Persisted default-role configuration for a user account (`SET DEFAULT ROLE`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum DefaultRoles {
    /// No roles activated automatically on login.
    #[default]
    None,
    /// All granted roles activated automatically on login.
    All,
    /// Specific granted roles activated automatically on login.
    List(Vec<AccountId>),
}

bitflags! {
    /// MySQL 8.0 static privileges stored in a single 64-bit mask for O(1) checks.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
    pub struct StaticPrivs: u64 {
        const SELECT             = 1 << 0;
        const INSERT             = 1 << 1;
        const UPDATE             = 1 << 2;
        const DELETE             = 1 << 3;
        const CREATE             = 1 << 4;
        const DROP               = 1 << 5;
        const RELOAD             = 1 << 6;
        const SHUTDOWN           = 1 << 7;
        const PROCESS            = 1 << 8;
        const FILE               = 1 << 9;
        const REFERENCES         = 1 << 10;
        const INDEX              = 1 << 11;
        const ALTER              = 1 << 12;
        const SHOW_DATABASES     = 1 << 13;
        const SUPER              = 1 << 14;
        const CREATE_TMP_TABLE   = 1 << 15;
        const LOCK_TABLES        = 1 << 16;
        const EXECUTE            = 1 << 17;
        const REPL_SLAVE         = 1 << 18;
        const REPL_CLIENT        = 1 << 19;
        const CREATE_VIEW        = 1 << 20;
        const SHOW_VIEW          = 1 << 21;
        const CREATE_ROUTINE     = 1 << 22;
        const ALTER_ROUTINE      = 1 << 23;
        const CREATE_USER        = 1 << 24;
        const EVENT              = 1 << 25;
        const TRIGGER            = 1 << 26;
        const CREATE_TABLESPACE  = 1 << 27;
        const GRANT_OPTION       = 1 << 28;

        /// All static privileges valid at global (`*.*`) level (excluding `GRANT_OPTION`).
        const ALL_GLOBAL = Self::SELECT.bits()
            | Self::INSERT.bits()
            | Self::UPDATE.bits()
            | Self::DELETE.bits()
            | Self::CREATE.bits()
            | Self::DROP.bits()
            | Self::RELOAD.bits()
            | Self::SHUTDOWN.bits()
            | Self::PROCESS.bits()
            | Self::FILE.bits()
            | Self::REFERENCES.bits()
            | Self::INDEX.bits()
            | Self::ALTER.bits()
            | Self::SHOW_DATABASES.bits()
            | Self::SUPER.bits()
            | Self::CREATE_TMP_TABLE.bits()
            | Self::LOCK_TABLES.bits()
            | Self::EXECUTE.bits()
            | Self::REPL_SLAVE.bits()
            | Self::REPL_CLIENT.bits()
            | Self::CREATE_VIEW.bits()
            | Self::SHOW_VIEW.bits()
            | Self::CREATE_ROUTINE.bits()
            | Self::ALTER_ROUTINE.bits()
            | Self::CREATE_USER.bits()
            | Self::EVENT.bits()
            | Self::TRIGGER.bits()
            | Self::CREATE_TABLESPACE.bits();

        /// All static privileges valid at database (`db.*`) level (excluding `GRANT_OPTION`).
        const ALL_DATABASE = Self::SELECT.bits()
            | Self::INSERT.bits()
            | Self::UPDATE.bits()
            | Self::DELETE.bits()
            | Self::CREATE.bits()
            | Self::DROP.bits()
            | Self::REFERENCES.bits()
            | Self::INDEX.bits()
            | Self::ALTER.bits()
            | Self::CREATE_TMP_TABLE.bits()
            | Self::LOCK_TABLES.bits()
            | Self::CREATE_VIEW.bits()
            | Self::SHOW_VIEW.bits()
            | Self::CREATE_ROUTINE.bits()
            | Self::ALTER_ROUTINE.bits()
            | Self::EXECUTE.bits()
            | Self::EVENT.bits()
            | Self::TRIGGER.bits();

        /// All static privileges valid at table (`db.table`) level (excluding `GRANT_OPTION`).
        const ALL_TABLE = Self::SELECT.bits()
            | Self::INSERT.bits()
            | Self::UPDATE.bits()
            | Self::DELETE.bits()
            | Self::CREATE.bits()
            | Self::DROP.bits()
            | Self::REFERENCES.bits()
            | Self::INDEX.bits()
            | Self::ALTER.bits()
            | Self::CREATE_VIEW.bits()
            | Self::SHOW_VIEW.bits()
            | Self::TRIGGER.bits();

        /// All static privileges valid at routine (`PROCEDURE|FUNCTION db.name`) level.
        const ALL_ROUTINE = Self::EXECUTE.bits() | Self::ALTER_ROUTINE.bits();

        /// Any non-`GRANT_OPTION` static privilege (used for object visibility checks).
        const ANY_NON_GRANT = Self::ALL_GLOBAL.bits();

        /// Privileges where holding at least one (alongside `SELECT`) satisfies a
        /// locking read (`SELECT ... FOR UPDATE` / `FOR SHARE`).
        const LOCKING_READ_ANY = Self::UPDATE.bits()
            | Self::DELETE.bits()
            | Self::LOCK_TABLES.bits();
    }
}

bitflags! {
    /// MySQL 8.0 dynamic global privileges.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
    pub struct DynamicPrivs: u64 {
        const CONNECTION_ADMIN           = 1 << 0;
        const SYSTEM_VARIABLES_ADMIN     = 1 << 1;
        const SESSION_VARIABLES_ADMIN    = 1 << 2;
        const ROLE_ADMIN                 = 1 << 3;
        const SET_USER_ID                = 1 << 4;
        const FLUSH_OPTIMIZER_COSTS      = 1 << 5;
        const FLUSH_STATUS               = 1 << 6;
        const FLUSH_TABLES               = 1 << 7;
        const FLUSH_USER_RESOURCES       = 1 << 8;
        const BACKUP_ADMIN               = 1 << 9;
        const BINLOG_ADMIN               = 1 << 10;
        const ENCRYPTION_KEY_ADMIN       = 1 << 11;
        const GROUP_REPLICATION_ADMIN    = 1 << 12;
        const PERSIST_RO_VARIABLES_ADMIN = 1 << 13;
        const REPLICATION_SLAVE_ADMIN    = 1 << 14;
        const RESOURCE_GROUP_ADMIN       = 1 << 15;
        const RESOURCE_GROUP_USER        = 1 << 16;
        const SERVICE_CONNECTION_ADMIN   = 1 << 17;
        const SHOW_ROUTINE               = 1 << 18;
        const SYSTEM_USER                = 1 << 19;
        const XA_RECOVER_ADMIN           = 1 << 20;

        const ALL_DYNAMIC = Self::CONNECTION_ADMIN.bits()
            | Self::SYSTEM_VARIABLES_ADMIN.bits()
            | Self::SESSION_VARIABLES_ADMIN.bits()
            | Self::ROLE_ADMIN.bits()
            | Self::SET_USER_ID.bits()
            | Self::FLUSH_OPTIMIZER_COSTS.bits()
            | Self::FLUSH_STATUS.bits()
            | Self::FLUSH_TABLES.bits()
            | Self::FLUSH_USER_RESOURCES.bits()
            | Self::BACKUP_ADMIN.bits()
            | Self::BINLOG_ADMIN.bits()
            | Self::ENCRYPTION_KEY_ADMIN.bits()
            | Self::GROUP_REPLICATION_ADMIN.bits()
            | Self::PERSIST_RO_VARIABLES_ADMIN.bits()
            | Self::REPLICATION_SLAVE_ADMIN.bits()
            | Self::RESOURCE_GROUP_ADMIN.bits()
            | Self::RESOURCE_GROUP_USER.bits()
            | Self::SERVICE_CONNECTION_ADMIN.bits()
            | Self::SHOW_ROUTINE.bits()
            | Self::SYSTEM_USER.bits()
            | Self::XA_RECOVER_ADMIN.bits();
    }
}

/// Privilege types supported by RooDB (MySQL 8.0 static + dynamic privileges).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Privilege {
    /// Full access at the target level (`ALL` / `ALL PRIVILEGES`)
    All,
    /// No privileges (`USAGE` synonym)
    Usage,
    // Static privileges
    Select,
    Insert,
    Update,
    Delete,
    Create,
    Drop,
    Reload,
    Shutdown,
    Process,
    File,
    References,
    Index,
    Alter,
    ShowDatabases,
    Super,
    CreateTemporaryTables,
    LockTables,
    Execute,
    ReplicationSlave,
    ReplicationClient,
    CreateView,
    ShowView,
    CreateRoutine,
    AlterRoutine,
    CreateUser,
    Event,
    Trigger,
    CreateTablespace,
    GrantOption,
    // Dynamic privileges (global *.* only)
    ConnectionAdmin,
    SystemVariablesAdmin,
    SessionVariablesAdmin,
    RoleAdmin,
    SetUserId,
    FlushOptimizerCosts,
    FlushStatus,
    FlushTables,
    FlushUserResources,
    BackupAdmin,
    BinlogAdmin,
    EncryptionKeyAdmin,
    GroupReplicationAdmin,
    PersistRoVariablesAdmin,
    ReplicationSlaveAdmin,
    ResourceGroupAdmin,
    ResourceGroupUser,
    ServiceConnectionAdmin,
    ShowRoutine,
    SystemUser,
    XaRecoverAdmin,
}

impl Privilege {
    /// All static privileges in canonical MySQL `SHOW GRANTS` display order.
    pub const ALL_STATIC: &'static [Privilege] = &[
        Privilege::Select,
        Privilege::Insert,
        Privilege::Update,
        Privilege::Delete,
        Privilege::Create,
        Privilege::Drop,
        Privilege::Reload,
        Privilege::Shutdown,
        Privilege::Process,
        Privilege::File,
        Privilege::References,
        Privilege::Index,
        Privilege::Alter,
        Privilege::ShowDatabases,
        Privilege::Super,
        Privilege::CreateTemporaryTables,
        Privilege::LockTables,
        Privilege::Execute,
        Privilege::ReplicationSlave,
        Privilege::ReplicationClient,
        Privilege::CreateView,
        Privilege::ShowView,
        Privilege::CreateRoutine,
        Privilege::AlterRoutine,
        Privilege::CreateUser,
        Privilege::Event,
        Privilege::Trigger,
        Privilege::CreateTablespace,
    ];

    /// All dynamic privileges in canonical display order.
    pub const ALL_DYNAMIC: &'static [Privilege] = &[
        Privilege::BackupAdmin,
        Privilege::BinlogAdmin,
        Privilege::ConnectionAdmin,
        Privilege::EncryptionKeyAdmin,
        Privilege::FlushOptimizerCosts,
        Privilege::FlushStatus,
        Privilege::FlushTables,
        Privilege::FlushUserResources,
        Privilege::GroupReplicationAdmin,
        Privilege::PersistRoVariablesAdmin,
        Privilege::ReplicationSlaveAdmin,
        Privilege::ResourceGroupAdmin,
        Privilege::ResourceGroupUser,
        Privilege::RoleAdmin,
        Privilege::ServiceConnectionAdmin,
        Privilege::SessionVariablesAdmin,
        Privilege::SetUserId,
        Privilege::ShowRoutine,
        Privilege::SystemUser,
        Privilege::SystemVariablesAdmin,
        Privilege::XaRecoverAdmin,
    ];

    /// Parse privilege name from SQL string (case-insensitive, collapses whitespace).
    pub fn parse(s: &str) -> Option<Self> {
        let normalized = s
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_uppercase();
        match normalized.as_str() {
            "ALL" | "ALL PRIVILEGES" => Some(Privilege::All),
            "USAGE" => Some(Privilege::Usage),
            "SELECT" => Some(Privilege::Select),
            "INSERT" => Some(Privilege::Insert),
            "UPDATE" => Some(Privilege::Update),
            "DELETE" => Some(Privilege::Delete),
            "CREATE" => Some(Privilege::Create),
            "DROP" => Some(Privilege::Drop),
            "RELOAD" => Some(Privilege::Reload),
            "SHUTDOWN" => Some(Privilege::Shutdown),
            "PROCESS" => Some(Privilege::Process),
            "FILE" => Some(Privilege::File),
            "REFERENCES" => Some(Privilege::References),
            "INDEX" => Some(Privilege::Index),
            "ALTER" => Some(Privilege::Alter),
            "SHOW DATABASES" => Some(Privilege::ShowDatabases),
            "SUPER" => Some(Privilege::Super),
            "CREATE TEMPORARY TABLES" => Some(Privilege::CreateTemporaryTables),
            "LOCK TABLES" => Some(Privilege::LockTables),
            "EXECUTE" => Some(Privilege::Execute),
            "REPLICATION SLAVE" => Some(Privilege::ReplicationSlave),
            "REPLICATION CLIENT" => Some(Privilege::ReplicationClient),
            "CREATE VIEW" => Some(Privilege::CreateView),
            "SHOW VIEW" => Some(Privilege::ShowView),
            "CREATE ROUTINE" => Some(Privilege::CreateRoutine),
            "ALTER ROUTINE" => Some(Privilege::AlterRoutine),
            "CREATE USER" => Some(Privilege::CreateUser),
            "EVENT" => Some(Privilege::Event),
            "TRIGGER" => Some(Privilege::Trigger),
            "CREATE TABLESPACE" => Some(Privilege::CreateTablespace),
            "GRANT OPTION" | "GRANT" => Some(Privilege::GrantOption),
            "CONNECTION_ADMIN" => Some(Privilege::ConnectionAdmin),
            "SYSTEM_VARIABLES_ADMIN" => Some(Privilege::SystemVariablesAdmin),
            "SESSION_VARIABLES_ADMIN" => Some(Privilege::SessionVariablesAdmin),
            "ROLE_ADMIN" => Some(Privilege::RoleAdmin),
            "SET_USER_ID" => Some(Privilege::SetUserId),
            "FLUSH_OPTIMIZER_COSTS" => Some(Privilege::FlushOptimizerCosts),
            "FLUSH_STATUS" => Some(Privilege::FlushStatus),
            "FLUSH_TABLES" => Some(Privilege::FlushTables),
            "FLUSH_USER_RESOURCES" => Some(Privilege::FlushUserResources),
            "BACKUP_ADMIN" => Some(Privilege::BackupAdmin),
            "BINLOG_ADMIN" => Some(Privilege::BinlogAdmin),
            "ENCRYPTION_KEY_ADMIN" => Some(Privilege::EncryptionKeyAdmin),
            "GROUP_REPLICATION_ADMIN" => Some(Privilege::GroupReplicationAdmin),
            "PERSIST_RO_VARIABLES_ADMIN" => Some(Privilege::PersistRoVariablesAdmin),
            "REPLICATION_SLAVE_ADMIN" => Some(Privilege::ReplicationSlaveAdmin),
            "RESOURCE_GROUP_ADMIN" => Some(Privilege::ResourceGroupAdmin),
            "RESOURCE_GROUP_USER" => Some(Privilege::ResourceGroupUser),
            "SERVICE_CONNECTION_ADMIN" => Some(Privilege::ServiceConnectionAdmin),
            "SHOW_ROUTINE" => Some(Privilege::ShowRoutine),
            "SYSTEM_USER" => Some(Privilege::SystemUser),
            "XA_RECOVER_ADMIN" => Some(Privilege::XaRecoverAdmin),
            _ => None,
        }
    }

    /// Convert to canonical MySQL string representation for storage and `SHOW GRANTS`.
    pub fn to_str(&self) -> &'static str {
        match self {
            Privilege::All => "ALL",
            Privilege::Usage => "USAGE",
            Privilege::Select => "SELECT",
            Privilege::Insert => "INSERT",
            Privilege::Update => "UPDATE",
            Privilege::Delete => "DELETE",
            Privilege::Create => "CREATE",
            Privilege::Drop => "DROP",
            Privilege::Reload => "RELOAD",
            Privilege::Shutdown => "SHUTDOWN",
            Privilege::Process => "PROCESS",
            Privilege::File => "FILE",
            Privilege::References => "REFERENCES",
            Privilege::Index => "INDEX",
            Privilege::Alter => "ALTER",
            Privilege::ShowDatabases => "SHOW DATABASES",
            Privilege::Super => "SUPER",
            Privilege::CreateTemporaryTables => "CREATE TEMPORARY TABLES",
            Privilege::LockTables => "LOCK TABLES",
            Privilege::Execute => "EXECUTE",
            Privilege::ReplicationSlave => "REPLICATION SLAVE",
            Privilege::ReplicationClient => "REPLICATION CLIENT",
            Privilege::CreateView => "CREATE VIEW",
            Privilege::ShowView => "SHOW VIEW",
            Privilege::CreateRoutine => "CREATE ROUTINE",
            Privilege::AlterRoutine => "ALTER ROUTINE",
            Privilege::CreateUser => "CREATE USER",
            Privilege::Event => "EVENT",
            Privilege::Trigger => "TRIGGER",
            Privilege::CreateTablespace => "CREATE TABLESPACE",
            Privilege::GrantOption => "GRANT OPTION",
            Privilege::ConnectionAdmin => "CONNECTION_ADMIN",
            Privilege::SystemVariablesAdmin => "SYSTEM_VARIABLES_ADMIN",
            Privilege::SessionVariablesAdmin => "SESSION_VARIABLES_ADMIN",
            Privilege::RoleAdmin => "ROLE_ADMIN",
            Privilege::SetUserId => "SET_USER_ID",
            Privilege::FlushOptimizerCosts => "FLUSH_OPTIMIZER_COSTS",
            Privilege::FlushStatus => "FLUSH_STATUS",
            Privilege::FlushTables => "FLUSH_TABLES",
            Privilege::FlushUserResources => "FLUSH_USER_RESOURCES",
            Privilege::BackupAdmin => "BACKUP_ADMIN",
            Privilege::BinlogAdmin => "BINLOG_ADMIN",
            Privilege::EncryptionKeyAdmin => "ENCRYPTION_KEY_ADMIN",
            Privilege::GroupReplicationAdmin => "GROUP_REPLICATION_ADMIN",
            Privilege::PersistRoVariablesAdmin => "PERSIST_RO_VARIABLES_ADMIN",
            Privilege::ReplicationSlaveAdmin => "REPLICATION_SLAVE_ADMIN",
            Privilege::ResourceGroupAdmin => "RESOURCE_GROUP_ADMIN",
            Privilege::ResourceGroupUser => "RESOURCE_GROUP_USER",
            Privilege::ServiceConnectionAdmin => "SERVICE_CONNECTION_ADMIN",
            Privilege::ShowRoutine => "SHOW_ROUTINE",
            Privilege::SystemUser => "SYSTEM_USER",
            Privilege::XaRecoverAdmin => "XA_RECOVER_ADMIN",
        }
    }

    /// Map a static privilege to its [`StaticPrivs`] bit.
    pub fn to_static_bit(self) -> Option<StaticPrivs> {
        match self {
            Privilege::Select => Some(StaticPrivs::SELECT),
            Privilege::Insert => Some(StaticPrivs::INSERT),
            Privilege::Update => Some(StaticPrivs::UPDATE),
            Privilege::Delete => Some(StaticPrivs::DELETE),
            Privilege::Create => Some(StaticPrivs::CREATE),
            Privilege::Drop => Some(StaticPrivs::DROP),
            Privilege::Reload => Some(StaticPrivs::RELOAD),
            Privilege::Shutdown => Some(StaticPrivs::SHUTDOWN),
            Privilege::Process => Some(StaticPrivs::PROCESS),
            Privilege::File => Some(StaticPrivs::FILE),
            Privilege::References => Some(StaticPrivs::REFERENCES),
            Privilege::Index => Some(StaticPrivs::INDEX),
            Privilege::Alter => Some(StaticPrivs::ALTER),
            Privilege::ShowDatabases => Some(StaticPrivs::SHOW_DATABASES),
            Privilege::Super => Some(StaticPrivs::SUPER),
            Privilege::CreateTemporaryTables => Some(StaticPrivs::CREATE_TMP_TABLE),
            Privilege::LockTables => Some(StaticPrivs::LOCK_TABLES),
            Privilege::Execute => Some(StaticPrivs::EXECUTE),
            Privilege::ReplicationSlave => Some(StaticPrivs::REPL_SLAVE),
            Privilege::ReplicationClient => Some(StaticPrivs::REPL_CLIENT),
            Privilege::CreateView => Some(StaticPrivs::CREATE_VIEW),
            Privilege::ShowView => Some(StaticPrivs::SHOW_VIEW),
            Privilege::CreateRoutine => Some(StaticPrivs::CREATE_ROUTINE),
            Privilege::AlterRoutine => Some(StaticPrivs::ALTER_ROUTINE),
            Privilege::CreateUser => Some(StaticPrivs::CREATE_USER),
            Privilege::Event => Some(StaticPrivs::EVENT),
            Privilege::Trigger => Some(StaticPrivs::TRIGGER),
            Privilege::CreateTablespace => Some(StaticPrivs::CREATE_TABLESPACE),
            Privilege::GrantOption => Some(StaticPrivs::GRANT_OPTION),
            _ => None,
        }
    }

    /// Map a dynamic privilege to its [`DynamicPrivs`] bit.
    pub fn to_dynamic_bit(self) -> Option<DynamicPrivs> {
        match self {
            Privilege::ConnectionAdmin => Some(DynamicPrivs::CONNECTION_ADMIN),
            Privilege::SystemVariablesAdmin => Some(DynamicPrivs::SYSTEM_VARIABLES_ADMIN),
            Privilege::SessionVariablesAdmin => Some(DynamicPrivs::SESSION_VARIABLES_ADMIN),
            Privilege::RoleAdmin => Some(DynamicPrivs::ROLE_ADMIN),
            Privilege::SetUserId => Some(DynamicPrivs::SET_USER_ID),
            Privilege::FlushOptimizerCosts => Some(DynamicPrivs::FLUSH_OPTIMIZER_COSTS),
            Privilege::FlushStatus => Some(DynamicPrivs::FLUSH_STATUS),
            Privilege::FlushTables => Some(DynamicPrivs::FLUSH_TABLES),
            Privilege::FlushUserResources => Some(DynamicPrivs::FLUSH_USER_RESOURCES),
            Privilege::BackupAdmin => Some(DynamicPrivs::BACKUP_ADMIN),
            Privilege::BinlogAdmin => Some(DynamicPrivs::BINLOG_ADMIN),
            Privilege::EncryptionKeyAdmin => Some(DynamicPrivs::ENCRYPTION_KEY_ADMIN),
            Privilege::GroupReplicationAdmin => Some(DynamicPrivs::GROUP_REPLICATION_ADMIN),
            Privilege::PersistRoVariablesAdmin => Some(DynamicPrivs::PERSIST_RO_VARIABLES_ADMIN),
            Privilege::ReplicationSlaveAdmin => Some(DynamicPrivs::REPLICATION_SLAVE_ADMIN),
            Privilege::ResourceGroupAdmin => Some(DynamicPrivs::RESOURCE_GROUP_ADMIN),
            Privilege::ResourceGroupUser => Some(DynamicPrivs::RESOURCE_GROUP_USER),
            Privilege::ServiceConnectionAdmin => Some(DynamicPrivs::SERVICE_CONNECTION_ADMIN),
            Privilege::ShowRoutine => Some(DynamicPrivs::SHOW_ROUTINE),
            Privilege::SystemUser => Some(DynamicPrivs::SYSTEM_USER),
            Privilege::XaRecoverAdmin => Some(DynamicPrivs::XA_RECOVER_ADMIN),
            _ => None,
        }
    }

    /// Whether this privilege is valid to grant or revoke on `object`.
    pub fn valid_for_object(self, object: &PrivilegeObject) -> bool {
        if matches!(
            self,
            Privilege::All | Privilege::Usage | Privilege::GrantOption
        ) {
            return true;
        }
        if self.to_dynamic_bit().is_some() {
            return matches!(object, PrivilegeObject::Global);
        }
        let Some(bit) = self.to_static_bit() else {
            return false;
        };
        match object {
            PrivilegeObject::Global => StaticPrivs::ALL_GLOBAL.contains(bit),
            PrivilegeObject::Database(_) => StaticPrivs::ALL_DATABASE.contains(bit),
            PrivilegeObject::Table { .. } => StaticPrivs::ALL_TABLE.contains(bit),
            PrivilegeObject::Routine { .. } => StaticPrivs::ALL_ROUTINE.contains(bit),
        }
    }

    /// Expand `ALL PRIVILEGES` for a given target object level.
    pub fn expand_all_for(object: &PrivilegeObject) -> Vec<Privilege> {
        let mask = match object {
            PrivilegeObject::Global => StaticPrivs::ALL_GLOBAL,
            PrivilegeObject::Database(_) => StaticPrivs::ALL_DATABASE,
            PrivilegeObject::Table { .. } => StaticPrivs::ALL_TABLE,
            PrivilegeObject::Routine { .. } => StaticPrivs::ALL_ROUTINE,
        };
        let mut out: Vec<Privilege> = Self::ALL_STATIC
            .iter()
            .copied()
            .filter(|p| p.to_static_bit().is_some_and(|b| mask.contains(b)))
            .collect();
        if matches!(object, PrivilegeObject::Global) {
            out.extend_from_slice(Self::ALL_DYNAMIC);
        }
        out
    }

    /// Expand `ALL` to the core table-level privileges (legacy helper).
    pub fn expand_all() -> Vec<Privilege> {
        Self::expand_all_for(&PrivilegeObject::Global)
    }

    /// Format a [`StaticPrivs`] bitmask into canonical comma-separated privilege names.
    pub fn format_static_mask(mask: StaticPrivs) -> Vec<&'static str> {
        Self::ALL_STATIC
            .iter()
            .filter(|p| p.to_static_bit().is_some_and(|b| mask.contains(b)))
            .map(|p| p.to_str())
            .collect()
    }

    /// Format a [`DynamicPrivs`] bitmask into canonical privilege names.
    pub fn format_dynamic_mask(mask: DynamicPrivs) -> Vec<&'static str> {
        Self::ALL_DYNAMIC
            .iter()
            .filter(|p| p.to_dynamic_bit().is_some_and(|b| mask.contains(b)))
            .map(|p| p.to_str())
            .collect()
    }
}

/// Object type for privilege grants.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PrivilegeObject {
    /// Global: `*.*`
    Global,
    /// Database: `db.*`
    Database(String),
    /// Table or view: `db.table`
    Table { database: String, table: String },
    /// Stored routine: `PROCEDURE db.name` or `FUNCTION db.name`
    Routine {
        kind: RoutineKind,
        database: String,
        name: String,
    },
}

impl PrivilegeObject {
    /// Parse from database and table names.
    pub fn from_names(database: Option<&str>, table: Option<&str>) -> Self {
        match (database, table) {
            (None, None) => PrivilegeObject::Global,
            (Some(db), None) => PrivilegeObject::Database(db.to_ascii_lowercase()),
            (Some(db), Some(tbl)) => PrivilegeObject::Table {
                database: db.to_ascii_lowercase(),
                table: tbl.to_string(),
            },
            (None, Some(_)) => PrivilegeObject::Global,
        }
    }

    /// Build a routine privilege target.
    pub fn routine(kind: RoutineKind, database: &str, name: &str) -> Self {
        PrivilegeObject::Routine {
            kind,
            database: database.to_ascii_lowercase(),
            name: name.to_ascii_lowercase(),
        }
    }

    /// Format as SQL target syntax for `SHOW GRANTS`.
    pub fn format_sql(&self) -> String {
        match self {
            PrivilegeObject::Global => "*.*".to_string(),
            PrivilegeObject::Database(db) => format!("`{}`.*", db.replace('`', "``")),
            PrivilegeObject::Table { database, table } => {
                format!(
                    "`{}`.`{}`",
                    database.replace('`', "``"),
                    table.replace('`', "``")
                )
            }
            PrivilegeObject::Routine {
                kind,
                database,
                name,
            } => format!(
                "{} `{}`.`{}`",
                kind.as_str(),
                database.replace('`', "``"),
                name.replace('`', "``")
            ),
        }
    }

    /// Check if this object covers another object (for privilege checking).
    /// e.g., Global covers Database, Database covers Table and Routine.
    pub fn covers(&self, other: &PrivilegeObject) -> bool {
        match (self, other) {
            (PrivilegeObject::Global, _) => true,
            (PrivilegeObject::Database(db1), PrivilegeObject::Database(db2)) => {
                db1.eq_ignore_ascii_case(db2)
            }
            (PrivilegeObject::Database(db1), PrivilegeObject::Table { database, .. }) => {
                db1.eq_ignore_ascii_case(database)
            }
            (PrivilegeObject::Database(db1), PrivilegeObject::Routine { database, .. }) => {
                db1.eq_ignore_ascii_case(database)
            }
            (
                PrivilegeObject::Table {
                    database: db1,
                    table: tbl1,
                },
                PrivilegeObject::Table {
                    database: db2,
                    table: tbl2,
                },
            ) => db1.eq_ignore_ascii_case(db2) && tbl1 == tbl2,
            (
                PrivilegeObject::Routine {
                    kind: k1,
                    database: db1,
                    name: n1,
                },
                PrivilegeObject::Routine {
                    kind: k2,
                    database: db2,
                    name: n2,
                },
            ) => k1 == k2 && db1.eq_ignore_ascii_case(db2) && n1.eq_ignore_ascii_case(n2),
            _ => false,
        }
    }
}

/// Host pattern matching for MySQL-compatible `'user'@'host'` syntax.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HostPattern(String);

impl HostPattern {
    /// Create a new host pattern (normalized to lowercase as in MySQL).
    pub fn new(pattern: impl Into<String>) -> Self {
        HostPattern(pattern.into().to_ascii_lowercase())
    }

    /// Wildcard pattern matching any host.
    pub fn any() -> Self {
        HostPattern("%".to_string())
    }

    /// Localhost pattern.
    pub fn localhost() -> Self {
        HostPattern("localhost".to_string())
    }

    /// Get the pattern string.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Check if this pattern matches a client address.
    pub fn matches(&self, client_host: &str, client_ip: Option<&IpAddr>) -> bool {
        let pattern = self.0.as_str();
        let host_lc = client_host.to_ascii_lowercase();

        // Exact match
        if pattern == host_lc {
            return true;
        }

        // Wildcard matches everything
        if pattern == "%" {
            return true;
        }

        // localhost special handling (loopback IPv4/IPv6 + "localhost")
        if pattern == "localhost" {
            let ip_loopback = client_ip.is_some_and(IpAddr::is_loopback);
            return ip_loopback
                || host_lc == "localhost"
                || host_lc == "127.0.0.1"
                || host_lc == "::1";
        }

        // Exact IP address match
        if let Some(ip) = client_ip {
            let ip_str = ip.to_string();
            if pattern == ip_str {
                return true;
            }
            if (pattern.contains('%') || pattern.contains('_')) && like_match(pattern, &ip_str) {
                return true;
            }
        }

        // Wildcard pattern match (% and _) against host string
        if pattern.contains('%') || pattern.contains('_') {
            return like_match(pattern, &host_lc);
        }

        false
    }

    /// Specificity tier for MySQL host precedence (higher = more specific).
    pub fn specificity(&self) -> u8 {
        let pattern = self.0.as_str();
        if pattern == "%" {
            0
        } else if pattern.contains('%') || pattern.contains('_') {
            1
        } else if pattern == "localhost" {
            2
        } else {
            3
        }
    }

    /// Full specificity sort key: `(tier, non_wildcard_len)`. Higher wins.
    pub fn specificity_key(&self) -> (u8, usize) {
        let literal_len = self.0.chars().filter(|&c| c != '%' && c != '_').count();
        (self.specificity(), literal_len)
    }
}

/// Simple SQL LIKE matcher (`%` = any sequence, `_` = any single char) for host patterns.
fn like_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let (mut star_pi, mut star_ti) = (None, 0);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '_' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '%' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
}

/// A stored grant entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantEntry {
    pub grantee: String,
    pub grantee_host: HostPattern,
    pub privilege: Privilege,
    pub object: PrivilegeObject,
    pub with_grant_option: bool,
}

impl GrantEntry {
    /// Grantee as a typed [`AccountId`].
    pub fn grantee_account(&self) -> AccountId {
        AccountId::new(&self.grantee, self.grantee_host.as_str())
    }

    /// Check if this grant applies to a user/host combination.
    pub fn applies_to(&self, username: &str, host: &str, ip: Option<&IpAddr>) -> bool {
        self.grantee == username && self.grantee_host.matches(host, ip)
    }

    /// Check if this grant covers a privilege request.
    pub fn covers(&self, privilege: Privilege, object: &PrivilegeObject) -> bool {
        if !self.object.covers(object) {
            return false;
        }
        if self.privilege == Privilege::All {
            return privilege.valid_for_object(&self.object) || privilege.to_static_bit().is_some();
        }
        self.privilege == privilege
    }
}

/// Required privilege for an operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequiredPrivilege {
    pub privilege: Privilege,
    pub object: PrivilegeObject,
}

impl RequiredPrivilege {
    pub fn new(privilege: Privilege, object: PrivilegeObject) -> Self {
        RequiredPrivilege { privilege, object }
    }

    pub fn select(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Select,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn insert(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Insert,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn update(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Update,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn delete(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Delete,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn create_table(database: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Create,
            object: PrivilegeObject::Database(database.to_ascii_lowercase()),
        }
    }

    pub fn drop_table(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Drop,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn alter_table(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Alter,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn create_index(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Index,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn lock_tables(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::LockTables,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn trigger(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Trigger,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn create_view(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::CreateView,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn show_view(database: &str, table: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::ShowView,
            object: PrivilegeObject::Table {
                database: database.to_ascii_lowercase(),
                table: table.to_string(),
            },
        }
    }

    pub fn create_routine(database: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::CreateRoutine,
            object: PrivilegeObject::Database(database.to_ascii_lowercase()),
        }
    }

    pub fn alter_routine(kind: RoutineKind, database: &str, name: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::AlterRoutine,
            object: PrivilegeObject::routine(kind, database, name),
        }
    }

    pub fn execute_routine(kind: RoutineKind, database: &str, name: &str) -> Self {
        RequiredPrivilege {
            privilege: Privilege::Execute,
            object: PrivilegeObject::routine(kind, database, name),
        }
    }

    pub fn global(privilege: Privilege) -> Self {
        RequiredPrivilege {
            privilege,
            object: PrivilegeObject::Global,
        }
    }
}

/// Composable privilege requirement supporting single, disjunctive (`AnyOf`),
/// and object-visibility checks (`USE db`, `SHOW`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrivilegeRequirement {
    /// A single required privilege.
    Single(RequiredPrivilege),
    /// At least one of the listed privileges must be held (e.g., `SUPER` or
    /// `CONNECTION_ADMIN`; or `UPDATE` / `DELETE` / `LOCK TABLES` on a table
    /// for locking reads).
    AnyOf(Vec<RequiredPrivilege>),
    /// Any privilege on the database or any object inside it (`USE db`).
    AnyOnDatabase(String),
    /// Any privilege on the table (or its database / global).
    AnyOnTable { database: String, table: String },
    /// Underlying table checks for a `SQL SECURITY DEFINER` view (or nested view).
    /// Checked against `definer`'s effective privileges; missing definer yields
    /// 1449 (`ER_NO_SUCH_USER`), missing privilege yields 1356 (`ER_VIEW_INVALID`).
    AsViewDefiner {
        database: String,
        view: String,
        definer: AccountId,
        requirements: Vec<PrivilegeRequirement>,
    },
    /// Underlying table checks for a `SQL SECURITY INVOKER` view.
    /// Checked against the active caller's privileges; failure yields 1356.
    AsViewInvoker {
        database: String,
        view: String,
        requirements: Vec<PrivilegeRequirement>,
    },
}

impl From<RequiredPrivilege> for PrivilegeRequirement {
    fn from(req: RequiredPrivilege) -> Self {
        Self::Single(req)
    }
}

/// Authorization failure carrying the exact MySQL error code and message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthzError {
    pub code: u16,
    pub sql_state: &'static str,
    pub message: String,
}

impl AuthzError {
    pub fn new(code: u16, sql_state: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            sql_state,
            message: message.into(),
        }
    }

    /// `ER_DBACCESS_DENIED_ERROR` (1044)
    pub fn db_access_denied(user: &str, host: &str, db: &str) -> Self {
        Self::new(
            1044,
            "42000",
            format!(
                "Access denied for user '{}'@'{}' to database '{}'",
                user, host, db
            ),
        )
    }

    /// `ER_ACCESS_DENIED_ERROR` (1045)
    pub fn access_denied(user: &str, host: &str) -> Self {
        Self::new(
            1045,
            "28000",
            format!(
                "Access denied for user '{}'@'{}' (using password: YES)",
                user, host
            ),
        )
    }

    /// `ER_TABLEACCESS_DENIED_ERROR` (1142)
    pub fn table_access_denied(command: &str, user: &str, host: &str, table: &str) -> Self {
        Self::new(
            1142,
            "42000",
            format!(
                "{} command denied to user '{}'@'{}' for table '{}'",
                command, user, host, table
            ),
        )
    }

    /// `ER_SPECIFIC_ACCESS_DENIED_ERROR` (1227)
    pub fn specific_privilege_denied(priv_desc: &str) -> Self {
        Self::new(
            1227,
            "42000",
            format!(
                "Access denied; you need (at least one of) the {} privilege(s) for this operation",
                priv_desc
            ),
        )
    }

    /// `ER_PROCACCESS_DENIED_ERROR` (1370)
    pub fn routine_access_denied(command: &str, user: &str, host: &str, routine: &str) -> Self {
        Self::new(
            1370,
            "42000",
            format!(
                "{} command denied to user '{}'@'{}' for routine '{}'",
                command, user, host, routine
            ),
        )
    }

    /// `ER_NO_SUCH_USER` (1449) — definer account does not exist.
    pub fn no_such_definer(definer: &AccountId) -> Self {
        Self::new(
            1449,
            "HY000",
            format!(
                "The user specified as a definer ({}) does not exist",
                definer.format_sql()
            ),
        )
    }

    /// `ER_VIEW_INVALID` (1356) — view definer lacks access to underlying table(s).
    pub fn view_invalid(database: &str, view: &str) -> Self {
        Self::new(
            1356,
            "HY000",
            format!(
                "View '{}.{}' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them",
                database, view
            ),
        )
    }
}

impl fmt::Display for AuthzError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// Zero-sized unforgeable compile-time proof that a statement or operation
/// passed authorization checks before acquiring MDL or executing.
///
/// Deliberately neither `Copy` nor `Clone` so a proof obtained for one
/// statement cannot be silently reused for another.
#[derive(Debug)]
pub struct Authorized {
    _private: (),
}

impl Authorized {
    #[inline]
    pub(crate) fn grant_internal() -> Self {
        Self { _private: () }
    }
}

/// An account record in [`AclSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclUser {
    pub account: AccountId,
    pub password_hash: String,
    pub auth_plugin: String,
    pub account_locked: bool,
    pub password_expired: bool,
    pub default_roles: DefaultRoles,
}

/// Immutable, Raft-synchronized snapshot of all accounts, roles, and grants.
#[derive(Debug, Clone, Default)]
pub struct AclSnapshot {
    /// Users sorted by `(username, host specificity descending, host)`.
    pub users: Vec<AclUser>,
    /// Defined roles (`name@host`).
    pub roles: BTreeSet<AccountId>,
    /// Grants indexed by exact grantee `AccountId`.
    pub grants_by_grantee: HashMap<AccountId, Vec<GrantEntry>>,
    /// Direct role edges: `grantee -> [(role_account, with_admin_option)]`.
    pub role_edges: HashMap<AccountId, Vec<(AccountId, bool)>>,
}

impl AclSnapshot {
    /// Build an indexed [`AclSnapshot`] from raw rows.
    pub fn from_parts(
        mut users: Vec<AclUser>,
        roles: BTreeSet<AccountId>,
        grants: Vec<GrantEntry>,
        role_edges_list: Vec<(AccountId, AccountId, bool)>,
    ) -> Self {
        users.sort_by(|a, b| {
            let ha = HostPattern::new(&a.account.host).specificity_key();
            let hb = HostPattern::new(&b.account.host).specificity_key();
            a.account
                .user
                .cmp(&b.account.user)
                .then_with(|| hb.cmp(&ha))
                .then_with(|| a.account.host.cmp(&b.account.host))
        });

        let mut grants_by_grantee: HashMap<AccountId, Vec<GrantEntry>> = HashMap::new();
        for g in grants {
            grants_by_grantee
                .entry(g.grantee_account())
                .or_default()
                .push(g);
        }

        let mut role_edges: HashMap<AccountId, Vec<(AccountId, bool)>> = HashMap::new();
        for (grantee, role, with_admin) in role_edges_list {
            role_edges
                .entry(grantee)
                .or_default()
                .push((role, with_admin));
        }

        Self {
            users,
            roles,
            grants_by_grantee,
            role_edges,
        }
    }

    /// Find the highest-specificity user account matching `(username, client_host, client_ip)`.
    pub fn find_user(
        &self,
        username: &str,
        client_host: &str,
        client_ip: Option<&IpAddr>,
    ) -> Option<&AclUser> {
        self.users.iter().find(|u| {
            u.account.user == username
                && HostPattern::new(&u.account.host).matches(client_host, client_ip)
        })
    }

    /// Find an exact user account by [`AccountId`].
    pub fn get_user(&self, account: &AccountId) -> Option<&AclUser> {
        self.users.iter().find(|u| &u.account == account)
    }

    /// Whether an account exists as either a user or a role.
    pub fn account_or_role_exists(&self, account: &AccountId) -> bool {
        self.get_user(account).is_some() || self.roles.contains(account)
    }

    /// All roles directly granted to `account`.
    pub fn direct_roles(&self, account: &AccountId) -> &[(AccountId, bool)] {
        self.role_edges
            .get(account)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    /// Expand a set of starting roles transitively (cycle-safe BFS).
    pub fn expand_roles(&self, initial: &BTreeSet<AccountId>) -> BTreeSet<AccountId> {
        let mut visited = BTreeSet::new();
        let mut queue: VecDeque<AccountId> = VecDeque::new();
        for r in initial {
            if visited.insert(r.clone()) {
                queue.push_back(r.clone());
            }
        }
        while let Some(cur) = queue.pop_front() {
            if let Some(edges) = self.role_edges.get(&cur) {
                for (next_role, _) in edges {
                    if visited.insert(next_role.clone()) {
                        queue.push_back(next_role.clone());
                    }
                }
            }
        }
        visited
    }

    /// Resolve which roles should be active on login for `user`.
    pub fn login_roles(&self, user: &AclUser, activate_all: bool) -> BTreeSet<AccountId> {
        let direct: BTreeSet<AccountId> = self
            .direct_roles(&user.account)
            .iter()
            .map(|(r, _)| r.clone())
            .collect();
        if activate_all {
            return direct;
        }
        match &user.default_roles {
            DefaultRoles::None => BTreeSet::new(),
            DefaultRoles::All => direct,
            DefaultRoles::List(list) => list
                .iter()
                .filter(|r| direct.contains(*r))
                .cloned()
                .collect(),
        }
    }

    /// Compile a pre-flattened [`EffectivePrivileges`] structure for `account`
    /// with the specified `active_roles` (transitively expanded).
    pub fn compile_effective(
        &self,
        account: &AccountId,
        active_roles: &BTreeSet<AccountId>,
    ) -> EffectivePrivileges {
        let account_present = self.account_or_role_exists(account);
        let mut eff = EffectivePrivileges {
            account: account.clone(),
            account_present,
            global_static: StaticPrivs::empty(),
            global_dynamic: DynamicPrivs::empty(),
            global_grant_option: false,
            global_dynamic_grant_option: DynamicPrivs::empty(),
            db_static: HashMap::new(),
            table_static: HashMap::new(),
            routine_static: HashMap::new(),
            dbs_with_any_object: HashSet::new(),
        };
        if !account_present {
            return eff;
        }

        // Intersect active_roles with roles currently granted directly to `account`
        // so revoking a role immediately revokes its privileges on live sessions.
        let granted_direct: HashSet<&AccountId> =
            self.direct_roles(account).iter().map(|(r, _)| r).collect();
        let valid_active: BTreeSet<AccountId> = active_roles
            .iter()
            .filter(|r| granted_direct.contains(*r))
            .cloned()
            .collect();

        // Collect all principal IDs: the account itself + transitive valid active roles.
        let mut principals = self.expand_roles(&valid_active);
        principals.insert(account.clone());

        for principal in &principals {
            if let Some(entries) = self.grants_by_grantee.get(principal) {
                for entry in entries {
                    eff.apply_grant(entry);
                }
            }
        }
        eff
    }
}

/// Pre-flattened effective privilege bitmasks for a single session or definer
/// context. Owned directly by `Session` — zero locks and zero cross-core cache
/// traffic on hot-path checks.
#[derive(Debug, Clone)]
pub struct EffectivePrivileges {
    pub account: AccountId,
    pub account_present: bool,
    pub global_static: StaticPrivs,
    pub global_dynamic: DynamicPrivs,
    pub global_grant_option: bool,
    pub global_dynamic_grant_option: DynamicPrivs,
    pub db_static: HashMap<String, StaticPrivs>,
    pub table_static: HashMap<(String, String), StaticPrivs>,
    pub routine_static: HashMap<(RoutineKind, String, String), StaticPrivs>,
    /// Databases where the account has at least one db-, table-, or routine-level privilege.
    dbs_with_any_object: HashSet<String>,
}

impl EffectivePrivileges {
    /// An unprivileged empty privilege set (fail-closed default for unauthenticated sessions).
    pub fn empty(account: AccountId) -> Self {
        Self {
            account,
            account_present: false,
            global_static: StaticPrivs::empty(),
            global_dynamic: DynamicPrivs::empty(),
            global_grant_option: false,
            global_dynamic_grant_option: DynamicPrivs::empty(),
            db_static: HashMap::new(),
            table_static: HashMap::new(),
            routine_static: HashMap::new(),
            dbs_with_any_object: HashSet::new(),
        }
    }

    fn apply_grant(&mut self, entry: &GrantEntry) {
        let grant_bit = if entry.with_grant_option {
            StaticPrivs::GRANT_OPTION
        } else {
            StaticPrivs::empty()
        };

        match &entry.object {
            PrivilegeObject::Global => match entry.privilege {
                Privilege::All => {
                    self.global_static |= StaticPrivs::ALL_GLOBAL | grant_bit;
                    self.global_dynamic |= DynamicPrivs::ALL_DYNAMIC;
                    if entry.with_grant_option {
                        self.global_grant_option = true;
                        self.global_dynamic_grant_option |= DynamicPrivs::ALL_DYNAMIC;
                    }
                }
                Privilege::Usage => {
                    if entry.with_grant_option {
                        self.global_grant_option = true;
                        self.global_static |= StaticPrivs::GRANT_OPTION;
                    }
                }
                Privilege::GrantOption => {
                    self.global_grant_option = true;
                    self.global_static |= StaticPrivs::GRANT_OPTION;
                }
                p => {
                    if let Some(bit) = p.to_static_bit() {
                        self.global_static |= bit | grant_bit;
                        if entry.with_grant_option {
                            self.global_grant_option = true;
                        }
                    } else if let Some(dbit) = p.to_dynamic_bit() {
                        self.global_dynamic |= dbit;
                        if entry.with_grant_option {
                            self.global_dynamic_grant_option |= dbit;
                        }
                    }
                }
            },
            PrivilegeObject::Database(db) => {
                let db_lc = db.to_ascii_lowercase();
                let bits = match entry.privilege {
                    Privilege::All => StaticPrivs::ALL_DATABASE | grant_bit,
                    Privilege::Usage => StaticPrivs::empty(),
                    Privilege::GrantOption => StaticPrivs::GRANT_OPTION,
                    p => p.to_static_bit().unwrap_or(StaticPrivs::empty()) | grant_bit,
                };
                if !bits.is_empty() {
                    *self.db_static.entry(db_lc.clone()).or_default() |= bits;
                    if bits.intersects(StaticPrivs::ANY_NON_GRANT) {
                        self.dbs_with_any_object.insert(db_lc);
                    }
                }
            }
            PrivilegeObject::Table { database, table } => {
                let db_lc = database.to_ascii_lowercase();
                let bits = match entry.privilege {
                    Privilege::All => StaticPrivs::ALL_TABLE | grant_bit,
                    Privilege::Usage => StaticPrivs::empty(),
                    Privilege::GrantOption => StaticPrivs::GRANT_OPTION,
                    p => p.to_static_bit().unwrap_or(StaticPrivs::empty()) | grant_bit,
                };
                if !bits.is_empty() {
                    *self
                        .table_static
                        .entry((db_lc.clone(), table.clone()))
                        .or_default() |= bits;
                    if bits.intersects(StaticPrivs::ANY_NON_GRANT) {
                        self.dbs_with_any_object.insert(db_lc);
                    }
                }
            }
            PrivilegeObject::Routine {
                kind,
                database,
                name,
            } => {
                let db_lc = database.to_ascii_lowercase();
                let name_lc = name.to_ascii_lowercase();
                let bits = match entry.privilege {
                    Privilege::All => StaticPrivs::ALL_ROUTINE | grant_bit,
                    Privilege::Usage => StaticPrivs::empty(),
                    Privilege::GrantOption => StaticPrivs::GRANT_OPTION,
                    p => p.to_static_bit().unwrap_or(StaticPrivs::empty()) | grant_bit,
                };
                if !bits.is_empty() {
                    *self
                        .routine_static
                        .entry((*kind, db_lc.clone(), name_lc))
                        .or_default() |= bits;
                    if bits.intersects(StaticPrivs::ANY_NON_GRANT) {
                        self.dbs_with_any_object.insert(db_lc);
                    }
                }
            }
        }
    }

    /// O(1) check whether a static privilege mask is satisfied on `object`.
    #[inline]
    pub fn has_static(&self, req: StaticPrivs, object: &PrivilegeObject) -> bool {
        if !self.account_present {
            return false;
        }
        // Fast path (~2 ns): global bitmask satisfies any target without map lookup.
        if self.global_static.contains(req) {
            return true;
        }
        match object {
            PrivilegeObject::Global => false,
            PrivilegeObject::Database(db) => {
                let db_lc = db.to_ascii_lowercase();
                let mut mask = self.global_static;
                if let Some(&m) = self.db_static.get(&db_lc) {
                    mask |= m;
                }
                mask.contains(req)
            }
            PrivilegeObject::Table { database, table } => {
                let db_lc = database.to_ascii_lowercase();
                let mut mask = self.global_static;
                if let Some(&m) = self.db_static.get(&db_lc) {
                    mask |= m;
                }
                if mask.contains(req) {
                    return true;
                }
                if let Some(&m) = self.table_static.get(&(db_lc, table.clone())) {
                    mask |= m;
                }
                mask.contains(req)
            }
            PrivilegeObject::Routine {
                kind,
                database,
                name,
            } => {
                let db_lc = database.to_ascii_lowercase();
                let mut mask = self.global_static;
                if let Some(&m) = self.db_static.get(&db_lc) {
                    mask |= m;
                }
                if mask.contains(req) {
                    return true;
                }
                if let Some(&m) =
                    self.routine_static
                        .get(&(*kind, db_lc, name.to_ascii_lowercase()))
                {
                    mask |= m;
                }
                mask.contains(req)
            }
        }
    }

    /// O(1) check whether a dynamic global privilege is held.
    #[inline]
    pub fn has_dynamic(&self, req: DynamicPrivs) -> bool {
        self.account_present && self.global_dynamic.contains(req)
    }

    /// Check a single [`RequiredPrivilege`].
    #[inline]
    pub fn has_privilege(&self, req: &RequiredPrivilege) -> bool {
        if !self.account_present {
            return false;
        }
        match req.privilege {
            Privilege::Usage => true,
            Privilege::All => match &req.object {
                PrivilegeObject::Global => self.global_static.contains(StaticPrivs::ALL_GLOBAL),
                PrivilegeObject::Database(_) => {
                    self.has_static(StaticPrivs::ALL_DATABASE, &req.object)
                }
                PrivilegeObject::Table { .. } => {
                    self.has_static(StaticPrivs::ALL_TABLE, &req.object)
                }
                PrivilegeObject::Routine { .. } => {
                    self.has_static(StaticPrivs::ALL_ROUTINE, &req.object)
                }
            },
            p => {
                if let Some(bit) = p.to_static_bit() {
                    self.has_static(bit, &req.object)
                } else if let Some(dbit) = p.to_dynamic_bit() {
                    self.has_dynamic(dbit)
                } else {
                    false
                }
            }
        }
    }

    /// Whether the account holds `GRANT OPTION` on `object` (or a covering scope).
    #[inline]
    pub fn has_grant_option(&self, object: &PrivilegeObject) -> bool {
        self.has_static(StaticPrivs::GRANT_OPTION, object)
    }

    /// Whether the account has any database-level or lower privilege on `db`.
    /// `information_schema` is always accessible to any valid authenticated account.
    #[inline]
    pub fn has_any_on_database(&self, db: &str) -> bool {
        if !self.account_present {
            return false;
        }
        if db.eq_ignore_ascii_case(crate::catalog::system_tables::INFORMATION_SCHEMA) {
            return true;
        }
        if self.global_static.intersects(StaticPrivs::ALL_DATABASE) {
            return true;
        }
        self.dbs_with_any_object.contains(&db.to_ascii_lowercase())
    }

    /// Whether the account has any table-level or covering privilege on `db.table`.
    #[inline]
    pub fn has_any_on_table(&self, db: &str, table: &str) -> bool {
        if !self.account_present {
            return false;
        }
        if db.eq_ignore_ascii_case(crate::catalog::system_tables::INFORMATION_SCHEMA) {
            return true;
        }
        if self.global_static.intersects(StaticPrivs::ALL_TABLE) {
            return true;
        }
        let db_lc = db.to_ascii_lowercase();
        if self
            .db_static
            .get(&db_lc)
            .is_some_and(|m| m.intersects(StaticPrivs::ALL_TABLE))
        {
            return true;
        }
        self.table_static
            .get(&(db_lc, table.to_string()))
            .is_some_and(|m| m.intersects(StaticPrivs::ANY_NON_GRANT))
    }

    /// Whether the account may grant the dynamic global privilege `bit`.
    #[inline]
    pub fn can_grant_dynamic(&self, bit: DynamicPrivs) -> bool {
        self.account_present
            && self.global_dynamic.contains(bit)
            && (self.global_dynamic_grant_option.contains(bit)
                || self.global_static.contains(StaticPrivs::SUPER))
    }

    /// Whether the account has any privilege on routine `db.name`.
    #[inline]
    pub fn has_any_on_routine(&self, kind: RoutineKind, db: &str, name: &str) -> bool {
        if !self.account_present {
            return false;
        }
        if self.global_static.intersects(StaticPrivs::ALL_ROUTINE) {
            return true;
        }
        let db_lc = db.to_ascii_lowercase();
        if self
            .db_static
            .get(&db_lc)
            .is_some_and(|m| m.intersects(StaticPrivs::ALL_ROUTINE))
        {
            return true;
        }
        self.routine_static
            .get(&(kind, db_lc, name.to_ascii_lowercase()))
            .is_some_and(|m| m.intersects(StaticPrivs::ALL_ROUTINE))
    }

    #[inline]
    pub fn can_see_all_databases(&self) -> bool {
        self.account_present
            && (self.global_static.contains(StaticPrivs::SHOW_DATABASES)
                || self.global_static.contains(StaticPrivs::SUPER))
    }

    #[inline]
    pub fn can_see_all_processes(&self) -> bool {
        self.account_present
            && (self.global_static.contains(StaticPrivs::PROCESS)
                || self.global_static.contains(StaticPrivs::SUPER))
    }

    #[inline]
    pub fn can_kill_other(&self) -> bool {
        self.account_present
            && (self.global_dynamic.contains(DynamicPrivs::CONNECTION_ADMIN)
                || self.global_static.contains(StaticPrivs::SUPER))
    }

    #[inline]
    pub fn can_set_global(&self) -> bool {
        self.account_present
            && (self
                .global_dynamic
                .contains(DynamicPrivs::SYSTEM_VARIABLES_ADMIN)
                || self.global_static.contains(StaticPrivs::SUPER))
    }

    #[inline]
    pub fn can_set_definer(&self) -> bool {
        self.account_present
            && (self.global_dynamic.contains(DynamicPrivs::SET_USER_ID)
                || self.global_static.contains(StaticPrivs::SUPER))
    }

    #[inline]
    pub fn has_role_admin(&self) -> bool {
        self.account_present
            && (self.global_dynamic.contains(DynamicPrivs::ROLE_ADMIN)
                || self.global_static.contains(StaticPrivs::SUPER))
    }

    /// Evaluate a single [`PrivilegeRequirement`].
    #[inline]
    pub fn has_requirement(&self, req: &PrivilegeRequirement) -> bool {
        match req {
            PrivilegeRequirement::Single(r) => self.has_privilege(r),
            PrivilegeRequirement::AnyOf(opts) => opts.iter().any(|r| self.has_privilege(r)),
            PrivilegeRequirement::AnyOnDatabase(db) => self.has_any_on_database(db),
            PrivilegeRequirement::AnyOnTable { database, table } => {
                self.has_any_on_table(database, table)
            }
            PrivilegeRequirement::AsViewDefiner { .. }
            | PrivilegeRequirement::AsViewInvoker { .. } => false,
        }
    }

    /// Authorize all `reqs` and return an unforgeable [`Authorized`] proof token
    /// on success, or an exact MySQL [`AuthzError`] on failure.
    pub fn authorize(
        &self,
        reqs: &[PrivilegeRequirement],
        client_host: &str,
    ) -> Result<Authorized, AuthzError> {
        if !self.account_present {
            return Err(AuthzError::access_denied(&self.account.user, client_host));
        }
        for req in reqs {
            if !self.has_requirement(req) {
                return Err(self.error_for_requirement(req, client_host));
            }
        }
        Ok(Authorized::grant_internal())
    }

    /// Authorize all `reqs` including view `DEFINER` / `INVOKER` sub-checks.
    ///
    /// Fast path: when no view security boundary is present in `reqs`, does
    /// NOT touch `acl_store` at all (zero locks, zero snapshot clones).
    pub fn authorize_with_acl(
        &self,
        acl_store: &AclStore,
        reqs: &[PrivilegeRequirement],
        client_host: &str,
    ) -> Result<Authorized, AuthzError> {
        let has_view_boundary = reqs.iter().any(|r| {
            matches!(
                r,
                PrivilegeRequirement::AsViewDefiner { .. }
                    | PrivilegeRequirement::AsViewInvoker { .. }
            )
        });
        if !has_view_boundary {
            return self.authorize(reqs, client_host);
        }
        if !self.account_present {
            return Err(AuthzError::access_denied(&self.account.user, client_host));
        }
        let snap = acl_store.snapshot();
        self.authorize_in_snapshot(&snap, reqs, client_host, None)?;
        Ok(Authorized::grant_internal())
    }

    fn authorize_in_snapshot(
        &self,
        snap: &AclSnapshot,
        reqs: &[PrivilegeRequirement],
        client_host: &str,
        enclosing_view: Option<(&str, &str)>,
    ) -> Result<(), AuthzError> {
        for req in reqs {
            match req {
                PrivilegeRequirement::AsViewDefiner {
                    database,
                    view,
                    definer,
                    requirements,
                } => {
                    if !snap.account_or_role_exists(definer) {
                        return Err(AuthzError::no_such_definer(definer));
                    }
                    let definer_roles = snap
                        .get_user(definer)
                        .map(|u| snap.login_roles(u, false))
                        .unwrap_or_default();
                    let definer_eff = snap.compile_effective(definer, &definer_roles);
                    let view_ctx = enclosing_view.unwrap_or((database.as_str(), view.as_str()));
                    definer_eff.authorize_in_snapshot(
                        snap,
                        requirements,
                        &definer.host,
                        Some(view_ctx),
                    )?;
                }
                PrivilegeRequirement::AsViewInvoker {
                    database,
                    view,
                    requirements,
                } => {
                    let view_ctx = enclosing_view.unwrap_or((database.as_str(), view.as_str()));
                    self.authorize_in_snapshot(snap, requirements, client_host, Some(view_ctx))?;
                }
                other => {
                    if !self.has_requirement(other) {
                        if let Some((vdb, vname)) = enclosing_view {
                            return Err(AuthzError::view_invalid(vdb, vname));
                        }
                        return Err(self.error_for_requirement(other, client_host));
                    }
                }
            }
        }
        Ok(())
    }

    /// Obtain an [`Authorized`] proof for an operation that genuinely requires
    /// no privileges (e.g., `SELECT 1`, `SET @var = 1`, `BEGIN`, `COMMIT`).
    #[inline]
    pub fn authorize_unprivileged() -> Authorized {
        Authorized::grant_internal()
    }

    fn error_for_requirement(&self, req: &PrivilegeRequirement, client_host: &str) -> AuthzError {
        let user = &self.account.user;
        match req {
            PrivilegeRequirement::Single(r) => match &r.object {
                PrivilegeObject::Global => {
                    AuthzError::specific_privilege_denied(r.privilege.to_str())
                }
                PrivilegeObject::Database(db) => {
                    AuthzError::db_access_denied(user, client_host, db)
                }
                PrivilegeObject::Table { table, .. } => {
                    AuthzError::table_access_denied(r.privilege.to_str(), user, client_host, table)
                }
                PrivilegeObject::Routine { name, .. } => {
                    AuthzError::routine_access_denied(r.privilege.to_str(), user, client_host, name)
                }
            },
            PrivilegeRequirement::AnyOf(opts) => {
                if let Some(first) = opts.first() {
                    match &first.object {
                        PrivilegeObject::Global => {
                            let names: Vec<&str> =
                                opts.iter().map(|o| o.privilege.to_str()).collect();
                            AuthzError::specific_privilege_denied(&names.join(" or "))
                        }
                        PrivilegeObject::Table { table, .. } => {
                            let names: Vec<&str> =
                                opts.iter().map(|o| o.privilege.to_str()).collect();
                            AuthzError::table_access_denied(
                                &names.join(", "),
                                user,
                                client_host,
                                table,
                            )
                        }
                        PrivilegeObject::Database(db) => {
                            AuthzError::db_access_denied(user, client_host, db)
                        }
                        PrivilegeObject::Routine { name, .. } => AuthzError::routine_access_denied(
                            first.privilege.to_str(),
                            user,
                            client_host,
                            name,
                        ),
                    }
                } else {
                    AuthzError::access_denied(user, client_host)
                }
            }
            PrivilegeRequirement::AnyOnDatabase(db) => {
                AuthzError::db_access_denied(user, client_host, db)
            }
            PrivilegeRequirement::AnyOnTable { table, .. } => {
                AuthzError::table_access_denied("SELECT", user, client_host, table)
            }
            PrivilegeRequirement::AsViewDefiner { database, view, .. }
            | PrivilegeRequirement::AsViewInvoker { database, view, .. } => {
                AuthzError::view_invalid(database, view)
            }
        }
    }

    /// Format effective grants for `SHOW GRANTS` output (matching MySQL 8.0 style).
    pub fn format_show_grants(
        &self,
        account: &AccountId,
        direct_roles: &[(AccountId, bool)],
    ) -> Vec<String> {
        let mut lines = Vec::new();
        let target = account.format_sql();

        // 1. Global static privileges line (always emitted, `USAGE` if none).
        let global_no_grant = self.global_static & !StaticPrivs::GRANT_OPTION;
        let global_priv_str = if global_no_grant.is_empty() {
            "USAGE".to_string()
        } else if global_no_grant.contains(StaticPrivs::ALL_GLOBAL) {
            "ALL PRIVILEGES".to_string()
        } else {
            Privilege::format_static_mask(global_no_grant).join(", ")
        };
        let grant_suffix = if self.global_grant_option {
            " WITH GRANT OPTION"
        } else {
            ""
        };
        lines.push(format!(
            "GRANT {} ON *.* TO {}{}",
            global_priv_str, target, grant_suffix
        ));

        // 2. Global dynamic privileges lines (split by WITH GRANT OPTION).
        let dyn_plain = self.global_dynamic & !self.global_dynamic_grant_option;
        let dyn_grant = self.global_dynamic & self.global_dynamic_grant_option;
        if !dyn_plain.is_empty() {
            let dyn_names = Privilege::format_dynamic_mask(dyn_plain).join(", ");
            lines.push(format!("GRANT {} ON *.* TO {}", dyn_names, target));
        }
        if !dyn_grant.is_empty() {
            let dyn_names = Privilege::format_dynamic_mask(dyn_grant).join(", ");
            lines.push(format!(
                "GRANT {} ON *.* TO {} WITH GRANT OPTION",
                dyn_names, target
            ));
        }

        // 3. Database-level grants (sorted deterministically).
        let sorted_dbs: BTreeMap<&String, StaticPrivs> =
            self.db_static.iter().map(|(k, &v)| (k, v)).collect();
        for (db, mask) in sorted_dbs {
            let no_grant = mask & !StaticPrivs::GRANT_OPTION;
            if no_grant.is_empty() {
                continue;
            }
            let priv_str = if no_grant.contains(StaticPrivs::ALL_DATABASE) {
                "ALL PRIVILEGES".to_string()
            } else {
                Privilege::format_static_mask(no_grant).join(", ")
            };
            let suffix = if mask.contains(StaticPrivs::GRANT_OPTION) {
                " WITH GRANT OPTION"
            } else {
                ""
            };
            lines.push(format!(
                "GRANT {} ON `{}`.* TO {}{}",
                priv_str,
                db.replace('`', "``"),
                target,
                suffix
            ));
        }

        // 4. Table-level grants (sorted deterministically).
        let sorted_tables: BTreeMap<(&String, &String), StaticPrivs> = self
            .table_static
            .iter()
            .map(|((d, t), &v)| ((d, t), v))
            .collect();
        for ((db, tbl), mask) in sorted_tables {
            let no_grant = mask & !StaticPrivs::GRANT_OPTION;
            if no_grant.is_empty() {
                continue;
            }
            let priv_str = if no_grant.contains(StaticPrivs::ALL_TABLE) {
                "ALL PRIVILEGES".to_string()
            } else {
                Privilege::format_static_mask(no_grant).join(", ")
            };
            let suffix = if mask.contains(StaticPrivs::GRANT_OPTION) {
                " WITH GRANT OPTION"
            } else {
                ""
            };
            lines.push(format!(
                "GRANT {} ON `{}`.`{}` TO {}{}",
                priv_str,
                db.replace('`', "``"),
                tbl.replace('`', "``"),
                target,
                suffix
            ));
        }

        // 5. Routine-level grants (sorted deterministically).
        let sorted_routines: BTreeMap<(RoutineKind, &String, &String), StaticPrivs> = self
            .routine_static
            .iter()
            .map(|((k, d, n), &v)| ((*k, d, n), v))
            .collect();
        for ((kind, db, name), mask) in sorted_routines {
            let no_grant = mask & !StaticPrivs::GRANT_OPTION;
            if no_grant.is_empty() {
                continue;
            }
            let priv_str = if no_grant.contains(StaticPrivs::ALL_ROUTINE) {
                "ALL PRIVILEGES".to_string()
            } else {
                Privilege::format_static_mask(no_grant).join(", ")
            };
            let suffix = if mask.contains(StaticPrivs::GRANT_OPTION) {
                " WITH GRANT OPTION"
            } else {
                ""
            };
            lines.push(format!(
                "GRANT {} ON {} `{}`.`{}` TO {}{}",
                priv_str,
                kind.as_str(),
                db.replace('`', "``"),
                name.replace('`', "``"),
                target,
                suffix
            ));
        }

        // 6. Role grants (grouped by WITH ADMIN OPTION).
        if !direct_roles.is_empty() {
            let mut plain: Vec<String> = direct_roles
                .iter()
                .filter(|(_, admin)| !admin)
                .map(|(r, _)| r.format_sql())
                .collect();
            let mut admin: Vec<String> = direct_roles
                .iter()
                .filter(|(_, a)| *a)
                .map(|(r, _)| r.format_sql())
                .collect();
            plain.sort();
            admin.sort();
            if !plain.is_empty() {
                lines.push(format!("GRANT {} TO {}", plain.join(", "), target));
            }
            if !admin.is_empty() {
                lines.push(format!(
                    "GRANT {} TO {} WITH ADMIN OPTION",
                    admin.join(", "),
                    target
                ));
            }
        }

        lines
    }
}

/// Multi-core lock-free-read ACL store synced from Raft state machine commits.
///
/// Connections check [`AclStore::generation`] with a single `AtomicU64::load`
/// (pure L1 Shared state across all cores) and only acquire the `RwLock` read
/// handle on the cold path when the generation changes or active roles change.
pub struct AclStore {
    generation: AtomicU64,
    snapshot: RwLock<Arc<AclSnapshot>>,
}

impl Default for AclStore {
    fn default() -> Self {
        Self::new()
    }
}

impl AclStore {
    /// Create an empty store at generation 1.
    pub fn new() -> Self {
        Self {
            generation: AtomicU64::new(1),
            snapshot: RwLock::new(Arc::new(AclSnapshot::default())),
        }
    }

    /// Current ACL generation counter. Hot-path readers compare this against
    /// their session-cached generation before touching any lock.
    #[inline]
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Obtain a cloned `Arc` to the current immutable [`AclSnapshot`].
    pub fn snapshot(&self) -> Arc<AclSnapshot> {
        Arc::clone(&self.snapshot.read())
    }

    /// Replace the snapshot atomically and bump the generation counter so all
    /// sessions refresh before their next statement.
    pub fn replace(&self, snapshot: AclSnapshot) {
        *self.snapshot.write() = Arc::new(snapshot);
        self.generation.fetch_add(1, Ordering::Release);
    }

    /// Reload accounts, roles, role edges, and grants from the 4 auth system
    /// tables in `storage`, atomically publishing the new snapshot.
    pub async fn reload_from_storage(&self, storage: &dyn StorageEngine) -> Result<(), String> {
        let user_rows = crate::catalog::store::scan_rows(storage, SYSTEM_USERS)
            .await
            .map_err(|e| format!("Failed to scan mysql.users: {e}"))?;
        let grant_rows = crate::catalog::store::scan_rows(storage, SYSTEM_GRANTS)
            .await
            .map_err(|e| format!("Failed to scan mysql.grants: {e}"))?;
        let role_rows = crate::catalog::store::scan_rows(storage, SYSTEM_ROLES)
            .await
            .map_err(|e| format!("Failed to scan mysql.roles: {e}"))?;
        let role_grant_rows = crate::catalog::store::scan_rows(storage, SYSTEM_ROLE_GRANTS)
            .await
            .map_err(|e| format!("Failed to scan mysql.role_grants: {e}"))?;

        let mut users = Vec::with_capacity(user_rows.len());
        for stored in user_rows {
            let vals = stored.row.values();
            let (Some(Datum::String(username)), Some(Datum::String(host))) =
                (vals.first(), vals.get(1))
            else {
                continue;
            };
            let password_hash = match vals.get(2) {
                Some(Datum::String(s)) => s.clone(),
                _ => String::new(),
            };
            let auth_plugin = match vals.get(3) {
                Some(Datum::String(s)) => s.clone(),
                _ => "mysql_native_password".to_string(),
            };
            let account_locked = matches!(vals.get(6), Some(Datum::Bool(true)));
            let password_expired = matches!(vals.get(7), Some(Datum::Bool(true)));
            let default_roles = match vals.get(10) {
                Some(Datum::String(json)) if !json.is_empty() => {
                    serde_json::from_str(json).unwrap_or_default()
                }
                _ => DefaultRoles::None,
            };
            users.push(AclUser {
                account: AccountId::new(username, host),
                password_hash,
                auth_plugin,
                account_locked,
                password_expired,
                default_roles,
            });
        }

        let mut roles = BTreeSet::new();
        for stored in role_rows {
            let vals = stored.row.values();
            let Some(Datum::String(role_name)) = vals.first() else {
                continue;
            };
            let role_host = match vals.get(1) {
                Some(Datum::String(h)) => h.as_str(),
                _ => "%",
            };
            roles.insert(AccountId::new(role_name, role_host));
        }

        let mut grants = Vec::with_capacity(grant_rows.len());
        for stored in grant_rows {
            let vals = stored.row.values();
            if vals.len() < 8 {
                continue;
            }
            let (
                Some(Datum::String(grantee)),
                Some(Datum::String(grantee_host)),
                Some(Datum::String(priv_str)),
                Some(Datum::String(obj_type)),
            ) = (vals.first(), vals.get(1), vals.get(3), vals.get(4))
            else {
                continue;
            };
            let Some(privilege) = Privilege::parse(priv_str) else {
                continue;
            };
            let db_name = match vals.get(5) {
                Some(Datum::String(s)) => Some(s.as_str()),
                _ => None,
            };
            let tbl_name = match vals.get(6) {
                Some(Datum::String(s)) => Some(s.as_str()),
                _ => None,
            };
            let object = match obj_type.as_str() {
                "GLOBAL" => PrivilegeObject::Global,
                "DATABASE" => PrivilegeObject::Database(db_name.unwrap_or("").to_ascii_lowercase()),
                "TABLE" => PrivilegeObject::Table {
                    database: db_name.unwrap_or("").to_ascii_lowercase(),
                    table: tbl_name.unwrap_or("").to_string(),
                },
                "PROCEDURE" => PrivilegeObject::routine(
                    RoutineKind::Procedure,
                    db_name.unwrap_or(""),
                    tbl_name.unwrap_or(""),
                ),
                "FUNCTION" => PrivilegeObject::routine(
                    RoutineKind::Function,
                    db_name.unwrap_or(""),
                    tbl_name.unwrap_or(""),
                ),
                _ => continue,
            };
            let with_grant_option = matches!(vals.get(7), Some(Datum::Bool(true)));
            grants.push(GrantEntry {
                grantee: grantee.clone(),
                grantee_host: HostPattern::new(grantee_host),
                privilege,
                object,
                with_grant_option,
            });
        }

        let mut role_edges = Vec::with_capacity(role_grant_rows.len());
        for stored in role_grant_rows {
            let vals = stored.row.values();
            let (
                Some(Datum::String(username)),
                Some(Datum::String(host)),
                Some(Datum::String(role_name)),
            ) = (vals.first(), vals.get(1), vals.get(2))
            else {
                continue;
            };
            let role_host = match vals.get(3) {
                Some(Datum::String(h)) => h.as_str(),
                _ => "%",
            };
            let with_admin = matches!(vals.get(4), Some(Datum::Bool(true)));
            role_edges.push((
                AccountId::new(username, host),
                AccountId::new(role_name, role_host),
                with_admin,
            ));
        }

        self.replace(AclSnapshot::from_parts(users, roles, grants, role_edges));
        Ok(())
    }
}

/// Check if a set of grants satisfies a required privilege.
pub fn check_privilege(grants: &[GrantEntry], required: &RequiredPrivilege) -> bool {
    grants
        .iter()
        .any(|grant| grant.covers(required.privilege, &required.object))
}

/// Check if a set of grants satisfies all required privileges.
pub fn check_privileges(grants: &[GrantEntry], required: &[RequiredPrivilege]) -> bool {
    required.iter().all(|req| check_privilege(grants, req))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_host_pattern_matches_and_specificity() {
        let any = HostPattern::any();
        assert!(any.matches("example.com", None));
        assert!(any.matches("192.168.1.1", None));

        let localhost = HostPattern::localhost();
        assert!(localhost.matches("localhost", None));
        assert!(localhost.matches("127.0.0.1", None));
        assert!(localhost.matches("::1", None));
        assert!(!localhost.matches("192.168.1.1", None));

        let prefix = HostPattern::new("192.168.%");
        assert!(prefix.matches("192.168.1.1", None));
        assert!(prefix.matches("192.168.100.200", None));
        assert!(!prefix.matches("10.0.0.1", None));

        let suffix = HostPattern::new("%.example.com");
        assert!(suffix.matches("db.example.com", None));
        assert!(!suffix.matches("db.other.com", None));

        let single = HostPattern::new("10.0.0._");
        assert!(single.matches("10.0.0.5", None));
        assert!(!single.matches("10.0.0.55", None));

        let exact = HostPattern::new("db.example.com");
        assert!(exact.matches("db.example.com", None));
        assert!(!exact.matches("other.example.com", None));

        assert!(exact.specificity_key() > localhost.specificity_key());
        assert!(localhost.specificity_key() > HostPattern::new("192.168.1.%").specificity_key());
        assert!(
            HostPattern::new("192.168.1.%").specificity_key()
                > HostPattern::new("192.168.%").specificity_key()
        );
        assert!(HostPattern::new("192.168.%").specificity_key() > any.specificity_key());
    }

    #[test]
    fn test_privilege_object_covers() {
        let global = PrivilegeObject::Global;
        let db = PrivilegeObject::Database("mydb".to_string());
        let table = PrivilegeObject::Table {
            database: "mydb".to_string(),
            table: "users".to_string(),
        };
        let proc_obj = PrivilegeObject::routine(RoutineKind::Procedure, "mydb", "do_work");

        assert!(global.covers(&global));
        assert!(global.covers(&db));
        assert!(global.covers(&table));
        assert!(global.covers(&proc_obj));

        assert!(!db.covers(&global));
        assert!(db.covers(&db));
        assert!(db.covers(&table));
        assert!(db.covers(&proc_obj));

        assert!(!table.covers(&global));
        assert!(!table.covers(&db));
        assert!(table.covers(&table));
        assert!(!table.covers(&proc_obj));

        assert!(proc_obj.covers(&PrivilegeObject::routine(
            RoutineKind::Procedure,
            "MYDB",
            "DO_WORK"
        )));
        assert!(!proc_obj.covers(&PrivilegeObject::routine(
            RoutineKind::Function,
            "mydb",
            "do_work"
        )));
    }

    #[test]
    fn test_transitive_roles_and_cycle_safety() {
        let alice = AccountId::new("alice", "%");
        let r1 = AccountId::new("r1", "%");
        let r2 = AccountId::new("r2", "%");

        let users = vec![AclUser {
            account: alice.clone(),
            password_hash: String::new(),
            auth_plugin: "mysql_native_password".to_string(),
            account_locked: false,
            password_expired: false,
            default_roles: DefaultRoles::List(vec![r1.clone()]),
        }];
        let roles = [r1.clone(), r2.clone()].into_iter().collect();
        let grants = vec![
            GrantEntry {
                grantee: "r2".to_string(),
                grantee_host: HostPattern::any(),
                privilege: Privilege::Select,
                object: PrivilegeObject::Database("app".to_string()),
                with_grant_option: false,
            },
            GrantEntry {
                grantee: "r1".to_string(),
                grantee_host: HostPattern::any(),
                privilege: Privilege::ConnectionAdmin,
                object: PrivilegeObject::Global,
                with_grant_option: false,
            },
        ];
        // Cycle: r1 -> r2 -> r1, and alice -> r1
        let role_edges = vec![
            (alice.clone(), r1.clone(), false),
            (r1.clone(), r2.clone(), false),
            (r2.clone(), r1.clone(), false),
        ];

        let snap = AclSnapshot::from_parts(users, roles, grants, role_edges);
        let active: BTreeSet<AccountId> = [r1.clone()].into_iter().collect();
        let eff = snap.compile_effective(&alice, &active);

        assert!(eff.has_privilege(&RequiredPrivilege::select("app", "orders")));
        assert!(!eff.has_privilege(&RequiredPrivilege::delete("app", "orders")));
        assert!(eff.can_kill_other());
        assert!(!eff.can_set_global());

        // Without active role, alice lacks both
        let eff_none = snap.compile_effective(&alice, &BTreeSet::new());
        assert!(!eff_none.has_privilege(&RequiredPrivilege::select("app", "orders")));
        assert!(!eff_none.can_kill_other());
    }

    #[test]
    fn test_authorize_proof_and_error_codes() {
        let bob = AccountId::new("bob", "%");
        let users = vec![AclUser {
            account: bob.clone(),
            password_hash: String::new(),
            auth_plugin: "mysql_native_password".to_string(),
            account_locked: false,
            password_expired: false,
            default_roles: DefaultRoles::None,
        }];
        let grants = vec![GrantEntry {
            grantee: "bob".to_string(),
            grantee_host: HostPattern::any(),
            privilege: Privilege::Select,
            object: PrivilegeObject::Table {
                database: "shop".to_string(),
                table: "items".to_string(),
            },
            with_grant_option: false,
        }];
        let snap = AclSnapshot::from_parts(users, BTreeSet::new(), grants, vec![]);
        let eff = snap.compile_effective(&bob, &BTreeSet::new());

        assert!(eff
            .authorize(
                &[RequiredPrivilege::select("shop", "items").into()],
                "127.0.0.1"
            )
            .is_ok());

        let err = eff
            .authorize(
                &[RequiredPrivilege::insert("shop", "items").into()],
                "127.0.0.1",
            )
            .unwrap_err();
        assert_eq!(err.code, 1142);

        let err_db = eff
            .authorize(
                &[PrivilegeRequirement::AnyOnDatabase("secret".to_string())],
                "127.0.0.1",
            )
            .unwrap_err();
        assert_eq!(err_db.code, 1044);

        let err_global = eff
            .authorize(
                &[PrivilegeRequirement::AnyOf(vec![
                    RequiredPrivilege::global(Privilege::Super),
                    RequiredPrivilege::global(Privilege::ConnectionAdmin),
                ])],
                "127.0.0.1",
            )
            .unwrap_err();
        assert_eq!(err_global.code, 1227);
    }

    #[test]
    fn test_acl_store_generation_bumps_on_replace() {
        let store = AclStore::new();
        let g0 = store.generation();
        store.replace(AclSnapshot::default());
        assert_eq!(store.generation(), g0 + 1);
    }

    #[test]
    fn test_find_user_prefers_more_specific_host() {
        let users = vec![
            AclUser {
                account: AccountId::new("app", "%"),
                password_hash: "any_hash".to_string(),
                auth_plugin: "mysql_native_password".to_string(),
                account_locked: false,
                password_expired: false,
                default_roles: DefaultRoles::None,
            },
            AclUser {
                account: AccountId::new("app", "127.0.0.1"),
                password_hash: "exact_hash".to_string(),
                auth_plugin: "mysql_native_password".to_string(),
                account_locked: false,
                password_expired: false,
                default_roles: DefaultRoles::None,
            },
            AclUser {
                account: AccountId::new("app", "localhost"),
                password_hash: "local_hash".to_string(),
                auth_plugin: "mysql_native_password".to_string(),
                account_locked: false,
                password_expired: false,
                default_roles: DefaultRoles::None,
            },
        ];
        let snap = AclSnapshot::from_parts(users, BTreeSet::new(), vec![], vec![]);
        let ip: IpAddr = "127.0.0.1".parse().unwrap();
        let matched = snap.find_user("app", "127.0.0.1", Some(&ip)).unwrap();
        assert_eq!(matched.account.host, "127.0.0.1");
        assert_eq!(matched.password_hash, "exact_hash");

        let remote_ip: IpAddr = "10.0.0.9".parse().unwrap();
        let matched_remote = snap.find_user("app", "10.0.0.9", Some(&remote_ip)).unwrap();
        assert_eq!(matched_remote.account.host, "%");
        assert_eq!(matched_remote.password_hash, "any_hash");
    }
}
