//! Session state for RooDB connections

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::executor::context::SharedWriteSet;
use crate::executor::Datum;
use crate::raft::RowChange;
use crate::sql::{DiagnosticCondition, DiagnosticLevel, DiagnosticsArea, SqlMode};
use crate::storage::row_id::allocate_row_id_batch;
use crate::txn::write_set::Mark;
use crate::txn::{IsolationLevel, TimeoutConfig};

/// Thread-safe per-session user variable storage (@var)
pub type UserVariables = Arc<RwLock<HashMap<String, Datum>>>;

/// Default batch size for row ID allocation
const ROW_ID_BATCH_SIZE: u64 = 1000;

/// Pre-allocated batch of IDs for session-local allocation
///
/// This reduces atomic contention by allocating IDs in batches.
/// When the batch is exhausted, a new batch is allocated from the global counter.
#[derive(Debug, Clone)]
pub struct IdBatch {
    /// Next local ID to allocate
    next_local: u64,
    /// End of the allocated range (exclusive)
    end_local: u64,
}

impl IdBatch {
    /// Create an empty batch (will allocate on first use)
    pub fn empty() -> Self {
        Self {
            next_local: 0,
            end_local: 0,
        }
    }

    /// Check if the batch is exhausted
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.next_local >= self.end_local
    }

    /// Get the next ID from this batch, or None if exhausted
    #[inline]
    pub fn next_id(&mut self) -> Option<u64> {
        if self.next_local < self.end_local {
            let local = self.next_local;
            self.next_local += 1;
            Some(local)
        } else {
            None
        }
    }

    /// Refill this batch from the global allocator
    fn refill(&mut self, count: u64) {
        let start = allocate_row_id_batch(count);
        self.next_local = start;
        self.end_local = start + count;
    }
}

/// Backwards-compatible alias for [`DiagnosticCondition`].
pub type Warning = DiagnosticCondition;

/// A savepoint of the open transaction: where in its write set it was
/// set.
#[derive(Debug, Clone)]
pub struct Savepoint {
    pub name: String,
    pub at: crate::txn::write_set::Mark,
    /// The trigger depth it was set at: a trigger's savepoints are its
    /// own, as a stored function's are in MySQL.
    pub level: u32,
}

impl Savepoint {
    /// Whether this is the savepoint `name` names: in MySQL whatever the
    /// case, in T-SQL (`exact`) only as written.
    pub fn is(&self, name: &str, exact: bool) -> bool {
        if exact {
            self.name == name
        } else {
            self.name.to_lowercase() == name.to_lowercase()
        }
    }
}

/// A table the session holds by `LOCK TABLES`, or one such a lock brought
/// with it: a view's tables, the tables a written table's triggers use.
#[derive(Debug, Clone)]
pub struct TableLock {
    pub table: crate::catalog::TableName,
    /// What statements must call it to use this lock: its alias, or its
    /// own name.
    pub alias: String,
    /// `WRITE`, else `READ`.
    pub write: bool,
    /// Brought by another lock rather than named.
    pub implicit: bool,
    /// For a view: the tables and views it reads. Each use of the view
    /// uses an implicit lock of each of them too.
    pub covers: Vec<crate::catalog::TableName>,
    /// A temporary table of the session: locked by nobody else anyway.
    pub temporary: bool,
}

/// The session's `LOCK TABLES` (see [`Session::locked_tables`]).
#[derive(Debug, Clone, Default)]
pub struct LockedTables {
    pub locks: Vec<TableLock>,
    /// On a secondary, which takes no locks against the primary's
    /// writes: the snapshot plain reads go through until `UNLOCK TABLES`.
    pub view: Option<TxnView>,
}

/// A transaction's snapshot (see [`Session::txn_view`]).
#[derive(Debug, Clone)]
pub struct TxnView {
    /// The snapshot.
    pub view: crate::txn::ReadView,
    /// The catalog's version, read before the snapshot was taken: while
    /// the catalog is still at it, no table has changed since.
    pub catalog_version: u64,
}

/// Active or idle XA transaction attached to a session (detached on `XA PREPARE`).
#[derive(Debug, Clone)]
pub struct SessionXaState {
    pub xid: crate::txn::XaXid,
    pub idle: bool,
    /// Set when the XA transaction's underlying local txn was rolled back by
    /// deadlock (1213), requiring `XA ROLLBACK` and rejecting other work with
    /// `1614 XA_RBDEADLOCK`.
    pub rollback_only: bool,
}

/// A SQL-level `PREPARE stmt FROM 'sql'` entry, remembering inferred parameter
/// types from the first non-NULL `EXECUTE` (matching MySQL 8.0 `Item_param`).
#[derive(Debug, Clone)]
pub struct SqlPreparedStmt {
    pub sql: String,
    pub param_types: Vec<Option<crate::catalog::DataType>>,
}

/// Per-connection session state
#[derive(Debug, Clone)]
pub struct Session {
    /// Unique connection identifier
    pub connection_id: u32,
    /// Currently selected database (USE db)
    pub database: Option<String>,
    /// Authenticated username
    pub user: String,
    /// Matched grant account (`user@host_pattern`) from `mysql.users`
    pub account: Option<crate::sql::AccountId>,
    /// Client connecting host string (for `USER()`)
    pub client_host: String,
    /// Currently active roles in this session (`SET ROLE`)
    pub active_roles: BTreeSet<crate::sql::AccountId>,
    /// Generation-tagged pre-flattened effective privileges (zero-lock hot path)
    cached_acl: Option<(u64, crate::sql::EffectivePrivileges)>,
    /// Saved `(account, active_roles)` frames while executing inside a
    /// `SQL SECURITY DEFINER` procedure, function, or trigger.
    security_stack: Vec<(
        Option<crate::sql::AccountId>,
        BTreeSet<crate::sql::AccountId>,
    )>,

    // Transaction state
    /// Active transaction ID (None = autocommit mode, no explicit transaction)
    pub current_txn: Option<u64>,
    /// The snapshot the open transaction's plain reads go through, once
    /// it has one: under REPEATABLE READ the first plain read of a table
    /// takes it, or `START TRANSACTION WITH CONSISTENT SNAPSHOT` does. Dropped when the
    /// transaction ends.
    pub txn_view: Option<TxnView>,
    /// The open transaction's savepoints, oldest first. Dropped when the
    /// transaction ends.
    pub savepoints: Vec<Savepoint>,
    /// What `LOCK TABLES` holds, while it does ("locked tables mode"):
    /// statements may then use those tables alone, and as locked. Until
    /// `UNLOCK TABLES`, another `LOCK TABLES`, `START TRANSACTION`, a
    /// reset or the end of the connection.
    pub locked_tables: Option<LockedTables>,
    /// Whether this session currently holds `FLUSH TABLES WITH READ LOCK`
    /// (`SharedReadOnly` on [`crate::txn::global_read_lock_name()`] under
    /// `owner::global_read_lock(connection_id)`).
    pub global_read_lock: bool,
    /// Currently attached XA transaction branch (`ACTIVE` or `IDLE`); `None`
    /// outside an XA transaction or once detached by `XA PREPARE`.
    pub xa_state: Option<SessionXaState>,
    /// Whether autocommit is enabled (default: true)
    pub autocommit: bool,
    /// Whether foreign key checks are enforced for this session
    /// (`@@SESSION.foreign_key_checks`, default: true).
    pub foreign_key_checks: bool,
    /// Transaction isolation level for this session
    /// (`@@SESSION.transaction_isolation`)
    pub isolation_level: IsolationLevel,
    /// Whether this session's transactions are read-only
    /// (`@@SESSION.transaction_read_only`)
    pub transaction_read_only: bool,
    /// The characteristics `SET TRANSACTION` (no scope) gave the next
    /// transaction. As in MySQL they hold until a transaction ends by
    /// COMMIT, ROLLBACK or an implicit commit; autocommit statements use
    /// them and leave them.
    pub next_transaction: crate::sql::txn_stmt::Characteristics,
    /// The characteristics of the transaction begun last: the open one, or
    /// the autocommit statement's.
    pub active: crate::txn::TxnTraits,
    /// What a COMMIT or ROLLBACK that names neither CHAIN nor RELEASE does
    /// after (`@@SESSION.completion_type`).
    pub completion_type: crate::txn::CompletionType,
    /// How long a statement waits for a row lock another transaction holds
    /// (`innodb_lock_wait_timeout`).
    pub lock_wait_timeout: std::time::Duration,
    /// How long a statement waits for a metadata lock: for a schema change
    /// to finish with a table, or, as a schema change, for the statements
    /// and transactions that use it (`lock_wait_timeout`).
    pub metadata_lock_wait: std::time::Duration,
    /// Whether this is a read-only connection (connected to replica)
    pub is_read_only: bool,
    /// Per-session timeout configuration
    pub timeout_config: TimeoutConfig,
    /// The uncommitted changes: of the open transaction (proposed on
    /// COMMIT), or under autocommit of the statement running (proposed when
    /// it ends). Shared with the executors of its statements.
    writes: SharedWriteSet,

    // ID batching for reduced atomic contention
    /// Pre-allocated batch of row IDs for this session
    row_id_batch: IdBatch,

    // Diagnostics area (warnings, notes, errors)
    /// Per-statement diagnostics area backing SHOW WARNINGS/ERRORS and wire counts
    pub diagnostics: DiagnosticsArea,

    // User variables (@var)
    /// Per-session user variable storage
    user_variables: UserVariables,

    /// SQL-level prepared statements (PREPARE stmt FROM 'sql')
    pub sql_prepared_stmts: std::collections::HashMap<String, SqlPreparedStmt>,

    /// Active SQL modes (MySQL 8.0 bitmask)
    sql_mode: SqlMode,

    /// Connection collation (`@@SESSION.collation_connection`)
    pub collation_connection: crate::collation::CollationId,
    /// Client character set (`@@SESSION.character_set_client`)
    pub character_set_client: crate::collation::CharsetId,
    /// Server-level `--sysdate-is-now` setting (persists across `COM_RESET_CONNECTION`).
    pub sysdate_is_now: bool,
    /// Results character set (`@@SESSION.character_set_results`; `None` when set to `NULL`)
    pub character_set_results: Option<crate::collation::CharsetId>,
    /// Session `auto_increment_increment` (1..=65535, default 1)
    pub auto_increment_increment: u64,
    /// Session `auto_increment_offset` (1..=65535, default 1)
    pub auto_increment_offset: u64,
    /// Session `time_zone` (default `"SYSTEM"`)
    pub time_zone: String,
    /// Session overrides for MySQL 8.0 compatibility system variables
    pub compat_sysvars: HashMap<crate::sql::SysVar, crate::sql::SysVarValue>,
    /// Client-sent statements executed in this session (`SHOW STATUS LIKE 'Questions'`).
    pub questions: u64,
}

impl Session {
    /// Create a new session with default state
    pub fn new(connection_id: u32) -> Self {
        Self {
            connection_id,
            database: None,
            user: String::new(),
            account: None,
            client_host: "localhost".to_string(),
            active_roles: BTreeSet::new(),
            cached_acl: None,
            security_stack: Vec::new(),
            // Transaction defaults
            current_txn: None,
            txn_view: None,
            savepoints: Vec::new(),
            locked_tables: None,
            global_read_lock: false,
            xa_state: None,
            autocommit: true,
            foreign_key_checks: true,
            isolation_level: IsolationLevel::default(),
            transaction_read_only: false,
            next_transaction: Default::default(),
            active: Default::default(),
            completion_type: Default::default(),
            lock_wait_timeout: std::time::Duration::from_secs(crate::txn::DEFAULT_LOCK_WAIT_SECS),
            metadata_lock_wait: std::time::Duration::from_secs(
                crate::txn::DEFAULT_METADATA_LOCK_WAIT_SECS,
            ),
            is_read_only: false,
            timeout_config: TimeoutConfig::default(),
            writes: SharedWriteSet::default(),
            // ID batching
            row_id_batch: IdBatch::empty(),
            // Diagnostics
            diagnostics: DiagnosticsArea::default(),
            // User variables
            user_variables: Arc::new(RwLock::new(HashMap::new())),
            // SQL prepared statements
            sql_prepared_stmts: std::collections::HashMap::new(),
            // SQL modes — MySQL 8.0 defaults
            sql_mode: SqlMode::DEFAULT,
            // Character set / collation session defaults — MySQL 8.0 utf8mb4_0900_ai_ci
            collation_connection: crate::collation::CollationId::DEFAULT,
            character_set_client: crate::collation::CharsetId::Utf8mb4,
            sysdate_is_now: false,
            character_set_results: Some(crate::collation::CharsetId::Utf8mb4),
            auto_increment_increment: 1,
            auto_increment_offset: 1,
            time_zone: "SYSTEM".to_string(),
            compat_sysvars: HashMap::new(),
            questions: 0,
            // Temporary tables
        }
    }

    /// Reset per-session status counters (`FLUSH STATUS`).
    pub fn flush_status(&mut self) {
        self.questions = 0;
        let mut w = self.user_variables.write();
        w.remove("__sys_sort_scan");
        w.remove("__sys_sort_rows");
        w.remove("__sys_sort_range");
        w.remove("__sys_sort_merge_passes");
    }

    /// Initialize evaluator flags from the current sql_mode.
    /// Call after creating a session to sync UserVariables with sql_mode.
    pub fn init_eval_flags(&self) {
        self.sync_sql_mode_flags();
        self.sync_auto_inc_vars();
        // Store connection_id for advisory lock ownership
        {
            use crate::executor::datum::Datum;
            let mut w = self.user_variables.write();
            w.insert(
                "__sys_connection_id".to_string(),
                Datum::Int(self.connection_id as i64),
            );
            if self.sysdate_is_now {
                w.insert(
                    crate::executor::eval::SYSDATE_IS_NOW_VAR.to_string(),
                    Datum::Bool(true),
                );
            }
            // Store user, current_user, current_role and database for SQL session functions
            let user_str = format!("{}@{}", self.user, self.client_host);
            let cur_user_str = match &self.account {
                Some(acc) => acc.to_string(),
                None => user_str.clone(),
            };
            w.insert("__sys_user".to_string(), Datum::String(user_str));
            w.insert(
                "__sys_current_user".to_string(),
                Datum::String(cur_user_str),
            );
            w.insert(
                "__sys_current_role".to_string(),
                Datum::String(Self::format_active_roles(&self.active_roles)),
            );
            w.insert(
                "__sys_database".to_string(),
                match &self.database {
                    Some(db) => Datum::String(db.clone()),
                    None => Datum::Null,
                },
            );
        }
    }

    /// Take the `GLOBAL` values of the transaction variables, as a session
    /// does at login and reset.
    pub fn apply_defaults(&mut self, defaults: crate::txn::SessionDefaults) {
        self.isolation_level = defaults.traits.isolation;
        self.transaction_read_only = defaults.traits.read_only;
        self.autocommit = defaults.autocommit;
        self.completion_type = defaults.completion;
        self.foreign_key_checks = defaults.foreign_key_checks;
    }

    /// Take the `GLOBAL` values of dynamic system variables, as a session does
    /// at login and reset.
    pub fn apply_global_sysvars(&mut self, global: &crate::sql::GlobalSysVars) {
        self.sql_mode = global.sql_mode;
        self.diagnostics.set_max_error_count(global.max_error_count);
        self.auto_increment_increment = global.auto_increment_increment;
        self.auto_increment_offset = global.auto_increment_offset;
        self.collation_connection = global.collation_connection;
        self.character_set_client = global.character_set_client;
        self.character_set_results = global.character_set_results;
        self.time_zone = global.time_zone.clone();
        self.compat_sysvars = global.compat.clone();
        self.sync_sql_mode_flags();
        self.sync_auto_inc_vars();
        self.set_user_variable("__sys_time_zone", Datum::String(self.time_zone.clone()));
        let engine = match self
            .compat_sysvars
            .get(&crate::sql::SysVar::DefaultStorageEngine)
        {
            Some(crate::sql::SysVarValue::String(s)) if !s.is_empty() => {
                crate::executor::eval::canonical_storage_engine_name(s)
            }
            _ => "RooDB".to_string(),
        };
        self.set_user_variable(
            crate::executor::eval::DEFAULT_STORAGE_ENGINE_VAR,
            Datum::String(engine),
        );
    }

    /// Return the session to its state at login: variables, SQL modes,
    /// autocommit, isolation level, warnings and SQL-level prepared
    /// statements. The user, the selected database and any open
    /// transaction are left to the caller.
    pub fn reset(&mut self) {
        self.autocommit = true;
        self.foreign_key_checks = true;
        self.isolation_level = IsolationLevel::default();
        self.transaction_read_only = false;
        self.next_transaction = Default::default();
        self.completion_type = Default::default();
        self.lock_wait_timeout = std::time::Duration::from_secs(crate::txn::DEFAULT_LOCK_WAIT_SECS);
        self.metadata_lock_wait =
            std::time::Duration::from_secs(crate::txn::DEFAULT_METADATA_LOCK_WAIT_SECS);
        self.diagnostics.clear();
        self.sql_prepared_stmts.clear();
        self.sql_mode = SqlMode::DEFAULT;
        self.auto_increment_increment = 1;
        self.auto_increment_offset = 1;
        self.time_zone = "SYSTEM".to_string();
        self.compat_sysvars.clear();
        self.user_variables.write().clear();
        self.init_eval_flags();
        self.set_user_variable("__sys_time_zone", Datum::String(self.time_zone.clone()));
    }

    /// Create a new session for a replica (read-only)
    pub fn new_read_only(connection_id: u32) -> Self {
        let mut session = Self::new(connection_id);
        session.is_read_only = true;
        session
    }

    /// Format active roles for `CURRENT_ROLE()` (MySQL 8.0 format: `` `r`@`h`,... `` or `NONE`).
    pub fn format_active_roles(roles: &BTreeSet<crate::sql::AccountId>) -> String {
        if roles.is_empty() {
            "NONE".to_string()
        } else {
            roles
                .iter()
                .map(|r| {
                    format!(
                        "`{}`@`{}`",
                        r.user.replace('`', "``"),
                        r.host.replace('`', "``")
                    )
                })
                .collect::<Vec<_>>()
                .join(",")
        }
    }

    /// Populate session identity after authentication succeeds.
    pub fn set_authenticated(&mut self, auth: crate::server::auth::AuthenticatedAccount) {
        self.user = auth.account.user.clone();
        self.account = Some(auth.account);
        self.client_host = auth.client_host;
        self.active_roles = auth.initial_roles;
        self.cached_acl = None;
        self.sync_identity_vars();
    }

    /// Set the authenticated user (helper for internal tests).
    pub fn set_user(&mut self, user: String) {
        self.account = Some(crate::sql::AccountId::with_any_host(&user));
        self.user = user;
        self.cached_acl = None;
        self.sync_identity_vars();
    }

    /// Update active roles for `SET ROLE` and invalidate the local ACL cache.
    pub fn set_active_roles(&mut self, roles: BTreeSet<crate::sql::AccountId>) {
        self.active_roles = roles;
        self.cached_acl = None;
        self.user_variables.write().insert(
            "__sys_current_role".to_string(),
            Datum::String(Self::format_active_roles(&self.active_roles)),
        );
    }

    /// Sync `__sys_user`, `__sys_current_user`, and `__sys_current_role` in user_variables.
    pub fn sync_identity_vars(&self) {
        let user_str = format!("{}@{}", self.user, self.client_host);
        let cur_user_str = match &self.account {
            Some(acc) => acc.to_string(),
            None => user_str.clone(),
        };
        let mut w = self.user_variables.write();
        w.insert("__sys_user".to_string(), Datum::String(user_str));
        w.insert(
            "__sys_current_user".to_string(),
            Datum::String(cur_user_str),
        );
        w.insert(
            "__sys_current_role".to_string(),
            Datum::String(Self::format_active_roles(&self.active_roles)),
        );
    }

    /// Temporarily override `__sys_current_user` (used by DEFINER security contexts).
    pub fn sync_current_user_var(&self, account: &crate::sql::AccountId) {
        self.user_variables.write().insert(
            "__sys_current_user".to_string(),
            Datum::String(account.to_string()),
        );
    }

    /// Push a `SQL SECURITY DEFINER` context onto the session security stack.
    ///
    /// Fails with MySQL 1449 (`ER_NO_SUCH_USER`) if `definer` no longer exists.
    /// Callers MUST pair every `Ok(())` with [`Session::pop_security_context`].
    pub fn push_definer_context(
        &mut self,
        acl_store: &crate::sql::AclStore,
        definer: &crate::sql::AccountId,
    ) -> Result<(), crate::sql::AuthzError> {
        let snap = acl_store.snapshot();
        if !snap.account_or_role_exists(definer) {
            return Err(crate::sql::AuthzError::no_such_definer(definer));
        }
        let definer_roles = snap
            .get_user(definer)
            .map(|u| snap.login_roles(u, false))
            .unwrap_or_default();
        let prev_account = self.account.replace(definer.clone());
        let prev_roles = std::mem::replace(&mut self.active_roles, definer_roles);
        self.security_stack.push((prev_account, prev_roles));
        self.cached_acl = None;
        self.sync_current_user_var(definer);
        self.user_variables.write().insert(
            "__sys_current_role".to_string(),
            Datum::String(Self::format_active_roles(&self.active_roles)),
        );
        Ok(())
    }

    /// Pop the innermost `SQL SECURITY DEFINER` frame and restore the caller's
    /// account, active roles, and `CURRENT_USER()` / `CURRENT_ROLE()` state.
    pub fn pop_security_context(&mut self) {
        if let Some((prev_account, prev_roles)) = self.security_stack.pop() {
            self.account = prev_account;
            self.active_roles = prev_roles;
            self.cached_acl = None;
            self.sync_identity_vars();
        }
    }

    /// Return the session's pre-flattened effective privileges.
    ///
    /// Hot path: one `AtomicU64::load(Acquire)` and direct reference return
    /// (zero locks, zero `Arc` clones, zero allocations). Cold path refreshes
    /// from `acl_store` only when the global ACL generation has advanced or
    /// `SET ROLE` invalidated the local cache.
    #[inline]
    pub fn effective_privileges(
        &mut self,
        acl_store: &crate::sql::AclStore,
    ) -> &crate::sql::EffectivePrivileges {
        let gen = acl_store.generation();
        let stale = !matches!(self.cached_acl, Some((g, _)) if g == gen);
        if stale {
            let mut pruned_roles = false;
            let eff = match &self.account {
                Some(account) => {
                    let snap = acl_store.snapshot();
                    // Prune any active roles that were revoked or dropped since the last generation.
                    if !self.active_roles.is_empty() {
                        let direct = snap.direct_roles(account);
                        let before = self.active_roles.len();
                        self.active_roles
                            .retain(|r| direct.iter().any(|(dr, _)| dr == r));
                        pruned_roles = self.active_roles.len() != before;
                    }
                    snap.compile_effective(account, &self.active_roles)
                }
                None => crate::sql::EffectivePrivileges::empty(crate::sql::AccountId::new(
                    &self.user, "%",
                )),
            };
            if pruned_roles {
                self.sync_identity_vars();
            }
            self.cached_acl = Some((gen, eff));
        }
        &self.cached_acl.as_ref().expect("cached_acl populated").1
    }

    /// Set the current database
    pub fn set_database(&mut self, database: Option<String>) {
        self.database = database;
        // Sync to user variables for DATABASE()/SCHEMA() function
        let mut w = self.user_variables.write();
        w.insert(
            "__sys_database".to_string(),
            match &self.database {
                Some(db) => crate::executor::datum::Datum::String(db.clone()),
                None => crate::executor::datum::Datum::Null,
            },
        );
    }

    /// Check if we're in an explicit transaction
    pub fn in_transaction(&self) -> bool {
        self.current_txn.is_some()
    }

    /// Start a transaction
    pub fn begin_transaction(&mut self, txn_id: u64) {
        self.current_txn = Some(txn_id);
    }

    /// End the current transaction
    pub fn end_transaction(&mut self) {
        self.current_txn = None;
        self.txn_view = None;
        self.savepoints.clear();
    }

    /// Set autocommit mode
    pub fn set_autocommit(&mut self, enabled: bool) {
        self.autocommit = enabled;
    }

    /// Set isolation level
    pub fn set_isolation_level(&mut self, level: IsolationLevel) {
        self.isolation_level = level;
    }

    /// The write set, for a statement's executors to share.
    pub fn writes(&self) -> &SharedWriteSet {
        &self.writes
    }

    /// The position after the last change: where a statement beginning
    /// now begins.
    pub fn write_mark(&self) -> Mark {
        self.writes.lock().mark()
    }

    /// Undo the changes made since `mark` (by a statement that failed).
    pub fn undo_writes_since(&self, mark: Mark) {
        self.writes.lock().truncate(mark);
    }

    /// Forget every change to a key in `[start, end)` (of a temporary
    /// table dropped while they were uncommitted).
    pub fn forget_writes_in(&self, start: &[u8], end: &[u8]) {
        self.writes.lock().forget_range(start, end);
    }

    /// Clone every uncommitted change without clearing the write set.
    pub fn clone_pending_changes(&self) -> Vec<RowChange> {
        self.writes.lock().snapshot_changes()
    }

    /// Take every change, in the order made (to commit them).
    pub fn take_pending_changes(&mut self) -> Vec<RowChange> {
        self.writes.lock().drain()
    }

    /// Whether there are uncommitted changes.
    pub fn has_pending_changes(&self) -> bool {
        !self.writes.lock().is_empty()
    }

    /// Forget every uncommitted change (ROLLBACK).
    pub fn clear_pending_changes(&mut self) {
        self.writes.lock().clear();
    }

    /// Get the next row ID from this session's batch
    ///
    /// This reduces atomic contention by allocating IDs in batches of 1000.
    /// When the batch is exhausted, a new batch is allocated from the global counter.
    #[inline]
    pub fn next_row_id(&mut self) -> u64 {
        // Try to get from existing batch
        if let Some(id) = self.row_id_batch.next_id() {
            return id;
        }

        // Batch exhausted, refill and return first ID
        self.row_id_batch.refill(ROW_ID_BATCH_SIZE);
        self.row_id_batch
            .next_id()
            .expect("freshly refilled batch should have IDs")
    }

    // ============ Diagnostics (Warnings / Notes / Errors) ============

    /// Push a warning/note/error condition into the session's diagnostics area.
    pub fn add_warning(&mut self, level: &str, code: u16, message: String) {
        let lvl = DiagnosticLevel::from_str_lossy(level);
        let sqlstate = match lvl {
            DiagnosticLevel::Error => "HY000",
            DiagnosticLevel::Warning | DiagnosticLevel::Note => "01000",
        };
        self.diagnostics.push(lvl, code, sqlstate, message);
    }

    /// Push a typed diagnostic condition.
    pub fn push_diagnostic(
        &mut self,
        level: DiagnosticLevel,
        code: u16,
        sqlstate: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.diagnostics.push(level, code, sqlstate, message);
    }

    /// Begin a new non-diagnostic statement (snapshots previous counts and clears current diagnostics).
    pub fn clear_warnings(&mut self) {
        self.diagnostics.begin_statement();
    }

    /// Get the current statement's warning count (saturated to `u16` for wire packets).
    pub fn warning_count(&self) -> u16 {
        self.diagnostics.warning_count_u16()
    }

    /// Get the current statement's total condition count (`SHOW COUNT(*) WARNINGS`).
    pub fn total_warning_count(&self) -> u64 {
        self.diagnostics.warning_count()
    }

    /// Get the current statement's error count (`SHOW COUNT(*) ERRORS`).
    pub fn total_error_count(&self) -> u64 {
        self.diagnostics.error_count()
    }

    /// Get a reference to accumulated conditions.
    pub fn warnings(&self) -> &[DiagnosticCondition] {
        self.diagnostics.conditions()
    }

    /// Mutable access to the session's diagnostics area.
    pub fn diagnostics_mut(&mut self) -> &mut DiagnosticsArea {
        &mut self.diagnostics
    }

    // ============ User variables (@var) ============

    /// Get a clone of the user variables handle (Arc-cloned, cheap)
    pub fn user_variables(&self) -> UserVariables {
        self.user_variables.clone()
    }

    /// Get a user variable value, returns Datum::Null if not set
    pub fn get_user_variable(&self, name: &str) -> Datum {
        let vars = self.user_variables.read();
        vars.get(&name.to_lowercase())
            .cloned()
            .unwrap_or(Datum::Null)
    }

    /// Set a user variable
    pub fn set_user_variable(&self, name: &str, value: Datum) {
        let mut vars = self.user_variables.write();
        vars.insert(name.to_lowercase(), value);
    }

    // ============ SQL Mode ============

    /// Active typed SQL mode bitflags.
    #[inline]
    pub fn sql_mode(&self) -> SqlMode {
        self.sql_mode
    }

    /// Directly set typed SQL mode and sync evaluator flags.
    pub fn set_sql_mode_flags(&mut self, mode: SqlMode) {
        self.sql_mode = mode;
        self.sync_sql_mode_flags();
    }

    /// Sync `auto_increment_increment` and `auto_increment_offset` to `user_variables`
    /// so DML executors read them without lock contention on session state.
    pub fn sync_auto_inc_vars(&self) {
        let mut w = self.user_variables.write();
        w.insert(
            "__sys_auto_inc_increment".to_string(),
            Datum::UnsignedInt(self.auto_increment_increment),
        );
        w.insert(
            "__sys_auto_inc_offset".to_string(),
            Datum::UnsignedInt(self.auto_increment_offset),
        );
    }

    /// Sync evaluator user-variable mirrors from `self.sql_mode`.
    pub fn sync_sql_mode_flags(&self) {
        self.user_variables.write().insert(
            "__sys_sql_mode_bits".to_string(),
            Datum::Int(i64::from(self.sql_mode.bits())),
        );
        crate::executor::eval::set_no_unsigned_subtraction(
            &self.user_variables,
            self.sql_mode.contains(SqlMode::NO_UNSIGNED_SUBTRACTION),
        );
        crate::executor::eval::set_error_for_division_by_zero(
            &self.user_variables,
            self.sql_mode.contains(SqlMode::ERROR_FOR_DIVISION_BY_ZERO),
        );
        crate::executor::eval::set_strict_trans_tables(
            &self.user_variables,
            self.sql_mode.is_strict(),
        );
    }

    /// Parse and set `sql_mode` from a comma-separated string, returning an error
    /// message (MySQL 1231) if any mode name is unknown.
    pub fn set_sql_mode(&mut self, mode_str: &str) -> Result<(), String> {
        let trimmed = mode_str.trim().trim_matches('\'').trim_matches('"');
        let parsed = SqlMode::parse(trimmed, SqlMode::DEFAULT)?;
        self.set_sql_mode_flags(parsed);
        Ok(())
    }

    /// Check if a specific sql_mode is active.
    pub fn has_sql_mode(&self, mode: &str) -> bool {
        SqlMode::from_name(mode).is_some_and(|flag| self.sql_mode.contains(flag))
    }

    /// Get the current sql_mode as a canonical MySQL comma-separated string.
    pub fn sql_mode_string(&self) -> String {
        self.sql_mode.to_mysql_string()
    }
}
