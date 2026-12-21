//! Statement execution for one client session.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Instant;

use parking_lot::RwLock;
use tracing::{debug, warn};

use super::{OkCommand, OkInfo, QueryError, ResponseSink, Status};
use crate::catalog::system_tables::SYSTEM_PROCEDURES;
use crate::catalog::Catalog;
use crate::catalog::TableName;
use crate::executor::cancel::{reason, Interrupt};
use crate::executor::engine::ExecutorEngine;
use crate::executor::{Datum, Executor, TransactionContext};
use crate::planner::logical::builder::LogicalPlanBuilder;
use crate::planner::optimizer::Optimizer;
use crate::planner::physical::{PhysicalPlan, PhysicalPlanner};
use crate::raft::{ChangeSet, RaftNode, RowChange};
use crate::server::connections::{Connections, Registration};
use crate::server::context::ServerContext;
use crate::server::session::Session;
use crate::server::temp_store::SessionStorage;
use crate::sql::privileges::{Privilege, PrivilegeObject, RequiredPrivilege};
use crate::sql::{Parser, Resolver, TypeChecker};
use crate::storage::StorageEngine;
use crate::txn::{IsolationLevel, MvccStorage, TransactionManager};

use super::error::{codes, states, ProtocolError, ProtocolResult};
use super::metrics;
use super::prepared::{is_diagnostic, CachedPlan, PreparedStatementManager};

/// Flush buffered result rows to the client once this many bytes are pending.
const ROW_FLUSH_BYTES: usize = 64 * 1024;

/// Internal enum for planning errors (used to avoid holding guard across await)
enum PlanError {
    Sql(crate::sql::SqlError),
    Planner(crate::planner::PlannerError),
}

/// Protocol-neutral statement execution for one client session.
///
/// Owns the session state and reports every result through its
/// [`ResponseSink`].
pub struct QueryEngine {
    /// Connection ID
    connection_id: u32,
    /// Client IP address, for host-based authentication and grants
    pub(crate) client_ip: IpAddr,
    /// Storage engine
    pub(crate) storage: Arc<dyn StorageEngine>,
    /// Catalog
    pub(crate) catalog: Arc<RwLock<Catalog>>,
    /// Session state (transactions, autocommit, isolation level)
    pub(crate) session: Session,
    /// Transaction manager
    txn_manager: Arc<TransactionManager>,
    /// Raft node for consensus
    raft_node: Arc<RaftNode>,
    /// Raft-synchronized, lock-free-read ACL store
    pub(crate) acl_store: Arc<crate::sql::AclStore>,
    /// Global `activate_all_roles_on_login` flag
    pub(crate) activate_all_roles_on_login: Arc<std::sync::atomic::AtomicBool>,
    /// Server-wide dynamic system variable defaults shared across connections.
    pub(crate) global_sysvars: Arc<RwLock<crate::sql::GlobalSysVars>>,
    /// Prepared statement manager (per-connection)
    pub(crate) prepared_stmts: PreparedStatementManager,
    /// Per-connection MVCC storage (avoids Arc::new per query)
    mvcc: Arc<MvccStorage>,
    /// This session's view of storage: its temporary tables' rows are kept
    /// here in memory, everything else is the shared engine.
    temp: Arc<SessionStorage>,
    /// Whether BEGIN inside a transaction commits it and starts another
    /// (MySQL), or opens a nested level (the TDS front-end: in T-SQL only
    /// the outermost COMMIT commits).
    pub(crate) begin_commits_open: bool,
    /// How many BEGINs are open, where transactions nest. Meaningful only
    /// while a transaction is open; see `transaction_depth`.
    nested_begins: u32,
    /// The statement being run is a query whose rows nobody receives
    /// (`SET @x = ...` runs as `SELECT @x := ...`): a result set it makes
    /// is reported as an OK.
    rows_as_ok: bool,
    /// The implicit transaction of the autocommit statement now executing:
    /// the statements nested in it (trigger bodies) run in it too, and it
    /// commits, with all their changes, when the statement that opened it
    /// ends.
    implicit_txn: Option<u64>,
    /// Set while `begin_statement` starts a statement that commits
    /// implicitly before and after (see `commits_around`): the open
    /// transaction has been committed, and the statement runs in a
    /// transaction of its own, as with autocommit, whatever `autocommit` is.
    autocommit_statement: bool,
    /// The session's metadata locks: shared on the tables its statements
    /// use, exclusive on those its schema changes change.
    mdl: Arc<crate::txn::MdlSession>,
    /// `COMMIT ... RELEASE` / `ROLLBACK ... RELEASE` ran: the protocol
    /// closes the connection once the reply has gone.
    pub(crate) close_after_reply: bool,
    /// How many triggers are running, one inside another: while any is,
    /// nothing may commit (MySQL 1422).
    trigger_depth: u32,
    /// Nested stored-routine call depth (guards unbounded recursion).
    routine_depth: u32,
    /// True while executing a `CALL` via binary `COM_STMT_EXECUTE` so multi-result
    /// checks enforce `CLIENT_PS_MULTI_RESULTS` rather than `CLIENT_MULTI_RESULTS`.
    in_prepared_call: bool,
    /// How many times the statement now being run has been planned again
    /// (see `MAX_REPLANS`).
    replans: u8,
    /// The statement now being run has used a table outside a transaction:
    /// it was a transaction of its own, and used up what `SET TRANSACTION`
    /// gave the next one (`end_of_statement`).
    ran_as_transaction: bool,
    /// The catalog's version, readable without the catalog's lock.
    catalog_version: Arc<std::sync::atomic::AtomicU64>,
    /// Where results are reported
    pub(crate) out: Box<dyn ResponseSink>,
    /// Whether this connection's work is interrupted, and why
    interrupt: Arc<Interrupt>,
    /// Every open connection, for `KILL`
    connections: Arc<Connections>,
    /// This connection's place among them
    registration: Registration,
    /// Allowed directory for `LOAD DATA INFILE` (`None` = disabled/1290)
    secure_file_priv: Option<String>,
    /// Data directory path reported by `@@datadir`
    pub(crate) data_dir: String,
    /// Client listener TCP port reported by `@@port`
    pub(crate) server_port: u16,
    /// Client listener bind address reported by `@@bind_address`
    pub(crate) bind_address: String,
    /// Replicated primary-driven online DDL / rebuild job runner
    ddl_jobs: Arc<crate::server::ddl_jobs::DdlJobRunner>,
    /// Active stored-routine local variables/parameters for native `Resolver`
    /// binding (shadows unqualified columns and avoids ordinal misparsing).
    routine_locals: Option<std::collections::HashMap<String, Datum>>,
}

/// How a statement uses the tables of its plan, for their metadata
/// locks (the table it writes, if any, is locked for writing besides).
#[derive(Debug, Clone, PartialEq, Eq)]
enum TableUse {
    /// Their definitions alone (`SHOW CREATE TABLE`, `SHOW INDEX`).
    Definition,
    /// Their rows, read.
    Read,
    /// Their rows, where the listed tables are read and locked for update
    /// (`FOR UPDATE`) and take `SW`, while all other tables take `SR`.
    /// A read `FOR SHARE` (and SERIALIZABLE's plain read) is `Read`, as in
    /// MySQL: it takes `SR`, which `LOCK TABLES ... READ` lets in.
    LockingRead(Vec<TableName>),
}

impl TableUse {
    fn of(plan: &PhysicalPlan) -> Self {
        if plan.reads_definition_only() {
            TableUse::Definition
        } else {
            let exclusive = plan.exclusive_lock_tables();
            if exclusive.is_empty() {
                TableUse::Read
            } else {
                TableUse::LockingRead(exclusive)
            }
        }
    }
}

/// What a plan was made from: the stored tables and the views it uses,
/// each as it was when the plan was made. A plan is run only with those
/// locked and still as they were.
#[derive(Debug, Clone, Default)]
struct PlanUse {
    used: Arc<[(TableName, crate::catalog::ObjectStamp)]>,
    /// Whether it uses a temporary table of the session too.
    uses_temp: bool,
    /// Whether it reads any virtual `information_schema` table.
    uses_info_schema: bool,
    /// Whether it reads any virtual `performance_schema` table.
    uses_perf_schema: bool,
    /// The catalog's version when the plan was made. While it has not
    /// moved, nothing has changed at all.
    planned_at: u64,
}

impl PlanUse {
    /// What the statement `resolver` has resolved uses, as `catalog` (the
    /// catalog it was resolved against) has it.
    fn of(resolver: &Resolver<'_>, catalog: &Catalog) -> Self {
        let used: Arc<[(TableName, crate::catalog::ObjectStamp)]> = resolver
            .used_tables()
            .into_iter()
            .map(|name| {
                let stamp = catalog.object_stamp(&name);
                (name, stamp)
            })
            .collect();
        PlanUse {
            used,
            uses_temp: resolver.used_temp_table(),
            uses_info_schema: resolver.used_info_schema(),
            uses_perf_schema: resolver.used_perf_schema(),
            planned_at: catalog.schema_version(),
        }
    }
}

/// How many times a statement is planned again because a schema change
/// got in between its planning and its locking, before it is given up
/// (error 1412). The first retry already runs with the tables locked, so
/// this is only reached by a statement whose every new plan uses yet
/// another table that has just been changed.
const MAX_REPLANS: u8 = 8;

/// Whether a plan was run.
enum Ran {
    /// It was, and the client has its answer (or its error).
    Done,
    /// It was not: the catalog changed between planning and locking.
    /// Nothing was done or sent; the statement is to be planned again.
    Stale,
}

/// Whether a plan is a query that returns rows (rather than a statement
/// that changes something and reports a count).
fn returns_rows(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::TableScan { .. }
            | PhysicalPlan::PointGet { .. }
            | PhysicalPlan::MultiGet { .. }
            | PhysicalPlan::RangeScan { .. }
            | PhysicalPlan::MultiRange { .. }
            | PhysicalPlan::Empty { .. }
            | PhysicalPlan::Filter { .. }
            | PhysicalPlan::Project { .. }
            | PhysicalPlan::Sort { .. }
            | PhysicalPlan::Limit { .. }
            | PhysicalPlan::HashDistinct { .. }
            | PhysicalPlan::HashAggregate { .. }
            | PhysicalPlan::NestedLoopJoin { .. }
            | PhysicalPlan::HashJoin { .. }
            | PhysicalPlan::Union { .. }
            | PhysicalPlan::Window { .. }
            | PhysicalPlan::SingleRow
            | PhysicalPlan::JsonTable { .. }
            | PhysicalPlan::JsonTableJoin { .. }
            | PhysicalPlan::Materialize { .. }
            | PhysicalPlan::ShowGrants { .. }
            | PhysicalPlan::ShowIndex { .. }
            | PhysicalPlan::ShowCreateTable { .. }
            | PhysicalPlan::AnalyzeTable { .. }
            | PhysicalPlan::CheckTable { .. }
            | PhysicalPlan::Explain { .. }
    )
}

/// What a client is told when its transaction lost a conflict found at
/// commit: the same as for a deadlock, since the remedy is the same.
const COMMIT_CONFLICT: &str = "Deadlock found when trying to get lock; try restarting transaction";

/// What a write gets on a node that is not the primary.
use crate::raft::NOT_PRIMARY;

mod acl;
mod admin_ddl;
mod lock_tables;
mod routine;
mod sysvar;
mod trigger_host;
mod xa;

/// A transaction variable's value, checked.
#[derive(Debug, Clone, Copy)]
enum TxnVarValue {
    Isolation(IsolationLevel),
    Flag(bool),
    Completion(crate::txn::CompletionType),
}

/// `sql` with its `?` placeholders replaced, in order, by `params`
/// (`param_literal`); `None` if the counts differ or a value has no safe
/// literal. Only the statement's own text, which the client wrote, is
/// parsed as SQL: a parameter cannot add to it, whatever it holds.
fn bind_placeholders(sql: &str, params: &[Datum]) -> Option<String> {
    let at = crate::sql::txn_stmt::placeholders(sql);
    if at.len() != params.len() {
        return None;
    }
    let mut out = String::with_capacity(sql.len() + 16 * params.len());
    let mut from = 0;
    for (offset, param) in at.into_iter().zip(params) {
        out.push_str(&sql[from..offset]);
        out.push_str(&param_literal(param)?);
        from = offset + 1;
    }
    out.push_str(&sql[from..]);
    Some(out)
}

/// A parameter as SQL that reads back as exactly it under any SQL mode:
/// numbers as digits; strings quoted with `''` for a quote and no
/// backslash in them (a backslash is `CHAR(92)`, joined in with
/// `CONCAT`); bytes in hexadecimal. `None` for a value with no such form.
fn param_literal(param: &Datum) -> Option<String> {
    let quoted = |text: &str| {
        let pieces: Vec<String> = text
            .split('\\')
            .map(|piece| format!("'{}'", piece.replace('\'', "''")))
            .collect();
        if pieces.len() == 1 {
            pieces.into_iter().next().unwrap_or_default()
        } else {
            format!("CONCAT({})", pieces.join(", CHAR(92), "))
        }
    };
    let numeric = |text: String| {
        (!text.is_empty()
            && text
                .chars()
                .all(|c| c.is_ascii_digit() || matches!(c, '-' | '.' | 'e' | 'E' | '+')))
        .then_some(text)
    };
    match param {
        Datum::Null => Some("NULL".to_string()),
        Datum::Bool(b) => Some(if *b { "1" } else { "0" }.to_string()),
        Datum::Int(n) => Some(n.to_string()),
        Datum::UnsignedInt(n) => Some(n.to_string()),
        Datum::Float(f) if f.is_finite() => numeric(format!("{f:?}")),
        Datum::Float(_) => None,
        Datum::String(text) => Some(quoted(text)),
        Datum::Bytes(bytes) => Some(format!(
            "X'{}'",
            bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
        )),
        Datum::Decimal { .. } => numeric(param.to_sql_literal()),
        // Dates, times and the rest: their text, quoted.
        other => match other.to_sql_literal() {
            lit if lit.len() >= 2 && lit.starts_with('\'') && lit.ends_with('\'') => {
                let inner = &lit[1..lit.len() - 1];
                (!inner.contains('\'') && !inner.contains('\\')).then(|| quoted(inner))
            }
            _ => None,
        },
    }
}

/// MySQL's error 1568: the next transaction's characteristics, set inside
/// a transaction.
fn characteristics_locked() -> QueryError {
    QueryError::new(
        codes::ER_CANT_CHANGE_TX_CHARACTERISTICS,
        "25001",
        "Transaction characteristics can't be changed while a transaction is in progress",
    )
}

/// MySQL's error 1792.
/// The MySQL error (code, SQLSTATE, message) a resolver or planner error is
/// reported as.
fn sql_query_error(e: &crate::sql::SqlError) -> QueryError {
    use crate::sql::SqlError;

    let (code, state) = match e {
        SqlError::Parse(_) => (codes::ER_SYNTAX_ERROR, states::SYNTAX_ERROR),
        SqlError::TableNotFound(_) => (codes::ER_NO_SUCH_TABLE, states::NO_SUCH_TABLE),
        SqlError::NoDatabaseSelected => (1046, "3D000"),
        SqlError::UnknownDatabase(_) => (codes::ER_BAD_DB_ERROR, "42000"),
        SqlError::ColumnNotFound(_) => (codes::ER_BAD_FIELD_ERROR, "42S22"),
        SqlError::AmbiguousColumn(_) => (1052, "23000"),
        SqlError::TypeMismatch { .. } => (codes::ER_UNKNOWN_ERROR, states::GENERAL_ERROR),
        SqlError::InvalidOperation(msg) => {
            if msg.contains("cannot be NULL") {
                (codes::ER_BAD_NULL_ERROR, "23000")
            } else if msg.contains("already exists") {
                if msg.contains("Table") || msg.contains("table") {
                    (1050, "42S01") // ER_TABLE_EXISTS_ERROR
                } else {
                    (codes::ER_DUP_ENTRY, "23000")
                }
            } else if msg.contains("columns but") && msg.contains("values") {
                (codes::ER_WRONG_VALUE_COUNT_ON_ROW, "21S01")
            } else if msg.contains("Incorrect arguments") {
                (codes::ER_WRONG_ARGUMENTS, states::GENERAL_ERROR)
            } else if msg.contains("can't have a default value") {
                (codes::ER_BLOB_CANT_HAVE_DEFAULT, states::SYNTAX_ERROR)
            } else if msg.contains("Incorrect column specifier") {
                (codes::ER_WRONG_FIELD_SPEC, states::SYNTAX_ERROR)
            } else if msg.contains("Column length too big") {
                (codes::ER_TOO_BIG_FIELDLENGTH, states::SYNTAX_ERROR)
            } else if msg.contains("Display width out of range") {
                (codes::ER_TOO_BIG_DISPLAYWIDTH, states::SYNTAX_ERROR)
            } else if msg.contains("Too big scale") {
                (codes::ER_TOO_BIG_SCALE, states::SYNTAX_ERROR)
            } else {
                (codes::ER_UNKNOWN_ERROR, states::GENERAL_ERROR)
            }
        }
        SqlError::Unsupported(_) => (codes::ER_UNKNOWN_ERROR, states::GENERAL_ERROR),
        SqlError::NotSupportedYet(_) => (1235, "42000"),
        SqlError::Mysql { code, state, .. } => (*code, *state),
        SqlError::TableDefinitionChanged => (1412, states::GENERAL_ERROR),
        SqlError::EmptyQuery => (codes::ER_EMPTY_QUERY, states::GENERAL_ERROR),
        SqlError::CommentOnly => (codes::ER_EMPTY_QUERY, states::GENERAL_ERROR),
    };

    QueryError::new(code, state, e.to_string())
}

fn read_only_transaction_error() -> QueryError {
    QueryError::new(
        1792,
        "25006",
        "Cannot execute statement in a READ ONLY transaction.",
    )
}

/// Whether `sql` starts or ends a transaction (`BEGIN`, `START
/// TRANSACTION`, `COMMIT`, `ROLLBACK`; not savepoints, which a trigger may
/// use).
fn ends_transaction(sql: &str) -> bool {
    use crate::sql::txn_stmt::TxnStmt;
    matches!(
        crate::sql::txn_stmt::parse(sql),
        Some(Ok(TxnStmt::Start { .. }
            | TxnStmt::Commit(_)
            | TxnStmt::Rollback(_)))
    ) || admin_ddl::is_admin_implicit_commit(sql)
}

/// Whether `stmt` changes the schema of something lasting, which commits
/// the open transaction first (a temporary table's creation does not).
fn commits_implicitly(stmt: &sqlparser::ast::Statement) -> bool {
    use sqlparser::ast::Statement as S;
    match stmt {
        S::CreateTable(create) => !create.temporary,
        S::Drop { temporary, .. } => !temporary,
        S::AlterTable { .. }
        | S::CreateIndex(_)
        | S::Truncate { .. }
        | S::CreateView { .. }
        | S::CreateDatabase { .. }
        | S::CreateSchema { .. }
        | S::RenameTable(_)
        | S::CreateProcedure { .. }
        | S::CreateFunction(_)
        | S::CreateTrigger { .. }
        | S::DropProcedure { .. }
        | S::DropFunction { .. }
        | S::DropTrigger { .. }
        | S::Grant { .. }
        | S::Revoke { .. } => true,
        _ => false,
    }
}

/// How a statement that commits implicitly before and after, as MySQL's
/// do, but is not a schema change run outside any transaction, runs: it
/// commits the open transaction first and then runs as with autocommit.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitsAround {
    /// It writes (`CREATE TABLE ... SELECT`, the account statements): as a
    /// schema change, refused in a read-only session (1792).
    Writes,
    /// It writes nothing (`CHECK TABLE`, `ANALYZE TABLE`).
    Reads,
}

fn commits_around(plan: &PhysicalPlan) -> Option<CommitsAround> {
    match plan {
        PhysicalPlan::CreateTableAs { .. }
        | PhysicalPlan::CreateUser { .. }
        | PhysicalPlan::DropUser { .. }
        | PhysicalPlan::AlterUser { .. }
        | PhysicalPlan::SetPassword { .. }
        | PhysicalPlan::Grant { .. }
        | PhysicalPlan::Revoke { .. } => Some(CommitsAround::Writes),
        PhysicalPlan::CheckTable { .. } | PhysicalPlan::AnalyzeTable { .. } => {
            Some(CommitsAround::Reads)
        }
        _ => None,
    }
}

/// MySQL's error 1422: a trigger (or what it calls) may not end or start a
/// transaction, explicitly or by a statement that commits implicitly.
const COMMIT_IN_TRIGGER: &str =
    "Explicit or implicit commit is not allowed in stored function or trigger.";

/// What COMMIT gets when the transaction was rolled back because its node
/// stopped being the primary (MySQL Group Replication's error 3101).
const ROLLED_BACK_BY_FAILOVER: &str =
    "Plugin instructed the server to rollback the current transaction.";

/// How a deadlock is recognised in an error that has been reduced to text.
const DEADLOCK_TEXT: &str = "Deadlock found when trying to get lock";

/// What is left of a DDL plan once session-local temporary tables are dealt with.
enum TempDrop {
    /// Run this plan against the shared catalog (the statement, or what remains of it).
    Plan(Box<PhysicalPlan>),
    /// Run this plan against the shared catalog, and drop `temps` from the
    /// session's temporary storage ONLY after the shared DDL succeeds.
    PlanWithDeferredTemps {
        plan: Box<PhysicalPlan>,
        temps: Vec<TableName>,
    },
    /// Nothing remains: the statement has been carried out on the session's temporary tables.
    Done,
    /// A session-local temporary DDL error (e.g. duplicate key name).
    Error(crate::executor::ExecutorError),
}

impl QueryEngine {
    /// Create the engine for a new session, reporting results to `out`.
    pub fn new(
        connection_id: u32,
        peer_addr: SocketAddr,
        ctx: &ServerContext,
        out: Box<dyn ResponseSink>,
    ) -> Self {
        let client_ip = peer_addr.ip();
        let temp = Arc::new(SessionStorage::new(ctx.storage.clone()));
        let mvcc = Arc::new(MvccStorage::new(temp.clone(), ctx.txn_manager.clone()));
        let mut session = Session::new(connection_id);
        session.lock_wait_timeout = ctx.txn_manager.locks().default_wait();
        session.metadata_lock_wait = ctx.txn_manager.metadata_locks().default_wait();
        session.apply_defaults(ctx.txn_manager.defaults());
        session.apply_global_sysvars(&ctx.global_sysvars.read());
        session.sysdate_is_now = ctx.sysdate_is_now;
        session.init_eval_flags();
        let interrupt = Interrupt::new();
        // As MySQL shows a TCP client's host: `ip:port`.
        let host = format!("{}:{}", client_ip, peer_addr.port());
        let registration = ctx.connections.register(
            connection_id,
            host,
            interrupt.clone(),
            session.writes().clone(),
        );
        let mdl = ctx.txn_manager.metadata_locks().session(connection_id);
        // GET_LOCK and LOAD_FILE in this connection's expressions read immutable
        // connection-scoped state from `interrupt` (never mutable user variables).
        interrupt.set_user_locks(&mdl);
        interrupt.set_secure_file_priv(ctx.secure_file_priv.clone());
        let engine = Self {
            interrupt,
            connections: ctx.connections.clone(),
            registration,
            connection_id,
            client_ip,
            storage: ctx.storage.clone(),
            catalog: ctx.catalog.clone(),
            session,
            txn_manager: ctx.txn_manager.clone(),
            raft_node: ctx.raft_node.clone(),
            acl_store: ctx.acl_store.clone(),
            activate_all_roles_on_login: ctx.activate_all_roles_on_login.clone(),
            global_sysvars: ctx.global_sysvars.clone(),
            prepared_stmts: PreparedStatementManager::new(),
            mvcc,
            temp,
            begin_commits_open: true,
            nested_begins: 0,
            rows_as_ok: false,
            implicit_txn: None,
            autocommit_statement: false,
            mdl,
            close_after_reply: false,
            trigger_depth: 0,
            routine_depth: 0,
            in_prepared_call: false,
            replans: 0,
            ran_as_transaction: false,
            catalog_version: ctx.catalog.read().version_cell(),
            out,
            secure_file_priv: ctx.secure_file_priv.clone(),
            data_dir: ctx.data_dir.clone(),
            server_port: ctx.port,
            bind_address: ctx.bind_address.clone(),
            ddl_jobs: ctx.ddl_jobs.clone(),
            routine_locals: None,
        };
        engine
    }

    /// This connection's interruption state: its protocol raises the
    /// client's cancel and the client's going away on it, and runs the
    /// connection inside its scope (`executor::cancel::scope`).
    pub fn interrupt(&self) -> Arc<Interrupt> {
        self.interrupt.clone()
    }

    /// Record the authenticated account (`user@host`) and initial active roles.
    pub fn set_authenticated(&mut self, auth: crate::server::auth::AuthenticatedAccount) {
        self.registration.set_account(&auth.account);
        self.session.set_authenticated(auth);
        self.registration.idle(self.session.database.as_deref());
    }

    /// The user the session logged in as (test helper; defaults host to `%`).
    pub fn set_user(&mut self, user: &str) {
        self.session.set_user(user.to_string());
        self.registration.set_user(user);
        self.registration.idle(self.session.database.as_deref());
    }

    /// Authorize `USE db` / initial database selection. Returns `Ok(())` if the
    /// account holds any privilege on `db` (or `db` is `information_schema`),
    /// otherwise `Err(AuthzError)` (1044).
    pub fn authorize_database_access(&mut self, db: &str) -> Result<(), crate::sql::AuthzError> {
        let client_host = self.session.client_host.clone();
        let eff = self.session.effective_privileges(&self.acl_store);
        eff.authorize(
            &[crate::sql::PrivilegeRequirement::AnyOnDatabase(
                db.to_string(),
            )],
            &client_host,
        )
        .map(|_| ())
    }

    /// Evaluate `KILL [CONNECTION | QUERY] <expr>` (accepting literals, `@var`,
    /// or arbitrary expressions like `KILL CONNECTION_ID()`).
    pub(super) async fn execute_kill_expr(
        &mut self,
        query_only: bool,
        expr_sql: &str,
    ) -> Result<(), QueryError> {
        let trimmed = expr_sql.trim();
        let id_opt: Option<i64> = if let Ok(n) = trimmed.parse::<i64>() {
            Some(n)
        } else if let Some(uvar) = crate::sql::parser::user_variable_ref(trimmed) {
            self.session
                .user_variables()
                .read()
                .get(&uvar)
                .and_then(|d| d.as_int())
        } else {
            let (_, rows) = self
                .execute_select_buffered_typed(&format!("SELECT ({trimmed})"))
                .await?;
            rows.first()
                .and_then(|r| r.get_opt(0))
                .and_then(|d| d.as_int())
        };
        let Some(id) = id_opt.filter(|&v| v > 0) else {
            let shown = id_opt.map_or_else(|| "0".to_string(), |v| v.to_string());
            return Err(QueryError::new(
                codes::ER_NO_SUCH_THREAD,
                states::GENERAL_ERROR,
                format!("Unknown thread id: {shown}"),
            ));
        };
        self.kill(id as u64, query_only)
    }

    /// Refuse preparing a statement that writes permanent tables or performs DDL
    /// when the session is inside a `READ ONLY` transaction (MySQL error 1792).
    pub(crate) fn check_prepare_read_only(&self, sql_text: &str) -> Result<(), QueryError> {
        if !self.statement_read_only() {
            return Ok(());
        }
        if admin_ddl::is_admin_implicit_commit(sql_text) {
            return Err(read_only_transaction_error());
        }
        let Ok(stmt) = crate::sql::Parser::parse_one(sql_text) else {
            return Ok(());
        };
        if commits_implicitly(&stmt) {
            return Err(read_only_transaction_error());
        }
        let is_temp = |obj: &sqlparser::ast::ObjectName| -> bool {
            let parts: Vec<String> = obj
                .0
                .iter()
                .map(|p| {
                    p.as_ident()
                        .map_or_else(|| p.to_string(), |i| i.value.clone())
                })
                .collect();
            self.table_name_parts(&parts)
                .ok()
                .is_some_and(|tn| self.temp.is_temp_table(&tn))
        };
        let writes_perm = match &stmt {
            sqlparser::ast::Statement::Insert(ins) => match &ins.table {
                sqlparser::ast::TableObject::TableName(n) => !is_temp(n),
                _ => true,
            },
            sqlparser::ast::Statement::Update(upd) => {
                // Map alias/table name -> underlying table name, then check only
                // tables targeted by SET assignments.
                fn register_factor<'a>(
                    f: &'a sqlparser::ast::TableFactor,
                    out: &mut Vec<(String, &'a sqlparser::ast::ObjectName)>,
                ) {
                    if let sqlparser::ast::TableFactor::Table { name, alias, .. } = f {
                        if let Some(a) = alias {
                            out.push((a.name.value.to_ascii_lowercase(), name));
                        }
                        if let Some(last) = name.0.last() {
                            let bare = last
                                .as_ident()
                                .map_or_else(|| last.to_string(), |i| i.value.clone());
                            out.push((bare.to_ascii_lowercase(), name));
                        }
                    }
                }
                let mut alias_to_table: Vec<(String, &sqlparser::ast::ObjectName)> = Vec::new();
                register_factor(&upd.table.relation, &mut alias_to_table);
                for j in &upd.table.joins {
                    register_factor(&j.relation, &mut alias_to_table);
                }
                let mut targets: Vec<&sqlparser::ast::ObjectName> = Vec::new();
                for assign in &upd.assignments {
                    if let sqlparser::ast::AssignmentTarget::ColumnName(col) = &assign.target {
                        if col.0.len() >= 2 {
                            let q = col.0[col.0.len() - 2]
                                .as_ident()
                                .map_or_else(
                                    || col.0[col.0.len() - 2].to_string(),
                                    |i| i.value.clone(),
                                )
                                .to_ascii_lowercase();
                            if let Some((_, tn)) = alias_to_table.iter().find(|(k, _)| *k == q) {
                                targets.push(*tn);
                                continue;
                            }
                        }
                    }
                    if let sqlparser::ast::TableFactor::Table { name, .. } = &upd.table.relation {
                        targets.push(name);
                    }
                }
                if targets.is_empty() {
                    if let sqlparser::ast::TableFactor::Table { name, .. } = &upd.table.relation {
                        !is_temp(name)
                    } else {
                        false
                    }
                } else {
                    targets.into_iter().any(|n| !is_temp(n))
                }
            }
            sqlparser::ast::Statement::Delete(del) => {
                fn register_factor<'a>(
                    f: &'a sqlparser::ast::TableFactor,
                    out: &mut Vec<(String, &'a sqlparser::ast::ObjectName)>,
                ) {
                    if let sqlparser::ast::TableFactor::Table { name, alias, .. } = f {
                        if let Some(a) = alias {
                            out.push((a.name.value.to_ascii_lowercase(), name));
                        }
                        if let Some(last) = name.0.last() {
                            let bare = last
                                .as_ident()
                                .map_or_else(|| last.to_string(), |i| i.value.clone());
                            out.push((bare.to_ascii_lowercase(), name));
                        }
                    }
                }
                let tables = match &del.from {
                    sqlparser::ast::FromTable::WithFromKeyword(t)
                    | sqlparser::ast::FromTable::WithoutKeyword(t) => t,
                };
                let mut alias_to_table: Vec<(String, &sqlparser::ast::ObjectName)> = Vec::new();
                for twj in tables {
                    register_factor(&twj.relation, &mut alias_to_table);
                    for j in &twj.joins {
                        register_factor(&j.relation, &mut alias_to_table);
                    }
                }
                if let Some(using) = &del.using {
                    for twj in using {
                        register_factor(&twj.relation, &mut alias_to_table);
                        for j in &twj.joins {
                            register_factor(&j.relation, &mut alias_to_table);
                        }
                    }
                }
                if !del.tables.is_empty() {
                    del.tables.iter().any(|n| {
                        let resolved = if n.0.len() == 1 {
                            let bare = n.0[0]
                                .as_ident()
                                .map_or_else(|| n.0[0].to_string(), |i| i.value.clone())
                                .to_ascii_lowercase();
                            alias_to_table
                                .iter()
                                .find(|(k, _)| *k == bare)
                                .map_or(n, |(_, tn)| *tn)
                        } else {
                            n
                        };
                        !is_temp(resolved)
                    })
                } else {
                    let mut perm = false;
                    for twj in tables {
                        if let sqlparser::ast::TableFactor::Table { name, .. } = &twj.relation {
                            if !is_temp(name) {
                                perm = true;
                            }
                        }
                        for j in &twj.joins {
                            if let sqlparser::ast::TableFactor::Table { name, .. } = &j.relation {
                                if !is_temp(name) {
                                    perm = true;
                                }
                            }
                        }
                    }
                    perm
                }
            }
            _ => false,
        };
        if writes_perm {
            return Err(read_only_transaction_error());
        }
        Ok(())
    }

    /// `KILL [CONNECTION | QUERY] id`, also `COM_PROCESS_KILL`: interrupt
    /// another connection's statement, or end the connection. An account may
    /// kill its own connections (`user@host`); `CONNECTION_ADMIN` or `SUPER`
    /// may kill any.
    pub fn kill(&mut self, id: u64, query_only: bool) -> Result<(), QueryError> {
        let Some(target) = self.connections.get(id) else {
            return Err(QueryError::new(
                codes::ER_NO_SUCH_THREAD,
                states::GENERAL_ERROR,
                format!("Unknown thread id: {id}"),
            ));
        };
        let same_owner = self.session.account.is_some() && target.account() == self.session.account;
        let can_kill_other = self
            .session
            .effective_privileges(&self.acl_store)
            .can_kill_other();
        if !same_owner && !can_kill_other {
            return Err(QueryError::new(
                codes::ER_KILL_DENIED_ERROR,
                states::GENERAL_ERROR,
                format!("You are not owner of thread {id}"),
            ));
        }
        target.interrupt.raise(if query_only {
            reason::KILL_QUERY
        } else {
            reason::KILL_CONNECTION
        });
        if u64::from(self.connection_id) == id {
            // The statement interrupted is this one
            return Err(interrupted());
        }
        Ok(())
    }

    /// A statement a client sent is starting: clear any stale `KILL QUERY`
    /// signal and freeze the statement start timestamp so `NOW()`,
    /// `CURRENT_TIMESTAMP`, `UNIX_TIMESTAMP()`, etc. return a constant value
    /// throughout the statement while `SYSDATE()` remains live.
    fn start_statement(&mut self) {
        self.interrupt.take(reason::KILL_QUERY);
        let now_micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as i64;
        self.session
            .user_variables()
            .write()
            .insert("__sys_stmt_ts_micros".to_string(), Datum::Int(now_micros));
    }
}

/// The stage MySQL's `SHOW PROCESSLIST` shows for a statement while it
/// runs (and waits for a row lock): `updating` for `UPDATE` and `DELETE`,
/// `update` for `INSERT` and `REPLACE`, `init` for `SHOW PROCESSLIST`,
/// otherwise `executing`.
fn stage_of(sql: &str) -> &'static str {
    let mut words = sql
        .trim_start_matches(|c: char| c.is_whitespace() || c == '(')
        .split(|c: char| c.is_whitespace() || c == '(')
        .filter(|w| !w.is_empty());
    let first = words.next().unwrap_or("");
    if first.eq_ignore_ascii_case("UPDATE") || first.eq_ignore_ascii_case("DELETE") {
        "updating"
    } else if first.eq_ignore_ascii_case("INSERT") || first.eq_ignore_ascii_case("REPLACE") {
        "update"
    } else if first.eq_ignore_ascii_case("SHOW") {
        let second = words.next().unwrap_or("");
        let third = words.next().unwrap_or("");
        let processlist = |w: &str| w.trim_end_matches(';').eq_ignore_ascii_case("PROCESSLIST");
        if processlist(second) || (second.eq_ignore_ascii_case("FULL") && processlist(third)) {
            "init"
        } else {
            "executing"
        }
    } else {
        "executing"
    }
}

/// The MySQL error for a commit that failed with `e`.
fn commit_error(e: &str) -> (u16, &'static str, String) {
    if e.contains("Write conflict") || e.contains("Deadlock found") {
        (
            codes::ER_LOCK_DEADLOCK,
            "40001",
            if e.contains("Deadlock found") {
                e.to_string()
            } else {
                COMMIT_CONFLICT.to_string()
            },
        )
    } else if e.contains("Lock wait timeout exceeded") {
        (1205, states::GENERAL_ERROR, e.to_string())
    } else if e.contains("Query execution was interrupted") {
        (1317, "70100", e.to_string())
    } else if e.contains("conflicting read lock") {
        (1223, states::GENERAL_ERROR, e.to_string())
    } else if e.contains("Duplicate key") || e.contains("Duplicate entry") {
        (codes::ER_DUP_ENTRY, "23000", e.to_string())
    } else {
        (
            codes::ER_UNKNOWN_ERROR,
            states::GENERAL_ERROR,
            format!("Raft commit failed: {e}"),
        )
    }
}

/// Where a statement started: how far the session's write set reached,
/// and whether an implicit transaction (of a statement it is nested in) was
/// open. See `QueryEngine::abandon_statement`.
#[derive(Debug, Clone, Copy)]
struct StatementStart {
    mark: crate::txn::write_set::Mark,
    in_implicit_txn: bool,
}

/// MySQL's error for a statement a `KILL` interrupted.
fn interrupted() -> QueryError {
    QueryError::new(
        codes::ER_QUERY_INTERRUPTED,
        "70100",
        "Query execution was interrupted",
    )
}

impl QueryEngine {
    /// Execute a prepared statement with bound parameter values.
    pub(crate) async fn execute_prepared(
        &mut self,
        statement_id: u32,
        params: &[Datum],
    ) -> ProtocolResult<()> {
        self.start_statement();
        // Each statement starts with no warnings. The diagnostic ones that
        // show the last statement's cannot be prepared, as in MySQL.
        self.session.clear_warnings();
        if let Some(ps) = self.prepared_stmts.get(statement_id) {
            let stage = stage_of(&ps.sql);
            self.registration
                .begin("Execute", stage, &ps.sql, self.session.database.as_deref());
        }
        let start = self.statement_start();
        let result = match self.execute_prepared_statement(statement_id, params).await {
            // As for a statement sent as text: its failure is reported,
            // and the session goes on.
            Err(e) if e.fails_statement_only() => {
                debug!(error = %e, "Statement failed");
                self.abandon_statement(start).await;
                self.drain_eval_warnings();
                self.send_error_from_protocol_error(&e).await
            }
            result => result,
        };
        self.report_warnings(false, 0);
        self.end_of_statement();
        result
    }

    async fn execute_prepared_statement(
        &mut self,
        statement_id: u32,
        params: &[Datum],
    ) -> ProtocolResult<()> {
        if let Err(e) = self.check_not_xa_idle() {
            return self.send_error(e.code, &e.sqlstate, &e.message).await;
        }
        let Some(ps) = self.prepared_stmts.get(statement_id) else {
            return self
                .send_error(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    &format!("Unknown prepared statement id: {}", statement_id),
                )
                .await;
        };

        // Plan cache: reuse the compiled plan unless the shared or session
        // temporary schema changed since.
        // Only Arc handles are bumped; no PhysicalPlan or ResolvedExpr cloning.
        let cached = match &ps.cached_plan {
            Some(cp)
                if cp.schema_version == self.catalog.read().schema_version()
                    && cp.temp_version == self.temp.schema_version()
                    && cp.collation_connection == self.session.collation_connection
                    && cp.sql_mode == self.session.sql_mode() =>
            {
                Some((
                    Arc::clone(&cp.compiled),
                    Arc::clone(&cp.required_privileges),
                    PlanUse {
                        used: Arc::clone(&cp.used),
                        uses_temp: cp.uses_temp,
                        uses_info_schema: cp.uses_info_schema,
                        uses_perf_schema: cp.uses_perf_schema,
                        planned_at: cp.schema_version,
                    },
                ))
            }
            _ => None,
        };

        if let Err(e) = self.check_locked_tables(&ps.parsed_stmt) {
            return self.send_error(e.code, &e.sqlstate, &e.message).await;
        }
        // CREATE TEMPORARY TABLE: the session's own table, as from text
        // (a schema statement has no parameters).
        let temp_create = match &ps.parsed_stmt {
            sqlparser::ast::Statement::CreateTable(create) if create.temporary => {
                Some(ps.sql.clone())
            }
            _ => None,
        };
        if let Some(sql) = temp_create {
            if let Some(()) = self.try_handle_create_temporary_table(&sql).await? {
                return Ok(());
            }
        }
        let Some(ps) = self.prepared_stmts.get(statement_id) else {
            return Err(ProtocolError::Internal(
                "prepared statement vanished".to_string(),
            ));
        };
        let Some((compiled, required_privileges, plan_use)) = cached else {
            // Cache miss: build the plan from the AST with placeholders kept
            let parsed_stmt = ps.parsed_stmt.clone();
            return self
                .handle_prepared_query(statement_id, &parsed_stmt, params)
                .await;
        };

        let auth = match self.authorize_requirements(&required_privileges) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let bound_params: Arc<[Datum]> = if params.is_empty() {
            crate::executor::exec_expr::empty_params()
        } else {
            Arc::from(params)
        };

        match self
            .run_compiled_plan(&auth, &compiled, bound_params, plan_use)
            .await?
        {
            Ran::Done => Ok(()),
            // The catalog moved after the cached plan was checked: plan
            // the statement again.
            Ran::Stale => {
                let Some(parsed_stmt) = self
                    .prepared_stmts
                    .get(statement_id)
                    .map(|ps| ps.parsed_stmt.clone())
                else {
                    return Ok(());
                };
                self.handle_prepared_query(statement_id, &parsed_stmt, params)
                    .await
            }
        }
    }

    /// Build and cache a plan for a prepared statement, then execute it.
    async fn handle_prepared_query(
        &mut self,
        statement_id: u32,
        parsed_stmt: &sqlparser::ast::Statement,
        params: &[Datum],
    ) -> ProtocolResult<()> {
        // Handle transaction/SET commands that bypass the resolve/plan pipeline
        match parsed_stmt {
            sqlparser::ast::Statement::Commit { .. }
            | sqlparser::ast::Statement::Rollback { .. }
            | sqlparser::ast::Statement::Savepoint { .. }
            | sqlparser::ast::Statement::ReleaseSavepoint { .. } => {
                let sql = parsed_stmt.to_string();
                if self.try_handle_transaction_command(&sql).await?.is_some() {
                    return Ok(());
                }
            }
            sqlparser::ast::Statement::Set(_) => {
                // SET runs on the text path: the parameters go in as
                // literals.
                let text = self
                    .prepared_stmts
                    .get(statement_id)
                    .map(|ps| ps.sql.clone())
                    .unwrap_or_else(|| parsed_stmt.to_string());
                let Some(bound) = bind_placeholders(&text, params) else {
                    return self
                        .send_error(
                            codes::ER_UNSUPPORTED_PS,
                            states::GENERAL_ERROR,
                            "This SET statement cannot take parameters in a prepared statement",
                        )
                        .await;
                };
                return self.handle_query(&bound).await;
            }
            sqlparser::ast::Statement::Call(_) => {
                let text = self
                    .prepared_stmts
                    .get(statement_id)
                    .map(|ps| ps.sql.clone())
                    .unwrap_or_else(|| parsed_stmt.to_string());
                let Some(bound) = bind_placeholders(&text, params) else {
                    return self
                        .send_error(
                            codes::ER_UNSUPPORTED_PS,
                            states::GENERAL_ERROR,
                            "Cannot bind parameters for prepared CALL statement",
                        )
                        .await;
                };
                let prev = self.in_prepared_call;
                self.in_prepared_call = true;
                let res = self.handle_call_sql(&bound).await;
                self.in_prepared_call = prev;
                return res;
            }
            _ => {}
        }

        // Resolve with placeholder mode (? becomes Literal::Placeholder(n)),
        // compile once into Arc<CompiledPlan>, cache it, and execute with bound params.
        type Planned = (
            Arc<crate::executor::exec_expr::CompiledPlan>,
            Arc<[crate::sql::PrivilegeRequirement]>,
            PlanUse,
            u64,
            u64,
        );
        let plan_result: Result<Planned, PlanError> = (|| {
            let temp_map = self.temp.table_defs_snapshot();
            let temp_version = self.temp.schema_version();
            let catalog_guard = self.catalog.read();
            let schema_version = catalog_guard.schema_version();

            let resolver = Resolver::new_with_placeholders(&catalog_guard)
                .for_session(temp_map.as_ref(), self.session.database.clone())
                .with_connection_collation(self.session.collation_connection);
            let resolved = resolver
                .resolve(parsed_stmt.clone())
                .map_err(PlanError::Sql)?;
            let plan_use = PlanUse::of(&resolver, &catalog_guard);

            let required_privileges: Arc<[crate::sql::PrivilegeRequirement]> = self
                .extract_required_privileges(&resolved, &catalog_guard)
                .into();

            TypeChecker::check_with_mode(&resolved, self.session.sql_mode())
                .map_err(PlanError::Sql)?;

            let logical = LogicalPlanBuilder::build(resolved).map_err(PlanError::Planner)?;

            let optimized =
                Optimizer::with_collation(self.session.collation_connection).optimize(logical);

            let physical =
                PhysicalPlanner::plan_with_temp(optimized, &catalog_guard, temp_map.as_ref())
                    .map_err(PlanError::Planner)?;
            let compiled = Arc::new(
                crate::executor::exec_expr::CompiledPlan::compile_with_collation(
                    physical,
                    self.session.collation_connection,
                ),
            );

            Ok((
                compiled,
                required_privileges,
                plan_use,
                schema_version,
                temp_version,
            ))
        })();

        let (compiled, required_privileges, plan_use, schema_version, temp_version) =
            match plan_result {
                Ok(planned) => planned,
                Err(PlanError::Sql(e)) => return self.send_sql_error(&e).await,
                Err(PlanError::Planner(e)) => return self.send_planner_error(&e).await,
            };

        // Cache the compiled plan for future executions (zero cloning on hit)
        if let Some(ps_mut) = self.prepared_stmts.get_mut(statement_id) {
            ps_mut.cached_plan = Some(CachedPlan {
                compiled: Arc::clone(&compiled),
                required_privileges: Arc::clone(&required_privileges),
                schema_version,
                temp_version,
                used: Arc::clone(&plan_use.used),
                uses_temp: plan_use.uses_temp,
                uses_info_schema: plan_use.uses_info_schema,
                uses_perf_schema: plan_use.uses_perf_schema,
                collation_connection: self.session.collation_connection,
                sql_mode: self.session.sql_mode(),
            });
        }

        // Check authorization and obtain compile-time proof token
        let auth = match self.authorize_requirements(&required_privileges) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let bound_params: Arc<[Datum]> = if params.is_empty() {
            crate::executor::exec_expr::empty_params()
        } else {
            Arc::from(params)
        };

        match self
            .run_compiled_plan(&auth, &compiled, bound_params, plan_use)
            .await?
        {
            Ran::Done => Ok(()),
            // The catalog moved between planning and locking: once more.
            Ran::Stale => {
                Box::pin(self.handle_prepared_query(statement_id, parsed_stmt, params)).await
            }
        }
    }

    /// Stream an opened executor's rows to the client as one result set.
    ///
    /// An executor error part-way through is reported to the client in
    /// place of the end-of-rows marker; the connection stays usable.
    /// Start a result set (nothing, when its rows go to no one).
    fn begin_rows(&mut self, columns: &[crate::planner::logical::OutputColumn]) {
        self.begin_rows_with_tables(columns, &[]);
    }

    fn begin_rows_with_tables(
        &mut self,
        columns: &[crate::planner::logical::OutputColumn],
        tables: &[String],
    ) {
        if !self.rows_as_ok {
            let schema = self.session.database.as_deref().unwrap_or("");
            self.out
                .begin_result_set_with_tables(columns, tables, schema);
        }
    }

    /// One row of the result set being sent.
    fn put_row(&mut self, row: &crate::executor::row::Row) {
        if !self.rows_as_ok {
            self.out.row(row);
        }
    }

    /// End the result set being sent; an OK in its place when its rows go to
    /// no one.
    fn end_rows(&mut self, status: Status) {
        if self.rows_as_ok {
            self.out.ok(OkInfo::default(), status);
        } else {
            self.out.end_result_set(status);
        }
    }

    #[cfg(test)]
    async fn stream_rows(
        &mut self,
        columns: &[crate::planner::logical::OutputColumn],
        executor: &mut dyn Executor,
        start: StatementStart,
    ) -> ProtocolResult<()> {
        self.stream_rows_with_tables(columns, &[], executor, start)
            .await
    }

    async fn stream_rows_with_tables(
        &mut self,
        columns: &[crate::planner::logical::OutputColumn],
        tables: &[String],
        executor: &mut dyn Executor,
        start: StatementStart,
    ) -> ProtocolResult<()> {
        self.begin_rows_with_tables(columns, tables);

        let mut row_error = None;
        let mut row_count = 0u64;
        let mut killed = false;
        let mut batch = Vec::with_capacity(crate::executor::DEFAULT_BATCH_SIZE);
        loop {
            if self.interrupt.is_raised() {
                // A client's own cancel, or a client that went away, just
                // stops the statement.
                if !self.interrupt.has(reason::KILLED) {
                    break;
                }
                // A KILL fails it with ER_QUERY_INTERRUPTED, as in MySQL,
                // unless it has no rows left, or the next row came from a
                // SLEEP the KILL cut short (which returns 1 instead).
                self.interrupt.take_sleep_interrupted();
                batch.clear();
                match executor.next_batch(&mut batch).await {
                    Ok(()) if batch.is_empty() => break,
                    Ok(()) if self.interrupt.take_sleep_interrupted() => {
                        for row in &batch {
                            row_count += 1;
                            self.put_row(row);
                        }
                        continue;
                    }
                    Ok(()) | Err(_) => {
                        killed = true;
                        break;
                    }
                }
            }
            batch.clear();
            match executor.next_batch(&mut batch).await {
                Ok(()) if batch.is_empty() => break,
                Ok(()) => {
                    for row in &batch {
                        row_count += 1;
                        self.put_row(row);
                        if self.out.buffered_bytes() >= ROW_FLUSH_BYTES {
                            self.out.flush().await?;
                        }
                    }
                }
                Err(crate::executor::ExecutorError::QueryInterrupted) => {
                    if self.interrupt.has(reason::KILLED) {
                        killed = true;
                    }
                    break;
                }
                Err(e) => {
                    row_error = Some(e);
                    break;
                }
            }
        }
        // Track row count for FOUND_ROWS(); a SET is not a query to it
        if !self.rows_as_ok {
            self.session
                .set_user_variable("__sys_found_rows", Datum::Int(row_count as i64));
        }

        if killed {
            self.abandon_statement(start).await;
            self.emit_error(&interrupted());
        } else if let Some(e) = row_error {
            self.abandon_statement(start).await;
            if matches!(e, crate::executor::ExecutorError::LockDeadlock) {
                self.roll_back_open_transaction().await;
            }
            self.drain_eval_warnings();
            let (code, state, msg) = executor_error_code_and_state(&e);
            self.emit_error(&QueryError::new(code, state, msg));
        } else {
            for diag in executor.take_diagnostics() {
                self.session
                    .push_diagnostic(diag.level, diag.code, diag.sqlstate, diag.message);
            }
            self.drain_eval_warnings();
            let status = self.status();
            self.end_rows(status);
        }

        executor.close().await?;
        Ok(())
    }

    /// Move any runtime warnings raised by scalar expression evaluation
    /// (`LPAD`/`RPAD`/`REPEAT`/`SPACE`, etc.) into `self.session.diagnostics`.
    pub(crate) fn drain_eval_warnings(&mut self) {
        let vars = self.session.user_variables();
        for diag in crate::executor::eval::take_eval_warnings(&vars) {
            self.session
                .push_diagnostic(diag.level, diag.code, diag.sqlstate, diag.message);
        }
    }

    /// Handle a SQL query
    pub(crate) fn handle_query<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ProtocolResult<()>> + Send + 'a>> {
        Box::pin(async move { self.handle_query_inner(sql).await })
    }

    /// Carry out a statement a client sent. If the statement fails, the
    /// client is told and the session goes on: only a failure of the
    /// connection itself is returned. (`handle_query` returns a statement's
    /// failure to its caller, which a procedure running a statement of its
    /// body needs.)
    pub(crate) async fn handle_statement(&mut self, sql: &str) -> ProtocolResult<()> {
        self.session.questions += 1;
        self.start_statement();
        // Each top-level statement starts with a fresh diagnostics area,
        // except diagnostic statements (`SHOW WARNINGS/ERRORS/COUNT`) which
        // inspect the previous statement's diagnostics untouched. Clearing
        // here (rather than inside recursive `handle_query_inner`) preserves
        // `@@warning_count`/`@@error_count` across `SET @w = @@warning_count`,
        // `DO`, SQL `EXECUTE`, and `Ran::Stale` replans.
        let is_diag = is_diagnostic(sql);
        if !is_diag {
            self.session.clear_warnings();
        }
        let diag_before = if is_diag {
            self.session.diagnostics.warning_count()
        } else {
            0
        };
        self.registration.begin(
            "Query",
            stage_of(sql),
            sql,
            self.session.database.as_deref(),
        );
        let start = self.statement_start();
        let result = match self.handle_query(sql).await {
            Err(e) if e.fails_statement_only() => {
                debug!(error = %e, "Statement failed");
                self.abandon_statement(start).await;
                self.drain_eval_warnings();
                self.send_error_from_protocol_error(&e).await
            }
            result => result,
        };
        let diag_own = if is_diag {
            u16::try_from(
                self.session
                    .diagnostics
                    .warning_count()
                    .saturating_sub(diag_before),
            )
            .unwrap_or(u16::MAX)
        } else {
            0
        };
        self.report_warnings(is_diag, diag_own);
        self.end_of_statement();
        result
    }

    /// Put the statement's warning count in the reply that ends it. A
    /// diagnostic statement (`SHOW WARNINGS`, `GET DIAGNOSTICS`) leaves prior
    /// diagnostics intact and reports only any warnings it generated itself
    /// (e.g. warning 1758 for an invalid condition number).
    fn report_warnings(&mut self, diagnostic: bool, diag_own_warnings: u16) {
        let count = if diagnostic {
            diag_own_warnings
        } else {
            self.session.warning_count()
        };
        self.out.set_warnings(count);
    }

    /// A statement a client sent has been carried out, or has failed: the
    /// metadata locks taken for the statement alone go. Those of the
    /// session's open transaction stay until it ends.
    fn end_of_statement(&mut self) {
        // Outside a transaction nothing outlives its statement: changes a
        // statement neither committed nor undid must not be committed by
        // the next one.
        let leftover = self.session.current_txn.is_none() && self.session.has_pending_changes();
        debug_assert!(!leftover, "an autocommit statement left changes behind");
        if leftover {
            warn!("Discarding changes an autocommit statement left behind");
            self.session.clear_pending_changes();
        }
        self.mdl.release_all_but(&self.lasting_lock_owners());
        // A statement that used a table outside a transaction was the next
        // transaction: what SET TRANSACTION gave that is used up, as in
        // MySQL. One refused before it used a table, or that used none,
        // leaves it.
        if std::mem::take(&mut self.ran_as_transaction) && self.session.current_txn.is_none() {
            self.session.next_transaction = Default::default();
        }
        self.session
            .user_variables()
            .write()
            .remove("__sys_stmt_ts_micros");
        self.replans = 0;
        self.registration.idle(self.session.database.as_deref());
    }

    /// Inner implementation of handle_query (separated to allow boxing for recursion)
    async fn handle_query_inner(&mut self, sql: &str) -> ProtocolResult<()> {
        // Unwrap leading MySQL conditional comments (`/*!40100 SET @@SQL_MODE='' */`)
        // before command dispatch so SET / DDL / ACL / transaction intercepts match them.
        let unwrapped_sql = if sql.trim_start().starts_with("/*!") {
            crate::sql::Parser::normalize_conditional_comments(sql)
        } else {
            std::borrow::Cow::Borrowed(sql)
        };
        let sql = unwrapped_sql.as_ref();

        // Handle XA distributed transaction statements (`XA START`, `XA END`,
        // `XA PREPARE`, `XA COMMIT`, `XA ROLLBACK`, `XA RECOVER`) first, and
        // refuse any non-XA statement while the session's XA branch is IDLE.
        if let Some(()) = self.try_handle_xa(sql).await? {
            return Ok(());
        }
        if let Err(e) = self.check_not_xa_idle() {
            return self.send_error(e.code, &e.sqlstate, &e.message).await;
        }

        // Handle MySQL account, role, grant, revoke, SET PASSWORD/ROLE, and
        // SHOW GRANTS/PRIVILEGES BEFORE transaction/SET variable parsing so
        // `SET ROLE`, `SET DEFAULT ROLE`, and `SET PASSWORD` are never eaten
        // by `parse_set_variables`.
        if let Some(()) = self.try_handle_acl_statement(sql).await? {
            return Ok(());
        }

        // Check for transaction commands
        if let Some(()) = self.try_handle_transaction_command(sql).await? {
            return Ok(());
        }

        // Holding table locks, a statement may use the tables locked alone.
        // Checked here, before the statement is taken apart by any of the
        // paths below; what the parser cannot read is checked by none.
        if self.session.locked_tables.is_some() {
            if let Ok(stmt) = Parser::parse_one(sql) {
                if let Err(e) = self.check_locked_tables(&stmt) {
                    return self.send_error(e.code, &e.sqlstate, &e.message).await;
                }
            }
        }

        // Check for USE database command
        if let Some(()) = self.try_handle_use_command(sql).await? {
            return Ok(());
        }

        // Check for SHOW commands
        if let Some(()) = self.try_handle_show_command(sql).await? {
            return Ok(());
        }

        // Handle top-level `GET [CURRENT | STACKED] DIAGNOSTICS ...`
        if let Some(parsed) = crate::sql::diagnostics::parse_get_diagnostics(sql) {
            return self.handle_get_diagnostics(parsed).await;
        }

        // Check for system variable queries (@@variable)
        if let Some(result) = self.try_handle_system_variable(sql).await? {
            return Ok(result);
        }

        let trimmed = sql.trim();
        let starts_with_ci = |prefix: &str| -> bool {
            trimmed.len() >= prefix.len()
                && trimmed.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
        };

        // Handle top-level `SELECT ... INTO @a, @b` (multi-variable, quoted names,
        // pre-FROM or trailing position, comments/newlines/parentheses) before sqlparser sees it.
        if trimmed
            .as_bytes()
            .windows(4)
            .any(|w| w.eq_ignore_ascii_case(b"into"))
        {
            let starts_select_like = crate::sql::routine::tokenize_with_byte_spans(trimmed)
                .ok()
                .and_then(|ts| ts.into_iter().next())
                .is_some_and(|(t, _, _)| match t {
                    sqlparser::tokenizer::Token::LParen => true,
                    sqlparser::tokenizer::Token::Word(w) if w.quote_style.is_none() => {
                        w.value.eq_ignore_ascii_case("SELECT")
                            || w.value.eq_ignore_ascii_case("WITH")
                    }
                    _ => false,
                });
            if starts_select_like {
                match crate::sql::routine::extract_select_into(trimmed) {
                    Ok(Some(parts)) => {
                        return match self
                            .execute_select_into(&parts.select_sql, &parts.targets, false, None)
                            .await
                        {
                            Ok(_) => self.send_ok().await,
                            Err(e) => self.send_error(e.code, &e.sqlstate, &e.message).await,
                        };
                    }
                    Ok(None) => {}
                    Err(e) => {
                        return self.send_error(e.code, e.sqlstate, &e.message).await;
                    }
                }
            }
        }

        // Handle KILL [CONNECTION | QUERY] <expr> (supporting @id and arbitrary expressions)
        if let Some((query_only, expr_sql)) = parse_kill_statement(trimmed) {
            return match self.execute_kill_expr(query_only, &expr_sql).await {
                Ok(()) => self.send_ok().await,
                Err(e) => {
                    self.emit_error(&e);
                    Ok(())
                }
            };
        }

        // Handle DO statement — evaluate expression(s), discard result, send OK.
        // Errors propagate with their exact MySQL error code, SQLSTATE, and diagnostics.
        if starts_with_ci("DO ") {
            let expr_sql = trimmed[3..].trim().trim_end_matches(';').trim();
            if expr_sql.is_empty() {
                return self
                    .send_error(
                        codes::ER_PARSE_ERROR,
                        states::SYNTAX_ERROR,
                        "You have an error in your SQL syntax near ''",
                    )
                    .await;
            }
            let select_sql = format!("SELECT {expr_sql}");
            let prev = self.rows_as_ok;
            self.rows_as_ok = true;
            let res = self.handle_query(&select_sql).await;
            self.rows_as_ok = prev;
            return res;
        }

        // Handle SQL-level PREPARE/EXECUTE/DEALLOCATE (text protocol prepared statements)
        if let Some(()) = self.try_handle_sql_prepare(sql).await? {
            return Ok(());
        }

        // Handle REPAIR/OPTIMIZE TABLE, ALTER VIEW/PROCEDURE/FUNCTION,
        // CREATE/ALTER/DROP EVENT, CREATE/DROP TABLESPACE, CACHE/LOAD INDEX, HELP.
        if let Some(res) = self.try_handle_admin_ddl(trimmed, false).await? {
            return match res {
                Ok(()) => Ok(()),
                Err(e) => self.send_error(e.code, &e.sqlstate, &e.message).await,
            };
        }

        // Handle CREATE FUNCTION and DROP FUNCTION via text intercept
        // (MySQL CREATE FUNCTION with BEGIN/END body doesn't parse cleanly in sqlparser)
        if starts_with_ci("DROP FUNCTION ") {
            let rest = trimmed[14..].trim().trim_end_matches(';').trim();
            let (if_exists, name) =
                if rest.len() >= 10 && rest.as_bytes()[..10].eq_ignore_ascii_case(b"IF EXISTS ") {
                    (true, rest[10..].trim())
                } else {
                    (false, rest)
                };
            return self
                .handle_drop_procedure(name, if_exists, crate::sql::RoutineKind::Function)
                .await;
        }
        // Handle CREATE PROCEDURE / CREATE FUNCTION via tokenizer-driven RoutineStmt parser
        if starts_with_ci("CREATE ")
            || starts_with_ci("CREATE\t")
            || starts_with_ci("CREATE\n")
            || starts_with_ci("CREATE\r")
        {
            match crate::sql::routine::parse_create_routine(trimmed) {
                Ok(Some(parsed)) => {
                    return self.handle_create_routine(parsed).await;
                }
                Ok(None) => {}
                Err(e) => {
                    return self.send_error(e.code, e.sqlstate, &e.message).await;
                }
            }
        }
        // Handle CALL via unified typed RoutineRunner (supports subqueries in args,
        // compound blocks, handlers, SIGNAL/RESIGNAL, cursors, multi-result sets).
        if starts_with_ci("CALL ")
            || starts_with_ci("CALL\t")
            || starts_with_ci("CALL\n")
            || starts_with_ci("CALL\r")
        {
            return self.handle_call_sql(trimmed).await;
        }
        // Extract optional DEFINER / SQL SECURITY from CREATE VIEW / TRIGGER
        let (extracted_definer, extracted_security, cleaned_create_sql) =
            if starts_with_ci("CREATE ") {
                match crate::sql::acl_stmt::extract_definer_and_security(trimmed) {
                    Ok((d, s, c)) => (d, s, Some(c)),
                    Err(msg) => {
                        return self
                            .send_error(codes::ER_PARSE_ERROR, states::SYNTAX_ERROR, &msg)
                            .await;
                    }
                }
            } else {
                (None, None, None)
            };
        let effective_trimmed = cleaned_create_sql.as_deref().unwrap_or(trimmed).trim();
        let eff_starts_with_ci = |prefix: &str| -> bool {
            effective_trimmed.len() >= prefix.len()
                && effective_trimmed.as_bytes()[..prefix.len()]
                    .eq_ignore_ascii_case(prefix.as_bytes())
        };
        if starts_with_ci("LOAD DATA ") {
            return self.handle_load_data(sql).await;
        }
        if let Some(()) = self.try_handle_select_into_outfile(sql).await? {
            return Ok(());
        }

        // Handle CREATE TEMPORARY TABLE
        if let Some(()) = self.try_handle_create_temporary_table(sql).await? {
            return Ok(());
        }

        // Handle ALTER CLUSTER
        if let Some(()) = self.try_handle_alter_cluster(sql).await? {
            return Ok(());
        }

        // Handle SET variable assignments (system variables and/or user variables)
        // via the typed SysVar registry (rejects unknown system variables with 1193).
        if let Some(()) = self.try_handle_set_variables(sql).await? {
            return Ok(());
        }
        if starts_with_ci("LOCK TABLE")
            || starts_with_ci("LOCK TABLES")
            || starts_with_ci("UNLOCK TABLE")
            || starts_with_ci("UNLOCK TABLES")
        {
            return self.send_ok().await;
        }
        // FLUSH requires RELOAD (or every matching granular FLUSH_* privilege),
        // commits implicitly AFTER authorization succeeds, reloads AclStore on
        // FLUSH PRIVILEGES, and acquires the Global Read Lock on
        // FLUSH TABLE[S] WITH READ LOCK.
        if starts_with_ci("FLUSH ") {
            let flush_upper = trimmed.trim_end_matches(';').trim().to_ascii_uppercase();
            let flush_words: Vec<&str> = flush_upper.split_whitespace().collect();
            let with_read_lock = flush_words
                .windows(3)
                .any(|w| w == ["WITH", "READ", "LOCK"]);
            let is_tables = flush_words.iter().any(|w| *w == "TABLES" || *w == "TABLE");
            if with_read_lock && self.session.locked_tables.is_some() {
                let e = lock_tables::locked_or_active();
                return self.send_error(e.code, &e.sqlstate, &e.message).await;
            }
            let mut reqs: Vec<crate::sql::PrivilegeRequirement> = Vec::new();
            if flush_upper.contains("PRIVILEGES") {
                reqs.push(crate::sql::PrivilegeRequirement::AnyOf(vec![
                    RequiredPrivilege::global(Privilege::Reload),
                    RequiredPrivilege::global(Privilege::Super),
                ]));
            }
            if is_tables {
                reqs.push(crate::sql::PrivilegeRequirement::AnyOf(vec![
                    RequiredPrivilege::global(Privilege::Reload),
                    RequiredPrivilege::global(Privilege::FlushTables),
                    RequiredPrivilege::global(Privilege::Super),
                ]));
            }
            if flush_upper.contains("STATUS") {
                reqs.push(crate::sql::PrivilegeRequirement::AnyOf(vec![
                    RequiredPrivilege::global(Privilege::Reload),
                    RequiredPrivilege::global(Privilege::FlushStatus),
                    RequiredPrivilege::global(Privilege::Super),
                ]));
            }
            if flush_upper.contains("OPTIMIZER_COSTS") {
                reqs.push(crate::sql::PrivilegeRequirement::AnyOf(vec![
                    RequiredPrivilege::global(Privilege::Reload),
                    RequiredPrivilege::global(Privilege::FlushOptimizerCosts),
                    RequiredPrivilege::global(Privilege::Super),
                ]));
            }
            if flush_upper.contains("USER_RESOURCES") {
                reqs.push(crate::sql::PrivilegeRequirement::AnyOf(vec![
                    RequiredPrivilege::global(Privilege::Reload),
                    RequiredPrivilege::global(Privilege::FlushUserResources),
                    RequiredPrivilege::global(Privilege::Super),
                ]));
            }
            if reqs.is_empty() {
                reqs.push(crate::sql::PrivilegeRequirement::AnyOf(vec![
                    RequiredPrivilege::global(Privilege::Reload),
                    RequiredPrivilege::global(Privilege::Super),
                ]));
            }
            if let Err(e) = self.authorize_requirements(&reqs) {
                return self.send_authz_error(&e).await;
            }
            if !self.commit_implicitly().await? {
                return Ok(());
            }
            if with_read_lock {
                if let Err(e) = self.acquire_global_read_lock().await {
                    return self.send_error(e.code, &e.sqlstate, &e.message).await;
                }
                return self.send_ok().await;
            }
            if !flush_upper.starts_with("FLUSH TABLE")
                && flush_upper
                    .split(|c: char| c.is_ascii_whitespace() || c == ',' || c == ';')
                    .any(|tok| tok == "STATUS")
            {
                self.session.flush_status();
            }
            if flush_upper.contains("PRIVILEGES") {
                if let Err(e) = self.reload_privileges().await {
                    return self
                        .send_error(codes::ER_UNKNOWN_ERROR, states::GENERAL_ERROR, &e)
                        .await;
                }
            }
            return self.send_ok().await;
        }
        if eff_starts_with_ci("CREATE TRIGGER ") {
            return self
                .handle_create_trigger_sql(effective_trimmed, extracted_definer)
                .await;
        }
        if starts_with_ci("DROP TRIGGER ") {
            return self.handle_drop_trigger_sql(sql).await;
        }

        // Handle performance_schema compatibility probes (information_schema is
        // planned and executed through the real SQL pipeline).
        if let Some(()) = self.try_handle_performance_schema(sql).await? {
            return Ok(());
        }

        // Handle CHECKSUM TABLE as no-op (CHECK TABLE is resolved and executed)
        if starts_with_ci("CHECKSUM TABLE ") {
            let rest = trimmed["CHECKSUM TABLE ".len()..].trim();
            let (raw_table, _) = extract_object_token(rest);
            let qualified = if raw_table.is_empty() {
                "unknown".to_string()
            } else {
                match self.table_name(raw_table) {
                    Ok(t) => t.to_string(),
                    Err(ProtocolError::Sql(e)) => return self.send_sql_error(&e).await,
                    Err(e) => return Err(e),
                }
            };
            return self
                .send_custom_result_set(
                    &["Table", "Op", "Msg_type", "Msg_text"],
                    &[vec![
                        qualified,
                        "check".to_string(),
                        "status".to_string(),
                        "OK".to_string(),
                    ]],
                )
                .await;
        }

        // Extract optional trailing `WITH [CASCADED|LOCAL] CHECK OPTION` for CREATE VIEW
        let (extracted_check_option, cleaned_view_sql) =
            if crate::sql::acl_stmt::starts_with_create_view(effective_trimmed) {
                let (co, stripped) =
                    crate::sql::acl_stmt::extract_view_check_option(effective_trimmed);
                if co != crate::catalog::ViewCheckOption::None {
                    (co, Some(stripped))
                } else {
                    (co, None)
                }
            } else {
                (crate::catalog::ViewCheckOption::None, None)
            };
        let parse_input = if let Some(ref s) = cleaned_view_sql {
            s.as_str()
        } else if extracted_definer.is_some() || extracted_security.is_some() {
            effective_trimmed
        } else {
            sql
        };
        let stmt = match Parser::parse_one(parse_input) {
            Ok(s) => s,
            Err(crate::sql::SqlError::CommentOnly) => {
                // Comment-only SQL: return OK with no result (MySQL behavior)
                return self.send_ok().await;
            }
            Err(e) => {
                return self.send_sql_error(&e).await;
            }
        };

        // Handle parsed statements that are no-ops or intercepted
        // Extract data from the statement before calling mutable methods
        enum Intercept {
            DropProc {
                name: String,
                if_exists: bool,
            },
            CreateViewRaft {
                name: String,
                columns: Vec<String>,
                query_sql: String,
                or_replace: bool,
            },
            DropViewRaft {
                names: Vec<String>,
                if_exists: bool,
            },
            Kill {
                id: u64,
                query_only: bool,
            },
            Continue(Box<sqlparser::ast::Statement>),
        }

        let action = {
            use sqlparser::ast::Statement as S;
            match stmt {
                S::DropProcedure {
                    if_exists,
                    proc_desc,
                    ..
                } => {
                    let proc_name = proc_desc
                        .first()
                        .map(|d| d.name.to_string())
                        .unwrap_or_default();
                    Intercept::DropProc {
                        name: proc_name,
                        if_exists,
                    }
                }
                S::CreateView(cv) => Intercept::CreateViewRaft {
                    name: cv.name.to_string(),
                    columns: cv.columns.iter().map(|c| c.name.value.clone()).collect(),
                    query_sql: cv.query.to_string(),
                    or_replace: cv.or_replace,
                },
                S::Drop {
                    ref object_type,
                    ref names,
                    if_exists,
                    ..
                } if *object_type == sqlparser::ast::ObjectType::View => {
                    let view_names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
                    Intercept::DropViewRaft {
                        names: view_names,
                        if_exists,
                    }
                }
                S::Kill { modifier, id } => Intercept::Kill {
                    id,
                    query_only: matches!(modifier, Some(sqlparser::ast::KillType::Query)),
                },
                other => Intercept::Continue(Box::new(other)),
            }
        };

        let stmt = match action {
            Intercept::Kill { id, query_only } => {
                return match self.kill(id, query_only) {
                    Ok(()) => self.send_ok().await,
                    Err(e) => {
                        self.emit_error(&e);
                        Ok(())
                    }
                };
            }
            Intercept::DropProc { name, if_exists } => {
                return self
                    .handle_drop_procedure(&name, if_exists, crate::sql::RoutineKind::Procedure)
                    .await;
            }
            Intercept::CreateViewRaft {
                name,
                columns,
                query_sql,
                or_replace,
            } => {
                return self
                    .handle_create_view_raft(
                        &name,
                        columns,
                        &query_sql,
                        or_replace,
                        extracted_definer,
                        extracted_security,
                        extracted_check_option,
                    )
                    .await;
            }
            Intercept::DropViewRaft { names, if_exists } => {
                return self.handle_drop_view_raft(&names, if_exists).await;
            }
            Intercept::Continue(stmt) => *stmt,
        };

        // Resolve, type check, and plan while holding catalog lock
        // Use closure to return Result and ensure guard is dropped before await
        // Returns both the physical plan and required privileges for authorization
        type Planned = (
            PhysicalPlan,
            Vec<crate::sql::PrivilegeRequirement>,
            PlanUse,
            Vec<crate::sql::DiagnosticCondition>,
        );
        let plan_result: Result<Planned, PlanError> = (|| {
            let temp_map = self.temp.table_defs_snapshot();
            let catalog_guard = self.catalog.read();

            let sql_auto_is_null_id = self.current_sql_auto_is_null_id();
            let resolver = Resolver::new(&catalog_guard)
                .for_session(temp_map.as_ref(), self.session.database.clone())
                .with_connection_collation(self.session.collation_connection)
                .with_sql_mode(self.session.sql_mode())
                .with_sql_auto_is_null_id(sql_auto_is_null_id)
                .with_routine_locals(self.routine_locals.as_ref())
                .with_raw_sql(effective_trimmed);
            let resolved = resolver.resolve(stmt).map_err(PlanError::Sql)?;
            let resolve_warnings = resolver.take_warnings();
            let plan_use = PlanUse::of(&resolver, &catalog_guard);

            // Extract required privileges from resolved statement before consuming it
            let required_privileges = self.extract_required_privileges(&resolved, &catalog_guard);

            // Type check
            TypeChecker::check_with_mode(&resolved, self.session.sql_mode())
                .map_err(PlanError::Sql)?;

            // Build logical plan
            let logical = LogicalPlanBuilder::build(resolved).map_err(PlanError::Planner)?;

            // Optimize
            let optimized =
                Optimizer::with_collation(self.session.collation_connection).optimize(logical);

            // Build physical plan
            let physical =
                PhysicalPlanner::plan_with_temp(optimized, &catalog_guard, temp_map.as_ref())
                    .map_err(PlanError::Planner)?;

            Ok((physical, required_privileges, plan_use, resolve_warnings))
        })(); // catalog_guard dropped here

        // Handle errors after guard is dropped
        let (physical, required_privileges, plan_use, resolve_warnings) = match plan_result {
            Ok(planned) => planned,
            Err(PlanError::Sql(e)) => return self.send_sql_error(&e).await,
            Err(PlanError::Planner(e)) => return self.send_planner_error(&e).await,
        };

        // Single authorization choke point for planned statements: produces an
        // unforgeable compile-time `Authorized` proof token required by `run_plan`.
        let auth = match self.authorize_requirements(&required_privileges) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        for diag in &resolve_warnings {
            if self.rows_as_ok && diag.code == 1287 {
                continue;
            }
            self.session
                .push_diagnostic(diag.level, diag.code, &diag.sqlstate, &diag.message);
        }

        // Execute — catch executor errors so they don't kill the connection
        match self.run_plan(&auth, physical, plan_use).await? {
            Ran::Done => Ok(()),
            // The catalog moved between planning and locking: the
            // statement is taken from the top again.
            Ran::Stale => {
                self.session.clear_warnings();
                self.handle_query(sql).await
            }
        }
    }

    /// Where a statement starting now starts: see `abandon_statement`.
    fn statement_start(&self) -> StatementStart {
        StatementStart {
            mark: self.session.write_mark(),
            in_implicit_txn: self.implicit_txn.is_some(),
        }
    }

    /// A statement that started at `start` failed: undo its changes (a
    /// statement is atomic; in a transaction, those of the statements
    /// before it stay), and roll back the implicit transaction it opened,
    /// if it opened one, so that it does not stay active forever.
    async fn abandon_statement(&mut self, start: StatementStart) {
        self.session.undo_writes_since(start.mark);
        if start.in_implicit_txn {
            return;
        }
        if let Some(txn_id) = self.implicit_txn.take() {
            if let Err(e) = self.txn_manager.rollback(txn_id).await {
                warn!(txn_id, error = %e, "Failed to roll back implicit transaction");
            }
        }
    }

    /// Execute a plan, reporting an execution failure to the client as a
    /// statement error. The session stays usable.
    async fn run_plan(
        &mut self,
        auth: &crate::sql::Authorized,
        plan: PhysicalPlan,
        plan_use: PlanUse,
    ) -> ProtocolResult<Ran> {
        let compiled = crate::executor::exec_expr::CompiledPlan::compile_with_collation(
            plan,
            self.session.collation_connection,
        );
        self.run_compiled_plan(
            auth,
            &compiled,
            crate::executor::exec_expr::empty_params(),
            plan_use,
        )
        .await
    }

    /// Execute a precompiled plan with bound parameters, reporting an
    /// execution failure to the client as a statement error.
    async fn run_compiled_plan(
        &mut self,
        auth: &crate::sql::Authorized,
        compiled: &crate::executor::exec_expr::CompiledPlan,
        params: Arc<[Datum]>,
        plan_use: PlanUse,
    ) -> ProtocolResult<Ran> {
        let start = Instant::now();
        let statement = self.statement_start();
        let result = match self
            .execute_compiled_plan(auth, compiled, params, plan_use)
            .await
        {
            Ok(ran) => Ok(ran),
            Err(e) => {
                warn!("Query execution error: {}", e);
                self.abandon_statement(statement).await;
                if matches!(
                    e,
                    ProtocolError::Executor(crate::executor::ExecutorError::LockDeadlock)
                ) {
                    self.roll_back_open_transaction().await;
                }
                self.drain_eval_warnings();
                self.send_error_from_protocol_error(&e)
                    .await
                    .map(|()| Ran::Done)
            }
        };
        metrics::log_query(start);
        result
    }

    /// Extract required privileges from a resolved statement. `catalog` is
    /// the catalog the statement was resolved against, which the caller
    /// holds for reading: it must not be locked again here (a second read
    /// behind a waiting writer would never be granted).
    fn extract_required_privileges(
        &self,
        stmt: &crate::planner::logical::ResolvedStatement,
        catalog: &Catalog,
    ) -> Vec<crate::sql::PrivilegeRequirement> {
        let db = self.session.database.as_deref().unwrap_or("");
        required_privileges_for_stmt(stmt, &self.temp, catalog, db)
    }

    /// Build a runtime [`EngineTriggerHost`] (implementing both [`TriggerHost`]
    /// and [`StoredFunctionHost`]) for a statement whose tables are `active_tables`.
    fn make_trigger_host(
        &mut self,
        active_tables: std::collections::HashSet<TableName>,
    ) -> Arc<trigger_host::EngineTriggerHost> {
        let caller_privs = Arc::new(self.session.effective_privileges(&self.acl_store).clone());
        Arc::new(trigger_host::EngineTriggerHost {
            catalog: Arc::clone(&self.catalog),
            mvcc: Arc::clone(&self.mvcc),
            raft_node: Arc::clone(&self.raft_node),
            acl_store: Arc::clone(&self.acl_store),
            temp: Arc::clone(&self.temp),
            mdl: Arc::clone(&self.mdl),
            fallback_mdl_owner: self.lock_owner(),
            metadata_lock_wait: self.session.metadata_lock_wait,
            user_variables: self.session.user_variables(),
            connection_collation: self.session.collation_connection,
            client_host: self.client_ip.to_string(),
            foreign_key_checks: self.session.foreign_key_checks,
            trigger_depth: self.trigger_depth + 1,
            active_tables: Arc::new(active_tables),
            read_only_txn: self.session.active.read_only,
            read_only_server: self.read_only(),
            session_db: self.session.database.clone(),
            caller_privs,
            activity: self
                .connections
                .get(u64::from(self.connection_id))
                .map(|e| e.activity),
        })
    }

    /// Check whether `compiled` invokes any catalog stored function (O(1) fast
    /// path when no stored functions exist).
    fn compiled_calls_stored_function(
        &self,
        compiled: &crate::executor::exec_expr::CompiledPlan,
    ) -> bool {
        let catalog = self.catalog.read();
        if !catalog.has_stored_functions() {
            return false;
        }
        let session_db = self.session.database.as_deref();
        compiled.has_stored_function_call(&|raw_name| {
            if let Some((db, func)) = raw_name.rsplit_once('.') {
                catalog
                    .get_stored_function(db.trim().trim_matches('`'), func.trim().trim_matches('`'))
                    .is_some()
            } else if let Some(db) = session_db {
                let clean = raw_name.trim().trim_matches('`');
                if crate::executor::eval::is_builtin_function(&clean.to_ascii_uppercase()) {
                    return false;
                }
                catalog.get_stored_function(db, clean).is_some()
            } else {
                false
            }
        })
    }

    /// Execute a compiled physical plan and send results.
    /// Run a plan, with the tables it uses locked. `Ran::Stale` if the
    /// catalog changed between the planning and the locking: then nothing
    /// was done.
    async fn execute_compiled_plan(
        &mut self,
        auth: &crate::sql::Authorized,
        compiled: &crate::executor::exec_expr::CompiledPlan,
        params: Arc<[Datum]>,
        plan_use: PlanUse,
    ) -> ProtocolResult<Ran> {
        let mut stale = false;
        self.execute_plan_locked(auth, compiled, params, &plan_use, &mut stale)
            .await?;
        Ok(if stale { Ran::Stale } else { Ran::Done })
    }

    async fn execute_plan_locked(
        &mut self,
        auth: &crate::sql::Authorized,
        compiled: &crate::executor::exec_expr::CompiledPlan,
        params: Arc<[Datum]>,
        plan_use: &PlanUse,
        stale: &mut bool,
    ) -> ProtocolResult<()> {
        let owned_replacement;
        let mut deferred_temp_drops: Vec<TableName> = Vec::new();
        let compiled = if matches!(
            compiled.physical,
            PhysicalPlan::DropTable { .. }
                | PhysicalPlan::DropMultipleTables { .. }
                | PhysicalPlan::AlterTable { .. }
                | PhysicalPlan::CreateIndex { .. }
                | PhysicalPlan::DropIndex { .. }
                | PhysicalPlan::TruncateTable { .. }
        ) {
            match self.drop_temp_tables(compiled.physical.clone()).await {
                TempDrop::Plan(plan) => {
                    owned_replacement = crate::executor::exec_expr::CompiledPlan::compile(*plan);
                    &owned_replacement
                }
                TempDrop::PlanWithDeferredTemps { plan, temps } => {
                    deferred_temp_drops = temps;
                    owned_replacement = crate::executor::exec_expr::CompiledPlan::compile(*plan);
                    &owned_replacement
                }
                TempDrop::Done => return self.send_ok().await,
                TempDrop::Error(err) => {
                    let (code, state, msg) = executor_error_code_and_state(&err);
                    return self.send_error(code, &state, &msg).await;
                }
            }
        } else {
            compiled
        };
        self.populate_plan_sysvars(compiled);
        let plan = &compiled.physical;

        let returns_rows = returns_rows(plan);

        // Check if this is DDL (no MVCC needed)
        let is_ddl = plan.is_ddl();
        let locking_read = plan.has_locking_read();
        // A secondary reads. Anything that writes or locks is the
        // primary's to do.
        if (is_ddl || !returns_rows || locking_read) && self.read_only() {
            return self
                .send_error(1290, states::GENERAL_ERROR, NOT_PRIMARY)
                .await;
        }
        if !is_ddl && self.writes_in_read_only(plan) {
            let e = read_only_transaction_error();
            return self.send_error(e.code, &e.sqlstate, &e.message).await;
        }
        // Reuse per-connection MVCC storage wrapper
        let mvcc = self.mvcc.clone();

        // Some statements commit the open transaction, and then their own
        // work, as with autocommit (see `commits_around`).
        let commits = commits_around(plan);
        let go_on = match commits {
            Some(CommitsAround::Writes) => self.begin_schema_change(auth, Vec::new()).await?,
            Some(CommitsAround::Reads) => self.commit_implicitly().await?,
            None => true,
        };
        if !go_on {
            return Ok(());
        }
        // A schema change runs outside any transaction; anything else in
        // the transaction `begin_statement` gives it.
        let start = self.statement_start();
        let calls_stored_fn = !is_ddl && self.compiled_calls_stored_function(compiled);
        let (txn_context, implicit_txn_id) = if is_ddl {
            (None, None)
        } else {
            self.autocommit_statement = commits.is_some();
            let begun = self.begin_statement(
                !returns_rows || (calls_stored_fn && !self.read_only()),
                locking_read,
            );
            self.autocommit_statement = false;
            let (context, implicit) = begun?;
            (Some(context), implicit)
        };
        let mut txn_context = txn_context;

        // Metadata locks. A schema change commits the open transaction and
        // takes the names it changes for itself. Anything else takes each
        // table it uses shared, for its transaction (or for the statement,
        // if it runs in none), and then makes sure the catalog is still as
        // it was when the plan was made: a schema change may have got in
        // between the planning and the locking.
        if is_ddl {
            if let Err(e) = self.check_locked_schema_change(plan) {
                return self.send_error(e.code, &e.sqlstate, &e.message).await;
            }
            let names = self.schema_change_names(plan);
            let took_exclusive_for_alter = names.iter().any(|(n, m)| {
                matches!(plan, PhysicalPlan::AlterTable { table, .. } if n == table)
                    && *m == crate::txn::MdlMode::Exclusive
            });
            if !self.begin_schema_change(auth, names).await? {
                return Ok(());
            }
            // Online LOCK=NONE backfill for CREATE INDEX and ALTER TABLE ADD INDEX/UNIQUE,
            // and LOCK=SHARED table rebuilds for ALTER TABLE on permanent tables.
            match plan {
                PhysicalPlan::CreateIndex {
                    table,
                    spec,
                    algorithm,
                    lock,
                } if !self.temp.is_temp_table(table) => {
                    self.online_create_index(table, spec, *algorithm, *lock)
                        .await?;
                    self.after_locked_schema_change(plan).await;
                    return self.send_ok().await;
                }
                PhysicalPlan::AlterTable {
                    table,
                    ops,
                    algorithm,
                    lock,
                } if !self.temp.is_temp_table(table) => {
                    let needs_rebuild = {
                        let catalog = self.catalog.read();
                        catalog.get_table(table).is_some_and(|def| {
                            crate::executor::ddl::alter_ops_need_rebuild(
                                def,
                                ops,
                                *algorithm,
                                &catalog,
                                self.session.foreign_key_checks,
                                self.session.sql_mode().is_strict(),
                            )
                        })
                    };
                    if needs_rebuild {
                        self.alter_table_rebuild(
                            table,
                            ops,
                            *algorithm,
                            *lock,
                            took_exclusive_for_alter,
                        )
                        .await?;
                        self.after_locked_schema_change(plan).await;
                        self.emit_ddl_deprecation_warnings(plan);
                        return self.send_ok().await;
                    }
                    if !took_exclusive_for_alter {
                        // Predicted rebuild before locking, but schema changed:
                        // upgrade to Exclusive before running instant/online DDL.
                        self.lock_schema_change(
                            auth,
                            &[(table.clone(), crate::txn::MdlMode::Exclusive)],
                        )
                        .await?;
                    }
                    let needs_online_sec_rebuild = {
                        let catalog = self.catalog.read();
                        catalog.get_table(table).is_some_and(|def| {
                            crate::executor::ddl::alter_ops_rebuild_secondary_indexes(
                                def,
                                ops,
                                &catalog,
                                self.session.foreign_key_checks,
                            )
                        })
                    };
                    if crate::executor::ddl::alter_ops_add_index(ops) || needs_online_sec_rebuild {
                        self.online_alter_add_indexes(table, ops, *algorithm, *lock)
                            .await?;
                        // A RENAME among the operations moves the table's lock.
                        self.after_locked_schema_change(plan).await;
                        self.emit_ddl_deprecation_warnings(plan);
                        return self.send_ok().await;
                    }
                }
                _ => {}
            }
        } else {
            let owner = match &txn_context {
                Some(context) if context.txn_id != 0 => context.txn_id,
                _ => self.lock_owner(),
            };
            let write_targets = plan.write_targets();
            let how = TableUse::of(plan);
            self.lock_used(owner, plan_use, &write_targets, how).await?;
            if self.is_stale(plan_use) {
                // The statement's implicit transaction has done nothing
                // yet. Its metadata locks are kept until the statement
                // ends: the next plan is then made with these tables
                // already the session's, and no schema change can get in
                // again.
                if let Some(txn_id) = implicit_txn_id {
                    self.implicit_txn = None;
                    if let Err(e) = self.txn_manager.rollback(txn_id).await {
                        warn!(txn_id, error = %e, "Failed to roll back implicit transaction");
                    }
                }
                if self.replans >= MAX_REPLANS {
                    return Err(ProtocolError::Sql(
                        crate::sql::SqlError::TableDefinitionChanged,
                    ));
                }
                self.replans += 1;
                *stale = true;
                return Ok(());
            }
            if returns_rows && !plan.reads_catalog() && (!locking_read || plan.has_unlocked_scan())
            {
                if let Some(context) = txn_context.as_mut() {
                    self.consistent_read(context, plan_use).await?;
                }
            }
        }

        if returns_rows {
            let active_tables: std::collections::HashSet<TableName> =
                plan_use.used.iter().map(|(name, _)| name.clone()).collect();
            let host = self.make_trigger_host(active_tables);
            // Build and execute (with Raft for DDL replication)
            let engine = ExecutorEngine::with_raft(
                mvcc,
                self.catalog.clone(),
                txn_context,
                self.raft_node.clone(),
                self.session.user_variables(),
            )
            .with_temp_storage(self.temp.clone())
            .with_processes(self.process_list_for(plan_use))
            .with_privileges(self.info_schema_privileges(plan_use))
            .with_acl_store(Some(Arc::clone(&self.acl_store)))
            .with_perf_schema(self.perf_schema_for(plan_use))
            .with_collation(self.session.collation_connection)
            .with_trigger_host(host.clone())
            .with_stored_fn_host(host);
            let mut executor = engine.build_compiled_async(compiled, params).await?;

            let tables = plan.output_table_names();
            self.send_result_set_with_tables(
                &compiled.output_columns,
                &tables,
                &mut *executor,
                start,
            )
            .await?;
            if let Some(txn_id) = implicit_txn_id {
                self.end_implicit_txn(txn_id, false).await?;
            }
            Ok(())
        } else {
            // DDL runs here too, but only DML counts rows
            let command = match plan {
                PhysicalPlan::Insert { .. } | PhysicalPlan::InsertSelect { .. } => {
                    OkCommand::Insert
                }
                PhysicalPlan::Update { .. } | PhysicalPlan::MultiUpdate { .. } => OkCommand::Update,
                PhysicalPlan::Delete { .. } | PhysicalPlan::MultiDelete { .. } => OkCommand::Delete,
                _ => OkCommand::None,
            };

            let active_tables: std::collections::HashSet<TableName> =
                plan_use.used.iter().map(|(name, _)| name.clone()).collect();
            let trigger_host = self.make_trigger_host(active_tables);

            // Always clear `SET insert_id = n` when an INSERT / INSERT ... SELECT
            // finishes, whether it succeeds or fails with an error.
            let _reset_insert_id = ResetInsertIdGuard::new(
                self.session.user_variables(),
                matches!(
                    plan,
                    PhysicalPlan::Insert { .. } | PhysicalPlan::InsertSelect { .. }
                ),
            );

            // DML/DDL - execute and count affected rows
            let engine = ExecutorEngine::with_raft(
                mvcc.clone(),
                self.catalog.clone(),
                txn_context,
                self.raft_node.clone(),
                self.session.user_variables(),
            )
            .with_temp_storage(self.temp.clone())
            .with_processes(self.process_list_for(plan_use))
            .with_privileges(self.info_schema_privileges(plan_use))
            .with_acl_store(Some(Arc::clone(&self.acl_store)))
            .with_perf_schema(self.perf_schema_for(plan_use))
            .with_collation(self.session.collation_connection)
            .with_trigger_host(trigger_host.clone())
            .with_stored_fn_host(trigger_host)
            .with_foreign_key_checks(self.session.foreign_key_checks);
            let mut executor = engine.build_compiled_async(compiled, params).await?;

            executor.open().await?;
            let mut affected = 0u64;
            let mut last_insert_id = 0u64;
            let mut matched_rows: Option<u64> = None;
            let mut batch = Vec::with_capacity(4);
            loop {
                batch.clear();
                executor.next_batch(&mut batch).await?;
                if batch.is_empty() {
                    break;
                }
                for row in &batch {
                    // For INSERT, the result row contains [rows_inserted] as first datum
                    if let Some(Datum::Int(n)) = row.get_opt(0) {
                        affected += *n as u64;
                    } else {
                        affected += 1;
                    }
                    // Check for last_insert_id in second datum (from auto_increment)
                    match row.get_opt(1) {
                        Some(Datum::Int(id)) => last_insert_id = *id as u64,
                        Some(Datum::UnsignedInt(id)) => last_insert_id = *id,
                        _ => {}
                    }
                    // Optional third datum carries matched row count (e.g. MultiUpdate)
                    if let Some(Datum::Int(m)) = row.get_opt(2) {
                        matched_rows = Some(matched_rows.unwrap_or(0) + *m as u64);
                    }
                }
            }
            executor.close().await?;
            for diag in executor.take_diagnostics() {
                self.session
                    .push_diagnostic(diag.level, diag.code, diag.sqlstate, diag.message);
            }
            self.drain_eval_warnings();
            for temp_name in deferred_temp_drops {
                self.drop_own_temp_table(&temp_name);
            }
            if is_ddl {
                self.after_locked_schema_change(plan).await;
                self.emit_ddl_deprecation_warnings(plan);
            }

            // The statement's changes, and its triggers', are in the
            // session's write set. Under autocommit they commit now, in one
            // proposal; in a transaction, at COMMIT. Duplicates found when
            // the proposal is applied are skipped only for the statement's
            // own rows (INSERT IGNORE) when no triggers fired on the table.
            if let Some(txn_id) = implicit_txn_id {
                let target_has_triggers = {
                    let catalog = self.catalog.read();
                    plan.write_targets().iter().any(|table| {
                        !self.temp.is_temp_table(table)
                            && !catalog.triggers_on_table(table).is_empty()
                    })
                };
                let ignore_dups = executor.is_ignore_duplicates() && !target_has_triggers;
                self.end_implicit_txn(txn_id, ignore_dups).await?;
            }

            // Write DML results to session for LAST_INSERT_ID()/ROW_COUNT().
            // A statement that generated no value leaves LAST_INSERT_ID()
            // as it was.
            if last_insert_id != 0 {
                let id_datum = if last_insert_id > i64::MAX as u64 {
                    Datum::UnsignedInt(last_insert_id)
                } else {
                    Datum::Int(last_insert_id as i64)
                };
                self.session
                    .set_user_variable("__sys_last_insert_id", id_datum);
            }
            self.session
                .set_user_variable("__sys_row_count", Datum::Int(affected as i64));

            let info = if matches!(plan, PhysicalPlan::AlterTable { .. }) {
                Some(format!(
                    "Records: {}  Duplicates: 0  Warnings: {}",
                    affected,
                    self.session.diagnostics.warning_count()
                ))
            } else if matches!(plan, PhysicalPlan::MultiUpdate { .. }) {
                Some(format!(
                    "Rows matched: {}  Changed: {}  Warnings: {}",
                    matched_rows.unwrap_or(affected),
                    affected,
                    self.session.diagnostics.warning_count()
                ))
            } else {
                None
            };
            let status = self.status();
            self.out.ok(
                OkInfo {
                    affected_rows: affected,
                    last_insert_id,
                    command,
                    info,
                    ..Default::default()
                },
                status,
            );
            Ok(())
        }
    }

    /// Emit MySQL 8.0 deprecation warnings (1681) for integer display widths
    /// and `ZEROFILL` attributes declared in `CREATE TABLE` / `ALTER TABLE`.
    fn emit_ddl_deprecation_warnings(&mut self, plan: &PhysicalPlan) {
        let mut emit_for = |data_type: &crate::catalog::DataType,
                            meta: &crate::catalog::ColumnTypeMeta| {
            if meta.has_deprecated_int_display_width(data_type) {
                self.session.add_warning(
                    "Warning",
                    1681,
                    "Integer display width is deprecated and will be removed in a future release."
                        .to_string(),
                );
            }
            if meta.has_deprecated_float_digits(data_type) {
                self.session.add_warning(
                    "Warning",
                    1681,
                    "Specifying number of digits for floating point data types is deprecated and will be removed in a future release."
                        .to_string(),
                );
            }
            if meta.zerofill {
                self.session.add_warning(
                    "Warning",
                    1681,
                    "The ZEROFILL attribute is deprecated and will be removed in a future release. \
                     Use the LPAD function to zero-pad numbers, or store the formatted numbers in \
                     a CHAR column."
                        .to_string(),
                );
            }
            if meta.has_deprecated_float_decimal_unsigned(data_type) {
                self.session.add_warning(
                    "Warning",
                    1681,
                    "UNSIGNED for decimal and floating point data types is deprecated and support for it will be removed in a future release."
                        .to_string(),
                );
            }
        };

        match plan {
            PhysicalPlan::CreateTable { columns, .. } => {
                for col in columns {
                    emit_for(&col.data_type, &col.type_meta);
                }
                drop(emit_for);
                for col in columns {
                    if let Some(crate::catalog::EnumSetDef::Set(members)) = &col.enum_set {
                        let col_coll = col.effective_collation();
                        let mut seen: Vec<&str> = Vec::new();
                        for m in members {
                            let trimmed = m.trim_end_matches(' ');
                            if seen.iter().any(|prev| {
                                col_coll.cmp_str(prev, trimmed) == std::cmp::Ordering::Equal
                            }) {
                                self.session.diagnostics.push_note(
                                    1291,
                                    format!(
                                        "Column '{}' has duplicated value '{}' in SET",
                                        col.name, m
                                    ),
                                );
                            } else {
                                seen.push(trimmed);
                            }
                        }
                    }
                }
            }
            PhysicalPlan::AlterTable { ops, .. } => {
                for op in ops {
                    match op {
                        crate::planner::logical::AlterTableOp::AddColumn { column, .. } => {
                            emit_for(&column.data_type, &column.type_meta);
                        }
                        crate::planner::logical::AlterTableOp::ModifyColumn {
                            data_type,
                            type_meta,
                            ..
                        }
                        | crate::planner::logical::AlterTableOp::ChangeColumn {
                            data_type,
                            type_meta,
                            ..
                        } => {
                            emit_for(data_type, type_meta);
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    /// Run an online (`LOCK=NONE`) `CREATE [UNIQUE] INDEX` on a permanent table.
    ///
    /// Empty tables add the index directly in `Public` state in one Raft entry;
    /// populated tables commit `IndexState::WriteOnly { job_id }` + a
    /// `mysql.schema_jobs` row under brief exclusive MDL, release the MDL so
    /// concurrent DML double-writes freely during backfill, and promote to
    /// `Public` (or roll back via `Forget::Index` on 1062 / cancel).
    async fn online_create_index(
        &mut self,
        table: &TableName,
        spec: &crate::catalog::IndexSpec,
        algorithm: crate::planner::logical::AlterAlgorithm,
        lock: crate::planner::logical::AlterLock,
    ) -> ProtocolResult<()> {
        use crate::catalog::system_tables::is_system_table_id;
        use crate::catalog::IndexState;
        use crate::executor::ddl::{
            catalog_index_error, sql_to_exec_error, table_has_live_rows, validate_algorithm_lock,
            MAX_INDEXES_PER_TABLE,
        };
        use crate::executor::ExecutorError;
        use crate::planner::logical::AlterLock;
        use crate::server::ddl_jobs::{
            encode_job_row, job_storage_key, SchemaJob, SchemaJobKind, SchemaJobState,
        };

        validate_algorithm_lock(algorithm, lock, false, true, true)
            .map_err(ProtocolError::Executor)?;

        let mut def = {
            let catalog = self.catalog.read();
            let Some(def) = catalog.get_table(table) else {
                return Err(ProtocolError::Executor(ExecutorError::mysql(
                    1146,
                    "42S02",
                    format!("Table '{table}' doesn't exist"),
                )));
            };
            if is_system_table_id(def.id) {
                return Err(ProtocolError::Executor(ExecutorError::NoSystemTableAccess(
                    table.to_string(),
                )));
            }
            def.clone()
        };

        if def.indexes.len() >= MAX_INDEXES_PER_TABLE {
            return Err(ProtocolError::Executor(ExecutorError::mysql(
                1069,
                "42000",
                format!("Too many keys specified; max {MAX_INDEXES_PER_TABLE} keys allowed"),
            )));
        }
        crate::sql::resolver::validate_index_spec_against_columns(&def.columns, spec)
            .map_err(sql_to_exec_error)
            .map_err(ProtocolError::Executor)?;
        let old_ids: std::collections::HashSet<_> = def.indexes.iter().map(|i| i.id).collect();
        def.apply_index_spec(spec)
            .map_err(catalog_index_error)
            .map_err(ProtocolError::Executor)?;

        let populated = table_has_live_rows(def.id, self.mvcc.inner().as_ref())
            .await
            .map_err(ProtocolError::Executor)?;

        if !populated {
            let record = crate::catalog::store::TableRecord { def };
            let mut cs = ChangeSet::new();
            cs.push(crate::catalog::store::replace_table(&record));
            self.raft_node
                .propose_changes(cs)
                .await
                .map_err(|e| ProtocolError::Raft(e.to_string()))?;
            return Ok(());
        }

        let job_id = self
            .ddl_jobs
            .alloc_job_id()
            .await
            .map_err(ddl_job_to_proto)?;
        let mut new_index_ids = Vec::new();
        for idx in &mut def.indexes {
            if !idx.is_primary() && !old_ids.contains(&idx.id) {
                idx.state = IndexState::WriteOnly { job_id };
                new_index_ids.push(idx.id);
            }
        }

        let job = SchemaJob {
            id: job_id,
            table: def.name.clone(),
            kind: SchemaJobKind::AddIndexes {
                table_id: def.id,
                index_ids: new_index_ids,
                replace_index_ids: Vec::new(),
                column_collations: Vec::new(),
                table_default_collation: None,
                pending_foreign_keys: Vec::new(),
            },
            state: SchemaJobState::Running,
            cursor: None,
            error: None,
        };
        let job_row = encode_job_row(&job)
            .map_err(|e| ProtocolError::Executor(ExecutorError::Internal(e)))?;

        let record = crate::catalog::store::TableRecord { def };
        let mut cs = ChangeSet::new();
        cs.push(crate::catalog::store::replace_table(&record));
        cs.push(RowChange::insert(job_storage_key(job_id), job_row));
        self.raft_node
            .propose_changes(cs)
            .await
            .map_err(|e| ProtocolError::Raft(e.to_string()))?;

        // Locked WRITE by LOCK TABLES, the table is the session's alone:
        // no other session gets in during the backfill anyway, and the
        // job's own lock would wait for the session's.
        let held_exclusive = lock == AlterLock::Exclusive || self.locked_for_write(table);
        self.finish_online_add_indexes(job, held_exclusive).await
    }

    /// Run `ALTER TABLE` that adds one or more secondary indexes on a permanent
    /// table, using online `LOCK=NONE` backfill whenever the table has live rows.
    async fn online_alter_add_indexes(
        &mut self,
        table: &TableName,
        ops: &[crate::planner::logical::AlterTableOp],
        algorithm: crate::planner::logical::AlterAlgorithm,
        lock: crate::planner::logical::AlterLock,
    ) -> ProtocolResult<()> {
        use crate::catalog::system_tables::{
            is_system_database, is_system_table, is_system_table_id, trigger_def_to_row,
            SYSTEM_TRIGGERS,
        };
        use crate::catalog::{IndexState, TriggerDef};
        use crate::executor::ddl::{
            apply_alter_table_ops, compute_effective_auto_increment, needs_rebuild,
            table_columns_have_null, table_has_live_rows,
        };
        use crate::executor::ExecutorError;
        use crate::planner::logical::AlterLock;
        use crate::server::ddl_jobs::{
            encode_job_row, job_storage_key, SchemaJob, SchemaJobKind, SchemaJobState,
        };

        let old_name = table.clone();
        let (old_def, mut new_def, outcome) = {
            let catalog = self.catalog.read();
            let Some(def) = catalog.get_table(table) else {
                return Err(ProtocolError::Executor(ExecutorError::mysql(
                    1146,
                    "42S02",
                    format!("Table '{table}' doesn't exist"),
                )));
            };
            if is_system_table_id(def.id) {
                return Err(ProtocolError::Executor(ExecutorError::NoSystemTableAccess(
                    table.to_string(),
                )));
            }
            let old = def.clone();
            let mut next = def.clone();
            let outcome = apply_alter_table_ops(
                &mut next,
                ops,
                algorithm,
                lock,
                &catalog,
                self.session.foreign_key_checks,
            )
            .map_err(ProtocolError::Executor)?;
            (old, next, outcome)
        };

        let requested_auto_inc = outcome.requested_auto_inc;
        if !outcome.checks_to_validate.is_empty() {
            crate::executor::constraints::validate_table_rows_against_checks(
                &new_def,
                &outcome.checks_to_validate,
                self.mvcc.inner().as_ref(),
            )
            .await
            .map_err(ProtocolError::Executor)?;
        }
        if self.session.foreign_key_checks && !outcome.fks_to_validate.is_empty() {
            for fk in &outcome.fks_to_validate {
                let local_cat = {
                    let cat = self.catalog.read();
                    let mut c = crate::catalog::Catalog::new();
                    if let crate::catalog::ForeignKeyTarget::Bound { table_id, .. } = &fk.target {
                        if let Some(parent) = cat.table_by_id(*table_id) {
                            c.register_table(parent.clone());
                        }
                    }
                    c
                };
                crate::executor::constraints::validate_table_rows_against_fk(
                    &new_def,
                    fk,
                    &local_cat,
                    self.mvcc.inner().as_ref(),
                )
                .await
                .map_err(ProtocolError::Executor)?;
            }
        }

        let shrinks_composite_secondary_index = old_def.indexes.iter().any(|old_idx| {
            !old_idx.is_primary()
                && new_def.indexes.iter().any(|new_idx| {
                    new_idx.id == old_idx.id && new_idx.parts.len() != old_idx.parts.len()
                })
        });
        let populated = table_has_live_rows(new_def.id, self.mvcc.inner().as_ref())
            .await
            .map_err(ProtocolError::Executor)?;
        if shrinks_composite_secondary_index && populated {
            return Err(ProtocolError::Executor(needs_rebuild(
                "dropping a column from a composite secondary index on a non-empty table",
            )));
        }

        let tightened_not_null: Vec<u32> = new_def
            .columns
            .iter()
            .filter_map(|new_col| {
                if !new_col.nullable
                    && old_def
                        .get_column_by_id(new_col.id)
                        .is_some_and(|old_col| old_col.nullable)
                {
                    Some(new_col.id)
                } else {
                    None
                }
            })
            .collect();
        if !tightened_not_null.is_empty()
            && table_columns_have_null(&old_def, &tightened_not_null, self.mvcc.inner().as_ref())
                .await
                .map_err(ProtocolError::Executor)?
        {
            if !self.session.sql_mode().is_strict() {
                return Err(ProtocolError::Executor(needs_rebuild(
                    "converting NULL values to NOT NULL defaults in non-strict mode",
                )));
            }
            return Err(ProtocolError::Executor(ExecutorError::mysql(
                1138,
                "22004",
                "Invalid use of NULL value",
            )));
        }

        let moved_triggers: Vec<TriggerDef> = {
            let catalog = self.catalog.read();
            catalog
                .validate_table(&new_def)
                .map_err(|e| ProtocolError::Executor(ExecutorError::Internal(e.to_string())))?;
            if new_def.name != old_name {
                if is_system_table(&new_def.name) || is_system_database(&new_def.name.database) {
                    return Err(ProtocolError::Executor(ExecutorError::NoSystemTableAccess(
                        new_def.name.to_string(),
                    )));
                }
                if !catalog.database_exists(&new_def.name.database) {
                    return Err(ProtocolError::Executor(ExecutorError::mysql(
                        1049,
                        "42000",
                        format!("Unknown database '{}'", new_def.name.database),
                    )));
                }
                if catalog.table_exists(&new_def.name) || catalog.view_exists(&new_def.name) {
                    return Err(ProtocolError::Executor(ExecutorError::mysql(
                        1050,
                        "42S01",
                        format!("Table '{}' already exists", new_def.name),
                    )));
                }
                let triggers = catalog.triggers_on_table(&old_name);
                if !triggers.is_empty() && old_name.database != new_def.name.database {
                    return Err(ProtocolError::Executor(ExecutorError::mysql(
                        1435,
                        "HY000",
                        "Trigger in wrong schema",
                    )));
                }
                triggers
                    .into_iter()
                    .map(|mut t| {
                        t.table_name = new_def.name.clone();
                        t
                    })
                    .collect()
            } else {
                Vec::new()
            }
        };

        let effective_auto_inc = if let Some(req) = requested_auto_inc {
            compute_effective_auto_increment(&new_def, req, self.mvcc.inner().as_ref())
                .await
                .map_err(ProtocolError::Executor)?
        } else {
            None
        };

        let old_ids: std::collections::HashSet<_> = old_def.indexes.iter().map(|i| i.id).collect();
        let recollated_ids =
            crate::executor::ddl::recollated_secondary_index_ids(&old_def, &new_def)
                .unwrap_or_default();
        let has_added_sec_index = new_def
            .indexes
            .iter()
            .any(|idx| !idx.is_primary() && !old_ids.contains(&idx.id));
        let mut new_index_ids = Vec::new();
        let mut has_pending_fks = false;
        let job = if populated && (has_added_sec_index || !recollated_ids.is_empty()) {
            let job_id = self
                .ddl_jobs
                .alloc_job_id()
                .await
                .map_err(ddl_job_to_proto)?;
            for idx in &mut new_def.indexes {
                if !idx.is_primary() && !old_ids.contains(&idx.id) {
                    idx.state = IndexState::WriteOnly { job_id };
                    new_index_ids.push(idx.id);
                }
            }
            // Defer newly added FKs until their WriteOnly child indexes become
            // Public at job commit so parent-side FK enforcement never has an
            // unindexed window and a failed backfill never leaves an orphan FK.
            let old_fk_names: std::collections::HashSet<String> = old_def
                .foreign_keys
                .iter()
                .map(|fk| fk.name.to_ascii_lowercase())
                .collect();
            let mut pending_foreign_keys = Vec::new();
            new_def.foreign_keys.retain(|fk| {
                if !old_fk_names.contains(&fk.name.to_ascii_lowercase()) {
                    pending_foreign_keys.push(fk.clone());
                    false
                } else {
                    true
                }
            });
            has_pending_fks = !pending_foreign_keys.is_empty();
            let mut column_collations = Vec::new();
            let mut table_default_collation = None;
            if !recollated_ids.is_empty() {
                for new_col in &new_def.columns {
                    if let Some(old_col) = old_def.get_column_by_id(new_col.id) {
                        if old_col.effective_collation() != new_col.effective_collation() {
                            column_collations.push((new_col.id, new_col.collation));
                        }
                    }
                }
                if new_def.default_collation != old_def.default_collation {
                    table_default_collation = Some(new_def.default_collation);
                }
                let mut replacements = Vec::with_capacity(recollated_ids.len());
                for &old_idx_id in &recollated_ids {
                    if let Some(existing) = new_def.get_index_by_id(old_idx_id).cloned() {
                        let new_parts: Vec<crate::catalog::IndexPart> = existing
                            .parts
                            .iter()
                            .map(|p| {
                                let new_col = new_def.index_part_collation(p);
                                crate::catalog::IndexPart {
                                    column_id: p.column_id,
                                    descending: p.descending,
                                    prefix_len: p.prefix_len,
                                    collation: Some(new_col),
                                }
                            })
                            .collect();
                        let new_id = new_def.allocate_index_id();
                        new_index_ids.push(new_id);
                        replacements.push(crate::catalog::IndexDef {
                            id: new_id,
                            name: existing.name,
                            parts: new_parts,
                            unique: existing.unique,
                            visible: existing.visible,
                            comment: existing.comment,
                            explicit_using_btree: existing.explicit_using_btree,
                            state: IndexState::WriteOnly { job_id },
                        });
                    }
                }
                for idx in &mut new_def.indexes {
                    if recollated_ids.contains(&idx.id) {
                        for p in &mut idx.parts {
                            p.collation = Some(old_def.index_part_collation(p));
                        }
                    }
                }
                new_def.indexes.extend(replacements);
                for col in &mut new_def.columns {
                    if let Some(old_col) = old_def.get_column_by_id(col.id) {
                        col.collation = old_col.collation;
                    }
                }
                new_def.default_collation = old_def.default_collation;
            }
            if new_index_ids.is_empty() {
                None
            } else {
                Some(SchemaJob {
                    id: job_id,
                    table: new_def.name.clone(),
                    kind: SchemaJobKind::AddIndexes {
                        table_id: new_def.id,
                        index_ids: new_index_ids,
                        replace_index_ids: recollated_ids,
                        column_collations,
                        table_default_collation,
                        pending_foreign_keys,
                    },
                    state: SchemaJobState::Running,
                    cursor: None,
                    error: None,
                })
            }
        } else {
            None
        };

        let rebound_orphans = if old_name != new_def.name {
            crate::executor::constraints::rebind_orphan_children(
                &new_def,
                &self.catalog.read(),
                self.session.foreign_key_checks,
            )
            .map_err(ProtocolError::Executor)?
        } else {
            Vec::new()
        };
        let mut record = crate::catalog::store::TableRecord { def: new_def };
        let mut cs = ChangeSet::new();
        if old_name == record.def.name {
            let mut change = crate::catalog::store::replace_table(&record);
            if let Some(next) = effective_auto_inc {
                change = change.with_auto_inc(Some(next));
            }
            cs.push(change);
        } else {
            record.def.version = record.def.version.saturating_add(1);
            cs.push(crate::catalog::store::drop_table(&old_name, record.def.id));
            let mut change = crate::catalog::store::create_table(&record);
            if let Some(next) = effective_auto_inc {
                change = change.with_auto_inc(Some(next));
            }
            cs.push(change);
            for trigger in &moved_triggers {
                cs.push(crate::catalog::store::put_row(
                    SYSTEM_TRIGGERS,
                    &trigger_def_to_row(trigger),
                ));
            }
            for child in rebound_orphans {
                cs.push(crate::catalog::store::replace_table(
                    &crate::catalog::store::TableRecord { def: child },
                ));
            }
        }
        for old_idx in &old_def.indexes {
            if !old_idx.is_primary() && !record.def.indexes.iter().any(|i| i.id == old_idx.id) {
                cs.forget_index(old_def.id, old_idx.id);
            }
        }
        if let Some(ref job) = job {
            let job_row = encode_job_row(job)
                .map_err(|e| ProtocolError::Executor(ExecutorError::Internal(e)))?;
            cs.push(RowChange::insert(job_storage_key(job.id), job_row));
        }

        self.raft_node
            .propose_changes(cs)
            .await
            .map_err(|e| ProtocolError::Raft(e.to_string()))?;

        if let Some(job) = job {
            let held_exclusive =
                lock == AlterLock::Exclusive || self.locked_for_write(table) || has_pending_fks;
            self.finish_online_add_indexes(job, held_exclusive).await
        } else {
            Ok(())
        }
    }

    /// For a procedure body's statement, holding exclusive locks on what it
    /// changes: run `CREATE INDEX`, or an `ALTER TABLE` that rebuilds the
    /// table or adds indexes, on a permanent table as the client path does
    /// (building indexes online). True if `plan` was one of these and has
    /// run; false if it is for the executor.
    async fn run_online_schema_change(&mut self, plan: &PhysicalPlan) -> ProtocolResult<bool> {
        match plan {
            PhysicalPlan::CreateIndex {
                table,
                spec,
                algorithm,
                lock,
            } if !self.temp.is_temp_table(table) => {
                self.online_create_index(table, spec, *algorithm, *lock)
                    .await?;
                Ok(true)
            }
            PhysicalPlan::AlterTable {
                table,
                ops,
                algorithm,
                lock,
            } if !self.temp.is_temp_table(table) => {
                let needs_rebuild = {
                    let catalog = self.catalog.read();
                    catalog.get_table(table).is_some_and(|def| {
                        crate::executor::ddl::alter_ops_need_rebuild(
                            def,
                            ops,
                            *algorithm,
                            &catalog,
                            self.session.foreign_key_checks,
                            self.session.sql_mode().is_strict(),
                        )
                    })
                };
                if needs_rebuild {
                    self.alter_table_rebuild(table, ops, *algorithm, *lock, true)
                        .await?;
                    Ok(true)
                } else if crate::executor::ddl::alter_ops_add_index(ops) || {
                    let catalog = self.catalog.read();
                    catalog.get_table(table).is_some_and(|def| {
                        crate::executor::ddl::alter_ops_rebuild_secondary_indexes(
                            def,
                            ops,
                            &catalog,
                            self.session.foreign_key_checks,
                        )
                    })
                } {
                    self.online_alter_add_indexes(table, ops, *algorithm, *lock)
                        .await?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            _ => Ok(false),
        }
    }

    async fn finish_online_add_indexes(
        &mut self,
        job: crate::server::ddl_jobs::SchemaJob,
        held_exclusive: bool,
    ) -> ProtocolResult<()> {
        if !held_exclusive {
            // Release Phase 1 exclusive MDL so Phase 2 backfill runs under LOCK=NONE.
            self.mdl.release(self.lock_owner());
        }
        self.ddl_jobs
            .run_add_indexes_job(job, Some(&self.interrupt), held_exclusive)
            .await
            .map_err(ddl_job_to_proto)?;
        Ok(())
    }

    /// Execute a table-rebuilding `ALTER TABLE` on a permanent table under
    /// `LOCK=SHARED` (or `LOCK=EXCLUSIVE` when requested / renaming): stages
    /// rows into a fresh `TableId` and swaps atomically via Raft `SwitchTable`
    /// + `Forget::Table(old_id)`.
    async fn alter_table_rebuild(
        &mut self,
        table: &TableName,
        ops: &[crate::planner::logical::AlterTableOp],
        algorithm: crate::planner::logical::AlterAlgorithm,
        lock: crate::planner::logical::AlterLock,
        held_exclusive_mdl: bool,
    ) -> ProtocolResult<()> {
        use crate::catalog::system_tables::{
            is_system_database, is_system_table, is_system_table_id,
        };
        // As for an online index: under LOCK TABLES ... WRITE the table is
        // the session's alone.
        let held_exclusive_mdl = held_exclusive_mdl || self.locked_for_write(table);
        use crate::catalog::TriggerDef;
        use crate::executor::ddl::apply_alter_table_ops_for_rebuild;
        use crate::executor::ExecutorError;
        use crate::raft::{ChangeSet, RowChange};
        use crate::server::ddl_jobs::{
            encode_job_row, job_storage_key, RebuildTableParams, SchemaJob, SchemaJobKind,
            SchemaJobState,
        };

        let old_name = table.clone();
        let (old_def, mut new_def, outcome) = {
            let catalog = self.catalog.read();
            let Some(def) = catalog.get_table(table) else {
                return Err(ProtocolError::Executor(ExecutorError::mysql(
                    1146,
                    "42S02",
                    format!("Table '{table}' doesn't exist"),
                )));
            };
            if is_system_table_id(def.id) {
                return Err(ProtocolError::Executor(ExecutorError::NoSystemTableAccess(
                    table.to_string(),
                )));
            }
            let old = def.clone();
            let mut next = def.clone();
            let outcome = apply_alter_table_ops_for_rebuild(
                &mut next,
                ops,
                algorithm,
                lock,
                &catalog,
                self.session.foreign_key_checks,
            )
            .map_err(ProtocolError::Executor)?;
            (old, next, outcome)
        };
        let requested_auto_inc = outcome.requested_auto_inc;
        let fks_to_validate = outcome.fks_to_validate;

        let moved_triggers: Vec<TriggerDef> = {
            let catalog = self.catalog.read();
            catalog
                .validate_table(&new_def)
                .map_err(|e| ProtocolError::Executor(ExecutorError::Internal(e.to_string())))?;
            if new_def.name != old_name {
                if is_system_table(&new_def.name) || is_system_database(&new_def.name.database) {
                    return Err(ProtocolError::Executor(ExecutorError::NoSystemTableAccess(
                        new_def.name.to_string(),
                    )));
                }
                if !catalog.database_exists(&new_def.name.database) {
                    return Err(ProtocolError::Executor(ExecutorError::mysql(
                        1049,
                        "42000",
                        format!("Unknown database '{}'", new_def.name.database),
                    )));
                }
                if catalog.table_exists(&new_def.name) || catalog.view_exists(&new_def.name) {
                    return Err(ProtocolError::Executor(ExecutorError::mysql(
                        1050,
                        "42S01",
                        format!("Table '{}' already exists", new_def.name),
                    )));
                }
                let triggers = catalog.triggers_on_table(&old_name);
                if !triggers.is_empty() && old_name.database != new_def.name.database {
                    return Err(ProtocolError::Executor(ExecutorError::mysql(
                        1435,
                        "HY000",
                        "Trigger in wrong schema",
                    )));
                }
                triggers
                    .into_iter()
                    .map(|mut t| {
                        t.table_name = new_def.name.clone();
                        t
                    })
                    .collect()
            } else {
                Vec::new()
            }
        };

        let new_table_id = crate::executor::encoding::TableId(
            self.raft_node
                .alloc_ids(1)
                .await
                .map_err(|e| ProtocolError::Raft(e.to_string()))?,
        );
        new_def.id = new_table_id;

        let job_id = self
            .ddl_jobs
            .alloc_job_id()
            .await
            .map_err(ddl_job_to_proto)?;
        let job = SchemaJob {
            id: job_id,
            table: old_name.clone(),
            kind: SchemaJobKind::RebuildTable {
                old_table_id: old_def.id,
                new_table_id,
            },
            state: SchemaJobState::Running,
            cursor: None,
            error: None,
        };
        let job_row = encode_job_row(&job)
            .map_err(|e| ProtocolError::Executor(ExecutorError::Internal(e)))?;
        let mut cs = ChangeSet::new();
        cs.push(RowChange::insert(job_storage_key(job_id), job_row));
        self.raft_node
            .propose_changes(cs)
            .await
            .map_err(|e| ProtocolError::Raft(e.to_string()))?;

        let strict = self.session.sql_mode().is_strict();
        let mdl_owner = self.lock_owner();
        let mdl_wait = self.session.metadata_lock_wait;

        self.ddl_jobs
            .run_rebuild_table_job(RebuildTableParams {
                job,
                old_def,
                new_def,
                old_name,
                moved_triggers,
                requested_auto_inc,
                strict,
                mdl_session: &self.mdl,
                mdl_owner,
                mdl_wait,
                held_exclusive_mdl,
                interrupt: Some(&self.interrupt),
                foreign_key_checks: self.session.foreign_key_checks,
                fks_to_validate,
                order_by: outcome.order_by,
            })
            .await
            .map_err(ddl_job_to_proto)?;

        Ok(())
    }

    async fn execute_show_table_status(&mut self, sql: &str) -> ProtocolResult<()> {
        let rest = sql
            .trim()
            .trim_end_matches(';')
            .get("SHOW TABLE STATUS".len()..)
            .unwrap_or("")
            .trim();
        let rest_upper = rest.to_uppercase();

        let (db_override, after_db) = if let Some(after_kw) = rest_upper
            .strip_prefix("FROM ")
            .or_else(|| rest_upper.strip_prefix("IN "))
        {
            let kw_len = rest.len() - after_kw.len();
            let tail = rest[kw_len..].trim_start();
            let (raw_db, remaining) = if let Some(stripped) = tail.strip_prefix('`') {
                if let Some(end) = stripped.find('`') {
                    (&stripped[..end], stripped[end + 1..].trim_start())
                } else {
                    (tail, "")
                }
            } else {
                match tail.find(char::is_whitespace) {
                    Some(pos) => (&tail[..pos], tail[pos..].trim_start()),
                    None => (tail, ""),
                }
            };
            (Some(raw_db.to_string()), remaining)
        } else {
            (None, rest)
        };

        let like_pattern = {
            let bytes = after_db.as_bytes();
            bytes
                .windows(5)
                .position(|w| w.eq_ignore_ascii_case(b"LIKE "))
                .map(|idx| {
                    after_db[idx + 5..]
                        .trim()
                        .trim_matches('\'')
                        .trim_matches('"')
                        .to_string()
                })
        };

        let db = match db_override {
            Some(d) => {
                if !crate::catalog::info_schema::is_info_schema_db(&d) {
                    if let Err(err) = self.authorize_database_access(&d) {
                        self.send_authz_error(&err).await?;
                        return Ok(());
                    }
                    if !self.catalog.read().database_exists(&d) {
                        self.send_error(
                            codes::ER_BAD_DB_ERROR,
                            states::SYNTAX_ERROR,
                            &format!("Unknown database '{d}'"),
                        )
                        .await?;
                        return Ok(());
                    }
                }
                d
            }
            None => match self.session.database.clone() {
                Some(d) => d,
                None => {
                    self.send_error(1046, "3D000", "No database selected")
                        .await?;
                    return Ok(());
                }
            },
        };

        let (tables_snapshot, views_snapshot) =
            if crate::catalog::info_schema::is_info_schema_db(&db) {
                let mut vts: Vec<String> = crate::catalog::info_schema::InfoSchemaTable::all()
                    .iter()
                    .map(|vt| vt.sql_name().to_string())
                    .collect();
                vts.sort();
                (Vec::new(), vts)
            } else {
                let eff = self.session.effective_privileges(&self.acl_store).clone();
                let catalog = self.catalog.read();
                let mut tables: Vec<(
                    String,
                    crate::catalog::TableDef,
                    crate::catalog::TableStats,
                )> = catalog
                    .list_tables()
                    .into_iter()
                    .filter(|name| name.is_in(&db) && eff.has_any_on_table(&db, &name.table))
                    .filter_map(|name| {
                        let def = catalog.get_table(name)?;
                        let st = catalog.table_stats(def.id);
                        Some((name.table.clone(), def.clone(), st))
                    })
                    .collect();
                tables.sort_by(|a, b| a.0.cmp(&b.0));

                let mut views: Vec<String> = catalog
                    .get_view_names()
                    .into_iter()
                    .filter(|v| v.is_in(&db) && eff.has_any_on_table(&db, &v.table))
                    .map(|v| v.table)
                    .collect();
                views.sort();
                (tables, views)
            };

        let matches_like = |name: &str| {
            like_pattern.as_deref().is_none_or(|pat| {
                crate::executor::datum::like_match(&name.to_lowercase(), &pat.to_lowercase())
            })
        };

        let mut rows = Vec::new();
        for (name, def, stats) in tables_snapshot {
            if !matches_like(&name) {
                continue;
            }
            let auto_inc = if def.columns.iter().any(|c| c.auto_increment) {
                match self.mvcc.peek_auto_increment(def.id).await {
                    Ok(Some(next)) => Datum::Int(next as i64),
                    _ => Datum::Int(1),
                }
            } else {
                Datum::Null
            };
            let engine_name = crate::executor::eval::effective_storage_engine_from_vars(
                &self.session.user_variables(),
            );
            rows.push(crate::executor::row::Row::new(vec![
                Datum::String(name),
                Datum::String(engine_name),
                Datum::Int(10),
                Datum::String("Dynamic".to_string()),
                Datum::Int(stats.row_count as i64),
                Datum::Int(stats.avg_row_length() as i64),
                Datum::Int(stats.data_bytes as i64),
                Datum::Int(0),
                Datum::Int(stats.index_bytes as i64),
                Datum::Int(0),
                auto_inc,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::String(def.default_collation.sql_name().to_string()),
                Datum::Null,
                Datum::String(String::new()),
                Datum::String(def.comment.clone().unwrap_or_default()),
            ]));
        }
        for vname in views_snapshot {
            if !matches_like(&vname) {
                continue;
            }
            rows.push(crate::executor::row::Row::new(vec![
                Datum::String(vname),
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::Null,
                Datum::String("VIEW".to_string()),
            ]));
        }

        let columns = vec![
            crate::planner::logical::OutputColumn {
                id: 0,
                name: "Name".to_string(),
                data_type: crate::catalog::DataType::Varchar(64),
                nullable: false,
                collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 1,
                name: "Engine".to_string(),
                data_type: crate::catalog::DataType::Varchar(64),
                nullable: true,
                collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 2,
                name: "Version".to_string(),
                data_type: crate::catalog::DataType::BigInt,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 3,
                name: "Row_format".to_string(),
                data_type: crate::catalog::DataType::Varchar(10),
                nullable: true,
                collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 4,
                name: "Rows".to_string(),
                data_type: crate::catalog::DataType::BigInt,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 5,
                name: "Avg_row_length".to_string(),
                data_type: crate::catalog::DataType::BigInt,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 6,
                name: "Data_length".to_string(),
                data_type: crate::catalog::DataType::BigInt,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 7,
                name: "Max_data_length".to_string(),
                data_type: crate::catalog::DataType::BigInt,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 8,
                name: "Index_length".to_string(),
                data_type: crate::catalog::DataType::BigInt,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 9,
                name: "Data_free".to_string(),
                data_type: crate::catalog::DataType::BigInt,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 10,
                name: "Auto_increment".to_string(),
                data_type: crate::catalog::DataType::BigInt,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 11,
                name: "Create_time".to_string(),
                data_type: crate::catalog::DataType::Varchar(32),
                nullable: true,
                collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 12,
                name: "Update_time".to_string(),
                data_type: crate::catalog::DataType::Varchar(32),
                nullable: true,
                collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 13,
                name: "Check_time".to_string(),
                data_type: crate::catalog::DataType::Varchar(32),
                nullable: true,
                collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 14,
                name: "Collation".to_string(),
                data_type: crate::catalog::DataType::Varchar(32),
                nullable: true,
                collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 15,
                name: "Checksum".to_string(),
                data_type: crate::catalog::DataType::BigInt,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 16,
                name: "Create_options".to_string(),
                data_type: crate::catalog::DataType::Varchar(255),
                nullable: true,
                collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                type_meta: Default::default(),
            },
            crate::planner::logical::OutputColumn {
                id: 17,
                name: "Comment".to_string(),
                data_type: crate::catalog::DataType::Varchar(255),
                nullable: true,
                collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                type_meta: Default::default(),
            },
        ];
        self.send_collected_result_set(&columns, rows).await
    }

    /// Open an executor and send its rows to the client with per-column table metadata.
    async fn send_result_set_with_tables(
        &mut self,
        columns: &[crate::planner::logical::OutputColumn],
        tables: &[String],
        executor: &mut dyn Executor,
        start: StatementStart,
    ) -> ProtocolResult<()> {
        executor.open().await?;
        self.stream_rows_with_tables(columns, tables, executor, start)
            .await
    }

    /// Send a result set from pre-collected rows (used for UNION)
    async fn send_collected_result_set(
        &mut self,
        columns: &[crate::planner::logical::OutputColumn],
        rows: Vec<crate::executor::row::Row>,
    ) -> ProtocolResult<()> {
        self.begin_rows(columns);
        for row in &rows {
            self.put_row(row);
        }
        let status = self.status();
        self.end_rows(status);
        Ok(())
    }

    /// Try to handle transaction commands (BEGIN, COMMIT, ROLLBACK, SET)
    ///
    /// Returns Some(()) if handled, None if not a transaction command.
    async fn try_handle_transaction_command(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        let sql_trimmed = sql.trim();
        let first_word = sql_trimmed.split_whitespace().next().unwrap_or("");
        if !first_word.eq_ignore_ascii_case("BEGIN")
            && !first_word.eq_ignore_ascii_case("START")
            && !first_word.eq_ignore_ascii_case("COMMIT")
            && !first_word.eq_ignore_ascii_case("ROLLBACK")
            && !first_word.eq_ignore_ascii_case("SAVEPOINT")
            && !first_word.eq_ignore_ascii_case("RELEASE")
            && !first_word.eq_ignore_ascii_case("SET")
            && !first_word.eq_ignore_ascii_case("LOCK")
            && !first_word.eq_ignore_ascii_case("UNLOCK")
        {
            return Ok(None);
        }
        // BEGIN, START TRANSACTION, COMMIT, ROLLBACK, savepoints and
        // SET [scope] TRANSACTION: one grammar for every path.
        if let Some(parsed) = crate::sql::txn_stmt::parse(sql_trimmed) {
            let result = match parsed {
                Ok(stmt) => self.run_txn_stmt(stmt).await,
                Err(e) => Err(QueryError::new(
                    codes::ER_SYNTAX_ERROR,
                    states::SYNTAX_ERROR,
                    e.message(),
                )),
            };
            return self.send_txn_result(result).await.map(Some);
        }
        // SET of autocommit, transaction_isolation, transaction_read_only,
        // completion_type.
        if let Some(set) = crate::sql::txn_stmt::parse_set_variables(sql_trimmed) {
            let result = self.set_variables(set.assignments).await;
            return match (result, set.rest) {
                // The statement's other assignments: a SET of their own.
                (Ok(()), Some(rest)) => Box::pin(self.handle_query(&rest)).await.map(Some),
                (result, _) => self.send_txn_result(result).await.map(Some),
            };
        }
        // SET NAMES <charset> [COLLATE <collation>] / SET NAMES DEFAULT
        if let Some(after_names) = strip_prefix_ci_ws(sql_trimmed, "SET NAMES") {
            let rest = after_names.trim().trim_end_matches(';').trim();
            if rest.eq_ignore_ascii_case("DEFAULT") {
                self.session.collation_connection = crate::collation::CollationId::DEFAULT;
                self.session.character_set_client = crate::collation::CharsetId::Utf8mb4;
                self.session.character_set_results = Some(crate::collation::CharsetId::Utf8mb4);
                self.out
                    .set_result_charset(self.session.character_set_results);
                return self.send_ok().await.map(Some);
            }
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if let Some(&raw_cs) = tokens.first() {
                let cs_name = raw_cs.trim_matches(|c| c == '\'' || c == '"' || c == '`');
                let cs = match crate::collation::CharsetId::from_name(cs_name) {
                    Some(cs) => cs,
                    None => {
                        return self
                            .send_error(
                                1115,
                                "42000",
                                &format!("Unknown character set: '{cs_name}'"),
                            )
                            .await
                            .map(Some);
                    }
                };
                let col = if tokens.len() >= 2 && tokens[1].eq_ignore_ascii_case("COLLATE") {
                    if tokens.len() < 3 {
                        return self
                            .send_error(
                                codes::ER_PARSE_ERROR,
                                states::SYNTAX_ERROR,
                                "You have an error in your SQL syntax near 'COLLATE'",
                            )
                            .await
                            .map(Some);
                    }
                    let col_name = tokens[2].trim_matches(|c| c == '\'' || c == '"' || c == '`');
                    if col_name.eq_ignore_ascii_case("DEFAULT") {
                        cs.default_collation()
                    } else {
                        match crate::collation::CollationId::from_name(col_name) {
                            Some(c) if c.charset() == cs => c,
                            Some(c) => {
                                return self
                                    .send_error(
                                        1253,
                                        "42000",
                                        &format!(
                                            "COLLATION '{}' is not valid for CHARACTER SET '{}'",
                                            c.sql_name(),
                                            cs.sql_name()
                                        ),
                                    )
                                    .await
                                    .map(Some);
                            }
                            None => {
                                return self
                                    .send_error(
                                        1273,
                                        "HY000",
                                        &format!("Unknown collation: '{col_name}'"),
                                    )
                                    .await
                                    .map(Some);
                            }
                        }
                    }
                } else {
                    cs.default_collation()
                };
                self.session.collation_connection = col;
                self.session.character_set_client = cs;
                self.session.character_set_results = Some(cs);
                self.out
                    .set_result_charset(self.session.character_set_results);
                return self.send_ok().await.map(Some);
            }
        }

        // SET CHARACTER SET <cs> / SET CHARSET <cs>
        if let Some(after_cs) = strip_prefix_ci_ws(sql_trimmed, "SET CHARACTER SET")
            .or_else(|| strip_prefix_ci_ws(sql_trimmed, "SET CHARSET"))
        {
            let cs_name = after_cs
                .trim()
                .trim_end_matches(';')
                .trim()
                .trim_matches(|c| c == '\'' || c == '"' || c == '`');
            let cs = if cs_name.eq_ignore_ascii_case("DEFAULT") {
                crate::collation::CharsetId::Utf8mb4
            } else {
                match crate::collation::CharsetId::from_name(cs_name) {
                    Some(cs) => cs,
                    None => {
                        return self
                            .send_error(
                                1115,
                                "42000",
                                &format!("Unknown character set: '{cs_name}'"),
                            )
                            .await
                            .map(Some);
                    }
                }
            };
            let db_col = self
                .session
                .database
                .as_deref()
                .map(|db| self.catalog.read().database_collation(db))
                .unwrap_or(crate::collation::CollationId::DEFAULT);
            self.session.character_set_client = cs;
            self.session.character_set_results = Some(cs);
            self.out
                .set_result_charset(self.session.character_set_results);
            self.session.collation_connection = db_col;
            return self.send_ok().await.map(Some);
        }

        // Not a transaction command
        Ok(None)
    }

    /// Report how a transaction statement went.
    async fn send_txn_result(&mut self, result: Result<(), QueryError>) -> ProtocolResult<()> {
        match result {
            Ok(()) => self.send_ok().await,
            Err(e) => self.send_error(e.code, &e.sqlstate, &e.message).await,
        }
    }

    /// Run a transaction statement (`sql::txn_stmt`), from whichever path
    /// it came: a client's text, a prepared statement, a routine's body.
    /// The caller reports the result.
    pub(crate) async fn run_txn_stmt(
        &mut self,
        stmt: crate::sql::txn_stmt::TxnStmt,
    ) -> Result<(), QueryError> {
        use crate::sql::txn_stmt::TxnStmt;
        match stmt {
            TxnStmt::Start {
                access,
                consistent_snapshot,
            } => {
                self.check_not_in_xa()?;
                self.start_transaction(access).await?;
                // As in MySQL, a transaction started gives up the table
                // locks.
                self.release_table_locks();
                if consistent_snapshot {
                    self.take_consistent_snapshot();
                }
                Ok(())
            }
            TxnStmt::Commit(completion) => {
                self.check_not_in_xa()?;
                self.finish_transaction(false, completion).await
            }
            TxnStmt::Rollback(completion) => {
                self.check_not_in_xa()?;
                self.finish_transaction(true, completion).await
            }
            TxnStmt::Savepoint(name) => self.set_savepoint(name),
            TxnStmt::RollbackToSavepoint(name) => self.rollback_to_savepoint(&name),
            TxnStmt::ReleaseSavepoint(name) => self.release_savepoint(&name),
            TxnStmt::SetTransaction {
                scope,
                characteristics,
            } => self.set_transaction(scope, characteristics),
            TxnStmt::LockTables(specs) => {
                self.check_not_in_xa()?;
                self.lock_tables(specs).await
            }
            TxnStmt::UnlockTables => self.unlock_tables().await,
        }
    }

    /// `SAVEPOINT name`: remember where the open transaction is. As in
    /// MySQL, outside a transaction there is nothing to remember and it
    /// does nothing, and a name set again moves to the end. Over TDS
    /// (`SAVE TRAN`) it needs a transaction (628), and names may repeat:
    /// the latest of a name is the one rolled back to, as in T-SQL.
    fn set_savepoint(&mut self, name: String) -> Result<(), QueryError> {
        self.ensure_transaction().map_err(|e| {
            QueryError::new(
                codes::ER_UNKNOWN_ERROR,
                states::GENERAL_ERROR,
                e.to_string(),
            )
        })?;
        if !self.session.in_transaction() {
            if self.begin_commits_open {
                return Ok(());
            }
            return Err(QueryError::new(
                1305,
                "25000",
                "Cannot issue SAVE TRANSACTION when there is no BEGIN TRANSACTION.",
            ));
        }
        let level = self.trigger_depth;
        if self.begin_commits_open {
            self.session
                .savepoints
                .retain(|s| !(s.level == level && s.is(&name, false)));
        }
        let at = self.session.writes().lock().mark();
        self.session
            .savepoints
            .push(crate::server::session::Savepoint { name, at, level });
        Ok(())
    }

    /// The latest savepoint `name` of the current level (a trigger sees
    /// only its own), or the error for one that is not there: 1305, as
    /// MySQL has it; over TDS, T-SQL's message (6401 there).
    fn find_savepoint(&self, name: &str) -> Result<usize, QueryError> {
        let level = self.trigger_depth;
        self.session
            .savepoints
            .iter()
            .rposition(|s| s.level == level && s.is(name, !self.begin_commits_open))
            .ok_or_else(|| {
                if self.begin_commits_open {
                    QueryError::new(1305, "42000", format!("SAVEPOINT {name} does not exist"))
                } else {
                    QueryError::new(
                        1305,
                        "3B001",
                        format!(
                            "Cannot roll back {name}. No transaction or savepoint of that \
                             name was found."
                        ),
                    )
                }
            })
    }

    /// `ROLLBACK [WORK] TO [SAVEPOINT] name`: undo the changes made since
    /// the savepoint, which stays; the savepoints set after it go. Row
    /// locks, metadata locks and the transaction's snapshot are kept, as
    /// in InnoDB.
    fn rollback_to_savepoint(&mut self, name: &str) -> Result<(), QueryError> {
        let i = self.find_savepoint(name)?;
        let at = self.session.savepoints[i].at;
        self.session.savepoints.truncate(i + 1);
        self.session.writes().lock().truncate(at);
        Ok(())
    }

    /// `RELEASE SAVEPOINT name`: forget the savepoint and those set after
    /// it; the changes stay.
    fn release_savepoint(&mut self, name: &str) -> Result<(), QueryError> {
        let i = self.find_savepoint(name)?;
        self.session.savepoints.truncate(i);
        Ok(())
    }

    /// The characteristics the next transaction gets: the session's, as
    /// `SET TRANSACTION` (no scope) changed them for it, as `access` (from
    /// `START TRANSACTION`) changes them in turn.
    fn next_traits(&self, access: Option<crate::sql::txn_stmt::Access>) -> crate::txn::TxnTraits {
        use crate::sql::txn_stmt::Access;
        let next = self.session.next_transaction;
        crate::txn::TxnTraits {
            isolation: next.isolation.unwrap_or(self.session.isolation_level),
            read_only: match access.or(next.access) {
                Some(Access::ReadOnly) => true,
                Some(Access::ReadWrite) => false,
                None => self.session.transaction_read_only,
            },
        }
    }

    /// Begin a transaction of this session with `traits`: the open one, or
    /// an autocommit statement's.
    fn begin_txn(
        &mut self,
        traits: crate::txn::TxnTraits,
    ) -> crate::txn::TransactionResult<crate::txn::Transaction> {
        let txn = self.txn_manager.begin_for(
            self.connection_id,
            traits.isolation,
            // A secondary's transactions only read, whatever they say.
            traits.read_only || self.read_only(),
        )?;
        self.session.active = traits;
        Ok(txn)
    }

    /// `BEGIN`, `START TRANSACTION [modes]`.
    async fn start_transaction(
        &mut self,
        access: Option<crate::sql::txn_stmt::Access>,
    ) -> Result<(), QueryError> {
        if self.session.in_transaction() {
            // T-SQL transactions nest: a second BEGIN TRAN leaves the first
            // uncommitted and only adds a level, which its COMMIT takes
            // away again. Nothing is committed until the outermost COMMIT;
            // a ROLLBACK at any level undoes everything.
            if !self.begin_commits_open {
                self.nested_begins = self.transaction_depth() + 1;
                return Ok(());
            }
            // In MySQL, starting a transaction ends the one that is open
            // by committing it. Clients rely on it: after a statement fails
            // inside a transaction they simply begin again.
            if let Err(e) = self.commit_open_transaction().await {
                let (code, state, message) = commit_error(&e);
                return Err(QueryError::new(code, state, message));
            }
        }
        let traits = self.next_traits(access);
        self.open_transaction(traits)
    }

    /// `WITH CONSISTENT SNAPSHOT`: the transaction just started takes its
    /// snapshot now rather than at its first read. Only REPEATABLE READ
    /// keeps one, as in InnoDB; at another level the phrase is ignored,
    /// with a warning.
    fn take_consistent_snapshot(&mut self) {
        if self.session.current_txn.is_none() {
            return;
        }
        if self.session.active.isolation == IsolationLevel::RepeatableRead {
            self.txn_view();
        } else {
            self.session.add_warning(
                "Warning",
                138,
                "InnoDB: WITH CONSISTENT SNAPSHOT was ignored because this phrase can only be \
                 used with REPEATABLE READ isolation level."
                    .to_string(),
            );
        }
    }

    /// Open the session's transaction with `traits`.
    fn open_transaction(&mut self, traits: crate::txn::TxnTraits) -> Result<(), QueryError> {
        match self.begin_txn(traits) {
            Ok(txn) => {
                self.session.begin_transaction(txn.txn_id);
                self.nested_begins = 1;
                debug!(
                    connection_id = self.connection_id,
                    txn_id = txn.txn_id,
                    ?traits,
                    "Started transaction"
                );
                Ok(())
            }
            Err(e) => Err(QueryError::new(
                codes::ER_UNKNOWN_ERROR,
                states::GENERAL_ERROR,
                e.to_string(),
            )),
        }
    }

    /// `COMMIT` or `ROLLBACK` (`rollback`), `[AND [NO] CHAIN] [[NO]
    /// RELEASE]`: end the open transaction (if any); `AND CHAIN` opens a
    /// new one with the same characteristics, `RELEASE` closes the
    /// connection after the reply.
    async fn finish_transaction(
        &mut self,
        rollback: bool,
        completion: crate::sql::txn_stmt::Completion,
    ) -> Result<(), QueryError> {
        // The COMMIT of an inner T-SQL level only closes that level.
        if !rollback && !self.begin_commits_open && self.transaction_depth() > 1 {
            self.nested_begins = self.transaction_depth() - 1;
            return Ok(());
        }
        let traits = if self.session.in_transaction() {
            self.session.active
        } else {
            self.next_traits(None)
        };
        if rollback {
            self.roll_back_transaction().await?;
        } else if let Err(e) = self.commit_open_transaction().await {
            let (code, state, message) = commit_error(&e);
            return Err(QueryError::new(code, state, message));
        }
        // The characteristics SET TRANSACTION gave the next transaction
        // are used up by this one's end.
        self.session.next_transaction = Default::default();
        // What the statement does not say, completion_type does.
        use crate::txn::CompletionType;
        let default = self.session.completion_type;
        if completion
            .chain
            .unwrap_or(default == CompletionType::Chain && completion.release != Some(true))
        {
            self.open_transaction(traits)?;
        }
        if completion
            .release
            .unwrap_or(default == CompletionType::Release && completion.chain != Some(true))
        {
            self.close_after_reply = true;
        }
        Ok(())
    }

    /// `SET [GLOBAL | SESSION] TRANSACTION characteristics`.
    fn set_transaction(
        &mut self,
        scope: crate::sql::txn_stmt::TxnScope,
        characteristics: crate::sql::txn_stmt::Characteristics,
    ) -> Result<(), QueryError> {
        use crate::sql::txn_stmt::{Access, TxnScope};
        let read_only = characteristics.access.map(|a| a == Access::ReadOnly);
        match scope {
            TxnScope::Next => {
                if self.session.in_transaction() {
                    return Err(characteristics_locked());
                }
                let next = &mut self.session.next_transaction;
                next.isolation = characteristics.isolation.or(next.isolation);
                next.access = characteristics.access.or(next.access);
            }
            TxnScope::Session => {
                // A session value replaces what SET TRANSACTION gave the
                // next transaction for the same characteristic, as in
                // MySQL (which keeps one value for both).
                let next = &mut self.session.next_transaction;
                if characteristics.isolation.is_some() {
                    next.isolation = None;
                }
                if characteristics.access.is_some() {
                    next.access = None;
                }
                if let Some(level) = characteristics.isolation {
                    self.session.set_isolation_level(level);
                }
                if let Some(read_only) = read_only {
                    self.session.transaction_read_only = read_only;
                }
            }
            TxnScope::Global => {
                self.require_global_admin()?;
                // For sessions that start from now on, as in MySQL.
                self.txn_manager.update_defaults(|d| {
                    if let Some(level) = characteristics.isolation {
                        d.traits.isolation = level;
                    }
                    if let Some(read_only) = read_only {
                        d.traits.read_only = read_only;
                    }
                });
            }
        }
        Ok(())
    }

    /// Handle DDL statements targeting this session's temporary tables.
    /// Temporary tables live only in `self.temp`: altering, indexing,
    /// truncating, or dropping them touches neither the shared catalog, the
    /// metadata lock table, nor the Raft log.
    async fn drop_temp_tables(&mut self, plan: PhysicalPlan) -> TempDrop {
        // A read-only transaction drops no table, not even its own (MySQL
        // 1792).
        if matches!(
            plan,
            PhysicalPlan::DropTable {
                temporary: true,
                ..
            } | PhysicalPlan::DropMultipleTables {
                temporary: true,
                ..
            }
        ) && self.statement_read_only()
        {
            return TempDrop::Error(crate::executor::ExecutorError::mysql(
                1792,
                "25006",
                read_only_transaction_error().message,
            ));
        }
        // `DROP TABLE` of a temporary table is a schema change like any
        // other: refused if the session is read-only.
        let drops_temp = match &plan {
            PhysicalPlan::DropTable {
                name,
                temporary: false,
                ..
            } => self.temp.is_temp_table(name),
            PhysicalPlan::DropMultipleTables {
                names,
                temporary: false,
                ..
            } => names.iter().any(|name| self.temp.is_temp_table(name)),
            _ => false,
        };
        if drops_temp && self.next_traits(None).read_only {
            return TempDrop::Error(crate::executor::ExecutorError::mysql(
                1792,
                "25006",
                read_only_transaction_error().message,
            ));
        }
        match plan {
            PhysicalPlan::DropTable {
                name,
                if_exists,
                temporary,
            } => {
                if temporary {
                    if self.drop_own_temp_table(&name) {
                        TempDrop::Done
                    } else if if_exists {
                        self.session.diagnostics.push_note(
                            1051,
                            format!("Unknown table '{}.{}'", name.database, name.table),
                        );
                        TempDrop::Done
                    } else {
                        TempDrop::Error(crate::executor::ExecutorError::TableNotFound(
                            name.to_string(),
                        ))
                    }
                } else if self.drop_own_temp_table(&name) {
                    TempDrop::Done
                } else {
                    if if_exists && self.catalog.read().get_table(&name).is_none() {
                        self.session.diagnostics.push_note(
                            1051,
                            format!("Unknown table '{}.{}'", name.database, name.table),
                        );
                    }
                    TempDrop::Plan(Box::new(PhysicalPlan::DropTable {
                        name,
                        if_exists,
                        temporary: false,
                    }))
                }
            }
            PhysicalPlan::DropMultipleTables {
                names,
                if_exists,
                temporary,
            } => {
                if temporary {
                    if !if_exists {
                        for name in &names {
                            if !self.temp.is_temp_table(name) {
                                return TempDrop::Error(
                                    crate::executor::ExecutorError::TableNotFound(name.to_string()),
                                );
                            }
                        }
                    }
                    for name in names {
                        if !self.drop_own_temp_table(&name) && if_exists {
                            self.session.diagnostics.push_note(
                                1051,
                                format!("Unknown table '{}.{}'", name.database, name.table),
                            );
                        }
                    }
                    return TempDrop::Done;
                }
                // Partition into session temporary vs shared permanent tables
                // WITHOUT dropping temp tables yet: if permanent targets fail
                // read_only(), system-table, existence, MDL, or Raft checks,
                // session temporary tables remain untouched.
                let mut temp_targets = Vec::new();
                let mut ordinary = Vec::new();
                for name in names {
                    if self.temp.is_temp_table(&name) {
                        temp_targets.push(name);
                    } else {
                        ordinary.push(name);
                    }
                }
                if ordinary.is_empty() {
                    for name in temp_targets {
                        self.drop_own_temp_table(&name);
                    }
                    return TempDrop::Done;
                }
                if !if_exists {
                    let catalog = self.catalog.read();
                    for name in &ordinary {
                        if catalog.get_table(name).is_none() {
                            return TempDrop::Error(crate::executor::ExecutorError::TableNotFound(
                                name.to_string(),
                            ));
                        }
                    }
                } else {
                    let missing: Vec<String> = {
                        let catalog = self.catalog.read();
                        ordinary
                            .iter()
                            .filter(|name| catalog.get_table(name).is_none())
                            .map(|name| format!("Unknown table '{}.{}'", name.database, name.table))
                            .collect()
                    };
                    for msg in missing {
                        self.session.diagnostics.push_note(1051, msg);
                    }
                }
                TempDrop::PlanWithDeferredTemps {
                    plan: Box::new(PhysicalPlan::DropMultipleTables {
                        names: ordinary,
                        if_exists,
                        temporary: false,
                    }),
                    temps: temp_targets,
                }
            }
            PhysicalPlan::AlterTable {
                table,
                ops,
                algorithm,
                lock,
            } => {
                if let Some(old_def) = self.temp.get_table(&table) {
                    if let Err(e) = self.commit_for_temp_schema_change().await {
                        return TempDrop::Error(e);
                    }
                    if ops.iter().any(|op| {
                        matches!(op, crate::planner::logical::AlterTableOp::AddForeignKey(_))
                    }) {
                        return TempDrop::Error(crate::executor::ExecutorError::mysql(
                            1215,
                            "HY000",
                            "Cannot add foreign key constraint",
                        ));
                    }
                    let old_name = table.clone();
                    let needs_rebuild = {
                        let catalog = self.catalog.read();
                        crate::executor::ddl::alter_ops_need_rebuild(
                            &old_def,
                            &ops,
                            algorithm,
                            &catalog,
                            self.session.foreign_key_checks,
                            self.session.sql_mode().is_strict(),
                        ) || crate::executor::ddl::alter_ops_rebuild_secondary_indexes(
                            &old_def,
                            &ops,
                            &catalog,
                            self.session.foreign_key_checks,
                        )
                    };
                    if needs_rebuild {
                        let new_table_id = crate::executor::encoding::local_table_id();
                        let mut new_def = old_def.clone();
                        new_def.id = new_table_id;
                        let outcome = {
                            let catalog = self.catalog.read();
                            match crate::executor::ddl::apply_alter_table_ops_for_rebuild(
                                &mut new_def,
                                &ops,
                                algorithm,
                                lock,
                                &catalog,
                                self.session.foreign_key_checks,
                            ) {
                                Ok(out) => out,
                                Err(e) => return TempDrop::Error(e),
                            }
                        };
                        let requested_auto_inc = outcome.requested_auto_inc;
                        if new_def.name != old_name {
                            if crate::catalog::system_tables::is_system_table(&new_def.name) {
                                return TempDrop::Error(
                                    crate::executor::ExecutorError::NoSystemTableAccess(
                                        new_def.name.to_string(),
                                    ),
                                );
                            }
                            if self.temp.is_temp_table(&new_def.name) {
                                return TempDrop::Error(crate::executor::ExecutorError::mysql(
                                    1050,
                                    "42S01",
                                    format!("Table '{}' already exists", new_def.name),
                                ));
                            }
                        }
                        new_def.is_temporary = true;
                        if let Err(e) = self.catalog.read().validate_table(&new_def) {
                            return TempDrop::Error(crate::executor::ExecutorError::Internal(
                                e.to_string(),
                            ));
                        }
                        let has_auto_inc = new_def.columns.iter().any(|c| c.auto_increment);
                        let same_auto_inc = new_def.columns.iter().any(|nc| {
                            nc.auto_increment
                                && old_def
                                    .get_column_by_id(nc.id)
                                    .is_some_and(|oc| oc.auto_increment)
                        });
                        let prev_auto_inc = if same_auto_inc {
                            self.txn_manager
                                .auto_increment()
                                .peek(self.temp.as_ref(), old_def.id)
                                .await
                                .ok()
                                .flatten()
                        } else {
                            None
                        };
                        let strict = crate::executor::eval::StrictFlags::from_vars(
                            &self.session.user_variables(),
                        )
                        .strict_trans_tables;
                        let compiled_checks = {
                            let catalog = self.catalog.read();
                            match crate::executor::constraints::compile_enforced_checks(
                                &new_def, &catalog,
                            ) {
                                Ok(c) => c,
                                Err(e) => return TempDrop::Error(e),
                            }
                        };
                        let max_auto_inc = match self.temp.rebuild_table(
                            &old_name,
                            &old_def,
                            new_def.clone(),
                            strict,
                            &compiled_checks,
                            &self.session.user_variables(),
                        ) {
                            Ok(m) => m,
                            Err(e) => return TempDrop::Error(e),
                        };
                        self.txn_manager.auto_increment().forget(old_def.id);
                        if has_auto_inc {
                            let mut next_val = max_auto_inc.saturating_add(1).max(1);
                            if let Some(prev) = prev_auto_inc {
                                next_val = next_val.max(prev);
                            }
                            if let Some(req) = requested_auto_inc {
                                next_val = next_val.max(req);
                            }
                            self.txn_manager
                                .auto_increment()
                                .set(new_table_id, next_val);
                        }
                        return TempDrop::Done;
                    }

                    let mut def = old_def.clone();
                    let outcome = {
                        let catalog = self.catalog.read();
                        match crate::executor::ddl::apply_alter_table_ops(
                            &mut def,
                            &ops,
                            algorithm,
                            lock,
                            &catalog,
                            self.session.foreign_key_checks,
                        ) {
                            Ok(out) => out,
                            Err(e) => return TempDrop::Error(e),
                        }
                    };
                    let requested_auto_inc = outcome.requested_auto_inc;
                    if !outcome.checks_to_validate.is_empty() {
                        if let Err(e) =
                            crate::executor::constraints::validate_table_rows_against_checks(
                                &def,
                                &outcome.checks_to_validate,
                                self.temp.as_ref(),
                            )
                            .await
                        {
                            return TempDrop::Error(e);
                        }
                    }
                    if def.name != old_name {
                        if crate::catalog::system_tables::is_system_table(&def.name) {
                            return TempDrop::Error(
                                crate::executor::ExecutorError::NoSystemTableAccess(
                                    def.name.to_string(),
                                ),
                            );
                        }
                        if self.temp.is_temp_table(&def.name) {
                            return TempDrop::Error(crate::executor::ExecutorError::mysql(
                                1050,
                                "42S01",
                                format!("Table '{}' already exists", def.name),
                            ));
                        }
                    }
                    def.is_temporary = true;
                    if let Err(e) = self.catalog.read().validate_table(&def) {
                        return TempDrop::Error(crate::executor::ExecutorError::Internal(
                            e.to_string(),
                        ));
                    }

                    let old_idx_ids: std::collections::HashSet<_> = old_def
                        .indexes
                        .iter()
                        .filter(|i| !i.is_primary())
                        .map(|i| i.id)
                        .collect();
                    let new_idx_ids: std::collections::HashSet<_> = def
                        .indexes
                        .iter()
                        .filter(|i| !i.is_primary())
                        .map(|i| i.id)
                        .collect();
                    let added_ids: Vec<_> = new_idx_ids
                        .iter()
                        .copied()
                        .filter(|id| !old_idx_ids.contains(id))
                        .collect();
                    let dropped_ids: Vec<_> = old_idx_ids
                        .iter()
                        .copied()
                        .filter(|id| !new_idx_ids.contains(id))
                        .collect();

                    if !added_ids.is_empty() {
                        if let Err(e) = self.temp.backfill_indexes(&def, &added_ids) {
                            return TempDrop::Error(e);
                        }
                    }
                    if let Some(req) = requested_auto_inc {
                        match crate::executor::ddl::compute_effective_auto_increment(
                            &def,
                            req,
                            self.temp.as_ref(),
                        )
                        .await
                        {
                            Ok(Some(effective)) => {
                                self.txn_manager.auto_increment().set(def.id, effective);
                            }
                            Ok(None) => {}
                            Err(e) => return TempDrop::Error(e),
                        }
                    }
                    let table_id = def.id;
                    if let Err(e) = self.temp.replace_table(&old_name, def) {
                        return TempDrop::Error(e);
                    }
                    for dropped_id in dropped_ids {
                        self.temp.drop_index_keys(table_id, dropped_id);
                    }
                    TempDrop::Done
                } else {
                    TempDrop::Plan(Box::new(PhysicalPlan::AlterTable {
                        table,
                        ops,
                        algorithm,
                        lock,
                    }))
                }
            }
            PhysicalPlan::CreateIndex {
                table,
                spec,
                algorithm,
                lock,
            } => {
                if let Some(mut def) = self.temp.get_table(&table) {
                    if let Err(e) = self.commit_for_temp_schema_change().await {
                        return TempDrop::Error(e);
                    }
                    if let Err(e) = crate::executor::ddl::validate_algorithm_lock(
                        algorithm, lock, false, true, true,
                    ) {
                        return TempDrop::Error(e);
                    }
                    if def.indexes.len() >= 64 {
                        return TempDrop::Error(crate::executor::ExecutorError::mysql(
                            1069,
                            "42000",
                            "Too many keys specified; max 64 keys allowed",
                        ));
                    }
                    if let Err(e) = crate::sql::resolver::validate_index_spec_against_columns(
                        &def.columns,
                        &spec,
                    ) {
                        let err = match e {
                            crate::sql::SqlError::Mysql {
                                code,
                                state,
                                message,
                            } => crate::executor::ExecutorError::mysql(code, state, message),
                            other => crate::executor::ExecutorError::Internal(other.to_string()),
                        };
                        return TempDrop::Error(err);
                    }
                    let prev_ids: std::collections::HashSet<_> =
                        def.indexes.iter().map(|i| i.id).collect();
                    if let Err(e) = def.apply_index_spec(&spec) {
                        let err = match e {
                            crate::catalog::CatalogError::IndexExists(n) => {
                                crate::executor::ExecutorError::DuplicateKeyName(n)
                            }
                            crate::catalog::CatalogError::ColumnNotFound(t, c) => {
                                crate::executor::ExecutorError::ColumnNotFound {
                                    table: t,
                                    column: c,
                                }
                            }
                            other => crate::executor::ExecutorError::Internal(other.to_string()),
                        };
                        return TempDrop::Error(err);
                    }
                    let new_ids: Vec<_> = def
                        .indexes
                        .iter()
                        .map(|i| i.id)
                        .filter(|id| !prev_ids.contains(id))
                        .collect();
                    if let Err(e) = self.temp.backfill_indexes(&def, &new_ids) {
                        return TempDrop::Error(e);
                    }
                    if let Err(e) = self.temp.replace_table(&table, def) {
                        return TempDrop::Error(e);
                    }
                    TempDrop::Done
                } else {
                    TempDrop::Plan(Box::new(PhysicalPlan::CreateIndex {
                        table,
                        spec,
                        algorithm,
                        lock,
                    }))
                }
            }
            PhysicalPlan::DropIndex {
                name,
                table,
                algorithm,
                lock,
            } => {
                let target_temp = match &table {
                    Some(t) if self.temp.is_temp_table(t) => Some(t.clone()),
                    Some(_) => None,
                    None => self.temp.find_index_by_name(&name).map(|(t, _)| t),
                };
                if let Some(target) = target_temp {
                    if let Err(e) = self.commit_for_temp_schema_change().await {
                        return TempDrop::Error(e);
                    }
                    if let Err(e) = crate::executor::ddl::validate_algorithm_lock(
                        algorithm, lock, false, true, true,
                    ) {
                        return TempDrop::Error(e);
                    }
                    if let Some(mut def) = self.temp.get_table(&target) {
                        let dropped = match def.drop_index(&name) {
                            Ok(idx) => idx,
                            Err(_) => {
                                return TempDrop::Error(
                                    crate::executor::ExecutorError::CantDropKey(name),
                                );
                            }
                        };
                        let table_id = def.id;
                        if let Err(e) = self.temp.replace_table(&target, def) {
                            return TempDrop::Error(e);
                        }
                        self.temp.drop_index_keys(table_id, dropped.id);
                        return TempDrop::Done;
                    }
                }
                TempDrop::Plan(Box::new(PhysicalPlan::DropIndex {
                    name,
                    table,
                    algorithm,
                    lock,
                }))
            }
            PhysicalPlan::TruncateTable { table } if self.temp.is_temp_table(&table) => {
                if let Err(e) = self.commit_for_temp_schema_change().await {
                    return TempDrop::Error(e);
                }
                self.truncate_own_temp_table(&table);
                TempDrop::Done
            }
            other => TempDrop::Plan(Box::new(other)),
        }
    }

    /// Drop one of this session's temporary tables: its rows, its definition in
    /// `self.temp`, and any changes to it that an open transaction has not
    /// committed yet (`DROP TEMPORARY TABLE` does not commit, in MySQL as
    /// here). False if the table is not one.
    fn drop_own_temp_table(&mut self, name: &TableName) -> bool {
        let Some((start, end)) = self.temp.key_range(name) else {
            return false;
        };
        self.session.forget_writes_in(&start, &end);
        if let Some(id) = self.temp.remove_table(name) {
            // Its AUTO_INCREMENT counter was only ever in memory.
            self.txn_manager.auto_increment().forget(id);
            true
        } else {
            false
        }
    }

    /// Truncate one of this session's temporary tables (the open
    /// transaction committed first): clear its rows and its in-memory
    /// AUTO_INCREMENT counter. False if the table is not one.
    fn truncate_own_temp_table(&mut self, name: &TableName) -> bool {
        if let Some(id) = self.temp.truncate_table(name) {
            self.txn_manager.auto_increment().forget(id);
            true
        } else {
            false
        }
    }

    /// The name the catalog knows a table by, for a name as a statement
    /// wrote it: with the session's current database for a name written
    /// without one. With no database selected that is an error, as in
    /// MySQL (1046).
    fn table_name(&self, written: &str) -> ProtocolResult<TableName> {
        self.table_name_parts(&name_parts(written))
    }

    /// The database and name of a routine or trigger, for its name as a
    /// statement wrote it. Routine names do not distinguish case; a
    /// trigger's does.
    fn routine_name(&self, written: &str) -> ProtocolResult<(String, String)> {
        let name = self.table_name(written)?;
        Ok((name.database, name.table.to_lowercase()))
    }

    fn table_name_parts(&self, parts: &[String]) -> ProtocolResult<TableName> {
        // As the resolver names a table, with its errors.
        crate::sql::Resolver::new(&self.catalog.read())
            .for_session(None, self.session.database.clone())
            .canonical_parts(parts)
            .map_err(ProtocolError::Sql)
    }

    async fn send_no_such_table(&mut self, table: &TableName) -> ProtocolResult<()> {
        self.send_error(
            codes::ER_NO_SUCH_TABLE,
            states::NO_SUCH_TABLE,
            &format!("Table '{table}' doesn't exist"),
        )
        .await
    }

    /// Commit a transaction's row changes.
    ///
    /// Changes to ordinary tables go through Raft. Changes to this session's
    /// temporary tables are applied here, in memory, once the rest has
    /// committed; they are checked first so that a duplicate key in a
    /// temporary table fails the commit before anything is proposed.
    async fn commit_changes(
        &mut self,
        txn_id: u64,
        changes: Vec<RowChange>,
        ignore_duplicates: bool,
    ) -> Result<(), String> {
        // Nothing is committed for a transaction that has been rolled back
        // behind the session's back (its node stopped being the primary
        // while the statement ran): the locks that made its changes safe
        // are gone. This holds for a single statement's own transaction as
        // for an explicit one.
        if txn_id != 0 && !self.txn_manager.is_active(txn_id) {
            self.txn_manager.locks().release_all(txn_id);
            return Err(ROLLED_BACK_BY_FAILOVER.to_string());
        }
        let (temporary, shared) = self.temp.split(changes);
        self.temp
            .check(&temporary, ignore_duplicates)
            .map_err(|e| format!("Raft error: {e}"))?;
        // The tables the shared changes belong to go with them, each with
        // the version of its definition: the changes were made against
        // those (the statement holds the tables shared), and are applied
        // only if that is still what the tables are.
        let tables = {
            let catalog = self.catalog.read();
            let mut tables: Vec<(crate::executor::encoding::TableId, u64)> = Vec::new();
            for change in &shared {
                let Some(id) = change.table() else { continue };
                if tables.last().is_some_and(|(last, _)| *last == id)
                    || tables.iter().any(|(seen, _)| *seen == id)
                {
                    continue;
                }
                match catalog.table_by_id(id) {
                    // The system's own tables have no versions: their
                    // definitions are the server's.
                    Some(def) if crate::catalog::system_tables::is_system_table_id(def.id) => {}
                    Some(def) => tables.push((id, def.version)),
                    // Not a table this node knows (any more): no version
                    // of it is the right one.
                    None => tables.push((id, u64::MAX)),
                }
            }
            tables
        };
        if !shared.is_empty() {
            let changeset =
                ChangeSet::new_with_changes_ignore(shared, ignore_duplicates).for_tables(tables);
            self.raft_node
                .propose_changes(changeset)
                .await
                .map_err(|e| e.to_string())?;
        }
        self.temp.apply(temporary, ignore_duplicates);
        Ok(())
    }

    /// `ALTER CLUSTER REMOVE NODE id`: take a node out of the cluster.
    /// `ALTER CLUSTER SET PRIMARY id`: hand the primary role to a node.
    async fn try_handle_alter_cluster(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        let statement = sql.trim().trim_end_matches(';').trim();
        let mut raw_words = statement.split_whitespace();
        let (Some(w0), Some(w1)) = (raw_words.next(), raw_words.next()) else {
            return Ok(None);
        };
        if !w0.eq_ignore_ascii_case("ALTER") || !w1.eq_ignore_ascii_case("CLUSTER") {
            return Ok(None);
        }
        let upper = statement.to_uppercase();
        let mut words = upper.split_whitespace();
        let _ = (words.next(), words.next());
        /// What an `ALTER CLUSTER` statement asks for.
        enum Change {
            Remove(u64),
            SetPrimary(u64),
        }
        let change = match (words.next(), words.next(), words.next(), words.next()) {
            (Some("REMOVE"), Some("NODE"), Some(id), None) => id.parse().ok().map(Change::Remove),
            (Some("SET"), Some("PRIMARY"), Some(id), None) => {
                id.parse().ok().map(Change::SetPrimary)
            }
            _ => None,
        };
        let Some(change) = change else {
            return self
                .send_error(
                    codes::ER_PARSE_ERROR,
                    states::SYNTAX_ERROR,
                    "Expected: ALTER CLUSTER REMOVE NODE <node id>, \
                     or ALTER CLUSTER SET PRIMARY <node id>",
                )
                .await
                .map(Some);
        };
        // Who is in the cluster, and who leads it, is the administrator's
        // to decide.
        if let Err(e) =
            self.authorize_requirements(&[RequiredPrivilege::global(Privilege::Super).into()])
        {
            return self.send_authz_error(&e).await.map(Some);
        }
        let result = match change {
            Change::Remove(id) => self.raft_node.remove_member(id).await,
            Change::SetPrimary(id) => self.raft_node.transfer_primary(id).await,
        };
        match result {
            Ok(()) => self.send_ok().await.map(Some),
            Err(e) => self
                .send_error(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    &e.to_string(),
                )
                .await
                .map(Some),
        }
    }

    /// Whether this session may only read: it is on a node that is not the
    /// primary of its cluster.
    fn read_only(&self) -> bool {
        self.session.is_read_only || !self.txn_manager.is_leader()
    }

    /// The view a statement's plain reads go through: a snapshot of
    /// storage (the session's temporary rows over it) taken now, held until
    /// the statement and anything streaming its rows are done. Locking
    /// reads and the rows DML changes are read as they are now instead.
    fn statement_view(&self) -> crate::txn::ReadView {
        crate::txn::ReadView::at(self.mvcc.inner().snapshot())
    }

    /// Whether the open transaction's plain reads all go through one
    /// snapshot: under REPEATABLE READ, and under SERIALIZABLE on a
    /// secondary, which takes no locks (`serializable_lock`).
    fn keeps_snapshot(&self) -> bool {
        match self.session.active.isolation {
            IsolationLevel::RepeatableRead => true,
            IsolationLevel::Serializable => self.read_only(),
            _ => false,
        }
    }

    /// The lock a plain read takes in a SERIALIZABLE transaction: InnoDB
    /// reads it `FOR SHARE`, every table it reads (subqueries and views
    /// included), gaps too. An autocommit read outside a transaction
    /// locks nothing, nor does a secondary, which takes no locks at all:
    /// its transaction reads one snapshot instead (`keeps_snapshot`).
    fn serializable_default_lock(&self) -> Option<crate::executor::context::ScanLock> {
        (self.session.current_txn.is_some()
            && self.session.active.isolation == IsolationLevel::Serializable
            && !self.read_only())
        .then_some(crate::executor::context::ScanLock::SHARED_WAIT)
    }

    /// The open transaction's snapshot, taken now if it has none yet.
    fn txn_view(&mut self) -> crate::server::session::TxnView {
        if let Some(view) = &self.session.txn_view {
            return view.clone();
        }
        // Read before the snapshot is taken: a schema change the snapshot
        // misses moves the catalog past it, sooner or later.
        let catalog_version = self
            .catalog_version
            .load(std::sync::atomic::Ordering::Acquire);
        let view = crate::server::session::TxnView {
            view: self.statement_view(),
            catalog_version,
        };
        self.session.txn_view = Some(view.clone());
        view
    }

    /// Make `context`, a plain read of `plan_use`'s tables whose metadata
    /// locks are held, read as its isolation level has it:
    ///
    /// - REPEATABLE READ, in a transaction: through the transaction's
    ///   snapshot, which this read takes if it is the transaction's first
    ///   of a table (as InnoDB's first consistent read does).
    /// - READ UNCOMMITTED: the latest committed rows, with every other
    ///   session's uncommitted changes over them, and its own over those.
    /// - Otherwise `context` keeps the statement's own snapshot.
    ///
    /// A table whose definition has changed since the snapshot - altered,
    /// truncated, indexed, created - cannot be read through it: 1412, as
    /// InnoDB refuses an index newer than the read view. Every such change
    /// stores the next version of the table's record, so the record the
    /// snapshot holds tells.
    async fn consistent_read(
        &mut self,
        context: &mut TransactionContext,
        plan_use: &PlanUse,
    ) -> ProtocolResult<()> {
        if plan_use.used.is_empty() && !plan_use.uses_temp {
            return Ok(());
        }
        // The statement's level: its transaction's, or, for a plain read
        // outside one, the one the next transaction would have. A statement
        // nested in another's implicit transaction reads as it is given.
        let in_transaction = context.txn_id != 0;
        let level = if !in_transaction {
            self.next_traits(None).isolation
        } else if self.session.current_txn == Some(context.txn_id) {
            self.session.active.isolation
        } else {
            return Ok(());
        };
        // A secondary's LOCK TABLES ... READ: the snapshot taken then,
        // whatever the level.
        let pinned = if let Some(pinned) = self.locked_tables_view() {
            pinned
        } else {
            if level == IsolationLevel::ReadUncommitted {
                context
                    .reading_uncommitted(self.connections.uncommitted_except(self.connection_id));
                return Ok(());
            }
            if !in_transaction || !self.keeps_snapshot() {
                return Ok(());
            }
            self.txn_view()
        };
        let now = self
            .catalog_version
            .load(std::sync::atomic::Ordering::Acquire);
        if now != pinned.catalog_version {
            let reader = pinned.view.reader(self.mvcc.inner().as_ref());
            for (name, stamp) in plan_use.used.iter() {
                let crate::catalog::ObjectStamp::Table { id, version } = stamp else {
                    continue;
                };
                if self.temp.is_temp_table(name) {
                    continue;
                }
                let key = crate::catalog::store::table_key(name);
                let then = reader
                    .get(&key)
                    .await
                    .map_err(crate::executor::ExecutorError::from)?;
                // Unchanged, or changed in its metadata only.
                let unchanged = then
                    .as_deref()
                    .and_then(crate::catalog::store::decode_table)
                    .is_some_and(|record| {
                        (record.def.id == *id && record.def.version == *version)
                            || self
                                .catalog
                                .read()
                                .get_table(name)
                                .is_some_and(|now| record.def.stores_rows_as(now))
                    });
                if unchanged {
                    continue;
                }
                // A table with no record of its own (a system table) has no
                // definition to have changed.
                if then.is_none()
                    && self
                        .mvcc
                        .inner()
                        .get(&key)
                        .await
                        .map_err(crate::executor::ExecutorError::from)?
                        .is_none()
                {
                    continue;
                }
                return Err(ProtocolError::Sql(
                    crate::sql::SqlError::TableDefinitionChanged,
                ));
            }
        }
        context.read_view = pinned.view;
        Ok(())
    }

    /// Start a statement that is not a schema change, wherever it comes
    /// from (a client, a procedure or trigger body, a side of a UNION,
    /// LOAD DATA): find the transaction it runs in and build the context
    /// its executors read and write through. Returns the context, and the
    /// ID of the implicit transaction opened for this statement alone, if
    /// one was: the caller commits it with `end_implicit_txn` when the
    /// statement is done; a failure leaves it to `abandon_statement`.
    ///
    /// - With autocommit off, a statement that finds no transaction open
    ///   starts one.
    /// - In an open transaction the statement runs in it: it sees the
    ///   transaction's own changes and takes its locks for it.
    /// - Otherwise a statement that `writes`, or reads with `read_lock`,
    ///   runs in an implicit transaction of its own, so that it takes
    ///   locks like any other transaction; a plain read takes none.
    fn begin_statement(
        &mut self,
        writes: bool,
        locking_read: bool,
    ) -> ProtocolResult<(TransactionContext, Option<u64>)> {
        self.ensure_transaction()?;
        let writes_to = self.session.writes().clone();
        let default_read = if writes {
            None
        } else {
            self.serializable_default_lock()
        };
        // The open transaction, or the implicit one of the statement this
        // one is nested in.
        if let Some(txn_id) = self.session.current_txn.or(self.implicit_txn) {
            let read_view = self.statement_view();
            let context = TransactionContext::in_write_set(txn_id, read_view, writes_to)
                .with_locks(self.lock_handle(default_read));
            return Ok((context, None));
        }
        if writes || locking_read || default_read.is_some() {
            let traits = self.next_traits(None);
            let txn = self.begin_txn(traits)?;
            self.implicit_txn = Some(txn.txn_id);
            let read_view = self.statement_view();
            let context = TransactionContext::in_write_set(txn.txn_id, read_view, writes_to)
                .with_locks(self.lock_handle(default_read));
            return Ok((context, Some(txn.txn_id)));
        }
        let read_view = self.statement_view();
        Ok((
            TransactionContext::in_write_set(0, read_view, writes_to),
            None,
        ))
    }

    /// Commit the implicit transaction `begin_statement` opened for a
    /// statement that has finished, with the changes it and the statements
    /// nested in it made (in one proposal), unless something has ended it
    /// already. On failure the transaction is left for `abandon_statement`.
    async fn end_implicit_txn(
        &mut self,
        txn_id: u64,
        ignore_duplicates: bool,
    ) -> ProtocolResult<()> {
        if self.implicit_txn != Some(txn_id) {
            return Ok(());
        }
        let changes = self.session.take_pending_changes();
        if !changes.is_empty() {
            self.commit_changes(txn_id, changes, ignore_duplicates)
                .await
                .map_err(ProtocolError::Raft)?;
        }
        self.txn_manager.commit(txn_id).await?;
        self.implicit_txn = None;
        Ok(())
    }

    /// The row locking a statement of this session does; `default_read` is the
    /// session-wide implicit lock for `SERIALIZABLE` plain reads.
    fn lock_handle(
        &self,
        default_read: Option<crate::executor::context::ScanLock>,
    ) -> crate::executor::context::LockHandle {
        crate::executor::context::LockHandle {
            manager: self.txn_manager.locks().clone(),
            timeout: self.session.lock_wait_timeout,
            // READ COMMITTED locks rows only; REPEATABLE READ also locks the
            // ranges it has read against inserts.
            gap_locks: !matches!(
                self.session.active.isolation,
                IsolationLevel::ReadCommitted | IsolationLevel::ReadUncommitted
            ),
            default_read,
            shared_tables: Vec::new(),
        }
    }

    /// Who the session's metadata locks are held for when no transaction
    /// is: the session itself. (Out of the way of transaction IDs, which
    /// count up from one.)
    fn lock_owner(&self) -> u64 {
        crate::txn::owner::statement(self.connection_id)
    }

    /// Lock, shared, each table and view a statement uses, for `owner`: a
    /// schema change then waits until the owner has finished with them. A
    /// statement that finds a schema change holding or waiting for one of
    /// them waits its turn. A locking read takes them as a writer does.
    async fn lock_used(
        &mut self,
        owner: u64,
        plan_use: &PlanUse,
        write_targets: &[TableName],
        how: TableUse,
    ) -> ProtocolResult<()> {
        if self.session.current_txn.is_none() && (!plan_use.used.is_empty() || plan_use.uses_temp) {
            self.ran_as_transaction = true;
        }
        if plan_use.used.is_empty() {
            return Ok(());
        }
        let wait = self.session.metadata_lock_wait;
        // Collect all tables to lock, including transitively referenced FK
        // parent/child tables for DML writes, in deterministic sorted order
        // (BTreeMap) to guarantee deadlock-free MDL acquisition per LOCKING.md.
        let mut to_lock: std::collections::BTreeMap<TableName, crate::txn::MdlMode> =
            std::collections::BTreeMap::new();
        let upgrade = |map: &mut std::collections::BTreeMap<TableName, crate::txn::MdlMode>,
                       name: TableName,
                       mode: crate::txn::MdlMode| {
            map.entry(name)
                .and_modify(|cur| {
                    let rank = |m: crate::txn::MdlMode| match m {
                        crate::txn::MdlMode::Metadata => 0,
                        crate::txn::MdlMode::Shared => 1,
                        crate::txn::MdlMode::SharedWrite => 2,
                        _ => 3,
                    };
                    if rank(mode) > rank(*cur) {
                        *cur = mode;
                    }
                })
                .or_insert(mode);
        };
        for (name, _) in plan_use.used.iter() {
            let mode = match &how {
                TableUse::Definition => crate::txn::MdlMode::Metadata,
                TableUse::LockingRead(locked) if locked.contains(name) => {
                    crate::txn::MdlMode::SharedWrite
                }
                _ if write_targets.contains(name) => crate::txn::MdlMode::SharedWrite,
                _ => crate::txn::MdlMode::Shared,
            };
            upgrade(&mut to_lock, name.clone(), mode);
        }
        if how != TableUse::Definition
            && !write_targets.is_empty()
            && self.session.foreign_key_checks
        {
            let catalog = self.catalog.read();
            let mut queue: std::collections::VecDeque<(TableName, bool)> = write_targets
                .iter()
                .filter(|t| !self.temp.is_temp_table(t))
                .map(|t| (t.clone(), true))
                .collect();
            let mut seen: std::collections::HashMap<TableName, bool> =
                std::collections::HashMap::new();
            while let Some((cur_name, is_write)) = queue.pop_front() {
                if seen.get(&cur_name).is_some_and(|&w| w >= is_write) {
                    continue;
                }
                seen.insert(cur_name.clone(), is_write);
                let Some(cur_def) = catalog.get_table(&cur_name) else {
                    continue;
                };
                if is_write {
                    // Child -> parent (Shared MDL for parent existence/S-lock check)
                    for fk in &cur_def.foreign_keys {
                        if let crate::catalog::ForeignKeyTarget::Bound { table_id, .. } = &fk.target
                        {
                            if let Some(parent) = catalog.table_by_id(*table_id) {
                                if parent.name != cur_name {
                                    upgrade(
                                        &mut to_lock,
                                        parent.name.clone(),
                                        crate::txn::MdlMode::Shared,
                                    );
                                    queue.push_back((parent.name.clone(), false));
                                }
                            }
                        }
                    }
                    // Parent -> children (SharedWrite if CASCADE/SET NULL, else Shared)
                    for child in catalog.referencing_tables(cur_def.id) {
                        if child.id == cur_def.id {
                            continue;
                        }
                        let cascades = child.foreign_keys.iter().any(|fk| {
                            matches!(
                                fk.target,
                                crate::catalog::ForeignKeyTarget::Bound { table_id, .. }
                                    if table_id == cur_def.id
                            ) && (fk.on_delete.modifies_child() || fk.on_update.modifies_child())
                        });
                        upgrade(
                            &mut to_lock,
                            child.name.clone(),
                            if cascades {
                                crate::txn::MdlMode::SharedWrite
                            } else {
                                crate::txn::MdlMode::Shared
                            },
                        );
                        queue.push_back((child.name.clone(), cascades));
                    }
                }
            }
        }
        let needs_global_write = to_lock
            .iter()
            .any(|(_, mode)| *mode == crate::txn::MdlMode::SharedWrite);
        if needs_global_write {
            if self.session.global_read_lock {
                let e = lock_tables::global_read_lock_conflict();
                return Err(ProtocolError::Executor(
                    crate::executor::ExecutorError::mysql(e.code, e.sqlstate, e.message),
                ));
            }
            self.mdl
                .lock_shared_write(
                    self.lock_owner(),
                    &crate::txn::global_read_lock_name(),
                    wait,
                )
                .await
                .map_err(metadata_lock_error)?;
        }
        for (name, mode) in to_lock {
            let res = match mode {
                crate::txn::MdlMode::Metadata => self.mdl.lock_metadata(owner, &name, wait).await,
                crate::txn::MdlMode::SharedWrite => {
                    self.mdl.lock_shared_write(owner, &name, wait).await
                }
                _ => self.mdl.lock_shared(owner, &name, wait).await,
            };
            res.map_err(metadata_lock_error)?;
        }
        Ok(())
    }

    /// As `lock_used`, for a statement run outside the planned path (a
    /// statement of a routine's body, the sides of a UNION): for the open
    /// transaction, or for the session. An error if the catalog changed
    /// between the planning and the locking; the statement can be run
    /// again.
    async fn lock_used_now(
        &mut self,
        _auth: &crate::sql::Authorized,
        plan_use: &PlanUse,
        write_targets: &[TableName],
        how: TableUse,
    ) -> ProtocolResult<()> {
        let owner = self
            .session
            .current_txn
            .unwrap_or_else(|| self.lock_owner());
        self.lock_used(owner, plan_use, write_targets, how).await?;
        if self.is_stale(plan_use) {
            return Err(ProtocolError::Sql(
                crate::sql::SqlError::TableDefinitionChanged,
            ));
        }
        Ok(())
    }

    /// Whether any table or view a plan uses is no longer as it was when
    /// the plan was made.
    fn is_stale(&self, plan_use: &PlanUse) -> bool {
        if plan_use.used.is_empty() {
            return false;
        }
        // Nothing in the catalog has changed since the plan was made:
        // the usual case, seen without taking the catalog.
        let version = self
            .catalog_version
            .load(std::sync::atomic::Ordering::Acquire);
        if version == plan_use.planned_at {
            return false;
        }
        let catalog = self.catalog.read();
        plan_use
            .used
            .iter()
            .any(|(name, stamp)| catalog.object_stamp(name) != *stamp)
    }

    /// The names a schema change locks, and how: the tables it creates,
    /// changes or drops exclusively, and their databases shared, so that
    /// a database is not dropped under it. Dropping or creating a
    /// database takes the database itself, and dropping one every table
    /// in it.
    fn schema_change_names(&self, plan: &PhysicalPlan) -> Vec<(TableName, crate::txn::MdlMode)> {
        use crate::txn::MdlMode::{Exclusive, Shared};
        let mut names = Vec::new();
        let table = |names: &mut Vec<(TableName, crate::txn::MdlMode)>, name: &TableName| {
            // A temporary table is its session's own: nobody else can be
            // using it.
            if !self.temp.is_temp_table(name) {
                names.push((database_lock(&name.database), Shared));
                names.push((name.clone(), Exclusive));
            }
        };
        match plan {
            PhysicalPlan::CreateTable {
                name, foreign_keys, ..
            }
            | PhysicalPlan::CreateTableAs {
                name, foreign_keys, ..
            } => {
                table(&mut names, name);
                let catalog = self.catalog.read();
                for fk in foreign_keys {
                    if fk.ref_table != *name && !self.temp.is_temp_table(&fk.ref_table) {
                        names.push((database_lock(&fk.ref_table.database), Shared));
                        names.push((fk.ref_table.clone(), Shared));
                    }
                }
                // If existing orphan child tables reference this newly created table,
                // lock them Exclusive so re-binding is atomic against concurrent DML.
                for child in catalog.unbound_referencing_tables(name) {
                    if child.name != *name {
                        names.push((database_lock(&child.name.database), Shared));
                        names.push((child.name.clone(), Exclusive));
                    }
                }
            }
            PhysicalPlan::DropTable { name, .. } | PhysicalPlan::TruncateTable { table: name } => {
                table(&mut names, name);
                let catalog = self.catalog.read();
                if let Some(def) = catalog.get_table(name) {
                    for child in catalog.referencing_tables(def.id) {
                        if child.name != *name {
                            names.push((database_lock(&child.name.database), Shared));
                            names.push((child.name.clone(), Exclusive));
                        }
                    }
                }
            }
            PhysicalPlan::AlterTable {
                table: name,
                ops,
                algorithm,
                lock,
            } => {
                let renames = ops.iter().any(|op| {
                    matches!(
                        op,
                        crate::planner::logical::AlterTableOp::RenameTable { .. }
                    )
                });
                let use_shared_rebuild = !self.temp.is_temp_table(name)
                    && *lock != crate::planner::logical::AlterLock::Exclusive
                    && !renames
                    && {
                        let catalog = self.catalog.read();
                        catalog.get_table(name).is_some_and(|def| {
                            crate::executor::ddl::alter_ops_need_rebuild(
                                def,
                                ops,
                                *algorithm,
                                &catalog,
                                self.session.foreign_key_checks,
                                self.session.sql_mode().is_strict(),
                            )
                        })
                    };
                if use_shared_rebuild {
                    names.push((database_lock(&name.database), Shared));
                    names.push((name.clone(), crate::txn::MdlMode::SharedNoWrite));
                } else {
                    table(&mut names, name);
                }
                let catalog = self.catalog.read();
                if let Some(def) = catalog.get_table(name) {
                    for child in catalog.referencing_tables(def.id) {
                        if child.name != *name {
                            names.push((database_lock(&child.name.database), Shared));
                            names.push((child.name.clone(), Exclusive));
                        }
                    }
                }
                for op in ops {
                    if let crate::planner::logical::AlterTableOp::RenameTable { new_name } = op {
                        table(&mut names, new_name);
                        for orphan in catalog.unbound_referencing_tables(new_name) {
                            if orphan.name != *name && orphan.name != *new_name {
                                names.push((database_lock(&orphan.name.database), Shared));
                                names.push((orphan.name.clone(), Exclusive));
                            }
                        }
                    }
                    if let crate::planner::logical::AlterTableOp::AddForeignKey(fk) = op {
                        if fk.ref_table != *name && !self.temp.is_temp_table(&fk.ref_table) {
                            names.push((database_lock(&fk.ref_table.database), Shared));
                            names.push((fk.ref_table.clone(), Shared));
                        }
                    }
                }
            }
            PhysicalPlan::RenameTable { pairs } => {
                // RENAME TABLE always targets permanent tables/views (never
                // session temporary tables), so lock every source and target
                // name exclusively (plus any unbound orphan FK children of target
                // names) and their databases shared.
                let catalog = self.catalog.read();
                for (old_name, new_name) in pairs {
                    names.push((database_lock(&old_name.database), Shared));
                    names.push((old_name.clone(), Exclusive));
                    names.push((database_lock(&new_name.database), Shared));
                    names.push((new_name.clone(), Exclusive));
                    for orphan in catalog.unbound_referencing_tables(new_name) {
                        names.push((database_lock(&orphan.name.database), Shared));
                        names.push((orphan.name.clone(), Exclusive));
                    }
                }
            }
            PhysicalPlan::DropMultipleTables { names: tables, .. } => {
                let catalog = self.catalog.read();
                for name in tables {
                    table(&mut names, name);
                    if let Some(def) = catalog.get_table(name) {
                        for child in catalog.referencing_tables(def.id) {
                            if !tables.contains(&child.name) {
                                names.push((database_lock(&child.name.database), Shared));
                                names.push((child.name.clone(), Exclusive));
                            }
                        }
                    }
                }
            }
            PhysicalPlan::CreateIndex { table: on, .. } => table(&mut names, on),
            PhysicalPlan::DropIndex {
                name,
                table: target,
                ..
            } => {
                if let Some(on) = target {
                    table(&mut names, on);
                } else {
                    let on = self
                        .catalog
                        .read()
                        .find_index_by_name(name)
                        .map(|(table, _)| table.clone());
                    if let Some(on) = on {
                        table(&mut names, &on);
                    }
                }
            }
            PhysicalPlan::CreateDatabase { name, .. }
            | PhysicalPlan::AlterDatabase { name, .. } => {
                names.push((database_lock(name), Exclusive));
            }
            PhysicalPlan::DropDatabase { name, .. } => {
                names.push((database_lock(name), Exclusive));
                let catalog = self.catalog.read();
                for table in catalog.list_tables() {
                    if table.is_in(name) {
                        names.push((table.clone(), Exclusive));
                        if let Some(def) = catalog.get_table(table) {
                            for child in catalog.referencing_tables(def.id) {
                                if !child.name.is_in(name) {
                                    names.push((database_lock(&child.name.database), Shared));
                                    names.push((child.name.clone(), Exclusive));
                                }
                            }
                        }
                    }
                }
                for view in catalog.get_view_names() {
                    if view.is_in(name) {
                        names.push((view, Exclusive));
                    }
                }
            }
            _ => {}
        }
        names
    }

    /// Commit the open transaction, as MySQL does before a statement that
    /// commits implicitly; a trigger may not (MySQL 1422). False if the
    /// statement cannot go on; the client has been told why.
    async fn commit_implicitly(&mut self) -> ProtocolResult<bool> {
        if let Err(e) = self.check_not_in_xa() {
            self.send_error(e.code, &e.sqlstate, &e.message).await?;
            return Ok(false);
        }
        if self.trigger_depth > 0 {
            self.send_error(1422, "HY000", COMMIT_IN_TRIGGER).await?;
            return Ok(false);
        }
        if let Err(message) = self.commit_open_transaction().await {
            let (code, state, msg) = commit_error(&message);
            self.send_error(code, state, &msg).await?;
            return Ok(false);
        }
        Ok(true)
    }

    /// Non-sending variant of `begin_schema_change` for callers that may run
    /// silently inside a stored routine body (`silent = true`).
    pub(super) async fn begin_schema_change_checked(
        &mut self,
        auth: &crate::sql::Authorized,
        names: Vec<(TableName, crate::txn::MdlMode)>,
    ) -> Result<(), QueryError> {
        self.check_not_in_xa()?;
        if self.trigger_depth > 0 {
            return Err(QueryError::new(1422, "HY000", COMMIT_IN_TRIGGER));
        }
        if self.session.global_read_lock {
            return Err(lock_tables::global_read_lock_conflict());
        }
        if let Err(message) = self.commit_open_transaction().await {
            let (code, state, msg) = commit_error(&message);
            return Err(QueryError::new(code, state, msg));
        }
        if self.next_traits(None).read_only {
            return Err(read_only_transaction_error());
        }
        let mut all_names = Vec::with_capacity(names.len() + 1);
        all_names.push((
            crate::txn::global_read_lock_name(),
            crate::txn::MdlMode::SharedWrite,
        ));
        all_names.extend(names);
        self.lock_schema_change(auth, &all_names)
            .await
            .map_err(|e| protocol_error_to_query_error(&e))
    }

    /// Begin a schema change: commit the open transaction, as MySQL does
    /// before any statement that changes the schema, then lock `names`.
    /// Requires an unforgeable [`Authorized`] proof token so no unprivileged
    /// caller can ever acquire metadata locks.
    async fn begin_schema_change(
        &mut self,
        auth: &crate::sql::Authorized,
        names: Vec<(TableName, crate::txn::MdlMode)>,
    ) -> ProtocolResult<bool> {
        match self.begin_schema_change_checked(auth, names).await {
            Ok(()) => Ok(true),
            Err(e) => {
                self.send_error(e.code, &e.sqlstate, &e.message).await?;
                Ok(false)
            }
        }
    }

    /// What changing (creating, replacing, dropping) the table or view
    /// `name` locks: the name exclusively, its database shared.
    fn object_change(&self, name: &TableName) -> Vec<(TableName, crate::txn::MdlMode)> {
        vec![
            (database_lock(&name.database), crate::txn::MdlMode::Shared),
            (name.clone(), crate::txn::MdlMode::Exclusive),
        ]
    }

    /// Lock the names a schema change changes, for the statement. If one
    /// cannot be had, none is held. Requires an [`Authorized`] proof token.
    async fn lock_schema_change(
        &mut self,
        _auth: &crate::sql::Authorized,
        names: &[(TableName, crate::txn::MdlMode)],
    ) -> ProtocolResult<()> {
        if names.is_empty() {
            return Ok(());
        }
        let (owner, wait) = (self.lock_owner(), self.session.metadata_lock_wait);
        self.mdl
            .lock_all(owner, names, wait)
            .await
            .map_err(metadata_lock_error)
    }

    /// The session's transaction has ended: it is no longer the session's,
    /// and the metadata locks it held go.
    fn end_session_transaction(&mut self) {
        if let Some(txn_id) = self.session.current_txn {
            self.session.end_transaction();
            self.mdl.release(txn_id);
        }
    }

    /// With autocommit off, a statement that finds no transaction open
    /// starts one; it stays open until COMMIT or ROLLBACK.
    fn ensure_transaction(&mut self) -> ProtocolResult<()> {
        if !self.session.autocommit
            && !self.autocommit_statement
            && self.session.current_txn.is_none()
        {
            let traits = self.next_traits(None);
            let txn = self.begin_txn(traits)?;
            self.session.begin_transaction(txn.txn_id);
            // A new transaction is one level deep, whatever depth the last
            // one ended at.
            self.nested_begins = 1;
        }
        Ok(())
    }

    /// Roll the session's open transaction back, if it has one: its
    /// uncommitted changes are dropped and its locks released.
    async fn roll_back_open_transaction(&mut self) {
        self.session.next_transaction = Default::default();
        self.session.clear_pending_changes();
        if let Some(txn_id) = self.session.current_txn {
            match self.txn_manager.rollback(txn_id).await {
                // Not found: already rolled back by a change of primary.
                Ok(()) | Err(crate::txn::TransactionError::NotFound(_)) => {}
                Err(e) => warn!(txn_id, error = %e, "Rollback failed"),
            }
            self.end_session_transaction();
        }
        if let Some(ref mut xa) = self.session.xa_state {
            xa.rollback_only = true;
        }
    }

    /// Commit the session's open transaction, if it has one. On failure the
    /// transaction has been rolled back.
    async fn commit_open_transaction(&mut self) -> Result<(), String> {
        // A commit, explicit or implicit (a schema change's, a BEGIN's),
        // uses up what SET TRANSACTION gave the next transaction.
        self.session.next_transaction = Default::default();
        let Some(txn_id) = self.session.current_txn else {
            return Ok(());
        };
        // The transaction may have been rolled back behind the session's
        // back: this node stopped being the primary, and with that its
        // locks were gone. What it had buffered must not be committed now,
        // even if the node leads again.
        if !self.txn_manager.is_active(txn_id) {
            self.session.clear_pending_changes();
            self.end_session_transaction();
            // A statement that was running when the transaction was rolled
            // back may have taken locks afterwards; let go of those too.
            self.txn_manager.locks().release_all(txn_id);
            return Err(ROLLED_BACK_BY_FAILOVER.to_string());
        }
        // Acquire global write intent before proposing pending changes so
        // `FLUSH TABLES WITH READ LOCK` blocks `COMMIT` of write transactions.
        if self.session.has_pending_changes() {
            if self.session.global_read_lock {
                return Err(lock_tables::global_read_lock_conflict().message);
            }
            let wait = self.session.metadata_lock_wait;
            if let Err(e) = self
                .mdl
                .lock_shared_write(
                    self.lock_owner(),
                    &crate::txn::global_read_lock_name(),
                    wait,
                )
                .await
            {
                return Err(metadata_lock_error(e).to_string());
            }
        }
        // First, propose any pending changes to Raft
        let changes = self.session.take_pending_changes();
        if !changes.is_empty() {
            if let Err(e) = self.commit_changes(txn_id, changes, false).await {
                self.end_session_transaction();
                let _ = self.txn_manager.rollback(txn_id).await;
                return Err(e);
            }
        }
        // The data is committed once the proposal succeeds; what remains is
        // bookkeeping (and releasing the transaction's locks). A failure
        // there is logged, not reported: the commit did happen.
        if let Err(e) = self.txn_manager.commit(txn_id).await {
            tracing::error!(
                connection_id = self.connection_id,
                txn_id = txn_id,
                error = %e,
                "TxnManager commit failed after Raft success - data IS committed, txn bookkeeping inconsistent"
            );
        }
        self.end_session_transaction();
        debug!(
            connection_id = self.connection_id,
            txn_id = txn_id,
            "Committed transaction"
        );
        Ok(())
    }

    /// Commit the open transaction, as a schema change to a temporary table
    /// (ALTER TABLE, CREATE or DROP INDEX, TRUNCATE TABLE) does first in
    /// MySQL; a schema change to an ordinary table does the same.
    async fn commit_for_temp_schema_change(&mut self) -> crate::executor::ExecutorResult<()> {
        if let Err(e) = self.check_not_in_xa() {
            return Err(crate::executor::ExecutorError::mysql(
                e.code, e.sqlstate, e.message,
            ));
        }
        if self.trigger_depth > 0 {
            return Err(crate::executor::ExecutorError::mysql(
                1422,
                "HY000",
                COMMIT_IN_TRIGGER,
            ));
        }
        self.commit_open_transaction().await.map_err(|e| {
            let (code, state, message) = commit_error(&e);
            crate::executor::ExecutorError::mysql(code, state, message)
        })?;
        // Checked once the transaction is over: against the session's
        // setting (MySQL 1792), as for any schema change.
        if self.next_traits(None).read_only {
            return Err(crate::executor::ExecutorError::mysql(
                1792,
                "25006",
                read_only_transaction_error().message,
            ));
        }
        Ok(())
    }

    /// How many BEGINs deep the session is: 0 outside a transaction, 1 in
    /// one, more where transactions nest and BEGIN was repeated.
    pub(crate) fn transaction_depth(&self) -> u32 {
        if self.session.in_transaction() {
            // A transaction opened by a statement (autocommit off) was
            // never begun explicitly; it is one level all the same.
            self.nested_begins.max(1)
        } else {
            0
        }
    }

    /// `ROLLBACK`: undo the open transaction, if any.
    async fn roll_back_transaction(&mut self) -> Result<(), QueryError> {
        // Clear any pending changes (not proposed to Raft)
        self.session.clear_pending_changes();
        if let Some(txn_id) = self.session.current_txn {
            let result = self.txn_manager.rollback(txn_id).await;
            self.end_session_transaction();
            match result {
                // Not found: it was rolled back already, when this node
                // stopped being the primary. That is what was asked for.
                Ok(()) | Err(crate::txn::TransactionError::NotFound(_)) => {
                    debug!(
                        connection_id = self.connection_id,
                        txn_id = txn_id,
                        "Rolled back transaction"
                    );
                }
                Err(e) => {
                    return Err(QueryError::new(
                        codes::ER_UNKNOWN_ERROR,
                        states::GENERAL_ERROR,
                        e.to_string(),
                    ))
                }
            }
        }
        Ok(())
    }

    /// `SET autocommit`. Turning it on commits the open transaction,
    /// changes and all. (Turning it off opens nothing yet: the next
    /// statement does.)
    async fn set_autocommit(&mut self, value: bool) -> Result<(), QueryError> {
        if value && !self.session.autocommit {
            self.check_not_in_xa()?;
            if let Err(e) = self.commit_open_transaction().await {
                self.session.set_autocommit(value);
                let (code, state, message) = commit_error(&e);
                return Err(QueryError::new(code, state, message));
            }
        }
        self.session.set_autocommit(value);
        debug!(
            connection_id = self.connection_id,
            autocommit = value,
            "Set autocommit"
        );
        Ok(())
    }

    /// `SET` of the transaction variables: every value is checked before
    /// any is set, as in MySQL.
    async fn set_variables(
        &mut self,
        assignments: Vec<crate::sql::txn_stmt::VarAssignment>,
    ) -> Result<(), QueryError> {
        let mut checked = Vec::with_capacity(assignments.len());
        for assignment in assignments {
            let value = self.txn_var_value(&assignment).await?;
            self.check_txn_var(assignment.scope, assignment.var)?;
            checked.push((assignment.scope, assignment.var, value));
        }
        for (scope, var, value) in checked {
            self.set_txn_var(scope, var, value).await?;
        }
        Ok(())
    }

    /// The value `assignment` gives its variable, checked as MySQL checks
    /// it: 1231 for a value the variable does not take, 1232 for one of the
    /// wrong type (a fraction).
    async fn txn_var_value(
        &mut self,
        assignment: &crate::sql::txn_stmt::VarAssignment,
    ) -> Result<TxnVarValue, QueryError> {
        use crate::sql::txn_stmt::{TxnScope, TxnVar, VarValue};
        let var = assignment.var;
        let value = match &assignment.value {
            VarValue::Default => {
                // GLOBAL: the server's own default; SESSION: the GLOBAL
                // value; the next transaction: the session's.
                let defaults = match assignment.scope {
                    TxnScope::Global => crate::txn::SessionDefaults::default(),
                    TxnScope::Session => self.txn_manager.defaults(),
                    TxnScope::Next => crate::txn::SessionDefaults {
                        traits: crate::txn::TxnTraits {
                            isolation: self.session.isolation_level,
                            read_only: self.session.transaction_read_only,
                        },
                        autocommit: self.session.autocommit,
                        completion: self.session.completion_type,
                        foreign_key_checks: self.session.foreign_key_checks,
                    },
                };
                return Ok(match var {
                    TxnVar::Autocommit => TxnVarValue::Flag(defaults.autocommit),
                    TxnVar::TransactionIsolation => {
                        TxnVarValue::Isolation(defaults.traits.isolation)
                    }
                    TxnVar::TransactionReadOnly => TxnVarValue::Flag(defaults.traits.read_only),
                    TxnVar::CompletionType => TxnVarValue::Completion(defaults.completion),
                    TxnVar::ForeignKeyChecks => TxnVarValue::Flag(defaults.foreign_key_checks),
                });
            }
            VarValue::Other(expr) => self.evaluate_var_expr(var, expr).await?,
            other => other.clone(),
        };
        let refused = || {
            QueryError::new(
                1231,
                "42000",
                format!(
                    "Variable '{}' can't be set to the value of '{}'",
                    var.name(),
                    value.shown()
                ),
            )
        };
        let index = match &value {
            VarValue::Int(n) => Some(*n),
            _ => None,
        };
        let text = match &value {
            VarValue::Text(t) => t.to_ascii_uppercase(),
            _ => String::new(),
        };
        match var {
            TxnVar::TransactionIsolation => {
                use IsolationLevel as L;
                let level = match (index, text.as_str()) {
                    (Some(0), _) | (None, "READ-UNCOMMITTED") => L::ReadUncommitted,
                    (Some(1), _) | (None, "READ-COMMITTED") => L::ReadCommitted,
                    (Some(2), _) | (None, "REPEATABLE-READ") => L::RepeatableRead,
                    (Some(3), _) | (None, "SERIALIZABLE") => L::Serializable,
                    _ => return Err(refused()),
                };
                Ok(TxnVarValue::Isolation(level))
            }
            TxnVar::Autocommit | TxnVar::TransactionReadOnly | TxnVar::ForeignKeyChecks => {
                match (index, text.as_str()) {
                    (Some(0), _) | (None, "OFF") => Ok(TxnVarValue::Flag(false)),
                    (Some(1), _) | (None, "ON") => Ok(TxnVarValue::Flag(true)),
                    _ => Err(refused()),
                }
            }
            TxnVar::CompletionType => {
                use crate::txn::CompletionType as C;
                match (index, text.as_str()) {
                    (Some(0), _) | (None, "NO_CHAIN") => Ok(TxnVarValue::Completion(C::NoChain)),
                    (Some(1), _) | (None, "CHAIN") => Ok(TxnVarValue::Completion(C::Chain)),
                    (Some(2), _) | (None, "RELEASE") => Ok(TxnVarValue::Completion(C::Release)),
                    _ => Err(refused()),
                }
            }
        }
    }

    /// A value given as an expression (`@x`, `1 + 0`, `1.5`), evaluated.
    async fn evaluate_var_expr(
        &mut self,
        var: crate::sql::txn_stmt::TxnVar,
        expr: &str,
    ) -> Result<crate::sql::txn_stmt::VarValue, QueryError> {
        use crate::sql::txn_stmt::VarValue;
        let query = format!("SELECT {expr}");
        // Read as the client's own query is: with the client's privileges
        // (the evaluated value may be shown in error 1231).
        let required = {
            let stmt = crate::sql::Parser::parse_one(&query).map_err(|e| {
                QueryError::new(codes::ER_PARSE_ERROR, states::SYNTAX_ERROR, e.to_string())
            })?;
            let temp_map = self.temp.table_defs_snapshot();
            let catalog = self.catalog.read();
            let resolver = crate::sql::Resolver::new(&catalog)
                .for_session(temp_map.as_ref(), self.session.database.clone());
            let resolved = resolver
                .resolve(stmt)
                .map_err(|e| QueryError::new(codes::ER_UNKNOWN_ERROR, "HY000", e.to_string()))?;
            self.extract_required_privileges(&resolved, &catalog)
        };
        if let Err(e) = self.authorize_requirements(&required) {
            return Err(QueryError::new(e.code, e.sql_state, e.message));
        }
        let rows = self
            .execute_select_buffered(&query)
            .await
            .map_err(|message| QueryError::new(codes::ER_UNKNOWN_ERROR, "HY000", message))?;
        let datum = rows
            .first()
            .and_then(|row| row.values().first().cloned())
            .unwrap_or(Datum::Null);
        Ok(match datum {
            Datum::Int(n) => VarValue::Int(n),
            Datum::UnsignedInt(n) => VarValue::Int(i64::try_from(n).unwrap_or(i64::MAX)),
            Datum::Bool(b) => VarValue::Int(i64::from(b)),
            Datum::String(text) => VarValue::Text(text),
            Datum::Bytes(bytes) => VarValue::Text(String::from_utf8_lossy(&bytes).into_owned()),
            Datum::Null => VarValue::Text("NULL".to_string()),
            _ => {
                return Err(QueryError::new(
                    1232,
                    "42000",
                    format!("Incorrect argument type to variable '{}'", var.name()),
                ))
            }
        })
    }

    /// Whether a variable may be set here and now: what setting it would
    /// refuse, refused before anything is set.
    fn check_txn_var(
        &mut self,
        scope: crate::sql::txn_stmt::TxnScope,
        var: crate::sql::txn_stmt::TxnVar,
    ) -> Result<(), QueryError> {
        use crate::sql::txn_stmt::{TxnScope, TxnVar};
        if scope == TxnScope::Next && self.session.in_transaction() {
            return Err(characteristics_locked());
        }
        if scope == TxnScope::Global {
            self.require_global_admin()?;
        }
        if var == TxnVar::Autocommit && self.trigger_depth > 0 {
            return Err(QueryError::new(
                1445,
                "HY000",
                "Not allowed to set autocommit from a stored function or trigger",
            ));
        }
        Ok(())
    }

    /// Set a transaction variable to a checked value.
    async fn set_txn_var(
        &mut self,
        scope: crate::sql::txn_stmt::TxnScope,
        var: crate::sql::txn_stmt::TxnVar,
        value: TxnVarValue,
    ) -> Result<(), QueryError> {
        use crate::sql::txn_stmt::{Access, Characteristics, TxnScope};
        match value {
            TxnVarValue::Isolation(level) => self.set_transaction(
                scope,
                Characteristics {
                    isolation: Some(level),
                    access: None,
                },
            ),
            TxnVarValue::Flag(read_only)
                if var == crate::sql::txn_stmt::TxnVar::TransactionReadOnly =>
            {
                self.set_transaction(
                    scope,
                    Characteristics {
                        isolation: None,
                        access: Some(if read_only {
                            Access::ReadOnly
                        } else {
                            Access::ReadWrite
                        }),
                    },
                )
            }
            TxnVarValue::Flag(on) if var == crate::sql::txn_stmt::TxnVar::ForeignKeyChecks => {
                if scope == TxnScope::Global {
                    self.require_global_admin()?;
                    self.txn_manager
                        .update_defaults(|d| d.foreign_key_checks = on);
                } else {
                    self.session.foreign_key_checks = on;
                }
                Ok(())
            }
            TxnVarValue::Flag(on) => {
                if scope == TxnScope::Global {
                    self.require_global_admin()?;
                    self.txn_manager.update_defaults(|d| d.autocommit = on);
                    Ok(())
                } else {
                    self.set_autocommit(on).await
                }
            }
            TxnVarValue::Completion(completion) => {
                if scope == TxnScope::Global {
                    self.require_global_admin()?;
                    self.txn_manager
                        .update_defaults(|d| d.completion = completion);
                } else {
                    self.session.completion_type = completion;
                }
                Ok(())
            }
        }
    }

    /// A server-wide setting is the administrator's to change (`SUPER` or
    /// `SYSTEM_VARIABLES_ADMIN`).
    fn require_global_admin(&mut self) -> Result<(), QueryError> {
        if self
            .session
            .effective_privileges(&self.acl_store)
            .can_set_global()
        {
            return Ok(());
        }
        Err(QueryError::new(
            1227,
            "42000",
            "Access denied; you need (at least one of) the SUPER or \
             SYSTEM_VARIABLES_ADMIN privilege(s) for this operation",
        ))
    }

    /// Whether the statement about to run runs in a read-only transaction:
    /// the open one (or the statement's this one is nested in), or else
    /// the one it would begin.
    fn statement_read_only(&self) -> bool {
        if self.session.in_transaction() || self.implicit_txn.is_some() {
            self.session.active.read_only
        } else {
            self.next_traits(None).read_only
        }
    }

    /// Whether `plan`, run in a read-only transaction, is refused with
    /// 1792: it changes a lasting table, or locks one's rows `FOR UPDATE`
    /// (temporary tables are the session's own and exempt, as in MySQL).
    fn writes_in_read_only(&self, plan: &PhysicalPlan) -> bool {
        // Account changes are schema changes in MySQL: they commit, then
        // are checked against the session's setting.
        if matches!(
            plan,
            PhysicalPlan::CreateUser { .. }
                | PhysicalPlan::DropUser { .. }
                | PhysicalPlan::AlterUser { .. }
                | PhysicalPlan::SetPassword { .. }
                | PhysicalPlan::Grant { .. }
                | PhysicalPlan::Revoke { .. }
        ) {
            return self.next_traits(None).read_only;
        }
        if !self.statement_read_only() {
            return false;
        }
        let target = match plan {
            PhysicalPlan::Insert { table, .. }
            | PhysicalPlan::InsertSelect { table, .. }
            | PhysicalPlan::Update { table, .. }
            | PhysicalPlan::Delete { table, .. } => Some(table),
            _ => None,
        };
        if let Some(table) = target {
            if !self.temp.is_temp_table(table) {
                return true;
            }
        }
        plan.exclusive_lock_tables()
            .iter()
            .any(|name| !self.temp.is_temp_table(name))
    }

    /// Clean up temporary tables when the connection closes.
    /// Deletes data rows from storage and removes catalog entries.
    pub(crate) async fn cleanup_temp_tables(&mut self) {
        // The rows were only ever in this session's memory; dropping them
        // is all there is to do, besides forgetting the tables.
        let temp_tables = self.temp.table_names();
        if temp_tables.is_empty() {
            return;
        }
        for name in &temp_tables {
            self.drop_own_temp_table(name);
        }

        debug!(
            connection_id = self.connection_id,
            count = temp_tables.len(),
            "Cleaned up temporary tables"
        );
    }

    /// Handle CREATE TEMPORARY TABLE from a client: [`create_temporary_table`]
    /// (Self::create_temporary_table), and its reply.
    async fn try_handle_create_temporary_table(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        match self.create_temporary_table(sql).await? {
            None => Ok(None),
            Some(Ok(0)) => self.send_ok().await.map(|_| Some(())),
            Some(Ok(affected)) => self
                .send_row_count(OkCommand::Insert, affected, 0)
                .await
                .map(|_| Some(())),
            Some(Err(e)) => self
                .send_error(e.code, &e.sqlstate, &e.message)
                .await
                .map(|_| Some(())),
        }
    }

    /// CREATE TEMPORARY TABLE, from a client, a routine body or a prepared
    /// statement: None if `sql` is not one. The table is known to the
    /// catalog but not to the system tables, and its rows are kept in this
    /// session's memory: nothing about it is logged or replicated. Gives
    /// the rows `... AS SELECT` stored, or the statement's error.
    async fn create_temporary_table(
        &mut self,
        sql: &str,
    ) -> ProtocolResult<Option<Result<u64, QueryError>>> {
        let trimmed = sql.trim();
        if trimmed.len() < 23
            || !trimmed.as_bytes()[..23].eq_ignore_ascii_case(b"CREATE TEMPORARY TABLE ")
        {
            return Ok(None);
        }
        let upper = trimmed.to_uppercase();

        // Rewrite to regular CREATE TABLE for parsing (case-insensitive removal)
        let trimmed_sql = sql.trim();
        let temp_pos = upper.find("TEMPORARY ").unwrap(); // safe: guard above matched
        let rewritten = format!(
            "{}{}",
            &trimmed_sql[..temp_pos],
            &trimmed_sql[temp_pos + 10..]
        );
        let stmt = match crate::sql::Parser::parse_one(&rewritten) {
            Ok(s) => s,
            Err(e) => {
                return Ok(Some(Err(QueryError::new(1064, "42000", e.to_string()))));
            }
        };

        // A read-only transaction creates no table, not even its own
        // (MySQL 1792).
        if self.statement_read_only() {
            let e = read_only_transaction_error();
            return Ok(Some(Err(e)));
        }

        // Resolve, type-check, and gather MDL/privilege requirements (drop catalog guard before await)
        let resolved_res = (|| {
            let temp_map = self.temp.table_defs_snapshot();
            let catalog = self.catalog.read();
            let resolver = crate::sql::Resolver::new(&catalog)
                .for_session(temp_map.as_ref(), self.session.database.clone())
                .with_raw_sql(&rewritten);
            let resolved = resolver.resolve(stmt)?;
            let plan_use = PlanUse::of(&resolver, &catalog);
            // CREATE TEMPORARY TABLE needs CREATE TEMPORARY TABLES on target DB
            // (not permanent CREATE), plus SELECT on any AS SELECT source.
            let mut required_privileges = Vec::new();
            match &resolved {
                crate::planner::logical::ResolvedStatement::CreateTable { name, .. } => {
                    required_privileges.push(
                        RequiredPrivilege::new(
                            Privilege::CreateTemporaryTables,
                            PrivilegeObject::Database(name.database.clone()),
                        )
                        .into(),
                    );
                }
                crate::planner::logical::ResolvedStatement::CreateTableAs {
                    name, source, ..
                } => {
                    required_privileges.push(
                        RequiredPrivilege::new(
                            Privilege::CreateTemporaryTables,
                            PrivilegeObject::Database(name.database.clone()),
                        )
                        .into(),
                    );
                    required_privileges.extend(self.extract_required_privileges(source, &catalog));
                }
                _ => {
                    required_privileges
                        .extend(self.extract_required_privileges(&resolved, &catalog));
                }
            }
            crate::sql::TypeChecker::check_with_mode(&resolved, self.session.sql_mode())?;
            Ok::<_, crate::sql::SqlError>((resolved, plan_use, required_privileges))
        })();
        let (resolved, plan_use, required_privileges) = match resolved_res {
            Ok(r) => r,
            Err(e) => {
                return Ok(Some(Err(sql_query_error(&e))));
            }
        };

        let temp_auth = match self.authorize_requirements(&required_privileges) {
            Ok(a) => a,
            Err(e) => {
                return Ok(Some(Err(QueryError::new(e.code, e.sql_state, e.message))));
            }
        };

        // Extract table name, columns, constraints, indexes, and optional AS SELECT source
        let (
            name,
            columns,
            constraints,
            indexes,
            foreign_keys,
            check_constraints,
            auto_increment,
            if_not_exists,
            default_collation,
            table_comment,
            source_opt,
        ) = match resolved {
            crate::planner::logical::ResolvedStatement::CreateTable {
                name,
                columns,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation,
                comment,
            } => (
                name,
                columns,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation,
                comment,
                None,
            ),
            crate::planner::logical::ResolvedStatement::CreateTableAs {
                name,
                columns,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation,
                comment,
                source,
            } => (
                name,
                columns,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation,
                comment,
                Some(*source),
            ),
            _ => {
                return Ok(Some(Err(QueryError::new(
                    1064,
                    "42000",
                    "Unexpected resolved statement for TEMPORARY TABLE",
                ))));
            }
        };

        if !foreign_keys.is_empty() {
            return Ok(Some(Err(QueryError::new(
                1215,
                "HY000",
                "Cannot add foreign key constraint",
            ))));
        }

        if crate::catalog::system_tables::is_system_table(&name) {
            return Ok(Some(Err(QueryError::new(
                codes::ER_NO_SYSTEM_TABLE_ACCESS,
                states::GENERAL_ERROR,
                format!("Access to system table '{}' is rejected.", name),
            ))));
        }

        if !self.catalog.read().database_exists(&name.database) {
            return Ok(Some(Err(QueryError::new(
                codes::ER_BAD_DB_ERROR,
                states::SYNTAX_ERROR,
                format!("Unknown database '{}'", name.database),
            ))));
        }

        // Duplicate check is scoped strictly to this session's temporary tables:
        // a temporary table may shadow a permanent table or match another
        // session's temporary table name.
        if self.temp.is_temp_table(&name) {
            if if_not_exists {
                self.session.push_diagnostic(
                    crate::sql::DiagnosticLevel::Note,
                    1050,
                    "42S01",
                    format!("Table '{}' already exists", name.table),
                );
                return Ok(Some(Ok(0)));
            }
            return Ok(Some(Err(QueryError::new(
                1050,
                "42S01",
                format!("Table '{}' already exists", name.table),
            ))));
        }

        // Build TableDef with is_temporary flag
        // Its ID is this process's own: a temporary table's definition and rows
        // live exclusively in `self.temp` and never enter the shared catalog or Raft log.
        let table_id = crate::executor::encoding::local_table_id();
        let mut table_def = crate::catalog::TableDef::new(&name)
            .default_collation(default_collation)
            .with_id(table_id);
        table_def.is_temporary = true;
        table_def.comment = table_comment;
        for col in &columns {
            table_def = table_def.column(col.clone());
        }
        for constraint in &constraints {
            table_def = table_def.constraint(constraint.clone());
        }
        for spec in &indexes {
            table_def
                .apply_index_spec(spec)
                .map_err(|e| ProtocolError::Internal(e.to_string()))?;
        }
        {
            let catalog = self.catalog.read();
            if let Err(e) = crate::executor::constraints::validate_and_compile_generated_columns(
                &table_def, &catalog,
            ) {
                let (code, state, msg) = executor_error_code_and_state(&e);
                return Ok(Some(Err(QueryError::new(code, state, msg))));
            }
            for spec in &check_constraints {
                match crate::executor::constraints::validate_and_compile_check(
                    &table_def, spec, &catalog, None,
                ) {
                    Ok((chk, _)) => table_def.check_constraints.push(chk),
                    Err(e) => {
                        let (code, state, msg) = executor_error_code_and_state(&e);
                        return Ok(Some(Err(QueryError::new(code, state, msg))));
                    }
                }
            }
            catalog
                .validate_table(&table_def)
                .map_err(|e| ProtocolError::Internal(e.to_string()))?;
        }

        // For `CREATE TEMPORARY TABLE tmp AS SELECT ...`, acquire Shared MDL
        // on source tables and evaluate the SELECT BEFORE registering `tmp` in
        // `self.temp` so `CREATE TEMPORARY TABLE t AS SELECT * FROM t` reads
        // from the existing permanent table `t` and a failing SELECT leaves no
        // temporary table behind.
        let mut temp_stmt_start = None;
        let mut temp_implicit_txn_id = None;
        let source_rows = if let Some(source_stmt) = source_opt {
            self.lock_used_now(&temp_auth, &plan_use, &[], TableUse::Read)
                .await?;
            let logical = match LogicalPlanBuilder::build(source_stmt) {
                Ok(lp) => lp,
                Err(e) => {
                    return Ok(Some(Err(QueryError::new(
                        1064,
                        "42000",
                        format!("Planning error: {e}"),
                    ))));
                }
            };
            let optimized =
                Optimizer::with_collation(self.session.collation_connection).optimize(logical);
            let physical_res = {
                let temp_map = self.temp.table_defs_snapshot();
                let catalog = self.catalog.read();
                PhysicalPlanner::plan_with_temp(optimized, &catalog, temp_map.as_ref())
            };
            let physical = match physical_res {
                Ok(p) => p,
                Err(e) => {
                    return Ok(Some(Err(QueryError::new(
                        1064,
                        "42000",
                        format!("Planning error: {e}"),
                    ))));
                }
            };

            let compiled = crate::executor::exec_expr::CompiledPlan::compile_with_collation(
                physical,
                self.session.collation_connection,
            );
            self.populate_plan_sysvars(&compiled);
            let calls_stored_fn = self.compiled_calls_stored_function(&compiled);
            // The source query reads in the session's transaction; if it invokes
            // a stored function under autocommit on the primary, open an implicit
            // transaction so any DML performed by the function commits atomically
            // with this statement (or rolls back if evaluation/population fails).
            let start = self.statement_start();
            let (mut txn_ctx, implicit_txn_id) =
                self.begin_statement(calls_stored_fn && !self.read_only(), false)?;
            temp_stmt_start = Some(start);
            temp_implicit_txn_id = implicit_txn_id;
            if let Err(err) = self.consistent_read(&mut txn_ctx, &plan_use).await {
                self.abandon_statement(start).await;
                return Err(err);
            }
            let active_tables: std::collections::HashSet<TableName> =
                plan_use.used.iter().map(|(n, _)| n.clone()).collect();
            let host = self.make_trigger_host(active_tables);
            let engine = ExecutorEngine::with_raft(
                self.mvcc.clone(),
                self.catalog.clone(),
                Some(txn_ctx),
                self.raft_node.clone(),
                self.session.user_variables(),
            )
            .with_temp_storage(self.temp.clone())
            .with_processes(self.process_list_for(&plan_use))
            .with_privileges(self.info_schema_privileges(&plan_use))
            .with_acl_store(Some(Arc::clone(&self.acl_store)))
            .with_perf_schema(self.perf_schema_for(&plan_use))
            .with_collation(self.session.collation_connection)
            .with_trigger_host(host.clone())
            .with_stored_fn_host(host);

            let run_res: crate::executor::ExecutorResult<Vec<crate::executor::row::Row>> = async {
                let mut exec = engine
                    .build_compiled_async(&compiled, Arc::from([] as [Datum; 0]))
                    .await?;
                exec.open().await?;
                let mut rows = Vec::new();
                let mut batch = Vec::with_capacity(crate::executor::DEFAULT_BATCH_SIZE);
                loop {
                    crate::executor::cancel::yield_checkpoint().await?;
                    batch.clear();
                    exec.next_batch(&mut batch).await?;
                    if batch.is_empty() {
                        break;
                    }
                    rows.append(&mut batch);
                }
                exec.close().await?;
                Ok(rows)
            }
            .await;

            match run_res {
                Ok(rows) => rows,
                Err(err) => {
                    self.abandon_statement(start).await;
                    let (code, state, msg) = executor_error_code_and_state(&err);
                    if code == 1213 {
                        self.roll_back_open_transaction().await;
                    }
                    return Ok(Some(Err(QueryError::new(code, state, &msg))));
                }
            }
        } else {
            Vec::new()
        };

        let has_auto_inc = table_def.columns.iter().any(|c| c.auto_increment);
        // Store both definition and row range exclusively in this session.
        if let Err(err) = self.temp.add_table(table_def.clone()) {
            if let Some(start) = temp_stmt_start {
                self.abandon_statement(start).await;
            }
            return Err(ProtocolError::Executor(err));
        }

        let mut affected = 0u64;
        let mut next_auto_inc = auto_increment.unwrap_or(1).max(1);
        if !source_rows.is_empty() {
            let strict =
                crate::executor::eval::StrictFlags::from_vars(&self.session.user_variables())
                    .strict_trans_tables;
            match self
                .temp
                .populate_rows(&table_def, source_rows, next_auto_inc, strict)
            {
                Ok((count, max_ai)) => {
                    affected = count;
                    next_auto_inc = next_auto_inc.max(max_ai.saturating_add(1));
                }
                Err(err) => {
                    self.temp.remove_table(&name);
                    self.txn_manager.auto_increment().forget(table_id);
                    if let Some(start) = temp_stmt_start {
                        self.abandon_statement(start).await;
                    }
                    let (code, state, msg) = executor_error_code_and_state(&err);
                    return Ok(Some(Err(QueryError::new(code, state, &msg))));
                }
            }
        }
        if let Some(txn_id) = temp_implicit_txn_id {
            if let Err(err) = self.end_implicit_txn(txn_id, false).await {
                self.temp.remove_table(&name);
                self.txn_manager.auto_increment().forget(table_id);
                return Err(err);
            }
        }
        if has_auto_inc && (auto_increment.is_some() || next_auto_inc > 1) {
            self.txn_manager
                .auto_increment()
                .set(table_id, next_auto_inc);
        }

        for col in &table_def.columns {
            if col
                .type_meta
                .has_deprecated_int_display_width(&col.data_type)
            {
                self.session.add_warning(
                    "Warning",
                    1681,
                    "Integer display width is deprecated and will be removed in a future release."
                        .to_string(),
                );
            }
            if col.type_meta.has_deprecated_float_digits(&col.data_type) {
                self.session.add_warning(
                    "Warning",
                    1681,
                    "Specifying number of digits for floating point data types is deprecated and will be removed in a future release."
                        .to_string(),
                );
            }
            if col.type_meta.zerofill {
                self.session.add_warning(
                    "Warning",
                    1681,
                    "The ZEROFILL attribute is deprecated and will be removed in a future release. \
                     Use the LPAD function to zero-pad numbers, or store the formatted numbers in \
                     a CHAR column."
                        .to_string(),
                );
            }
            if col
                .type_meta
                .has_deprecated_float_decimal_unsigned(&col.data_type)
            {
                self.session.add_warning(
                    "Warning",
                    1681,
                    "UNSIGNED for decimal and floating point data types is deprecated and support for it will be removed in a future release."
                        .to_string(),
                );
            }
        }

        Ok(Some(Ok(affected)))
    }

    /// Handle SQL-level PREPARE/EXECUTE/DEALLOCATE for text protocol prepared statements.
    ///
    /// MySQL syntax:
    ///   PREPARE stmt_name FROM 'sql_text'
    ///   EXECUTE stmt_name [USING @var1, @var2, ...]
    ///   DEALLOCATE PREPARE stmt_name / DROP PREPARE stmt_name
    async fn try_handle_sql_prepare(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        let trimmed = sql.trim().trim_end_matches(';');
        let first_word = trimmed.split_whitespace().next().unwrap_or("");
        if !first_word.eq_ignore_ascii_case("PREPARE")
            && !first_word.eq_ignore_ascii_case("EXECUTE")
            && !first_word.eq_ignore_ascii_case("DEALLOCATE")
            && !first_word.eq_ignore_ascii_case("DROP")
        {
            return Ok(None);
        }
        let upper = trimmed.to_ascii_uppercase();

        if upper.starts_with("PREPARE ") {
            // PREPARE stmt_name FROM 'sql_text' (FROM may be followed by space or newline)
            let rest = trimmed[8..].trim();
            let from_span = {
                let bytes = rest.as_bytes();
                let mut found = None;
                for i in 1..bytes.len().saturating_sub(5) {
                    if bytes[i - 1].is_ascii_whitespace()
                        && bytes[i..i + 4].eq_ignore_ascii_case(b"FROM")
                        && bytes[i + 4].is_ascii_whitespace()
                    {
                        found = Some((i - 1, i + 5));
                        break;
                    }
                }
                found
            };
            if let Some((from_start, from_end)) = from_span {
                let name_text = &rest[..from_start];
                let Some(stmt_name) = prepare_name(name_text) else {
                    self.send_error(
                        codes::ER_PARSE_ERROR,
                        states::SYNTAX_ERROR,
                        &crate::sql::txn_stmt::SyntaxError {
                            near: rest.to_string(),
                        }
                        .message(),
                    )
                    .await?;
                    return Ok(Some(()));
                };
                let source = rest[from_end..].trim().trim_end_matches(';').trim();
                // A string literal, read as MySQL reads it, or a user
                // variable holding the text.
                let sql_text = match prepare_source(source) {
                    Some(PrepareSource::Text(text)) => text,
                    Some(PrepareSource::Variable(name)) => {
                        let value = self.session.user_variables().read().get(&name).cloned();
                        match value {
                            Some(Datum::String(text)) => text,
                            Some(Datum::Bytes(bytes)) => {
                                String::from_utf8_lossy(&bytes).into_owned()
                            }
                            Some(Datum::Null) | None => "NULL".to_string(),
                            Some(other) => other.to_display_string(),
                        }
                    }
                    None => source.to_string(),
                };
                let sql_text = sql_text.as_str();
                if let Err(e) = super::prepared::refuse_unpreparable(sql_text) {
                    self.send_error_from_protocol_error(&e).await?;
                    return Ok(Some(()));
                }
                if let Err(e) = self.check_prepare_read_only(sql_text) {
                    self.send_error(e.code, &e.sqlstate, &e.message).await?;
                    return Ok(Some(()));
                }
                // Validate resolve-time JSON schema argument type checks (MySQL Bug#30622327).
                if sql_text.to_ascii_uppercase().contains("JSON_SCHEMA_VALID") {
                    let resolve_err =
                        crate::sql::Parser::parse_one(sql_text)
                            .ok()
                            .and_then(|stmt| {
                                let temp_map = self.temp.table_defs_snapshot();
                                let catalog_guard = self.catalog.read();
                                let resolver = crate::sql::Resolver::new(&catalog_guard)
                                    .for_session(temp_map.as_ref(), self.session.database.clone())
                                    .with_connection_collation(self.session.collation_connection);
                                match resolver.resolve(stmt) {
                                    Err(e @ crate::sql::SqlError::Mysql { code: 3146, .. }) => {
                                        Some(e)
                                    }
                                    _ => None,
                                }
                            });
                    if let Some(e) = resolve_err {
                        self.send_sql_error(&e).await?;
                        return Ok(Some(()));
                    }
                }
                self.session.sql_prepared_stmts.insert(
                    stmt_name,
                    crate::server::session::SqlPreparedStmt {
                        sql: sql_text.to_string(),
                        param_types: Vec::new(),
                    },
                );
                self.send_ok().await?;
                return Ok(Some(()));
            }
        } else {
            // EXECUTE stmt_name [USING @var1, @var2, ...]
            // {DEALLOCATE | DROP} PREPARE stmt_name
            match sql_ps_command(trimmed) {
                None => {}
                Some(Err(near)) => {
                    self.send_error(
                        codes::ER_PARSE_ERROR,
                        states::SYNTAX_ERROR,
                        &crate::sql::txn_stmt::SyntaxError { near }.message(),
                    )
                    .await?;
                    return Ok(Some(()));
                }
                Some(Ok(SqlPsCommand::Execute { name, vars })) => {
                    let Some(sql_text) = self
                        .session
                        .sql_prepared_stmts
                        .get(&name)
                        .map(|entry| entry.sql.clone())
                    else {
                        self.send_error(
                            codes::ER_UNKNOWN_STMT_HANDLER,
                            states::GENERAL_ERROR,
                            &format!(
                                "Unknown prepared statement handler ({name}) given to EXECUTE"
                            ),
                        )
                        .await?;
                        return Ok(Some(()));
                    };
                    // Bind the USING variables' values to the ? placeholders.
                    // For prepared `CALL proc(?, ...)` with OUT/INOUT parameters,
                    // preserve `@var` references so OUT values propagate back.
                    let final_sql = if let Some(Ok((raw_proc, raw_args))) =
                        routine::parse_call_statement(&sql_text)
                    {
                        let out_mask: Vec<bool> = self
                            .routine_name(&raw_proc)
                            .ok()
                            .and_then(|(db, pname)| {
                                self.catalog.read().get_procedure(&db, &pname).map(|p| {
                                    p.params
                                        .iter()
                                        .map(|pm| {
                                            matches!(
                                                pm.mode,
                                                crate::catalog::ParamMode::Out
                                                    | crate::catalog::ParamMode::InOut
                                            )
                                        })
                                        .collect()
                                })
                            })
                            .unwrap_or_default();
                        let placeholder_count = |expr_sql: &str| -> usize {
                            crate::sql::routine::tokenize_with_byte_spans(expr_sql)
                                .map(|ts| {
                                    ts.into_iter()
                                        .filter(|(t, _, _)| {
                                            matches!(
                                                t,
                                                sqlparser::tokenizer::Token::Placeholder(s)
                                                    if s == "?"
                                            )
                                        })
                                        .count()
                                })
                                .unwrap_or(0)
                        };
                        let total_placeholders: usize =
                            raw_args.iter().map(|a| placeholder_count(a)).sum();
                        if total_placeholders != vars.len() {
                            self.send_error(
                                1210,
                                states::GENERAL_ERROR,
                                "Incorrect arguments to EXECUTE",
                            )
                            .await?;
                            return Ok(Some(()));
                        }
                        let user_vars_arc = self.session.user_variables();
                        let user_vars = user_vars_arc.read();
                        let mut param_idx = 0usize;
                        let mut bound_args = Vec::with_capacity(raw_args.len());
                        for (arg_i, arg_sql) in raw_args.iter().enumerate() {
                            if arg_sql.trim() == "?" {
                                let var_name = vars.get(param_idx);
                                param_idx += 1;
                                if out_mask.get(arg_i).copied().unwrap_or(false) {
                                    if let Some(vname) = var_name {
                                        bound_args.push(format!("@`{}`", vname.replace('`', "``")));
                                        continue;
                                    }
                                }
                                let val = var_name.and_then(|v| user_vars.get(v).cloned());
                                bound_args.push(crate::executor::procedure::bind_placeholders(
                                    "?",
                                    &[val],
                                ));
                            } else {
                                // Substitute only real `?` placeholder tokens (ignoring `?` inside strings/comments)
                                let n_ph = placeholder_count(arg_sql);
                                let mut sub_vals = Vec::with_capacity(n_ph);
                                for _ in 0..n_ph {
                                    let val =
                                        vars.get(param_idx).and_then(|v| user_vars.get(v).cloned());
                                    param_idx += 1;
                                    sub_vals.push(val);
                                }
                                bound_args.push(crate::executor::procedure::bind_placeholders(
                                    arg_sql, &sub_vals,
                                ));
                            }
                        }
                        let quoted_proc = raw_proc
                            .split('.')
                            .map(|part| format!("`{}`", part.trim_matches('`').replace('`', "``")))
                            .collect::<Vec<_>>()
                            .join(".");
                        format!("CALL {quoted_proc}({})", bound_args.join(", "))
                    } else {
                        let params: Vec<Datum> = {
                            let user_vars = self.session.user_variables();
                            let user_vars = user_vars.read();
                            vars.iter()
                                .map(|var| user_vars.get(var).cloned().unwrap_or(Datum::Null))
                                .collect()
                        };
                        // Execute preparable Query/DML statements with real bound
                        // parameters (preserving `?` column headers and typed values)
                        // in text protocol format. Exclude `SELECT ... INTO ...` so it
                        // flows through `handle_query`'s `extract_select_into` pre-pass.
                        if let Ok(stmt) = Parser::parse_one(&sql_text) {
                            let has_select_into = matches!(
                                &stmt,
                                sqlparser::ast::Statement::Query(q)
                                    if matches!(
                                        q.body.as_ref(),
                                        sqlparser::ast::SetExpr::Select(s) if s.into.is_some()
                                    )
                            );
                            if !has_select_into
                                && matches!(
                                    stmt,
                                    sqlparser::ast::Statement::Query(_)
                                        | sqlparser::ast::Statement::Insert(_)
                                        | sqlparser::ast::Statement::Update(_)
                                        | sqlparser::ast::Statement::Delete(_)
                                )
                            {
                                let expected =
                                    usize::from(super::prepared::count_placeholders(&stmt));
                                if expected != params.len() {
                                    self.send_error(
                                        1210,
                                        states::GENERAL_ERROR,
                                        "Incorrect arguments to EXECUTE",
                                    )
                                    .await?;
                                    return Ok(Some(()));
                                }
                                if let Err(e) = self.check_locked_tables(&stmt) {
                                    self.send_error(e.code, &e.sqlstate, &e.message).await?;
                                    return Ok(Some(()));
                                }
                                // Match MySQL 8.0 SQL prepared statement parameter type
                                // latching: the first successful non-NULL EXECUTE establishes
                                // each `?` slot's inferred type; subsequent arguments coerce
                                // to that latched type.
                                let mut params = params;
                                let mut pending_latches: Vec<(usize, crate::catalog::DataType)> =
                                    Vec::new();
                                if let Some(entry) = self.session.sql_prepared_stmts.get(&name) {
                                    for (i, p) in params.iter_mut().enumerate() {
                                        if p.is_null() {
                                            continue;
                                        }
                                        if let Some(Some(latched)) = entry.param_types.get(i) {
                                            match (latched, &*p) {
                                                (
                                                    crate::catalog::DataType::BigInt,
                                                    Datum::String(s),
                                                ) => {
                                                    if let Ok(v) = s.trim().parse::<i64>() {
                                                        *p = Datum::Int(v);
                                                    }
                                                }
                                                (
                                                    crate::catalog::DataType::BigIntUnsigned,
                                                    Datum::String(s),
                                                ) => {
                                                    if let Ok(v) = s.trim().parse::<u64>() {
                                                        *p = Datum::UnsignedInt(v);
                                                    }
                                                }
                                                (
                                                    crate::catalog::DataType::Double,
                                                    Datum::String(s),
                                                ) => {
                                                    if let Ok(v) = s.trim().parse::<f64>() {
                                                        if v.is_finite() {
                                                            *p = Datum::Float(v);
                                                        }
                                                    }
                                                }
                                                (
                                                    crate::catalog::DataType::Decimal { .. },
                                                    Datum::String(_),
                                                ) => {
                                                    if let Ok(d) =
                                                        crate::executor::eval::eval_cast(p, latched)
                                                    {
                                                        *p = d;
                                                    }
                                                }
                                                _ => {}
                                            }
                                        } else {
                                            let inferred = match p {
                                                Datum::Int(_) => {
                                                    Some(crate::catalog::DataType::BigInt)
                                                }
                                                Datum::UnsignedInt(_) => {
                                                    Some(crate::catalog::DataType::BigIntUnsigned)
                                                }
                                                Datum::Float(_) => {
                                                    Some(crate::catalog::DataType::Double)
                                                }
                                                Datum::Decimal { scale, .. } => {
                                                    Some(crate::catalog::DataType::Decimal {
                                                        precision: 38,
                                                        scale: *scale,
                                                    })
                                                }
                                                Datum::String(_) => {
                                                    Some(crate::catalog::DataType::Text)
                                                }
                                                Datum::Json(_) => {
                                                    Some(crate::catalog::DataType::Json)
                                                }
                                                _ => None,
                                            };
                                            if let Some(dt) = inferred {
                                                pending_latches.push((i, dt));
                                            }
                                        }
                                    }
                                }
                                let param_count = params.len();
                                let bound_params: Arc<[Datum]> = if params.is_empty() {
                                    crate::executor::exec_expr::empty_params()
                                } else {
                                    Arc::from(params)
                                };
                                let ok = self
                                    .execute_sql_prepared_stmt(&sql_text, &stmt, bound_params)
                                    .await?;
                                if ok && !pending_latches.is_empty() {
                                    if let Some(entry) =
                                        self.session.sql_prepared_stmts.get_mut(&name)
                                    {
                                        if entry.param_types.len() < param_count {
                                            entry.param_types.resize(param_count, None);
                                        }
                                        for (idx, dt) in pending_latches {
                                            if entry.param_types[idx].is_none() {
                                                entry.param_types[idx] = Some(dt);
                                            }
                                        }
                                    }
                                }
                                return Ok(Some(()));
                            }
                        }
                        let values: Vec<_> = {
                            let user_vars = self.session.user_variables();
                            let user_vars = user_vars.read();
                            vars.iter().map(|var| user_vars.get(var).cloned()).collect()
                        };
                        crate::executor::procedure::bind_placeholders(&sql_text, &values)
                    };
                    return self.handle_query(&final_sql).await.map(|_| Some(()));
                }
                Some(Ok(SqlPsCommand::Deallocate(name))) => {
                    if self.session.sql_prepared_stmts.remove(&name).is_some() {
                        self.send_ok().await?;
                    } else {
                        self.send_error(
                            codes::ER_UNKNOWN_STMT_HANDLER,
                            states::GENERAL_ERROR,
                            &format!(
                                "Unknown prepared statement handler ({name}) given to \
                                 DEALLOCATE PREPARE"
                            ),
                        )
                        .await?;
                    }
                    return Ok(Some(()));
                }
            }
        }

        Ok(None)
    }

    /// Read the active `sql_auto_is_null` last-insert-id rewrite target, shared
    /// between direct queries and SQL `PREPARE`/`EXECUTE`.
    fn current_sql_auto_is_null_id(&self) -> Option<u64> {
        use crate::sql::{SysVar, SysVarScope};
        let enabled = matches!(
            self.read_sysvar(SysVarScope::Session, SysVar::SqlAutoIsNull),
            Datum::Int(1) | Datum::UnsignedInt(1) | Datum::Bool(true)
        );
        if enabled {
            match self.session.get_user_variable("__sys_last_insert_id") {
                Datum::Int(i) if i > 0 => Some(i as u64),
                Datum::UnsignedInt(u) if u > 0 => Some(u),
                _ => None,
            }
        } else {
            None
        }
    }

    /// Execute a SQL `PREPARE`/`EXECUTE` statement with real bound parameters
    /// in text-protocol mode (preserving `?` column headers and typed values).
    /// Returns `Ok(true)` if planning, authorization, and execution succeeded.
    fn execute_sql_prepared_stmt<'a>(
        &'a mut self,
        sql_text: &'a str,
        parsed_stmt: &'a sqlparser::ast::Statement,
        bound_params: Arc<[Datum]>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ProtocolResult<bool>> + Send + 'a>>
    {
        Box::pin(async move {
            type Planned = (
                Arc<crate::executor::exec_expr::CompiledPlan>,
                Arc<[crate::sql::PrivilegeRequirement]>,
                PlanUse,
                Vec<crate::sql::DiagnosticCondition>,
            );
            let plan_result: Result<Planned, PlanError> = (|| {
                let temp_map = self.temp.table_defs_snapshot();
                let catalog_guard = self.catalog.read();
                let sql_auto_is_null_id = self.current_sql_auto_is_null_id();

                let resolver = Resolver::new_with_placeholders(&catalog_guard)
                    .for_session(temp_map.as_ref(), self.session.database.clone())
                    .with_connection_collation(self.session.collation_connection)
                    .with_sql_mode(self.session.sql_mode())
                    .with_sql_auto_is_null_id(sql_auto_is_null_id)
                    .with_routine_locals(self.routine_locals.as_ref())
                    .with_raw_sql(sql_text);
                let resolved = resolver
                    .resolve(parsed_stmt.clone())
                    .map_err(PlanError::Sql)?;
                let resolve_warnings = resolver.take_warnings();
                let plan_use = PlanUse::of(&resolver, &catalog_guard);

                let required_privileges: Arc<[crate::sql::PrivilegeRequirement]> = self
                    .extract_required_privileges(&resolved, &catalog_guard)
                    .into();

                TypeChecker::check_with_mode(&resolved, self.session.sql_mode())
                    .map_err(PlanError::Sql)?;

                let logical = LogicalPlanBuilder::build(resolved).map_err(PlanError::Planner)?;

                let optimized =
                    Optimizer::with_collation(self.session.collation_connection).optimize(logical);

                let physical =
                    PhysicalPlanner::plan_with_temp(optimized, &catalog_guard, temp_map.as_ref())
                        .map_err(PlanError::Planner)?;
                let compiled = Arc::new(
                    crate::executor::exec_expr::CompiledPlan::compile_with_collation(
                        physical,
                        self.session.collation_connection,
                    ),
                );
                Ok((compiled, required_privileges, plan_use, resolve_warnings))
            })();

            let (compiled, required_privileges, plan_use, resolve_warnings) = match plan_result {
                Ok(p) => p,
                Err(PlanError::Sql(e)) => {
                    self.send_sql_error(&e).await?;
                    return Ok(false);
                }
                Err(PlanError::Planner(e)) => {
                    self.send_planner_error(&e).await?;
                    return Ok(false);
                }
            };

            let auth = match self.authorize_requirements(&required_privileges) {
                Ok(a) => a,
                Err(e) => {
                    self.send_authz_error(&e).await?;
                    return Ok(false);
                }
            };

            for diag in &resolve_warnings {
                if self.rows_as_ok && diag.code == 1287 {
                    continue;
                }
                self.session
                    .push_diagnostic(diag.level, diag.code, &diag.sqlstate, &diag.message);
            }

            match self
                .run_compiled_plan(&auth, &compiled, Arc::clone(&bound_params), plan_use)
                .await?
            {
                Ran::Done => Ok(true),
                Ran::Stale => {
                    self.session.clear_warnings();
                    self.execute_sql_prepared_stmt(sql_text, parsed_stmt, bound_params)
                        .await
                }
            }
        })
    }

    /// Execute `GET [CURRENT | STACKED] DIAGNOSTICS ...`.
    async fn handle_get_diagnostics(
        &mut self,
        parsed: Result<crate::sql::diagnostics::GetDiagnosticsStmt, String>,
    ) -> ProtocolResult<()> {
        use crate::sql::diagnostics::{DiagnosticsCondNumber, GetDiagnosticsKind};
        let stmt = match parsed {
            Ok(s) => s,
            Err(msg) => {
                return self
                    .send_error(codes::ER_PARSE_ERROR, states::SYNTAX_ERROR, &msg)
                    .await;
            }
        };
        if stmt.stacked {
            return self
                .send_error(
                    1904,
                    "0Z002",
                    "Stacked diagnostics accessed without active handler",
                )
                .await;
        }
        match stmt.kind {
            GetDiagnosticsKind::Statement(items) => {
                let number = self.session.diagnostics.conditions().len() as i64;
                let row_count = self
                    .session
                    .user_variables()
                    .read()
                    .get("__sys_row_count")
                    .cloned()
                    .unwrap_or(Datum::Int(-1));
                for (var_name, item) in items {
                    let val = match item.as_str() {
                        "NUMBER" => Datum::Int(number),
                        "ROW_COUNT" => row_count.clone(),
                        _ => unreachable!("validated by parse_get_diagnostics"),
                    };
                    self.session.set_user_variable(&var_name, val);
                }
            }
            GetDiagnosticsKind::Condition { number, items } => {
                let cond_num: i64 = match number {
                    DiagnosticsCondNumber::Literal(n) => n,
                    DiagnosticsCondNumber::UserVar(var_name) => {
                        let d = self
                            .session
                            .user_variables()
                            .read()
                            .get(&var_name)
                            .cloned()
                            .unwrap_or(Datum::Null);
                        d.as_int()
                            .or_else(|| match &d {
                                Datum::String(s) => s.trim().parse::<i64>().ok(),
                                _ => None,
                            })
                            .unwrap_or(0)
                    }
                };
                let cond = if cond_num >= 1 {
                    self.session
                        .diagnostics
                        .conditions()
                        .get((cond_num - 1) as usize)
                        .cloned()
                } else {
                    None
                };
                let Some(c) = cond else {
                    self.session.diagnostics.push(
                        crate::sql::DiagnosticLevel::Warning,
                        1758,
                        "35000",
                        "Invalid condition number",
                    );
                    return self.send_ok().await;
                };
                for (var_name, item) in items {
                    let val = match item.as_str() {
                        "MYSQL_ERRNO" => Datum::UnsignedInt(u64::from(c.code)),
                        "MESSAGE_TEXT" => Datum::String(c.message.clone()),
                        "RETURNED_SQLSTATE" => Datum::String(c.sqlstate.clone()),
                        "CLASS_ORIGIN" | "SUBCLASS_ORIGIN" => Datum::String("ISO 9075".to_string()),
                        "CONSTRAINT_CATALOG" | "CONSTRAINT_SCHEMA" | "CONSTRAINT_NAME"
                        | "CATALOG_NAME" | "SCHEMA_NAME" | "TABLE_NAME" | "COLUMN_NAME"
                        | "CURSOR_NAME" => Datum::String(String::new()),
                        _ => unreachable!("validated by parse_get_diagnostics"),
                    };
                    self.session.set_user_variable(&var_name, val);
                }
            }
        }
        self.send_ok().await
    }

    /// Try to handle USE database command via SQL
    ///
    /// Returns Some(()) if handled, None if not a USE command.
    async fn try_handle_use_command(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        let sql_trimmed = sql.trim();
        if sql_trimmed.len() < 4 || !sql_trimmed.as_bytes()[..4].eq_ignore_ascii_case(b"USE ") {
            return Ok(None);
        }

        // Extract database name (strip quotes if present)
        let raw_arg = sql_trimmed[4..].trim().trim_end_matches(';').trim();
        let is_quoted = (raw_arg.starts_with('`') && raw_arg.ends_with('`'))
            || (raw_arg.starts_with('\'') && raw_arg.ends_with('\''))
            || (raw_arg.starts_with('"') && raw_arg.ends_with('"'));
        if !is_quoted && raw_arg.contains(char::is_whitespace) {
            return self
                .send_error(
                    codes::ER_SYNTAX_ERROR,
                    states::SYNTAX_ERROR,
                    &format!(
                        "You have an error in your SQL syntax; check the manual that corresponds \
                         to your MySQL server version for the right syntax to use near '{raw_arg}' at line 1"
                    ),
                )
                .await
                .map(|_| Some(()));
        }
        let db_name = raw_arg
            .trim_matches('`')
            .trim_matches('\'')
            .trim_matches('"')
            .to_string();

        if db_name.is_empty() {
            return self
                .send_error(
                    codes::ER_SYNTAX_ERROR,
                    states::SYNTAX_ERROR,
                    "USE requires a database name",
                )
                .await
                .map(|_| Some(()));
        }

        if crate::catalog::info_schema::is_info_schema_db(&db_name) {
            self.session.set_database(Some(
                crate::catalog::info_schema::INFO_SCHEMA_DB.to_string(),
            ));
            return self.send_ok().await.map(Some);
        }

        // Check privilege before revealing whether the database exists (MySQL 1044).
        if let Err(err) = self.authorize_database_access(&db_name) {
            return self
                .send_error(err.code, err.sql_state, &err.message)
                .await
                .map(|_| Some(()));
        }

        // Check if database exists in the catalog
        let exists = {
            let catalog = self.catalog.read();
            catalog.database_exists(&db_name)
        };
        if !exists {
            return self
                .send_error(
                    codes::ER_BAD_DB_ERROR,
                    "42000",
                    &format!("Unknown database '{}'", db_name),
                )
                .await
                .map(|_| Some(()));
        }

        self.session.set_database(Some(db_name));
        self.send_ok().await.map(Some)
    }

    /// The open connections this session may see, as rows of
    /// `SHOW PROCESSLIST`, with `info` shaping each statement's text. An
    /// account sees its own connections (`user@host`); `PROCESS` or `SUPER`
    /// sees every connection.
    fn processlist_rows(
        &mut self,
        info: impl Fn(&str) -> String,
    ) -> Vec<crate::executor::row::Row> {
        let can_see_all = self
            .session
            .effective_privileges(&self.acl_store)
            .can_see_all_processes();
        let account = self.session.account.clone();
        self.connections
            .processes(account.as_ref(), can_see_all)
            .iter()
            .map(|p| p.row(&info))
            .collect()
    }

    /// Return the session's effective privileges for `information_schema`
    /// row filtering, or `None` if `plan_use` does not touch `information_schema`
    /// (zero cost on normal queries).
    fn info_schema_privileges(
        &mut self,
        plan_use: &PlanUse,
    ) -> Option<Arc<crate::sql::EffectivePrivileges>> {
        if plan_use.uses_info_schema {
            Some(Arc::new(
                self.session.effective_privileges(&self.acl_store).clone(),
            ))
        } else {
            None
        }
    }

    /// The connections this session may see, for `information_schema.PROCESSLIST`,
    /// or `None` when `plan_use` does not touch `information_schema` (zero overhead
    /// on normal queries).
    fn process_list_for(
        &mut self,
        plan_use: &PlanUse,
    ) -> Option<crate::server::connections::ProcessList> {
        if !plan_use.uses_info_schema {
            return None;
        }
        let can_see_all = self
            .session
            .effective_privileges(&self.acl_store)
            .can_see_all_processes();
        Some(crate::server::connections::ProcessList::new(
            self.connections.clone(),
            self.session.account.clone(),
            can_see_all,
        ))
    }

    /// Snapshot live `performance_schema.{global,session}_{variables,status}` rows
    /// only when the plan actually scans a virtual `performance_schema` table.
    fn perf_schema_for(
        &self,
        plan_use: &PlanUse,
    ) -> Option<Arc<crate::catalog::info_schema::PerfSchemaSnapshot>> {
        if !plan_use.uses_perf_schema {
            return None;
        }
        use crate::executor::row::Row;
        use crate::sql::{SysVar, SysVarScope};

        let mut global_variables = Vec::with_capacity(SysVar::ALL.len());
        let mut session_variables = Vec::with_capacity(SysVar::ALL.len());
        for &var in SysVar::ALL {
            let name = var.sql_name().to_string();
            if var.visible_in_show(true) {
                let val = self.read_sysvar_show(SysVarScope::Global, var);
                global_variables.push(Row::new(vec![
                    Datum::String(name.clone()),
                    Datum::String(val),
                ]));
            }
            if var.visible_in_show(false) {
                let effective_scope = match var.resolve_read_scope(Some(SysVarScope::Session)) {
                    Ok(s) => s,
                    Err(_) => SysVarScope::Global,
                };
                let val = self.read_sysvar_show(effective_scope, var);
                session_variables.push(Row::new(vec![Datum::String(name), Datum::String(val)]));
            }
        }
        let status_rows: Vec<Row> = self
            .collect_status_metrics()
            .into_iter()
            .map(|(k, v)| {
                Row::new(vec![
                    Datum::String(k.to_string()),
                    Datum::String(v.to_string()),
                ])
            })
            .collect();
        Some(Arc::new(crate::catalog::info_schema::PerfSchemaSnapshot {
            global_variables,
            session_variables,
            global_status: status_rows.clone(),
            session_status: status_rows,
        }))
    }

    /// Live server/session status counters shared by `SHOW STATUS` and
    /// `performance_schema.{global,session}_status`.
    fn collect_status_metrics(&self) -> Vec<(&'static str, u64)> {
        let (record_locks, gap_locks, waiting) = self.txn_manager.locks().counts();
        let (metadata_locks, metadata_waiting) = self.txn_manager.metadata_locks().counts();
        let storage = self.mvcc.inner().status();
        let (sort_scan, sort_rows, sort_range, sort_merge_passes) = {
            let vars = self.session.user_variables();
            let r = vars.read();
            let get_u64 = |k: &str| match r.get(k) {
                Some(Datum::Int(n)) if *n >= 0 => *n as u64,
                _ => 0,
            };
            (
                get_u64("__sys_sort_scan"),
                get_u64("__sys_sort_rows"),
                get_u64("__sys_sort_range"),
                get_u64("__sys_sort_merge_passes"),
            )
        };
        let mut rows = vec![
            ("Innodb_page_size", 16384),
            ("Innodb_row_lock_current_waits", waiting as u64),
            ("Questions", self.session.questions),
            ("Roodb_row_locks", record_locks as u64),
            ("Roodb_gap_locks", gap_locks as u64),
            ("Roodb_metadata_locks", metadata_locks as u64),
            ("Roodb_metadata_lock_waits", metadata_waiting as u64),
            ("Roodb_snapshots", storage.snapshots),
            ("Roodb_history_length", storage.history),
            ("Roodb_tombstones", storage.tombstones),
            ("Roodb_tombstone_compactions", storage.tombstone_compactions),
            ("Sort_merge_passes", sort_merge_passes),
            ("Sort_range", sort_range),
            ("Sort_rows", sort_rows),
            ("Sort_scan", sort_scan),
            ("Threads_connected", self.connections.count() as u64),
        ];
        rows.extend(self.raft_node.status_metrics());
        rows.sort_unstable_by_key(|(name, _)| *name);
        rows
    }

    /// Send a result set of `rows` under columns of the given names and types.
    async fn send_typed_result_set(
        &mut self,
        columns: &[(&str, crate::catalog::DataType)],
        rows: Vec<crate::executor::row::Row>,
    ) -> ProtocolResult<()> {
        let columns: Vec<crate::planner::logical::OutputColumn> = columns
            .iter()
            .enumerate()
            .map(
                |(i, (name, data_type))| crate::planner::logical::OutputColumn {
                    id: i,
                    name: (*name).to_string(),
                    data_type: data_type.clone(),
                    nullable: true,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                },
            )
            .collect();
        self.begin_rows(&columns);
        for row in &rows {
            self.put_row(row);
        }
        let status = self.status();
        self.end_rows(status);
        Ok(())
    }

    async fn send_custom_result_set(
        &mut self,
        col_names: &[&str],
        rows: &[Vec<String>],
    ) -> ProtocolResult<()> {
        use crate::catalog::DataType;
        use crate::planner::logical::OutputColumn;

        let columns: Vec<OutputColumn> = col_names
            .iter()
            .enumerate()
            .map(|(i, name)| OutputColumn {
                id: i,
                name: (*name).to_string(),
                data_type: DataType::Varchar(255),
                nullable: true,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
            })
            .collect();

        self.begin_rows(&columns);
        for row_data in rows {
            let row = crate::executor::row::Row::new(
                row_data
                    .iter()
                    .map(|v| crate::executor::datum::Datum::String(v.clone()))
                    .collect(),
            );
            self.put_row(&row);
        }
        let status = self.status();
        self.end_rows(status);
        Ok(())
    }

    /// Try to handle SHOW commands
    ///
    /// Returns Some(()) if handled, None if not a SHOW command.
    async fn try_handle_show_command(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        let sql_trimmed = sql.trim();
        let first_word = sql_trimmed.split_whitespace().next().unwrap_or("");
        if !first_word.eq_ignore_ascii_case("SHOW")
            && !first_word.eq_ignore_ascii_case("DESCRIBE")
            && !first_word.eq_ignore_ascii_case("DESC")
            && !first_word.eq_ignore_ascii_case("EXPLAIN")
        {
            return Ok(None);
        }
        let sql_upper = sql_trimmed.to_uppercase();

        // Extended SHOW commands (SHOW TRIGGERS, SHOW CREATE TRIGGER,
        // SHOW OPEN TABLES, SHOW ENGINE, SHOW PROFILE[S], SHOW EVENTS,
        // SHOW CREATE EVENT, SHOW MASTER/SLAVE/REPLICA/BINLOG ...).
        if let Some(()) = self.try_handle_extra_show(sql_trimmed).await? {
            return Ok(Some(()));
        }

        // SHOW CREATE DATABASE / SCHEMA [IF NOT EXISTS] db
        if sql_upper.starts_with("SHOW CREATE DATABASE ")
            || sql_upper.starts_with("SHOW CREATE SCHEMA ")
        {
            let after_kw = if sql_upper.starts_with("SHOW CREATE DATABASE ") {
                &sql_trimmed["SHOW CREATE DATABASE ".len()..]
            } else {
                &sql_trimmed["SHOW CREATE SCHEMA ".len()..]
            }
            .trim()
            .trim_end_matches(';')
            .trim();
            let (if_not_exists, raw_db) =
                if let Some(rest) = strip_prefix_ci_ws(after_kw, "IF NOT EXISTS") {
                    (true, rest.trim())
                } else {
                    (false, after_kw)
                };
            let db_name = raw_db
                .trim_matches('`')
                .trim_matches('"')
                .trim_matches('\'');
            if !crate::catalog::info_schema::is_info_schema_db(db_name) {
                if let Err(err) = self.authorize_database_access(db_name) {
                    return self.send_authz_error(&err).await.map(Some);
                }
            }
            let col_opt = if crate::catalog::info_schema::is_info_schema_db(db_name) {
                Some((
                    crate::catalog::info_schema::INFO_SCHEMA_DB.to_string(),
                    crate::collation::CollationId::Utf8mb3GeneralCi,
                ))
            } else {
                let catalog = self.catalog.read();
                if catalog.database_exists(db_name) {
                    Some((db_name.to_string(), catalog.database_collation(db_name)))
                } else {
                    None
                }
            };
            return match col_opt {
                Some((db, col)) => {
                    let ine = if if_not_exists {
                        " /*!32312 IF NOT EXISTS*/"
                    } else {
                        ""
                    };
                    let ddl = format!(
                        "CREATE DATABASE{ine} `{db}` /*!40100 DEFAULT CHARACTER SET {} COLLATE {} */ /*!80016 DEFAULT ENCRYPTION='N' */",
                        col.charset().sql_name(),
                        col.sql_name()
                    );
                    self.send_custom_result_set(&["Database", "Create Database"], &[vec![db, ddl]])
                        .await
                        .map(Some)
                }
                None => self
                    .send_error(1049, "42000", &format!("Unknown database '{db_name}'"))
                    .await
                    .map(Some),
            };
        }
        // SHOW DATABASES [LIKE 'pattern']
        if sql_upper.starts_with("SHOW DATABASES") || sql_upper.starts_with("SHOW SCHEMAS") {
            let prefix_len = if sql_upper.starts_with("SHOW DATABASES") {
                "SHOW DATABASES".len()
            } else {
                "SHOW SCHEMAS".len()
            };
            let rest = sql_trimmed[prefix_len..]
                .trim()
                .trim_end_matches(';')
                .trim();
            let like_pattern: Option<String> = strip_prefix_ci_ws(rest, "LIKE")
                .map(|p| p.trim().trim_matches('\'').trim_matches('"').to_string());
            let eff = self.session.effective_privileges(&self.acl_store).clone();
            let databases: Vec<String> = {
                let catalog = self.catalog.read();
                let mut dbs = catalog.list_databases();
                if !dbs
                    .iter()
                    .any(|d| crate::catalog::info_schema::is_info_schema_db(d))
                {
                    dbs.push(crate::catalog::info_schema::INFO_SCHEMA_DB.to_string());
                }
                dbs.sort();
                dbs
            };
            let rows: Vec<Vec<String>> = databases
                .into_iter()
                .filter(|db| eff.can_see_all_databases() || eff.has_any_on_database(db))
                .filter(|db| match &like_pattern {
                    Some(pat) => admin_ddl::like_match_ci(pat, db),
                    None => true,
                })
                .map(|db| vec![db])
                .collect();
            let col_header = match &like_pattern {
                Some(pat) => format!("Database ({pat})"),
                None => "Database".to_string(),
            };
            self.send_custom_result_set(&[col_header.as_str()], &rows)
                .await
                .map(Some)
        }
        // SHOW [FULL] TABLES [{FROM | IN} db] [LIKE 'pattern']
        else if sql_upper == "SHOW TABLES"
            || sql_upper.starts_with("SHOW TABLES;")
            || sql_upper.starts_with("SHOW TABLES ")
            || sql_upper == "SHOW FULL TABLES"
            || sql_upper.starts_with("SHOW FULL TABLES;")
            || sql_upper.starts_with("SHOW FULL TABLES ")
        {
            let full = sql_upper.starts_with("SHOW FULL TABLES");
            let prefix_len = if full {
                "SHOW FULL TABLES".len()
            } else {
                "SHOW TABLES".len()
            };
            let rest = sql_trimmed[prefix_len..]
                .trim()
                .trim_end_matches(';')
                .trim();
            let rest_upper = rest.to_uppercase();
            let (db, tail_after_db) = if let Some(after_kw) = rest_upper
                .strip_prefix("FROM ")
                .or_else(|| rest_upper.strip_prefix("IN "))
            {
                let kw_len = rest.len() - after_kw.len();
                let (tok, after_tok) = extract_object_token(&rest[kw_len..]);
                let db_name = tok
                    .trim_matches('`')
                    .trim_matches('\'')
                    .trim_matches('"')
                    .to_string();
                if !crate::catalog::info_schema::is_info_schema_db(&db_name) {
                    if let Err(err) = self.authorize_database_access(&db_name) {
                        return self.send_authz_error(&err).await.map(Some);
                    }
                    if !self.catalog.read().database_exists(&db_name) {
                        return self
                            .send_error(
                                codes::ER_BAD_DB_ERROR,
                                states::SYNTAX_ERROR,
                                &format!("Unknown database '{db_name}'"),
                            )
                            .await
                            .map(|_| Some(()));
                    }
                }
                (db_name, after_tok.trim())
            } else if let Some(db) = self.session.database.clone() {
                (db, rest)
            } else {
                return Err(ProtocolError::Sql(crate::sql::SqlError::NoDatabaseSelected));
            };
            let like_pattern = extract_leading_like_pattern(tail_after_db);

            let mut entries: Vec<(String, &'static str)> =
                if crate::catalog::info_schema::is_info_schema_db(&db) {
                    crate::catalog::info_schema::InfoSchemaTable::all()
                        .iter()
                        .map(|vt| (vt.sql_name().to_string(), "SYSTEM VIEW"))
                        .collect()
                } else {
                    let eff = self.session.effective_privileges(&self.acl_store).clone();
                    let catalog = self.catalog.read();
                    let mut list: Vec<(String, &'static str)> = catalog
                        .get_tables_in_database(&db)
                        .into_iter()
                        .filter(|t| eff.has_any_on_table(&db, t))
                        .map(|t| (t, "BASE TABLE"))
                        .collect();
                    list.extend(
                        catalog
                            .get_views_in_database(&db)
                            .into_iter()
                            .filter(|v| eff.has_any_on_table(&db, v))
                            .map(|v| (v, "VIEW")),
                    );
                    list
                };
            if let Some(ref pat) = like_pattern {
                entries.retain(|(name, _)| {
                    crate::collation::CollationId::Utf8mb40900AiCi.like_match(name, pat, '\\')
                });
            }
            entries.sort_by(|a, b| a.0.cmp(&b.0));

            let col_name = if let Some(ref pat) = like_pattern {
                format!("Tables_in_{db} ({pat})")
            } else {
                format!("Tables_in_{db}")
            };
            if full {
                let rows: Vec<Vec<String>> = entries
                    .into_iter()
                    .map(|(t, kind)| vec![t, kind.to_string()])
                    .collect();
                self.send_custom_result_set(&[&col_name, "Table_type"], &rows)
                    .await
                    .map(Some)
            } else {
                let rows: Vec<Vec<String>> = entries.into_iter().map(|(t, _)| vec![t]).collect();
                self.send_custom_result_set(&[&col_name], &rows)
                    .await
                    .map(Some)
            }
        }
        // DESCRIBE / DESC / EXPLAIN table / SHOW [FULL] {COLUMNS | FIELDS} {FROM | IN} [db.]t [{FROM | IN} db] [LIKE 'pat']
        else if let Some((raw_table, trailing, full)) =
            parse_describe_target(sql_trimmed, &sql_upper)
        {
            // Optional trailing `{FROM | IN} db` (for SHOW COLUMNS FROM t FROM db)
            let trailing_trimmed = trailing.trim().trim_end_matches(';').trim();
            let trailing_upper = trailing_trimmed.to_uppercase();
            let (db_override, tail_after_db) = if let Some(after_kw) = trailing_upper
                .strip_prefix("FROM ")
                .or_else(|| trailing_upper.strip_prefix("IN "))
            {
                let kw_len = trailing_trimmed.len() - after_kw.len();
                let (tok, after_tok) = extract_object_token(&trailing_trimmed[kw_len..]);
                let unquoted = tok.trim_matches('`').trim_matches('\'').trim_matches('"');
                let db_opt = if unquoted.is_empty() {
                    None
                } else {
                    Some(unquoted.to_string())
                };
                (db_opt, after_tok.trim())
            } else {
                (None, trailing_trimmed)
            };
            // Optional column filter: `LIKE 'pat'` (SHOW COLUMNS) or bare col / `'pat'` (DESCRIBE / EXPLAIN)
            let col_filter = extract_leading_like_pattern(tail_after_db).or_else(|| {
                let t = tail_after_db.trim();
                if t.is_empty() || t.to_ascii_uppercase().starts_with("WHERE ") {
                    None
                } else {
                    Some(
                        t.trim_matches('\'')
                            .trim_matches('"')
                            .trim_matches('`')
                            .to_string(),
                    )
                }
            });

            let parts = name_parts(raw_table);
            let table_name = match (parts.as_slice(), db_override) {
                ([bare], Some(db)) => self.table_name_parts(&[db, bare.clone()])?,
                _ => self.table_name_parts(&parts)?,
            };

            // Require any privilege on the table for DESCRIBE / SHOW COLUMNS
            // (except information_schema, performance_schema, and session temporary tables).
            if !crate::catalog::info_schema::is_info_schema_db(&table_name.database)
                && !crate::catalog::info_schema::is_perf_schema_db(&table_name.database)
                && !self.temp.is_temp_table(&table_name)
            {
                if let Err(err) =
                    self.authorize_requirements(&[crate::sql::PrivilegeRequirement::AnyOnTable {
                        database: table_name.database.clone(),
                        table: table_name.table.clone(),
                    }])
                {
                    return self.send_authz_error(&err).await.map(Some);
                }
            }

            let table_def_opt = if let Some(vt) =
                crate::catalog::info_schema::VirtualTable::from_table_name(&table_name)
            {
                Some(vt.to_table_def())
            } else if let Some(temp_def) = self.temp.get_table(&table_name) {
                Some(temp_def)
            } else {
                let (td_opt, vd_opt) = {
                    let catalog = self.catalog.read();
                    (
                        catalog.get_table(&table_name).cloned(),
                        catalog.get_view(&table_name).cloned(),
                    )
                };
                if let Some(td) = td_opt {
                    Some(td)
                } else if let Some(vd) = vd_opt {
                    match self.view_to_describe_table_def(&vd) {
                        Ok(vtd) => Some(vtd),
                        Err(err) => {
                            return self.send_sql_error(&err).await.map(|_| Some(()));
                        }
                    }
                } else {
                    None
                }
            };

            match table_def_opt {
                Some(td) if full => {
                    let mut rows = describe_table_full(&td);
                    if let Some(ref pat) = col_filter {
                        rows.retain(|r| {
                            r.get_opt(0).is_some_and(|d| {
                                crate::collation::CollationId::Utf8mb40900AiCi.like_match(
                                    &d.to_display_string(),
                                    pat,
                                    '\\',
                                )
                            })
                        });
                    }
                    use crate::catalog::DataType;
                    self.send_typed_result_set(
                        &[
                            ("Field", DataType::Varchar(64)),
                            ("Type", DataType::Text),
                            ("Collation", DataType::Varchar(64)),
                            ("Null", DataType::Varchar(3)),
                            ("Key", DataType::Varchar(3)),
                            ("Default", DataType::Text),
                            ("Extra", DataType::Varchar(256)),
                            ("Privileges", DataType::Varchar(154)),
                            ("Comment", DataType::Text),
                        ],
                        rows,
                    )
                    .await
                    .map(Some)
                }
                Some(td) => {
                    let mut rows = describe_table(&td);
                    if let Some(ref pat) = col_filter {
                        rows.retain(|r| {
                            r.first().is_some_and(|name| {
                                crate::collation::CollationId::Utf8mb40900AiCi
                                    .like_match(name, pat, '\\')
                            })
                        });
                    }
                    self.send_custom_result_set(
                        &["Field", "Type", "Null", "Key", "Default", "Extra"],
                        &rows,
                    )
                    .await
                    .map(Some)
                }
                None => self
                    .send_error(
                        codes::ER_NO_SUCH_TABLE,
                        states::NO_SUCH_TABLE,
                        &format!("Table '{}' doesn't exist", table_name),
                    )
                    .await
                    .map(|_| Some(())),
            }
        }
        // SHOW WARNINGS [LIMIT [offset,] count]
        else if sql_upper == "SHOW WARNINGS"
            || sql_upper.starts_with("SHOW WARNINGS ")
            || sql_upper.starts_with("SHOW WARNINGS;")
        {
            let tail = &sql_trimmed["SHOW WARNINGS".len()..];
            let (offset, limit) = match crate::sql::parse_show_diagnostics_limit(tail) {
                Ok(v) => v,
                Err(msg) => {
                    return self
                        .send_error(codes::ER_PARSE_ERROR, states::SYNTAX_ERROR, &msg)
                        .await
                        .map(Some);
                }
            };
            let rows: Vec<crate::executor::row::Row> = self
                .session
                .diagnostics
                .slice_conditions(offset, limit)
                .iter()
                .map(|c| {
                    crate::executor::row::Row::new(vec![
                        Datum::String(c.level.as_str().to_string()),
                        Datum::UnsignedInt(u64::from(c.code)),
                        Datum::String(c.message.clone()),
                    ])
                })
                .collect();
            self.send_typed_result_set(
                &[
                    ("Level", crate::catalog::DataType::Varchar(7)),
                    ("Code", crate::catalog::DataType::BigIntUnsigned),
                    ("Message", crate::catalog::DataType::Varchar(512)),
                ],
                rows,
            )
            .await
            .map(Some)
        }
        // SHOW ERRORS [LIMIT [offset,] count]
        else if sql_upper == "SHOW ERRORS"
            || sql_upper.starts_with("SHOW ERRORS ")
            || sql_upper.starts_with("SHOW ERRORS;")
        {
            let tail = &sql_trimmed["SHOW ERRORS".len()..];
            let (offset, limit) = match crate::sql::parse_show_diagnostics_limit(tail) {
                Ok(v) => v,
                Err(msg) => {
                    return self
                        .send_error(codes::ER_PARSE_ERROR, states::SYNTAX_ERROR, &msg)
                        .await
                        .map(Some);
                }
            };
            let rows: Vec<crate::executor::row::Row> = self
                .session
                .diagnostics
                .slice_errors(offset, limit)
                .into_iter()
                .map(|c| {
                    crate::executor::row::Row::new(vec![
                        Datum::String(c.level.as_str().to_string()),
                        Datum::UnsignedInt(u64::from(c.code)),
                        Datum::String(c.message.clone()),
                    ])
                })
                .collect();
            self.send_typed_result_set(
                &[
                    ("Level", crate::catalog::DataType::Varchar(7)),
                    ("Code", crate::catalog::DataType::BigIntUnsigned),
                    ("Message", crate::catalog::DataType::Varchar(512)),
                ],
                rows,
            )
            .await
            .map(Some)
        }
        // SHOW COUNT(*) WARNINGS / SHOW COUNT(*) ERRORS
        else if let Some(is_errors) = Self::parse_show_count_diagnostics(sql_trimmed) {
            let (col_name, count) = if is_errors {
                ("@@session.error_count", self.session.total_error_count())
            } else {
                (
                    "@@session.warning_count",
                    self.session.total_warning_count(),
                )
            };
            let rows = vec![crate::executor::row::Row::new(vec![Datum::Int(
                count as i64,
            )])];
            self.send_typed_result_set(&[(col_name, crate::catalog::DataType::BigInt)], rows)
                .await
                .map(Some)
        }
        // SHOW COLLATION [LIKE 'pattern' | WHERE ...]
        else if sql_upper.starts_with("SHOW COLLATION") {
            let like_pat = extract_show_like_pattern(sql_trimmed);
            let where_charset = extract_show_where_eq(sql_trimmed, "Charset");
            let rows: Vec<Vec<String>> = crate::collation::CollationId::ALL
                .iter()
                .filter(|col| {
                    let name = col.sql_name();
                    let cs = col.charset().sql_name();
                    let like_ok = like_pat.as_deref().is_none_or(|p| {
                        crate::collation::CollationId::DEFAULT.like_match(name, p, '\\')
                    });
                    let cs_ok = where_charset
                        .as_deref()
                        .is_none_or(|want| cs.eq_ignore_ascii_case(want));
                    like_ok && cs_ok
                })
                .map(|col| {
                    vec![
                        col.sql_name().to_string(),
                        col.charset().sql_name().to_string(),
                        col.id().to_string(),
                        if col.is_default_for_charset() {
                            "Yes".to_string()
                        } else {
                            String::new()
                        },
                        "Yes".to_string(),
                        col.sortlen().to_string(),
                        col.pad_attribute().to_string(),
                    ]
                })
                .collect();
            self.send_custom_result_set(
                &[
                    "Collation",
                    "Charset",
                    "Id",
                    "Default",
                    "Compiled",
                    "Sortlen",
                    "Pad_attribute",
                ],
                &rows,
            )
            .await
            .map(Some)
        }
        // SHOW CHARACTER SET [LIKE 'pattern']
        else if sql_upper.starts_with("SHOW CHARACTER SET")
            || sql_upper.starts_with("SHOW CHARSET")
        {
            let like_pat = extract_show_like_pattern(sql_trimmed);
            let rows: Vec<Vec<String>> = crate::collation::CharsetId::ALL
                .iter()
                .filter(|cs| {
                    like_pat.as_deref().is_none_or(|p| {
                        crate::collation::CollationId::DEFAULT.like_match(cs.sql_name(), p, '\\')
                    })
                })
                .map(|cs| {
                    vec![
                        cs.sql_name().to_string(),
                        cs.description().to_string(),
                        cs.default_collation().sql_name().to_string(),
                        cs.max_len().to_string(),
                    ]
                })
                .collect();
            self.send_custom_result_set(
                &["Charset", "Description", "Default collation", "Maxlen"],
                &rows,
            )
            .await
            .map(Some)
        }
        // SHOW ENGINES
        else if sql_upper.starts_with("SHOW ENGINES") || sql_upper.starts_with("SHOW STORAGE") {
            let engine_name = crate::executor::eval::effective_storage_engine_from_vars(
                &self.session.user_variables(),
            );
            let rows: Vec<Vec<String>> = vec![vec![
                engine_name,
                "DEFAULT".to_string(),
                "RooDB LSM storage engine".to_string(),
                "YES".to_string(),
                "YES".to_string(),
                "YES".to_string(),
            ]];
            self.send_custom_result_set(
                &[
                    "Engine",
                    "Support",
                    "Comment",
                    "Transactions",
                    "XA",
                    "Savepoints",
                ],
                &rows,
            )
            .await
            .map(Some)
        }
        // SHOW TABLE STATUS [{FROM | IN} db_name] [LIKE 'pattern']
        else if sql_upper == "SHOW TABLE STATUS"
            || sql_upper.starts_with("SHOW TABLE STATUS ")
            || sql_upper.starts_with("SHOW TABLE STATUS;")
        {
            self.execute_show_table_status(sql_trimmed).await.map(Some)
        }
        // SHOW [GLOBAL | SESSION] VARIABLES [LIKE 'pattern' | WHERE ...]
        else if sql_upper.starts_with("SHOW VARIABLES")
            || sql_upper.starts_with("SHOW SESSION VARIABLES")
            || sql_upper.starts_with("SHOW GLOBAL VARIABLES")
        {
            self.execute_show_variables(sql_trimmed).await.map(Some)
        }
        // SHOW [GLOBAL | SESSION] STATUS [LIKE 'pattern']
        else if sql_upper.starts_with("SHOW STATUS")
            || sql_upper.starts_with("SHOW SESSION STATUS")
            || sql_upper.starts_with("SHOW GLOBAL STATUS")
        {
            let status = self.collect_status_metrics();
            // The pattern, if any, is the quoted text after LIKE.
            let pattern = sql_upper.split_once(" LIKE ").map(|(_, p)| {
                p.trim()
                    .trim_end_matches(';')
                    .trim_matches('\'')
                    .to_string()
            });
            let rows: Vec<Vec<String>> = status
                .iter()
                .filter(|(name, _)| {
                    pattern
                        .as_deref()
                        .is_none_or(|p| crate::executor::datum::like_match(&name.to_uppercase(), p))
                })
                .map(|(name, value)| vec![name.to_string(), value.to_string()])
                .collect();
            self.send_custom_result_set(&["Variable_name", "Value"], &rows)
                .await
                .map(Some)
        }
        // SHOW CLUSTER MEMBERS
        else if sql_upper.trim_end_matches(';').trim() == "SHOW CLUSTER MEMBERS" {
            let rows: Vec<Vec<String>> = self
                .raft_node
                .members()
                .into_iter()
                .map(|(id, addr, role)| vec![id.to_string(), addr, role.to_string()])
                .collect();
            self.send_custom_result_set(&["Node_id", "Address", "Role"], &rows)
                .await
                .map(Some)
        }
        // SHOW PROCESSLIST
        else if sql_upper.starts_with("SHOW PROCESSLIST")
            || sql_upper.starts_with("SHOW FULL PROCESSLIST")
        {
            // As in MySQL: without FULL, Info shows the first 100
            // characters of the statement. A user sees their own
            // connections; PROCESS or SUPER sees all.
            let full = sql_upper.starts_with("SHOW FULL");
            use crate::catalog::DataType;
            let rows = self.processlist_rows(|info| {
                if full {
                    info.to_string()
                } else {
                    info.chars().take(100).collect()
                }
            });
            self.send_typed_result_set(
                &[
                    ("Id", DataType::BigIntUnsigned),
                    ("User", DataType::Varchar(32)),
                    ("Host", DataType::Varchar(261)),
                    ("db", DataType::Varchar(64)),
                    ("Command", DataType::Varchar(16)),
                    ("Time", DataType::Int),
                    ("State", DataType::Varchar(64)),
                    ("Info", DataType::Varchar(65535)),
                ],
                rows,
            )
            .await
            .map(Some)
        }
        // SHOW PROCEDURE CODE <name> / SHOW FUNCTION CODE <name>
        // MySQL 8.0 release builds return ER_FEATURE_DISABLED (1289).
        else if sql_upper.starts_with("SHOW PROCEDURE CODE")
            || sql_upper.starts_with("SHOW FUNCTION CODE")
        {
            return self
                .send_error(
                    1289,
                    "HY000",
                    "The 'SHOW PROCEDURE|FUNCTION CODE' feature is disabled; you need MySQL built with '--with-debug' to have it working",
                )
                .await
                .map(Some);
        }
        // SHOW PROCEDURE STATUS [LIKE 'pattern']
        else if sql_upper.starts_with("SHOW PROCEDURE STATUS")
            || sql_upper.starts_with("SHOW FUNCTION STATUS")
        {
            let is_function = sql_upper.starts_with("SHOW FUNCTION");
            // Extract optional LIKE pattern
            let like_pattern = if let Some(idx) = sql_upper.find("LIKE ") {
                let pat_str = sql_trimmed[idx + 5..]
                    .trim()
                    .trim_end_matches(';')
                    .trim_matches('\'');
                Some(pat_str.to_string())
            } else {
                None
            };
            let eff = self.session.effective_privileges(&self.acl_store).clone();
            let can_see_all_routines = eff
                .has_privilege(&RequiredPrivilege::global(Privilege::Super))
                || eff.has_privilege(&RequiredPrivilege::select(
                    crate::catalog::system_tables::SYSTEM_DATABASE,
                    crate::catalog::system_tables::SYSTEM_PROCEDURES,
                ));
            let procs = {
                let catalog = self.catalog.read();
                catalog
                    .list_procedures()
                    .into_iter()
                    .cloned()
                    .collect::<Vec<_>>()
            };
            let mut rows: Vec<Vec<String>> = Vec::new();
            for proc in &procs {
                let proc_is_func = proc.returns_type.is_some();
                if proc_is_func != is_function {
                    continue;
                }
                let kind = if proc_is_func {
                    crate::sql::RoutineKind::Function
                } else {
                    crate::sql::RoutineKind::Procedure
                };
                if !can_see_all_routines
                    && proc.definer != eff.account
                    && !eff.has_any_on_routine(kind, &proc.database, &proc.name)
                {
                    continue;
                }
                if let Some(ref pat) = like_pattern {
                    if !crate::executor::datum::like_match(
                        &proc.name.to_lowercase(),
                        &pat.to_lowercase(),
                    ) {
                        continue;
                    }
                }
                let type_str = if proc_is_func {
                    "FUNCTION"
                } else {
                    "PROCEDURE"
                };
                rows.push(vec![
                    proc.database.clone(),
                    proc.name.clone(),
                    type_str.to_string(),
                    proc.definer.to_string(),
                    "0000-00-00 00:00:00".to_string(),
                    "0000-00-00 00:00:00".to_string(),
                    proc.sql_security.as_str().to_string(),
                    String::new(),
                    "utf8mb4".to_string(),
                    "utf8mb4_general_ci".to_string(),
                    "utf8mb4_general_ci".to_string(),
                ]);
            }
            rows.sort_by(|a, b| a[1].cmp(&b[1]));
            self.send_custom_result_set(
                &[
                    "Db",
                    "Name",
                    "Type",
                    "Definer",
                    "Modified",
                    "Created",
                    "Security_type",
                    "Comment",
                    "character_set_client",
                    "collation_connection",
                    "Database Collation",
                ],
                &rows,
            )
            .await
            .map(Some)
        }
        // SHOW CREATE PROCEDURE [db.]proc_name / SHOW CREATE FUNCTION [db.]func_name
        else if sql_upper.starts_with("SHOW CREATE PROCEDURE ")
            || sql_upper.starts_with("SHOW CREATE FUNCTION ")
        {
            let is_function = sql_upper.starts_with("SHOW CREATE FUNCTION");
            let offset = if is_function {
                "SHOW CREATE FUNCTION ".len()
            } else {
                "SHOW CREATE PROCEDURE ".len()
            };
            let (raw_name, _) = extract_object_token(&sql_trimmed[offset..]);
            let (database, proc_name) = self.routine_name(raw_name)?;
            let kind = if is_function {
                crate::sql::RoutineKind::Function
            } else {
                crate::sql::RoutineKind::Procedure
            };
            let proc_def = {
                let catalog = self.catalog.read();
                catalog
                    .get_procedure(&database, proc_name.as_str())
                    .filter(|def| def.returns_type.is_some() == is_function)
                    .cloned()
            };
            let proc_name = proc_name.as_str();
            // Visibility check for SHOW CREATE PROCEDURE/FUNCTION BEFORE revealing
            // whether the routine exists (prevents routine name enumeration):
            // definer (if present), SELECT on mysql.procedures, SUPER, or routine privilege.
            {
                let allowed = {
                    let eff = self.session.effective_privileges(&self.acl_store);
                    proc_def
                        .as_ref()
                        .is_some_and(|def| def.definer == eff.account)
                        || eff.has_privilege(&RequiredPrivilege::global(Privilege::Super))
                        || eff.has_privilege(&RequiredPrivilege::select(
                            crate::catalog::system_tables::SYSTEM_DATABASE,
                            crate::catalog::system_tables::SYSTEM_PROCEDURES,
                        ))
                        || eff.has_any_on_routine(kind, &database, proc_name)
                };
                if !allowed {
                    let err = crate::sql::AuthzError::routine_access_denied(
                        "SHOW CREATE",
                        &self.session.user,
                        &self.session.client_host,
                        proc_name,
                    );
                    return self.send_authz_error(&err).await.map(Some);
                }
            }
            match proc_def {
                Some(def) => {
                    // Reconstruct CREATE DDL
                    let params_str = def
                        .params
                        .iter()
                        .map(|p| {
                            let mode = match p.mode {
                                crate::catalog::ParamMode::In => "IN",
                                crate::catalog::ParamMode::Out => "OUT",
                                crate::catalog::ParamMode::InOut => "INOUT",
                            };
                            format!("{} {} {}", mode, p.name, p.data_type)
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    let create_ddl = if is_function {
                        let ret = def.returns_type.as_deref().unwrap_or("VARCHAR(255)");
                        format!(
                            "CREATE FUNCTION {}({}) RETURNS {} {}",
                            def.name, params_str, ret, def.body_sql
                        )
                    } else {
                        format!(
                            "CREATE PROCEDURE {}({}) {}",
                            def.name, params_str, def.body_sql
                        )
                    };
                    let (col_name, col_create) = if is_function {
                        ("Function", "Create Function")
                    } else {
                        ("Procedure", "Create Procedure")
                    };
                    let rows = vec![vec![
                        proc_name.to_string(),
                        String::new(),
                        create_ddl,
                        "utf8mb4".to_string(),
                        "utf8mb4_general_ci".to_string(),
                        "utf8mb4_general_ci".to_string(),
                    ]];
                    self.send_custom_result_set(
                        &[
                            col_name,
                            "sql_mode",
                            col_create,
                            "character_set_client",
                            "collation_connection",
                            "Database Collation",
                        ],
                        &rows,
                    )
                    .await
                    .map(Some)
                }
                None => {
                    let kind = if is_function { "FUNCTION" } else { "PROCEDURE" };
                    self.send_error(
                        codes::ER_UNKNOWN_ERROR,
                        states::GENERAL_ERROR,
                        &format!("{} {} does not exist", kind, proc_name),
                    )
                    .await
                    .map(|_| Some(()))
                }
            }
        } else {
            Ok(None)
        }
    }

    /// Try to handle system variable queries (SELECT @@variable)
    ///
    /// Returns Some(()) if handled, None if not a system variable query.
    /// Try to handle SELECT DATABASE() query
    /// Handle unimplemented `performance_schema.*` driver compatibility probes
    /// with empty result sets. Real virtual tables (`global_variables`,
    /// `session_variables`, `global_status`, `session_status`) return `Ok(None)`
    /// so they flow through the full SQL planner via `InfoSchemaScan`.
    async fn try_handle_performance_schema(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        let has_perf = sql
            .as_bytes()
            .windows(18)
            .any(|w| w.eq_ignore_ascii_case(b"PERFORMANCE_SCHEMA"));
        if !has_perf {
            return Ok(None);
        }
        let upper = sql.trim().to_uppercase();
        if !upper.contains("PERFORMANCE_SCHEMA.") {
            return Ok(None);
        }
        // Check every `PERFORMANCE_SCHEMA.<ident>` occurrence: if all referenced
        // tables are implemented virtual PerfSchemaTables, let the real SQL
        // planner/executor handle the query.
        let mut rest = upper.as_str();
        let mut saw_any = false;
        let mut all_virtual = true;
        while let Some(pos) = rest.find("PERFORMANCE_SCHEMA.") {
            saw_any = true;
            let after = &rest[pos + "PERFORMANCE_SCHEMA.".len()..];
            let trimmed = after.trim_start();
            let tbl = if let Some(quoted) = trimmed.strip_prefix('`') {
                quoted.split('`').next().unwrap_or("")
            } else {
                trimmed
                    .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .next()
                    .unwrap_or("")
            };
            if crate::catalog::info_schema::PerfSchemaTable::from_name(tbl).is_none() {
                all_virtual = false;
                break;
            }
            rest = after;
        }
        if saw_any && all_virtual {
            return Ok(None);
        }
        self.send_custom_result_set(&["VARIABLE_NAME", "VARIABLE_VALUE"], &[])
            .await
            .map(Some)
    }

    // DATABASE() is handled by the eval pipeline via __sys_database user variable.
    // No special intercept needed.

    /// `SET @a = expr [, @b = expr ...]`: carried out as the query
    /// `SELECT @a := expr, @b := expr` whose result set is reported as an
    /// OK. The expressions are evaluated in order, each seeing the
    /// assignments before it, in the session's transaction and with its
    /// temporary tables, as any query; an expression that fails fails the
    /// statement.
    async fn handle_set_user_variable(&mut self, sql: &str) -> ProtocolResult<()> {
        let Some(query) = Self::user_variable_assignments_as_query(sql) else {
            return self.send_ok().await;
        };
        self.rows_as_ok = true;
        let result = self.handle_query(&query).await;
        self.rows_as_ok = false;
        result
    }

    /// The query that carries out `SET @a = expr, ...`: `SELECT @a :=
    /// expr, ...`. Assignments to other than user variables in the list are
    /// left out; `None` if none is left.
    fn user_variable_assignments_as_query(sql: &str) -> Option<String> {
        let trimmed = sql.trim().trim_end_matches(';');
        let rest = trimmed
            .get(..4)
            .filter(|set| set.eq_ignore_ascii_case("SET "))
            .map(|_| trimmed[4..].trim())?;
        let mut items = Vec::new();
        for assignment in Self::split_set_assignments(rest) {
            let assignment = assignment.trim();
            let Some(name) = assignment.strip_prefix('@') else {
                continue;
            };
            if name.starts_with('@') {
                continue;
            }
            // The name, plain or quoted, then `=` or `:=`.
            let name_end = 1 + Self::quoted_prefix_len(name).unwrap_or_else(|| {
                name.find(|c: char| c == '=' || c == ':' || c.is_whitespace())
                    .unwrap_or(name.len())
            });
            let after = assignment[name_end..].trim_start();
            let Some(value) = after.strip_prefix(":=").or_else(|| after.strip_prefix('=')) else {
                continue;
            };
            items.push(format!("{} := {}", &assignment[..name_end], value.trim()));
        }
        (!items.is_empty()).then(|| format!("SELECT {}", items.join(", ")))
    }

    /// The length of the quoted text `s` starts with (`'...'`, `"..."` or
    /// `` `...` ``, a doubled quote and, in a string, a backslash escape
    /// within it); `None` if `s` does not start with a quote or the quote
    /// is not closed.
    fn quoted_prefix_len(s: &str) -> Option<usize> {
        let bytes = s.as_bytes();
        let quote = *bytes.first().filter(|b| matches!(b, b'\'' | b'"' | b'`'))?;
        let mut i = 1;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'\\' && quote != b'`' {
                i += 2;
            } else if b == quote {
                if bytes.get(i + 1) == Some(&quote) {
                    i += 2;
                } else {
                    return Some(i + 1);
                }
            } else {
                i += 1;
            }
        }
        None
    }

    /// Split a SET assignment list at top-level commas, respecting
    /// parentheses, strings and quoted names.
    fn split_set_assignments(s: &str) -> Vec<&str> {
        let mut parts = Vec::new();
        let mut depth = 0u32;
        let mut start = 0;
        let bytes = s.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            match bytes[i] {
                b'\'' | b'"' | b'`' => {
                    i += Self::quoted_prefix_len(&s[i..]).unwrap_or(bytes.len() - i);
                    continue;
                }
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                b',' if depth == 0 => {
                    parts.push(&s[start..i]);
                    start = i + 1;
                }
                _ => {}
            }
            i += 1;
        }
        if start < s.len() {
            parts.push(&s[start..]);
        }
        parts
    }

    /// Resolve an optional explicit `DEFINER = ...` clause, checking
    /// `SUPER` / `SET_USER_ID` (error 1227) when specifying an account other
    /// than `CURRENT_USER()`.
    fn resolve_and_check_definer(
        &mut self,
        opt_definer: Option<crate::sql::acl_stmt::AccountRef>,
    ) -> Result<crate::sql::AccountId, crate::sql::AuthzError> {
        let caller = self
            .session
            .account
            .clone()
            .unwrap_or_else(|| crate::sql::AccountId::with_any_host(&self.session.user));
        let Some(ref_acc) = opt_definer else {
            return Ok(caller);
        };
        let target = self.resolve_account_ref(&ref_acc);
        if target != caller
            && !self
                .session
                .effective_privileges(&self.acl_store)
                .can_set_definer()
        {
            return Err(crate::sql::AuthzError::specific_privilege_denied(
                "SUPER or SET_USER_ID",
            ));
        }
        Ok(target)
    }

    // ============ View Handlers (Raft-persisted) ============

    /// Build a synthetic `TableDef` describing a view's output columns for
    /// `DESCRIBE view`, `EXPLAIN view`, and `SHOW [FULL] COLUMNS FROM view`.
    fn view_to_describe_table_def(
        &self,
        vd: &crate::catalog::ViewDef,
    ) -> crate::sql::SqlResult<crate::catalog::TableDef> {
        let view_stmt = crate::sql::Parser::parse_one(&vd.query_sql)?;
        let catalog = self.catalog.read();
        let resolver = crate::sql::Resolver::new(&catalog)
            .for_session(None, Some(vd.name.database.clone()))
            .with_connection_collation(self.session.collation_connection);
        let resolved = resolver.resolve(view_stmt).map_err(|e| match e {
            crate::sql::SqlError::TableNotFound(_)
            | crate::sql::SqlError::ColumnNotFound(_)
            | crate::sql::SqlError::Mysql { code: 1356, .. } => crate::sql::SqlError::mysql(
                1356,
                "HY000",
                format!(
                    "View '{}' references invalid table(s) or column(s) or function(s) or \
                     definer/invoker of view lack rights to use them",
                    vd.name
                ),
            ),
            other => other,
        })?;
        let out_cols = match resolved {
            crate::planner::logical::ResolvedStatement::Select(s) => {
                crate::planner::logical::ResolvedQuery::Select(Box::new(s))
                    .output_columns_meta(self.session.collation_connection)
            }
            crate::planner::logical::ResolvedStatement::Union(u) => {
                crate::planner::logical::ResolvedQuery::Union(u)
                    .output_columns_meta(self.session.collation_connection)
            }
            _ => Vec::new(),
        };
        if !vd.columns.is_empty() && vd.columns.len() != out_cols.len() {
            return Err(crate::sql::SqlError::mysql(
                1353,
                "HY000",
                "In definition of view, derived table or common table expression, \
                 SELECT list and column names list have different column counts",
            ));
        }
        let mut td = crate::catalog::TableDef::new(&vd.name);
        for (i, (oc_name, data_type, nullable, collation)) in out_cols.into_iter().enumerate() {
            let name = vd.columns.get(i).cloned().unwrap_or(oc_name);
            let mut cdef = crate::catalog::ColumnDef::new(name, data_type.clone())
                .nullable(nullable)
                .collation(collation);
            if matches!(data_type, crate::catalog::DataType::BigIntUnsigned) {
                cdef.type_meta.unsigned = true;
            }
            td = td.column(cdef);
        }
        Ok(td)
    }

    /// Handle CREATE VIEW with Raft persistence.
    /// Checks privileges BEFORE taking any metadata lock, validates the view
    /// query, then persists to `mysql.views` via Raft.
    #[allow(clippy::too_many_arguments)]
    async fn handle_create_view_raft(
        &mut self,
        view_name: &str,
        columns: Vec<String>,
        query_sql: &str,
        or_replace: bool,
        opt_definer: Option<crate::sql::acl_stmt::AccountRef>,
        opt_security: Option<crate::sql::SqlSecurity>,
        check_option: crate::catalog::ViewCheckOption,
    ) -> ProtocolResult<()> {
        use crate::catalog::system_tables::{view_def_to_row, SYSTEM_VIEWS};
        use crate::catalog::ViewDef;

        let view_name = self.table_name(view_name)?;
        if crate::catalog::info_schema::is_info_schema_db(&view_name.database) {
            return self
                .send_error(
                    1044,
                    "42000",
                    "Access denied for user to database 'information_schema'",
                )
                .await;
        }
        if crate::catalog::system_tables::is_system_table(&view_name) {
            return self
                .send_error(
                    3554,
                    "HY000",
                    &format!(
                        "Access to data dictionary table '{}' is rejected.",
                        view_name
                    ),
                )
                .await;
        }
        if view_name.table.chars().count() > 64 {
            return self
                .send_error(
                    1059,
                    "42000",
                    &format!("Identifier name '{}' is too long", view_name.table),
                )
                .await;
        }
        // MySQL 8.0 error 1351: a view's SELECT cannot reference user variables (@v)
        // or system variables (@@v) when parsed as a bare variable reference.
        if query_sql_contains_variable_ref(query_sql) {
            return self
                .send_error(
                    1351,
                    states::GENERAL_ERROR,
                    "View's SELECT contains a variable or parameter",
                )
                .await;
        }
        let definer = match self.resolve_and_check_definer(opt_definer) {
            Ok(d) => d,
            Err(e) => return self.send_authz_error(&e).await,
        };
        let sql_security = opt_security.unwrap_or(crate::sql::SqlSecurity::Definer);

        // Parse and resolve view query to extract required SELECT privileges
        // BEFORE acquiring any metadata lock.
        let view_stmt = match crate::sql::Parser::parse_one(query_sql) {
            Ok(stmt) => stmt,
            Err(e) => {
                return self
                    .send_error(
                        codes::ER_PARSE_ERROR,
                        states::SYNTAX_ERROR,
                        &format!("Invalid view query: {}", e),
                    )
                    .await;
            }
        };

        let mut reqs: Vec<crate::sql::PrivilegeRequirement> =
            vec![RequiredPrivilege::create_view(&view_name.database, &view_name.table).into()];
        if or_replace {
            reqs.push(RequiredPrivilege::drop_table(&view_name.database, &view_name.table).into());
        }
        // Validate explicit view column list for duplicate names (MySQL 1060).
        if !columns.is_empty() {
            let mut seen = std::collections::HashSet::new();
            for col_name in &columns {
                if !seen.insert(col_name.to_ascii_lowercase()) {
                    return self
                        .send_error(
                            1060,
                            "42S21",
                            &format!("Duplicate column name '{col_name}'"),
                        )
                        .await;
                }
            }
        }
        let view_check = {
            let temp_map = self.temp.table_defs_snapshot();
            let catalog = self.catalog.read();
            let resolver = crate::sql::Resolver::new(&catalog)
                .for_session(temp_map.as_ref(), self.session.database.clone());
            let res = resolver.resolve(view_stmt.clone());
            if let Some(temp) = resolver.first_temp_table() {
                Err(Err(temp))
            } else {
                match res {
                    Ok(resolved) => {
                        if check_option != crate::catalog::ViewCheckOption::None
                            && !resolver.is_view_query_updatable(&view_stmt, &resolved)
                        {
                            Err(Ok(crate::sql::SqlError::mysql(
                                1368,
                                "HY000",
                                format!(
                                    "CHECK OPTION on non-updatable view '{}.{}'",
                                    view_name.database, view_name.table
                                ),
                            )))
                        } else if !columns.is_empty() {
                            let query_col_count = match &resolved {
                                crate::planner::logical::ResolvedStatement::Select(s) => {
                                    s.columns.len()
                                }
                                crate::planner::logical::ResolvedStatement::Union(u) => {
                                    u.left.leftmost_select().columns.len()
                                }
                                _ => 0,
                            };
                            if query_col_count != columns.len() {
                                Err(Ok(crate::sql::SqlError::mysql(
                                    1353,
                                    "HY000",
                                    "In definition of view, derived table or common table expression, \
                                     SELECT list and column names list have different column counts",
                                )))
                            } else {
                                reqs.extend(self.extract_required_privileges(&resolved, &catalog));
                                Ok(())
                            }
                        } else {
                            reqs.extend(self.extract_required_privileges(&resolved, &catalog));
                            Ok(())
                        }
                    }
                    Err(e) => Err(Ok(e)),
                }
            }
        };

        // Check privileges BEFORE acquiring MDL (unprivileged caller must never block others).
        let auth = match self.authorize_requirements(&reqs) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        match view_check {
            Ok(()) => {}
            Err(Err(temp)) => {
                return self
                    .send_error(
                        1352,
                        states::GENERAL_ERROR,
                        &format!("View's SELECT refers to a temporary table '{temp}'"),
                    )
                    .await;
            }
            Err(Ok(e)) => {
                return self.send_sql_error(&e).await;
            }
        }

        if !self
            .begin_schema_change(&auth, self.object_change(&view_name))
            .await?
        {
            return Ok(());
        }

        // Check if view or base table already exists under this name
        let (view_exists, table_exists) = {
            let catalog = self.catalog.read();
            (
                catalog.view_exists(&view_name),
                catalog.table_exists(&view_name),
            )
        };

        if table_exists {
            if or_replace {
                return self
                    .send_error(
                        1347,
                        states::GENERAL_ERROR,
                        &format!("'{}.{}' is not VIEW", view_name.database, view_name.table),
                    )
                    .await;
            }
            return self
                .send_error(
                    1050,
                    states::TABLE_EXISTS,
                    &format!("Table '{}' already exists", view_name.table),
                )
                .await;
        }

        if view_exists && !or_replace {
            return self
                .send_error(
                    1050,
                    states::TABLE_EXISTS,
                    &format!("Table '{}' already exists", view_name.table),
                )
                .await;
        }

        // If replacing, delete old row first
        let mut changes = Vec::new();
        if view_exists && or_replace {
            if let Some(delete_change) = self.find_view_row_for_delete(&view_name).await? {
                changes.push(delete_change);
            }
        }

        // Insert new row into system.views
        let view_def = ViewDef {
            name: view_name.clone(),
            query_sql: query_sql.to_string(),
            columns,
            definer,
            sql_security,
            check_option,
        };

        // The view's row, under its name.
        changes.push(crate::catalog::store::insert_row(
            SYSTEM_VIEWS,
            &view_def_to_row(&view_def),
        ));

        let changeset = ChangeSet::new_with_changes(changes);
        match self.raft_node.propose_changes(changeset).await {
            Ok(()) => self.send_ok().await,
            Err(e) => {
                self.send_error(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    &format!("Failed to create view: {}", e),
                )
                .await
            }
        }
    }

    /// Handle DROP VIEW with Raft persistence.
    async fn handle_drop_view_raft(
        &mut self,
        names: &[String],
        if_exists: bool,
    ) -> ProtocolResult<()> {
        let mut changeset = ChangeSet::new();

        let mut locks = Vec::new();
        let mut reqs: Vec<crate::sql::PrivilegeRequirement> = Vec::new();
        for raw_name in names {
            let view_name = self.table_name(raw_name)?;
            reqs.push(RequiredPrivilege::drop_table(&view_name.database, &view_name.table).into());
            locks.extend(self.object_change(&view_name));
        }
        // Check DROP privileges BEFORE acquiring any metadata lock.
        let auth = match self.authorize_requirements(&reqs) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };
        if !self.begin_schema_change(&auth, locks).await? {
            return Ok(());
        }

        for raw_name in names {
            let view_name = self.table_name(raw_name)?;

            let exists = {
                let catalog = self.catalog.read();
                catalog.view_exists(&view_name)
            };

            if !exists {
                if if_exists {
                    self.session.push_diagnostic(
                        crate::sql::DiagnosticLevel::Note,
                        1051,
                        "42S02",
                        format!("Unknown table '{view_name}'"),
                    );
                    continue;
                }
                return self
                    .send_error(1051, "42S02", &format!("Unknown table '{view_name}'"))
                    .await;
            }

            if let Some(delete_change) = self.find_view_row_for_delete(&view_name).await? {
                changeset.push(delete_change);
            }
        }

        if !changeset.changes.is_empty() {
            match self.raft_node.propose_changes(changeset).await {
                Ok(()) => self.send_ok().await,
                Err(e) => {
                    self.send_error(
                        codes::ER_UNKNOWN_ERROR,
                        states::GENERAL_ERROR,
                        &format!("Failed to drop view: {}", e),
                    )
                    .await
                }
            }
        } else {
            self.send_ok().await
        }
    }

    /// Scan system.views for a row matching the given view name and return a delete RowChange.
    async fn find_view_row_for_delete(
        &self,
        view_name: &TableName,
    ) -> ProtocolResult<Option<crate::raft::RowChange>> {
        use crate::catalog::system_tables::SYSTEM_VIEWS;

        let rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_VIEWS)
            .await
            .map_err(|e| ProtocolError::Internal(format!("Storage error: {}", e)))?;
        for stored in &rows {
            let is_the_view = matches!(
                stored.row.values(),
                [Datum::String(database), Datum::String(view), ..]
                    if *database == view_name.database && *view == view_name.table
            );
            if is_the_view {
                return Ok(Some(crate::catalog::store::delete_row(stored)));
            }
        }
        Ok(None)
    }

    // ============ Trigger Handlers ============

    /// Handle CREATE TRIGGER — parse the trigger definition and store in catalog.
    ///
    /// MySQL syntax: CREATE TRIGGER name {BEFORE|AFTER} {INSERT|UPDATE|DELETE}
    ///               ON table FOR EACH ROW body_statement
    ///
    /// The header is parsed by tokenizing, the body is parsed as a standalone
    /// SQL statement via sqlparser. The body AST is stored in the catalog and
    /// executed during DML with NEW/OLD column substitutions.
    async fn handle_create_trigger_sql(
        &mut self,
        sql: &str,
        opt_definer: Option<crate::sql::acl_stmt::AccountRef>,
    ) -> ProtocolResult<()> {
        use crate::catalog::system_tables::{trigger_def_to_row, SYSTEM_TRIGGERS};
        use crate::catalog::TriggerDef;

        let definer = match self.resolve_and_check_definer(opt_definer) {
            Ok(d) => d,
            Err(e) => return self.send_authz_error(&e).await,
        };
        let mut def = match TriggerDef::from_create_sql(sql) {
            Ok(def) => def,
            Err(message) => {
                if message.contains("is not allowed in stored function or trigger") {
                    return self.send_error(1314, "0A000", &message).await;
                }
                if message.contains("RETURN is only allowed in a FUNCTION") {
                    return self.send_error(1313, "42000", &message).await;
                }
                return self
                    .send_error(codes::ER_PARSE_ERROR, states::SYNTAX_ERROR, &message)
                    .await;
            }
        };
        def.definer = definer;
        // A trigger runs inside the statement that fires it: it may not end
        // or start a transaction, nor change the schema, which commits
        // (MySQL 1422).
        if def
            .statements()
            .iter()
            .any(|s| ends_transaction(&s.to_string()) || commits_implicitly(s))
        {
            return self.send_error(1422, "HY000", COMMIT_IN_TRIGGER).await;
        }
        // Validate NEW/OLD row availability (MySQL 1363) and disallow
        // `SET NEW.<col> = ...` in AFTER triggers (MySQL 1362).
        if let Err((code, msg)) = validate_trigger_row_refs(&def) {
            return self.send_error(code, "HY000", &msg).await;
        }
        // The table as the catalog knows it: in the session's database
        // unless the statement names another.
        def.table_name = self.table_name(&def.table_name.table)?;
        // A trigger is named within its table's database; if qualified, the
        // database must match the table's database (MySQL 1435).
        let trg_parts = name_parts(&def.name);
        def.name = match trg_parts.as_slice() {
            [bare] => bare.clone(),
            [db, bare] => {
                if db != &def.table_name.database {
                    return self
                        .send_error(1435, "HY000", "Trigger in wrong schema")
                        .await;
                }
                bare.clone()
            }
            _ => {
                return self
                    .send_error(
                        codes::ER_PARSE_ERROR,
                        states::SYNTAX_ERROR,
                        &format!("Invalid trigger name '{}'", def.name),
                    )
                    .await;
            }
        };
        // A trigger on a system table would run on every schema or account
        // change, for whoever makes it.
        if crate::catalog::system_tables::is_system_table(&def.table_name) {
            return self
                .send_error(
                    codes::ER_NO_SYSTEM_TABLE_ACCESS,
                    states::GENERAL_ERROR,
                    &format!("Access to system table '{}' is rejected.", def.table_name),
                )
                .await;
        }
        // Holding table locks, a trigger is created only on a table locked
        // WRITE (1100, 1099), as in MySQL.
        if let Some(locked) = &self.session.locked_tables {
            if let Err(e) = self.locked_for_change(locked, &def.table_name) {
                return self.send_error(e.code, &e.sqlstate, &e.message).await;
            }
        }
        // Nor on a temporary table: the trigger would be stored for everyone
        // and outlive the table.
        if self.temp.is_temp_table(&def.table_name) {
            return self
                .send_error(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    "Triggers cannot be created on temporary tables",
                )
                .await;
        }
        // Check TRIGGER privilege on the target table BEFORE acquiring MDL.
        let auth = match self.authorize_requirements(&[RequiredPrivilege::trigger(
            &def.table_name.database,
            &def.table_name.table,
        )
        .into()])
        {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };
        // A trigger changes what happens to its table's rows: the table is
        // taken from everyone else while it is added.
        if !self
            .begin_schema_change(&auth, self.object_change(&def.table_name))
            .await?
        {
            return Ok(());
        }
        if self.catalog.read().get_table(&def.table_name).is_none() {
            return self.send_no_such_table(&def.table_name).await;
        }
        // A trigger is named within its table's database.
        if self
            .catalog
            .read()
            .has_trigger(&def.table_name.database, &def.name)
        {
            return self
                .send_error(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    &format!("Trigger '{}' already exists", def.name),
                )
                .await;
        }

        // A trigger is schema: it is stored in a system table through Raft
        // like the rest, and the catalog picks it up when that is applied.
        let changeset = ChangeSet::new_with_changes(vec![crate::catalog::store::insert_row(
            SYSTEM_TRIGGERS,
            &trigger_def_to_row(&def),
        )]);
        match self.raft_node.propose_changes(changeset).await {
            Ok(()) => self.send_ok().await,
            Err(e) => {
                self.send_error(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    &format!("Failed to create trigger: {}", e),
                )
                .await
            }
        }
    }

    /// Handle DROP TRIGGER: delete its row from system.triggers through Raft.
    async fn handle_drop_trigger_sql(&mut self, sql: &str) -> ProtocolResult<()> {
        use crate::catalog::system_tables::SYSTEM_TRIGGERS;

        // Extract trigger name: DROP TRIGGER [IF EXISTS] name
        let statement = sql.trim().trim_end_matches(';').trim();
        let upper = statement.to_uppercase();
        let if_exists = upper.contains("IF EXISTS");
        let name_part = if if_exists {
            let at = upper.find("EXISTS").map_or(0, |p| p + "EXISTS".len());
            statement.get(at..).unwrap_or("").trim()
        } else {
            statement.get("DROP TRIGGER ".len()..).unwrap_or("").trim()
        };
        // `[database.]trigger`: a trigger is named within a database.
        let named = self.table_name(name_part.trim_matches('"'))?;
        let (database, trigger_name) = (named.database.as_str(), named.table.as_str());

        if trigger_name.is_empty() {
            return self
                .send_error(
                    codes::ER_PARSE_ERROR,
                    states::SYNTAX_ERROR,
                    "Missing trigger name in DROP TRIGGER",
                )
                .await;
        }

        // The trigger's table is taken from everyone else while the
        // trigger goes (and the open transaction is committed whether or
        // not there is such a trigger, as for any schema change).
        let on_table = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_TRIGGERS)
            .await
            .map_err(|e| ProtocolError::Internal(format!("Storage error: {}", e)))?
            .into_iter()
            .find_map(|stored| match stored.row.values() {
                [Datum::String(in_database), Datum::String(name), Datum::String(table), ..]
                    if in_database == database && name == trigger_name =>
                {
                    Some(TableName::new(in_database.clone(), table.clone()))
                }
                _ => None,
            });
        // Holding table locks, a trigger is dropped only from a table locked
        // WRITE (1100, 1099), as in MySQL.
        if let (Some(locked), Some(table)) = (&self.session.locked_tables, &on_table) {
            if let Err(e) = self.locked_for_change(locked, table) {
                return self.send_error(e.code, &e.sqlstate, &e.message).await;
            }
        }
        // Check TRIGGER privilege BEFORE acquiring MDL.
        let req = match &on_table {
            Some(table) => RequiredPrivilege::trigger(&table.database, &table.table),
            None => RequiredPrivilege::new(
                Privilege::Trigger,
                PrivilegeObject::Database(database.to_string()),
            ),
        };
        let auth = match self.authorize_requirements(&[req.into()]) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };
        let locks = on_table
            .map(|table| self.object_change(&table))
            .unwrap_or_default();
        if !self.begin_schema_change(&auth, locks).await? {
            return Ok(());
        }

        // Find the trigger's row.
        let rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_TRIGGERS)
            .await
            .map_err(|e| ProtocolError::Internal(format!("Storage error: {}", e)))?;
        let mut changes = Vec::new();
        for stored in &rows {
            let is_the_trigger = matches!(
                stored.row.values(),
                [Datum::String(in_database), Datum::String(name), ..]
                    if in_database == database && name == trigger_name
            );
            if is_the_trigger {
                changes.push(crate::catalog::store::delete_row(stored));
            }
        }

        if changes.is_empty() {
            if if_exists {
                return self.send_ok().await;
            }
            return self
                .send_error(1360, states::GENERAL_ERROR, "Trigger does not exist")
                .await;
        }
        match self
            .raft_node
            .propose_changes(ChangeSet::new_with_changes(changes))
            .await
        {
            Ok(()) => self.send_ok().await,
            Err(e) => {
                self.send_error(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    &format!("Failed to drop trigger: {}", e),
                )
                .await
            }
        }
    }

    /// Find the matching closing paren for an opening paren at `start`,
    /// skipping parens inside single-quoted string literals.
    /// Resolve exact output column metadata for `COM_STMT_PREPARE_OK` against the
    /// live catalog and session temporary tables, expanding `SELECT *` and
    /// qualified wildcards so C clients (`libmysqlclient`) receive accurate
    /// `num_columns` and typed `ColumnDefinition41` packets.
    pub(crate) fn resolve_prepare_columns(
        &self,
        stmt: &sqlparser::ast::Statement,
        raw_sql: &str,
    ) -> Option<Vec<(crate::planner::logical::OutputColumn, String, String)>> {
        if !matches!(stmt, sqlparser::ast::Statement::Query(_)) {
            return None;
        }
        let temp_map = self.temp.table_defs_snapshot();
        let catalog_guard = self.catalog.read();
        let resolver = Resolver::new_with_placeholders(&catalog_guard)
            .for_session(temp_map.as_ref(), self.session.database.clone())
            .with_connection_collation(self.session.collation_connection)
            .with_raw_sql(raw_sql);
        let resolved = resolver.resolve(stmt.clone()).ok()?;
        let schema = self.session.database.clone().unwrap_or_default();
        let conn_col = self.session.collation_connection;
        let mut out = Vec::new();
        match resolved {
            crate::planner::logical::ResolvedStatement::Select(rs) => {
                let mut id = 0usize;
                for item in &rs.columns {
                    match item {
                        crate::planner::logical::ResolvedSelectItem::Columns(cols) => {
                            for col in cols {
                                out.push((
                                    crate::planner::logical::OutputColumn {
                                        id,
                                        name: col.name.clone(),
                                        data_type: col.data_type.clone(),
                                        nullable: col.nullable,
                                        collation: col.collation,
                                        type_meta: col.type_meta,
                                    },
                                    col.table.clone(),
                                    schema.clone(),
                                ));
                                id += 1;
                            }
                        }
                        crate::planner::logical::ResolvedSelectItem::Expr { expr, alias } => {
                            let name = alias
                                .clone()
                                .unwrap_or_else(|| LogicalPlanBuilder::expr_name(expr, id));
                            let table = match expr {
                                crate::planner::logical::ResolvedExpr::Column(c) => c.table.clone(),
                                _ => String::new(),
                            };
                            out.push((
                                crate::planner::logical::OutputColumn {
                                    id,
                                    name,
                                    data_type: expr.data_type(),
                                    nullable: expr.is_nullable(),
                                    collation: expr.expr_collation(conn_col),
                                    type_meta: match expr {
                                        crate::planner::logical::ResolvedExpr::Column(c) => {
                                            c.type_meta
                                        }
                                        _ => Default::default(),
                                    },
                                },
                                table,
                                schema.clone(),
                            ));
                            id += 1;
                        }
                    }
                }
            }
            crate::planner::logical::ResolvedStatement::Union(u) => {
                let meta =
                    crate::planner::logical::ResolvedQuery::Union(u).output_columns_meta(conn_col);
                for (id, (name, data_type, nullable, collation)) in meta.into_iter().enumerate() {
                    out.push((
                        crate::planner::logical::OutputColumn {
                            id,
                            name,
                            data_type,
                            nullable,
                            collation,
                            type_meta: Default::default(),
                        },
                        String::new(),
                        schema.clone(),
                    ));
                }
            }
            _ => return None,
        }
        Some(out)
    }

    /// Pre-check a `LOAD DATA LOCAL INFILE` query before sending `0xFB`.
    /// Returns `Ok(None)` if `sql` is not `LOAD DATA LOCAL INFILE`,
    /// `Ok(Some(file_path))` if ready to request the client file, or `Err` with
    /// exact MySQL error code (3948, 1148, 1290, 1792, 1100/1099, authz, 1146).
    pub(crate) fn precheck_load_data_local(
        &mut self,
        sql: &str,
        client_has_local_files: bool,
    ) -> Result<Option<String>, QueryError> {
        use crate::sql::load_data::{parse_load_data, LoadDataDuplicate};
        let trimmed = sql.trim();
        let upper_prefix: String = trimmed.chars().take(16).collect();
        if !upper_prefix.to_ascii_uppercase().starts_with("LOAD DATA") {
            return Ok(None);
        }
        let stmt = match parse_load_data(trimmed) {
            Ok(s) => s,
            Err(_) => return Ok(None), // Let normal handle_load_data emit exact parse error
        };
        if !stmt.local {
            return Ok(None);
        }
        self.check_not_xa_idle()?;
        // 1. Server-side `local_infile` global sysvar must be ON (MySQL 3948).
        let local_enabled = matches!(
            self.global_sysvars
                .read()
                .get_compat(crate::sql::SysVar::LocalInfile),
            crate::sql::SysVarValue::Bool(true)
        );
        if !local_enabled {
            return Err(QueryError::new(
                3948,
                states::SYNTAX_ERROR,
                "Loading local data is disabled; this must be enabled on both the client and server sides",
            ));
        }
        // 2. Client must have negotiated CLIENT_LOCAL_FILES (MySQL 1148).
        if !client_has_local_files {
            return Err(QueryError::new(
                1148,
                states::SYNTAX_ERROR,
                "The used command is not allowed with this MySQL version",
            ));
        }
        if self.read_only() {
            return Err(QueryError::new(1290, states::GENERAL_ERROR, NOT_PRIMARY));
        }
        let db = match &stmt.table_db {
            Some(db) => db.clone(),
            None => self
                .session
                .database
                .clone()
                .ok_or_else(|| QueryError::new(1046, "3D000", "No database selected"))?,
        };
        let table = TableName::new(&db, &stmt.table_name);
        if crate::catalog::system_tables::is_system_table(&table) {
            return Err(QueryError::new(
                codes::ER_NO_SYSTEM_TABLE_ACCESS,
                states::GENERAL_ERROR,
                format!("Access to system table '{}' is rejected.", table),
            ));
        }
        let is_temp = self.temp.is_temp_table(&table);
        if !is_temp && self.session.global_read_lock {
            return Err(lock_tables::global_read_lock_conflict());
        }
        self.check_locked_write(&table)?;
        // Always clear `SET insert_id = n` at the end of LOAD DATA regardless of success/failure.
        let _reset_insert_id = ResetInsertIdGuard::new(self.session.user_variables(), true);

        if !is_temp && self.statement_read_only() {
            return Err(read_only_transaction_error());
        }
        // LOAD DATA LOCAL INFILE requires INSERT (and DELETE for REPLACE), NOT FILE.
        if !is_temp {
            let mut privs: Vec<crate::sql::PrivilegeRequirement> =
                vec![RequiredPrivilege::insert(&table.database, &table.table).into()];
            if stmt.duplicate == LoadDataDuplicate::Replace {
                privs.push(RequiredPrivilege::delete(&table.database, &table.table).into());
            }
            if let Err(e) = self.authorize_requirements(&privs) {
                return Err(QueryError::new(e.code, e.sql_state, e.message));
            }
            if !self.catalog.read().table_exists(&table) {
                return Err(QueryError::new(
                    codes::ER_NO_SUCH_TABLE,
                    states::NO_SUCH_TABLE,
                    format!("Table '{}' doesn't exist", table),
                ));
            }
        }
        Ok(Some(stmt.file_path))
    }

    /// Execute `LOAD DATA LOCAL INFILE` after the client has streamed `data`
    /// in response to the server's `0xFB` request packet, running inside the
    /// full statement lifecycle so `global_read_lock` MDL and warnings are
    /// always finalized and released.
    pub(crate) async fn handle_load_data_local(
        &mut self,
        sql: &str,
        data: Vec<u8>,
    ) -> ProtocolResult<()> {
        self.start_statement();
        self.session.clear_warnings();
        let stage = stage_of(sql);
        self.registration
            .begin("Query", stage, sql, self.session.database.as_deref());
        let start = self.statement_start();
        let result = match self.handle_load_data_impl(sql, Some(data)).await {
            Err(e) if e.fails_statement_only() => {
                debug!(error = %e, "LOAD DATA LOCAL statement failed");
                self.abandon_statement(start).await;
                self.send_error_from_protocol_error(&e).await
            }
            other => other,
        };
        self.report_warnings(false, 0);
        self.end_of_statement();
        result
    }

    /// Handle `SELECT ... INTO OUTFILE '...'` statements, enforcing `FILE`
    /// privilege and `--secure-file-priv`.
    async fn try_handle_select_into_outfile(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        use crate::sql::load_data::{
            extract_select_into_outfile, format_outfile_row, resolve_secure_outfile_path,
            SecureOutfileError,
        };
        use std::io::Write;

        let extracted = match extract_select_into_outfile(sql) {
            Ok(Some(v)) => v,
            Ok(None) => return Ok(None),
            Err(e) => {
                self.send_error(e.code, e.sqlstate, &e.message).await?;
                return Ok(Some(()));
            }
        };
        let (clean_sql, spec) = extracted;

        let privs: Vec<crate::sql::PrivilegeRequirement> =
            vec![RequiredPrivilege::global(Privilege::File).into()];
        if let Err(e) = self.authorize_requirements(&privs) {
            self.send_authz_error(&e).await?;
            return Ok(Some(()));
        }

        if let Some(ref cs_name) = spec.charset {
            if crate::collation::CharsetId::from_name(cs_name).is_none() {
                self.send_error(
                    1115,
                    states::SYNTAX_ERROR,
                    &format!("Unknown character set: '{cs_name}'"),
                )
                .await?;
                return Ok(Some(()));
            }
        }

        let out_path = match resolve_secure_outfile_path(
            self.secure_file_priv.as_deref(),
            Some(self.data_dir.as_str()),
            &spec.file_path,
        ) {
            Ok(p) => p,
            Err(SecureOutfileError::PreventedByOption) => {
                self.send_error(
                    1290,
                    states::GENERAL_ERROR,
                    "The MySQL server is running with the --secure-file-priv option so it cannot execute this statement",
                )
                .await?;
                return Ok(Some(()));
            }
            Err(SecureOutfileError::AlreadyExists) => {
                self.send_error(
                    1086,
                    states::GENERAL_ERROR,
                    &format!("File '{}' already exists", spec.file_path),
                )
                .await?;
                return Ok(Some(()));
            }
            Err(SecureOutfileError::Io(e)) => {
                self.send_error(
                    1,
                    states::GENERAL_ERROR,
                    &format!("Can't create/write to file '{}' ({})", spec.file_path, e),
                )
                .await?;
                return Ok(Some(()));
            }
        };

        let (cols, rows) = match self.execute_select_buffered_typed(&clean_sql).await {
            Ok(res) => res,
            Err(e) => {
                self.send_error(e.code, &e.sqlstate, &e.message).await?;
                return Ok(Some(()));
            }
        };

        let mut buf = Vec::new();
        for row in &rows {
            format_outfile_row(row, &cols, &spec, &mut buf);
        }

        if let Err(e) = write_outfile_new_or_cleanup(&out_path, |f| f.write_all(&buf)) {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                self.send_error(
                    1086,
                    states::GENERAL_ERROR,
                    &format!("File '{}' already exists", spec.file_path),
                )
                .await?;
            } else {
                self.send_error(
                    1,
                    states::GENERAL_ERROR,
                    &format!("Can't create/write to file '{}' ({})", spec.file_path, e),
                )
                .await?;
            }
            return Ok(Some(()));
        }

        self.send_row_count(OkCommand::None, rows.len() as u64, 0)
            .await?;
        Ok(Some(()))
    }

    /// Handle `LOAD DATA INFILE` via the hand-written parser (`src/sql/load_data.rs`)
    /// and chunked streaming executor (`src/executor/load_data.rs`), enforcing
    /// `--secure-file-priv` (default `NULL` → error 1290).
    async fn handle_load_data(&mut self, sql: &str) -> ProtocolResult<()> {
        self.handle_load_data_impl(sql, None).await
    }

    async fn handle_load_data_impl(
        &mut self,
        sql: &str,
        local_bytes: Option<Vec<u8>>,
    ) -> ProtocolResult<()> {
        use crate::executor::exec_expr::ExecExpr;
        use crate::executor::index_maint::TableIndexes;
        use crate::executor::load_data::{execute_load_data, execute_load_data_reader};
        use crate::executor::rowcodec::TableLayout;
        use crate::sql::load_data::{
            parse_load_data, resolve_secure_file_path_with_datadir, LoadDataDuplicate,
            SecureFileError,
        };

        let stmt = match parse_load_data(sql) {
            Ok(s) => s,
            Err(e) => return self.send_error(e.code, e.sqlstate, &e.message).await,
        };

        if stmt.local && local_bytes.is_none() {
            return self
                .send_error(
                    3948,
                    states::SYNTAX_ERROR,
                    "Loading local data is disabled; this must be enabled on both the client and server sides",
                )
                .await;
        }

        if self.read_only() {
            return self
                .send_error(1290, states::GENERAL_ERROR, NOT_PRIMARY)
                .await;
        }

        let db = match &stmt.table_db {
            Some(db) => db.clone(),
            None => match &self.session.database {
                Some(db) => db.clone(),
                None => {
                    return self.send_error(1046, "3D000", "No database selected").await;
                }
            },
        };
        let table = TableName::new(&db, &stmt.table_name);
        if crate::catalog::system_tables::is_system_table(&table) {
            return self
                .send_error(
                    codes::ER_NO_SYSTEM_TABLE_ACCESS,
                    states::GENERAL_ERROR,
                    &format!("Access to system table '{}' is rejected.", table),
                )
                .await;
        }
        let is_temp = self.temp.is_temp_table(&table);
        if let Err(e) = self.check_locked_write(&table) {
            return self.send_error(e.code, &e.sqlstate, &e.message).await;
        }

        // Enforce FILE (server-side INFILE only) + INSERT (and DELETE for REPLACE)
        // BEFORE checking secure_file_priv, opening files, or taking MDL.
        let mut privs: Vec<crate::sql::PrivilegeRequirement> = Vec::new();
        if !stmt.local {
            privs.push(RequiredPrivilege::global(Privilege::File).into());
        }
        if !is_temp {
            privs.push(RequiredPrivilege::insert(&table.database, &table.table).into());
            if stmt.duplicate == LoadDataDuplicate::Replace {
                privs.push(RequiredPrivilege::delete(&table.database, &table.table).into());
            }
        }
        let _auth = match self.authorize_requirements(&privs) {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        let resolved_path = if stmt.local {
            None
        } else {
            match resolve_secure_file_path_with_datadir(
                self.secure_file_priv.as_deref(),
                Some(self.data_dir.as_str()),
                &stmt.file_path,
            ) {
                Ok(p) => Some(p),
                Err(SecureFileError::PreventedByOption) => {
                    return self
                        .send_error(
                            1290,
                            states::GENERAL_ERROR,
                            "The MySQL server is running with the --secure-file-priv option so it cannot execute this statement",
                        )
                        .await;
                }
                Err(SecureFileError::Io(e)) => {
                    return self
                        .send_error(
                            29,
                            states::GENERAL_ERROR,
                            &format!("File '{}' not found ({})", stmt.file_path, e),
                        )
                        .await;
                }
            }
        };

        // Always clear `SET insert_id = n` at the end of LOAD DATA regardless of success/failure.
        let _reset_insert_id = ResetInsertIdGuard::new(self.session.user_variables(), true);

        if !is_temp && self.statement_read_only() {
            let e = read_only_transaction_error();
            return self.send_error(e.code, &e.sqlstate, &e.message).await;
        }
        let start = self.statement_start();
        let (txn_context, implicit_txn_id) = self.begin_statement(true, false)?;
        let mut txn_context = txn_context.current();

        // Acquire shared metadata lock on permanent tables before reading schema.
        let mdl_owner = if txn_context.txn_id != 0 {
            txn_context.txn_id
        } else {
            self.lock_owner()
        };
        if !is_temp {
            if self.session.global_read_lock {
                self.abandon_statement(start).await;
                let e = lock_tables::global_read_lock_conflict();
                return self.send_error(e.code, &e.sqlstate, &e.message).await;
            }
            let wait = self.session.metadata_lock_wait;
            if let Err(e) = self
                .mdl
                .lock_shared_write(
                    self.lock_owner(),
                    &crate::txn::global_read_lock_name(),
                    wait,
                )
                .await
            {
                self.abandon_statement(start).await;
                return self
                    .send_error_from_protocol_error(&metadata_lock_error(e))
                    .await;
            }
            if let Err(e) = self.mdl.lock_shared_write(mdl_owner, &table, wait).await {
                self.abandon_statement(start).await;
                return self
                    .send_error_from_protocol_error(&metadata_lock_error(e))
                    .await;
            }
        }

        // Snapshot table definition, layout, secondary indexes, and compiled SET exprs.
        let prep_result: Result<_, ProtocolError> = (|| {
            let temp_map = self.temp.table_defs_snapshot();
            let catalog_guard = self.catalog.read();
            let table_def = if is_temp {
                self.temp.get_table(&table)
            } else {
                catalog_guard.get_table(&table).cloned()
            }
            .ok_or_else(|| {
                ProtocolError::Sql(crate::sql::SqlError::TableNotFound(table.to_string()))
            })?;
            if !is_temp && crate::catalog::system_tables::is_system_table_id(table_def.id) {
                return Err(ProtocolError::Executor(
                    crate::executor::ExecutorError::NoSystemTableAccess(table.to_string()),
                ));
            }

            let shape = table_def.row_shape().map_err(|e| {
                ProtocolError::Executor(crate::executor::ExecutorError::Internal(e.to_string()))
            })?;
            let layout = TableLayout::new(table_def.id, shape);
            let indexes = TableIndexes::from_table_def(&table_def);

            let resolver = Resolver::new(&catalog_guard)
                .for_session(temp_map.as_ref(), self.session.database.clone())
                .with_connection_collation(self.session.collation_connection)
                .with_routine_locals(self.routine_locals.as_ref());
            let mut compiled_sets = Vec::with_capacity(stmt.set_clauses.len());
            for (col_name, raw_expr) in &stmt.set_clauses {
                let col_idx = table_def.get_column_index(col_name).ok_or_else(|| {
                    ProtocolError::Sql(crate::sql::SqlError::ColumnNotFound(col_name.clone()))
                })?;
                let resolved = resolver
                    .resolve_load_data_set_expr(&table, &table_def, col_idx, raw_expr)
                    .map_err(ProtocolError::Sql)?;
                compiled_sets.push((col_idx, ExecExpr::compile_arc(&resolved)));
            }
            Ok((table_def, layout, indexes, compiled_sets))
        })();

        let (table_def, layout, indexes, compiled_sets) = match prep_result {
            Ok(v) => v,
            Err(e) => {
                self.abandon_statement(start).await;
                if implicit_txn_id.is_some() {
                    self.mdl.release(mdl_owner);
                }
                return self.send_error_from_protocol_error(&e).await;
            }
        };

        let mvcc = self.mvcc.clone();
        let user_vars = self.session.user_variables();
        let mut active = std::collections::HashSet::new();
        active.insert(table.clone());
        let trigger_host: Arc<dyn crate::executor::trigger::TriggerHost> =
            self.make_trigger_host(active);
        let load_constraints = {
            let fk_host = Arc::new(crate::executor::constraints::FkRuntimeHost::new(
                Arc::clone(&self.catalog),
                Arc::clone(&mvcc),
                user_vars.clone(),
                self.session.foreign_key_checks,
            ));
            let built = {
                let cat = self.catalog.read();
                crate::executor::constraints::TableConstraints::build(&table_def, &cat, fk_host, 0)
            };
            match built {
                Ok(c) => c,
                Err(e) => {
                    self.abandon_statement(start).await;
                    if !is_temp && implicit_txn_id.is_none() {
                        self.mdl.release(mdl_owner);
                    }
                    return self
                        .send_error_from_protocol_error(&ProtocolError::Executor(e))
                        .await;
                }
            }
        };
        let exec_res = if let Some(bytes) = local_bytes {
            execute_load_data_reader(
                &stmt,
                std::io::Cursor::new(bytes),
                &table,
                &table_def,
                &layout,
                &indexes,
                &compiled_sets,
                &user_vars,
                &mvcc,
                &mut txn_context,
                Some(&trigger_host),
                &load_constraints,
            )
            .await
        } else {
            execute_load_data(
                &stmt,
                resolved_path
                    .as_deref()
                    .expect("server-side LOAD DATA path"),
                &table,
                &table_def,
                &layout,
                &indexes,
                &compiled_sets,
                &user_vars,
                &mvcc,
                &mut txn_context,
                Some(&trigger_host),
                &load_constraints,
            )
            .await
        };

        let report = match exec_res {
            Ok(r) => r,
            Err(e) => {
                self.abandon_statement(start).await;
                if implicit_txn_id.is_some() {
                    self.mdl.release(mdl_owner);
                }
                let pe = ProtocolError::Executor(e);
                if matches!(
                    &pe,
                    ProtocolError::Executor(crate::executor::ExecutorError::LockDeadlock)
                ) {
                    self.roll_back_open_transaction().await;
                }
                return self.send_error_from_protocol_error(&pe).await;
            }
        };

        drop(txn_context);
        if let Some(txn_id) = implicit_txn_id {
            let ignore_dups = stmt.duplicate == LoadDataDuplicate::Ignore;
            let committed = self.end_implicit_txn(txn_id, ignore_dups).await;
            if let Err(e) = committed {
                self.abandon_statement(start).await;
                self.mdl.release(mdl_owner);
                return self.send_error_from_protocol_error(&e).await;
            }
            self.mdl.release(mdl_owner);
        }

        self.session.clear_warnings();
        for (level, code, msg) in &report.warnings {
            self.session.add_warning(level, *code, msg.clone());
        }
        if report.last_insert_id != 0 {
            self.session.set_user_variable(
                "__sys_last_insert_id",
                Datum::Int(report.last_insert_id as i64),
            );
        }
        self.session
            .set_user_variable("__sys_row_count", Datum::Int(report.affected_rows as i64));

        let status = self.status();
        self.out.ok(
            OkInfo {
                affected_rows: report.affected_rows,
                last_insert_id: report.last_insert_id,
                command: OkCommand::Insert,
                warnings: report.warnings.len().min(u16::MAX as usize) as u16,
                info: Some(report.info_string()),
            },
            status,
        );
        Ok(())
    }

    async fn handle_drop_procedure(
        &mut self,
        proc_name: &str,
        if_exists: bool,
        kind: crate::sql::RoutineKind,
    ) -> ProtocolResult<()> {
        let (database, proc_name) = self.routine_name(proc_name)?;
        // Check ALTER ROUTINE privilege BEFORE committing or acquiring MDL.
        let auth = match self.authorize_requirements(&[RequiredPrivilege::alter_routine(
            kind, &database, &proc_name,
        )
        .into()])
        {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };
        if !self.begin_schema_change(&auth, Vec::new()).await? {
            return Ok(());
        }

        // Check if routine of the requested kind exists
        let is_function = matches!(kind, crate::sql::RoutineKind::Function);
        let exists = {
            let catalog = self.catalog.read();
            catalog
                .get_procedure(&database, &proc_name)
                .is_some_and(|p| p.returns_type.is_some() == is_function)
        };
        if !exists {
            if if_exists {
                return self.send_ok().await;
            }
            let label = if is_function { "FUNCTION" } else { "PROCEDURE" };
            return self
                .send_error(
                    1305,
                    "42000",
                    &format!("{label} {database}.{proc_name} does not exist"),
                )
                .await;
        }

        // The routine's row
        let rows = crate::catalog::store::scan_rows(self.storage.as_ref(), SYSTEM_PROCEDURES)
            .await
            .map_err(|e| ProtocolError::Internal(format!("Storage error: {}", e)))?;
        let mut changeset = ChangeSet::new();
        for stored in &rows {
            let is_the_routine = matches!(
                stored.row.values(),
                [Datum::String(in_database), Datum::String(name), ..]
                    if *in_database == database && *name == proc_name
            );
            if is_the_routine {
                changeset.push(crate::catalog::store::delete_row(stored));
            }
        }

        if !changeset.changes.is_empty() {
            match self.raft_node.propose_changes(changeset).await {
                Ok(()) => self.send_ok().await,
                Err(e) => {
                    self.send_error(
                        codes::ER_UNKNOWN_ERROR,
                        states::GENERAL_ERROR,
                        &format!("Failed to drop procedure: {}", e),
                    )
                    .await
                }
            }
        } else {
            self.send_ok().await
        }
    }

    /// Execute a `SELECT ... INTO target1, target2, ...` statement with exact
    /// MySQL row-count and column-count semantics:
    /// - Error 1327 if a local target is used outside a routine (or undeclared)
    /// - Error 1222 if selected column count != target count
    /// - Error 1172 if the query produces > 1 row
    /// - Warning 1329 (`SQLSTATE 02000`) and returns `Ok(false)` (without modifying
    ///   targets) if 0 rows are returned so routine `NOT FOUND` handlers fire
    /// - Assigns all targets and returns `Ok(true)` if 1 row is returned.
    async fn execute_select_into(
        &mut self,
        select_sql: &str,
        targets: &[crate::sql::routine::IntoTarget],
        allow_locals: bool,
        local_types: Option<&std::collections::HashMap<String, String>>,
    ) -> Result<bool, QueryError> {
        use crate::sql::routine::IntoTarget;

        // Validate targets up front
        for t in targets {
            if let IntoTarget::Local(name) = t {
                let declared = allow_locals
                    && self
                        .routine_locals
                        .as_ref()
                        .is_some_and(|m| m.contains_key(name));
                if !declared {
                    return Err(QueryError::new(
                        1327,
                        "42000",
                        format!("Undeclared variable: {name}"),
                    ));
                }
            }
        }

        let (columns, rows) = self.execute_select_buffered_typed(select_sql).await?;
        if columns.len() != targets.len() {
            return Err(QueryError::new(
                1222,
                "21000",
                "The used SELECT statements have a different number of columns",
            ));
        }
        if rows.len() > 1 {
            return Err(QueryError::new(
                1172,
                "42000",
                "Result consisted of more than one row",
            ));
        }
        if rows.is_empty() {
            self.session.add_warning(
                "Warning",
                1329,
                "No data - zero rows fetched, selected, or processed".to_string(),
            );
            return Ok(false);
        }

        let row = &rows[0];
        let sql_mode = self.session.sql_mode();
        let mut coerced_vals = Vec::with_capacity(targets.len());
        for (i, target) in targets.iter().enumerate() {
            let val = row.get_opt(i).cloned().unwrap_or(Datum::Null);
            let final_val = match target {
                IntoTarget::Local(name) => {
                    if let Some(ty) = local_types.and_then(|m| m.get(name)) {
                        routine::coerce_routine_datum(
                            val,
                            name,
                            ty,
                            sql_mode,
                            self.session.diagnostics_mut(),
                        )?
                    } else {
                        val
                    }
                }
                IntoTarget::UserVar(_) => val,
            };
            coerced_vals.push(final_val);
        }
        for (target, val) in targets.iter().zip(coerced_vals) {
            match target {
                IntoTarget::UserVar(name) => {
                    self.session.set_user_variable(name, val);
                }
                IntoTarget::Local(name) => {
                    if let Some(ref mut locals) = self.routine_locals {
                        locals.insert(name.clone(), val);
                    }
                }
            }
        }
        Ok(true)
    }

    /// Execute a SELECT/UNION query and buffer all result rows, preserving exact
    /// MySQL error codes and SQLSTATEs in [`QueryError`].
    async fn execute_select_buffered_typed(
        &mut self,
        sql: &str,
    ) -> Result<
        (
            Vec<crate::planner::logical::OutputColumn>,
            Vec<crate::executor::row::Row>,
        ),
        QueryError,
    > {
        let stmt = crate::sql::Parser::parse_one(sql).map_err(|e| sql_query_error(&e))?;
        self.check_locked_tables(&stmt)?;

        let (plan, plan_use, reqs) = {
            let temp_map = self.temp.table_defs_snapshot();
            let catalog_guard = self.catalog.read();
            let resolver = crate::sql::Resolver::new(&catalog_guard)
                .for_session(temp_map.as_ref(), self.session.database.clone())
                .with_connection_collation(self.session.collation_connection)
                .with_routine_locals(self.routine_locals.as_ref())
                .with_raw_sql(sql);
            let resolved = resolver.resolve(stmt).map_err(|e| sql_query_error(&e))?;
            let plan_use = PlanUse::of(&resolver, &catalog_guard);
            let reqs = self.extract_required_privileges(&resolved, &catalog_guard);
            crate::sql::TypeChecker::check_with_mode(&resolved, self.session.sql_mode())
                .map_err(|e| sql_query_error(&e))?;
            let logical = LogicalPlanBuilder::build(resolved).map_err(|e| {
                QueryError::new(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    e.to_string(),
                )
            })?;
            let optimized =
                Optimizer::with_collation(self.session.collation_connection).optimize(logical);
            let plan =
                PhysicalPlanner::plan_with_temp(optimized, &catalog_guard, temp_map.as_ref())
                    .map_err(|e| {
                        QueryError::new(
                            codes::ER_UNKNOWN_ERROR,
                            states::GENERAL_ERROR,
                            e.to_string(),
                        )
                    })?;
            (plan, plan_use, reqs)
        };
        if self.writes_in_read_only(&plan) {
            return Err(read_only_transaction_error());
        }
        let locking_read = plan.has_locking_read();
        if locking_read && self.read_only() {
            return Err(QueryError::new(1290, states::GENERAL_ERROR, NOT_PRIMARY));
        }
        let auth = self
            .authorize_requirements(&reqs)
            .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;
        self.lock_used_now(&auth, &plan_use, &[], TableUse::of(&plan))
            .await
            .map_err(|e| protocol_error_to_query_error(&e))?;

        let columns = plan.output_columns_with_collation(self.session.collation_connection);
        let compiled = crate::executor::exec_expr::CompiledPlan::compile_with_collation(
            plan,
            self.session.collation_connection,
        );
        self.populate_plan_sysvars(&compiled);
        let calls_stored_fn = self.compiled_calls_stored_function(&compiled);

        let start = self.statement_start();
        let (mut txn_context, implicit_txn_id) = self
            .begin_statement(calls_stored_fn && !self.read_only(), locking_read)
            .map_err(|e| protocol_error_to_query_error(&e))?;
        if !locking_read || compiled.physical.has_unlocked_scan() {
            self.consistent_read(&mut txn_context, &plan_use)
                .await
                .map_err(|e| protocol_error_to_query_error(&e))?;
        }
        let privs = self.info_schema_privileges(&plan_use);
        let procs = self.process_list_for(&plan_use);
        let perf = self.perf_schema_for(&plan_use);
        let active_tables: std::collections::HashSet<TableName> =
            plan_use.used.iter().map(|(n, _)| n.clone()).collect();
        let result = self
            .run_select_buffered_typed(compiled, txn_context, privs, procs, perf, active_tables)
            .await;
        match (&result, implicit_txn_id) {
            (Ok(_), Some(txn_id)) => self
                .end_implicit_txn(txn_id, false)
                .await
                .map_err(|e| protocol_error_to_query_error(&e))?,
            (Err(e), _) => {
                self.abandon_statement(start).await;
                if e.code == 1213 {
                    self.roll_back_open_transaction().await;
                }
            }
            (Ok(_), None) => {}
        }
        Ok((columns, result?))
    }

    async fn run_select_buffered_typed(
        &mut self,
        compiled: crate::executor::exec_expr::CompiledPlan,
        txn_context: TransactionContext,
        privs: Option<Arc<crate::sql::EffectivePrivileges>>,
        procs: Option<crate::server::connections::ProcessList>,
        perf: Option<Arc<crate::catalog::info_schema::PerfSchemaSnapshot>>,
        active_tables: std::collections::HashSet<TableName>,
    ) -> Result<Vec<crate::executor::row::Row>, QueryError> {
        let mvcc = self.mvcc.clone();
        let host = self.make_trigger_host(active_tables);
        let engine = ExecutorEngine::with_raft(
            mvcc,
            self.catalog.clone(),
            Some(txn_context),
            self.raft_node.clone(),
            self.session.user_variables(),
        )
        .with_temp_storage(self.temp.clone())
        .with_processes(procs)
        .with_privileges(privs)
        .with_acl_store(Some(Arc::clone(&self.acl_store)))
        .with_perf_schema(perf)
        .with_collation(self.session.collation_connection)
        .with_trigger_host(host.clone())
        .with_stored_fn_host(host);
        let exec_err = |e: crate::executor::ExecutorError| {
            let (code, state, msg) = executor_error_code_and_state(&e);
            QueryError::new(code, state, msg)
        };
        let mut executor = engine
            .build_compiled_async(&compiled, Arc::from([]))
            .await
            .map_err(exec_err)?;

        executor.open().await.map_err(exec_err)?;
        let rows = crate::executor::collect_rows(executor.as_mut())
            .await
            .map_err(exec_err)?;
        executor.close().await.map_err(exec_err)?;
        Ok(rows)
    }

    /// Execute a SELECT statement and buffer all result rows.
    /// Used for OPEN cursor to materialize the query result.
    async fn execute_select_buffered(
        &mut self,
        sql: &str,
    ) -> Result<Vec<crate::executor::row::Row>, String> {
        Ok(self
            .execute_select_buffered_typed(sql)
            .await
            .map_err(|e| e.message)?
            .1)
    }

    /// Execute a SQL statement silently (no client response packets),
    /// preserving exact MySQL error codes and SQLSTATEs in [`QueryError`].
    /// Used for executing DML/DDL within procedure, function, and trigger bodies.
    pub(super) async fn execute_sql_silent_typed(&mut self, sql: &str) -> Result<u64, QueryError> {
        let start = self.statement_start();
        let result = self.execute_sql_silent_typed_inner(sql).await;
        if let Err(err) = &result {
            self.abandon_statement(start).await;
            // A deadlock ends the whole transaction wherever it is found,
            // in a procedure or trigger body as in a plain statement.
            if err.code == 1213 || err.message.contains(DEADLOCK_TEXT) {
                self.roll_back_open_transaction().await;
            }
        }
        result
    }

    async fn execute_sql_silent_typed_inner(&mut self, sql: &str) -> Result<u64, QueryError> {
        // ACL statements must never fall through to the legacy sqlparser/Resolver path.
        if crate::sql::acl_stmt::parse(sql).is_some() {
            if self.trigger_depth > 0 {
                return Err(QueryError::new(1422, "HY000", COMMIT_IN_TRIGGER));
            }
            return Err(QueryError::new(
                codes::ER_UNKNOWN_ERROR,
                states::GENERAL_ERROR,
                "ACL statements are not supported inside stored routines",
            ));
        }
        // START TRANSACTION, COMMIT, ROLLBACK and the rest, in a body.
        if let Some(parsed) = crate::sql::txn_stmt::parse(sql) {
            let stmt = parsed.map_err(|e| {
                QueryError::new(codes::ER_PARSE_ERROR, states::SYNTAX_ERROR, e.message())
            })?;
            // Refused when the routine is created; a body has none.
            match stmt {
                crate::sql::txn_stmt::TxnStmt::LockTables(_) => {
                    return Err(lock_tables::not_in_routine("LOCK"));
                }
                crate::sql::txn_stmt::TxnStmt::UnlockTables => {
                    return Err(lock_tables::not_in_routine("UNLOCK"));
                }
                _ => {}
            }
            // Not inside a trigger or stored function, even through a procedure it calls.
            if self.trigger_depth > 0 && ends_transaction(sql) {
                return Err(QueryError::new(1422, "HY000", COMMIT_IN_TRIGGER));
            }
            self.run_txn_stmt(stmt).await?;
            return Ok(0);
        }
        if let Some(set) = crate::sql::txn_stmt::parse_set_variables(sql) {
            self.set_variables(set.assignments).await?;
            return match set.rest {
                Some(rest) => Box::pin(self.execute_sql_silent_typed_inner(&rest)).await,
                None => Ok(0),
            };
        }
        // Handle general SET assignments (system variables and/or user variables)
        if self.try_handle_set_variables_silent(sql).await? {
            return Ok(0);
        }
        // KILL [CONNECTION | QUERY] <expr> inside a routine body
        if let Some((query_only, expr_sql)) = parse_kill_statement(sql) {
            self.execute_kill_expr(query_only, &expr_sql).await?;
            return Ok(0);
        }

        // Admin / Event / Tablespace / ALTER VIEW|PROCEDURE|FUNCTION inside a routine body
        if self.trigger_depth > 0 && ends_transaction(sql) {
            return Err(QueryError::new(1422, "HY000", COMMIT_IN_TRIGGER));
        }
        if let Some(res) = self
            .try_handle_admin_ddl(sql, true)
            .await
            .map_err(|e| protocol_error_to_query_error(&e))?
        {
            res?;
            return Ok(0);
        }

        // CREATE TEMPORARY TABLE: the session's own table, as from a client.
        if let Some(outcome) = self
            .create_temporary_table(sql)
            .await
            .map_err(|e| protocol_error_to_query_error(&e))?
        {
            return outcome;
        }

        // Parse, plan, and acquire MDL, re-planning if a concurrent schema
        // change landed between planning and locking (while holding the newly
        // acquired MDL so the retry cannot race again).
        let mut replans = 0u8;
        let (plan, plan_use, sp_deferred_temps, is_ddl) = loop {
            let stmt = crate::sql::Parser::parse_one(sql).map_err(|e| sql_query_error(&e))?;
            self.check_locked_tables(&stmt)?;

            let (plan, plan_use, reqs) = {
                let temp_map = self.temp.table_defs_snapshot();
                let catalog_guard = self.catalog.read();
                let resolver = crate::sql::Resolver::new(&catalog_guard)
                    .for_session(temp_map.as_ref(), self.session.database.clone())
                    .with_connection_collation(self.session.collation_connection)
                    .with_routine_locals(self.routine_locals.as_ref());
                let resolved = resolver.resolve(stmt).map_err(|e| sql_query_error(&e))?;
                let plan_use = PlanUse::of(&resolver, &catalog_guard);
                let reqs = self.extract_required_privileges(&resolved, &catalog_guard);
                crate::sql::TypeChecker::check_with_mode(&resolved, self.session.sql_mode())
                    .map_err(|e| sql_query_error(&e))?;
                let logical = LogicalPlanBuilder::build(resolved).map_err(|e| {
                    QueryError::new(
                        codes::ER_UNKNOWN_ERROR,
                        states::GENERAL_ERROR,
                        e.to_string(),
                    )
                })?;
                let optimized =
                    Optimizer::with_collation(self.session.collation_connection).optimize(logical);
                let plan =
                    PhysicalPlanner::plan_with_temp(optimized, &catalog_guard, temp_map.as_ref())
                        .map_err(|e| {
                        QueryError::new(
                            codes::ER_UNKNOWN_ERROR,
                            states::GENERAL_ERROR,
                            e.to_string(),
                        )
                    })?;
                (plan, plan_use, reqs)
            };
            let auth = self
                .authorize_requirements(&reqs)
                .map_err(|e| QueryError::new(e.code, e.sql_state, e.message))?;

            let mut sp_deferred_temps = Vec::new();
            let plan = match self.drop_temp_tables(plan).await {
                TempDrop::Plan(plan) => *plan,
                TempDrop::PlanWithDeferredTemps { plan, temps } => {
                    sp_deferred_temps = temps;
                    *plan
                }
                TempDrop::Done => return Ok(0),
                TempDrop::Error(err) => {
                    let (code, state, msg) = executor_error_code_and_state(&err);
                    return Err(QueryError::new(code, state, msg));
                }
            };
            let is_ddl = plan.is_ddl();
            // A schema change commits the open transaction and takes the names
            // it changes; anything else takes what it uses shared.
            if is_ddl {
                self.check_locked_schema_change(&plan)?;
                self.check_not_in_xa()?;
                if self.session.global_read_lock {
                    return Err(lock_tables::global_read_lock_conflict());
                }
                let mut names = vec![(
                    crate::txn::global_read_lock_name(),
                    crate::txn::MdlMode::SharedWrite,
                )];
                let mut table_names = self.schema_change_names(&plan);
                for (_, mode) in &mut table_names {
                    if *mode == crate::txn::MdlMode::SharedNoWrite {
                        *mode = crate::txn::MdlMode::Exclusive;
                    }
                }
                names.extend(table_names);
                // A schema change commits; a trigger or stored function may not (MySQL 1422).
                if self.trigger_depth > 0 {
                    return Err(QueryError::new(1422, "HY000", COMMIT_IN_TRIGGER));
                }
                self.commit_open_transaction().await.map_err(|msg| {
                    let (code, state, message) = commit_error(&msg);
                    QueryError::new(code, state, message)
                })?;
                // Checked once the transaction is over: against the
                // session's setting.
                if self.next_traits(None).read_only {
                    return Err(read_only_transaction_error());
                }
                self.lock_schema_change(&auth, &names)
                    .await
                    .map_err(|e| protocol_error_to_query_error(&e))?;
                break (plan, plan_use, sp_deferred_temps, is_ddl);
            } else {
                if let Some(commits) = commits_around(&plan) {
                    self.check_not_in_xa()?;
                    if self.trigger_depth > 0 {
                        return Err(QueryError::new(1422, "HY000", COMMIT_IN_TRIGGER));
                    }
                    if commits == CommitsAround::Writes && self.session.global_read_lock {
                        return Err(lock_tables::global_read_lock_conflict());
                    }
                    self.commit_open_transaction().await.map_err(|msg| {
                        let (code, state, message) = commit_error(&msg);
                        QueryError::new(code, state, message)
                    })?;
                    if commits == CommitsAround::Writes {
                        if self.next_traits(None).read_only {
                            return Err(read_only_transaction_error());
                        }
                        self.lock_schema_change(
                            &auth,
                            &[(
                                crate::txn::global_read_lock_name(),
                                crate::txn::MdlMode::SharedWrite,
                            )],
                        )
                        .await
                        .map_err(|e| protocol_error_to_query_error(&e))?;
                    }
                }
                if self.writes_in_read_only(&plan) {
                    return Err(read_only_transaction_error());
                }
                let write_targets = plan.write_targets();
                match self
                    .lock_used_now(&auth, &plan_use, &write_targets, TableUse::of(&plan))
                    .await
                {
                    Ok(()) => break (plan, plan_use, sp_deferred_temps, is_ddl),
                    Err(ProtocolError::Sql(crate::sql::SqlError::TableDefinitionChanged))
                        if replans < MAX_REPLANS =>
                    {
                        replans += 1;
                        continue;
                    }
                    Err(e) => return Err(protocol_error_to_query_error(&e)),
                }
            }
        };
        let mvcc = self.mvcc.clone();

        // Index builds and table rebuilds on a permanent table run online,
        // as for a client's statement (the routine's locks are exclusive).
        if self
            .run_online_schema_change(&plan)
            .await
            .map_err(|e| protocol_error_to_query_error(&e))?
        {
            if self.session.locked_tables.is_some() {
                self.after_locked_schema_change(&plan).await;
            }
            return Ok(0);
        }

        let (txn_context, implicit_txn_id) = if is_ddl {
            (None, None)
        } else {
            let locking_read = plan.has_locking_read();
            let plain_read = returns_rows(&plan)
                && !plan.reads_catalog()
                && (!locking_read || plan.has_unlocked_scan());
            self.autocommit_statement = commits_around(&plan).is_some();
            let begun = self.begin_statement(!returns_rows(&plan), locking_read);
            self.autocommit_statement = false;
            let (mut context, implicit) = begun.map_err(|e| protocol_error_to_query_error(&e))?;
            if plain_read {
                self.consistent_read(&mut context, &plan_use)
                    .await
                    .map_err(|e| protocol_error_to_query_error(&e))?;
            }
            (Some(context), implicit)
        };

        let target_has_triggers = {
            let catalog = self.catalog.read();
            plan.write_targets().iter().any(|table| {
                !self.temp.is_temp_table(table) && !catalog.triggers_on_table(table).is_empty()
            })
        };
        let active_tables: std::collections::HashSet<TableName> = plan_use
            .used
            .iter()
            .map(|(t, _)| t.clone())
            .chain(plan.write_targets())
            .collect();
        let trigger_host = self.make_trigger_host(active_tables);

        let engine = ExecutorEngine::with_raft(
            mvcc,
            self.catalog.clone(),
            txn_context,
            self.raft_node.clone(),
            self.session.user_variables(),
        )
        .with_temp_storage(self.temp.clone())
        .with_processes(self.process_list_for(&plan_use))
        .with_privileges(self.info_schema_privileges(&plan_use))
        .with_acl_store(Some(Arc::clone(&self.acl_store)))
        .with_collation(self.session.collation_connection)
        .with_trigger_host(trigger_host.clone())
        .with_stored_fn_host(trigger_host)
        .with_foreign_key_checks(self.session.foreign_key_checks);
        // A schema change made holding table locks moves them after.
        let locked_change = (is_ddl && self.session.locked_tables.is_some()).then(|| plan.clone());
        let compiled_silent = crate::executor::exec_expr::CompiledPlan::compile_with_collation(
            plan,
            self.session.collation_connection,
        );
        self.populate_plan_sysvars(&compiled_silent);
        let exec_err = |e: crate::executor::ExecutorError| {
            let (code, state, msg) = executor_error_code_and_state(&e);
            QueryError::new(code, state, msg)
        };
        let mut executor = engine
            .build_compiled_async(&compiled_silent, Arc::from([] as [Datum; 0]))
            .await
            .map_err(exec_err)?;

        executor.open().await.map_err(exec_err)?;
        let mut affected = 0u64;
        let mut last_insert_id = 0u64;
        for row in crate::executor::collect_rows(executor.as_mut())
            .await
            .map_err(exec_err)?
        {
            if let Some(Datum::Int(n)) = row.get_opt(0) {
                affected += *n as u64;
            } else {
                affected += 1;
            }
            match row.get_opt(1) {
                Some(Datum::Int(id)) => last_insert_id = *id as u64,
                Some(Datum::UnsignedInt(id)) => last_insert_id = *id,
                _ => {}
            }
        }
        executor.close().await.map_err(exec_err)?;
        for diag in executor.take_diagnostics() {
            self.session
                .push_diagnostic(diag.level, diag.code, diag.sqlstate, diag.message);
        }
        self.drain_eval_warnings();
        for temp_name in sp_deferred_temps {
            self.drop_own_temp_table(&temp_name);
        }
        if let Some(plan) = locked_change {
            self.after_locked_schema_change(&plan).await;
        }

        // Under autocommit, a statement that opened its own implicit
        // transaction (one not nested in another statement's) commits now.
        if let Some(txn_id) = implicit_txn_id {
            let ignore_dups = executor.is_ignore_duplicates() && !target_has_triggers;
            self.end_implicit_txn(txn_id, ignore_dups)
                .await
                .map_err(|e| protocol_error_to_query_error(&e))?;
        }

        if last_insert_id != 0 {
            let id_datum = if last_insert_id > i64::MAX as u64 {
                Datum::UnsignedInt(last_insert_id)
            } else {
                Datum::Int(last_insert_id as i64)
            };
            self.session
                .set_user_variable("__sys_last_insert_id", id_datum);
        }
        self.session
            .set_user_variable("__sys_row_count", Datum::Int(affected as i64));

        Ok(affected)
    }

    /// Reset the session for the next user of a pooled connection:
    /// roll back the open transaction (unless `keep_transaction`), drop
    /// temporary tables and prepared statements, and restore session
    /// settings. The caller decides which database is selected afterwards.
    pub(crate) async fn reset_session(&mut self, keep_transaction: bool) {
        if !keep_transaction {
            self.cleanup_unprepared_xa().await;
            self.session.clear_pending_changes();
            if let Some(txn_id) = self.session.current_txn {
                if let Err(e) = self.txn_manager.rollback(txn_id).await {
                    warn!(txn_id, error = %e, "Rollback on session reset failed");
                }
                self.end_session_transaction();
            }
        }
        self.cleanup_temp_tables().await;
        self.prepared_stmts.clear();
        // As at a reconnect, user-level locks (GET_LOCK), table locks, and global read lock go.
        self.mdl.release_user_locks();
        self.release_table_locks();
        self.release_global_read_lock();
        self.session.reset();
        // Restore default login roles (never leak elevated SET ROLE state across pooled borrowers).
        if let Some(ref acct) = self.session.account.clone() {
            let snap = self.acl_store.snapshot();
            let activate_all = self
                .activate_all_roles_on_login
                .load(std::sync::atomic::Ordering::Relaxed);
            let default_roles = snap
                .get_user(acct)
                .map(|u| snap.login_roles(u, activate_all))
                .unwrap_or_default();
            self.session.set_active_roles(default_roles);
        }
        self.session.lock_wait_timeout = self.txn_manager.locks().default_wait();
        self.session.metadata_lock_wait = self.txn_manager.metadata_locks().default_wait();
        self.session.apply_defaults(self.txn_manager.defaults());
        self.session
            .apply_global_sysvars(&self.global_sysvars.read());
    }

    /// Transaction status of the session, reported with every result.
    fn status(&self) -> Status {
        Status {
            in_transaction: self.session.in_transaction(),
            autocommit: self.session.autocommit,
            read_only_transaction: self.session.in_transaction() && self.session.active.read_only,
        }
    }

    /// Send an OK for a statement that does not count rows
    pub(crate) async fn send_ok(&mut self) -> ProtocolResult<()> {
        let status = self.status();
        self.out.ok(OkInfo::default(), status);
        Ok(())
    }

    /// Send an OK for a statement that counts rows: DML, `LOAD DATA`, `CALL`
    pub(crate) async fn send_row_count(
        &mut self,
        command: OkCommand,
        affected_rows: u64,
        last_insert_id: u64,
    ) -> ProtocolResult<()> {
        let status = self.status();
        self.out.ok(
            OkInfo {
                affected_rows,
                last_insert_id,
                command,
                ..Default::default()
            },
            status,
        );
        Ok(())
    }

    /// Record an error in the session's diagnostics area and send it to the client.
    pub(crate) fn emit_error(&mut self, err: &QueryError) {
        self.session
            .diagnostics
            .push_error(err.code, err.sqlstate.clone(), err.message.clone());
        self.out.error(err);
    }

    /// Match `SHOW COUNT(*) WARNINGS` (returns `Some(false)`) or
    /// `SHOW COUNT(*) ERRORS` (returns `Some(true)`), tolerating whitespace.
    fn parse_show_count_diagnostics(sql: &str) -> Option<bool> {
        fn kw<'a>(text: &'a str, word: &str) -> Option<&'a str> {
            let head = text.get(..word.len())?;
            let after = &text[word.len()..];
            let ends = !after.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_');
            (head.eq_ignore_ascii_case(word) && ends).then(|| after.trim_start())
        }
        let rest = kw(sql.trim_start(), "SHOW")?;
        let rest = kw(rest, "COUNT")?;
        let rest = rest.strip_prefix('(')?.trim_start();
        let rest = rest.strip_prefix('*')?.trim_start();
        let rest = rest.strip_prefix(')')?.trim_start();
        if let Some(tail) = kw(rest, "WARNINGS") {
            if tail.trim_end_matches(';').trim().is_empty() {
                return Some(false);
            }
        }
        if let Some(tail) = kw(rest, "ERRORS") {
            if tail.trim_end_matches(';').trim().is_empty() {
                return Some(true);
            }
        }
        None
    }

    /// Send an error
    pub(crate) async fn send_error(
        &mut self,
        code: u16,
        state: &str,
        message: &str,
    ) -> ProtocolResult<()> {
        // A deadlock found inside a procedure or trigger reaches here as
        // the text of a general error. It is a deadlock all the same, and
        // clients decide whether to retry by the code. Likewise a write
        // refused because this node is not the primary, wherever it was
        // refused.
        let (code, state) = if message.contains(DEADLOCK_TEXT) {
            (codes::ER_LOCK_DEADLOCK, "40001")
        } else if message.contains(NOT_PRIMARY) {
            (1290, states::GENERAL_ERROR)
        } else if message.contains(ROLLED_BACK_BY_FAILOVER) {
            (3101, "40000")
        } else {
            (code, state)
        };
        let message = if message.contains(NOT_PRIMARY) {
            NOT_PRIMARY
        } else {
            message
        };
        let err = QueryError::new(code, state.to_string(), message);
        self.emit_error(&err);
        Ok(())
    }

    /// Send error from SQL error
    async fn send_sql_error(&mut self, e: &crate::sql::SqlError) -> ProtocolResult<()> {
        let e = sql_query_error(e);
        self.send_error(e.code, &e.sqlstate, &e.message).await
    }

    /// Send error from planner error
    async fn send_planner_error(&mut self, e: &crate::planner::PlannerError) -> ProtocolResult<()> {
        self.send_error(
            codes::ER_UNKNOWN_ERROR,
            states::GENERAL_ERROR,
            &e.to_string(),
        )
        .await
    }

    /// Send error from protocol error
    pub(crate) async fn send_error_from_protocol_error(
        &mut self,
        e: &ProtocolError,
    ) -> ProtocolResult<()> {
        let qe = protocol_error_to_query_error(e);
        self.send_error(qe.code, &qe.sqlstate, &qe.message).await
    }
}

/// Losslessly convert a [`ProtocolError`] to a MySQL [`QueryError`] preserving
/// exact error codes and SQLSTATEs.
pub(super) fn protocol_error_to_query_error(e: &ProtocolError) -> QueryError {
    match e {
        ProtocolError::Sql(sql_err) => sql_query_error(sql_err),
        ProtocolError::Planner(plan_err) => QueryError::new(
            codes::ER_UNKNOWN_ERROR,
            states::GENERAL_ERROR,
            plan_err.to_string(),
        ),
        ProtocolError::Executor(exec_err) => {
            let (code, state, msg) = executor_error_code_and_state(exec_err);
            QueryError::new(code, state, msg)
        }
        _ => {
            let msg = e.to_string();
            if msg.contains("Duplicate key") || msg.contains("Duplicate entry") {
                QueryError::new(codes::ER_DUP_ENTRY, "23000", msg)
            } else if msg.contains("Write conflict") {
                QueryError::new(codes::ER_LOCK_DEADLOCK, "40001", COMMIT_CONFLICT)
            } else if msg.contains(crate::raft::TABLE_CHANGED) {
                QueryError::new(1412, states::GENERAL_ERROR, crate::raft::TABLE_CHANGED)
            } else {
                QueryError::new(codes::ER_UNKNOWN_ERROR, states::GENERAL_ERROR, msg)
            }
        }
    }
}

/// Map an [`crate::executor::ExecutorError`] to a MySQL `(code, sqlstate, message)`
/// triple. Shared between upfront statement failures (`send_error_from_protocol_error`)
/// and mid-stream failures (`stream_rows`).
fn executor_error_code_and_state(
    exec_err: &crate::executor::ExecutorError,
) -> (u16, std::borrow::Cow<'static, str>, String) {
    use std::borrow::Cow;

    use crate::executor::ExecutorError;

    match exec_err {
        ExecutorError::Mysql {
            code,
            state,
            message,
        } => (*code, state.clone(), message.clone()),
        ExecutorError::TableNotFound(_) => (
            codes::ER_BAD_TABLE_ERROR,
            Cow::Borrowed(states::NO_SUCH_TABLE),
            exec_err.to_string(),
        ),
        ExecutorError::LockDeadlock => (
            codes::ER_LOCK_DEADLOCK,
            Cow::Borrowed("40001"),
            exec_err.to_string(),
        ),
        // The statement's snapshot is older than a DROP, TRUNCATE or
        // snapshot install that wiped what it reads: MySQL's answer to a
        // consistent read of a table changed under it.
        ExecutorError::Storage(crate::storage::StorageError::SnapshotInvalidated { .. }) => (
            1412,
            Cow::Borrowed(states::GENERAL_ERROR),
            "Table definition has changed, please retry transaction".to_string(),
        ),
        ExecutorError::DatabaseExists(_) => (
            1007,
            Cow::Borrowed(states::GENERAL_ERROR),
            exec_err.to_string(),
        ),
        ExecutorError::DatabaseNotFound(_) => (
            1008,
            Cow::Borrowed(states::GENERAL_ERROR),
            exec_err.to_string(),
        ),
        ExecutorError::DuplicateKeyName(_) => (1061, Cow::Borrowed("42000"), exec_err.to_string()),
        ExecutorError::CantDropKey(_) => (1091, Cow::Borrowed("42000"), exec_err.to_string()),
        ExecutorError::LockNoWait => (
            3572,
            Cow::Borrowed(states::GENERAL_ERROR),
            exec_err.to_string(),
        ),
        ExecutorError::QueryInterrupted => (1317, Cow::Borrowed("70100"), exec_err.to_string()),
        ExecutorError::LockWaitTimeout => (
            codes::ER_LOCK_WAIT_TIMEOUT,
            Cow::Borrowed(states::GENERAL_ERROR),
            exec_err.to_string(),
        ),
        ExecutorError::NullValue(msg) => (
            codes::ER_BAD_NULL_ERROR,
            Cow::Borrowed("23000"),
            msg.clone(),
        ),
        ExecutorError::DataOutOfRange(msg) => {
            let code = if msg.starts_with("Out of range value for column") {
                codes::ER_WARN_DATA_OUT_OF_RANGE
            } else {
                codes::ER_DATA_OUT_OF_RANGE
            };
            (code, Cow::Borrowed("22003"), exec_err.to_string())
        }
        ExecutorError::InvalidArgumentForLogarithm(_) => (
            codes::ER_INVALID_ARGUMENT_FOR_LOGARITHM,
            Cow::Borrowed("2201E"),
            exec_err.to_string(),
        ),
        ExecutorError::TruncatedWrongValue(_) => (
            codes::ER_TRUNCATED_WRONG_VALUE,
            Cow::Borrowed("22007"),
            exec_err.to_string(),
        ),
        ExecutorError::NoSystemTableAccess(_) => (
            codes::ER_NO_SYSTEM_TABLE_ACCESS,
            Cow::Borrowed(states::GENERAL_ERROR),
            exec_err.to_string(),
        ),
        ExecutorError::DuplicateKey(_) => (
            codes::ER_DUP_ENTRY,
            Cow::Borrowed("23000"),
            exec_err.to_string(),
        ),
        ExecutorError::InvalidOperation(msg) => {
            let code = if msg.contains("Incorrect arguments") || msg.contains("Wrong arguments") {
                codes::ER_WRONG_ARGUMENTS
            } else if msg.contains("cannot be NULL") {
                codes::ER_BAD_NULL_ERROR
            } else {
                codes::ER_UNKNOWN_ERROR
            };
            (
                code,
                Cow::Borrowed(states::GENERAL_ERROR),
                exec_err.to_string(),
            )
        }
        _ => {
            let msg = exec_err.to_string();
            if msg.contains("already exists") {
                (1050, Cow::Borrowed("42S01"), msg)
            } else if msg.contains("Duplicate key")
                || msg.contains("duplicate key")
                || msg.contains("Duplicate entry")
            {
                (codes::ER_DUP_ENTRY, Cow::Borrowed("23000"), msg)
            } else {
                (
                    codes::ER_UNKNOWN_ERROR,
                    Cow::Borrowed(states::GENERAL_ERROR),
                    msg,
                )
            }
        }
    }
}

/// Generate `SHOW FULL COLUMNS` rows from a `TableDef` (9 columns, preserving SQL NULLs).
fn describe_table_full(td: &crate::catalog::TableDef) -> Vec<crate::executor::row::Row> {
    use crate::catalog::system_tables::column_type_to_string;

    let pk_col_ids: std::collections::HashSet<u32> = td
        .primary_index()
        .map(|idx| idx.parts.iter().map(|p| p.column_id).collect())
        .unwrap_or_default();

    let uni_col_ids: std::collections::HashSet<u32> = td
        .indexes
        .iter()
        .filter(|idx| !idx.is_primary() && idx.unique && idx.is_public())
        .flat_map(|idx| idx.parts.iter().map(|p| p.column_id))
        .collect();

    td.columns
        .iter()
        .map(|col| {
            let type_str = column_type_to_string(col);
            let collation = if col.has_charset_collation() {
                Datum::String(col.effective_collation().sql_name().to_string())
            } else {
                Datum::Null
            };
            let null_str = if col.nullable { "YES" } else { "NO" };
            let key = if pk_col_ids.contains(&col.id) {
                "PRI"
            } else if uni_col_ids.contains(&col.id) {
                "UNI"
            } else {
                ""
            };
            let default = col
                .default
                .as_ref()
                .map_or(Datum::Null, |d| Datum::String(d.clone()));
            let extra = col.extra_sql_string();
            crate::executor::row::Row::new(vec![
                Datum::String(col.name.clone()),
                Datum::String(type_str),
                collation,
                Datum::String(null_str.to_string()),
                Datum::String(key.to_string()),
                default,
                Datum::String(extra),
                Datum::String("select,insert,update,references".to_string()),
                Datum::String(col.comment.clone().unwrap_or_default()),
            ])
        })
        .collect()
}

/// Strip a case-insensitive ASCII keyword prefix followed by whitespace (or end of string).
fn strip_prefix_ci_ws<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let s = s.trim_start();
    if s.get(..kw.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(kw))
    {
        let rest = &s[kw.len()..];
        if rest.is_empty() || rest.starts_with(char::is_whitespace) {
            return Some(rest.trim_start());
        }
    }
    None
}

/// Extract a trailing `LIKE 'pattern'` literal from a SHOW command.
fn extract_show_like_pattern(sql_trimmed: &str) -> Option<String> {
    let upper = sql_trimmed.to_ascii_uppercase();
    let idx = upper.find(" LIKE ")?;
    let after = sql_trimmed[idx + " LIKE ".len()..]
        .trim()
        .trim_end_matches(';')
        .trim();
    if after.len() >= 2
        && ((after.starts_with('\'') && after.ends_with('\''))
            || (after.starts_with('"') && after.ends_with('"')))
    {
        Some(after[1..after.len() - 1].to_string())
    } else {
        None
    }
}

/// Extract a simple `WHERE <col> = 'val'` filter from a SHOW command.
fn extract_show_where_eq(sql_trimmed: &str, col_name: &str) -> Option<String> {
    let upper = sql_trimmed.to_ascii_uppercase();
    let idx = upper.find(" WHERE ")?;
    let after = sql_trimmed[idx + " WHERE ".len()..]
        .trim()
        .trim_end_matches(';')
        .trim();
    let (lhs, rhs) = after.split_once('=')?;
    if !lhs.trim().eq_ignore_ascii_case(col_name) {
        return None;
    }
    let val = rhs.trim();
    if val.len() >= 2
        && ((val.starts_with('\'') && val.ends_with('\''))
            || (val.starts_with('"') && val.ends_with('"')))
    {
        Some(val[1..val.len() - 1].to_string())
    } else {
        None
    }
}

/// Return `true` if a view's SELECT query contains an unquoted user variable
/// (`@var`) or system variable (`@@var`), which MySQL rejects with error 1351.
fn query_sql_contains_variable_ref(sql: &str) -> bool {
    let Ok(toks) = crate::sql::routine::tokenize_with_byte_spans(sql) else {
        return false;
    };
    toks.iter().any(|(tok, _, _)| match tok {
        sqlparser::tokenizer::Token::Word(w) => w.quote_style.is_none() && w.value.starts_with('@'),
        _ => false,
    })
}

/// Generate DESCRIBE output rows from a TableDef
fn describe_table(td: &crate::catalog::TableDef) -> Vec<Vec<String>> {
    use crate::catalog::system_tables::column_type_to_string;

    // Collect primary key column IDs
    let pk_col_ids: std::collections::HashSet<u32> = td
        .primary_index()
        .map(|idx| idx.parts.iter().map(|p| p.column_id).collect())
        .unwrap_or_default();

    // Collect unique key column IDs
    let uni_col_ids: std::collections::HashSet<u32> = td
        .indexes
        .iter()
        .filter(|idx| !idx.is_primary() && idx.unique && idx.is_public())
        .flat_map(|idx| idx.parts.iter().map(|p| p.column_id))
        .collect();

    td.columns
        .iter()
        .map(|col| {
            let field = col.name.clone();
            let type_str = column_type_to_string(col);
            let null_str = if col.nullable { "YES" } else { "NO" };
            let key = if pk_col_ids.contains(&col.id) {
                "PRI"
            } else if uni_col_ids.contains(&col.id) {
                "UNI"
            } else {
                ""
            };
            let default = col.default.clone().unwrap_or_else(|| "NULL".to_string());
            let extra = col.extra_sql_string();
            vec![
                field,
                type_str,
                null_str.to_string(),
                key.to_string(),
                default,
                extra,
            ]
        })
        .collect()
}

/// The name a database is locked by: itself, with no table. Schema changes
/// to a database's tables hold it shared; creating or dropping the
/// database holds it exclusively.
fn database_lock(database: &str) -> TableName {
    TableName::new(database, "")
}

/// A metadata lock that was not granted, as the client is told: as the
/// row lock errors are, with MySQL's codes (1213, and the transaction
/// rolled back; 1205).
fn metadata_lock_error(e: crate::txn::MdlError) -> ProtocolError {
    ProtocolError::Executor(match e {
        crate::txn::MdlError::Deadlock => crate::executor::ExecutorError::LockDeadlock,
        crate::txn::MdlError::Timeout => crate::executor::ExecutorError::LockWaitTimeout,
        crate::txn::MdlError::Interrupted => crate::executor::ExecutorError::QueryInterrupted,
    })
}

fn ddl_job_to_proto(e: crate::server::ddl_jobs::DdlJobError) -> ProtocolError {
    use crate::executor::ExecutorError;
    use crate::server::ddl_jobs::DdlJobError;
    ProtocolError::Executor(match e {
        DdlJobError::DuplicateKey(msg) => ExecutorError::DuplicateKey(msg),
        DdlJobError::Interrupted => ExecutorError::QueryInterrupted,
        DdlJobError::LockTimeout => ExecutorError::LockWaitTimeout,
        DdlJobError::Deadlock => ExecutorError::LockDeadlock,
        DdlJobError::NotPrimary => ExecutorError::mysql(1290, "HY000", NOT_PRIMARY),
        DdlJobError::TableChanged(msg) => ExecutorError::mysql(1412, "HY000", msg),
        DdlJobError::Executor(err) => err,
        DdlJobError::Internal(msg) => ExecutorError::Internal(msg),
    })
}

/// Drop guard that unconditionally resets `SET insert_id = n` (`__sys_insert_id`)
/// when an `INSERT`, `INSERT ... SELECT`, or `LOAD DATA` finishes (whether it
/// succeeds or returns an error).
struct ResetInsertIdGuard {
    vars: crate::server::session::UserVariables,
    active: bool,
}

impl ResetInsertIdGuard {
    fn new(vars: crate::server::session::UserVariables, active: bool) -> Self {
        Self { vars, active }
    }
}

impl Drop for ResetInsertIdGuard {
    fn drop(&mut self) {
        if self.active {
            self.vars
                .write()
                .insert("__sys_insert_id".to_string(), Datum::UnsignedInt(0));
        }
    }
}

/// Extract all privileges required to execute `stmt` (shared between
/// [`QueryEngine`] and [`trigger_host::EngineTriggerHost`]).
pub(super) fn required_privileges_for_stmt(
    stmt: &crate::planner::logical::ResolvedStatement,
    temp: &SessionStorage,
    catalog: &Catalog,
    db: &str,
) -> Vec<crate::sql::PrivilegeRequirement> {
    use crate::planner::logical::ResolvedStatement;
    use crate::sql::PrivilegeRequirement as PR;

    let select_from = |select: &crate::planner::logical::ResolvedSelect| {
        let mut required = Vec::new();
        select_privileges(select, temp, catalog, db, &mut required);
        required
    };

    match stmt {
        ResolvedStatement::Select(select) => select_from(select),
        ResolvedStatement::Insert {
            table,
            replace,
            on_duplicate,
            values,
            view_security,
            ..
        } => {
            let mut privs: Vec<PR> = Vec::new();
            if let Some(vs) = view_security {
                privs.push(RequiredPrivilege::insert(&vs.view.database, &vs.view.table).into());
                if *replace {
                    privs.push(RequiredPrivilege::delete(&vs.view.database, &vs.view.table).into());
                }
                if !on_duplicate.is_empty() {
                    privs.push(RequiredPrivilege::update(&vs.view.database, &vs.view.table).into());
                }
                let mut base_reqs: Vec<PR> =
                    vec![RequiredPrivilege::insert(&table.database, &table.table).into()];
                if *replace {
                    base_reqs.push(RequiredPrivilege::delete(&table.database, &table.table).into());
                }
                if !on_duplicate.is_empty() {
                    base_reqs.push(RequiredPrivilege::update(&table.database, &table.table).into());
                }
                let wrapped = match vs.sql_security {
                    crate::sql::SqlSecurity::Definer => PR::AsViewDefiner {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        definer: vs.definer.clone(),
                        requirements: base_reqs,
                    },
                    crate::sql::SqlSecurity::Invoker => PR::AsViewInvoker {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        requirements: base_reqs,
                    },
                };
                privs.push(wrapped);
            } else if !temp.is_temp_table(table) {
                privs.push(RequiredPrivilege::insert(&table.database, &table.table).into());
                if *replace {
                    privs.push(RequiredPrivilege::delete(&table.database, &table.table).into());
                }
                if !on_duplicate.is_empty() {
                    privs.push(RequiredPrivilege::update(&table.database, &table.table).into());
                }
            }
            for expr in values
                .iter()
                .flatten()
                .chain(on_duplicate.iter().map(|(_, e)| e))
            {
                expr_privileges(expr, temp, catalog, db, &mut privs);
            }
            privs
        }
        ResolvedStatement::InsertSelect {
            table,
            source,
            replace,
            on_duplicate,
            view_security,
            ..
        } => {
            let mut privs: Vec<PR> = Vec::new();
            if let Some(vs) = view_security {
                privs.push(RequiredPrivilege::insert(&vs.view.database, &vs.view.table).into());
                if *replace {
                    privs.push(RequiredPrivilege::delete(&vs.view.database, &vs.view.table).into());
                }
                if !on_duplicate.is_empty() {
                    privs.push(RequiredPrivilege::update(&vs.view.database, &vs.view.table).into());
                }
                let mut base_reqs: Vec<PR> =
                    vec![RequiredPrivilege::insert(&table.database, &table.table).into()];
                if *replace {
                    base_reqs.push(RequiredPrivilege::delete(&table.database, &table.table).into());
                }
                if !on_duplicate.is_empty() {
                    base_reqs.push(RequiredPrivilege::update(&table.database, &table.table).into());
                }
                let wrapped = match vs.sql_security {
                    crate::sql::SqlSecurity::Definer => PR::AsViewDefiner {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        definer: vs.definer.clone(),
                        requirements: base_reqs,
                    },
                    crate::sql::SqlSecurity::Invoker => PR::AsViewInvoker {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        requirements: base_reqs,
                    },
                };
                privs.push(wrapped);
            } else if !temp.is_temp_table(table) {
                privs.push(RequiredPrivilege::insert(&table.database, &table.table).into());
                if *replace {
                    privs.push(RequiredPrivilege::delete(&table.database, &table.table).into());
                }
                if !on_duplicate.is_empty() {
                    privs.push(RequiredPrivilege::update(&table.database, &table.table).into());
                }
            }
            for (_, expr) in on_duplicate {
                expr_privileges(expr, temp, catalog, db, &mut privs);
            }
            privs.extend(required_privileges_for_stmt(source, temp, catalog, db));
            privs
        }
        ResolvedStatement::Update {
            table,
            assignments,
            filter,
            order_by,
            view_security,
            ..
        } => {
            let mut privs: Vec<PR> = Vec::new();
            if let Some(vs) = view_security {
                privs.push(RequiredPrivilege::update(&vs.view.database, &vs.view.table).into());
                let base_req =
                    vec![RequiredPrivilege::update(&table.database, &table.table).into()];
                let wrapped = match vs.sql_security {
                    crate::sql::SqlSecurity::Definer => PR::AsViewDefiner {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        definer: vs.definer.clone(),
                        requirements: base_req,
                    },
                    crate::sql::SqlSecurity::Invoker => PR::AsViewInvoker {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        requirements: base_req,
                    },
                };
                privs.push(wrapped);
            } else if !temp.is_temp_table(table) {
                privs.push(RequiredPrivilege::update(&table.database, &table.table).into());
            }
            for expr in assignments
                .iter()
                .map(|a| &a.value)
                .chain(filter)
                .chain(order_by.iter().map(|(e, _)| e))
            {
                expr_privileges(expr, temp, catalog, db, &mut privs);
            }
            privs
        }
        ResolvedStatement::Delete {
            table,
            filter,
            order_by,
            view_security,
            ..
        } => {
            let mut privs: Vec<PR> = Vec::new();
            if let Some(vs) = view_security {
                privs.push(RequiredPrivilege::delete(&vs.view.database, &vs.view.table).into());
                let base_req =
                    vec![RequiredPrivilege::delete(&table.database, &table.table).into()];
                let wrapped = match vs.sql_security {
                    crate::sql::SqlSecurity::Definer => PR::AsViewDefiner {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        definer: vs.definer.clone(),
                        requirements: base_req,
                    },
                    crate::sql::SqlSecurity::Invoker => PR::AsViewInvoker {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        requirements: base_req,
                    },
                };
                privs.push(wrapped);
            } else if !temp.is_temp_table(table) {
                privs.push(RequiredPrivilege::delete(&table.database, &table.table).into());
            }
            for expr in filter.iter().chain(order_by.iter().map(|(e, _)| e)) {
                expr_privileges(expr, temp, catalog, db, &mut privs);
            }
            privs
        }
        ResolvedStatement::MultiDelete {
            source, targets, ..
        } => {
            let mut privs: Vec<PR> = Vec::new();
            for target in targets {
                if let Some(vs) = &target.view_security {
                    privs.push(RequiredPrivilege::delete(&vs.view.database, &vs.view.table).into());
                    let base_req = vec![RequiredPrivilege::delete(
                        &target.table.database,
                        &target.table.table,
                    )
                    .into()];
                    let wrapped = match vs.sql_security {
                        crate::sql::SqlSecurity::Definer => PR::AsViewDefiner {
                            database: vs.view.database.clone(),
                            view: vs.view.table.clone(),
                            definer: vs.definer.clone(),
                            requirements: base_req,
                        },
                        crate::sql::SqlSecurity::Invoker => PR::AsViewInvoker {
                            database: vs.view.database.clone(),
                            view: vs.view.table.clone(),
                            requirements: base_req,
                        },
                    };
                    privs.push(wrapped);
                } else if !temp.is_temp_table(&target.table) {
                    privs.push(
                        RequiredPrivilege::delete(&target.table.database, &target.table.table)
                            .into(),
                    );
                }
            }
            // Non-target tables read in the driving join + expressions in ON/WHERE need SELECT.
            let target_tables: std::collections::HashSet<&TableName> =
                targets.iter().map(|t| &t.table).collect();
            for tr in source
                .from
                .iter()
                .chain(source.joins.iter().map(|j| &j.table))
            {
                if tr.inner_query.is_some() {
                    query_privileges(
                        tr.inner_query.as_deref().unwrap(),
                        temp,
                        catalog,
                        db,
                        &mut privs,
                    );
                } else if let Some(ref tbl) = tr.table {
                    if !target_tables.contains(tbl)
                        && !temp.is_temp_table(tbl)
                        && !crate::catalog::info_schema::is_info_schema_db(&tbl.database)
                        && !crate::catalog::info_schema::is_perf_schema_db(&tbl.database)
                    {
                        privs.push(RequiredPrivilege::select(&tbl.database, &tbl.table).into());
                    }
                }
            }
            for join in &source.joins {
                if let Some(ref cond) = join.condition {
                    expr_privileges(cond, temp, catalog, db, &mut privs);
                }
            }
            if let Some(ref filter) = source.filter {
                expr_privileges(filter, temp, catalog, db, &mut privs);
            }
            privs
        }
        ResolvedStatement::MultiUpdate {
            source, targets, ..
        } => {
            let mut privs: Vec<PR> = Vec::new();
            for target in targets {
                if let Some(vs) = &target.view_security {
                    privs.push(RequiredPrivilege::update(&vs.view.database, &vs.view.table).into());
                    let base_req = vec![RequiredPrivilege::update(
                        &target.table.database,
                        &target.table.table,
                    )
                    .into()];
                    let wrapped = match vs.sql_security {
                        crate::sql::SqlSecurity::Definer => PR::AsViewDefiner {
                            database: vs.view.database.clone(),
                            view: vs.view.table.clone(),
                            definer: vs.definer.clone(),
                            requirements: base_req,
                        },
                        crate::sql::SqlSecurity::Invoker => PR::AsViewInvoker {
                            database: vs.view.database.clone(),
                            view: vs.view.table.clone(),
                            requirements: base_req,
                        },
                    };
                    privs.push(wrapped);
                } else if !temp.is_temp_table(&target.table) {
                    privs.push(
                        RequiredPrivilege::update(&target.table.database, &target.table.table)
                            .into(),
                    );
                }
                for a in &target.assignments {
                    expr_privileges(&a.value, temp, catalog, db, &mut privs);
                }
            }
            let target_tables: std::collections::HashSet<&TableName> =
                targets.iter().map(|t| &t.table).collect();
            for tr in source
                .from
                .iter()
                .chain(source.joins.iter().map(|j| &j.table))
            {
                if tr.inner_query.is_some() {
                    query_privileges(
                        tr.inner_query.as_deref().unwrap(),
                        temp,
                        catalog,
                        db,
                        &mut privs,
                    );
                } else if let Some(ref tbl) = tr.table {
                    if !target_tables.contains(tbl)
                        && !temp.is_temp_table(tbl)
                        && !crate::catalog::info_schema::is_info_schema_db(&tbl.database)
                        && !crate::catalog::info_schema::is_perf_schema_db(&tbl.database)
                    {
                        privs.push(RequiredPrivilege::select(&tbl.database, &tbl.table).into());
                    }
                }
            }
            for join in &source.joins {
                if let Some(ref cond) = join.condition {
                    expr_privileges(cond, temp, catalog, db, &mut privs);
                }
            }
            if let Some(ref filter) = source.filter {
                expr_privileges(filter, temp, catalog, db, &mut privs);
            }
            privs
        }
        ResolvedStatement::CreateTableAs { name, source, .. } => {
            let mut privs: Vec<PR> = vec![RequiredPrivilege::create_table(&name.database).into()];
            privs.extend(required_privileges_for_stmt(source, temp, catalog, db));
            privs
        }
        ResolvedStatement::CreateTable { name, .. } => {
            vec![RequiredPrivilege::create_table(&name.database).into()]
        }
        ResolvedStatement::CreateView { name, .. } => {
            vec![RequiredPrivilege::create_view(&name.database, &name.table).into()]
        }
        ResolvedStatement::AlterTable { table, ops, .. } => {
            if temp.is_temp_table(table) {
                vec![]
            } else {
                let mut privs: Vec<PR> =
                    vec![RequiredPrivilege::alter_table(&table.database, &table.table).into()];
                for op in ops {
                    if let crate::planner::logical::AlterTableOp::RenameTable { new_name } = op {
                        privs.push(
                            RequiredPrivilege::drop_table(&table.database, &table.table).into(),
                        );
                        privs.push(
                            RequiredPrivilege::new(
                                Privilege::Create,
                                PrivilegeObject::Table {
                                    database: new_name.database.clone(),
                                    table: new_name.table.clone(),
                                },
                            )
                            .into(),
                        );
                        privs.push(
                            RequiredPrivilege::insert(&new_name.database, &new_name.table).into(),
                        );
                    }
                }
                privs
            }
        }
        ResolvedStatement::RenameTable { pairs } => {
            let mut privs = Vec::with_capacity(pairs.len() * 4);
            for (old_name, new_name) in pairs {
                privs.push(
                    RequiredPrivilege::alter_table(&old_name.database, &old_name.table).into(),
                );
                privs.push(
                    RequiredPrivilege::drop_table(&old_name.database, &old_name.table).into(),
                );
                privs.push(
                    RequiredPrivilege::new(
                        Privilege::Create,
                        PrivilegeObject::Table {
                            database: new_name.database.clone(),
                            table: new_name.table.clone(),
                        },
                    )
                    .into(),
                );
                privs.push(RequiredPrivilege::insert(&new_name.database, &new_name.table).into());
            }
            privs
        }
        ResolvedStatement::DropView { name, .. } => {
            vec![RequiredPrivilege::drop_table(&name.database, &name.table).into()]
        }
        ResolvedStatement::DropTable { name, .. } => {
            if temp.is_temp_table(name) {
                vec![]
            } else {
                vec![RequiredPrivilege::drop_table(&name.database, &name.table).into()]
            }
        }
        ResolvedStatement::TruncateTable { table } => {
            if temp.is_temp_table(table) {
                vec![]
            } else {
                vec![RequiredPrivilege::drop_table(&table.database, &table.table).into()]
            }
        }
        ResolvedStatement::DropMultipleTables { names, .. } => names
            .iter()
            .filter(|name| !temp.is_temp_table(name))
            .map(|name| RequiredPrivilege::drop_table(&name.database, &name.table).into())
            .collect(),
        ResolvedStatement::CreateIndex { table, .. } => {
            if temp.is_temp_table(table) {
                vec![]
            } else {
                vec![RequiredPrivilege::create_index(&table.database, &table.table).into()]
            }
        }
        ResolvedStatement::DropIndex { name, table, .. } => {
            if let Some(table) = table {
                if temp.is_temp_table(table) {
                    return vec![];
                }
                return vec![RequiredPrivilege::create_index(&table.database, &table.table).into()];
            }
            if temp.find_index_by_name(name).is_some() {
                return vec![];
            }
            let table = catalog
                .find_index_by_name(name)
                .map(|(table, _)| table.clone());
            match table {
                Some(table) => {
                    vec![RequiredPrivilege::create_index(&table.database, &table.table).into()]
                }
                None => vec![RequiredPrivilege::new(
                    Privilege::Index,
                    PrivilegeObject::Database(db.to_string()),
                )
                .into()],
            }
        }
        // Legacy auth AST variants are unreachable through normal paths (all ACL
        // statements run via acl_stmt); require SUPER as defense-in-depth.
        ResolvedStatement::CreateUser { .. }
        | ResolvedStatement::AlterUser { .. }
        | ResolvedStatement::DropUser { .. }
        | ResolvedStatement::SetPassword { .. }
        | ResolvedStatement::Grant { .. }
        | ResolvedStatement::Revoke { .. }
        | ResolvedStatement::ShowGrants { .. } => {
            vec![RequiredPrivilege::global(Privilege::Super).into()]
        }
        ResolvedStatement::ShowIndex { table } => {
            if temp.is_temp_table(table) {
                vec![]
            } else {
                vec![PR::AnyOnTable {
                    database: table.database.clone(),
                    table: table.table.clone(),
                }]
            }
        }
        ResolvedStatement::ShowCreateTable { table, is_view } => {
            if temp.is_temp_table(table) {
                vec![]
            } else if *is_view || catalog.view_exists(table) {
                vec![
                    RequiredPrivilege::show_view(&table.database, &table.table).into(),
                    RequiredPrivilege::select(&table.database, &table.table).into(),
                ]
            } else {
                vec![PR::AnyOnTable {
                    database: table.database.clone(),
                    table: table.table.clone(),
                }]
            }
        }
        ResolvedStatement::CreateDatabase { name, .. } => {
            vec![
                RequiredPrivilege::new(Privilege::Create, PrivilegeObject::Database(name.clone()))
                    .into(),
            ]
        }
        ResolvedStatement::AlterDatabase { name, .. } => {
            vec![
                RequiredPrivilege::new(Privilege::Alter, PrivilegeObject::Database(name.clone()))
                    .into(),
            ]
        }
        ResolvedStatement::DropDatabase { name, .. } => {
            vec![
                RequiredPrivilege::new(Privilege::Drop, PrivilegeObject::Database(name.clone()))
                    .into(),
            ]
        }
        ResolvedStatement::AnalyzeTable { tables } => tables
            .iter()
            .filter(|table| !temp.is_temp_table(table))
            .flat_map(|table| {
                [
                    RequiredPrivilege::select(&table.database, &table.table).into(),
                    RequiredPrivilege::insert(&table.database, &table.table).into(),
                ]
            })
            .collect(),
        ResolvedStatement::CheckTable { tables } => tables
            .iter()
            .filter(|table| !temp.is_temp_table(table))
            .map(|table| RequiredPrivilege::select(&table.database, &table.table).into())
            .collect(),
        ResolvedStatement::Union(u) => {
            let mut privs = Vec::new();
            union_privileges(u, temp, catalog, db, &mut privs);
            privs
        }
        ResolvedStatement::Explain { inner, .. } => {
            required_privileges_for_stmt(inner, temp, catalog, db)
        }
    }
}

/// Extract privileges for a `ResolvedQuery` (`SELECT` or `UNION`).
fn query_privileges(
    query: &crate::planner::logical::ResolvedQuery,
    temp: &SessionStorage,
    catalog: &Catalog,
    session_db: &str,
    required: &mut Vec<crate::sql::PrivilegeRequirement>,
) {
    match query {
        crate::planner::logical::ResolvedQuery::Select(select) => {
            select_privileges(select, temp, catalog, session_db, required);
        }
        crate::planner::logical::ResolvedQuery::Union(u) => {
            union_privileges(u, temp, catalog, session_db, required);
        }
        crate::planner::logical::ResolvedQuery::RecursiveCte(r) => {
            query_privileges(&r.seed, temp, catalog, session_db, required);
            query_privileges(&r.recursive, temp, catalog, session_db, required);
        }
        crate::planner::logical::ResolvedQuery::CteWorkTable { .. } => {}
    }
}

/// Extract privileges for a `ResolvedUnion`.
fn union_privileges(
    union: &crate::planner::logical::ResolvedUnion,
    temp: &SessionStorage,
    catalog: &Catalog,
    session_db: &str,
    required: &mut Vec<crate::sql::PrivilegeRequirement>,
) {
    query_privileges(&union.left, temp, catalog, session_db, required);
    query_privileges(&union.right, temp, catalog, session_db, required);
    for item in &union.order_by {
        expr_privileges(&item.expr, temp, catalog, session_db, required);
    }
}

/// SELECT (and locking-read UPDATE|DELETE|LOCK TABLES when `table_ref.scan_lock.is_some()`)
/// on every permanent table and view a query reads from, in its FROM clause,
/// joins, and all subqueries inside expressions.
///
/// Expanded views carry [`ViewSecurity`] so the caller is checked on the view
/// itself while underlying tables are checked under `DEFINER` (1449/1356) or
/// `INVOKER` (1356) rights, recursively across nested views.
fn select_privileges(
    select: &crate::planner::logical::ResolvedSelect,
    temp: &SessionStorage,
    catalog: &Catalog,
    session_db: &str,
    required: &mut Vec<crate::sql::PrivilegeRequirement>,
) {
    let refs = select
        .from
        .iter()
        .chain(select.joins.iter().map(|join| &join.table));
    for table_ref in refs {
        let locking_read = table_ref.scan_lock.is_some();
        if let (Some(vs), Some(inner)) = (&table_ref.view_security, &table_ref.inner_query) {
            required.push(RequiredPrivilege::select(&vs.view.database, &vs.view.table).into());
            if locking_read {
                required.push(crate::sql::PrivilegeRequirement::AnyOf(vec![
                    RequiredPrivilege::update(&vs.view.database, &vs.view.table),
                    RequiredPrivilege::delete(&vs.view.database, &vs.view.table),
                    RequiredPrivilege::lock_tables(&vs.view.database, &vs.view.table),
                ]));
            }
            let mut inner_reqs = Vec::new();
            query_privileges(inner, temp, catalog, &vs.view.database, &mut inner_reqs);
            match vs.sql_security {
                crate::sql::SqlSecurity::Definer => {
                    required.push(crate::sql::PrivilegeRequirement::AsViewDefiner {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        definer: vs.definer.clone(),
                        requirements: inner_reqs,
                    });
                }
                crate::sql::SqlSecurity::Invoker => {
                    required.push(crate::sql::PrivilegeRequirement::AsViewInvoker {
                        database: vs.view.database.clone(),
                        view: vs.view.table.clone(),
                        requirements: inner_reqs,
                    });
                }
            }
            continue;
        }
        match (&table_ref.table, &table_ref.inner_query) {
            (Some(table), _) => {
                if !crate::catalog::info_schema::is_info_schema_db(&table.database)
                    && !crate::catalog::info_schema::is_perf_schema_db(&table.database)
                    && !temp.is_temp_table(table)
                {
                    required.push(RequiredPrivilege::select(&table.database, &table.table).into());
                    if locking_read {
                        required.push(crate::sql::PrivilegeRequirement::AnyOf(vec![
                            RequiredPrivilege::update(&table.database, &table.table),
                            RequiredPrivilege::delete(&table.database, &table.table),
                            RequiredPrivilege::lock_tables(&table.database, &table.table),
                        ]));
                    }
                }
            }
            (None, Some(inner)) => query_privileges(inner, temp, catalog, session_db, required),
            // JSON_TABLE or DUAL
            (None, None) => {
                if let Some(jt) = &table_ref.json_table {
                    expr_privileges(&jt.json_expr, temp, catalog, session_db, required);
                }
            }
        }
    }
    // What its expressions read: a subquery or stored function anywhere in them.
    for item in &select.columns {
        if let crate::planner::logical::ResolvedSelectItem::Expr { expr, .. } = item {
            expr_privileges(expr, temp, catalog, session_db, required);
        }
    }
    for join in &select.joins {
        if let Some(condition) = &join.condition {
            expr_privileges(condition, temp, catalog, session_db, required);
        }
    }
    let rest = select
        .filter
        .iter()
        .chain(&select.group_by)
        .chain(&select.having)
        .chain(select.order_by.iter().map(|item| &item.expr));
    for expr in rest {
        expr_privileges(expr, temp, catalog, session_db, required);
    }
}

/// The SELECT / EXECUTE privileges that subqueries and stored functions in `expr` need.
fn expr_privileges(
    expr: &crate::planner::logical::ResolvedExpr,
    temp: &SessionStorage,
    catalog: &Catalog,
    session_db: &str,
    required: &mut Vec<crate::sql::PrivilegeRequirement>,
) {
    use crate::planner::logical::ResolvedExpr as E;
    match expr {
        E::Column(_) | E::Literal(_) | E::UserVariable { .. } | E::SystemVariable { .. } => {}
        E::BinaryOp { left, right, .. } => {
            expr_privileges(left, temp, catalog, session_db, required);
            expr_privileges(right, temp, catalog, session_db, required);
        }
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::BooleanTest { expr, .. }
        | E::Cast { expr, .. }
        | E::Collate { expr, .. } => expr_privileges(expr, temp, catalog, session_db, required),
        E::Function {
            name,
            args,
            order_by,
            ..
        } => {
            let lower = name.to_ascii_lowercase();
            if lower == "load_file" {
                required.push(RequiredPrivilege::global(Privilege::File).into());
            }
            let (fn_db, fn_name) = match lower.split_once('.') {
                Some((d, n)) => (d, n),
                None => (session_db, lower.as_str()),
            };
            if let Some(def) = catalog.get_procedure(fn_db, fn_name) {
                if def.returns_type.is_some() {
                    required.push(
                        RequiredPrivilege::execute_routine(
                            crate::sql::RoutineKind::Function,
                            &def.database,
                            &def.name,
                        )
                        .into(),
                    );
                    if def.sql_security == crate::sql::SqlSecurity::Definer {
                        required.push(crate::sql::PrivilegeRequirement::AsViewDefiner {
                            database: def.database.clone(),
                            view: def.name.clone(),
                            definer: def.definer.clone(),
                            requirements: Vec::new(),
                        });
                    }
                }
            }
            for arg in args {
                expr_privileges(arg, temp, catalog, session_db, required);
            }
            for (ob, _) in order_by {
                expr_privileges(ob, temp, catalog, session_db, required);
            }
        }
        E::InList { expr, list, .. } => {
            expr_privileges(expr, temp, catalog, session_db, required);
            for item in list {
                expr_privileges(item, temp, catalog, session_db, required);
            }
        }
        E::Between {
            expr, low, high, ..
        } => {
            expr_privileges(expr, temp, catalog, session_db, required);
            expr_privileges(low, temp, catalog, session_db, required);
            expr_privileges(high, temp, catalog, session_db, required);
        }
        E::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => {
            for e in operand
                .iter()
                .map(|b| b.as_ref())
                .chain(conditions)
                .chain(results)
                .chain(else_result.iter().map(|b| b.as_ref()))
            {
                expr_privileges(e, temp, catalog, session_db, required);
            }
        }
        E::ScalarSubquery { query, .. } | E::ExistsSubquery { query, .. } => {
            query_privileges(query, temp, catalog, session_db, required)
        }
        E::InSubquery { expr, query, .. } | E::QuantifiedSubquery { expr, query, .. } => {
            expr_privileges(expr, temp, catalog, session_db, required);
            query_privileges(query, temp, catalog, session_db, required);
        }
        E::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for e in args
                .iter()
                .chain(partition_by)
                .chain(order_by.iter().map(|(e, _)| e))
            {
                expr_privileges(e, temp, catalog, session_db, required);
            }
        }
    }
}

/// Split the leading `[db.]name` token (respecting backtick quoting, doubled
/// backticks, and optional whitespace around `.`) from the remainder of a
/// statement text.
fn extract_object_token(input: &str) -> (&str, &str) {
    let s = input.trim_start();
    let scan_ident = |start: usize| -> usize {
        let bytes = s.as_bytes();
        let mut i = start;
        let mut in_bt = false;
        while i < bytes.len() {
            match bytes[i] {
                b'`' => {
                    if in_bt && i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                        i += 2;
                        continue;
                    }
                    in_bt = !in_bt;
                    i += 1;
                }
                b';' if !in_bt => break,
                b if !in_bt && b.is_ascii_whitespace() => break,
                _ => i += 1,
            }
        }
        i
    };

    let mut end = scan_ident(0);
    // Handle `db . tbl` where whitespace surrounds the qualifying dot.
    let after_first = s[end..].trim_start();
    if let Some(after_dot) = after_first.strip_prefix('.') {
        let after_dot_trimmed = after_dot.trim_start();
        let offset = s.len() - after_dot_trimmed.len();
        let end2 = scan_ident(offset);
        if end2 > offset {
            end = end2;
        }
    }
    (&s[..end], s[end..].trim_start())
}

/// Extract a leading `LIKE 'pattern'` string literal from the tail of a `SHOW` command.
fn extract_leading_like_pattern(tail: &str) -> Option<String> {
    let trimmed = tail.trim();
    if trimmed.len() < 5 || !trimmed[..4].eq_ignore_ascii_case("LIKE") {
        return None;
    }
    let after = trimmed[4..].trim_start();
    if after.len() == trimmed.len() - 4 {
        return None;
    }
    let bytes = after.as_bytes();
    let quote = *bytes.first()?;
    if quote != b'\'' && quote != b'"' {
        return None;
    }
    let mut out = String::new();
    let mut chars = after[1..].chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(next) = chars.next() {
                if next == quote as char {
                    out.push(next);
                } else {
                    out.push('\\');
                    out.push(next);
                }
            }
        } else if c == quote as char {
            if chars.peek() == Some(&(quote as char)) {
                chars.next();
                out.push(c);
            } else {
                return Some(out);
            }
        } else {
            out.push(c);
        }
    }
    Some(out)
}

/// Match `DESCRIBE`/`DESC`/`EXPLAIN` table forms (passing `EXPLAIN SELECT ...` and
/// `DESCRIBE FORMAT=...` through to `EXPLAIN`) and
/// `SHOW [FULL] {COLUMNS | FIELDS} {FROM | IN} [db.]t [{FROM | IN} db]`.
fn parse_describe_target<'a>(
    sql_trimmed: &'a str,
    sql_upper: &str,
) -> Option<(&'a str, &'a str, bool)> {
    // Strip leading `DESCRIBE ` / `DESC ` / `EXPLAIN `
    if let Some(prefix_len) = if sql_upper.starts_with("DESCRIBE ") {
        Some("DESCRIBE ".len())
    } else if sql_upper.starts_with("DESC ") {
        Some("DESC ".len())
    } else if sql_upper.starts_with("EXPLAIN ") {
        Some("EXPLAIN ".len())
    } else {
        None
    } {
        let rest = sql_trimmed[prefix_len..].trim_start();
        if rest.starts_with('(') {
            return None;
        }
        let first = rest.split_whitespace().next().unwrap_or("");
        let first_kw = first.split('=').next().unwrap_or(first);
        if matches!(
            first_kw.to_ascii_uppercase().as_str(),
            "SELECT"
                | "INSERT"
                | "UPDATE"
                | "DELETE"
                | "REPLACE"
                | "WITH"
                | "FORMAT"
                | "EXPLAIN"
                | "TABLE"
                | "VALUES"
                | "ANALYZE"
                | "FOR"
                | "EXTENDED"
                | "PARTITIONS"
        ) {
            return None;
        }
        let (tok, trailing) = extract_object_token(rest);
        if tok.is_empty() {
            return None;
        }
        return Some((tok, trailing, false));
    }

    // Match `SHOW [FULL] {COLUMNS | FIELDS} {FROM | IN} <target> [<trailing>]`
    let mut rest = sql_trimmed;
    let strip_kw = |s: &'a str, kw: &str| -> Option<&'a str> {
        let s = s.trim_start();
        if s.len() >= kw.len()
            && s[..kw.len()].eq_ignore_ascii_case(kw)
            && s[kw.len()..].starts_with(char::is_whitespace)
        {
            Some(s[kw.len()..].trim_start())
        } else {
            None
        }
    };
    rest = strip_kw(rest, "SHOW")?;
    let full = if let Some(after_full) = strip_kw(rest, "FULL") {
        rest = after_full;
        true
    } else {
        false
    };
    rest = strip_kw(rest, "COLUMNS").or_else(|| strip_kw(rest, "FIELDS"))?;
    rest = strip_kw(rest, "FROM").or_else(|| strip_kw(rest, "IN"))?;
    let (tok, trailing) = extract_object_token(rest);
    if tok.is_empty() {
        return None;
    }
    Some((tok, trailing, full))
}

/// The parts of a name as written in a statement's text: `t`, `db.t`,
/// with or without backquotes. A dot inside backquotes is part of the name;
/// a doubled backquote inside them is one backquote.
fn name_parts(written: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut part = String::new();
    let mut quoted = false;
    let mut chars = written.trim().chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '`' if quoted && chars.peek() == Some(&'`') => {
                chars.next();
                part.push('`');
            }
            '`' => quoted = !quoted,
            '.' if !quoted => parts.push(std::mem::take(&mut part).trim().to_string()),
            c => part.push(c),
        }
    }
    parts.push(part.trim().to_string());
    parts
}

#[cfg(test)]
mod bind_tests {
    use super::*;

    #[test]
    fn parameters_are_values() {
        let s = |t: &str| Datum::String(t.to_string());
        assert_eq!(param_literal(&s("it's")).unwrap(), "'it''s'");
        assert_eq!(
            param_literal(&s("a\\'b")).unwrap(),
            "CONCAT('a', CHAR(92), '''b')"
        );
        assert_eq!(param_literal(&Datum::Int(-3)).unwrap(), "-3");
        assert_eq!(param_literal(&Datum::Null).unwrap(), "NULL");
        assert_eq!(
            param_literal(&Datum::Bytes(vec![0, 0x27])).unwrap(),
            "X'0027'"
        );
        assert!(param_literal(&Datum::Float(f64::NAN)).is_none());
        assert_eq!(
            bind_placeholders("SET @a = ?, @b = '?', c = ?", &[s("x"), Datum::Int(1)]).unwrap(),
            "SET @a = 'x', @b = '?', c = 1"
        );
        assert!(bind_placeholders("SET @a = ?", &[]).is_none());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::executor::error::{ExecutorError, ExecutorResult};
    use crate::executor::row::Row;
    use crate::planner::logical::OutputColumn;
    use crate::storage::StorageError;
    use async_trait::async_trait;
    use parking_lot::Mutex;
    use std::any::Any;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    struct RecordingSink {
        errors: Arc<Mutex<Vec<QueryError>>>,
        rows: usize,
    }

    impl RecordingSink {
        fn new(errors: Arc<Mutex<Vec<QueryError>>>) -> Self {
            Self { errors, rows: 0 }
        }
    }

    #[async_trait]
    impl ResponseSink for RecordingSink {
        fn accepts_multiple_results(&self) -> bool {
            false
        }
        fn begin_result_set(&mut self, _columns: &[OutputColumn], _schema: &str) {}
        fn row(&mut self, _row: &Row) {
            self.rows += 1;
        }
        fn end_result_set(&mut self, _status: Status) {}
        fn ok(&mut self, _info: OkInfo, _status: Status) {}
        fn error(&mut self, error: &QueryError) {
            self.errors.lock().push(error.clone());
        }
        fn buffered_bytes(&self) -> usize {
            0
        }
        async fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
    }

    struct FailMidStreamExecutor {
        emitted_first: bool,
        err: Option<ExecutorError>,
    }

    #[async_trait]
    impl Executor for FailMidStreamExecutor {
        async fn open(&mut self) -> ExecutorResult<()> {
            Ok(())
        }
        async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
            if !self.emitted_first {
                self.emitted_first = true;
                out.push(Row::new(vec![Datum::Int(1)]));
                return Ok(());
            }
            Err(self
                .err
                .take()
                .expect("FailMidStreamExecutor polled after error"))
        }
        async fn close(&mut self) -> ExecutorResult<()> {
            Ok(())
        }
    }

    async fn make_test_query_engine(
        errors: Arc<Mutex<Vec<QueryError>>>,
    ) -> (QueryEngine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let lsm_dir = dir.path().join("lsm");
        let io = crate::io::IoEngine::new(crate::io::IoBackend::from_env().unwrap()).unwrap();
        let storage: Arc<dyn StorageEngine> = Arc::new(
            crate::storage::LsmEngine::open(
                io.clone(),
                crate::storage::LsmConfig {
                    dir: lsm_dir,
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
        let log_store = crate::raft::LogStore::open(
            io,
            crate::raft::LogStoreConfig::for_data_dir(dir.path(), crate::raft::Durability::Os),
        )
        .await
        .unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::with_system_tables()));
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_pem = cert.cert.pem();
        let key_pem = cert.signing_key.serialize_pem();
        let raft_tls = crate::tls::RaftTlsConfig::from_pem_with_ca(
            cert_pem.as_bytes(),
            key_pem.as_bytes(),
            cert_pem.as_bytes(),
        )
        .unwrap();
        let raft_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let raft_node = Arc::new(
            RaftNode::new(
                1,
                raft_addr,
                raft_tls,
                storage.clone(),
                catalog.clone(),
                log_store,
                true,
            )
            .await
            .unwrap(),
        );
        let txn_manager = Arc::new(TransactionManager::new());
        let ctx = ServerContext::new(storage, catalog, txn_manager, raft_node);
        let engine = QueryEngine::new(
            1,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 3307),
            &ctx,
            Box::new(RecordingSink::new(errors)),
        );
        (engine, dir)
    }

    #[tokio::test]
    async fn stream_rows_maps_mid_stream_executor_errors_accurately() {
        let errors = Arc::new(Mutex::new(Vec::new()));
        let (mut engine, _dir) = make_test_query_engine(errors.clone()).await;
        let cols = vec![OutputColumn {
            id: 0,
            name: "c".to_string(),
            data_type: DataType::Int,
            nullable: false,
            collation: crate::collation::CollationId::Binary,
            type_meta: Default::default(),
        }];

        let cases: Vec<(ExecutorError, u16, &str)> = vec![
            (
                ExecutorError::Storage(StorageError::CorruptedBlock {
                    offset: 4096,
                    expected: 0xdeadbeef,
                    actual: 0xbadc0ffe,
                }),
                codes::ER_UNKNOWN_ERROR,
                states::GENERAL_ERROR,
            ),
            (
                ExecutorError::Internal("boom".to_string()),
                codes::ER_UNKNOWN_ERROR,
                states::GENERAL_ERROR,
            ),
            (
                ExecutorError::Storage(StorageError::SnapshotInvalidated { seq: 4, fence: 9 }),
                1412,
                states::GENERAL_ERROR,
            ),
            (
                ExecutorError::TableNotFound("t".to_string()),
                codes::ER_BAD_TABLE_ERROR,
                states::NO_SUCH_TABLE,
            ),
            (
                ExecutorError::NullValue("c".to_string()),
                codes::ER_BAD_NULL_ERROR,
                "23000",
            ),
            (
                ExecutorError::InvalidArgumentForLogarithm("bad log".to_string()),
                codes::ER_INVALID_ARGUMENT_FOR_LOGARITHM,
                "2201E",
            ),
            (
                ExecutorError::DataOutOfRange("BIGINT value is out of range".to_string()),
                codes::ER_DATA_OUT_OF_RANGE,
                "22003",
            ),
            (
                ExecutorError::TruncatedWrongValue(
                    "Truncated incorrect DOUBLE value: 'x'".to_string(),
                ),
                codes::ER_TRUNCATED_WRONG_VALUE,
                "22007",
            ),
        ];

        for (err, expected_code, expected_state) in cases {
            errors.lock().clear();
            let mut exec = FailMidStreamExecutor {
                emitted_first: false,
                err: Some(err),
            };
            let start = engine.statement_start();
            engine.stream_rows(&cols, &mut exec, start).await.unwrap();
            let recorded = errors.lock();
            assert_eq!(recorded.len(), 1, "expected exactly one error");
            assert_eq!(
                recorded[0].code, expected_code,
                "wrong MySQL error code for message: {}",
                recorded[0].message
            );
            assert_eq!(
                recorded[0].sqlstate, expected_state,
                "wrong SQLSTATE for message: {}",
                recorded[0].message
            );
        }
    }
}

/// What `PREPARE name FROM ...` names as its statement.
enum PrepareSource {
    /// A string literal's value.
    Text(String),
    /// A user variable (lower-cased, without its `@`).
    Variable(String),
}

/// `source` read as one string literal (its value, escapes undone, as
/// MySQL reads it) or one user variable; `None` for anything else.
fn prepare_source(source: &str) -> Option<PrepareSource> {
    use sqlparser::tokenizer::{Token, Tokenizer};
    let dialect = sqlparser::dialect::MySqlDialect {};
    let tokens = Tokenizer::new(&dialect, source).tokenize().ok()?;
    let mut significant = tokens
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)));
    match (significant.next()?, significant.next()) {
        (Token::SingleQuotedString(text) | Token::DoubleQuotedString(text), None) => {
            Some(PrepareSource::Text(text))
        }
        // `@name`, `@`name``, `@'name'`, `@"name"`.
        _ => crate::sql::parser::user_variable_ref(source).map(PrepareSource::Variable),
    }
}

/// `EXECUTE` or `{DEALLOCATE | DROP} PREPARE`, read as MySQL reads it.
#[derive(Debug, PartialEq)]
enum SqlPsCommand {
    /// `EXECUTE name [USING @var [, @var] ...]`: the statement's name
    /// (lower-cased) and the user variables (lower-cased, without `@`).
    Execute { name: String, vars: Vec<String> },
    /// `{DEALLOCATE | DROP} PREPARE name`: the name, lower-cased.
    Deallocate(String),
}

/// `sql` read as `EXECUTE` or `{DEALLOCATE | DROP} PREPARE`: `None` when
/// it is neither, `Some(Err(near))` when it is one but not well formed
/// (MySQL's error 1064; `near` is the text from the first token not
/// understood).
/// Parse `KILL [CONNECTION | QUERY] <expr>` using the MySQL tokenizer so
/// `KILL @id`, `KILL CONNECTION_ID()`, and arithmetic expressions work.
fn parse_kill_statement(sql: &str) -> Option<(bool, String)> {
    use sqlparser::tokenizer::Token;
    let toks = crate::sql::routine::tokenize_with_byte_spans(sql).ok()?;
    let (Token::Word(w0), _, _) = toks.first()? else {
        return None;
    };
    if w0.quote_style.is_some() || !w0.value.eq_ignore_ascii_case("KILL") {
        return None;
    }
    let mut pos = 1usize;
    let mut query_only = false;
    if let Some((Token::Word(w1), _, _)) = toks.get(pos) {
        if w1.quote_style.is_none() {
            if w1.value.eq_ignore_ascii_case("QUERY") {
                query_only = true;
                pos += 1;
            } else if w1.value.eq_ignore_ascii_case("CONNECTION") {
                pos += 1;
            }
        }
    }
    let end = toks
        .iter()
        .rposition(|(t, _, _)| !matches!(t, Token::SemiColon))
        .map_or(pos, |i| i + 1);
    if pos >= end {
        return None;
    }
    let start_byte = toks[pos].1;
    let end_byte = toks[end - 1].2;
    Some((query_only, sql[start_byte..end_byte].trim().to_string()))
}

fn sql_ps_command(sql: &str) -> Option<Result<SqlPsCommand, String>> {
    use sqlparser::tokenizer::{Token, Tokenizer};
    let dialect = sqlparser::dialect::MySqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql).tokenize().ok()?;
    // Trailing `;`s and spaces end the statement.
    while matches!(
        tokens.last(),
        Some(Token::SemiColon) | Some(Token::Whitespace(_))
    ) {
        tokens.pop();
    }
    let mut pos = 0;
    // The next token that is not a space or a comment.
    let next = |pos: &mut usize| -> Option<Token> {
        while let Some(Token::Whitespace(_)) = tokens.get(*pos) {
            *pos += 1;
        }
        let token = tokens.get(*pos).cloned();
        *pos += 1;
        token
    };
    let is_keyword = |token: &Option<Token>, keyword: &str| {
        matches!(token, Some(Token::Word(w))
            if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(keyword))
    };
    // The text from the token at `at` to the end.
    let near = |at: usize| -> String {
        let at = (at..tokens.len())
            .find(|&i| !matches!(tokens[i], Token::Whitespace(_)))
            .unwrap_or(tokens.len());
        tokens[at..].iter().map(|t| t.to_string()).collect()
    };
    // A statement name: one plain or backquoted word.
    let name = |token: Option<Token>| match token {
        Some(Token::Word(w)) if matches!(w.quote_style, None | Some('`')) => {
            Some(w.value.to_lowercase())
        }
        _ => None,
    };

    let first = next(&mut pos);
    let execute = is_keyword(&first, "EXECUTE");
    if !execute {
        if !is_keyword(&first, "DEALLOCATE") && !is_keyword(&first, "DROP") {
            return None;
        }
        if !is_keyword(&next(&mut pos), "PREPARE") {
            return None;
        }
    }
    let at = pos;
    let Some(stmt) = name(next(&mut pos)) else {
        return Some(Err(near(at)));
    };
    if !execute {
        let at = pos;
        return Some(match next(&mut pos) {
            None => Ok(SqlPsCommand::Deallocate(stmt)),
            Some(_) => Err(near(at)),
        });
    }
    let mut vars = Vec::new();
    let at = pos;
    match next(&mut pos) {
        None => {
            return Some(Ok(SqlPsCommand::Execute { name: stmt, vars }));
        }
        token if is_keyword(&token, "USING") => {}
        Some(_) => return Some(Err(near(at))),
    }
    loop {
        // `@name`, or `@` right before a quoted name: `@`x``, `@'x'`.
        let at = pos;
        let var = match next(&mut pos) {
            Some(Token::Word(w)) if w.quote_style.is_none() && w.value.starts_with('@') => {
                let var = &w.value[1..];
                (!var.is_empty() && !var.starts_with('@')).then(|| var.to_lowercase())
            }
            Some(Token::AtSign) => match tokens.get(pos) {
                Some(Token::Word(w)) if w.quote_style.is_some() => {
                    pos += 1;
                    Some(w.value.to_lowercase())
                }
                Some(Token::SingleQuotedString(s)) | Some(Token::DoubleQuotedString(s)) => {
                    pos += 1;
                    Some(s.to_lowercase())
                }
                _ => None,
            },
            _ => None,
        };
        let Some(var) = var else {
            return Some(Err(near(at)));
        };
        vars.push(var);
        let at = pos;
        match next(&mut pos) {
            None => return Some(Ok(SqlPsCommand::Execute { name: stmt, vars })),
            Some(Token::Comma) => {}
            Some(_) => return Some(Err(near(at))),
        }
    }
}

/// A `PREPARE` statement's name, `text` read as one plain or backquoted
/// word, lower-cased (statement names ignore case, as in MySQL).
fn prepare_name(text: &str) -> Option<String> {
    use sqlparser::tokenizer::{Token, Tokenizer};
    let dialect = sqlparser::dialect::MySqlDialect {};
    let tokens = Tokenizer::new(&dialect, text).tokenize().ok()?;
    let mut significant = tokens
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)));
    let first = significant.next()?;
    if significant.next().is_some() {
        return None;
    }
    match first {
        Token::Word(w) if matches!(w.quote_style, None | Some('`')) => Some(w.value.to_lowercase()),
        _ => None,
    }
}

/// Validate MySQL trigger `NEW`/`OLD` row references at `CREATE TRIGGER` time.
///
/// Rejects `NEW.<col>` in `DELETE` triggers (1363), `OLD.<col>` in `INSERT`
/// triggers (1363), `SET NEW.<col> = ...` in `AFTER` triggers (1362), and
/// `SET OLD.<col> = ...` in any trigger (1362).
fn validate_trigger_row_refs(def: &crate::catalog::TriggerDef) -> Result<(), (u16, String)> {
    use crate::catalog::{TriggerEvent, TriggerTiming};
    use sqlparser::tokenizer::{Token, Tokenizer};

    let dialect = sqlparser::dialect::MySqlDialect {};
    let Ok(raw_tokens) = Tokenizer::new(&dialect, &def.body_sql).tokenize() else {
        return Ok(());
    };
    let sig: Vec<Token> = raw_tokens
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();

    let is_unquoted_kw = |tok: &Token, kw: &str| -> bool {
        matches!(tok, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw))
    };
    let is_stmt_boundary = |tok: &Token| -> bool {
        matches!(tok, Token::SemiColon)
            || is_unquoted_kw(tok, "BEGIN")
            || is_unquoted_kw(tok, "THEN")
            || is_unquoted_kw(tok, "ELSE")
            || is_unquoted_kw(tok, "DO")
            || is_unquoted_kw(tok, "REPEAT")
    };

    let mut in_set_stmt = false;
    let mut expect_assign_lhs = false;
    let mut paren_depth: usize = 0;

    for (i, tok) in sig.iter().enumerate() {
        match tok {
            Token::LParen => paren_depth += 1,
            Token::RParen => paren_depth = paren_depth.saturating_sub(1),
            Token::SemiColon => {
                in_set_stmt = false;
                expect_assign_lhs = false;
            }
            Token::Comma if in_set_stmt && paren_depth == 0 => {
                expect_assign_lhs = true;
            }
            _ => {}
        }

        if paren_depth == 0 && is_unquoted_kw(tok, "SET") {
            let at_stmt_start = i == 0 || is_stmt_boundary(&sig[i - 1]);
            if at_stmt_start {
                in_set_stmt = true;
                expect_assign_lhs = true;
                continue;
            }
        }

        let preceded_by_dot = i > 0 && matches!(sig[i - 1], Token::Period);
        let followed_by_dot_col = matches!(sig.get(i + 1), Some(Token::Period))
            && matches!(sig.get(i + 2), Some(Token::Word(_)));

        if !preceded_by_dot && followed_by_dot_col {
            let is_new = is_unquoted_kw(tok, "NEW");
            let is_old = is_unquoted_kw(tok, "OLD");
            if is_new && def.event == TriggerEvent::Delete {
                return Err((1363, "There is no NEW row in on DELETE trigger".to_string()));
            }
            if is_old && def.event == TriggerEvent::Insert {
                return Err((1363, "There is no OLD row in on INSERT trigger".to_string()));
            }
            let is_assign = expect_assign_lhs
                && matches!(sig.get(i + 3), Some(Token::Eq) | Some(Token::Assignment));
            if is_assign {
                if is_new && def.timing == TriggerTiming::After {
                    return Err((
                        1362,
                        "Updating of NEW row is not allowed in after trigger".to_string(),
                    ));
                }
                if is_old {
                    return Err((
                        1362,
                        "Updating of OLD row is not allowed in trigger".to_string(),
                    ));
                }
            }
        }

        if expect_assign_lhs
            && !matches!(tok, Token::Comma | Token::Period)
            && !is_unquoted_kw(tok, "NEW")
            && !is_unquoted_kw(tok, "OLD")
        {
            expect_assign_lhs = false;
        }
    }
    Ok(())
}

/// Create `out_path` exclusively (`create_new`) and run `write_fn` on the open
/// file. If `write_fn` fails, close the handle and delete the newly created
/// partial file so subsequent retries are not blocked by error 1086.
fn write_outfile_new_or_cleanup(
    out_path: &std::path::Path,
    write_fn: impl FnOnce(&mut std::fs::File) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(out_path)?;
    if let Err(e) = write_fn(&mut file) {
        drop(file);
        let _ = std::fs::remove_file(out_path);
        return Err(e);
    }
    Ok(())
}

#[cfg(test)]
mod outfile_cleanup_tests {
    use super::write_outfile_new_or_cleanup;
    use std::io::Write;

    #[test]
    fn failed_outfile_write_removes_partial_file_so_retry_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("export.tsv");

        let err = write_outfile_new_or_cleanup(&path, |f| {
            f.write_all(b"partial")?;
            Err(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "disk full",
            ))
        })
        .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::StorageFull);
        assert!(
            !path.exists(),
            "partial file must be removed after failed write"
        );

        // Retry with the same path succeeds instead of failing with AlreadyExists.
        write_outfile_new_or_cleanup(&path, |f| f.write_all(b"complete\n")).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"complete\n");

        // Existing completed file is still protected by create_new (AlreadyExists).
        let exists_err = write_outfile_new_or_cleanup(&path, |_| Ok(())).unwrap_err();
        assert_eq!(exists_err.kind(), std::io::ErrorKind::AlreadyExists);
    }
}
