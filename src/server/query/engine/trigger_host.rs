//! Runtime [`TriggerHost`] and [`StoredFunctionHost`] implementation backed by
//! the query layer and the unified typed [`RoutineStmt`] AST.
//!
//! Invoked directly from [`crate::executor::row_mutator::RowMutator`] (triggers)
//! and [`crate::executor::exec_expr::evaluate_awaiting`] (stored functions) so
//! both triggers and stored functions execute inside the invoking statement's
//! transaction context with:
//! - Full compound-program semantics (`BEGIN ... END`, `DECLARE` locals /
//!   conditions / cursors / `CONTINUE` & `EXIT` handlers, `IF` / `ELSEIF` /
//!   `ELSE`, `CASE`, `WHILE`, `LOOP`, `REPEAT`, `LEAVE`, `ITERATE`, labels,
//!   `SIGNAL` / `RESIGNAL`, `SELECT ... INTO`, `SET`, `CALL`, `RETURN`)
//! - Mutable `NEW.col` in `BEFORE INSERT` / `BEFORE UPDATE` triggers and
//!   read-only `OLD.col` in `UPDATE` / `DELETE` triggers
//! - `DEFINER` / `INVOKER` privilege enforcement via [`crate::sql::AclStore`]
//! - MySQL error 1422 (explicit/implicit commit disallowed in function/trigger)
//! - MySQL error 1442 (cannot modify a table already used by invoking statement)
//! - MySQL error 1415 (not allowed to return a result set from function/trigger)
//! - MySQL error 1321 (function ended without RETURN)
//! - Return-value and parameter coercion to declared MySQL types
//! - Lossless MySQL error-code & SQLSTATE propagation (including custom `SIGNAL`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use sqlparser::ast as sp;

use crate::catalog::{
    Catalog, ParamMode, ProcedureDef, TableName, TriggerDef, TriggerEvent, TriggerTiming,
};
use crate::collation::CollationId;
use crate::executor::context::TransactionContext;
use crate::executor::datum::Datum;
use crate::executor::engine::ExecutorEngine;
use crate::executor::error::{ExecutorError, ExecutorResult};
use crate::executor::exec_expr::{empty_params, CompiledPlan};
use crate::executor::procedure::{datum_is_true, CursorState, StoredFunctionHost};
use crate::executor::row::Row;
use crate::executor::trigger::{
    split_trigger_set, substitute_trigger_expr, substitute_trigger_stmt, TriggerHost,
    TriggerRowValues, TriggerSetItem,
};
use crate::planner::logical::builder::LogicalPlanBuilder;
use crate::planner::logical::{ResolvedColumn, ResolvedStatement};
use crate::planner::optimizer::Optimizer;
use crate::planner::physical::PhysicalPlanner;
use crate::raft::RaftNode;
use crate::server::session::UserVariables;
use crate::server::temp_store::SessionStorage;
use crate::sql::routine::{
    parse_routine_body, ConditionValue, HandlerAction, IntoTarget, RoutineBlock, RoutineStmt,
    SignalItem, SignalTarget,
};
use crate::sql::{
    AclStore, DiagnosticsArea, EffectivePrivileges, RequiredPrivilege, Resolver, RoutineKind,
    SqlSecurity, TypeChecker,
};
use crate::txn::write_set::WriteSet;
use crate::txn::{MvccStorage, ReadView};

use super::routine::{
    coerce_routine_datum, extract_out_target, parse_call_statement, parse_routine_var_set,
    restore_local, ConditionInfo, RoutineFlow, RoutineRuntime, RoutineScopeFrame,
    MAX_LOOP_ITERATIONS,
};
use super::{
    commits_implicitly, ends_transaction, executor_error_code_and_state, metadata_lock_error,
    sql_query_error, COMMIT_IN_TRIGGER, NOT_PRIMARY,
};

/// Maximum nested trigger / stored-function / subprogram depth.
const MAX_SUBPROGRAM_DEPTH: u32 = 32;

/// Active trigger row bindings passed through compound-statement execution.
struct TriggerRowCtx<'a> {
    columns: &'a [ResolvedColumn],
    timing: TriggerTiming,
    event: TriggerEvent,
    old_row: Option<&'a Row>,
    new_row: Option<&'a mut Row>,
}

/// Query-layer implementation of [`TriggerHost`] and [`StoredFunctionHost`].
pub(super) struct EngineTriggerHost {
    pub catalog: Arc<RwLock<Catalog>>,
    pub mvcc: Arc<MvccStorage>,
    pub raft_node: Arc<RaftNode>,
    pub acl_store: Arc<AclStore>,
    pub temp: Arc<SessionStorage>,
    pub mdl: Arc<crate::txn::MdlSession>,
    pub fallback_mdl_owner: u64,
    pub metadata_lock_wait: Duration,
    pub user_variables: UserVariables,
    pub connection_collation: CollationId,
    pub client_host: String,
    pub foreign_key_checks: bool,
    pub trigger_depth: u32,
    /// All tables currently in use by the invoking statement and ancestor
    /// triggers / stored functions. Any write to a table in this set raises
    /// MySQL error 1442.
    pub active_tables: Arc<HashSet<TableName>>,
    pub read_only_txn: bool,
    /// Whether this node is a read-only secondary (writes fail with 1290).
    pub read_only_server: bool,
    /// Current session default database (for resolving unqualified stored functions).
    pub session_db: Option<String>,
    /// Invoker's effective privileges (for `EXECUTE` check and `SQL SECURITY INVOKER`).
    pub caller_privs: Arc<EffectivePrivileges>,
    /// Owning connection's processlist activity slot (so `PROCESSLIST.Info`
    /// reflects the active trigger body statement, matching MySQL).
    pub activity: Option<Arc<Mutex<crate::server::connections::Activity>>>,
}

/// RAII guard that updates `PROCESSLIST.Info` for the duration of one trigger
/// body statement and restores the previous statement text on exit/drop.
struct ActivityInfoGuard {
    activity: Option<Arc<Mutex<crate::server::connections::Activity>>>,
    prev: Option<Arc<str>>,
}

impl Drop for ActivityInfoGuard {
    fn drop(&mut self) {
        if let Some(ref act) = self.activity {
            act.lock().info = self.prev.take();
        }
    }
}

impl EngineTriggerHost {
    fn push_activity_info(&self, stmt_sql: &str) -> ActivityInfoGuard {
        let prev = self.activity.as_ref().map(|act| {
            let mut guard = act.lock();
            guard.info.replace(Arc::from(stmt_sql))
        });
        ActivityInfoGuard {
            activity: self.activity.clone(),
            prev: prev.flatten(),
        }
    }

    fn make_child_host(
        &self,
        child_active: Arc<HashSet<TableName>>,
        child_db: &str,
        exec_privs: &EffectivePrivileges,
        depth_delta: u32,
    ) -> Arc<Self> {
        Arc::new(EngineTriggerHost {
            catalog: Arc::clone(&self.catalog),
            mvcc: Arc::clone(&self.mvcc),
            raft_node: Arc::clone(&self.raft_node),
            acl_store: Arc::clone(&self.acl_store),
            temp: Arc::clone(&self.temp),
            mdl: Arc::clone(&self.mdl),
            fallback_mdl_owner: self.fallback_mdl_owner,
            metadata_lock_wait: self.metadata_lock_wait,
            user_variables: self.user_variables.clone(),
            connection_collation: self.connection_collation,
            client_host: self.client_host.clone(),
            foreign_key_checks: self.foreign_key_checks,
            trigger_depth: self.trigger_depth.saturating_add(depth_delta),
            active_tables: child_active,
            read_only_txn: self.read_only_txn,
            read_only_server: self.read_only_server,
            session_db: Some(child_db.to_string()),
            caller_privs: Arc::new(exec_privs.clone()),
            activity: self.activity.clone(),
        })
    }

    async fn acquire_subprogram_mdl(
        &self,
        used_tables: &[TableName],
        write_targets: &[TableName],
        ctx: &TransactionContext,
    ) -> ExecutorResult<()> {
        if used_tables.is_empty() {
            return Ok(());
        }
        let owner = if ctx.txn_id != 0 {
            ctx.txn_id
        } else {
            self.fallback_mdl_owner
        };
        let wait = self.metadata_lock_wait;
        for name in used_tables {
            if self.temp.is_temp_table(name)
                || name.database.eq_ignore_ascii_case("information_schema")
                || name.database.eq_ignore_ascii_case("performance_schema")
            {
                continue;
            }
            let res = if write_targets.contains(name) {
                self.mdl.lock_shared_write(owner, name, wait).await
            } else {
                self.mdl.lock_shared(owner, name, wait).await
            };
            if let Err(e) = res {
                return Err(match metadata_lock_error(e) {
                    crate::server::query::error::ProtocolError::Executor(exec_err) => exec_err,
                    other => ExecutorError::Internal(other.to_string()),
                });
            }
        }
        Ok(())
    }

    fn resolve_definer_privileges(
        &self,
        definer: &crate::sql::AccountId,
    ) -> ExecutorResult<EffectivePrivileges> {
        let snap = self.acl_store.snapshot();
        if !snap.account_or_role_exists(definer) {
            let err = crate::sql::AuthzError::no_such_definer(definer);
            return Err(ExecutorError::mysql(err.code, err.sql_state, err.message));
        }
        let roles = snap
            .get_user(definer)
            .map(|u| snap.login_roles(u, false))
            .unwrap_or_default();
        Ok(snap.compile_effective(definer, &roles))
    }

    /// Execute a `SELECT` / `UNION` query inside a stored function or trigger,
    /// returning `(columns, rows)` with `routine_locals` and optional `NEW`/`OLD`
    /// row bindings applied.
    async fn execute_select_in_subprogram(
        &self,
        select_sql: &str,
        locals: &HashMap<String, Datum>,
        trig: Option<&TriggerRowCtx<'_>>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        ctx: &TransactionContext,
    ) -> ExecutorResult<(Vec<crate::planner::logical::OutputColumn>, Vec<Row>)> {
        let mut stmt =
            crate::sql::Parser::parse_one(select_sql).map_err(|e| sql_err_to_exec(&e))?;
        if let Some(tr) = trig {
            let row_vals =
                TriggerRowValues::from_rows(tr.columns, tr.old_row, tr.new_row.as_deref());
            stmt = substitute_trigger_stmt(&stmt, &row_vals, tr.event)?;
        }
        self.execute_select_stmt_in_subprogram(stmt, locals, database, exec_privs, ctx)
            .await
    }

    /// Execute an already-parsed `SELECT` / `UNION` AST inside a stored function
    /// or trigger without round-tripping through SQL formatting.
    async fn execute_select_stmt_in_subprogram(
        &self,
        stmt: sp::Statement,
        locals: &HashMap<String, Datum>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        ctx: &TransactionContext,
    ) -> ExecutorResult<(Vec<crate::planner::logical::OutputColumn>, Vec<Row>)> {
        let (compiled, reqs, used_tables, child_active) = {
            let temp_map = self.temp.table_defs_snapshot();
            let catalog_guard = self.catalog.read();
            let resolver = Resolver::new(&catalog_guard)
                .for_session(temp_map.as_ref(), Some(database.to_string()))
                .with_connection_collation(self.connection_collation)
                .with_routine_locals(Some(locals));
            let resolved = resolver.resolve(stmt).map_err(|e| sql_err_to_exec(&e))?;
            let used_tables = resolver.used_tables();
            let sql_mode = crate::executor::coerce::sql_mode_from_vars(&self.user_variables);
            TypeChecker::check_with_mode(&resolved, sql_mode).map_err(|e| sql_err_to_exec(&e))?;
            let reqs = super::required_privileges_for_stmt(
                &resolved,
                &self.temp,
                &catalog_guard,
                database,
            );
            let mut next_active = (*self.active_tables).clone();
            for t in &used_tables {
                next_active.insert(t.clone());
            }
            let logical = LogicalPlanBuilder::build(resolved)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            let optimized = Optimizer::with_collation(self.connection_collation).optimize(logical);
            let physical =
                PhysicalPlanner::plan_with_temp(optimized, &catalog_guard, temp_map.as_ref())
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            let compiled =
                CompiledPlan::compile_with_collation(physical, self.connection_collation);
            (compiled, reqs, used_tables, Arc::new(next_active))
        };

        exec_privs
            .authorize_with_acl(&self.acl_store, &reqs, &self.client_host)
            .map_err(|e| ExecutorError::mysql(e.code, e.sql_state, e.message))?;

        self.acquire_subprogram_mdl(&used_tables, &[], ctx).await?;

        let child_host = self.make_child_host(child_active, database, exec_privs, 0);
        let stmt_ctx = ctx.with_reads_at(ctx.write_set_mark());
        let engine = ExecutorEngine::with_raft(
            Arc::clone(&self.mvcc),
            Arc::clone(&self.catalog),
            Some(stmt_ctx),
            Arc::clone(&self.raft_node),
            self.user_variables.clone(),
        )
        .with_temp_storage(Arc::clone(&self.temp))
        .with_collation(self.connection_collation)
        .with_trigger_host(child_host.clone())
        .with_stored_fn_host(child_host);

        let columns = compiled.output_columns.clone();
        let mut executor = engine
            .build_compiled_async(&compiled, empty_params())
            .await?;
        executor.open().await?;
        let rows = crate::executor::collect_rows(executor.as_mut()).await?;
        executor.close().await?;
        Ok((columns, rows))
    }

    /// Evaluate a SQL expression string inside a stored function or trigger.
    async fn eval_subprogram_expr_str(
        &self,
        expr_sql: &str,
        locals: &HashMap<String, Datum>,
        trig: Option<&TriggerRowCtx<'_>>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        ctx: &TransactionContext,
    ) -> ExecutorResult<Datum> {
        let trimmed = expr_sql.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("NULL") {
            return Ok(Datum::Null);
        }
        if trimmed.eq_ignore_ascii_case("TRUE") {
            return Ok(Datum::Int(1));
        }
        if trimmed.eq_ignore_ascii_case("FALSE") {
            return Ok(Datum::Int(0));
        }
        if let Ok(n) = trimmed.parse::<i64>() {
            return Ok(Datum::Int(n));
        }
        if let Some(uvar) = crate::sql::parser::user_variable_ref(trimmed) {
            return Ok(self
                .user_variables
                .read()
                .get(&uvar)
                .cloned()
                .unwrap_or(Datum::Null));
        }
        if !trimmed.is_empty()
            && trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            if let Some(v) = locals.get(&trimmed.to_ascii_lowercase()) {
                return Ok(v.clone());
            }
        }
        let select_sql = format!("SELECT ({trimmed})");
        let (_, rows) = self
            .execute_select_in_subprogram(&select_sql, locals, trig, database, exec_privs, ctx)
            .await?;
        Ok(rows
            .first()
            .and_then(|r| r.get_opt(0))
            .cloned()
            .unwrap_or(Datum::Null))
    }

    /// Evaluate a pre-parsed `sp::Expr` inside a trigger (used for `SET NEW.col = expr`).
    /// Builds the `SELECT <expr>` AST directly without stringifying so backslashes
    /// and quotes inside substituted `NEW`/`OLD` strings are never corrupted or re-parsed.
    async fn eval_trigger_ast_expr(
        &self,
        expr: sp::Expr,
        locals: &HashMap<String, Datum>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        ctx: &TransactionContext,
    ) -> ExecutorResult<Datum> {
        let mut stmt = crate::sql::Parser::parse_one("SELECT 1")
            .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        if let sp::Statement::Query(ref mut q) = stmt {
            if let sp::SetExpr::Select(ref mut sel) = *q.body {
                sel.projection = vec![sp::SelectItem::UnnamedExpr(expr)];
            }
        }
        let (_, rows) = self
            .execute_select_stmt_in_subprogram(stmt, locals, database, exec_privs, ctx)
            .await?;
        Ok(rows
            .first()
            .and_then(|r| r.get_opt(0))
            .cloned()
            .unwrap_or(Datum::Null))
    }

    /// Execute one non-control-flow SQL statement inside a stored function or trigger.
    #[allow(clippy::too_many_arguments)]
    async fn exec_subprogram_sql_stmt(
        &self,
        raw_sql: &str,
        rt: &mut RoutineRuntime,
        mut trig: Option<&mut TriggerRowCtx<'_>>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        savepoints: &mut Vec<(String, crate::txn::write_set::Mark)>,
        ctx: &mut TransactionContext,
        is_trigger: bool,
    ) -> ExecutorResult<u64> {
        let trimmed = raw_sql.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            return Ok(0);
        }

        // 1. Trigger `SET NEW.col = expr` / `SET OLD.col = expr` handling.
        if let Some(ref mut tr) = trig {
            if let Ok(parsed_stmt) = crate::sql::Parser::parse_one(trimmed) {
                if let Some(items) = split_trigger_set(&parsed_stmt) {
                    for item in items {
                        match item {
                            TriggerSetItem::OldColumn => {
                                if tr.event == TriggerEvent::Insert {
                                    return Err(ExecutorError::mysql(
                                        1363,
                                        "HY000",
                                        "There is no OLD row in on INSERT trigger",
                                    ));
                                }
                                return Err(ExecutorError::mysql(
                                    1362,
                                    "HY000",
                                    "Updating of OLD row is not allowed in trigger",
                                ));
                            }
                            TriggerSetItem::NewColumn { col_name, value } => {
                                if tr.event == TriggerEvent::Delete {
                                    return Err(ExecutorError::mysql(
                                        1363,
                                        "HY000",
                                        "There is no NEW row in on DELETE trigger",
                                    ));
                                }
                                if tr.timing == TriggerTiming::After {
                                    return Err(ExecutorError::mysql(
                                        1362,
                                        "HY000",
                                        "Updating of NEW row is not allowed in after trigger",
                                    ));
                                }
                                let col_idx = tr
                                    .columns
                                    .iter()
                                    .position(|c| c.name.eq_ignore_ascii_case(&col_name))
                                    .ok_or_else(|| {
                                        ExecutorError::mysql(
                                            1054,
                                            "42S22",
                                            format!("Unknown column '{col_name}' in 'NEW'"),
                                        )
                                    })?;
                                let row_vals = TriggerRowValues::from_rows(
                                    tr.columns,
                                    tr.old_row,
                                    tr.new_row.as_deref(),
                                );
                                let substituted_expr =
                                    substitute_trigger_expr(&value, &row_vals, tr.event)?;
                                let raw_val = self
                                    .eval_trigger_ast_expr(
                                        substituted_expr,
                                        &rt.locals,
                                        database,
                                        exec_privs,
                                        ctx,
                                    )
                                    .await?;
                                let col = &tr.columns[col_idx];
                                let sql_mode = crate::executor::coerce::sql_mode_from_vars(
                                    &self.user_variables,
                                );
                                let outcome = crate::executor::coerce::coerce_for_column_def(
                                    raw_val,
                                    col,
                                    crate::executor::coerce::CoerceContext {
                                        col_name: &col.name,
                                        table_name: None,
                                        row_num: 1,
                                        sql_mode,
                                        ignore: false,
                                    },
                                )?;
                                if let Some(ref mut nr) = tr.new_row {
                                    nr.set(col_idx, outcome.value)?;
                                }
                            }
                            TriggerSetItem::Other(other_stmt) => {
                                let other_sql = other_stmt.to_string();
                                Box::pin(self.exec_subprogram_sql_stmt(
                                    &other_sql,
                                    rt,
                                    Some(*tr),
                                    database,
                                    exec_privs,
                                    savepoints,
                                    ctx,
                                    is_trigger,
                                ))
                                .await?;
                            }
                        }
                    }
                    return Ok(0);
                }
            }
        }

        // 2. Local / `@user_var` `SET` assignments.
        if let Some(pairs) = parse_routine_var_set(trimmed) {
            let all_known = pairs.iter().all(|(lhs, _)| {
                crate::sql::parser::user_variable_ref(lhs).is_some()
                    || rt
                        .locals
                        .contains_key(&lhs.trim_matches('`').to_ascii_lowercase())
            });
            if all_known {
                let sql_mode = crate::executor::coerce::sql_mode_from_vars(&self.user_variables);
                let mut scratch_diag = DiagnosticsArea::new(64);
                for (lhs, rhs_sql) in pairs {
                    let val = self
                        .eval_subprogram_expr_str(
                            &rhs_sql,
                            &rt.locals,
                            trig.as_deref(),
                            database,
                            exec_privs,
                            ctx,
                        )
                        .await?;
                    if let Some(uvar) = crate::sql::parser::user_variable_ref(&lhs) {
                        self.user_variables.write().insert(uvar, val);
                    } else {
                        let key = lhs.trim_matches('`').to_ascii_lowercase();
                        let coerced = if let Some(type_sql) = rt.local_types.get(&key) {
                            coerce_routine_datum(val, &key, type_sql, sql_mode, &mut scratch_diag)
                                .map_err(query_err_to_exec)?
                        } else {
                            val
                        };
                        rt.locals.insert(key, coerced);
                    }
                }
                return Ok(0);
            }
        }

        // 3. Nested `CALL [db.]proc(...)` inside a stored function or trigger.
        if trimmed.len() >= 4
            && trimmed.as_bytes()[..4].eq_ignore_ascii_case(b"CALL")
            && trimmed
                .as_bytes()
                .get(4)
                .is_some_and(|b| b.is_ascii_whitespace())
        {
            if let Some(call_res) = parse_call_statement(trimmed) {
                let (raw_name, raw_args) = call_res.map_err(query_err_to_exec)?;
                return self
                    .exec_nested_call(
                        &raw_name,
                        &raw_args,
                        rt,
                        trig.as_deref(),
                        database,
                        exec_privs,
                        savepoints,
                        ctx,
                        is_trigger,
                    )
                    .await;
            }
        }

        // 3b. `DO expr [, expr ...]` evaluates each expression and discards the result.
        if trimmed.len() > 2
            && trimmed.as_bytes()[..2].eq_ignore_ascii_case(b"DO")
            && trimmed.as_bytes()[2].is_ascii_whitespace()
        {
            let expr_list = trimmed[2..].trim();
            if !expr_list.is_empty() {
                let select_sql = format!("SELECT {expr_list}");
                let _ = self
                    .execute_select_in_subprogram(
                        &select_sql,
                        &rt.locals,
                        trig.as_deref(),
                        database,
                        exec_privs,
                        ctx,
                    )
                    .await?;
                return Ok(0);
            }
        }

        // 4. Reject ACL and transaction-ending statements (MySQL 1422).
        if crate::sql::acl_stmt::parse(trimmed).is_some() {
            return Err(ExecutorError::mysql(1422, "HY000", COMMIT_IN_TRIGGER));
        }
        if let Some(parsed_txn) = crate::sql::txn_stmt::parse(trimmed) {
            let txn_stmt =
                parsed_txn.map_err(|e| ExecutorError::mysql(1064, "42000", e.message()))?;
            match txn_stmt {
                crate::sql::txn_stmt::TxnStmt::LockTables(_) => {
                    return Err(ExecutorError::mysql(
                        1314,
                        "0A000",
                        "LOCK is not allowed in stored procedures",
                    ));
                }
                crate::sql::txn_stmt::TxnStmt::UnlockTables => {
                    return Err(ExecutorError::mysql(
                        1314,
                        "0A000",
                        "UNLOCK is not allowed in stored procedures",
                    ));
                }
                crate::sql::txn_stmt::TxnStmt::Savepoint(name) => {
                    let key = name.to_ascii_lowercase();
                    let mark = ctx.write_set_mark();
                    if let Some(pos) = savepoints.iter().position(|(n, _)| *n == key) {
                        savepoints[pos].1 = mark;
                    } else {
                        savepoints.push((key, mark));
                    }
                    return Ok(0);
                }
                crate::sql::txn_stmt::TxnStmt::RollbackToSavepoint(name) => {
                    let key = name.to_ascii_lowercase();
                    if let Some(pos) = savepoints.iter().position(|(n, _)| *n == key) {
                        let mark = savepoints[pos].1;
                        ctx.truncate_write_set(mark);
                        savepoints.truncate(pos + 1);
                        return Ok(0);
                    }
                    return Err(ExecutorError::mysql(
                        1305,
                        "42000",
                        format!("SAVEPOINT {name} does not exist"),
                    ));
                }
                crate::sql::txn_stmt::TxnStmt::ReleaseSavepoint(name) => {
                    let key = name.to_ascii_lowercase();
                    if let Some(pos) = savepoints.iter().position(|(n, _)| *n == key) {
                        savepoints.truncate(pos);
                        return Ok(0);
                    }
                    return Err(ExecutorError::mysql(
                        1305,
                        "42000",
                        format!("SAVEPOINT {name} does not exist"),
                    ));
                }
                _ => {
                    return Err(ExecutorError::mysql(1422, "HY000", COMMIT_IN_TRIGGER));
                }
            }
        }
        if ends_transaction(trimmed) {
            return Err(ExecutorError::mysql(1422, "HY000", COMMIT_IN_TRIGGER));
        }

        // 5. Parse standard SQL statement (with NEW/OLD substitution in triggers).
        let mut stmt = crate::sql::Parser::parse_one(trimmed).map_err(|e| sql_err_to_exec(&e))?;
        if let Some(ref tr) = trig {
            let row_vals =
                TriggerRowValues::from_rows(tr.columns, tr.old_row, tr.new_row.as_deref());
            stmt = substitute_trigger_stmt(&stmt, &row_vals, tr.event)?;
        }

        // Trigger/function-local savepoints (when parsed via sqlparser directly).
        match &stmt {
            sp::Statement::Savepoint { name } => {
                let key = name.value.to_ascii_lowercase();
                let mark = ctx.write_set_mark();
                if let Some(pos) = savepoints.iter().position(|(n, _)| *n == key) {
                    savepoints[pos].1 = mark;
                } else {
                    savepoints.push((key, mark));
                }
                return Ok(0);
            }
            sp::Statement::Rollback {
                savepoint: Some(name),
                ..
            } => {
                let key = name.value.to_ascii_lowercase();
                if let Some(pos) = savepoints.iter().position(|(n, _)| *n == key) {
                    let mark = savepoints[pos].1;
                    ctx.truncate_write_set(mark);
                    savepoints.truncate(pos + 1);
                    return Ok(0);
                }
                return Err(ExecutorError::mysql(
                    1305,
                    "42000",
                    format!("SAVEPOINT {} does not exist", name.value),
                ));
            }
            sp::Statement::ReleaseSavepoint { name } => {
                let key = name.value.to_ascii_lowercase();
                if let Some(pos) = savepoints.iter().position(|(n, _)| *n == key) {
                    savepoints.truncate(pos);
                    return Ok(0);
                }
                return Err(ExecutorError::mysql(
                    1305,
                    "42000",
                    format!("SAVEPOINT {} does not exist", name.value),
                ));
            }
            _ => {}
        }

        // 1422: implicit commit disallowed.
        if commits_implicitly(&stmt) {
            return Err(ExecutorError::mysql(1422, "HY000", COMMIT_IN_TRIGGER));
        }

        // 1415: returning a result set is disallowed inside stored functions & triggers.
        if matches!(
            stmt,
            sp::Statement::Query(_)
                | sp::Statement::Explain { .. }
                | sp::Statement::ShowTables { .. }
                | sp::Statement::ShowColumns { .. }
                | sp::Statement::ShowCreate { .. }
                | sp::Statement::ShowVariables { .. }
                | sp::Statement::ShowStatus { .. }
                | sp::Statement::ShowCollation { .. }
                | sp::Statement::ShowFunctions { .. }
        ) {
            let what = if is_trigger { "trigger" } else { "function" };
            return Err(ExecutorError::mysql(
                1415,
                "0A000",
                format!("Not allowed to return a result set from a {what}"),
            ));
        }

        // 6. Resolve, validate 1422 / 1442 / 1792 / 1290, authorize, plan & execute.
        let (compiled, reqs, child_active, used_tables, write_targets) = {
            let temp_map = self.temp.table_defs_snapshot();
            let catalog_guard = self.catalog.read();
            let resolver = Resolver::new(&catalog_guard)
                .for_session(temp_map.as_ref(), Some(database.to_string()))
                .with_connection_collation(self.connection_collation)
                .with_routine_locals(Some(&rt.locals));
            let resolved = resolver.resolve(stmt).map_err(|e| sql_err_to_exec(&e))?;

            if is_ddl_resolved(&resolved) {
                return Err(ExecutorError::mysql(1422, "HY000", COMMIT_IN_TRIGGER));
            }

            let write_targets = resolved_write_targets(&resolved);
            for target in &write_targets {
                if self.active_tables.contains(target) {
                    return Err(ExecutorError::mysql(
                        1442,
                        "HY000",
                        format!(
                            "Can't update table '{}' in stored function/trigger because it is already used by statement which invoked this stored function/trigger.",
                            target.table
                        ),
                    ));
                }
                if self.read_only_server && !self.temp.is_temp_table(target) {
                    return Err(ExecutorError::mysql(1290, "HY000", NOT_PRIMARY));
                }
                if self.read_only_txn && !self.temp.is_temp_table(target) {
                    return Err(ExecutorError::mysql(
                        1792,
                        "25006",
                        "Cannot execute statement in a READ ONLY transaction.",
                    ));
                }
            }

            let sql_mode = crate::executor::coerce::sql_mode_from_vars(&self.user_variables);
            TypeChecker::check_with_mode(&resolved, sql_mode).map_err(|e| sql_err_to_exec(&e))?;

            let reqs = super::required_privileges_for_stmt(
                &resolved,
                &self.temp,
                &catalog_guard,
                database,
            );

            let used_tables = resolver.used_tables();
            let mut next_active = (*self.active_tables).clone();
            for t in &write_targets {
                next_active.insert(t.clone());
            }
            for t in &used_tables {
                next_active.insert(t.clone());
            }

            let logical = LogicalPlanBuilder::build(resolved)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            let optimized = Optimizer::with_collation(self.connection_collation).optimize(logical);
            let physical =
                PhysicalPlanner::plan_with_temp(optimized, &catalog_guard, temp_map.as_ref())
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            let compiled =
                CompiledPlan::compile_with_collation(physical, self.connection_collation);
            (
                compiled,
                reqs,
                Arc::new(next_active),
                used_tables,
                write_targets,
            )
        };

        exec_privs
            .authorize_with_acl(&self.acl_store, &reqs, &self.client_host)
            .map_err(|e| ExecutorError::mysql(e.code, e.sql_state, e.message))?;

        self.acquire_subprogram_mdl(&used_tables, &write_targets, ctx)
            .await?;

        let child_host = self.make_child_host(child_active, database, exec_privs, 0);
        let stmt_ctx = ctx.with_reads_at(ctx.write_set_mark());
        let engine = ExecutorEngine::with_raft(
            Arc::clone(&self.mvcc),
            Arc::clone(&self.catalog),
            Some(stmt_ctx),
            Arc::clone(&self.raft_node),
            self.user_variables.clone(),
        )
        .with_temp_storage(Arc::clone(&self.temp))
        .with_collation(self.connection_collation)
        .with_trigger_host(child_host.clone())
        .with_stored_fn_host(child_host)
        .with_foreign_key_checks(self.foreign_key_checks);

        let mut executor = engine
            .build_compiled_async(&compiled, empty_params())
            .await?;
        executor.open().await?;
        let mut affected = 0u64;
        let mut batch = Vec::with_capacity(4);
        loop {
            batch.clear();
            executor.next_batch(&mut batch).await?;
            if batch.is_empty() {
                break;
            }
            for row in &batch {
                if let Some(Datum::Int(n)) = row.get_opt(0) {
                    affected += *n as u64;
                } else {
                    affected += 1;
                }
            }
        }
        executor.close().await?;
        self.user_variables
            .write()
            .insert("__sys_row_count".to_string(), Datum::Int(affected as i64));
        Ok(affected)
    }

    /// Execute a nested `CALL proc(...)` from inside a stored function or trigger.
    #[allow(clippy::too_many_arguments)]
    async fn exec_nested_call(
        &self,
        raw_name: &str,
        raw_args: &[String],
        caller_rt: &mut RoutineRuntime,
        trig: Option<&TriggerRowCtx<'_>>,
        caller_db: &str,
        caller_exec_privs: &EffectivePrivileges,
        savepoints: &mut Vec<(String, crate::txn::write_set::Mark)>,
        ctx: &mut TransactionContext,
        is_trigger: bool,
    ) -> ExecutorResult<u64> {
        if self.trigger_depth >= MAX_SUBPROGRAM_DEPTH {
            return Err(ExecutorError::mysql(
                1456,
                "HY000",
                format!("Recursive limit {MAX_SUBPROGRAM_DEPTH} exceeded for routine {raw_name}"),
            ));
        }

        let (db, pname) = match raw_name.rsplit_once('.') {
            Some((d, n)) => (
                d.trim().trim_matches('`').to_string(),
                n.trim().trim_matches('`').to_ascii_lowercase(),
            ),
            None => (
                caller_db.to_string(),
                raw_name.trim().trim_matches('`').to_ascii_lowercase(),
            ),
        };
        let proc_def: ProcedureDef = {
            let catalog = self.catalog.read();
            catalog
                .get_procedure(&db, &pname)
                .filter(|p| p.returns_type.is_none())
                .cloned()
        }
        .ok_or_else(|| {
            ExecutorError::mysql(
                1305,
                "42000",
                format!("PROCEDURE {db}.{pname} does not exist"),
            )
        })?;

        caller_exec_privs
            .authorize_with_acl(
                &self.acl_store,
                &[RequiredPrivilege::execute_routine(
                    RoutineKind::Procedure,
                    &proc_def.database,
                    &proc_def.name,
                )
                .into()],
                &self.client_host,
            )
            .map_err(|e| ExecutorError::mysql(e.code, e.sql_state, e.message))?;

        if raw_args.len() != proc_def.params.len() {
            return Err(ExecutorError::mysql(
                1318,
                "42000",
                format!(
                    "Incorrect number of arguments for PROCEDURE {}.{}; expected {}, got {}",
                    proc_def.database,
                    proc_def.name,
                    proc_def.params.len(),
                    raw_args.len()
                ),
            ));
        }

        let mut arg_vals = Vec::with_capacity(raw_args.len());
        let mut out_targets = Vec::new();
        for (param, arg_sql) in proc_def.params.iter().zip(raw_args.iter()) {
            let pkey = param.name.to_ascii_lowercase();
            match param.mode {
                ParamMode::In => {
                    let v = self
                        .eval_subprogram_expr_str(
                            arg_sql,
                            &caller_rt.locals,
                            trig,
                            caller_db,
                            caller_exec_privs,
                            ctx,
                        )
                        .await?;
                    arg_vals.push(v);
                }
                ParamMode::Out => {
                    let target = extract_out_target(arg_sql).ok_or_else(|| {
                        ExecutorError::mysql(
                            1414,
                            "42000",
                            format!(
                                "OUT or INOUT argument for routine {}.{} is not a variable",
                                proc_def.database, proc_def.name
                            ),
                        )
                    })?;
                    if let IntoTarget::Local(ref lvar) = target {
                        if !caller_rt.locals.contains_key(lvar) {
                            return Err(ExecutorError::mysql(
                                1327,
                                "42000",
                                format!("Undeclared variable: {lvar}"),
                            ));
                        }
                    }
                    out_targets.push((pkey, target));
                    arg_vals.push(Datum::Null);
                }
                ParamMode::InOut => {
                    let target = extract_out_target(arg_sql).ok_or_else(|| {
                        ExecutorError::mysql(
                            1414,
                            "42000",
                            format!(
                                "OUT or INOUT argument for routine {}.{} is not a variable",
                                proc_def.database, proc_def.name
                            ),
                        )
                    })?;
                    if let IntoTarget::Local(ref lvar) = target {
                        if !caller_rt.locals.contains_key(lvar) {
                            return Err(ExecutorError::mysql(
                                1327,
                                "42000",
                                format!("Undeclared variable: {lvar}"),
                            ));
                        }
                    }
                    let v = self
                        .eval_subprogram_expr_str(
                            arg_sql,
                            &caller_rt.locals,
                            trig,
                            caller_db,
                            caller_exec_privs,
                            ctx,
                        )
                        .await?;
                    out_targets.push((pkey, target));
                    arg_vals.push(v);
                }
            }
        }

        let nested_privs = if proc_def.sql_security == SqlSecurity::Definer {
            self.resolve_definer_privileges(&proc_def.definer)?
        } else {
            caller_exec_privs.clone()
        };
        let body = parse_routine_body(&proc_def.body_sql)
            .map_err(|e| ExecutorError::mysql(e.code, e.sqlstate, e.message))?;

        let sql_mode = crate::executor::coerce::sql_mode_from_vars(&self.user_variables);
        let mut scratch_diag = DiagnosticsArea::new(64);
        let mut nested_rt = RoutineRuntime::new(
            RoutineKind::Procedure,
            proc_def.database.clone(),
            proc_def.name.clone(),
        );
        for (param, val) in proc_def.params.iter().zip(arg_vals) {
            let key = param.name.to_ascii_lowercase();
            let coerced =
                coerce_routine_datum(val, &key, &param.data_type, sql_mode, &mut scratch_diag)
                    .map_err(query_err_to_exec)?;
            nested_rt.locals.insert(key.clone(), coerced);
            nested_rt.local_types.insert(key, param.data_type.clone());
        }

        let child_host = self.make_child_host(
            Arc::clone(&self.active_tables),
            &proc_def.database,
            &nested_privs,
            1,
        );
        child_host
            .exec_subprogram_stmt(
                &body,
                &mut nested_rt,
                None,
                &proc_def.database,
                &nested_privs,
                savepoints,
                ctx,
                is_trigger,
            )
            .await?;

        for (pkey, target) in out_targets {
            let val = nested_rt.locals.get(&pkey).cloned().unwrap_or(Datum::Null);
            match target {
                IntoTarget::UserVar(uvar) => {
                    self.user_variables.write().insert(uvar, val);
                }
                IntoTarget::Local(lvar) => {
                    let coerced = if let Some(t) = caller_rt.local_types.get(&lvar) {
                        coerce_routine_datum(val, &lvar, t, sql_mode, &mut scratch_diag)
                            .map_err(query_err_to_exec)?
                    } else {
                        val
                    };
                    caller_rt.locals.insert(lvar, coerced);
                }
            }
        }

        Ok(nested_rt.rows_affected)
    }

    /// Execute a `RoutineStmt` inside a stored function or trigger, with full
    /// lexical scoping, handlers, loops, `SIGNAL`/`RESIGNAL`, cursors, and
    /// `SELECT ... INTO`.
    #[allow(clippy::too_many_arguments)]
    fn exec_subprogram_stmt<'a, 't>(
        &'a self,
        stmt: &'a RoutineStmt,
        rt: &'a mut RoutineRuntime,
        trig: Option<&'a mut TriggerRowCtx<'t>>,
        database: &'a str,
        exec_privs: &'a EffectivePrivileges,
        savepoints: &'a mut Vec<(String, crate::txn::write_set::Mark)>,
        ctx: &'a mut TransactionContext,
        is_trigger: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ExecutorResult<RoutineFlow>> + Send + 'a>>
    {
        Box::pin(async move {
            let mut trig = trig;
            match stmt {
                RoutineStmt::Block(block) => {
                    self.exec_subprogram_block(
                        block, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                    )
                    .await
                }

                RoutineStmt::If {
                    branches,
                    else_stmts,
                } => {
                    for (cond_sql, stmts) in branches {
                        let cond_val = match self
                            .eval_subprogram_expr_str(
                                cond_sql,
                                &rt.locals,
                                trig.as_deref(),
                                database,
                                exec_privs,
                                ctx,
                            )
                            .await
                        {
                            Ok(v) => v,
                            Err(e) => {
                                return self
                                    .dispatch_subprogram_error(
                                        e, rt, trig, database, exec_privs, savepoints, ctx,
                                        is_trigger,
                                    )
                                    .await;
                            }
                        };
                        if datum_is_true(&cond_val) {
                            return self
                                .exec_subprogram_list(
                                    stmts, rt, trig, database, exec_privs, savepoints, ctx,
                                    is_trigger,
                                )
                                .await;
                        }
                    }
                    self.exec_subprogram_list(
                        else_stmts, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                    )
                    .await
                }

                RoutineStmt::Case {
                    operand_sql,
                    whens,
                    else_stmts,
                } => {
                    let op_val = if let Some(op_sql) = operand_sql {
                        match self
                            .eval_subprogram_expr_str(
                                op_sql,
                                &rt.locals,
                                trig.as_deref(),
                                database,
                                exec_privs,
                                ctx,
                            )
                            .await
                        {
                            Ok(v) => Some(v),
                            Err(e) => {
                                return self
                                    .dispatch_subprogram_error(
                                        e, rt, trig, database, exec_privs, savepoints, ctx,
                                        is_trigger,
                                    )
                                    .await;
                            }
                        }
                    } else {
                        None
                    };
                    for (when_sql, stmts) in whens {
                        let when_val = match self
                            .eval_subprogram_expr_str(
                                when_sql,
                                &rt.locals,
                                trig.as_deref(),
                                database,
                                exec_privs,
                                ctx,
                            )
                            .await
                        {
                            Ok(v) => v,
                            Err(e) => {
                                return self
                                    .dispatch_subprogram_error(
                                        e, rt, trig, database, exec_privs, savepoints, ctx,
                                        is_trigger,
                                    )
                                    .await;
                            }
                        };
                        let matched = match &op_val {
                            Some(op) => {
                                !op.is_null()
                                    && !when_val.is_null()
                                    && op.sql_eq(&when_val, self.connection_collation)
                            }
                            None => datum_is_true(&when_val),
                        };
                        if matched {
                            return self
                                .exec_subprogram_list(
                                    stmts, rt, trig, database, exec_privs, savepoints, ctx,
                                    is_trigger,
                                )
                                .await;
                        }
                    }
                    if !else_stmts.is_empty() {
                        self.exec_subprogram_list(
                            else_stmts, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                        )
                        .await
                    } else {
                        self.dispatch_subprogram_condition(
                            ConditionInfo {
                                code: 1339,
                                sqlstate: "20000".to_string(),
                                message: "Case not found for CASE statement".to_string(),
                            },
                            rt,
                            trig,
                            database,
                            exec_privs,
                            savepoints,
                            ctx,
                            is_trigger,
                        )
                        .await
                    }
                }

                RoutineStmt::While {
                    label,
                    cond_sql,
                    stmts,
                } => {
                    loop {
                        rt.iteration_count += 1;
                        crate::executor::cancel::yield_checkpoint().await?;
                        if rt.iteration_count > MAX_LOOP_ITERATIONS {
                            return Err(ExecutorError::mysql(
                                1456,
                                "HY000",
                                "Subprogram exceeded maximum loop iterations",
                            ));
                        }
                        let cond_val = match self
                            .eval_subprogram_expr_str(
                                cond_sql,
                                &rt.locals,
                                trig.as_deref(),
                                database,
                                exec_privs,
                                ctx,
                            )
                            .await
                        {
                            Ok(v) => v,
                            Err(e) => {
                                return self
                                    .dispatch_subprogram_error(
                                        e, rt, trig, database, exec_privs, savepoints, ctx,
                                        is_trigger,
                                    )
                                    .await;
                            }
                        };
                        if !datum_is_true(&cond_val) {
                            break;
                        }
                        match self
                            .exec_subprogram_list(
                                stmts,
                                rt,
                                trig.as_deref_mut(),
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await?
                        {
                            RoutineFlow::Continue => {}
                            RoutineFlow::Iterate(ref lbl) if label.as_deref() == Some(lbl) => {
                                continue;
                            }
                            RoutineFlow::Leave(ref lbl) if label.as_deref() == Some(lbl) => {
                                break;
                            }
                            other => return Ok(other),
                        }
                    }
                    Ok(RoutineFlow::Continue)
                }

                RoutineStmt::Loop { label, stmts } => {
                    loop {
                        rt.iteration_count += 1;
                        crate::executor::cancel::yield_checkpoint().await?;
                        if rt.iteration_count > MAX_LOOP_ITERATIONS {
                            return Err(ExecutorError::mysql(
                                1456,
                                "HY000",
                                "Subprogram exceeded maximum loop iterations",
                            ));
                        }
                        match self
                            .exec_subprogram_list(
                                stmts,
                                rt,
                                trig.as_deref_mut(),
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await?
                        {
                            RoutineFlow::Continue => {}
                            RoutineFlow::Iterate(ref lbl) if label.as_deref() == Some(lbl) => {
                                continue;
                            }
                            RoutineFlow::Leave(ref lbl) if label.as_deref() == Some(lbl) => {
                                break;
                            }
                            other => return Ok(other),
                        }
                    }
                    Ok(RoutineFlow::Continue)
                }

                RoutineStmt::Repeat {
                    label,
                    stmts,
                    until_sql,
                } => {
                    loop {
                        rt.iteration_count += 1;
                        crate::executor::cancel::yield_checkpoint().await?;
                        if rt.iteration_count > MAX_LOOP_ITERATIONS {
                            return Err(ExecutorError::mysql(
                                1456,
                                "HY000",
                                "Subprogram exceeded maximum loop iterations",
                            ));
                        }
                        match self
                            .exec_subprogram_list(
                                stmts,
                                rt,
                                trig.as_deref_mut(),
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await?
                        {
                            RoutineFlow::Continue => {}
                            RoutineFlow::Iterate(ref lbl) if label.as_deref() == Some(lbl) => {
                                // fall through to UNTIL check
                            }
                            RoutineFlow::Leave(ref lbl) if label.as_deref() == Some(lbl) => {
                                break;
                            }
                            other => return Ok(other),
                        }
                        let until_val = match self
                            .eval_subprogram_expr_str(
                                until_sql,
                                &rt.locals,
                                trig.as_deref(),
                                database,
                                exec_privs,
                                ctx,
                            )
                            .await
                        {
                            Ok(v) => v,
                            Err(e) => {
                                return self
                                    .dispatch_subprogram_error(
                                        e, rt, trig, database, exec_privs, savepoints, ctx,
                                        is_trigger,
                                    )
                                    .await;
                            }
                        };
                        if datum_is_true(&until_val) {
                            break;
                        }
                    }
                    Ok(RoutineFlow::Continue)
                }

                RoutineStmt::Leave { label: lbl } => Ok(RoutineFlow::Leave(lbl.clone())),
                RoutineStmt::Iterate { label: lbl } => Ok(RoutineFlow::Iterate(lbl.clone())),

                RoutineStmt::Return { expr_sql } => {
                    if is_trigger || rt.kind != RoutineKind::Function {
                        return Err(ExecutorError::mysql(
                            1313,
                            "42000",
                            "RETURN is only allowed in a FUNCTION",
                        ));
                    }
                    let Some(expr_sql) = expr_sql.as_deref() else {
                        return Ok(RoutineFlow::Return(None));
                    };
                    let val = match self
                        .eval_subprogram_expr_str(
                            expr_sql,
                            &rt.locals,
                            trig.as_deref(),
                            database,
                            exec_privs,
                            ctx,
                        )
                        .await
                    {
                        Ok(v) => v,
                        Err(e) => {
                            return self
                                .dispatch_subprogram_error(
                                    e, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                                )
                                .await;
                        }
                    };
                    Ok(RoutineFlow::Return(Some(val)))
                }

                RoutineStmt::Signal { target, items } => {
                    let cond = match self
                        .build_signal_condition(
                            Some(target),
                            items,
                            rt,
                            trig.as_deref(),
                            database,
                            exec_privs,
                            ctx,
                        )
                        .await
                    {
                        Ok(c) => c,
                        Err(e) => {
                            return self
                                .dispatch_subprogram_error(
                                    e, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                                )
                                .await;
                        }
                    };
                    self.dispatch_subprogram_condition(
                        cond, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                    )
                    .await
                }

                RoutineStmt::Resignal { target, items } => {
                    if rt.active_conditions.is_empty() {
                        return self
                            .dispatch_subprogram_condition(
                                ConditionInfo {
                                    code: 1645,
                                    sqlstate: "0K000".to_string(),
                                    message: "RESIGNAL when handler not active".to_string(),
                                },
                                rt,
                                trig,
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await;
                    }
                    let cond = match self
                        .build_signal_condition(
                            target.as_ref(),
                            items,
                            rt,
                            trig.as_deref(),
                            database,
                            exec_privs,
                            ctx,
                        )
                        .await
                    {
                        Ok(c) => c,
                        Err(e) => {
                            return self
                                .dispatch_subprogram_error(
                                    e, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                                )
                                .await;
                        }
                    };
                    self.dispatch_subprogram_condition(
                        cond, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                    )
                    .await
                }

                RoutineStmt::OpenCursor { name } => {
                    let query_sql = match rt.cursors.get(name) {
                        Some(CursorState::Declared { query_sql }) => query_sql.clone(),
                        Some(CursorState::Open { .. }) => {
                            return self
                                .dispatch_subprogram_condition(
                                    ConditionInfo {
                                        code: 1325,
                                        sqlstate: "24000".to_string(),
                                        message: "Cursor is already open".to_string(),
                                    },
                                    rt,
                                    trig,
                                    database,
                                    exec_privs,
                                    savepoints,
                                    ctx,
                                    is_trigger,
                                )
                                .await;
                        }
                        Some(CursorState::Closed) | None => {
                            return self
                                .dispatch_subprogram_condition(
                                    ConditionInfo {
                                        code: 1324,
                                        sqlstate: "42000".to_string(),
                                        message: format!("Undefined CURSOR: {name}"),
                                    },
                                    rt,
                                    trig,
                                    database,
                                    exec_privs,
                                    savepoints,
                                    ctx,
                                    is_trigger,
                                )
                                .await;
                        }
                    };
                    match self
                        .execute_select_in_subprogram(
                            &query_sql,
                            &rt.locals,
                            trig.as_deref(),
                            database,
                            exec_privs,
                            ctx,
                        )
                        .await
                    {
                        Ok((_, rows)) => {
                            rt.cursors.insert(
                                name.clone(),
                                CursorState::Open {
                                    query_sql,
                                    rows,
                                    position: 0,
                                },
                            );
                            Ok(RoutineFlow::Continue)
                        }
                        Err(e) => {
                            self.dispatch_subprogram_error(
                                e, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                            )
                            .await
                        }
                    }
                }

                RoutineStmt::Fetch { cursor, targets } => {
                    enum FetchOutcome {
                        Row(Row),
                        NotFound,
                        NotOpen,
                        Undefined,
                    }
                    let outcome = match rt.cursors.get_mut(cursor) {
                        Some(CursorState::Open { rows, position, .. }) => {
                            if *position < rows.len() {
                                let r = rows[*position].clone();
                                *position += 1;
                                FetchOutcome::Row(r)
                            } else {
                                FetchOutcome::NotFound
                            }
                        }
                        Some(CursorState::Declared { .. }) | Some(CursorState::Closed) => {
                            FetchOutcome::NotOpen
                        }
                        None => FetchOutcome::Undefined,
                    };
                    match outcome {
                        FetchOutcome::Undefined => {
                            self.dispatch_subprogram_condition(
                                ConditionInfo {
                                    code: 1324,
                                    sqlstate: "42000".to_string(),
                                    message: format!("Undefined CURSOR: {cursor}"),
                                },
                                rt,
                                trig,
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await
                        }
                        FetchOutcome::NotOpen => {
                            self.dispatch_subprogram_condition(
                                ConditionInfo {
                                    code: 1326,
                                    sqlstate: "24000".to_string(),
                                    message: "Cursor is not open".to_string(),
                                },
                                rt,
                                trig,
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await
                        }
                        FetchOutcome::NotFound => {
                            self.dispatch_subprogram_condition(
                                ConditionInfo::not_found(),
                                rt,
                                trig,
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await
                        }
                        FetchOutcome::Row(row) => {
                            if row.len() != targets.len() {
                                return self
                                    .dispatch_subprogram_condition(
                                        ConditionInfo {
                                            code: 1328,
                                            sqlstate: "HY000".to_string(),
                                            message: "Incorrect number of FETCH variables"
                                                .to_string(),
                                        },
                                        rt,
                                        trig,
                                        database,
                                        exec_privs,
                                        savepoints,
                                        ctx,
                                        is_trigger,
                                    )
                                    .await;
                            }
                            let sql_mode =
                                crate::executor::coerce::sql_mode_from_vars(&self.user_variables);
                            let mut scratch_diag = DiagnosticsArea::new(64);
                            for (i, target) in targets.iter().enumerate() {
                                let val = row.get_opt(i).cloned().unwrap_or(Datum::Null);
                                match target {
                                    IntoTarget::UserVar(uvar) => {
                                        self.user_variables.write().insert(uvar.clone(), val);
                                    }
                                    IntoTarget::Local(lvar) => {
                                        if !rt.locals.contains_key(lvar) {
                                            return self
                                                .dispatch_subprogram_condition(
                                                    ConditionInfo {
                                                        code: 1327,
                                                        sqlstate: "42000".to_string(),
                                                        message: format!(
                                                            "Undeclared variable: {lvar}"
                                                        ),
                                                    },
                                                    rt,
                                                    trig,
                                                    database,
                                                    exec_privs,
                                                    savepoints,
                                                    ctx,
                                                    is_trigger,
                                                )
                                                .await;
                                        }
                                        let coerced = if let Some(t) = rt.local_types.get(lvar) {
                                            match coerce_routine_datum(
                                                val,
                                                lvar,
                                                t,
                                                sql_mode,
                                                &mut scratch_diag,
                                            ) {
                                                Ok(v) => v,
                                                Err(qe) => {
                                                    return self
                                                        .dispatch_subprogram_condition(
                                                            ConditionInfo::from_query_error(qe),
                                                            rt,
                                                            trig,
                                                            database,
                                                            exec_privs,
                                                            savepoints,
                                                            ctx,
                                                            is_trigger,
                                                        )
                                                        .await;
                                                }
                                            }
                                        } else {
                                            val
                                        };
                                        rt.locals.insert(lvar.clone(), coerced);
                                    }
                                }
                            }
                            Ok(RoutineFlow::Continue)
                        }
                    }
                }

                RoutineStmt::CloseCursor { name } => {
                    let prev = rt.cursors.get(name);
                    match prev {
                        Some(CursorState::Open { query_sql, .. }) => {
                            let q = query_sql.clone();
                            rt.cursors
                                .insert(name.clone(), CursorState::Declared { query_sql: q });
                            Ok(RoutineFlow::Continue)
                        }
                        Some(CursorState::Declared { .. }) | Some(CursorState::Closed) => {
                            self.dispatch_subprogram_condition(
                                ConditionInfo {
                                    code: 1326,
                                    sqlstate: "24000".to_string(),
                                    message: "Cursor is not open".to_string(),
                                },
                                rt,
                                trig,
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await
                        }
                        None => {
                            self.dispatch_subprogram_condition(
                                ConditionInfo {
                                    code: 1324,
                                    sqlstate: "42000".to_string(),
                                    message: format!("Undefined CURSOR: {name}"),
                                },
                                rt,
                                trig,
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await
                        }
                    }
                }

                RoutineStmt::SelectInto {
                    select_sql,
                    targets,
                } => {
                    for t in targets {
                        if let IntoTarget::Local(lvar) = t {
                            if !rt.locals.contains_key(lvar) {
                                return self
                                    .dispatch_subprogram_condition(
                                        ConditionInfo {
                                            code: 1327,
                                            sqlstate: "42000".to_string(),
                                            message: format!("Undeclared variable: {lvar}"),
                                        },
                                        rt,
                                        trig,
                                        database,
                                        exec_privs,
                                        savepoints,
                                        ctx,
                                        is_trigger,
                                    )
                                    .await;
                            }
                        }
                    }
                    let (cols, rows) = match self
                        .execute_select_in_subprogram(
                            select_sql,
                            &rt.locals,
                            trig.as_deref(),
                            database,
                            exec_privs,
                            ctx,
                        )
                        .await
                    {
                        Ok(res) => res,
                        Err(e) => {
                            return self
                                .dispatch_subprogram_error(
                                    e, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                                )
                                .await;
                        }
                    };
                    if cols.len() != targets.len() {
                        return self
                            .dispatch_subprogram_condition(
                                ConditionInfo {
                                    code: 1222,
                                    sqlstate: "21000".to_string(),
                                    message:
                                        "The used SELECT statements have a different number of columns"
                                            .to_string(),
                                },
                                rt,
                                trig,
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await;
                    }
                    if rows.len() > 1 {
                        return self
                            .dispatch_subprogram_condition(
                                ConditionInfo {
                                    code: 1172,
                                    sqlstate: "42000".to_string(),
                                    message: "Result consisted of more than one row".to_string(),
                                },
                                rt,
                                trig,
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await;
                    }
                    if rows.is_empty() {
                        return self
                            .dispatch_subprogram_condition(
                                ConditionInfo::not_found(),
                                rt,
                                trig,
                                database,
                                exec_privs,
                                savepoints,
                                ctx,
                                is_trigger,
                            )
                            .await;
                    }
                    let row = &rows[0];
                    let sql_mode =
                        crate::executor::coerce::sql_mode_from_vars(&self.user_variables);
                    let mut scratch_diag = DiagnosticsArea::new(64);
                    for (i, target) in targets.iter().enumerate() {
                        let val = row.get_opt(i).cloned().unwrap_or(Datum::Null);
                        match target {
                            IntoTarget::UserVar(uvar) => {
                                self.user_variables.write().insert(uvar.clone(), val);
                            }
                            IntoTarget::Local(lvar) => {
                                let coerced = if let Some(t) = rt.local_types.get(lvar) {
                                    match coerce_routine_datum(
                                        val,
                                        lvar,
                                        t,
                                        sql_mode,
                                        &mut scratch_diag,
                                    ) {
                                        Ok(v) => v,
                                        Err(qe) => {
                                            return self
                                                .dispatch_subprogram_condition(
                                                    ConditionInfo::from_query_error(qe),
                                                    rt,
                                                    trig,
                                                    database,
                                                    exec_privs,
                                                    savepoints,
                                                    ctx,
                                                    is_trigger,
                                                )
                                                .await;
                                        }
                                    }
                                } else {
                                    val
                                };
                                rt.locals.insert(lvar.clone(), coerced);
                            }
                        }
                    }
                    Ok(RoutineFlow::Continue)
                }

                RoutineStmt::Sql(raw_sql) => {
                    let _info_guard = self.push_activity_info(raw_sql);
                    match self
                        .exec_subprogram_sql_stmt(
                            raw_sql,
                            rt,
                            trig.as_deref_mut(),
                            database,
                            exec_privs,
                            savepoints,
                            ctx,
                            is_trigger,
                        )
                        .await
                    {
                        Ok(affected) => {
                            rt.rows_affected += affected;
                            Ok(RoutineFlow::Continue)
                        }
                        Err(e) => {
                            self.dispatch_subprogram_error(
                                e, rt, trig, database, exec_privs, savepoints, ctx, is_trigger,
                            )
                            .await
                        }
                    }
                }
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn exec_subprogram_list<'t>(
        &self,
        stmts: &[RoutineStmt],
        rt: &mut RoutineRuntime,
        mut trig: Option<&mut TriggerRowCtx<'t>>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        savepoints: &mut Vec<(String, crate::txn::write_set::Mark)>,
        ctx: &mut TransactionContext,
        is_trigger: bool,
    ) -> ExecutorResult<RoutineFlow> {
        for s in stmts {
            let flow = self
                .exec_subprogram_stmt(
                    s,
                    rt,
                    trig.as_deref_mut(),
                    database,
                    exec_privs,
                    savepoints,
                    ctx,
                    is_trigger,
                )
                .await?;
            if !matches!(flow, RoutineFlow::Continue) {
                return Ok(flow);
            }
        }
        Ok(RoutineFlow::Continue)
    }

    #[allow(clippy::too_many_arguments)]
    async fn exec_subprogram_block<'t>(
        &self,
        block: &RoutineBlock,
        rt: &mut RoutineRuntime,
        trig: Option<&mut TriggerRowCtx<'t>>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        savepoints: &mut Vec<(String, crate::txn::write_set::Mark)>,
        ctx: &mut TransactionContext,
        is_trigger: bool,
    ) -> ExecutorResult<RoutineFlow> {
        let block_id = rt.next_block_id;
        rt.next_block_id += 1;

        let mut saved_vars = Vec::new();
        let sql_mode = crate::executor::coerce::sql_mode_from_vars(&self.user_variables);
        let mut scratch_diag = DiagnosticsArea::new(64);
        for v in &block.vars {
            let base_val = if let Some(ref def_sql) = v.default_sql {
                match self
                    .eval_subprogram_expr_str(
                        def_sql,
                        &rt.locals,
                        trig.as_deref(),
                        database,
                        exec_privs,
                        ctx,
                    )
                    .await
                {
                    Ok(val) => val,
                    Err(e) => {
                        for (name, pv, pt) in saved_vars.into_iter().rev() {
                            restore_local(&mut rt.locals, &mut rt.local_types, name, pv, pt);
                        }
                        return Err(e);
                    }
                }
            } else {
                Datum::Null
            };
            for var_name in &v.names {
                let init_val = match coerce_routine_datum(
                    base_val.clone(),
                    var_name,
                    &v.data_type,
                    sql_mode,
                    &mut scratch_diag,
                ) {
                    Ok(c) => c,
                    Err(qe) => {
                        for (name, pv, pt) in saved_vars.into_iter().rev() {
                            restore_local(&mut rt.locals, &mut rt.local_types, name, pv, pt);
                        }
                        return Err(query_err_to_exec(qe));
                    }
                };
                let prev_v = rt.locals.insert(var_name.clone(), init_val);
                let prev_t = rt.local_types.insert(var_name.clone(), v.data_type.clone());
                saved_vars.push((var_name.clone(), prev_v, prev_t));
            }
        }

        let mut conditions = HashMap::new();
        for c in &block.conditions {
            conditions.insert(c.name.clone(), c.value.clone());
        }

        let mut saved_cursors = Vec::new();
        for cur in &block.cursors {
            let prev = rt.cursors.insert(
                cur.name.clone(),
                CursorState::Declared {
                    query_sql: cur.query_sql.clone(),
                },
            );
            saved_cursors.push((cur.name.clone(), prev));
        }

        rt.scopes.push(RoutineScopeFrame {
            block_id,
            saved_vars,
            conditions,
            saved_cursors,
            handlers: block.handlers.clone(),
            handlers_active: true,
        });

        let res = self
            .exec_subprogram_list(
                &block.stmts,
                rt,
                trig,
                database,
                exec_privs,
                savepoints,
                ctx,
                is_trigger,
            )
            .await;

        if let Some(frame) = rt.scopes.pop() {
            for (name, pv, pt) in frame.saved_vars.into_iter().rev() {
                restore_local(&mut rt.locals, &mut rt.local_types, name, pv, pt);
            }
            for (cname, prev_c) in frame.saved_cursors.into_iter().rev() {
                match prev_c {
                    Some(c) => {
                        rt.cursors.insert(cname, c);
                    }
                    None => {
                        rt.cursors.remove(&cname);
                    }
                }
            }
        }

        match res? {
            RoutineFlow::ExitBlock(id) if id == block_id => Ok(RoutineFlow::Continue),
            RoutineFlow::Leave(ref lbl) if block.label.as_deref() == Some(lbl) => {
                Ok(RoutineFlow::Continue)
            }
            other => Ok(other),
        }
    }

    /// Dispatch an `ExecutorError` through handlers, EXCEPT fatal/unhandleable
    /// errors (`QueryInterrupted` / `KILL QUERY` 1317 and `LockDeadlock` 1213),
    /// which must escape immediately without being swallowed by `SQLEXCEPTION`.
    #[allow(clippy::too_many_arguments)]
    async fn dispatch_subprogram_error<'t>(
        &self,
        err: ExecutorError,
        rt: &mut RoutineRuntime,
        trig: Option<&mut TriggerRowCtx<'t>>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        savepoints: &mut Vec<(String, crate::txn::write_set::Mark)>,
        ctx: &mut TransactionContext,
        is_trigger: bool,
    ) -> ExecutorResult<RoutineFlow> {
        if matches!(
            err,
            ExecutorError::QueryInterrupted | ExecutorError::LockDeadlock
        ) {
            return Err(err);
        }
        self.dispatch_subprogram_condition(
            exec_err_to_cond(err),
            rt,
            trig,
            database,
            exec_privs,
            savepoints,
            ctx,
            is_trigger,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_subprogram_condition<'t>(
        &self,
        cond: ConditionInfo,
        rt: &mut RoutineRuntime,
        trig: Option<&mut TriggerRowCtx<'t>>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        savepoints: &mut Vec<(String, crate::txn::write_set::Mark)>,
        ctx: &mut TransactionContext,
        is_trigger: bool,
    ) -> ExecutorResult<RoutineFlow> {
        // Never allow SQLEXCEPTION handlers to swallow KILL QUERY (1317) or deadlock (1213).
        if cond.code == 1317 || cond.code == 1213 {
            return Err(ExecutorError::mysql(cond.code, cond.sqlstate, cond.message));
        }
        let Some((frame_idx, _h_idx, handler)) = rt.find_handler(&cond) else {
            // Unhandled SQLWARNING (01xxx) or silent cursor/SELECT INTO NOT FOUND (1329)
            // does not abort; an explicit `SIGNAL SQLSTATE '02...'` (1643) DOES abort!
            if cond.sqlstate.starts_with("01")
                || (cond.sqlstate.starts_with("02") && cond.code == 1329)
            {
                return Ok(RoutineFlow::Continue);
            }
            return Err(ExecutorError::mysql(cond.code, cond.sqlstate, cond.message));
        };

        let target_block_id = rt.scopes[frame_idx].block_id;
        // Mask handlers in the declaring frame AND all inner frames so an error
        // raised inside an outer handler never dispatches back into dead inner frames.
        let prev_active: Vec<bool> = rt.scopes[frame_idx..]
            .iter()
            .map(|f| f.handlers_active)
            .collect();
        for f in &mut rt.scopes[frame_idx..] {
            f.handlers_active = false;
        }
        rt.active_conditions.push(cond);

        let body_res = self
            .exec_subprogram_stmt(
                &handler.body,
                rt,
                trig,
                database,
                exec_privs,
                savepoints,
                ctx,
                is_trigger,
            )
            .await;

        rt.active_conditions.pop();
        for (i, was_active) in prev_active.into_iter().enumerate() {
            if let Some(frame) = rt.scopes.get_mut(frame_idx + i) {
                frame.handlers_active = was_active;
            }
        }

        let flow = body_res?;
        match handler.action {
            HandlerAction::Continue => Ok(flow),
            HandlerAction::Exit => match flow {
                RoutineFlow::Continue => Ok(RoutineFlow::ExitBlock(target_block_id)),
                other => Ok(other),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_signal_condition(
        &self,
        target: Option<&SignalTarget>,
        items: &[(SignalItem, String)],
        rt: &RoutineRuntime,
        trig: Option<&TriggerRowCtx<'_>>,
        database: &str,
        exec_privs: &EffectivePrivileges,
        ctx: &TransactionContext,
    ) -> ExecutorResult<ConditionInfo> {
        let default_for_state = |s: &str| -> (u16, String) {
            if s.starts_with("01") {
                (1642, "Unhandled user-defined warning condition".to_string())
            } else if s.starts_with("02") {
                (
                    1643,
                    "Unhandled user-defined not found condition".to_string(),
                )
            } else {
                (
                    1644,
                    "Unhandled user-defined exception condition".to_string(),
                )
            }
        };
        let (mut code, sqlstate, mut message) = match target {
            Some(SignalTarget::SqlState(s)) => {
                let (c, m) = default_for_state(s);
                (c, s.clone(), m)
            }
            Some(SignalTarget::ConditionName(name)) => {
                let Some(cv) = rt.resolve_named_condition(name) else {
                    return Err(ExecutorError::mysql(
                        1319,
                        "42000",
                        format!("Undefined CONDITION: {name}"),
                    ));
                };
                match cv {
                    ConditionValue::SqlState(s) => {
                        let (c, m) = default_for_state(s);
                        (c, s.clone(), m)
                    }
                    ConditionValue::MysqlError(c) => {
                        (*c, "HY000".to_string(), format!("Error {c}"))
                    }
                }
            }
            None => {
                let cur = rt
                    .active_conditions
                    .last()
                    .cloned()
                    .unwrap_or_else(|| ConditionInfo {
                        code: 1644,
                        sqlstate: "45000".to_string(),
                        message: "Unhandled user-defined exception condition".to_string(),
                    });
                (cur.code, cur.sqlstate, cur.message)
            }
        };

        for (item, expr_sql) in items {
            let val = self
                .eval_subprogram_expr_str(expr_sql, &rt.locals, trig, database, exec_privs, ctx)
                .await?;
            match item {
                SignalItem::MessageText => {
                    let s = val.to_display_string();
                    message = s.chars().take(128).collect();
                }
                SignalItem::MysqlErrno => match val.as_int() {
                    Some(n) if (1..=65535).contains(&n) => {
                        code = n as u16;
                    }
                    _ => {
                        return Err(ExecutorError::mysql(
                            1647,
                            "HY000",
                            "Value out of range for MYSQL_ERRNO",
                        ));
                    }
                },
                SignalItem::ClassOrigin
                | SignalItem::SubclassOrigin
                | SignalItem::ConstraintCatalog
                | SignalItem::ConstraintSchema
                | SignalItem::ConstraintName
                | SignalItem::CatalogName
                | SignalItem::SchemaName
                | SignalItem::TableName
                | SignalItem::ColumnName
                | SignalItem::CursorName => {}
            }
        }

        if sqlstate.starts_with("00") {
            return Err(ExecutorError::mysql(
                1646,
                "42000",
                "Bad SQLSTATE: '00000' cannot be signaled",
            ));
        }

        Ok(ConditionInfo {
            code,
            sqlstate,
            message,
        })
    }
}

#[async_trait]
impl StoredFunctionHost for EngineTriggerHost {
    fn resolve_stored_function(&self, raw_name: &str) -> Option<(String, String)> {
        let catalog = self.catalog.read();
        if !catalog.has_stored_functions() {
            return None;
        }
        if let Some((db, func)) = raw_name.rsplit_once('.') {
            let db_clean = db.trim().trim_matches('`');
            let fn_clean = func.trim().trim_matches('`');
            let def = catalog.get_stored_function(db_clean, fn_clean)?;
            return Some((def.database.clone(), def.name.clone()));
        }
        let upper = raw_name.trim().trim_matches('`').to_ascii_uppercase();
        if crate::executor::eval::is_builtin_function(&upper) {
            return None;
        }
        let db = self.session_db.as_deref()?;
        let def = catalog.get_stored_function(db, raw_name.trim().trim_matches('`'))?;
        Some((def.database.clone(), def.name.clone()))
    }

    async fn call_stored_function(
        &self,
        database: &str,
        name: &str,
        args: Vec<Datum>,
        ctx: Option<&TransactionContext>,
    ) -> ExecutorResult<Datum> {
        if self.trigger_depth >= MAX_SUBPROGRAM_DEPTH {
            return Err(ExecutorError::mysql(
                1456,
                "HY000",
                format!(
                    "Recursive limit {MAX_SUBPROGRAM_DEPTH} exceeded for function {database}.{name}"
                ),
            ));
        }

        let proc_def: ProcedureDef = {
            let catalog = self.catalog.read();
            catalog.get_stored_function(database, name).cloned()
        }
        .ok_or_else(|| {
            ExecutorError::mysql(
                1305,
                "42000",
                format!("FUNCTION {database}.{name} does not exist"),
            )
        })?;

        // Check caller's EXECUTE privilege on the function.
        self.caller_privs
            .authorize_with_acl(
                &self.acl_store,
                &[RequiredPrivilege::execute_routine(
                    RoutineKind::Function,
                    &proc_def.database,
                    &proc_def.name,
                )
                .into()],
                &self.client_host,
            )
            .map_err(|e| ExecutorError::mysql(e.code, e.sql_state, e.message))?;

        if args.len() != proc_def.params.len() {
            return Err(ExecutorError::mysql(
                1318,
                "42000",
                format!(
                    "Incorrect number of arguments for FUNCTION {}.{}; expected {}, got {}",
                    proc_def.database,
                    proc_def.name,
                    proc_def.params.len(),
                    args.len()
                ),
            ));
        }

        let exec_privs = if proc_def.sql_security == SqlSecurity::Definer {
            self.resolve_definer_privileges(&proc_def.definer)?
        } else {
            (*self.caller_privs).clone()
        };

        let body = parse_routine_body(&proc_def.body_sql)
            .map_err(|e| ExecutorError::mysql(e.code, e.sqlstate, e.message))?;

        let sql_mode = crate::executor::coerce::sql_mode_from_vars(&self.user_variables);
        let mut scratch_diag = DiagnosticsArea::new(64);
        let mut rt = RoutineRuntime::new(
            RoutineKind::Function,
            proc_def.database.clone(),
            proc_def.name.clone(),
        );
        for (param, val) in proc_def.params.iter().zip(args) {
            let pname = param.name.to_ascii_lowercase();
            let coerced =
                coerce_routine_datum(val, &pname, &param.data_type, sql_mode, &mut scratch_diag)
                    .map_err(query_err_to_exec)?;
            rt.locals.insert(pname.clone(), coerced);
            rt.local_types.insert(pname, param.data_type.clone());
        }

        let mut local_ctx = match ctx {
            Some(c) => c.clone(),
            None => TransactionContext::in_write_set(
                0,
                ReadView::default(),
                Arc::new(Mutex::new(WriteSet::new())),
            ),
        };
        let mut savepoints = Vec::new();
        let child_host = self.make_child_host(
            Arc::clone(&self.active_tables),
            &proc_def.database,
            &exec_privs,
            1,
        );
        let flow = child_host
            .exec_subprogram_stmt(
                &body,
                &mut rt,
                None,
                &proc_def.database,
                &exec_privs,
                &mut savepoints,
                &mut local_ctx,
                false,
            )
            .await?;

        let raw_ret = match flow {
            RoutineFlow::Return(Some(v)) => v,
            RoutineFlow::Return(None) => Datum::Null,
            _ => {
                return Err(ExecutorError::mysql(
                    1321,
                    "2F005",
                    format!(
                        "FUNCTION {}.{} ended without RETURN",
                        proc_def.database, proc_def.name
                    ),
                ));
            }
        };

        if let Some(ref returns_type) = proc_def.returns_type {
            coerce_routine_datum(
                raw_ret,
                &proc_def.name,
                returns_type,
                sql_mode,
                &mut scratch_diag,
            )
            .map_err(query_err_to_exec)
        } else {
            Ok(raw_ret)
        }
    }
}

#[async_trait]
impl TriggerHost for EngineTriggerHost {
    fn has_triggers(&self, table: &TableName, timing: TriggerTiming, event: TriggerEvent) -> bool {
        if self.temp.is_temp_table(table) {
            return false;
        }
        let catalog = self.catalog.read();
        !catalog.get_triggers(table, timing, event).is_empty()
    }

    async fn fire_triggers(
        &self,
        table: &TableName,
        columns: &[ResolvedColumn],
        timing: TriggerTiming,
        event: TriggerEvent,
        old_row: Option<&Row>,
        mut new_row: Option<&mut Row>,
        ctx: &mut TransactionContext,
    ) -> ExecutorResult<()> {
        if self.temp.is_temp_table(table) {
            return Ok(());
        }
        if self.trigger_depth >= MAX_SUBPROGRAM_DEPTH {
            return Err(ExecutorError::mysql(
                1442,
                "HY000",
                format!(
                    "Can't update table '{}' in stored function/trigger because trigger recursion limit ({}) was exceeded.",
                    table.table, MAX_SUBPROGRAM_DEPTH
                ),
            ));
        }

        let triggers: Vec<TriggerDef> = {
            let catalog = self.catalog.read();
            catalog
                .get_triggers(table, timing, event)
                .into_iter()
                .cloned()
                .collect()
        };
        if triggers.is_empty() {
            return Ok(());
        }

        for trigger in &triggers {
            let definer_privs = self.resolve_definer_privileges(&trigger.definer)?;
            let db = &trigger.table_name.database;
            let mut savepoints: Vec<(String, crate::txn::write_set::Mark)> = Vec::new();
            let mut rt =
                RoutineRuntime::new(RoutineKind::Procedure, db.clone(), trigger.name.clone());
            let mut trig_ctx = TriggerRowCtx {
                columns,
                timing,
                event,
                old_row,
                new_row: new_row.as_deref_mut(),
            };
            let child_host =
                self.make_child_host(Arc::clone(&self.active_tables), db, &definer_privs, 1);
            child_host
                .exec_subprogram_stmt(
                    &trigger.body_ast,
                    &mut rt,
                    Some(&mut trig_ctx),
                    db,
                    &definer_privs,
                    &mut savepoints,
                    ctx,
                    true,
                )
                .await?;
        }

        Ok(())
    }
}

fn sql_err_to_exec(e: &crate::sql::SqlError) -> ExecutorError {
    let qe = sql_query_error(e);
    ExecutorError::mysql(qe.code, qe.sqlstate, qe.message)
}

fn query_err_to_exec(qe: super::QueryError) -> ExecutorError {
    ExecutorError::mysql(qe.code, qe.sqlstate, qe.message)
}

fn exec_err_to_cond(e: ExecutorError) -> ConditionInfo {
    let (code, state, message) = executor_error_code_and_state(&e);
    ConditionInfo {
        code,
        sqlstate: state.into_owned(),
        message,
    }
}

fn is_ddl_resolved(stmt: &ResolvedStatement) -> bool {
    matches!(
        stmt,
        ResolvedStatement::CreateTable { .. }
            | ResolvedStatement::CreateTableAs { .. }
            | ResolvedStatement::DropTable { .. }
            | ResolvedStatement::DropMultipleTables { .. }
            | ResolvedStatement::CreateDatabase { .. }
            | ResolvedStatement::DropDatabase { .. }
            | ResolvedStatement::AlterDatabase { .. }
            | ResolvedStatement::CreateIndex { .. }
            | ResolvedStatement::DropIndex { .. }
            | ResolvedStatement::AlterTable { .. }
            | ResolvedStatement::RenameTable { .. }
            | ResolvedStatement::TruncateTable { .. }
            | ResolvedStatement::AnalyzeTable { .. }
            | ResolvedStatement::CheckTable { .. }
    )
}

fn resolved_write_targets(stmt: &ResolvedStatement) -> Vec<TableName> {
    match stmt {
        ResolvedStatement::Insert { table, .. }
        | ResolvedStatement::InsertSelect { table, .. }
        | ResolvedStatement::Update { table, .. }
        | ResolvedStatement::Delete { table, .. } => vec![table.clone()],
        ResolvedStatement::MultiDelete { targets, .. } => {
            targets.iter().map(|t| t.table.clone()).collect()
        }
        ResolvedStatement::MultiUpdate { targets, .. } => {
            targets.iter().map(|t| t.table.clone()).collect()
        }
        _ => Vec::new(),
    }
}
