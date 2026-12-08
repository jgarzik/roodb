//! Runtime [`TriggerHost`] implementation backed by the query layer.
//!
//! Invoked directly from [`crate::executor::row_mutator::RowMutator`] so
//! `BEFORE`/`AFTER` `INSERT`/`UPDATE`/`DELETE` triggers run at the exact
//! row-mutation point inside the invoking statement's transaction context,
//! with:
//! - Mutable `NEW.col` in `BEFORE INSERT` / `BEFORE UPDATE` triggers
//! - Read-only `OLD.col` in `UPDATE` / `DELETE` triggers
//! - `DEFINER` privilege enforcement via [`crate::sql::AclStore`]
//! - MySQL error 1422 (explicit/implicit commit disallowed in trigger)
//! - MySQL error 1442 (cannot modify a table already used by invoking statement)
//! - Exact MySQL error-code propagation (no wrapping into 1105)

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use sqlparser::ast as sp;

use crate::catalog::{Catalog, TableName, TriggerDef, TriggerEvent, TriggerTiming};
use crate::collation::CollationId;
use crate::executor::context::TransactionContext;
use crate::executor::datum::Datum;
use crate::executor::engine::ExecutorEngine;
use crate::executor::error::{ExecutorError, ExecutorResult};
use crate::executor::exec_expr::{empty_params, CompiledPlan};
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
use crate::sql::{AclStore, EffectivePrivileges, Resolver, TypeChecker};
use crate::txn::MvccStorage;

use super::{
    commits_implicitly, ends_transaction, metadata_lock_error, sql_query_error, COMMIT_IN_TRIGGER,
};

/// Maximum nested trigger invocation depth (guards against indirect cycles).
const MAX_TRIGGER_DEPTH: u32 = 32;

/// Query-layer implementation of [`TriggerHost`].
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
    /// All tables currently in use by the invoking statement and ancestor triggers.
    /// Any write to a table in this set raises MySQL error 1442.
    pub active_tables: Arc<HashSet<TableName>>,
    pub read_only_txn: bool,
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
    async fn acquire_trigger_mdl(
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

    /// Evaluate a single expression in `database` using the full query pipeline
    /// (supports scalar functions, user variables, and scalar subqueries).
    async fn eval_trigger_expr(
        &self,
        expr: sp::Expr,
        database: &str,
        definer_privs: &EffectivePrivileges,
        ctx: &TransactionContext,
    ) -> ExecutorResult<Datum> {
        let query = crate::sql::Parser::parse_one(&format!("SELECT {}", expr))
            .map_err(|e| sql_err_to_exec(&e))?;

        let (compiled, reqs, used_tables) = {
            let temp_map = self.temp.table_defs_snapshot();
            let catalog_guard = self.catalog.read();
            let resolver = Resolver::new(&catalog_guard)
                .for_session(temp_map.as_ref(), Some(database.to_string()))
                .with_connection_collation(self.connection_collation);
            let resolved = resolver.resolve(query).map_err(|e| sql_err_to_exec(&e))?;
            let used_tables = resolver.used_tables();
            let sql_mode = crate::executor::coerce::sql_mode_from_vars(&self.user_variables);
            TypeChecker::check_with_mode(&resolved, sql_mode).map_err(|e| sql_err_to_exec(&e))?;
            let reqs = super::required_privileges_for_stmt(
                &resolved,
                &self.temp,
                &catalog_guard,
                database,
                false,
            );
            let logical = LogicalPlanBuilder::build(resolved)
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            let optimized = Optimizer::with_collation(self.connection_collation).optimize(logical);
            let physical =
                PhysicalPlanner::plan_with_temp(optimized, &catalog_guard, temp_map.as_ref())
                    .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            let compiled =
                CompiledPlan::compile_with_collation(physical, self.connection_collation);
            (compiled, reqs, used_tables)
        };

        definer_privs
            .authorize_with_acl(&self.acl_store, &reqs, &self.client_host)
            .map_err(|e| ExecutorError::mysql(e.code, e.sql_state, e.message))?;

        self.acquire_trigger_mdl(&used_tables, &[], ctx).await?;

        let stmt_ctx = ctx.with_reads_at(ctx.write_set_mark());
        let engine = ExecutorEngine::with_raft(
            Arc::clone(&self.mvcc),
            Arc::clone(&self.catalog),
            Some(stmt_ctx),
            Arc::clone(&self.raft_node),
            self.user_variables.clone(),
        )
        .with_temp_storage(Arc::clone(&self.temp))
        .with_collation(self.connection_collation);

        let mut executor = engine
            .build_compiled_async(&compiled, empty_params())
            .await?;
        executor.open().await?;
        let mut batch = Vec::with_capacity(2);
        executor.next_batch(&mut batch).await?;
        executor.close().await?;
        Ok(batch
            .first()
            .and_then(|r| r.get_opt(0))
            .cloned()
            .unwrap_or(Datum::Null))
    }

    /// Execute one non-`SET NEW.col` statement inside a trigger body.
    async fn exec_trigger_statement(
        &self,
        stmt: sp::Statement,
        database: &str,
        definer_privs: &EffectivePrivileges,
        savepoints: &mut Vec<(String, crate::txn::write_set::Mark)>,
        ctx: &mut TransactionContext,
    ) -> ExecutorResult<()> {
        // Trigger-local savepoints (MySQL: a trigger has its own savepoint
        // namespace; it cannot roll back to the invoking statement's savepoints,
        // and its own savepoints vanish when the trigger finishes).
        match &stmt {
            sp::Statement::Savepoint { name } => {
                let key = name.value.to_ascii_lowercase();
                let mark = ctx.write_set_mark();
                if let Some(pos) = savepoints.iter().position(|(n, _)| *n == key) {
                    savepoints[pos].1 = mark;
                } else {
                    savepoints.push((key, mark));
                }
                return Ok(());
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
                    return Ok(());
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
                    return Ok(());
                }
                return Err(ExecutorError::mysql(
                    1305,
                    "42000",
                    format!("SAVEPOINT {} does not exist", name.value),
                ));
            }
            _ => {}
        }

        // 1422: explicit or implicit commit is disallowed inside triggers.
        let stmt_sql = stmt.to_string();
        if ends_transaction(&stmt_sql) || commits_implicitly(&stmt) {
            return Err(ExecutorError::mysql(1422, "HY000", COMMIT_IN_TRIGGER));
        }

        // Handle SET @user_var = expr (single or multiple assignments) directly.
        if let sp::Statement::Set(ref set) = stmt {
            match set {
                sp::Set::SingleAssignment {
                    scope: None,
                    variable,
                    values,
                    ..
                } if values.len() == 1 => {
                    let var_name = variable.to_string();
                    if !var_name.starts_with("@@") {
                        if let Some(stripped) = var_name.strip_prefix('@') {
                            let key = stripped.trim_matches('`').to_ascii_lowercase();
                            let val = self
                                .eval_trigger_expr(values[0].clone(), database, definer_privs, ctx)
                                .await?;
                            self.user_variables.write().insert(key, val);
                            return Ok(());
                        }
                    }
                }
                sp::Set::MultipleAssignments { assignments }
                    if assignments.iter().all(|a| {
                        let s = a.name.to_string();
                        s.starts_with('@') && !s.starts_with("@@")
                    }) =>
                {
                    for a in assignments {
                        let var_name = a.name.to_string();
                        if !var_name.starts_with("@@") {
                            if let Some(stripped) = var_name.strip_prefix('@') {
                                let key = stripped.trim_matches('`').to_ascii_lowercase();
                                let val = self
                                    .eval_trigger_expr(
                                        a.value.clone(),
                                        database,
                                        definer_privs,
                                        ctx,
                                    )
                                    .await?;
                                self.user_variables.write().insert(key, val);
                            }
                        }
                    }
                    return Ok(());
                }
                _ => {}
            }
        }

        // Resolve, validate 1442 & 1792, check DEFINER ACL, plan & compile.
        let (compiled, reqs, child_active, used_tables, write_targets) = {
            let temp_map = self.temp.table_defs_snapshot();
            let catalog_guard = self.catalog.read();
            let resolver = Resolver::new(&catalog_guard)
                .for_session(temp_map.as_ref(), Some(database.to_string()))
                .with_connection_collation(self.connection_collation);
            let resolved = resolver.resolve(stmt).map_err(|e| sql_err_to_exec(&e))?;

            // Reject statements that commit implicitly once resolved (DDL).
            if is_ddl_resolved(&resolved) {
                return Err(ExecutorError::mysql(1422, "HY000", COMMIT_IN_TRIGGER));
            }

            // 1442: cannot update a table already used by the invoking statement.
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
                // 1792: cannot write a permanent table in a READ ONLY transaction.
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
                false,
            );

            // Collect tables used by this trigger statement into the nested active set.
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

        // Enforce DEFINER privileges before executing.
        definer_privs
            .authorize_with_acl(&self.acl_store, &reqs, &self.client_host)
            .map_err(|e| ExecutorError::mysql(e.code, e.sql_state, e.message))?;

        self.acquire_trigger_mdl(&used_tables, &write_targets, ctx)
            .await?;

        let child_host: Arc<dyn TriggerHost> = Arc::new(EngineTriggerHost {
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
            trigger_depth: self.trigger_depth + 1,
            active_tables: child_active,
            read_only_txn: self.read_only_txn,
            activity: self.activity.clone(),
        });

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
        .with_trigger_host(child_host)
        .with_foreign_key_checks(self.foreign_key_checks);

        let mut executor = engine
            .build_compiled_async(&compiled, empty_params())
            .await?;
        executor.open().await?;
        let mut batch = Vec::with_capacity(4);
        loop {
            batch.clear();
            executor.next_batch(&mut batch).await?;
            if batch.is_empty() {
                break;
            }
        }
        executor.close().await?;
        Ok(())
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
        if self.trigger_depth >= MAX_TRIGGER_DEPTH {
            return Err(ExecutorError::mysql(
                1442,
                "HY000",
                format!(
                    "Can't update table '{}' in stored function/trigger because trigger recursion limit ({}) was exceeded.",
                    table.table, MAX_TRIGGER_DEPTH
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

            for stmt in trigger.statements() {
                let _info_guard = self.push_activity_info(&stmt.to_string());
                if let Some(items) = split_trigger_set(stmt) {
                    for item in items {
                        match item {
                            TriggerSetItem::OldColumn => {
                                return Err(ExecutorError::mysql(
                                    1362,
                                    "HY000",
                                    "Updating of OLD row is not allowed in trigger",
                                ));
                            }
                            TriggerSetItem::NewColumn { col_name, value } => {
                                if event == TriggerEvent::Delete {
                                    return Err(ExecutorError::mysql(
                                        1363,
                                        "HY000",
                                        "There is no NEW row in on DELETE trigger",
                                    ));
                                }
                                if timing == TriggerTiming::After {
                                    return Err(ExecutorError::mysql(
                                        1362,
                                        "HY000",
                                        "Updating of NEW row is not allowed in after trigger",
                                    ));
                                }
                                let col_idx = columns
                                    .iter()
                                    .position(|c| c.name.eq_ignore_ascii_case(&col_name))
                                    .ok_or_else(|| {
                                        ExecutorError::mysql(
                                            1054,
                                            "42S22",
                                            format!("Unknown column '{}' in 'NEW'", col_name),
                                        )
                                    })?;
                                let row_vals = TriggerRowValues::from_rows(
                                    columns,
                                    old_row,
                                    new_row.as_deref(),
                                );
                                let substituted_expr =
                                    substitute_trigger_expr(&value, &row_vals, event)?;
                                let raw_val = self
                                    .eval_trigger_expr(substituted_expr, db, &definer_privs, ctx)
                                    .await?;
                                let col = &columns[col_idx];
                                let sql_mode = crate::executor::coerce::sql_mode_from_vars(
                                    &self.user_variables,
                                );
                                let outcome = crate::executor::coerce::coerce_for_column(
                                    raw_val,
                                    &col.data_type,
                                    &col.type_meta,
                                    crate::executor::coerce::CoerceContext {
                                        col_name: &col.name,
                                        row_num: 1,
                                        sql_mode,
                                        ignore: false,
                                    },
                                )?;
                                if let Some(ref mut nr) = new_row {
                                    nr.set(col_idx, outcome.value)?;
                                }
                            }
                            TriggerSetItem::Other(other_stmt) => {
                                let row_vals = TriggerRowValues::from_rows(
                                    columns,
                                    old_row,
                                    new_row.as_deref(),
                                );
                                let substituted =
                                    substitute_trigger_stmt(&other_stmt, &row_vals, event)?;
                                self.exec_trigger_statement(
                                    substituted,
                                    db,
                                    &definer_privs,
                                    &mut savepoints,
                                    ctx,
                                )
                                .await?;
                            }
                        }
                    }
                } else {
                    let row_vals =
                        TriggerRowValues::from_rows(columns, old_row, new_row.as_deref());
                    let substituted = substitute_trigger_stmt(stmt, &row_vals, event)?;
                    self.exec_trigger_statement(
                        substituted,
                        db,
                        &definer_privs,
                        &mut savepoints,
                        ctx,
                    )
                    .await?;
                }
            }
        }

        Ok(())
    }
}

fn sql_err_to_exec(e: &crate::sql::SqlError) -> ExecutorError {
    let qe = sql_query_error(e);
    let state: &'static str = match qe.sqlstate {
        std::borrow::Cow::Borrowed(s) => s,
        std::borrow::Cow::Owned(_) => "HY000",
    };
    ExecutorError::mysql(qe.code, state, qe.message)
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
