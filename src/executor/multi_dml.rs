//! Join-driven multi-table `DELETE` and `UPDATE` executors.
//!
//! Both executors consume rows produced by a full `SELECT`-style driving join
//! tree (which carries a trailing `Datum::Bytes(storage_key)` column on every
//! target table scan, or `Datum::Null` for unmatched outer-join rows) and route
//! every physical row mutation through [`RowMutator`], inheriting:
//! - Exclusive row locks (and table gap locks under `REPEATABLE READ`)
//! - Secondary index maintenance & uniqueness checks
//! - `BEFORE` / `AFTER` `UPDATE` and `DELETE` triggers
//! - `IGNORE` error suppression
//! - Statement atomicity and future FKC constraint hooks

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;

use crate::catalog::TableName;
use crate::planner::logical::ResolvedColumn;
use crate::server::session::UserVariables;
use crate::sql::resolver::parse_default_value;
use crate::txn::{LockMode, MvccStorage};

use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::{table_key_end, table_key_prefix, TableId};
use super::error::{ExecutorError, ExecutorResult};
use super::eval::{clamp_to_type_boundary, coerce_to_column_type, StrictDmlGuard, StrictFlags};
use super::exec_expr::{eval, EvalCtx, ExecExpr};
use super::index_maint::TableIndexes;
use super::row::Row;
use super::row_mutator::RowMutator;
use super::rowcodec::TableLayout;
use super::trigger::TriggerHost;
use super::{Executor, DEFAULT_BATCH_SIZE};

/// Runtime descriptor for one target table in [`MultiDelete`].
pub struct MultiDeleteTargetExec {
    pub table: TableName,
    pub layout: TableLayout,
    pub columns: Vec<ResolvedColumn>,
    pub indexes: TableIndexes,
    pub key_col_index: usize,
}

/// Join-driven multi-table `DELETE` executor.
pub struct MultiDelete {
    source: Box<dyn Executor>,
    targets: Vec<MultiDeleteTargetExec>,
    mvcc: Arc<MvccStorage>,
    txn_context: Option<TransactionContext>,
    user_variables: UserVariables,
    trigger_host: Option<Arc<dyn TriggerHost>>,
    ignore: bool,
    rows_deleted: u64,
    done: bool,
}

impl MultiDelete {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        source: Box<dyn Executor>,
        targets: Vec<MultiDeleteTargetExec>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
        trigger_host: Option<Arc<dyn TriggerHost>>,
        ignore: bool,
    ) -> Self {
        Self {
            source,
            targets,
            mvcc,
            txn_context,
            user_variables,
            trigger_host,
            ignore,
            rows_deleted: 0,
            done: false,
        }
    }
}

#[async_trait]
impl Executor for MultiDelete {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows_deleted = 0;
        self.done = false;
        self.source.open().await
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.done {
            return Ok(());
        }

        let _strict_guard = StrictDmlGuard::new(&self.user_variables);

        // Under REPEATABLE READ, lock target table ranges against concurrent inserts.
        if let Some(ref ctx) = self.txn_context {
            if ctx.locks_gaps() {
                let mut locked_tables: HashSet<TableId> = HashSet::new();
                for t in &self.targets {
                    if locked_tables.insert(t.layout.id) {
                        let prefix = table_key_prefix(t.layout.id);
                        let end = table_key_end(t.layout.id);
                        ctx.lock_gap(&prefix, &end);
                    }
                }
            }
        }

        // Deduplicate physical deletions across join fan-out and multiple aliases
        // pointing at the same base table (`DELETE a, b FROM t a JOIN t b`).
        let mut seen_deleted: HashSet<(TableId, Vec<u8>)> = HashSet::new();
        let mut batch = Vec::with_capacity(DEFAULT_BATCH_SIZE);

        loop {
            batch.clear();
            self.source.next_batch(&mut batch).await?;
            if batch.is_empty() {
                break;
            }
            super::cancel::yield_checkpoint().await?;

            for join_row in &batch {
                for target in &self.targets {
                    let storage_key = match join_row.get_opt(target.key_col_index) {
                        Some(Datum::Bytes(k)) => k.clone(),
                        // NULL-extended row on unmatched side of LEFT/RIGHT JOIN: skip.
                        Some(Datum::Null) | None => continue,
                        Some(_) => {
                            return Err(ExecutorError::Internal(
                                "MultiDelete expected storage key bytes".to_string(),
                            ));
                        }
                    };

                    if !seen_deleted.insert((target.layout.id, storage_key.clone())) {
                        continue;
                    }

                    let ctx = self.txn_context.as_mut().ok_or_else(|| {
                        ExecutorError::Internal("DELETE requires transaction context".to_string())
                    })?;

                    let mut new_lock = false;
                    let current = if ctx.locks_rows() {
                        new_lock = ctx.lock_record(&storage_key, LockMode::Exclusive).await?;
                        self.mvcc.get_current(&storage_key).await?
                    } else {
                        self.mvcc
                            .get_with_version(&storage_key, &ctx.read_view)
                            .await?
                    };
                    let live = ctx.with_own_change(&storage_key, current);
                    let Some((data, row_version)) = live else {
                        if new_lock && !ctx.locks_gaps() {
                            ctx.unlock_record(&storage_key);
                        }
                        continue;
                    };

                    let mutator = RowMutator::new(
                        &target.table,
                        &target.layout,
                        &target.columns,
                        &[],
                        &target.indexes,
                        Some(self.mvcc.as_ref()),
                        self.trigger_host.as_ref(),
                    );
                    let old_row = if mutator.needs_row_for_delete() {
                        Some(target.layout.decode(&data)?)
                    } else {
                        None
                    };
                    mutator
                        .delete_row(storage_key, old_row.as_ref(), row_version, ctx)
                        .await?;
                    self.rows_deleted += 1;
                }
            }
        }

        self.done = true;
        out.push(Row::new(vec![Datum::Int(self.rows_deleted as i64)]));
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.source.close().await
    }

    fn is_ignore_duplicates(&self) -> bool {
        self.ignore
    }
}

/// Runtime descriptor for one target table reference in [`MultiUpdate`].
pub struct MultiUpdateTargetExec {
    pub table: TableName,
    pub layout: TableLayout,
    pub columns: Vec<ResolvedColumn>,
    pub pk_column_indices: Vec<usize>,
    pub indexes: TableIndexes,
    pub col_offset: usize,
    pub key_col_index: usize,
    pub assignments: Vec<(ResolvedColumn, Arc<ExecExpr>)>,
}

/// Join-driven multi-table `UPDATE` executor.
pub struct MultiUpdate {
    source: Box<dyn Executor>,
    targets: Vec<MultiUpdateTargetExec>,
    params: Arc<[Datum]>,
    mvcc: Arc<MvccStorage>,
    txn_context: Option<TransactionContext>,
    user_variables: UserVariables,
    trigger_host: Option<Arc<dyn TriggerHost>>,
    ignore: bool,
    rows_updated: u64,
    done: bool,
}

impl MultiUpdate {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        source: Box<dyn Executor>,
        targets: Vec<MultiUpdateTargetExec>,
        params: Arc<[Datum]>,
        mvcc: Arc<MvccStorage>,
        txn_context: Option<TransactionContext>,
        user_variables: UserVariables,
        trigger_host: Option<Arc<dyn TriggerHost>>,
        ignore: bool,
    ) -> Self {
        Self {
            source,
            targets,
            params,
            mvcc,
            txn_context,
            user_variables,
            trigger_host,
            ignore,
            rows_updated: 0,
            done: false,
        }
    }
}

#[async_trait]
impl Executor for MultiUpdate {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows_updated = 0;
        self.done = false;
        self.source.open().await
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.done {
            return Ok(());
        }

        let _strict_guard = StrictDmlGuard::new(&self.user_variables);
        let strict = StrictFlags::from_vars(&self.user_variables);

        // Under REPEATABLE READ, lock target table ranges against concurrent inserts.
        if let Some(ref ctx) = self.txn_context {
            if ctx.locks_gaps() {
                let mut locked_tables: HashSet<TableId> = HashSet::new();
                for t in &self.targets {
                    if locked_tables.insert(t.layout.id) {
                        let prefix = table_key_prefix(t.layout.id);
                        let end = table_key_end(t.layout.id);
                        ctx.lock_gap(&prefix, &end);
                    }
                }
            }
        }

        // Per-target-alias deduplication: each alias updates a physical row at most
        // once across join fan-out, while two distinct aliases of the same table
        // (`UPDATE t1 AS A, t1 AS B SET A.a = 1, B.b = 2`) both apply their own
        // column updates onto the live row in the transaction's write set.
        let mut seen_keys: Vec<HashSet<Vec<u8>>> =
            (0..self.targets.len()).map(|_| HashSet::new()).collect();

        let mut batch = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        loop {
            batch.clear();
            self.source.next_batch(&mut batch).await?;
            if batch.is_empty() {
                break;
            }
            super::cancel::yield_checkpoint().await?;

            for join_row in &batch {
                // Working copy of the join row updated left-to-right as assignments
                // execute, matching MySQL's left-to-right SET evaluation semantics.
                let mut eval_join_row = join_row.clone();

                for (t_idx, target) in self.targets.iter().enumerate() {
                    let storage_key = match join_row.get_opt(target.key_col_index) {
                        Some(Datum::Bytes(k)) => k.clone(),
                        // NULL-extended row on unmatched side of LEFT/RIGHT JOIN: skip.
                        Some(Datum::Null) | None => continue,
                        Some(_) => {
                            return Err(ExecutorError::Internal(
                                "MultiUpdate expected storage key bytes".to_string(),
                            ));
                        }
                    };

                    if !seen_keys[t_idx].insert(storage_key.clone()) {
                        continue;
                    }

                    let ctx = self.txn_context.as_mut().ok_or_else(|| {
                        ExecutorError::Internal("UPDATE requires transaction context".to_string())
                    })?;

                    let mut new_lock = false;
                    let current = if ctx.locks_rows() {
                        new_lock = ctx.lock_record(&storage_key, LockMode::Exclusive).await?;
                        self.mvcc.get_current(&storage_key).await?
                    } else {
                        self.mvcc
                            .get_with_version(&storage_key, &ctx.read_view)
                            .await?
                    };
                    let live = ctx.with_own_change(&storage_key, current);
                    let Some((old_bytes, row_version)) = live else {
                        if new_lock && !ctx.locks_gaps() {
                            ctx.unlock_record(&storage_key);
                        }
                        continue;
                    };

                    let old_row = target.layout.decode(&old_bytes)?;
                    let mut updated_row = old_row.clone();

                    // Refresh this target's slice of eval_join_row from the live row
                    // (matters when an earlier target alias updated the same physical row).
                    for col_idx in 0..old_row.len() {
                        if let Some(d) = old_row.get_opt(col_idx) {
                            let _ = eval_join_row.set(target.col_offset + col_idx, d.clone());
                        }
                    }

                    let mut skip_row = false;
                    for (col, expr) in &target.assignments {
                        let eval_ctx = EvalCtx::with_strict(
                            &eval_join_row,
                            &self.params,
                            &self.user_variables,
                            strict,
                        );
                        let raw_val = match eval!(expr, &eval_ctx) {
                            Ok(v) => v,
                            Err(_) if self.ignore => {
                                skip_row = true;
                                break;
                            }
                            Err(e) => return Err(e),
                        };

                        let mut new_val =
                            match coerce_to_column_type(raw_val.clone(), &col.data_type) {
                                Ok(d) => d,
                                Err(ExecutorError::DataOutOfRange(_))
                                    if self.ignore || !strict.strict_trans_tables =>
                                {
                                    clamp_to_type_boundary(&raw_val, &col.data_type)
                                }
                                Err(_) if self.ignore => Datum::default_for_type(&col.data_type),
                                Err(e) => return Err(e),
                            };

                        if !col.nullable && new_val.is_null() {
                            if self.ignore || !strict.strict_trans_tables {
                                new_val = if let Some(d) = target
                                    .columns
                                    .get(col.index)
                                    .and_then(|c| c.default_value.as_ref())
                                {
                                    Datum::from_literal(&parse_default_value(d))
                                } else {
                                    Datum::default_for_type(&col.data_type)
                                };
                            } else {
                                return Err(ExecutorError::NullValue(format!(
                                    "Column '{}' cannot be null",
                                    col.name
                                )));
                            }
                        }

                        updated_row.set(col.index, new_val.clone())?;
                        let _ = eval_join_row.set(target.col_offset + col.index, new_val);
                    }

                    if skip_row {
                        continue;
                    }

                    let mutator = RowMutator::new(
                        &target.table,
                        &target.layout,
                        &target.columns,
                        &target.pk_column_indices,
                        &target.indexes,
                        Some(self.mvcc.as_ref()),
                        self.trigger_host.as_ref(),
                    );

                    // Skip write & count if unchanged and no UPDATE triggers exist on this table.
                    let has_upd_triggers = self.trigger_host.as_ref().is_some_and(|h| {
                        h.has_triggers(
                            &target.table,
                            crate::catalog::TriggerTiming::Before,
                            crate::catalog::TriggerEvent::Update,
                        ) || h.has_triggers(
                            &target.table,
                            crate::catalog::TriggerTiming::After,
                            crate::catalog::TriggerEvent::Update,
                        )
                    });
                    if !has_upd_triggers && target.layout.encode(&updated_row)? == old_bytes {
                        continue;
                    }

                    let outcome = mutator
                        .update_row(
                            storage_key,
                            &old_row,
                            updated_row,
                            row_version,
                            None,
                            self.ignore,
                            ctx,
                        )
                        .await?;
                    if outcome.updated {
                        self.rows_updated += 1;
                    }
                }
            }
        }

        self.done = true;
        out.push(Row::new(vec![Datum::Int(self.rows_updated as i64)]));
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.source.close().await
    }

    fn is_ignore_duplicates(&self) -> bool {
        self.ignore
    }
}
