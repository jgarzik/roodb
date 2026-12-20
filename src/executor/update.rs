//! Update executor
//!
//! Updates rows in a table that match a filter with MVCC support.

use super::rowcodec::TableLayout;
use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::logical::{ResolvedColumn, ResolvedExpr};
use crate::txn::{LockMode, MvccStorage};

use crate::server::session::UserVariables;

use super::constraints::TableConstraints;
use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::{table_key_end, table_key_prefix};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::index_maint::TableIndexes;
use super::index_scan::{scan_index_for_dml, CompiledDmlIndexScan, MatchedDmlRow};
use super::row::Row;
use super::row_mutator::RowMutator;
use super::trigger::TriggerHost;
use super::Executor;

/// Update executor
pub struct Update {
    /// Table name
    table: crate::catalog::TableName,
    layout: TableLayout,
    /// Assignments: (column, compiled new_value)
    assignments: Vec<(ResolvedColumn, Arc<ExecExpr>)>,
    /// Optional compiled filter predicate
    filter: Option<Arc<ExecExpr>>,
    /// PK value for PointGet fast path (O(1) instead of full scan)
    key_value: Option<Arc<ExecExpr>>,
    key_type: Option<crate::catalog::DataType>,
    /// PK tuples for batched MultiGet DML fast path (deadlock-safe sorted locking)
    multi_keys: Vec<Vec<Arc<ExecExpr>>>,
    multi_key_types: Vec<crate::catalog::DataType>,
    /// Index range/multi-range scan path (PRIMARY ranges or any secondary index)
    index_scan: Option<CompiledDmlIndexScan>,
    /// ORDER BY expressions for UPDATE ... ORDER BY ... LIMIT
    order_by: Vec<(Arc<ExecExpr>, bool, crate::collation::CollationId)>,
    /// LIMIT for UPDATE ... LIMIT n
    limit: Option<usize>,
    /// Primary key column indices (positions in the full table row)
    pk_column_indices: Vec<usize>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// MVCC-aware storage
    mvcc: Arc<MvccStorage>,
    /// Transaction context (for MVCC visibility and versioning)
    txn_context: Option<TransactionContext>,
    /// Number of rows updated
    rows_updated: u64,
    /// Whether execution is complete
    done: bool,
    /// User variables
    user_variables: UserVariables,
    /// Maintained secondary indexes on this table
    indexes: TableIndexes,
    /// Full table columns (for trigger OLD/NEW mapping and NOT NULL re-validation)
    columns: Vec<ResolvedColumn>,
    /// IGNORE modifier — skip rows hitting duplicate-key / conversion errors
    ignore: bool,
    /// Optional trigger host for BEFORE/AFTER UPDATE triggers
    trigger_host: Option<Arc<dyn TriggerHost>>,
    /// Compiled CHECK and FOREIGN KEY constraints for this table
    constraints: TableConstraints,
    /// Diagnostic warnings/notes accumulated during UPDATE execution
    diagnostics: Vec<crate::sql::DiagnosticCondition>,
}

/// Parameters for creating an Update executor.
pub struct UpdateParams {
    pub table: crate::catalog::TableName,
    /// The table's ID: what its keys begin with
    pub layout: TableLayout,
    pub assignments: Vec<(ResolvedColumn, ResolvedExpr)>,
    pub filter: Option<ResolvedExpr>,
    pub key_value: Option<ResolvedExpr>,
    /// The key column's type, where `key_value` is set.
    pub key_type: Option<crate::catalog::DataType>,
    pub order_by: Vec<(ResolvedExpr, bool)>,
    pub limit: Option<usize>,
    pub pk_column_indices: Vec<usize>,
    pub mvcc: Arc<MvccStorage>,
    pub txn_context: Option<TransactionContext>,
    pub user_variables: UserVariables,
}

/// Parameters for creating an Update executor from precompiled expressions.
pub struct CompiledUpdateParams {
    pub table: crate::catalog::TableName,
    pub layout: TableLayout,
    pub assignments: Vec<(ResolvedColumn, Arc<ExecExpr>)>,
    pub filter: Option<Arc<ExecExpr>>,
    pub key_value: Option<Arc<ExecExpr>>,
    pub key_type: Option<crate::catalog::DataType>,
    pub multi_keys: Vec<Vec<Arc<ExecExpr>>>,
    pub multi_key_types: Vec<crate::catalog::DataType>,
    pub index_scan: Option<CompiledDmlIndexScan>,
    pub order_by: Vec<(Arc<ExecExpr>, bool, crate::collation::CollationId)>,
    pub limit: Option<usize>,
    pub pk_column_indices: Vec<usize>,
    pub params: Arc<[Datum]>,
    pub mvcc: Arc<MvccStorage>,
    pub txn_context: Option<TransactionContext>,
    pub user_variables: UserVariables,
}

impl Update {
    /// Create a new update executor
    pub fn new(p: UpdateParams) -> Self {
        Self::from_compiled(CompiledUpdateParams {
            table: p.table,
            layout: p.layout,
            assignments: p
                .assignments
                .into_iter()
                .map(|(c, e)| (c, ExecExpr::compile_arc(&e)))
                .collect(),
            filter: p.filter.as_ref().map(ExecExpr::compile_arc),
            key_value: p.key_value.as_ref().map(ExecExpr::compile_arc),
            key_type: p.key_type,
            multi_keys: Vec::new(),
            multi_key_types: Vec::new(),
            index_scan: None,
            order_by: p
                .order_by
                .iter()
                .map(|(e, asc)| {
                    (
                        ExecExpr::compile_arc(e),
                        *asc,
                        e.expr_collation(crate::collation::CollationId::DEFAULT),
                    )
                })
                .collect(),
            limit: p.limit,
            pk_column_indices: p.pk_column_indices,
            params: empty_params(),
            mvcc: p.mvcc,
            txn_context: p.txn_context,
            user_variables: p.user_variables,
        })
    }

    pub fn from_compiled(p: CompiledUpdateParams) -> Self {
        Update {
            table: p.table,
            layout: p.layout,
            assignments: p.assignments,
            filter: p.filter,
            key_value: p.key_value,
            key_type: p.key_type,
            multi_keys: p.multi_keys,
            multi_key_types: p.multi_key_types,
            index_scan: p.index_scan,
            order_by: p.order_by,
            limit: p.limit,
            pk_column_indices: p.pk_column_indices,
            params: p.params,
            mvcc: p.mvcc,
            txn_context: p.txn_context,
            rows_updated: 0,
            done: false,
            user_variables: p.user_variables,
            indexes: TableIndexes::default(),
            columns: Vec::new(),
            ignore: false,
            trigger_host: None,
            constraints: TableConstraints::empty(),
            diagnostics: Vec::new(),
        }
    }

    /// Attach maintained secondary indexes for this table.
    #[must_use]
    pub fn with_indexes(mut self, indexes: TableIndexes) -> Self {
        self.indexes = indexes;
        self
    }

    /// Attach the table's full column descriptors (for triggers and NOT NULL checks).
    #[must_use]
    pub fn with_columns(mut self, columns: Vec<ResolvedColumn>) -> Self {
        self.columns = columns;
        self
    }

    /// Enable `UPDATE IGNORE` error suppression.
    #[must_use]
    pub fn with_ignore(mut self, ignore: bool) -> Self {
        self.ignore = ignore;
        self
    }

    /// Attach a runtime trigger host so BEFORE/AFTER UPDATE triggers fire per row.
    #[must_use]
    pub fn with_trigger_host(mut self, host: Option<Arc<dyn TriggerHost>>) -> Self {
        self.trigger_host = host;
        self
    }

    /// Attach precompiled `CHECK` and `FOREIGN KEY` constraints.
    #[must_use]
    pub fn with_constraints(mut self, constraints: TableConstraints) -> Self {
        self.constraints = constraints;
        self
    }
}

impl Update {
    /// True if secondary indexes, `BEFORE`/`AFTER UPDATE` triggers, or foreign
    /// keys need the original row (`OLD`) before applying assignments.
    fn needs_old_row(&self) -> bool {
        !self.indexes.is_empty()
            || self.constraints.has_child_fks
            || self.constraints.has_parent_fks
            || !self.constraints.on_update_ts_cols.is_empty()
            || self.trigger_host.as_ref().is_some_and(|h| {
                h.has_triggers(
                    &self.table,
                    crate::catalog::TriggerTiming::Before,
                    crate::catalog::TriggerEvent::Update,
                ) || h.has_triggers(
                    &self.table,
                    crate::catalog::TriggerTiming::After,
                    crate::catalog::TriggerEvent::Update,
                )
            })
    }

    /// True if this table has `BEFORE UPDATE` triggers (so NULL assignments to
    /// NOT NULL columns are deferred until `RowMutator::update_row`).
    fn has_before_update_triggers(&self) -> bool {
        self.trigger_host.as_ref().is_some_and(|h| {
            h.has_triggers(
                &self.table,
                crate::catalog::TriggerTiming::Before,
                crate::catalog::TriggerEvent::Update,
            )
        })
    }

    /// Emit the row mutation through [`RowMutator`] (triggers, PK/secondary-index
    /// locking & duplicate checks, constraints, and write-set emission).
    async fn emit_row_change(
        &mut self,
        old_key: Vec<u8>,
        old_row: &Row,
        row: &Row,
        row_version: Option<u64>,
    ) -> ExecutorResult<()> {
        let mut final_row = row.clone();
        if !self.constraints.on_update_ts_cols.is_empty() {
            let explicit_cols: Vec<usize> = self.assignments.iter().map(|(c, _)| c.index).collect();
            self.constraints.apply_on_update_timestamps(
                old_row,
                &mut final_row,
                &explicit_cols,
                &self.user_variables,
            );
        }
        let mutator = RowMutator::new(
            &self.table,
            &self.layout,
            &self.columns,
            &self.pk_column_indices,
            &self.indexes,
            Some(self.mvcc.as_ref()),
            self.trigger_host.as_ref(),
            &self.constraints,
        );
        let ctx = self.txn_context.as_mut().ok_or_else(|| {
            super::error::ExecutorError::Internal("UPDATE requires transaction context".to_string())
        })?;
        let outcome = mutator
            .update_row(
                old_key,
                old_row,
                final_row,
                row_version,
                None,
                self.ignore,
                self.ignore,
                ctx,
            )
            .await?;
        for (code, msg) in outcome.warnings {
            self.diagnostics.push(crate::sql::DiagnosticCondition {
                level: crate::sql::DiagnosticLevel::Warning,
                code,
                sqlstate: "01000".to_string(),
                message: msg,
            });
        }
        if outcome.updated {
            self.rows_updated += 1;
        }
        Ok(())
    }

    /// PointGet fast path: O(1) single-key lookup + update
    async fn next_point_get(&mut self) -> ExecutorResult<()> {
        let strict = StrictFlags::from_vars(&self.user_variables);
        let key_expr = self.key_value.as_ref().unwrap();
        let empty_row = Row::empty();
        let key_ctx = EvalCtx::with_strict(&empty_row, &self.params, &self.user_variables, strict);
        let key_datum = eval!(key_expr, &key_ctx)?;
        // In the key column's type. A value the column cannot hold is the
        // key of no row: nothing to change, and nothing to lock.
        let Some(key_datum) = super::key::for_point(key_datum, self.key_type.as_ref()) else {
            return Ok(());
        };
        let storage_key = self.layout.encode_pk(&[key_datum]);

        let ctx = self.txn_context.as_ref().ok_or_else(|| {
            super::error::ExecutorError::Internal("UPDATE requires transaction context".to_string())
        })?;

        // Read from MVCC storage first to get the stored OCC version (if the
        // row already exists in storage), then overlay this transaction's write
        // buffer via `with_own_change`:
        // - stored row + own update -> buffered bytes with `Some(stored_version)`
        // - own uncommitted insert (not yet in storage) -> buffered bytes with
        //   `None` version (no OCC version check at Raft apply)
        // - own delete -> `None`
        //
        // With row locking the row is locked first and then read as it
        // stands now: whoever held it before has finished, and what they
        // left is what this statement changes. If the key is only in this
        // transaction's write buffer, keep the record lock rather than
        // downgrading to a gap lock.
        let mut new_lock = false;
        let result = if ctx.locks_rows() {
            new_lock = ctx.lock_record(&storage_key, LockMode::Exclusive).await?;
            let current = self.mvcc.get_current(&storage_key).await?;
            if current.is_none() && !ctx.has_buffered_key(&storage_key) {
                // No such row. What is locked instead is its absence: the
                // gap it would be in, against inserts (REPEATABLE READ).
                // There is no row to hold a lock on.
                if ctx.locks_gaps() {
                    let (low, high) = self
                        .mvcc
                        .gap_around(
                            &storage_key,
                            &table_key_prefix(self.layout.id),
                            &table_key_end(self.layout.id),
                        )
                        .await?;
                    ctx.lock_gap(&low, &high);
                }
                if new_lock {
                    ctx.unlock_record(&storage_key);
                    new_lock = false;
                }
            }
            current
        } else {
            self.mvcc
                .get_with_version(&storage_key, &ctx.read_view)
                .await?
        };
        let result = ctx.with_own_change(&storage_key, result);

        if let Some((data, row_version)) = result {
            let mut row = self.layout.decode(&data)?;
            if let Some(filter) = &self.filter {
                let eval_ctx =
                    EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                let result = eval!(filter, &eval_ctx)?;
                if !result.as_bool().unwrap_or(false) {
                    if new_lock && !ctx.locks_gaps() {
                        ctx.unlock_record(&storage_key);
                    }
                    return Ok(());
                }
            }
            let old_row = if self.needs_old_row() {
                row.clone()
            } else {
                Row::empty()
            };
            let defer_not_null = self.has_before_update_triggers();
            let sql_mode = super::coerce::sql_mode_from_vars(&self.user_variables);
            for (col, expr) in &self.assignments {
                let eval_ctx =
                    EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                let new_value = eval!(expr, &eval_ctx)?;
                if new_value.is_null() && !col.nullable && !defer_not_null {
                    if sql_mode.is_strict() && !self.ignore {
                        return Err(super::error::ExecutorError::NullValue(format!(
                            "Column '{}' cannot be null",
                            col.name
                        )));
                    }
                    self.diagnostics.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Warning,
                        code: 1048,
                        sqlstate: "23000".to_string(),
                        message: format!("Column '{}' cannot be null", col.name),
                    });
                    row.set(
                        col.index,
                        super::coerce::implicit_default_for_resolved_column(col),
                    )?;
                    continue;
                }
                let coerced = super::coerce::coerce_for_column_def(
                    new_value,
                    col,
                    super::coerce::CoerceContext {
                        col_name: &col.name,
                        row_num: 1,
                        sql_mode,
                        ignore: self.ignore,
                    },
                )?;
                self.diagnostics.extend(coerced.diagnostics);
                row.set(col.index, coerced.value)?;
            }
            self.emit_row_change(storage_key, &old_row, &row, row_version)
                .await?;
        }

        Ok(())
    }

    /// Batched MultiGet fast path: deadlock-safe sorted locking + multi_get
    async fn next_multi_get(&mut self) -> ExecutorResult<()> {
        let strict = StrictFlags::from_vars(&self.user_variables);
        let empty_row = Row::empty();
        let key_ctx = EvalCtx::with_strict(&empty_row, &self.params, &self.user_variables, strict);

        let mut storage_keys = Vec::with_capacity(self.multi_keys.len());
        let mut tuple_vals = Vec::with_capacity(self.multi_key_types.len());
        for tuple_exprs in &self.multi_keys {
            tuple_vals.clear();
            let mut valid = true;
            for (expr, kt) in tuple_exprs.iter().zip(self.multi_key_types.iter()) {
                let d = eval!(expr, &key_ctx)?;
                match super::key::for_point(d, Some(kt)) {
                    Some(v) => tuple_vals.push(v),
                    None => {
                        valid = false;
                        break;
                    }
                }
            }
            if valid {
                storage_keys.push(self.layout.encode_pk(&tuple_vals));
            }
        }
        if storage_keys.is_empty() {
            return Ok(());
        }

        let ctx = self.txn_context.as_ref().ok_or_else(|| {
            super::error::ExecutorError::Internal("UPDATE requires transaction context".to_string())
        })?;
        let prefix = table_key_prefix(self.layout.id);
        let end = table_key_end(self.layout.id);
        let fetched = ctx
            .locked_multi_get_dml(&self.mvcc, &storage_keys, &prefix, &end)
            .await?;

        let mut matched_row_num: u64 = 0;
        for (storage_key, data, row_version, new_lock) in fetched {
            let mut row = self.layout.decode(&data)?;
            if let Some(filter) = &self.filter {
                let eval_ctx =
                    EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                if !eval!(filter, &eval_ctx)?.as_bool().unwrap_or(false) {
                    if let Some(ctx) = &self.txn_context {
                        if new_lock && !ctx.locks_gaps() {
                            ctx.unlock_record(&storage_key);
                        }
                    }
                    continue;
                }
            }
            matched_row_num += 1;
            let old_row = if self.needs_old_row() {
                row.clone()
            } else {
                Row::empty()
            };
            let defer_not_null = self.has_before_update_triggers();
            let sql_mode = super::coerce::sql_mode_from_vars(&self.user_variables);
            for (col, expr) in &self.assignments {
                let eval_ctx =
                    EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                let new_value = eval!(expr, &eval_ctx)?;
                if new_value.is_null() && !col.nullable && !defer_not_null {
                    if sql_mode.is_strict() && !self.ignore {
                        return Err(super::error::ExecutorError::NullValue(format!(
                            "Column '{}' cannot be null",
                            col.name
                        )));
                    }
                    self.diagnostics.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Warning,
                        code: 1048,
                        sqlstate: "23000".to_string(),
                        message: format!("Column '{}' cannot be null", col.name),
                    });
                    row.set(
                        col.index,
                        super::coerce::implicit_default_for_resolved_column(col),
                    )?;
                    continue;
                }
                let coerced = super::coerce::coerce_for_column_def(
                    new_value,
                    col,
                    super::coerce::CoerceContext {
                        col_name: &col.name,
                        row_num: matched_row_num,
                        sql_mode,
                        ignore: self.ignore,
                    },
                )?;
                self.diagnostics.extend(coerced.diagnostics);
                row.set(col.index, coerced.value)?;
            }
            self.emit_row_change(storage_key, &old_row, &row, row_version)
                .await?;
        }
        Ok(())
    }

    /// Full scan path: scan all rows in the table
    async fn next_full_scan(&mut self) -> ExecutorResult<()> {
        let strict = StrictFlags::from_vars(&self.user_variables);
        let prefix = table_key_prefix(self.layout.id);
        let end = table_key_end(self.layout.id);
        // The scan reads the whole table, so the whole table is what must
        // not gain rows until this transaction ends (REPEATABLE READ).
        // Locked before reading, so that nothing slips in between.
        if let Some(ctx) = &self.txn_context {
            if ctx.locks_gaps() {
                ctx.lock_gap(&prefix, &end);
            }
        }
        use crate::storage::DEFAULT_SCAN_CHUNK_BYTES;
        use std::collections::VecDeque;

        enum UpdateScanSource {
            Locking {
                raw: Box<dyn crate::storage::StorageScan>,
                extra_keys: VecDeque<Vec<u8>>,
                raw_done: bool,
            },
            Versioned {
                scan: crate::txn::MvccVersionedScan,
                own_buffered: VecDeque<(Vec<u8>, Vec<u8>)>,
                scan_done: bool,
            },
            Raw(Box<dyn crate::storage::StorageScan>),
        }

        let mut source = if let Some(ref ctx) = self.txn_context {
            if ctx.locks_rows() {
                let mut extra = ctx.keys_being_inserted_in(&prefix, &end);
                for (k, v) in ctx.get_buffered_for_range(&prefix, &end) {
                    if v.is_some() {
                        extra.push(k.clone());
                    }
                }
                extra.sort();
                extra.dedup();
                let raw = self
                    .mvcc
                    .inner()
                    .open_scan(Some(prefix.clone()), Some(end.clone()))
                    .await?;
                UpdateScanSource::Locking {
                    raw,
                    extra_keys: extra.into(),
                    raw_done: false,
                }
            } else {
                let own_buffered: VecDeque<(Vec<u8>, Vec<u8>)> = ctx
                    .get_buffered_for_range(&prefix, &end)
                    .into_iter()
                    .filter_map(|(k, v)| v.map(|val| (k.clone(), val.clone())))
                    .collect();
                UpdateScanSource::Versioned {
                    scan: self
                        .mvcc
                        .open_scan_with_versions(
                            Some(prefix.clone()),
                            Some(end.clone()),
                            ctx.read_view.clone(),
                        )
                        .await?,
                    own_buffered,
                    scan_done: false,
                }
            }
        } else {
            UpdateScanSource::Raw(
                self.mvcc
                    .inner()
                    .open_scan(Some(prefix.clone()), Some(end.clone()))
                    .await?,
            )
        };

        // Collect matching rows (with 1-based scanned row number and keys for later update)
        let mut matching: Vec<(u64, MatchedDmlRow)> = Vec::new();
        let early_limit = if self.order_by.is_empty() {
            self.limit
        } else {
            None
        };

        let mut scanned = 0usize;
        'scan: loop {
            if scanned > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            let chunk: Vec<(Vec<u8>, Vec<u8>, Option<u64>)> = match &mut source {
                UpdateScanSource::Locking {
                    raw,
                    extra_keys,
                    raw_done,
                } => {
                    let raw_chunk = if *raw_done {
                        Vec::new()
                    } else {
                        let c = raw.next_chunk(DEFAULT_SCAN_CHUNK_BYTES).await?;
                        if c.is_empty() {
                            *raw_done = true;
                        }
                        c
                    };
                    if raw_chunk.is_empty() && extra_keys.is_empty() {
                        Vec::new()
                    } else {
                        let mut merged = Vec::with_capacity(raw_chunk.len());
                        for (sk, _) in raw_chunk {
                            while let Some(ok) = extra_keys.front() {
                                match ok.cmp(&sk) {
                                    std::cmp::Ordering::Less => {
                                        merged.push((
                                            extra_keys.pop_front().unwrap(),
                                            Vec::new(),
                                            None,
                                        ));
                                    }
                                    std::cmp::Ordering::Equal => {
                                        extra_keys.pop_front();
                                        break;
                                    }
                                    std::cmp::Ordering::Greater => break,
                                }
                            }
                            merged.push((sk, Vec::new(), None));
                        }
                        if *raw_done {
                            while let Some(ok) = extra_keys.pop_front() {
                                merged.push((ok, Vec::new(), None));
                            }
                        }
                        merged
                    }
                }
                UpdateScanSource::Versioned {
                    scan,
                    own_buffered,
                    scan_done,
                } => {
                    let scan_chunk = if *scan_done {
                        Vec::new()
                    } else {
                        let c = scan.next_chunk(DEFAULT_SCAN_CHUNK_BYTES).await?;
                        if c.is_empty() {
                            *scan_done = true;
                        }
                        c
                    };
                    if scan_chunk.is_empty() && own_buffered.is_empty() {
                        Vec::new()
                    } else {
                        let mut merged = Vec::with_capacity(scan_chunk.len());
                        for (sk, sv, ver) in scan_chunk {
                            while let Some((bk, _)) = own_buffered.front() {
                                match bk.cmp(&sk) {
                                    std::cmp::Ordering::Less => {
                                        let (bk, bv) = own_buffered.pop_front().unwrap();
                                        merged.push((bk, bv, None));
                                    }
                                    std::cmp::Ordering::Equal => {
                                        own_buffered.pop_front();
                                        break;
                                    }
                                    std::cmp::Ordering::Greater => break,
                                }
                            }
                            merged.push((sk, sv, Some(ver)));
                        }
                        if *scan_done {
                            while let Some((bk, bv)) = own_buffered.pop_front() {
                                merged.push((bk, bv, None));
                            }
                        }
                        merged
                    }
                }
                UpdateScanSource::Raw(scan) => scan
                    .next_chunk(DEFAULT_SCAN_CHUNK_BYTES)
                    .await?
                    .into_iter()
                    .map(|(k, v)| (k, v, None))
                    .collect(),
            };
            if chunk.is_empty() {
                break;
            }

            for (key, value, row_version) in chunk {
                if scanned > 0 && scanned.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                    super::cancel::yield_checkpoint().await?;
                }
                scanned += 1;
                // Lock each row the scan passes, then look at it as it stands
                // now (it may have changed, or gone, while we waited).
                let mut new_lock = false;
                let (value, row_version) = match &self.txn_context {
                    Some(ctx) => {
                        let stored = if ctx.locks_rows() {
                            new_lock = ctx.lock_record(&key, LockMode::Exclusive).await?;
                            self.mvcc.get_current(&key).await?
                        } else {
                            row_version.map(|v| (value, v))
                        };
                        match ctx.with_own_change(&key, stored) {
                            Some(current) => current,
                            None => {
                                // Deleted: there is no row to keep a lock on.
                                if new_lock {
                                    ctx.unlock_record(&key);
                                }
                                continue;
                            }
                        }
                    }
                    None => (value, row_version),
                };
                let row = self.layout.decode(&value)?;
                if let Some(filter) = &self.filter {
                    let eval_ctx =
                        EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                    let result = eval!(filter, &eval_ctx)?;
                    if !result.as_bool().unwrap_or(false) {
                        // READ COMMITTED keeps locks only on the rows it
                        // changes. (REPEATABLE READ keeps every row it read as
                        // it was, so it keeps them all.)
                        if let Some(ctx) = &self.txn_context {
                            if new_lock && !ctx.locks_gaps() {
                                ctx.unlock_record(&key);
                            }
                        }
                        continue;
                    }
                }
                matching.push((scanned as u64, (key, value, row_version, row)));
                if early_limit.is_some_and(|lim| matching.len() >= lim) {
                    break 'scan;
                }
            }
        }

        self.apply_matched_rows(matching, strict).await
    }

    /// Index scan path: PRIMARY range/multi-range or any secondary index access path.
    async fn next_index_scan(&mut self) -> ExecutorResult<()> {
        let strict = StrictFlags::from_vars(&self.user_variables);
        let early_limit = if self.order_by.is_empty() {
            self.limit
        } else {
            None
        };
        let scan = self.index_scan.as_ref().unwrap();
        let matching: Vec<(u64, MatchedDmlRow)> = scan_index_for_dml(
            scan,
            &self.layout,
            self.filter.as_deref(),
            &self.params,
            &self.user_variables,
            &self.mvcc,
            self.txn_context.as_ref(),
            early_limit,
            strict,
        )
        .await?
        .into_iter()
        .enumerate()
        .map(|(i, m)| ((i + 1) as u64, m))
        .collect();
        self.apply_matched_rows(matching, strict).await
    }

    /// True when the full-scan fallback ran only because the physical planner
    /// skips index pushdown for leading `TIME`/`YEAR` key columns. In MySQL
    /// those statements execute via an index lookup/range scan, so warning
    /// row numbers count matched rows (`1..=N`) rather than table-scan position.
    fn filter_matches_skipped_temporal_index(&self) -> bool {
        let Some(filter) = self.filter.as_deref() else {
            return false;
        };
        let is_temporal_col = |col_idx: usize| {
            self.columns.get(col_idx).is_some_and(|c| {
                c.type_meta.is_year || c.type_meta.text_kind == crate::catalog::TextKind::Time
            })
        };
        let mut leading_cols: Vec<usize> = Vec::new();
        if let Some(&pk0) = self.pk_column_indices.first() {
            if is_temporal_col(pk0) {
                leading_cols.push(pk0);
            }
        }
        for idx in &self.indexes.indexes {
            if let Some(p0) = idx.parts.first() {
                if is_temporal_col(p0.col_idx) && !leading_cols.contains(&p0.col_idx) {
                    leading_cols.push(p0.col_idx);
                }
            }
        }
        if leading_cols.is_empty() {
            return false;
        }
        fn expr_references_any(expr: &ExecExpr, cols: &[usize]) -> bool {
            match expr {
                ExecExpr::Column(i) => cols.contains(i),
                ExecExpr::And(parts) | ExecExpr::Or(parts) => {
                    parts.iter().any(|p| expr_references_any(p, cols))
                }
                ExecExpr::BinaryOp { left, right, .. } => {
                    expr_references_any(left, cols) || expr_references_any(right, cols)
                }
                ExecExpr::Between { expr, .. }
                | ExecExpr::InDynamic { expr, .. }
                | ExecExpr::InPrepared { expr, .. }
                | ExecExpr::InParameterized { expr, .. } => expr_references_any(expr, cols),
                ExecExpr::Function { args, .. } => {
                    args.iter().any(|a| expr_references_any(a, cols))
                }
                ExecExpr::UnaryOp { expr, .. } | ExecExpr::Cast { expr, .. } => {
                    expr_references_any(expr, cols)
                }
                _ => false,
            }
        }
        expr_references_any(filter, &leading_cols)
    }

    /// Apply ORDER BY, LIMIT, assignments, and row/index updates to already-materialized
    /// matching rows (preventing Halloween revisits when modifying indexed columns or PK).
    async fn apply_matched_rows(
        &mut self,
        mut matching: Vec<(u64, MatchedDmlRow)>,
        strict: StrictFlags,
    ) -> ExecutorResult<()> {
        let has_order_by = !self.order_by.is_empty();
        let use_matched_row_num = self.filter_matches_skipped_temporal_index();
        // Apply ORDER BY if present — precompute sort keys to propagate eval errors
        if has_order_by {
            let order_by = &self.order_by;
            let user_vars = &self.user_variables;
            let mut sort_keys: Vec<Vec<Datum>> = Vec::with_capacity(matching.len());
            for (_, (_key, _val, _ver, row)) in &matching {
                let eval_ctx = EvalCtx::with_strict(row, &self.params, user_vars, strict);
                let mut keys = Vec::with_capacity(order_by.len());
                for (expr, _asc, _col) in order_by {
                    keys.push(eval!(expr, &eval_ctx)?);
                }
                sort_keys.push(keys);
            }
            let mut indices: Vec<usize> = (0..matching.len()).collect();
            indices.sort_by(|&ai, &bi| {
                for (i, (_expr, asc, col)) in order_by.iter().enumerate() {
                    let ord = sort_keys[ai][i].cmp_collated(&sort_keys[bi][i], *col);
                    let ord = if *asc { ord } else { ord.reverse() };
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            });
            matching = indices.into_iter().map(|i| matching[i].clone()).collect();
        }

        // Apply LIMIT if present
        if let Some(limit) = self.limit {
            matching.truncate(limit);
        }

        // Perform the updates
        let sql_mode = super::coerce::sql_mode_from_vars(&self.user_variables);
        for (row_idx, (scanned_row_num, (key, _value, row_version, mut row))) in
            matching.into_iter().enumerate()
        {
            let warn_row_num = if use_matched_row_num {
                (row_idx + 1) as u64
            } else {
                scanned_row_num
            };
            let old_row = if self.needs_old_row() {
                row.clone()
            } else {
                Row::empty()
            };
            let defer_not_null = self.has_before_update_triggers();
            for (col, expr) in &self.assignments {
                let eval_ctx =
                    EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                let new_value = eval!(expr, &eval_ctx)?;
                if new_value.is_null() && !col.nullable && !defer_not_null {
                    if sql_mode.is_strict() && !self.ignore {
                        return Err(super::error::ExecutorError::NullValue(format!(
                            "Column '{}' cannot be null",
                            col.name
                        )));
                    }
                    self.diagnostics.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Warning,
                        code: 1048,
                        sqlstate: "23000".to_string(),
                        message: format!("Column '{}' cannot be null", col.name),
                    });
                    row.set(
                        col.index,
                        super::coerce::implicit_default_for_resolved_column(col),
                    )?;
                    continue;
                }
                let coerced = super::coerce::coerce_for_column_def(
                    new_value,
                    col,
                    super::coerce::CoerceContext {
                        col_name: &col.name,
                        row_num: warn_row_num,
                        sql_mode,
                        ignore: self.ignore,
                    },
                )?;
                self.diagnostics.extend(coerced.diagnostics);
                row.set(col.index, coerced.value)?;
            }
            self.emit_row_change(key, &old_row, &row, row_version)
                .await?;
        }

        Ok(())
    }
}

#[async_trait]
impl Executor for Update {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows_updated = 0;
        self.diagnostics.clear();
        self.done = false;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.done {
            return Ok(());
        }

        // RAII guard: strict DML context cleared on drop (even on early return/error)
        let _strict_guard = super::eval::StrictDmlGuard::new(&self.user_variables);

        if matches!(
            self.filter.as_deref(),
            Some(ExecExpr::Literal(Datum::Bool(false)))
        ) {
            // Proven impossible WHERE: 0 rows updated, zero storage I/O.
        } else if self.key_value.is_some() {
            self.next_point_get().await?;
        } else if !self.multi_keys.is_empty() {
            self.next_multi_get().await?;
        } else if self.index_scan.is_some() {
            self.next_index_scan().await?;
        } else {
            self.next_full_scan().await?;
        }

        self.done = true;

        out.push(Row::new(vec![super::datum::Datum::Int(
            self.rows_updated as i64,
        )]));
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        Ok(())
    }

    fn take_diagnostics(&mut self) -> Vec<crate::sql::DiagnosticCondition> {
        std::mem::take(&mut self.diagnostics)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::executor::datum::Datum;
    use crate::executor::encoding::encode_pk_key;
    use crate::planner::logical::{BinaryOp, Literal};
    use crate::server::session::UserVariables;

    use crate::txn::TransactionManager;
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// A table ID for a test's table, from its name.
    fn tid(name: &str) -> crate::executor::encoding::TableId {
        crate::executor::encoding::TableId(
            name.bytes()
                .fold(5000, |id, byte| id * 31 + u64::from(byte)),
        )
    }

    /// How the tests' tables are stored: two columns, as created.
    fn layout(name: &str) -> crate::executor::rowcodec::TableLayout {
        crate::executor::rowcodec::TableLayout::numbered(tid(name), 2)
    }

    /// A row of one of the tests' tables, as it is stored.
    fn encode_row(row: &Row) -> Vec<u8> {
        crate::executor::rowcodec::encode(
            &crate::executor::rowcodec::RowShape::numbered(row.len()),
            row,
        )
        .unwrap()
    }

    fn empty_vars() -> UserVariables {
        Arc::new(RwLock::new(HashMap::new()))
    }

    #[tokio::test]
    async fn test_update() {
        use crate::executor::context::TransactionContext;
        use crate::txn::ReadView;

        let row1 = Row::new(vec![Datum::Int(1), Datum::String("alice".to_string())]);
        let row2 = Row::new(vec![Datum::Int(2), Datum::String("bob".to_string())]);

        let initial = vec![
            (
                encode_pk_key(tid("users"), &[Datum::Int(1)]),
                encode_row(&row1),
            ),
            (
                encode_pk_key(tid("users"), &[Datum::Int(2)]),
                encode_row(&row2),
            ),
        ];

        let storage = crate::storage::testing::engine_with(initial).await;
        let txn_manager = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(Arc::clone(&storage), txn_manager));

        // Update where id = 1
        let filter = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "users".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::Boolean,
        };

        let assignments = vec![(
            ResolvedColumn {
                table: "users".to_string(),
                name: "name".to_string(),
                index: 1,
                data_type: DataType::Varchar(100),
                nullable: true,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            },
            ResolvedExpr::Literal(Literal::String("alice_updated".to_string())),
        )];

        // Provide transaction context (required for Raft-as-WAL)
        let txn_context = TransactionContext::new(1, ReadView::default());
        let mut written = txn_context.clone();
        let mut update = Update::new(UpdateParams {
            table: "users".into(),
            layout: layout("users"),
            assignments,
            filter: Some(filter),
            key_value: None,
            key_type: None,
            order_by: vec![],
            limit: None,
            pk_column_indices: vec![0], // id is PK at index 0
            mvcc,
            txn_context: Some(txn_context),
            user_variables: empty_vars(),
        });
        update.open().await.unwrap();

        let result = crate::executor::collect_rows(&mut update)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(result.get(0).unwrap().as_int(), Some(1)); // 1 row updated

        update.close().await.unwrap();

        // Verify changes were collected (data written via Raft apply, not directly)
        let changes = written.take_changes();
        assert_eq!(changes.len(), 1);
        // Non-PK update: single Update change at same key
        assert_eq!(changes[0].op, crate::raft::ChangeOp::Update);
    }

    #[tokio::test]
    async fn test_update_pk_column_recomputes_key() {
        use crate::executor::context::TransactionContext;
        use crate::raft::ChangeOp;
        use crate::txn::ReadView;

        // Setup: row with id=1 (PK), name="alice"
        let row1 = Row::new(vec![Datum::Int(1), Datum::String("alice".to_string())]);

        let initial = vec![(
            encode_pk_key(tid("users"), &[Datum::Int(1)]),
            encode_row(&row1),
        )];

        let storage = crate::storage::testing::engine_with(initial).await;
        let txn_manager = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(Arc::clone(&storage), txn_manager));

        // UPDATE users SET id = 10 WHERE id = 1  (PK change!)
        let filter = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "users".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::Boolean,
        };

        let assignments = vec![(
            ResolvedColumn {
                table: "users".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            },
            ResolvedExpr::Literal(Literal::Integer(10)),
        )];

        let txn_context = TransactionContext::new(1, ReadView::default());
        let mut written = txn_context.clone();
        let mut update = Update::new(UpdateParams {
            table: "users".into(),
            layout: layout("users"),
            assignments,
            filter: Some(filter),
            key_value: None,
            key_type: None,
            order_by: vec![],
            limit: None,
            pk_column_indices: vec![0], // id is PK at index 0
            mvcc,
            txn_context: Some(txn_context),
            user_variables: empty_vars(),
        });
        update.open().await.unwrap();

        let result = crate::executor::collect_rows(&mut update)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(result.get(0).unwrap().as_int(), Some(1)); // 1 row updated

        update.close().await.unwrap();

        let changes = written.take_changes();
        // PK changed: should produce DELETE(old_key) + INSERT(new_key) = 2 changes
        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0].op, ChangeOp::Delete);
        assert_eq!(
            changes[0].key,
            encode_pk_key(tid("users"), &[Datum::Int(1)])
        );
        assert_eq!(changes[1].op, ChangeOp::Insert);
        assert_eq!(
            changes[1].key,
            encode_pk_key(tid("users"), &[Datum::Int(10)])
        );
    }
}
