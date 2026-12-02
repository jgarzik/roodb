//! Update executor
//!
//! Updates rows in a table that match a filter with MVCC support.

use super::rowcodec::TableLayout;
use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::logical::{ResolvedColumn, ResolvedExpr};
use crate::raft::RowChange;
use crate::txn::{LockMode, MvccStorage};

use crate::server::session::UserVariables;

use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::{encode_pk_key, table_key_end, table_key_prefix};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{empty_params, evaluate, EvalCtx, ExecExpr};
use super::index_maint::{
    format_pk_duplicate_values, lock_and_check_indexes, maintain_indexes, TableIndexes,
    UniqueCheckOutcome,
};
use super::index_scan::{scan_index_for_dml, CompiledDmlIndexScan, MatchedDmlRow};
use super::row::Row;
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
    order_by: Vec<(Arc<ExecExpr>, bool)>,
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
    pub order_by: Vec<(Arc<ExecExpr>, bool)>,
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
                .map(|(e, asc)| (ExecExpr::compile_arc(e), *asc))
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
        }
    }

    /// Attach maintained secondary indexes for this table.
    #[must_use]
    pub fn with_indexes(mut self, indexes: TableIndexes) -> Self {
        self.indexes = indexes;
        self
    }
}

impl Update {
    /// Emit the correct Raft changes for an updated row.
    ///
    /// If a PK column was modified, the storage key changes:
    /// we must delete the old key and insert at the new key.
    /// Otherwise, emit a normal update at the same key.
    async fn emit_row_change(
        &mut self,
        old_key: Vec<u8>,
        old_row: &Row,
        row: &Row,
        row_version: Option<u64>,
    ) -> ExecutorResult<()> {
        let new_value = self.layout.encode(row)?;

        // Compute new PK-based key from updated row values
        let new_key = if !self.pk_column_indices.is_empty() {
            let pk_values: Vec<_> = self
                .pk_column_indices
                .iter()
                .map(|&idx| row.get(idx).unwrap().clone())
                .collect();
            encode_pk_key(self.layout.id, &pk_values)
        } else {
            old_key.clone()
        };

        let ctx = self.txn_context.as_mut().ok_or_else(|| {
            super::error::ExecutorError::Internal("UPDATE requires transaction context".to_string())
        })?;

        if new_key != old_key {
            // PK changed: the row moves to a new key, which is an insert
            // there. Lock the place as an insert does, then see whether it
            // is taken.
            let locked = ctx.locks_rows();
            let new_pk_lock = if locked {
                ctx.lock_for_insert(&new_key, true).await?
            } else {
                false
            };
            let taken = ctx.has_buffered_key(&new_key)
                || (locked
                    && !ctx.is_buffered_deleted(&new_key)
                    && self.mvcc.get_current(&new_key).await?.is_some());
            if taken {
                if new_pk_lock {
                    ctx.unlock_record(&new_key);
                }
                return Err(super::error::ExecutorError::DuplicateKey(format!(
                    "Duplicate entry '{}' for key '{}.PRIMARY'",
                    format_pk_duplicate_values(&self.pk_column_indices, row),
                    self.table
                )));
            }
            match lock_and_check_indexes(
                &self.indexes,
                Some((&old_key, old_row)),
                (&new_key, row),
                Some(self.mvcc.as_ref()),
                ctx,
            )
            .await
            {
                Ok(UniqueCheckOutcome::Ok) => {}
                Ok(UniqueCheckOutcome::Duplicate(msg)) => {
                    if new_pk_lock {
                        ctx.unlock_record(&new_key);
                    }
                    return Err(super::error::ExecutorError::DuplicateKey(msg));
                }
                Err(e) => {
                    if new_pk_lock {
                        ctx.unlock_record(&new_key);
                    }
                    return Err(e);
                }
            }
            // Delete old key, insert at new key
            let del = match row_version {
                Some(v) => RowChange::delete_with_version(old_key.clone(), v),
                None => RowChange::delete(old_key.clone()),
            };
            ctx.add_change(del);
            ctx.buffer_delete(old_key.clone());
            ctx.add_change(RowChange::insert(new_key.clone(), new_value.clone()));
            maintain_indexes(
                &self.indexes,
                Some((&old_key, old_row)),
                Some((&new_key, row)),
                ctx,
            );
            ctx.buffer_write(new_key, new_value);
        } else {
            // Same key: lock/check all moved secondary index entries before emitting changes.
            if let UniqueCheckOutcome::Duplicate(msg) = lock_and_check_indexes(
                &self.indexes,
                Some((&old_key, old_row)),
                (&old_key, row),
                Some(self.mvcc.as_ref()),
                ctx,
            )
            .await?
            {
                return Err(super::error::ExecutorError::DuplicateKey(msg));
            }
            // Normal update
            let upd = match row_version {
                Some(v) => RowChange::update_with_version(old_key.clone(), new_value.clone(), v),
                None => RowChange::update(old_key.clone(), new_value.clone()),
            };
            ctx.add_change(upd);
            maintain_indexes(
                &self.indexes,
                Some((&old_key, old_row)),
                Some((&old_key, row)),
                ctx,
            );
            ctx.buffer_write(old_key, new_value);
        }

        self.rows_updated += 1;
        Ok(())
    }

    /// PointGet fast path: O(1) single-key lookup + update
    async fn next_point_get(&mut self) -> ExecutorResult<()> {
        let strict = StrictFlags::from_vars(&self.user_variables);
        let key_expr = self.key_value.as_ref().unwrap();
        let empty_row = Row::empty();
        let key_ctx = EvalCtx::with_strict(&empty_row, &self.params, &self.user_variables, strict);
        let key_datum = evaluate(key_expr, &key_ctx)?;
        // In the key column's type. A value the column cannot hold is the
        // key of no row: nothing to change, and nothing to lock.
        let Some(key_datum) = super::key::for_point(key_datum, self.key_type.as_ref()) else {
            return Ok(());
        };
        let storage_key = encode_pk_key(self.layout.id, &[key_datum]);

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
                let result = evaluate(filter, &eval_ctx)?;
                if !result.as_bool().unwrap_or(false) {
                    if new_lock && !ctx.locks_gaps() {
                        ctx.unlock_record(&storage_key);
                    }
                    return Ok(());
                }
            }
            let old_row = if self.indexes.is_empty() {
                Row::empty()
            } else {
                row.clone()
            };
            for (col, expr) in &self.assignments {
                let eval_ctx =
                    EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                let mut new_value = evaluate(expr, &eval_ctx)?;
                if new_value.is_null() && !col.nullable {
                    new_value = super::datum::Datum::default_for_type(&col.data_type);
                }
                new_value = super::eval::coerce_to_column_type(new_value, &col.data_type)?;
                row.set(col.index, new_value)?;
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
                let d = evaluate(expr, &key_ctx)?;
                match super::key::for_point(d, Some(kt)) {
                    Some(v) => tuple_vals.push(v),
                    None => {
                        valid = false;
                        break;
                    }
                }
            }
            if valid {
                storage_keys.push(encode_pk_key(self.layout.id, &tuple_vals));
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

        for (storage_key, data, row_version, new_lock) in fetched {
            let mut row = self.layout.decode(&data)?;
            if let Some(filter) = &self.filter {
                let eval_ctx =
                    EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                if !evaluate(filter, &eval_ctx)?.as_bool().unwrap_or(false) {
                    if let Some(ctx) = &self.txn_context {
                        if new_lock && !ctx.locks_gaps() {
                            ctx.unlock_record(&storage_key);
                        }
                    }
                    continue;
                }
            }
            let old_row = if self.indexes.is_empty() {
                Row::empty()
            } else {
                row.clone()
            };
            for (col, expr) in &self.assignments {
                let eval_ctx =
                    EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                let mut new_value = evaluate(expr, &eval_ctx)?;
                if new_value.is_null() && !col.nullable {
                    new_value = super::datum::Datum::default_for_type(&col.data_type);
                }
                new_value = super::eval::coerce_to_column_type(new_value, &col.data_type)?;
                row.set(col.index, new_value)?;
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

        // Collect matching rows (with keys for later update), streaming storage chunks
        type MatchedUpdateRow = (Vec<u8>, Vec<u8>, Option<u64>, Row);
        let mut matching: Vec<MatchedUpdateRow> = Vec::new();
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
                    let result = evaluate(filter, &eval_ctx)?;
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
                matching.push((key, value, row_version, row));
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
        let matching = scan_index_for_dml(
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
        .await?;
        self.apply_matched_rows(matching, strict).await
    }

    /// Apply ORDER BY, LIMIT, assignments, and row/index updates to already-materialized
    /// matching rows (preventing Halloween revisits when modifying indexed columns or PK).
    async fn apply_matched_rows(
        &mut self,
        mut matching: Vec<MatchedDmlRow>,
        strict: StrictFlags,
    ) -> ExecutorResult<()> {
        // Apply ORDER BY if present — precompute sort keys to propagate eval errors
        if !self.order_by.is_empty() {
            let order_by = &self.order_by;
            let user_vars = &self.user_variables;
            let mut sort_keys: Vec<Vec<Datum>> = Vec::with_capacity(matching.len());
            for (_key, _val, _ver, row) in &matching {
                let eval_ctx = EvalCtx::with_strict(row, &self.params, user_vars, strict);
                let mut keys = Vec::with_capacity(order_by.len());
                for (expr, _asc) in order_by {
                    keys.push(evaluate(expr, &eval_ctx)?);
                }
                sort_keys.push(keys);
            }
            let mut indices: Vec<usize> = (0..matching.len()).collect();
            indices.sort_by(|&ai, &bi| {
                for (i, (_expr, asc)) in order_by.iter().enumerate() {
                    let ord = sort_keys[ai][i]
                        .partial_cmp(&sort_keys[bi][i])
                        .unwrap_or(std::cmp::Ordering::Equal);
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
        for (key, _value, row_version, mut row) in matching {
            let old_row = if self.indexes.is_empty() {
                Row::empty()
            } else {
                row.clone()
            };
            for (col, expr) in &self.assignments {
                let eval_ctx =
                    EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                let mut new_value = evaluate(expr, &eval_ctx)?;
                if new_value.is_null() && !col.nullable {
                    new_value = super::datum::Datum::default_for_type(&col.data_type);
                }
                new_value = super::eval::coerce_to_column_type(new_value, &col.data_type)?;
                row.set(col.index, new_value)?;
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

    fn take_changes(&mut self) -> Vec<RowChange> {
        self.txn_context
            .as_mut()
            .map(|ctx| ctx.take_changes())
            .unwrap_or_default()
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
    use crate::storage::traits::{KeyValue, WriteOp};
    use crate::storage::{StorageEngine, StorageResult};
    use crate::txn::TransactionManager;
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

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

    struct MockStorage {
        data: Mutex<Vec<KeyValue>>,
    }

    impl MockStorage {
        fn new(initial: Vec<KeyValue>) -> Self {
            MockStorage {
                data: Mutex::new(initial),
            }
        }
    }

    #[async_trait::async_trait]
    impl StorageEngine for MockStorage {
        async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            let data = self.data.lock().unwrap();
            Ok(data.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone()))
        }

        async fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
            let mut data = self.data.lock().unwrap();
            // Update existing or append
            if let Some(entry) = data.iter_mut().find(|(k, _)| k == key) {
                entry.1 = value.to_vec();
            } else {
                data.push((key.to_vec(), value.to_vec()));
            }
            Ok(())
        }

        async fn delete(&self, key: &[u8]) -> StorageResult<()> {
            let mut data = self.data.lock().unwrap();
            data.retain(|(k, _)| k != key);
            Ok(())
        }

        async fn get_durable(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            self.get(key).await
        }

        async fn write_batch(&self, batch: Vec<WriteOp>) -> StorageResult<()> {
            for write in batch {
                match write {
                    WriteOp::Put(key, value) => self.put(&key, &value).await?,
                    WriteOp::Delete(key) => self.delete(&key).await?,
                    WriteOp::ForgetRange { start, end } => {
                        let mut data = self.data.lock().unwrap();
                        data.retain(|(k, _)| *k < start || *k >= end);
                    }
                }
            }
            Ok(())
        }

        async fn scan(
            &self,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
        ) -> StorageResult<Vec<KeyValue>> {
            let data = self.data.lock().unwrap();
            let filtered: Vec<_> = data
                .iter()
                .filter(|(k, _)| {
                    let after_start = start.is_none_or(|s| k.as_slice() >= s);
                    let before_end = end.is_none_or(|e| k.as_slice() < e);
                    after_start && before_end
                })
                .cloned()
                .collect();
            Ok(filtered)
        }

        async fn flush(&self) -> StorageResult<()> {
            Ok(())
        }

        async fn close(&self) -> StorageResult<()> {
            Ok(())
        }
    }

    /// Encode data with MVCC header for test fixtures
    fn encode_with_mvcc_header(txn_id: u64, data: &[u8]) -> Vec<u8> {
        let mut result = Vec::with_capacity(17 + data.len());
        result.extend_from_slice(&txn_id.to_le_bytes()); // DB_TRX_ID
        result.extend_from_slice(&0u64.to_le_bytes()); // DB_ROLL_PTR
        result.push(0); // deleted flag
        result.extend_from_slice(data);
        result
    }

    #[tokio::test]
    async fn test_update() {
        use crate::executor::context::TransactionContext;
        use crate::txn::ReadView;

        // Setup initial data with MVCC headers (txn_id=0 = committed)
        let row1 = Row::new(vec![Datum::Int(1), Datum::String("alice".to_string())]);
        let row2 = Row::new(vec![Datum::Int(2), Datum::String("bob".to_string())]);

        let initial = vec![
            (
                encode_pk_key(tid("users"), &[Datum::Int(1)]),
                encode_with_mvcc_header(0, &encode_row(&row1)),
            ),
            (
                encode_pk_key(tid("users"), &[Datum::Int(2)]),
                encode_with_mvcc_header(0, &encode_row(&row2)),
            ),
        ];

        let storage = Arc::new(MockStorage::new(initial));
        let txn_manager = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(
            storage.clone() as Arc<dyn StorageEngine>,
            txn_manager,
        ));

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
            },
            ResolvedExpr::Literal(Literal::String("alice_updated".to_string())),
        )];

        // Provide transaction context (required for Raft-as-WAL)
        let txn_context = TransactionContext::new(1, ReadView::default());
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
        let changes = update.take_changes();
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
            encode_with_mvcc_header(0, &encode_row(&row1)),
        )];

        let storage = Arc::new(MockStorage::new(initial));
        let txn_manager = Arc::new(TransactionManager::new());
        let mvcc = Arc::new(MvccStorage::new(
            storage.clone() as Arc<dyn StorageEngine>,
            txn_manager,
        ));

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
            },
            ResolvedExpr::Literal(Literal::Integer(10)),
        )];

        let txn_context = TransactionContext::new(1, ReadView::default());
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

        let changes = update.take_changes();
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
