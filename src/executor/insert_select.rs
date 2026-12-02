//! INSERT ... SELECT executor
//!
//! Reads rows from a source query executor and inserts them into a table.

use std::sync::Arc;

use super::rowcodec::TableLayout;
use async_trait::async_trait;

use crate::planner::logical::ResolvedColumn;
use crate::raft::RowChange;
use crate::server::session::UserVariables;
use crate::sql::resolver::parse_default_value;
use crate::storage::row_id::allocate_row_id_batch;

use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::{encode_pk_key, encode_row_key};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{empty_params, ExecExpr};
use super::index_maint::{
    find_unique_conflicts, format_pk_duplicate_values, lock_and_check_indexes, maintain_indexes,
    TableIndexes, UniqueCheckOutcome,
};
use super::insert::execute_odku;
use super::row::Row;
use super::Executor;

/// INSERT ... SELECT executor
pub struct InsertSelect {
    /// Table name
    table: crate::catalog::TableName,
    /// The table's ID: what its keys begin with
    layout: TableLayout,
    /// Target columns (always ALL table columns)
    columns: Vec<ResolvedColumn>,
    /// Source query executor
    source: Box<dyn Executor>,
    /// Transaction context (for MVCC versioning)
    txn_context: Option<TransactionContext>,
    /// Number of rows inserted
    rows_inserted: u64,
    /// Whether execution is complete
    done: bool,
    /// Column indices that are auto_increment
    auto_increment_indices: Vec<usize>,
    /// Last auto-generated ID (for LAST_INSERT_ID)
    last_insert_id: u64,
    /// Primary key column indices (for PK-based storage keys)
    pk_column_indices: Vec<usize>,
    /// Maps source column index → target column index for partial column lists.
    /// None when all columns are targeted (1:1 positional mapping).
    column_map: Option<Vec<usize>>,
    /// Precomputed: which target column indices are covered by column_map.
    /// Used to apply defaults for unmapped columns without per-row allocation.
    mapped_targets: std::collections::HashSet<usize>,
    /// IGNORE modifier — suppress errors, skip bad rows
    ignore: bool,
    /// REPLACE semantics — delete conflicting PK/UNIQUE rows before insert
    replace: bool,
    /// ON DUPLICATE KEY UPDATE assignments: (column_index, compiled_expr)
    on_duplicate: Vec<(usize, Arc<ExecExpr>)>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// User variables (for strict mode and LAST_INSERT_ID(expr))
    user_variables: UserVariables,
    /// Storage, for the table's AUTO_INCREMENT counter (None when run
    /// without a server).
    mvcc: Option<std::sync::Arc<crate::txn::MvccStorage>>,
    /// Maintained secondary indexes on this table
    indexes: TableIndexes,
}

impl InsertSelect {
    /// Create a new INSERT ... SELECT executor
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table: crate::catalog::TableName,
        layout: TableLayout,
        columns: Vec<ResolvedColumn>,
        source: Box<dyn Executor>,
        txn_context: Option<TransactionContext>,
        auto_increment_indices: Vec<usize>,
        pk_column_indices: Vec<usize>,
        column_map: Option<Vec<usize>>,
        ignore: bool,
        mvcc: Option<std::sync::Arc<crate::txn::MvccStorage>>,
    ) -> Self {
        let mapped_targets: std::collections::HashSet<usize> = column_map
            .as_ref()
            .map(|m| m.iter().copied().collect())
            .unwrap_or_default();
        InsertSelect {
            table,
            layout,
            columns,
            source,
            txn_context,
            rows_inserted: 0,
            done: false,
            auto_increment_indices,
            last_insert_id: 0,
            pk_column_indices,
            column_map,
            mapped_targets,
            ignore,
            replace: false,
            on_duplicate: Vec::new(),
            params: empty_params(),
            user_variables: std::sync::Arc::new(parking_lot::RwLock::new(
                std::collections::HashMap::new(),
            )),
            mvcc,
            indexes: TableIndexes::default(),
        }
    }

    /// Enable REPLACE semantics (delete conflicting PK and UNIQUE rows before insert).
    #[must_use]
    pub fn with_replace(mut self, replace: bool) -> Self {
        self.replace = replace;
        self
    }

    /// Attach `ON DUPLICATE KEY UPDATE` assignments, parameters, and session variables.
    #[must_use]
    pub fn with_on_duplicate(
        mut self,
        on_duplicate: Vec<(usize, Arc<ExecExpr>)>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        self.on_duplicate = on_duplicate;
        self.params = params;
        self.user_variables = user_variables;
        self
    }

    /// Attach maintained secondary indexes for this table.
    #[must_use]
    pub fn with_indexes(mut self, indexes: TableIndexes) -> Self {
        self.indexes = indexes;
        self
    }

    async fn apply_source_row(
        &mut self,
        source_row: Row,
        strict: StrictFlags,
    ) -> ExecutorResult<()> {
        // Build a full-width row with NULLs for all table columns
        let mut datums: Vec<Datum> = vec![Datum::Null; self.columns.len()];

        if let Some(ref col_map) = self.column_map {
            // Partial column list: map source values to target positions
            for (src_idx, &target_idx) in col_map.iter().enumerate() {
                let d = if src_idx < source_row.len() {
                    source_row.get(src_idx).cloned().unwrap_or(Datum::Null)
                } else {
                    Datum::Null
                };
                if target_idx < self.columns.len() {
                    datums[target_idx] =
                        super::eval::coerce_to_column_type(d, &self.columns[target_idx].data_type)?;
                }
            }
        } else {
            // All columns targeted: 1:1 positional mapping
            for (col_idx, col) in self.columns.iter().enumerate() {
                let d = if col_idx < source_row.len() {
                    source_row.get(col_idx).cloned().unwrap_or(Datum::Null)
                } else {
                    Datum::Null
                };
                datums[col_idx] = super::eval::coerce_to_column_type(d, &col.data_type)?;
            }
        }

        // Apply column DEFAULT values for unmapped columns that are still NULL.
        if self.column_map.is_some() {
            for (col_idx, datum) in datums.iter_mut().enumerate() {
                if !self.mapped_targets.contains(&col_idx)
                    && datum.is_null()
                    && col_idx < self.columns.len()
                {
                    if let Some(ref default_expr) = self.columns[col_idx].default_value {
                        let lit = parse_default_value(default_expr);
                        *datum = Datum::from_literal(&lit);
                    }
                }
            }
        }

        // Allocate a generated row ID only when rows need one (no PK, or
        // storage-less unit tests exercising AUTO_INCREMENT).
        let needs_row_id = self.pk_column_indices.is_empty()
            || (self.mvcc.is_none() && !self.auto_increment_indices.is_empty());
        let row_id = if needs_row_id {
            allocate_row_id_batch(1)
        } else {
            0
        };

        // AUTO_INCREMENT: NULL and 0 ask for the table's next value; a value
        // given moves the counter.
        let mut auto_next: Option<u64> = None;
        let mut generated_auto_id: Option<u64> = None;
        for &idx in &self.auto_increment_indices {
            if idx >= datums.len() {
                continue;
            }
            if datums[idx].is_null() || matches!(datums[idx], Datum::Int(0) | Datum::UnsignedInt(0))
            {
                let value = match &self.mvcc {
                    Some(mvcc) => mvcc.take_auto_increment(self.layout.id).await?,
                    None => row_id & 0x0000_FFFF_FFFF_FFFF,
                };
                let is_u64 = self
                    .columns
                    .get(idx)
                    .is_some_and(|c| c.data_type == crate::catalog::DataType::BigIntUnsigned);
                datums[idx] = if is_u64 {
                    Datum::UnsignedInt(value)
                } else {
                    Datum::Int(value as i64)
                };
                if generated_auto_id.is_none() {
                    generated_auto_id = Some(value);
                }
                auto_next = Some(value.saturating_add(1));
            } else {
                let given = match datums[idx] {
                    Datum::Int(g) if g > 0 => Some(g as u64),
                    Datum::UnsignedInt(g) if g > 0 => Some(g),
                    _ => None,
                };
                if let Some(given) = given {
                    if let Some(mvcc) = &self.mvcc {
                        mvcc.observe_auto_increment(self.layout.id, given).await?;
                    }
                    auto_next = Some(given.saturating_add(1));
                }
            }
        }

        // Validate NOT NULL constraints
        for (col_idx, datum) in datums.iter_mut().enumerate() {
            if col_idx < self.columns.len() && !self.columns[col_idx].nullable && datum.is_null() {
                if self.ignore {
                    *datum = if let Some(ref default_expr) = self.columns[col_idx].default_value {
                        Datum::from_literal(&parse_default_value(default_expr))
                    } else {
                        Datum::default_for_type(&self.columns[col_idx].data_type)
                    };
                } else {
                    return Err(super::error::ExecutorError::NullValue(format!(
                        "Column '{}' cannot be null",
                        self.columns[col_idx].name
                    )));
                }
            }
        }

        let row = Row::new(datums);

        // Build storage key
        let key = if !self.pk_column_indices.is_empty() {
            let pk_values: Vec<_> = self
                .pk_column_indices
                .iter()
                .map(|&idx| row.get(idx).unwrap().clone())
                .collect();
            encode_pk_key(self.layout.id, &pk_values)
        } else {
            encode_row_key(self.layout.id, row_id)
        };
        let value = self.layout.encode(&row)?;

        let ctx = self.txn_context.as_mut().ok_or_else(|| {
            super::error::ExecutorError::Internal("INSERT requires transaction context".to_string())
        })?;

        let locked = !self.pk_column_indices.is_empty() && ctx.locks_rows();
        let pk_new_lock = if ctx.locks_rows() {
            ctx.lock_for_insert(&key, locked).await?
        } else {
            false
        };

        if self.replace {
            let pk_key_opt = (!self.pk_column_indices.is_empty()).then_some(key.as_slice());
            let conflicts = find_unique_conflicts(
                pk_key_opt,
                &self.indexes,
                &self.layout,
                &row,
                self.mvcc.as_deref(),
                ctx,
                false,
            )
            .await?;
            for conflict in conflicts {
                ctx.add_change(RowChange::delete(conflict.row_key.clone()));
                maintain_indexes(
                    &self.indexes,
                    Some((&conflict.row_key, &conflict.row)),
                    None,
                    ctx,
                );
                ctx.buffer_delete(conflict.row_key);
                self.rows_inserted += 1;
            }
        } else if !self.on_duplicate.is_empty() {
            let pk_key_opt = (!self.pk_column_indices.is_empty()).then_some(key.as_slice());
            let conflicts = find_unique_conflicts(
                pk_key_opt,
                &self.indexes,
                &self.layout,
                &row,
                self.mvcc.as_deref(),
                ctx,
                true,
            )
            .await?;
            if let Some(conflict) = conflicts.into_iter().next() {
                let outcome = execute_odku(
                    &self.table,
                    &self.layout,
                    &self.columns,
                    &self.pk_column_indices,
                    &self.auto_increment_indices,
                    &self.indexes,
                    &self.on_duplicate,
                    &self.params,
                    &self.user_variables,
                    strict,
                    self.ignore,
                    conflict,
                    &row,
                    pk_key_opt,
                    self.mvcc.as_deref(),
                    ctx,
                )
                .await?;
                if pk_new_lock && !ctx.locks_gaps() && !ctx.has_buffered_key(&key) {
                    ctx.unlock_record(&key);
                }
                if let Some(explicit_id) = outcome.explicit_last_insert_id {
                    self.last_insert_id = explicit_id;
                }
                self.rows_inserted += outcome.affected_rows;
                return Ok(());
            }
        } else {
            // Duplicate check against intra-batch buffer and existing storage
            // (prevents INSERT IGNORE from emitting orphan secondary index entries).
            let is_duplicate = if !self.pk_column_indices.is_empty() {
                if ctx.has_buffered_key(&key) {
                    true
                } else if ctx.is_buffered_deleted(&key) {
                    false
                } else if locked || self.ignore {
                    match &self.mvcc {
                        Some(mvcc) => mvcc.get_current(&key).await?.is_some(),
                        None => false,
                    }
                } else {
                    false
                }
            } else {
                false
            };
            if is_duplicate {
                if pk_new_lock {
                    ctx.unlock_record(&key);
                }
                if self.ignore {
                    return Ok(());
                }
                return Err(super::error::ExecutorError::DuplicateKey(format!(
                    "Duplicate entry '{}' for key '{}.PRIMARY'",
                    format_pk_duplicate_values(&self.pk_column_indices, &row),
                    self.table
                )));
            }
        }

        match lock_and_check_indexes(&self.indexes, None, (&key, &row), self.mvcc.as_deref(), ctx)
            .await
        {
            Ok(UniqueCheckOutcome::Ok) => {}
            Ok(UniqueCheckOutcome::Duplicate(msg)) => {
                if pk_new_lock {
                    ctx.unlock_record(&key);
                }
                if self.ignore {
                    return Ok(());
                }
                return Err(super::error::ExecutorError::DuplicateKey(msg));
            }
            Err(e) => {
                if pk_new_lock {
                    ctx.unlock_record(&key);
                }
                return Err(e);
            }
        }

        ctx.add_change(RowChange::insert(key.clone(), value.clone()).with_auto_inc(auto_next));
        maintain_indexes(&self.indexes, None, Some((&key, &row)), ctx);
        ctx.buffer_write(key, value);
        if let Some(id) = generated_auto_id {
            if self.last_insert_id == 0 {
                self.last_insert_id = id;
            }
        }
        self.rows_inserted += 1;
        Ok(())
    }
}

#[async_trait]
impl Executor for InsertSelect {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows_inserted = 0;
        self.done = false;
        self.source.open().await
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.done {
            return Ok(());
        }

        let _strict_guard = super::eval::StrictDmlGuard::new(&self.user_variables);
        let strict = StrictFlags::from_vars(&self.user_variables);

        if self.replace || !self.on_duplicate.is_empty() {
            // Materialize source rows before mutating to prevent Halloween
            // hazards when REPLACE / ODKU ... SELECT reads from the target table.
            let mut buffered = Vec::new();
            let mut src_batch = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
            let mut batches = 0usize;
            loop {
                if batches > 0 {
                    super::cancel::yield_checkpoint().await?;
                }
                src_batch.clear();
                self.source.next_batch(&mut src_batch).await?;
                if src_batch.is_empty() {
                    break;
                }
                batches += 1;
                buffered.append(&mut src_batch);
            }
            for (idx, source_row) in buffered.into_iter().enumerate() {
                if idx > 0 && idx.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                    super::cancel::yield_checkpoint().await?;
                }
                self.apply_source_row(source_row, strict).await?;
            }
        } else {
            // Stream rows from source in batches with cooperative yielding
            let mut src_batch = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
            let mut batches = 0usize;
            loop {
                if batches > 0 {
                    super::cancel::yield_checkpoint().await?;
                }
                src_batch.clear();
                self.source.next_batch(&mut src_batch).await?;
                if src_batch.is_empty() {
                    break;
                }
                batches += 1;
                for source_row in src_batch.drain(..) {
                    self.apply_source_row(source_row, strict).await?;
                }
            }
        }

        self.done = true;

        out.push(Row::new(vec![
            Datum::Int(self.rows_inserted as i64),
            Datum::Int(self.last_insert_id as i64),
        ]));
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.source.close().await
    }

    fn take_changes(&mut self) -> Vec<crate::raft::RowChange> {
        self.txn_context
            .as_mut()
            .map(|ctx| ctx.take_changes())
            .unwrap_or_default()
    }

    fn is_ignore_duplicates(&self) -> bool {
        self.ignore
    }
}
