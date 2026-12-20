//! INSERT ... SELECT executor
//!
//! Reads rows from a source query executor and inserts them into a table.

use std::sync::Arc;

use super::rowcodec::TableLayout;
use async_trait::async_trait;

use crate::planner::logical::ResolvedColumn;
use crate::server::session::UserVariables;
use crate::storage::row_id::allocate_row_id_batch;

use super::constraints::TableConstraints;
use super::context::TransactionContext;
use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{empty_params, ExecExpr};
use super::index_maint::TableIndexes;
use super::row::Row;
use super::row_mutator::{InsertRowOpts, RowMutator};
use super::trigger::TriggerHost;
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
    /// Optional trigger host for BEFORE/AFTER INSERT (and REPLACE/ODKU) triggers
    trigger_host: Option<Arc<dyn TriggerHost>>,
    /// Compiled CHECK and FOREIGN KEY constraints for this table
    constraints: TableConstraints,
    /// Running 1-based row number for error/warning messages
    row_num: u64,
    /// Optional forced auto-increment ID from `SET insert_id = n` (consumed once).
    forced_insert_id: Option<u64>,
    /// Diagnostic warnings/notes accumulated during INSERT ... SELECT
    diagnostics: Vec<crate::sql::DiagnosticCondition>,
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
            trigger_host: None,
            constraints: TableConstraints::empty(),
            row_num: 0,
            forced_insert_id: None,
            diagnostics: Vec::new(),
        }
    }

    /// Attach a runtime trigger host so BEFORE/AFTER triggers fire per row.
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
        self.row_num += 1;
        let row_num = self.row_num;
        let sql_mode = super::coerce::sql_mode_from_vars(&self.user_variables);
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
                if let Some(col) = self.columns.get(target_idx) {
                    let outcome = super::coerce::coerce_for_column_def(
                        d,
                        col,
                        super::coerce::CoerceContext {
                            col_name: &col.name,
                            table_name: Some(self.table.table.as_str()),
                            row_num,
                            sql_mode,
                            ignore: self.ignore,
                        },
                    )?;
                    self.diagnostics.extend(outcome.diagnostics);
                    datums[target_idx] = outcome.value;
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
                let outcome = super::coerce::coerce_for_column_def(
                    d,
                    col,
                    super::coerce::CoerceContext {
                        col_name: &col.name,
                        table_name: Some(self.table.table.as_str()),
                        row_num,
                        sql_mode,
                        ignore: self.ignore,
                    },
                )?;
                self.diagnostics.extend(outcome.diagnostics);
                datums[col_idx] = outcome.value;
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
                        *datum = super::eval::eval_default_datum(
                            default_expr,
                            Some(&self.user_variables),
                        );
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

        // AUTO_INCREMENT: NULL (and 0 unless NO_AUTO_VALUE_ON_ZERO) draws from
        // the table's stepped counter, enforcing column bounds (MySQL 1467).
        let no_auto_on_zero = sql_mode.contains(crate::sql::SqlMode::NO_AUTO_VALUE_ON_ZERO);
        let (ai_inc, ai_off) = super::coerce::auto_inc_params_from_vars(&self.user_variables);
        let mut auto_next: Option<u64> = None;
        let mut generated_auto_id: Option<u64> = None;
        for &idx in &self.auto_increment_indices {
            if idx >= datums.len() {
                continue;
            }
            let is_omitted = self.column_map.is_some() && !self.mapped_targets.contains(&idx);
            let col_nullable = self.columns.get(idx).is_some_and(|c| c.nullable);
            let generate = is_omitted
                || (datums[idx].is_null() && !col_nullable)
                || (!no_auto_on_zero
                    && matches!(datums[idx], Datum::Int(0) | Datum::UnsignedInt(0)));
            if generate {
                let max_val = self
                    .columns
                    .get(idx)
                    .map(|c| c.type_meta.auto_increment_max(&c.data_type))
                    .unwrap_or(i64::MAX as u64);
                let value = if let Some(forced) = self.forced_insert_id.take() {
                    if forced > max_val {
                        return Err(super::error::ExecutorError::mysql(
                            1467,
                            "HY000",
                            "Failed to read auto-increment value from storage engine",
                        ));
                    }
                    if let Some(mvcc) = &self.mvcc {
                        mvcc.observe_auto_increment(self.layout.id, forced).await?;
                    }
                    forced
                } else {
                    match &self.mvcc {
                        Some(mvcc) => match mvcc
                            .take_auto_increment_step(self.layout.id, ai_inc, ai_off, max_val)
                            .await?
                        {
                            Ok(v) => v,
                            Err(_) => {
                                return Err(super::error::ExecutorError::mysql(
                                    1467,
                                    "HY000",
                                    "Failed to read auto-increment value from storage engine",
                                ));
                            }
                        },
                        None => row_id & 0x0000_FFFF_FFFF_FFFF,
                    }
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

        let mutator = RowMutator::new(
            &self.table,
            &self.layout,
            &self.columns,
            &self.pk_column_indices,
            &self.indexes,
            self.mvcc.as_deref(),
            self.trigger_host.as_ref(),
            &self.constraints,
        );

        // Validate NOT NULL constraints (when BEFORE INSERT triggers exist,
        // RowMutator enforces NOT NULL after the trigger populates NEW.col).
        if !mutator.defers_not_null() {
            for (col_idx, datum) in datums.iter_mut().enumerate() {
                if col_idx < self.columns.len()
                    && !self.columns[col_idx].nullable
                    && datum.is_null()
                {
                    if self.ignore {
                        *datum = if let Some(ref default_expr) = self.columns[col_idx].default_value
                        {
                            super::eval::eval_default_datum(
                                default_expr,
                                Some(&self.user_variables),
                            )
                        } else {
                            super::coerce::implicit_default_for_resolved_column(
                                &self.columns[col_idx],
                            )
                        };
                    } else {
                        return Err(super::error::ExecutorError::NullValue(format!(
                            "Column '{}' cannot be null",
                            self.columns[col_idx].name
                        )));
                    }
                }
            }
        }

        let row = Row::new(datums);
        let ctx = self.txn_context.as_mut().ok_or_else(|| {
            super::error::ExecutorError::Internal("INSERT requires transaction context".to_string())
        })?;

        let opts = InsertRowOpts {
            replace: self.replace,
            ignore: self.ignore,
            is_multi_row: false,
            on_duplicate: &self.on_duplicate,
            auto_increment_indices: &self.auto_increment_indices,
            params: &self.params,
            user_variables: &self.user_variables,
            strict,
            check_storage_when_unlocked: false,
            collect_warnings: self.ignore || !self.on_duplicate.is_empty(),
            prefetched_parents: None,
        };

        let outcome = mutator
            .insert_row(row, row_id, auto_next, &opts, ctx)
            .await?;
        self.diagnostics.extend(outcome.warnings);
        if let Some(explicit_id) = outcome.explicit_last_insert_id {
            self.last_insert_id = explicit_id;
        } else if outcome.inserted {
            if let Some(id) = generated_auto_id {
                if self.last_insert_id == 0 {
                    self.last_insert_id = id;
                }
            }
        }
        self.rows_inserted += outcome.affected_rows;
        Ok(())
    }
}

#[async_trait]
impl Executor for InsertSelect {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows_inserted = 0;
        self.row_num = 0;
        self.forced_insert_id = match self.user_variables.read().get("__sys_insert_id") {
            Some(Datum::UnsignedInt(v)) if *v > 0 => Some(*v),
            Some(Datum::Int(v)) if *v > 0 => Some(*v as u64),
            _ => None,
        };
        self.diagnostics.clear();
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
            Datum::UnsignedInt(self.last_insert_id),
        ]));
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.source.close().await
    }

    fn is_ignore_duplicates(&self) -> bool {
        self.ignore
    }

    fn take_diagnostics(&mut self) -> Vec<crate::sql::DiagnosticCondition> {
        std::mem::take(&mut self.diagnostics)
    }
}
