//! Insert executor
//!
//! Inserts rows into a table.

use super::rowcodec::TableLayout;
use async_trait::async_trait;

use std::sync::Arc;

use crate::planner::logical::{ResolvedColumn, ResolvedExpr};
use crate::storage::row_id::allocate_row_id_batch;
use crate::txn::MvccStorage;

use crate::server::session::UserVariables;

use super::constraints::TableConstraints;
use super::context::TransactionContext;
use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::index_maint::TableIndexes;
use super::row::Row;
use super::row_mutator::{InsertRowOpts, RowMutator};
use super::trigger::TriggerHost;
use super::Executor;

/// Insert executor
///
/// Uses batch allocation for row IDs to reduce atomic contention.
/// Instead of calling next_row_id() N times (N atomics), we allocate
/// all IDs at once in open() (1 atomic per INSERT statement).
pub struct Insert {
    /// Table name
    table: crate::catalog::TableName,
    /// The table's ID: what its keys begin with
    layout: TableLayout,
    /// Target columns
    columns: Vec<ResolvedColumn>,
    /// Compiled values to insert (each inner vec is one row)
    values: Vec<Vec<Arc<ExecExpr>>>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// Transaction context (for MVCC versioning)
    txn_context: Option<TransactionContext>,
    /// Number of rows inserted
    rows_inserted: u64,
    /// Whether execution is complete
    done: bool,
    /// First of the row IDs allocated for this statement's rows
    row_id_batch: Option<u64>,
    /// Next local ID to use from batch
    next_local_id: u64,
    /// Column indices that are auto_increment
    auto_increment_indices: Vec<usize>,
    /// Last auto-generated ID (for LAST_INSERT_ID)
    last_insert_id: u64,
    /// Primary key column indices (for PK-based storage keys)
    pk_column_indices: Vec<usize>,
    /// User variables
    user_variables: UserVariables,
    /// IGNORE modifier — suppress errors, skip bad rows
    ignore: bool,
    /// REPLACE semantics — delete conflicting PK/UNIQUE rows before insert
    replace: bool,
    /// ON DUPLICATE KEY UPDATE assignments: (column_index, compiled_expr)
    on_duplicate: Vec<(usize, Arc<ExecExpr>)>,
    /// MVCC storage for reading existing rows on duplicate (None in tests)
    mvcc: Option<Arc<MvccStorage>>,
    /// Maintained secondary indexes on this table
    indexes: TableIndexes,
    /// Optional trigger host for BEFORE/AFTER INSERT (and REPLACE/ODKU) triggers
    trigger_host: Option<Arc<dyn TriggerHost>>,
    /// Compiled CHECK and FOREIGN KEY constraints for this table
    constraints: TableConstraints,
    /// Diagnostic warnings/notes accumulated during INSERT execution
    diagnostics: Vec<crate::sql::DiagnosticCondition>,
}

impl Insert {
    /// Create a new insert executor
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table: crate::catalog::TableName,
        layout: TableLayout,
        columns: Vec<ResolvedColumn>,
        values: Vec<Vec<ResolvedExpr>>,
        txn_context: Option<TransactionContext>,
        auto_increment_indices: Vec<usize>,
        pk_column_indices: Vec<usize>,
        user_variables: UserVariables,
        ignore: bool,
        on_duplicate: Vec<(usize, ResolvedExpr)>,
        mvcc: Option<Arc<MvccStorage>>,
    ) -> Self {
        let compiled_values = values
            .iter()
            .map(|row| row.iter().map(ExecExpr::compile_arc).collect())
            .collect();
        let compiled_on_dup = on_duplicate
            .iter()
            .map(|(idx, expr)| (*idx, ExecExpr::compile_arc(expr)))
            .collect();
        Self::from_compiled(
            table,
            layout,
            columns,
            compiled_values,
            empty_params(),
            txn_context,
            auto_increment_indices,
            pk_column_indices,
            user_variables,
            ignore,
            compiled_on_dup,
            mvcc,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_compiled(
        table: crate::catalog::TableName,
        layout: TableLayout,
        columns: Vec<ResolvedColumn>,
        values: Vec<Vec<Arc<ExecExpr>>>,
        params: Arc<[Datum]>,
        txn_context: Option<TransactionContext>,
        auto_increment_indices: Vec<usize>,
        pk_column_indices: Vec<usize>,
        user_variables: UserVariables,
        ignore: bool,
        on_duplicate: Vec<(usize, Arc<ExecExpr>)>,
        mvcc: Option<Arc<MvccStorage>>,
    ) -> Self {
        Insert {
            table,
            layout,
            columns,
            values,
            params,
            txn_context,
            rows_inserted: 0,
            done: false,
            row_id_batch: None,
            next_local_id: 0,
            auto_increment_indices,
            last_insert_id: 0,
            pk_column_indices,
            user_variables,
            ignore,
            replace: false,
            on_duplicate,
            mvcc,
            indexes: TableIndexes::default(),
            trigger_host: None,
            constraints: TableConstraints::empty(),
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

    /// Attach maintained secondary indexes for this table.
    #[must_use]
    pub fn with_indexes(mut self, indexes: TableIndexes) -> Self {
        self.indexes = indexes;
        self
    }

    /// Get the last auto-generated ID
    pub fn last_insert_id(&self) -> u64 {
        self.last_insert_id
    }
    /// Whether this statement needs generated row IDs (tables without a primary
    /// key, or storage-less unit tests exercising AUTO_INCREMENT).
    #[inline]
    fn needs_row_ids(&self) -> bool {
        self.pk_column_indices.is_empty()
            || (self.mvcc.is_none() && !self.auto_increment_indices.is_empty())
    }
}

#[async_trait]
impl Executor for Insert {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows_inserted = 0;
        self.last_insert_id = 0;
        self.diagnostics.clear();
        self.done = false;
        self.row_id_batch = None;
        self.next_local_id = 0;

        // Pre-allocate row IDs only when rows actually need generated IDs
        // (1 atomic instead of N). Primary-key inserts take no row ID.
        if self.needs_row_ids() {
            let row_count = self.values.len() as u64;
            if row_count > 0 {
                let start_local = allocate_row_id_batch(row_count);
                self.row_id_batch = Some(start_local);
                self.next_local_id = start_local;
            }
        }

        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.done {
            return Ok(());
        }

        let needs_row_ids = self.needs_row_ids();
        if needs_row_ids && !self.values.is_empty() && self.row_id_batch.is_none() {
            return Err(super::error::ExecutorError::Internal(
                "Row ID batch not initialized".to_string(),
            ));
        }

        // Insert all rows
        let empty_row = Row::empty();

        // RAII guard: strict DML context cleared on drop (even on early return/error)
        let _strict_guard = super::eval::StrictDmlGuard::new(&self.user_variables);
        let strict = StrictFlags::from_vars(&self.user_variables);

        // Batch-prefetch exact-PK parent keys via MultiGet for multi-row INSERTs
        // on child tables (only when no BEFORE/AFTER INSERT triggers can rewrite
        // FK columns or mutate the parent table, and only evaluating pure
        // constant/parameter expressions so side-effecting expressions never run twice).
        fn is_pure_prefetch_expr(e: &ExecExpr) -> bool {
            match e {
                ExecExpr::Literal(_) | ExecExpr::Param(_) => true,
                ExecExpr::UnaryOp { expr, .. } => is_pure_prefetch_expr(expr),
                ExecExpr::BinaryOp { left, right, .. } => {
                    is_pure_prefetch_expr(left) && is_pure_prefetch_expr(right)
                }
                _ => false,
            }
        }
        let prefetched_parents = if self.values.len() >= 2
            && self.constraints.has_child_fks
            && !self.replace
            && self.on_duplicate.is_empty()
            && self.trigger_host.as_ref().is_none_or(|h| {
                !h.has_triggers(
                    &self.table,
                    crate::catalog::TriggerTiming::Before,
                    crate::catalog::TriggerEvent::Insert,
                ) && !h.has_triggers(
                    &self.table,
                    crate::catalog::TriggerTiming::After,
                    crate::catalog::TriggerEvent::Insert,
                )
            }) {
            if let (Some(ref host), Some(ref ctx)) = (&self.constraints.fk_host, &self.txn_context)
            {
                let mut probe_rows = Vec::with_capacity(self.values.len());
                let eval_ctx =
                    EvalCtx::with_strict(&empty_row, &self.params, &self.user_variables, strict);
                for value_row in &self.values {
                    let mut datums = Vec::with_capacity(value_row.len());
                    for (col_idx, expr) in value_row.iter().enumerate() {
                        if !is_pure_prefetch_expr(expr) {
                            datums.push(super::datum::Datum::Null);
                            continue;
                        }
                        match eval!(expr, &eval_ctx) {
                            Ok(d) => {
                                let coerced = if col_idx < self.columns.len() {
                                    super::eval::coerce_to_column_type(
                                        d.clone(),
                                        &self.columns[col_idx].data_type,
                                    )
                                    .unwrap_or(d)
                                } else {
                                    d
                                };
                                datums.push(coerced);
                            }
                            Err(_) => {
                                datums.push(super::datum::Datum::Null);
                            }
                        }
                    }
                    probe_rows.push(Row::new(datums));
                }
                Some(
                    host.prefetch_child_fks(&self.table, &probe_rows, ctx)
                        .await?,
                )
            } else {
                None
            }
        } else {
            None
        };

        let sql_mode = super::coerce::sql_mode_from_vars(&self.user_variables);
        // Precompute default row values so column references inside VALUES(...)
        // (e.g. `INSERT INTO t1 VALUES (a+2)`) evaluate against column defaults
        // and previously assigned values in the same row, matching MySQL.
        let default_row: Vec<Datum> = self
            .columns
            .iter()
            .map(|col| {
                if let Some(ref default_expr) = col.default_value {
                    super::eval::eval_default_datum(default_expr, Some(&self.user_variables))
                } else if col.nullable {
                    Datum::Null
                } else {
                    super::coerce::implicit_default_for_resolved_column(col)
                }
            })
            .collect();
        let mut forced_insert_id: Option<u64> =
            match self.user_variables.read().get("__sys_insert_id") {
                Some(super::datum::Datum::UnsignedInt(v)) if *v > 0 => Some(*v),
                Some(super::datum::Datum::Int(v)) if *v > 0 => Some(*v as u64),
                _ => None,
            };
        'row_loop: for (row_idx, value_row) in self.values.iter().enumerate() {
            let row_num = (row_idx + 1) as u64;
            if row_idx > 0 && row_idx.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                super::cancel::yield_checkpoint().await?;
            }
            // Evaluate expressions left-to-right against the current row buffer
            let mut datums = Vec::with_capacity(value_row.len());
            let mut current_row = Row::new(default_row.clone());
            let mut skip_row = false;
            for (col_idx, expr) in value_row.iter().enumerate() {
                if matches!(
                    &**expr,
                    super::exec_expr::ExecExpr::Function { name_upper, .. }
                        if name_upper == "__ROODB_OMITTED_AUTO_INC"
                ) {
                    if col_idx < current_row.len() {
                        let _ = current_row.set(col_idx, super::datum::Datum::Null);
                    }
                    datums.push(super::datum::Datum::Null);
                    continue;
                }
                if let Some(col) = self.columns.get(col_idx) {
                    if matches!(
                        &**expr,
                        super::exec_expr::ExecExpr::Function { name_upper, .. }
                            if name_upper == "__ROODB_OMITTED_NOT_NULL"
                    ) {
                        let msg = format!("Field '{}' doesn't have a default value", col.name);
                        if sql_mode.is_strict() && !self.ignore {
                            return Err(super::error::ExecutorError::mysql(1364, "HY000", msg));
                        }
                        self.diagnostics.push(crate::sql::DiagnosticCondition {
                            level: crate::sql::DiagnosticLevel::Warning,
                            code: 1364,
                            sqlstate: "HY000".to_string(),
                            message: msg,
                        });
                        let datum = if col.nullable {
                            super::datum::Datum::Null
                        } else {
                            super::coerce::implicit_default_for_resolved_column(col)
                        };
                        if col_idx < current_row.len() {
                            let _ = current_row.set(col_idx, datum.clone());
                        }
                        datums.push(datum);
                        continue;
                    }
                }
                let eval_ctx =
                    EvalCtx::with_strict(&current_row, &self.params, &self.user_variables, strict);
                let datum = match eval!(expr, &eval_ctx) {
                    Ok(d) => d,
                    Err(_) if self.ignore => {
                        skip_row = true;
                        break;
                    }
                    Err(e) => return Err(e),
                };
                // Unified strict/non-strict column coercion & validation.
                let datum = if let Some(col) = self.columns.get(col_idx) {
                    let time_str_lit_date_trunc = col.type_meta.text_kind
                        == crate::catalog::TextKind::Time
                        && matches!(
                            &**expr,
                            super::exec_expr::ExecExpr::Literal(Datum::String(_))
                        )
                        && matches!(&datum, Datum::String(s) if {
                            let t = s.trim();
                            t.len() >= 19
                                && t.as_bytes()[4] == b'-'
                                && t.as_bytes()[7] == b'-'
                                && (t.as_bytes()[10] == b' ' || t.as_bytes()[10] == b'T')
                        });
                    let outcome = super::coerce::coerce_for_column_def(
                        datum,
                        col,
                        super::coerce::CoerceContext {
                            col_name: &col.name,
                            table_name: Some(self.table.table.as_str()),
                            row_num,
                            sql_mode,
                            ignore: self.ignore,
                        },
                    )?;
                    if outcome.diagnostics.is_empty() && time_str_lit_date_trunc {
                        self.diagnostics.push(crate::sql::DiagnosticCondition {
                            level: crate::sql::DiagnosticLevel::Note,
                            code: 1265,
                            sqlstate: "01000".to_string(),
                            message: format!(
                                "Data truncated for column '{}' at row {}",
                                col.name, row_num
                            ),
                        });
                    }
                    self.diagnostics.extend(outcome.diagnostics);
                    outcome.value
                } else {
                    datum
                };
                if col_idx < current_row.len() {
                    let _ = current_row.set(col_idx, datum.clone());
                }
                datums.push(datum);
            }
            if skip_row {
                if needs_row_ids {
                    self.next_local_id += 1;
                }
                continue 'row_loop;
            }

            // Get next row ID from pre-allocated batch only when needed
            let row_id = if needs_row_ids {
                let id = self.next_local_id;
                self.next_local_id += 1;
                id
            } else {
                0
            };

            // AUTO_INCREMENT: NULL (and 0 unless NO_AUTO_VALUE_ON_ZERO is set)
            // asks for the table's next stepped value, enforcing column bounds (1467).
            let no_auto_on_zero = sql_mode.contains(crate::sql::SqlMode::NO_AUTO_VALUE_ON_ZERO);
            let (ai_inc, ai_off) = super::coerce::auto_inc_params_from_vars(&self.user_variables);
            let mut auto_next: Option<u64> = None;
            let mut generated_auto_id: Option<u64> = None;
            for &idx in &self.auto_increment_indices {
                if idx >= datums.len() {
                    continue;
                }
                let is_omitted_ai = value_row.get(idx).is_some_and(|e| {
                    matches!(
                        &**e,
                        super::exec_expr::ExecExpr::Function { name_upper, .. }
                            if name_upper == "__ROODB_OMITTED_AUTO_INC"
                    )
                });
                let col_nullable = self.columns.get(idx).is_some_and(|c| c.nullable);
                let generate = is_omitted_ai
                    || (datums[idx].is_null() && !col_nullable)
                    || (!no_auto_on_zero
                        && matches!(
                            datums[idx],
                            super::datum::Datum::Int(0) | super::datum::Datum::UnsignedInt(0)
                        ));
                if generate {
                    let max_val = self
                        .columns
                        .get(idx)
                        .map(|c| c.type_meta.auto_increment_max(&c.data_type))
                        .unwrap_or(i64::MAX as u64);
                    let value = if let Some(forced) = forced_insert_id.take() {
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
                            // Run without storage (unit tests): there is no
                            // table counter; the row ID's counter stands in.
                            None => row_id & 0x0000_FFFF_FFFF_FFFF,
                        }
                    };
                    let is_u64 = self
                        .columns
                        .get(idx)
                        .is_some_and(|c| c.data_type == crate::catalog::DataType::BigIntUnsigned);
                    datums[idx] = if is_u64 {
                        super::datum::Datum::UnsignedInt(value)
                    } else {
                        super::datum::Datum::Int(value as i64)
                    };
                    if generated_auto_id.is_none() {
                        generated_auto_id = Some(value);
                    }
                    auto_next = Some(value.saturating_add(1));
                } else {
                    let given = match datums[idx] {
                        super::datum::Datum::Int(g) if g > 0 => Some(g as u64),
                        super::datum::Datum::UnsignedInt(g) if g > 0 => Some(g),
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

            // Validate NOT NULL constraints (after auto_increment so generated values pass).
            // When BEFORE INSERT triggers exist, RowMutator checks NOT NULL *after* the
            // trigger has had a chance to populate `NEW.col`.
            let is_multi_row = self.values.len() > 1;
            if !mutator.defers_not_null() {
                for (col_idx, datum) in datums.iter_mut().enumerate() {
                    if col_idx < self.columns.len()
                        && !self.columns[col_idx].nullable
                        && datum.is_null()
                    {
                        if is_multi_row || self.ignore {
                            self.diagnostics.push(crate::sql::DiagnosticCondition {
                                level: crate::sql::DiagnosticLevel::Warning,
                                code: 1048,
                                sqlstate: "23000".to_string(),
                                message: format!(
                                    "Column '{}' cannot be null",
                                    self.columns[col_idx].name
                                ),
                            });
                            *datum = if let Some(ref default_expr) =
                                self.columns[col_idx].default_value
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
                super::error::ExecutorError::Internal(
                    "INSERT requires transaction context".to_string(),
                )
            })?;

            let opts = InsertRowOpts {
                replace: self.replace,
                ignore: self.ignore,
                is_multi_row,
                on_duplicate: &self.on_duplicate,
                auto_increment_indices: &self.auto_increment_indices,
                params: &self.params,
                user_variables: &self.user_variables,
                strict,
                check_storage_when_unlocked: false,
                collect_warnings: self.ignore || !self.on_duplicate.is_empty(),
                prefetched_parents: prefetched_parents.as_ref(),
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
        }

        self.done = true;

        // Return a row indicating number of rows inserted and last auto-generated ID
        out.push(Row::new(vec![
            super::datum::Datum::Int(self.rows_inserted as i64),
            super::datum::Datum::UnsignedInt(self.last_insert_id),
        ]));
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        Ok(())
    }

    fn is_ignore_duplicates(&self) -> bool {
        self.ignore
    }

    fn take_diagnostics(&mut self) -> Vec<crate::sql::DiagnosticCondition> {
        std::mem::take(&mut self.diagnostics)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::planner::logical::Literal;
    use crate::server::session::UserVariables;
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

    fn empty_vars() -> UserVariables {
        Arc::new(RwLock::new(HashMap::new()))
    }

    #[tokio::test]
    async fn test_insert() {
        use crate::executor::context::TransactionContext;
        use crate::txn::ReadView;

        let columns = vec![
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
        ];

        let values = vec![vec![
            ResolvedExpr::Literal(Literal::Integer(1)),
            ResolvedExpr::Literal(Literal::String("alice".to_string())),
        ]];

        // Provide transaction context (required for Raft-as-WAL)
        let txn_context = TransactionContext::new(1, ReadView::default());
        let mut written = txn_context.clone();
        let mut insert = Insert::new(
            "users".into(),
            layout("users"),
            columns,
            values,
            Some(txn_context),
            vec![],
            vec![0], // id is PK at index 0
            empty_vars(),
            false,
            vec![],
            None,
        );
        insert.open().await.unwrap();
        // Primary-key insert must not allocate generated row IDs.
        assert!(insert.row_id_batch.is_none());

        let result = crate::executor::collect_rows(&mut insert)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(result.get(0).unwrap().as_int(), Some(1)); // 1 row inserted

        insert.close().await.unwrap();

        // Verify changes were collected (data written via Raft apply, not directly)
        let changes = written.take_changes();
        assert_eq!(changes.len(), 1);
    }

    #[tokio::test]
    async fn test_insert_without_pk_allocates_row_ids() {
        use crate::executor::context::TransactionContext;
        use crate::txn::ReadView;

        let columns = vec![ResolvedColumn {
            table: "logs".to_string(),
            name: "msg".to_string(),
            index: 0,
            data_type: DataType::Varchar(100),
            nullable: true,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        }];
        let values = vec![vec![ResolvedExpr::Literal(Literal::String(
            "hello".to_string(),
        ))]];

        let txn_context = TransactionContext::new(1, ReadView::default());
        let mut insert = Insert::new(
            "logs".into(),
            crate::executor::rowcodec::TableLayout::numbered(tid("logs"), 1),
            columns,
            values,
            Some(txn_context),
            vec![],
            vec![], // no primary key
            empty_vars(),
            false,
            vec![],
            None,
        );
        insert.open().await.unwrap();
        assert!(insert.row_id_batch.is_some());

        let result = crate::executor::collect_rows(&mut insert)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(result.get(0).unwrap().as_int(), Some(1));
        insert.close().await.unwrap();
    }
}
