//! Insert executor
//!
//! Inserts rows into a table.

use super::rowcodec::TableLayout;
use async_trait::async_trait;

use std::sync::Arc;

use crate::planner::logical::{ResolvedColumn, ResolvedExpr};
use crate::raft::RowChange;
use crate::sql::resolver::parse_default_value;
use crate::storage::row_id::allocate_row_id_batch;
use crate::txn::MvccStorage;

use crate::server::session::UserVariables;

use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::{encode_pk_key, encode_row_key};
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::index_maint::{
    find_unique_conflicts, format_pk_duplicate_values, lock_and_check_indexes, maintain_indexes,
    read_current_row, ConflictingRow, TableIndexes, UniqueCheckOutcome,
};
use super::row::Row;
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
        }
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

        'row_loop: for (row_idx, value_row) in self.values.iter().enumerate() {
            if row_idx > 0 && row_idx.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                super::cancel::yield_checkpoint().await?;
            }
            // Evaluate expressions to get datum values
            let mut datums = Vec::with_capacity(value_row.len());
            let mut skip_row = false;
            let eval_ctx =
                EvalCtx::with_strict(&empty_row, &self.params, &self.user_variables, strict);
            for (col_idx, expr) in value_row.iter().enumerate() {
                let datum = match eval!(expr, &eval_ctx) {
                    Ok(d) => d,
                    Err(_) if self.ignore => {
                        skip_row = true;
                        break;
                    }
                    Err(e) => return Err(e),
                };
                // Coerce value to match column type (e.g. Bytes → Bit)
                // In non-strict mode (sql_mode lacks STRICT_TRANS_TABLES), clamp
                // overflows to MIN/MAX with a warning instead of erroring.
                let datum = if col_idx < self.columns.len() {
                    let col_type = &self.columns[col_idx].data_type;
                    match super::eval::coerce_to_column_type(datum.clone(), col_type) {
                        Ok(d) => d,
                        Err(super::error::ExecutorError::DataOutOfRange(_))
                            if !strict.strict_trans_tables =>
                        {
                            // Non-strict mode: clamp overflow to type boundary
                            super::eval::clamp_to_type_boundary(&datum, col_type)
                        }
                        Err(e) => return Err(e),
                    }
                } else {
                    datum
                };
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

            // AUTO_INCREMENT: NULL and 0 ask for the table's next value; a
            // value given explicitly moves the table's counter past it.
            // `auto_next` is the counter after this row, recorded with the
            // row so that the stored counter follows.
            let mut auto_next: Option<u64> = None;
            let mut generated_auto_id: Option<u64> = None;
            for &idx in &self.auto_increment_indices {
                if idx >= datums.len() {
                    continue;
                }
                let generate = datums[idx].is_null()
                    || matches!(
                        datums[idx],
                        super::datum::Datum::Int(0) | super::datum::Datum::UnsignedInt(0)
                    );
                if generate {
                    let value = match &self.mvcc {
                        Some(mvcc) => mvcc.take_auto_increment(self.layout.id).await?,
                        // Run without storage (unit tests): there is no
                        // table counter; the row ID's counter stands in.
                        None => row_id & 0x0000_FFFF_FFFF_FFFF,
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

            // Validate NOT NULL constraints (after auto_increment so generated values pass).
            // MySQL behavior: single-row INSERT with explicit NULL → error 1048.
            // Multi-row INSERT in non-strict mode → convert NULL to column default.
            // INSERT IGNORE: convert NULL to column default instead of erroring.
            let is_multi_row = self.values.len() > 1;
            for (col_idx, datum) in datums.iter_mut().enumerate() {
                if col_idx < self.columns.len()
                    && !self.columns[col_idx].nullable
                    && datum.is_null()
                {
                    if is_multi_row || self.ignore {
                        // Non-strict mode / IGNORE: prefer column DEFAULT, fall back to type default
                        *datum = if let Some(ref default_expr) = self.columns[col_idx].default_value
                        {
                            super::datum::Datum::from_literal(&parse_default_value(default_expr))
                        } else {
                            super::datum::Datum::default_for_type(&self.columns[col_idx].data_type)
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

            // Use PK-based storage key if PK columns are known, else fall back to row_id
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

            // Collect the change for Raft replication.
            let ctx = self.txn_context.as_mut().ok_or_else(|| {
                super::error::ExecutorError::Internal(
                    "INSERT requires transaction context".to_string(),
                )
            })?;

            // A row with a primary key can collide with another
            // transaction's. Wait for anyone who has locked the place it
            // goes or the row itself; then whether the key is taken is a
            // settled fact, and a duplicate is reported by this statement,
            // not at commit. (A row without a primary key gets a key no one
            // else can have, so there is nothing to wait for.)
            let locked = !self.pk_column_indices.is_empty() && ctx.locks_rows();
            // Every insert waits for gap locks that cover its key: a table
            // another transaction has read must not gain rows, whatever
            // their keys are made of.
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
                    continue 'row_loop;
                }
            } else {
                // Check for duplicate: intra-batch buffer or existing storage
                let is_duplicate = if !self.pk_column_indices.is_empty() {
                    if ctx.has_buffered_key(&key) {
                        true
                    } else if ctx.is_buffered_deleted(&key) {
                        // Deleted earlier in this transaction: free to reuse.
                        false
                    } else if locked {
                        match &self.mvcc {
                            Some(mvcc) => mvcc.get_current(&key).await?.is_some(),
                            None => false,
                        }
                    } else if self.ignore {
                        // Check storage for existing row so skipped duplicate rows
                        // never emit orphan secondary index entries.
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
                        continue 'row_loop;
                    }
                    return Err(super::error::ExecutorError::DuplicateKey(format!(
                        "Duplicate entry '{}' for key '{}.PRIMARY'",
                        format_pk_duplicate_values(&self.pk_column_indices, &row),
                        self.table
                    )));
                }
            }

            match lock_and_check_indexes(
                &self.indexes,
                None,
                (&key, &row),
                self.mvcc.as_deref(),
                ctx,
            )
            .await
            {
                Ok(UniqueCheckOutcome::Ok) => {}
                Ok(UniqueCheckOutcome::Duplicate(msg)) => {
                    if pk_new_lock {
                        ctx.unlock_record(&key);
                    }
                    if self.ignore {
                        continue 'row_loop;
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
            // Buffer for read-your-writes within this transaction
            ctx.buffer_write(key, value);
            if let Some(id) = generated_auto_id {
                if self.last_insert_id == 0 {
                    self.last_insert_id = id;
                }
            }
            self.rows_inserted += 1;
        }

        self.done = true;

        // Return a row indicating number of rows inserted and last auto-generated ID
        out.push(Row::new(vec![
            super::datum::Datum::Int(self.rows_inserted as i64),
            super::datum::Datum::Int(self.last_insert_id as i64),
        ]));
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

    fn is_ignore_duplicates(&self) -> bool {
        self.ignore
    }
}

/// Result of applying `ON DUPLICATE KEY UPDATE` to a conflicting existing row.
pub(crate) struct OdkuOutcome {
    /// MySQL affected-row increment: `2` when updated with changed values,
    /// `0` when matched with identical values or skipped under `IGNORE`.
    pub affected_rows: u64,
    /// Non-`None` if an assignment called `LAST_INSERT_ID(expr)`.
    pub explicit_last_insert_id: Option<u64>,
}

/// Apply `ON DUPLICATE KEY UPDATE` assignments to a locked `conflict` row,
/// evaluating existing columns at `0..N` and candidate (`VALUES(col)` /
/// `AS new`) columns at `N..2*N`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_odku(
    table: &crate::catalog::TableName,
    layout: &TableLayout,
    columns: &[ResolvedColumn],
    pk_column_indices: &[usize],
    auto_increment_indices: &[usize],
    indexes: &TableIndexes,
    on_duplicate: &[(usize, Arc<ExecExpr>)],
    params: &[Datum],
    user_variables: &UserVariables,
    strict: StrictFlags,
    ignore: bool,
    conflict: ConflictingRow,
    candidate_row: &Row,
    already_locked_pk: Option<&[u8]>,
    mvcc: Option<&MvccStorage>,
    ctx: &mut TransactionContext,
) -> ExecutorResult<OdkuOutcome> {
    let col_count = columns.len();
    let old_rk = conflict.row_key;
    let old_row = conflict.row;

    // Build `[existing_row[0..N], candidate_row[0..N]]` so assignments read
    // the progressively updated existing row at `0..N` and the proposed new
    // row (`VALUES(col)` / `AS new`) at `N..2*N`.
    let mut eval_datums = Vec::with_capacity(col_count * 2);
    for i in 0..col_count {
        eval_datums.push(old_row.get(i).cloned().unwrap_or(Datum::Null));
    }
    for i in 0..col_count {
        eval_datums.push(candidate_row.get(i).cloned().unwrap_or(Datum::Null));
    }
    let mut eval_row = Row::new(eval_datums);

    let prev_last_id = user_variables
        .read()
        .get("__sys_last_insert_id")
        .and_then(|d| d.as_int());

    for (col_idx, expr) in on_duplicate {
        let dup_ctx = EvalCtx::with_strict(&eval_row, params, user_variables, strict);
        let raw_val = match eval!(expr, &dup_ctx) {
            Ok(v) => v,
            Err(_) if ignore => {
                return Ok(OdkuOutcome {
                    affected_rows: 0,
                    explicit_last_insert_id: None,
                })
            }
            Err(e) => return Err(e),
        };
        let mut new_val = if *col_idx < col_count {
            let col_type = &columns[*col_idx].data_type;
            match super::eval::coerce_to_column_type(raw_val.clone(), col_type) {
                Ok(d) => d,
                Err(super::error::ExecutorError::DataOutOfRange(_))
                    if !strict.strict_trans_tables =>
                {
                    super::eval::clamp_to_type_boundary(&raw_val, col_type)
                }
                Err(_) if ignore => {
                    return Ok(OdkuOutcome {
                        affected_rows: 0,
                        explicit_last_insert_id: None,
                    })
                }
                Err(e) => return Err(e),
            }
        } else {
            raw_val
        };
        if *col_idx < col_count && !columns[*col_idx].nullable && new_val.is_null() {
            if ignore {
                new_val = if let Some(ref default_expr) = columns[*col_idx].default_value {
                    Datum::from_literal(&parse_default_value(default_expr))
                } else {
                    Datum::default_for_type(&columns[*col_idx].data_type)
                };
            } else {
                return Err(super::error::ExecutorError::NullValue(format!(
                    "Column '{}' cannot be null",
                    columns[*col_idx].name
                )));
            }
        }
        if *col_idx < col_count {
            eval_row.set(*col_idx, new_val)?;
        }
    }

    let new_last_id = user_variables
        .read()
        .get("__sys_last_insert_id")
        .and_then(|d| d.as_int());
    let explicit_last_insert_id = if new_last_id != prev_last_id {
        new_last_id.filter(|&v| v > 0).map(|v| v as u64)
    } else {
        None
    };

    let updated_row = Row::new(
        (0..col_count)
            .map(|i| eval_row.get(i).cloned().unwrap_or(Datum::Null))
            .collect(),
    );
    let old_bytes = layout.encode(&old_row)?;
    let updated_bytes = layout.encode(&updated_row)?;
    if updated_bytes == old_bytes {
        return Ok(OdkuOutcome {
            affected_rows: 0,
            explicit_last_insert_id,
        });
    }

    let new_rk = if !pk_column_indices.is_empty() {
        let pk_values: Vec<_> = pk_column_indices
            .iter()
            .map(|&idx| updated_row.get(idx).unwrap().clone())
            .collect();
        encode_pk_key(layout.id, &pk_values)
    } else {
        old_rk.clone()
    };

    let mut auto_next: Option<u64> = None;
    for &idx in auto_increment_indices {
        let given = match updated_row.get_opt(idx) {
            Some(Datum::Int(g)) if *g > 0 => Some(*g as u64),
            Some(Datum::UnsignedInt(g)) if *g > 0 => Some(*g),
            _ => None,
        };
        if let Some(given) = given {
            if let Some(mvcc) = mvcc {
                mvcc.observe_auto_increment(layout.id, given).await?;
            }
            auto_next = Some(given.saturating_add(1));
        }
    }

    let mut moved_pk_new_lock = false;
    if new_rk != old_rk {
        if ctx.locks_rows() && already_locked_pk != Some(new_rk.as_slice()) {
            moved_pk_new_lock = ctx.lock_for_insert(&new_rk, true).await?;
        }
        if read_current_row(&new_rk, mvcc, ctx).await?.is_some() {
            if moved_pk_new_lock {
                ctx.unlock_record(&new_rk);
            }
            if ignore {
                return Ok(OdkuOutcome {
                    affected_rows: 0,
                    explicit_last_insert_id: None,
                });
            }
            return Err(super::error::ExecutorError::DuplicateKey(format!(
                "Duplicate entry '{}' for key '{}.PRIMARY'",
                format_pk_duplicate_values(pk_column_indices, &updated_row),
                table
            )));
        }
    }

    match lock_and_check_indexes(
        indexes,
        Some((&old_rk, &old_row)),
        (&new_rk, &updated_row),
        mvcc,
        ctx,
    )
    .await
    {
        Ok(UniqueCheckOutcome::Ok) => {}
        Ok(UniqueCheckOutcome::Duplicate(msg)) => {
            if moved_pk_new_lock {
                ctx.unlock_record(&new_rk);
            }
            if ignore {
                return Ok(OdkuOutcome {
                    affected_rows: 0,
                    explicit_last_insert_id: None,
                });
            }
            return Err(super::error::ExecutorError::DuplicateKey(msg));
        }
        Err(e) => {
            if moved_pk_new_lock {
                ctx.unlock_record(&new_rk);
            }
            return Err(e);
        }
    }

    if new_rk == old_rk {
        ctx.add_change(
            RowChange::update(old_rk.clone(), updated_bytes.clone()).with_auto_inc(auto_next),
        );
        maintain_indexes(
            indexes,
            Some((&old_rk, &old_row)),
            Some((&old_rk, &updated_row)),
            ctx,
        );
        ctx.buffer_write(old_rk, updated_bytes);
    } else {
        ctx.add_change(RowChange::delete(old_rk.clone()));
        ctx.buffer_delete(old_rk.clone());
        ctx.add_change(
            RowChange::insert(new_rk.clone(), updated_bytes.clone()).with_auto_inc(auto_next),
        );
        maintain_indexes(
            indexes,
            Some((&old_rk, &old_row)),
            Some((&new_rk, &updated_row)),
            ctx,
        );
        ctx.buffer_write(new_rk, updated_bytes);
    }

    Ok(OdkuOutcome {
        affected_rows: 2,
        explicit_last_insert_id,
    })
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
            },
            ResolvedColumn {
                table: "users".to_string(),
                name: "name".to_string(),
                index: 1,
                data_type: DataType::Varchar(100),
                nullable: true,
                default_value: None,
                is_outer_ref: false,
            },
        ];

        let values = vec![vec![
            ResolvedExpr::Literal(Literal::Integer(1)),
            ResolvedExpr::Literal(Literal::String("alice".to_string())),
        ]];

        // Provide transaction context (required for Raft-as-WAL)
        let txn_context = TransactionContext::new(1, ReadView::default());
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
        let changes = insert.take_changes();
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
