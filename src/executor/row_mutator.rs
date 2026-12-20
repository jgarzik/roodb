//! Unified, compile-time-sealed DML row-mutation choke point.
//!
//! Every user-table row mutation (`INSERT`, `INSERT ... SELECT`, `REPLACE`,
//! `ON DUPLICATE KEY UPDATE`, `UPDATE`, `DELETE`, `LOAD DATA`, `CTAS`, and
//! multi-table `UPDATE`/`DELETE`) flows through [`RowMutator`].
//!
//! [`DmlWriteProof`] has a private field and can only be constructed inside
//! this module. [`TransactionContext::add_dml_change`] and
//! [`super::index_maint::maintain_indexes`] both require a [`DmlWriteProof`],
//! making it a compile-time error for any DML executor to write rows or
//! secondary-index entries without passing through [`RowMutator`]'s invariant
//! pipeline:
//!
//! 1. Row & gap locking (`lock_for_insert` / caller-held record lock)
//! 2. `BEFORE` triggers (with mutable `NEW` row and read-only `OLD` row)
//! 3. Column NOT NULL & constraint hooks (FKC foreign keys / CHECK plug in here)
//! 4. Primary-key and secondary-index uniqueness locking & checking (`IGNORE`-aware)
//! 5. Primary-row and secondary-index `RowChange` emission
//! 6. `AFTER` triggers (seeing the exact committed/written row, never double-evaluating `VALUES`)
//!
//! Tables without triggers pay only a single precomputed `bool` check per row
//! (zero allocations, zero catalog locks, zero async trigger dispatch).

use std::sync::Arc;

use crate::catalog::{TableName, TriggerEvent, TriggerTiming};
use crate::planner::logical::ResolvedColumn;
use crate::raft::RowChange;
use crate::server::session::UserVariables;
use crate::txn::MvccStorage;

use super::constraints::{eval_check_constraint, PrefetchedParents, TableConstraints};
use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::encode_row_key;
use super::error::{ExecutorError, ExecutorResult};
use super::eval::StrictFlags;
use super::exec_expr::{eval, EvalCtx, ExecExpr};
use super::index_maint::{
    find_unique_conflicts, format_pk_duplicate_values, lock_and_check_indexes, maintain_indexes,
    read_current_row, ConflictingRow, TableIndexes, UniqueCheckOutcome,
};
use super::row::Row;
use super::rowcodec::TableLayout;
use super::trigger::TriggerHost;

/// Compile-time proof that a user-table row or secondary-index mutation passed
/// through [`RowMutator`].
///
/// The private `()` field ensures only this module can mint a proof.
#[derive(Clone, Copy)]
pub struct DmlWriteProof(());

impl DmlWriteProof {
    #[inline]
    fn mint() -> Self {
        Self(())
    }
}

/// Options controlling one [`RowMutator::insert_row`] call.
pub struct InsertRowOpts<'a> {
    pub replace: bool,
    pub ignore: bool,
    pub is_multi_row: bool,
    pub on_duplicate: &'a [(usize, Arc<ExecExpr>)],
    pub auto_increment_indices: &'a [usize],
    pub params: &'a [Datum],
    pub user_variables: &'a UserVariables,
    pub strict: StrictFlags,
    /// When true (e.g. `LOAD DATA`), check MVCC storage for PK duplicates even
    /// when `ctx.locks_rows()` is false.
    pub check_storage_when_unlocked: bool,
    /// When true, collect `(mysql_code, message)` warnings on `IGNORE` skips.
    pub collect_warnings: bool,
    /// Optional batch-prefetched exact-PK parent keys from `MultiGet`.
    pub prefetched_parents: Option<&'a PrefetchedParents>,
}

/// Outcome of inserting (or replacing / ODKU-updating) a single row.
pub struct InsertRowOutcome {
    /// Affected-row count contributed by this row (1 for plain insert,
    /// 1 + replaced conflicts for REPLACE, 2 for ODKU update, 0 for skip/no-op).
    pub affected_rows: u64,
    /// Number of existing conflicting rows deleted by `REPLACE`.
    pub deleted_conflicts: u64,
    /// True only when a new row was actually inserted (false for ODKU update or IGNORE skip).
    pub inserted: bool,
    /// Whether the row was skipped due to `IGNORE`.
    pub skipped: bool,
    /// Non-`None` if an ODKU assignment called `LAST_INSERT_ID(expr)`.
    pub explicit_last_insert_id: Option<u64>,
    /// Warnings/notes generated under `IGNORE` or `ON DUPLICATE KEY UPDATE`.
    pub warnings: Vec<crate::sql::DiagnosticCondition>,
}

/// Outcome of updating a single row through [`RowMutator::update_row`].
pub struct UpdateRowOutcome {
    /// True if the row was written; false if skipped under `IGNORE` or no-op.
    pub updated: bool,
    /// True if skipped because of an `IGNORE` duplicate/conversion error.
    pub skipped: bool,
    /// The final storage key of the row (may differ from `old_key` if the PK moved).
    pub new_key: Vec<u8>,
    /// The final row values (including any mutations made by `BEFORE UPDATE` triggers).
    pub final_row: Row,
    /// Warnings/notes generated under `IGNORE` or generated columns.
    pub warnings: Vec<crate::sql::DiagnosticCondition>,
}

/// Outcome of deleting a single row through [`RowMutator::delete_row`].
pub struct DeleteRowOutcome {
    /// True if the row was deleted; false if skipped under `DELETE IGNORE`
    /// (e.g. parent FK `RESTRICT` violation 1451).
    pub deleted: bool,
    /// Optional `(mysql_code, message)` warning generated under `DELETE IGNORE`.
    pub warning: Option<(u16, String)>,
}

/// Unified DML row-mutation choke point for a single target table.
pub struct RowMutator<'a> {
    table: &'a TableName,
    layout: &'a TableLayout,
    columns: &'a [ResolvedColumn],
    pk_column_indices: &'a [usize],
    indexes: &'a TableIndexes,
    mvcc: Option<&'a MvccStorage>,
    trigger_host: Option<&'a Arc<dyn TriggerHost>>,
    constraints: &'a TableConstraints,
    has_before_insert: bool,
    has_after_insert: bool,
    has_before_update: bool,
    has_after_update: bool,
    has_before_delete: bool,
    has_after_delete: bool,
}

impl<'a> RowMutator<'a> {
    /// Create a new mutator for `table`.
    ///
    /// Queries `trigger_host` once to precompute the per-event trigger flags so
    /// tables without triggers pay zero per-row overhead. When executing inside
    /// a foreign-key cascade (`constraints.cascade_depth > 0`), triggers are
    /// suppressed per MySQL 8.0 InnoDB semantics while `CHECK`, `UNIQUE`,
    /// `NOT NULL`, and downstream `FOREIGN KEY` constraints remain active.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table: &'a TableName,
        layout: &'a TableLayout,
        columns: &'a [ResolvedColumn],
        pk_column_indices: &'a [usize],
        indexes: &'a TableIndexes,
        mvcc: Option<&'a MvccStorage>,
        trigger_host: Option<&'a Arc<dyn TriggerHost>>,
        constraints: &'a TableConstraints,
    ) -> Self {
        let (
            has_before_insert,
            has_after_insert,
            has_before_update,
            has_after_update,
            has_before_delete,
            has_after_delete,
        ) = if constraints.cascade_depth == 0 {
            if let Some(host) = trigger_host {
                (
                    host.has_triggers(table, TriggerTiming::Before, TriggerEvent::Insert),
                    host.has_triggers(table, TriggerTiming::After, TriggerEvent::Insert),
                    host.has_triggers(table, TriggerTiming::Before, TriggerEvent::Update),
                    host.has_triggers(table, TriggerTiming::After, TriggerEvent::Update),
                    host.has_triggers(table, TriggerTiming::Before, TriggerEvent::Delete),
                    host.has_triggers(table, TriggerTiming::After, TriggerEvent::Delete),
                )
            } else {
                (false, false, false, false, false, false)
            }
        } else {
            (false, false, false, false, false, false)
        };

        Self {
            table,
            layout,
            columns,
            pk_column_indices,
            indexes,
            mvcc,
            trigger_host,
            constraints,
            has_before_insert,
            has_after_insert,
            has_before_update,
            has_after_update,
            has_before_delete,
            has_after_delete,
        }
    }

    /// True if `BEFORE INSERT` triggers exist (in which case NOT NULL checks
    /// must wait until after `BEFORE INSERT` runs so triggers can populate `NEW`).
    #[inline]
    pub fn has_before_insert(&self) -> bool {
        self.has_before_insert
    }

    /// True if `NOT NULL` validation must be deferred until inside `insert_row`
    /// (either because `BEFORE INSERT` triggers or generated columns will populate columns).
    pub fn defers_not_null(&self) -> bool {
        self.has_before_insert || !self.constraints.generated_cols.is_empty()
    }

    /// True if any `DELETE` trigger, secondary index, or referencing foreign key
    /// requires the full decoded row on delete.
    #[inline]
    pub fn needs_row_for_delete(&self) -> bool {
        !self.indexes.is_empty()
            || self.has_before_delete
            || self.has_after_delete
            || self.constraints.has_parent_fks
    }

    /// True if any `UPDATE` trigger, secondary index, or foreign key constraint
    /// requires the original row (`OLD`) on update.
    #[inline]
    pub fn needs_old_row_for_update(&self) -> bool {
        !self.indexes.is_empty()
            || self.has_before_update
            || self.has_after_update
            || self.constraints.has_child_fks
            || self.constraints.has_parent_fks
    }

    /// Compute the clustered storage key for `row`, falling back to `row_id`
    /// when the table has no explicit primary key.
    #[inline]
    fn compute_key(
        &self,
        row: &Row,
        fallback_row_id: Option<u64>,
        fallback_key: Option<&[u8]>,
    ) -> Vec<u8> {
        if !self.pk_column_indices.is_empty() {
            let pk_values: Vec<_> = self
                .pk_column_indices
                .iter()
                .map(|&idx| row.get(idx).cloned().unwrap_or(Datum::Null))
                .collect();
            self.layout.encode_pk(&pk_values)
        } else if let Some(rid) = fallback_row_id {
            encode_row_key(self.layout.id, rid)
        } else {
            fallback_key.unwrap_or(&[]).to_vec()
        }
    }

    /// Validate NOT NULL column constraints (filling defaults for multi-row / `IGNORE`).
    fn enforce_not_null(
        &self,
        row: &mut Row,
        ignore: bool,
        is_multi_row: bool,
    ) -> ExecutorResult<()> {
        for (col_idx, col) in self.columns.iter().enumerate() {
            if !col.nullable && row.get(col_idx).is_ok_and(Datum::is_null) {
                if ignore || is_multi_row {
                    let fallback = if let Some(ref default_expr) = col.default_value {
                        super::eval::eval_default_datum(default_expr, None)
                    } else {
                        super::coerce::implicit_default_for_resolved_column(col)
                    };
                    row.set(col_idx, fallback)?;
                } else {
                    return Err(ExecutorError::NullValue(format!(
                        "Column '{}' cannot be null",
                        col.name
                    )));
                }
            }
        }
        Ok(())
    }

    /// Enforce enforced `CHECK` constraints and child-side `FOREIGN KEY`
    /// constraints on `new_row`. Unconstrained tables short-circuit immediately.
    async fn check_write_constraints(
        &self,
        old_row: Option<&Row>,
        new_row: &Row,
        prefetched: Option<&PrefetchedParents>,
        ctx: &TransactionContext,
    ) -> ExecutorResult<()> {
        for chk in &self.constraints.checks {
            eval_check_constraint(chk, new_row, &self.constraints.user_variables)?;
        }
        for (view_name, expr) in &self.constraints.view_check_options {
            let eval_ctx = crate::executor::exec_expr::EvalCtx::new(
                new_row,
                &[],
                &self.constraints.user_variables,
            );
            let val = eval!(expr, &eval_ctx)?;
            if !val.as_bool().unwrap_or(false) {
                return Err(ExecutorError::mysql(
                    1369,
                    "HY000",
                    format!("CHECK OPTION failed '{view_name}'"),
                ));
            }
        }
        if self.constraints.has_child_fks {
            if let Some(ref host) = self.constraints.fk_host {
                host.check_child_fks(self.table, old_row, new_row, prefetched, ctx)
                    .await?;
            }
        }
        Ok(())
    }

    /// Insert (or `REPLACE` / `ON DUPLICATE KEY UPDATE`) a single row through
    /// the unified choke point.
    pub async fn insert_row(
        &self,
        mut row: Row,
        row_id: u64,
        auto_next: Option<u64>,
        opts: &InsertRowOpts<'_>,
        ctx: &mut TransactionContext,
    ) -> ExecutorResult<InsertRowOutcome> {
        let mut warnings = Vec::new();
        let mut auto_next = auto_next;

        // 0. Populate generated columns before BEFORE INSERT triggers fire so
        // triggers can read `NEW.<gcol>` (MySQL 8.0 evaluates generated columns
        // both before and after BEFORE triggers).
        if self.has_before_insert && !self.constraints.generated_cols.is_empty() {
            let sql_mode = super::coerce::sql_mode_from_vars(&self.constraints.user_variables);
            let _ =
                self.constraints
                    .evaluate_generated_columns(&mut row, sql_mode, opts.ignore, 1)?;
        }

        // 1. BEFORE INSERT triggers (may mutate NEW.col in place)
        if self.has_before_insert {
            if let Some(host) = self.trigger_host {
                host.fire_triggers(
                    self.table,
                    self.columns,
                    TriggerTiming::Before,
                    TriggerEvent::Insert,
                    None,
                    Some(&mut row),
                    ctx,
                )
                .await?;
            }
            // Enforce NOT NULL after BEFORE INSERT has had a chance to set NEW.col
            self.enforce_not_null(&mut row, opts.ignore, opts.is_multi_row)?;
            // If BEFORE INSERT modified an AUTO_INCREMENT column to a positive
            // value, advance the table's auto-increment counter past it.
            for &idx in opts.auto_increment_indices {
                let given = match row.get(idx) {
                    Ok(Datum::Int(g)) if *g > 0 => Some(*g as u64),
                    Ok(Datum::UnsignedInt(g)) if *g > 0 => Some(*g),
                    _ => None,
                };
                if let Some(given) = given {
                    if let Some(mvcc) = self.mvcc {
                        mvcc.observe_auto_increment(self.layout.id, given).await?;
                    }
                    let next = given.saturating_add(1);
                    auto_next = Some(auto_next.map_or(next, |cur| cur.max(next)));
                }
            }
        }

        // 1b. Evaluate generated columns (VIRTUAL & STORED) after BEFORE INSERT
        // triggers and before NOT NULL, PK/index maintenance, and CHECK constraints.
        if !self.constraints.generated_cols.is_empty() {
            let sql_mode = super::coerce::sql_mode_from_vars(&self.constraints.user_variables);
            let gen_diags =
                self.constraints
                    .evaluate_generated_columns(&mut row, sql_mode, opts.ignore, 1)?;
            warnings.extend(gen_diags);
            self.enforce_not_null(&mut row, opts.ignore, opts.is_multi_row)?;
        }

        // 2. Compute PK storage key and encode row
        let key = self.compute_key(&row, Some(row_id), None);
        let value = self.layout.encode(&row)?;

        // 3. Acquire PK + gap lock
        let locked = !self.pk_column_indices.is_empty() && ctx.locks_rows();
        let pk_new_lock = if ctx.locks_rows() {
            ctx.lock_for_insert(&key, locked).await?
        } else {
            false
        };

        let mut deleted_conflicts = 0u64;

        // 4. Conflict resolution: REPLACE, ODKU, or plain INSERT duplicate check
        if opts.replace {
            let pk_key_opt = (!self.pk_column_indices.is_empty()).then_some(key.as_slice());
            let conflicts = match find_unique_conflicts(
                pk_key_opt,
                self.indexes,
                self.layout,
                &row,
                self.mvcc,
                ctx,
                false,
            )
            .await
            {
                Ok(c) => c,
                Err(e) => {
                    if pk_new_lock {
                        ctx.unlock_record(&key);
                    }
                    return Err(e);
                }
            };
            for conflict in conflicts {
                if let Err(e) = self
                    .delete_row(conflict.row_key, Some(&conflict.row), None, false, ctx)
                    .await
                {
                    if pk_new_lock {
                        ctx.unlock_record(&key);
                    }
                    return Err(e);
                }
                deleted_conflicts += 1;
            }
        } else if !opts.on_duplicate.is_empty() {
            let pk_key_opt = (!self.pk_column_indices.is_empty()).then_some(key.as_slice());
            let conflicts = match find_unique_conflicts(
                pk_key_opt,
                self.indexes,
                self.layout,
                &row,
                self.mvcc,
                ctx,
                true,
            )
            .await
            {
                Ok(c) => c,
                Err(e) => {
                    if pk_new_lock {
                        ctx.unlock_record(&key);
                    }
                    return Err(e);
                }
            };
            if let Some(conflict) = conflicts.into_iter().next() {
                let outcome = match self.apply_odku(conflict, &row, pk_key_opt, opts, ctx).await {
                    Ok(o) => o,
                    Err(e) => {
                        if pk_new_lock {
                            ctx.unlock_record(&key);
                        }
                        return Err(e);
                    }
                };
                if pk_new_lock && !ctx.locks_gaps() && !ctx.has_buffered_key(&key) {
                    ctx.unlock_record(&key);
                }
                return Ok(outcome);
            }
        } else {
            let is_duplicate = if !self.pk_column_indices.is_empty() {
                if ctx.has_buffered_key(&key) {
                    true
                } else if ctx.is_buffered_deleted(&key) {
                    false
                } else if locked || opts.ignore || opts.check_storage_when_unlocked {
                    match self.mvcc {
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
                let msg = format!(
                    "Duplicate entry '{}' for key '{}.PRIMARY'",
                    format_pk_duplicate_values(self.pk_column_indices, self.columns, &row),
                    self.table.table
                );
                if opts.ignore {
                    if opts.collect_warnings {
                        warnings.push(crate::sql::DiagnosticCondition {
                            level: crate::sql::DiagnosticLevel::Warning,
                            code: 1062,
                            sqlstate: "23000".to_string(),
                            message: msg,
                        });
                    }
                    return Ok(InsertRowOutcome {
                        affected_rows: 0,
                        deleted_conflicts: 0,
                        inserted: false,
                        skipped: true,
                        explicit_last_insert_id: None,
                        warnings,
                    });
                }
                return Err(ExecutorError::DuplicateKey(msg));
            }
        }

        // 5. Secondary unique index locking & checking
        match lock_and_check_indexes(self.indexes, None, (&key, &row), self.mvcc, ctx).await {
            Ok(UniqueCheckOutcome::Ok) => {}
            Ok(UniqueCheckOutcome::Duplicate(msg)) => {
                if pk_new_lock {
                    ctx.unlock_record(&key);
                }
                if opts.ignore {
                    if opts.collect_warnings {
                        warnings.push(crate::sql::DiagnosticCondition {
                            level: crate::sql::DiagnosticLevel::Warning,
                            code: 1062,
                            sqlstate: "23000".to_string(),
                            message: msg,
                        });
                    }
                    return Ok(InsertRowOutcome {
                        affected_rows: 0,
                        deleted_conflicts: 0,
                        inserted: false,
                        skipped: true,
                        explicit_last_insert_id: None,
                        warnings,
                    });
                }
                return Err(ExecutorError::DuplicateKey(msg));
            }
            Err(e) => {
                if pk_new_lock {
                    ctx.unlock_record(&key);
                }
                return Err(e);
            }
        }

        // 6. Enforce CHECK and child-side FOREIGN KEY constraints
        let eval_snap = super::eval::snapshot_eval_warnings_len(&self.constraints.user_variables);
        if let Err(e) = self
            .check_write_constraints(None, &row, opts.prefetched_parents, ctx)
            .await
        {
            if pk_new_lock {
                ctx.unlock_record(&key);
            }
            if opts.ignore {
                if let ExecutorError::Mysql {
                    code: code @ (3819 | 1452 | 1369),
                    message,
                    ..
                } = e
                {
                    super::eval::downgrade_eval_errors_since(
                        &self.constraints.user_variables,
                        eval_snap,
                    );
                    if opts.collect_warnings {
                        warnings.push(crate::sql::DiagnosticCondition {
                            level: crate::sql::DiagnosticLevel::Warning,
                            code,
                            sqlstate: "01000".to_string(),
                            message,
                        });
                    }
                    return Ok(InsertRowOutcome {
                        affected_rows: 0,
                        deleted_conflicts: 0,
                        inserted: false,
                        skipped: true,
                        explicit_last_insert_id: None,
                        warnings,
                    });
                }
            }
            return Err(e);
        }

        // 7. Emit PK + secondary index changes under DmlWriteProof
        let proof = DmlWriteProof::mint();
        ctx.add_dml_change(
            RowChange::insert(key.clone(), value).with_auto_inc(auto_next),
            proof,
        );
        maintain_indexes(self.indexes, None, Some((&key, &row)), ctx, proof);

        // 8. AFTER INSERT triggers (using exact final row, never re-evaluating VALUES)
        if self.has_after_insert {
            if let Some(host) = self.trigger_host {
                host.fire_triggers(
                    self.table,
                    self.columns,
                    TriggerTiming::After,
                    TriggerEvent::Insert,
                    None,
                    Some(&mut row),
                    ctx,
                )
                .await?;
            }
        }

        Ok(InsertRowOutcome {
            affected_rows: 1 + deleted_conflicts,
            deleted_conflicts,
            inserted: true,
            skipped: false,
            explicit_last_insert_id: None,
            warnings,
        })
    }

    /// Apply `ON DUPLICATE KEY UPDATE` to a conflicting row, routing the update
    /// through [`Self::update_row`] so `BEFORE/AFTER UPDATE` triggers, secondary
    /// indexes, and constraints execute uniformly.
    async fn apply_odku(
        &self,
        conflict: ConflictingRow,
        candidate_row: &Row,
        already_locked_pk: Option<&[u8]>,
        opts: &InsertRowOpts<'_>,
        ctx: &mut TransactionContext,
    ) -> ExecutorResult<InsertRowOutcome> {
        let col_count = self.columns.len();
        let old_rk = conflict.row_key;
        let old_row = conflict.row;

        // Build `[existing_row[0..N], candidate_row[0..N]]` so assignments read
        // progressively updated existing columns at `0..N` and VALUES(col) at `N..2*N`.
        let mut eval_datums = Vec::with_capacity(col_count * 2);
        for i in 0..col_count {
            eval_datums.push(old_row.get(i).cloned().unwrap_or(Datum::Null));
        }
        for i in 0..col_count {
            eval_datums.push(candidate_row.get(i).cloned().unwrap_or(Datum::Null));
        }
        let mut eval_row = Row::new(eval_datums);

        let read_last_id = |vars: &UserVariables| -> Option<u64> {
            match vars.read().get("__sys_last_insert_id") {
                Some(Datum::UnsignedInt(u)) => Some(*u),
                Some(Datum::Int(i)) if *i > 0 => Some(*i as u64),
                _ => None,
            }
        };
        let prev_last_id = read_last_id(opts.user_variables);

        let sql_mode = super::coerce::sql_mode_from_vars(opts.user_variables);
        let mut odku_warnings: Vec<crate::sql::DiagnosticCondition> = Vec::new();
        for (col_idx, expr) in opts.on_duplicate {
            let dup_ctx =
                EvalCtx::with_strict(&eval_row, opts.params, opts.user_variables, opts.strict);
            let raw_val = match eval!(expr, &dup_ctx) {
                Ok(v) => v,
                Err(_) if opts.ignore => {
                    return Ok(InsertRowOutcome {
                        affected_rows: 0,
                        deleted_conflicts: 0,
                        inserted: false,
                        skipped: true,
                        explicit_last_insert_id: None,
                        warnings: odku_warnings,
                    });
                }
                Err(e) => return Err(e),
            };
            let mut new_val = if let Some(col) = self.columns.get(*col_idx) {
                let coerced = super::coerce::coerce_for_column_def(
                    raw_val,
                    col,
                    super::coerce::CoerceContext {
                        col_name: &col.name,
                        table_name: Some(self.table.table.as_str()),
                        row_num: 1,
                        sql_mode,
                        ignore: opts.ignore,
                    },
                )?;
                odku_warnings.extend(coerced.diagnostics);
                coerced.value
            } else {
                raw_val
            };
            if *col_idx < col_count
                && !self.columns[*col_idx].nullable
                && new_val.is_null()
                && !self.has_before_update
            {
                if opts.ignore {
                    new_val = if let Some(ref default_expr) = self.columns[*col_idx].default_value {
                        super::eval::eval_default_datum(default_expr, Some(opts.user_variables))
                    } else {
                        super::coerce::implicit_default_for_resolved_column(&self.columns[*col_idx])
                    };
                } else {
                    return Err(ExecutorError::NullValue(format!(
                        "Column '{}' cannot be null",
                        self.columns[*col_idx].name
                    )));
                }
            }
            if *col_idx < col_count {
                eval_row.set(*col_idx, new_val)?;
            }
        }

        let new_last_id = read_last_id(opts.user_variables);
        let explicit_last_insert_id = if new_last_id != prev_last_id {
            new_last_id.filter(|&v| v > 0)
        } else {
            None
        };

        let mut updated_row = Row::new(
            (0..col_count)
                .map(|i| eval_row.get(i).cloned().unwrap_or(Datum::Null))
                .collect(),
        );
        if !self.constraints.on_update_ts_cols.is_empty() {
            let explicit_cols: Vec<usize> = opts.on_duplicate.iter().map(|(i, _)| *i).collect();
            self.constraints.apply_on_update_timestamps(
                &old_row,
                &mut updated_row,
                &explicit_cols,
                opts.user_variables,
            );
        }

        // Fire BEFORE UPDATE before comparing bytes so a BEFORE UPDATE trigger
        // can mutate NEW.col (even when the ODKU assignments were a no-op).
        if self.has_before_update {
            if let Some(host) = self.trigger_host {
                host.fire_triggers(
                    self.table,
                    self.columns,
                    TriggerTiming::Before,
                    TriggerEvent::Update,
                    Some(&old_row),
                    Some(&mut updated_row),
                    ctx,
                )
                .await?;
            }
            self.enforce_not_null(&mut updated_row, opts.ignore, false)?;
        }

        if !self.constraints.generated_cols.is_empty() {
            let sql_mode = super::coerce::sql_mode_from_vars(opts.user_variables);
            let gen_diags = self.constraints.evaluate_generated_columns(
                &mut updated_row,
                sql_mode,
                opts.ignore,
                1,
            )?;
            odku_warnings.extend(gen_diags);
            self.enforce_not_null(&mut updated_row, opts.ignore, false)?;
        }

        let old_bytes = self.layout.encode(&old_row)?;
        let updated_bytes = self.layout.encode(&updated_row)?;
        if updated_bytes == old_bytes {
            if self.has_after_update {
                if let Some(host) = self.trigger_host {
                    host.fire_triggers(
                        self.table,
                        self.columns,
                        TriggerTiming::After,
                        TriggerEvent::Update,
                        Some(&old_row),
                        Some(&mut updated_row),
                        ctx,
                    )
                    .await?;
                }
            }
            return Ok(InsertRowOutcome {
                affected_rows: 0,
                deleted_conflicts: 0,
                inserted: false,
                skipped: false,
                explicit_last_insert_id,
                warnings: odku_warnings,
            });
        }

        let mut auto_next: Option<u64> = None;
        for &idx in opts.auto_increment_indices {
            let given = match updated_row.get_opt(idx) {
                Some(Datum::Int(g)) if *g > 0 => Some(*g as u64),
                Some(Datum::UnsignedInt(g)) if *g > 0 => Some(*g),
                _ => None,
            };
            if let Some(given) = given {
                if let Some(mvcc) = self.mvcc {
                    mvcc.observe_auto_increment(self.layout.id, given).await?;
                }
                auto_next = Some(given.saturating_add(1));
            }
        }

        let outcome = self
            .update_row_inner(
                old_rk,
                &old_row,
                updated_row,
                None,
                auto_next,
                opts.ignore,
                already_locked_pk,
                false, // BEFORE UPDATE already fired above
                true,  // ODKU already checked unchanged above
                ctx,
            )
            .await?;

        odku_warnings.extend(outcome.warnings);
        Ok(InsertRowOutcome {
            affected_rows: if outcome.updated { 2 } else { 0 },
            deleted_conflicts: 0,
            inserted: false,
            skipped: outcome.skipped,
            explicit_last_insert_id,
            warnings: odku_warnings,
        })
    }

    /// Update a single locked row through the unified choke point.
    #[allow(clippy::too_many_arguments)]
    pub async fn update_row(
        &self,
        old_key: Vec<u8>,
        old_row: &Row,
        new_row: Row,
        row_version: Option<u64>,
        auto_next: Option<u64>,
        ignore: bool,
        skip_if_unchanged: bool,
        ctx: &mut TransactionContext,
    ) -> ExecutorResult<UpdateRowOutcome> {
        self.update_row_inner(
            old_key,
            old_row,
            new_row,
            row_version,
            auto_next,
            ignore,
            None,
            true,
            skip_if_unchanged,
            ctx,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn update_row_inner(
        &self,
        old_key: Vec<u8>,
        old_row: &Row,
        mut new_row: Row,
        row_version: Option<u64>,
        auto_next: Option<u64>,
        ignore: bool,
        already_locked_pk: Option<&[u8]>,
        fire_before_trigger: bool,
        skip_if_unchanged: bool,
        ctx: &mut TransactionContext,
    ) -> ExecutorResult<UpdateRowOutcome> {
        let mut warnings = Vec::new();

        // 0. Populate generated columns before BEFORE UPDATE triggers fire so
        // triggers can read `NEW.<gcol>` (recomputed again after BEFORE triggers).
        if fire_before_trigger
            && self.has_before_update
            && !self.constraints.generated_cols.is_empty()
        {
            let sql_mode = super::coerce::sql_mode_from_vars(&self.constraints.user_variables);
            let _ =
                self.constraints
                    .evaluate_generated_columns(&mut new_row, sql_mode, ignore, 1)?;
        }

        // 1. BEFORE UPDATE triggers (may mutate NEW.col in place)
        if fire_before_trigger && self.has_before_update {
            if let Some(host) = self.trigger_host {
                host.fire_triggers(
                    self.table,
                    self.columns,
                    TriggerTiming::Before,
                    TriggerEvent::Update,
                    Some(old_row),
                    Some(&mut new_row),
                    ctx,
                )
                .await?;
            }
            self.enforce_not_null(&mut new_row, ignore, false)?;
        }

        // 1b. Recompute generated columns after BEFORE UPDATE triggers and
        // before NOT NULL, unchanged-row check, PK/indexes, and CHECK constraints.
        if !self.constraints.generated_cols.is_empty() {
            let sql_mode = super::coerce::sql_mode_from_vars(&self.constraints.user_variables);
            let gen_diags =
                self.constraints
                    .evaluate_generated_columns(&mut new_row, sql_mode, ignore, 1)?;
            warnings.extend(gen_diags);
            self.enforce_not_null(&mut new_row, ignore, false)?;
        }

        // 2. Encode updated row & compute new storage key
        let new_value = self.layout.encode(&new_row)?;
        let new_key = self.compute_key(&new_row, None, Some(&old_key));

        // 2b. If requested and the row is unchanged after BEFORE UPDATE triggers,
        // skip the storage write and do not count it as modified (still fire AFTER
        // UPDATE triggers, matching MySQL).
        if skip_if_unchanged
            && new_key == old_key
            && !old_row.is_empty()
            && self.layout.encode(old_row)? == new_value
        {
            if self.has_after_update {
                if let Some(host) = self.trigger_host {
                    host.fire_triggers(
                        self.table,
                        self.columns,
                        TriggerTiming::After,
                        TriggerEvent::Update,
                        Some(old_row),
                        Some(&mut new_row),
                        ctx,
                    )
                    .await?;
                }
            }
            return Ok(UpdateRowOutcome {
                updated: false,
                skipped: false,
                new_key,
                final_row: new_row,
                warnings,
            });
        }

        // 3. PK-move locking & duplicate check + secondary unique index checking
        if new_key != old_key {
            let locked = ctx.locks_rows();
            let new_pk_lock = if locked && already_locked_pk != Some(new_key.as_slice()) {
                ctx.lock_for_insert(&new_key, true).await?
            } else {
                false
            };
            let taken = match read_current_row(&new_key, self.mvcc, ctx).await {
                Ok(v) => v.is_some(),
                Err(e) => {
                    if new_pk_lock {
                        ctx.unlock_record(&new_key);
                    }
                    return Err(e);
                }
            };
            if taken {
                if new_pk_lock {
                    ctx.unlock_record(&new_key);
                }
                let msg = format!(
                    "Duplicate entry '{}' for key '{}.PRIMARY'",
                    format_pk_duplicate_values(self.pk_column_indices, self.columns, &new_row),
                    self.table.table
                );
                if ignore {
                    warnings.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Warning,
                        code: 1062,
                        sqlstate: "23000".to_string(),
                        message: msg,
                    });
                    return Ok(UpdateRowOutcome {
                        updated: false,
                        skipped: true,
                        new_key: old_key,
                        final_row: old_row.clone(),
                        warnings,
                    });
                }
                return Err(ExecutorError::DuplicateKey(msg));
            }
            match lock_and_check_indexes(
                self.indexes,
                Some((&old_key, old_row)),
                (&new_key, &new_row),
                self.mvcc,
                ctx,
            )
            .await
            {
                Ok(UniqueCheckOutcome::Ok) => {}
                Ok(UniqueCheckOutcome::Duplicate(msg)) => {
                    if new_pk_lock {
                        ctx.unlock_record(&new_key);
                    }
                    if ignore {
                        warnings.push(crate::sql::DiagnosticCondition {
                            level: crate::sql::DiagnosticLevel::Warning,
                            code: 1062,
                            sqlstate: "23000".to_string(),
                            message: msg,
                        });
                        return Ok(UpdateRowOutcome {
                            updated: false,
                            skipped: true,
                            new_key: old_key,
                            final_row: old_row.clone(),
                            warnings,
                        });
                    }
                    return Err(ExecutorError::DuplicateKey(msg));
                }
                Err(e) => {
                    if new_pk_lock {
                        ctx.unlock_record(&new_key);
                    }
                    return Err(e);
                }
            }

            // 4. Enforce CHECK and child-side FOREIGN KEY constraints
            let eval_snap =
                super::eval::snapshot_eval_warnings_len(&self.constraints.user_variables);
            if let Err(e) = self
                .check_write_constraints(Some(old_row), &new_row, None, ctx)
                .await
            {
                if new_pk_lock {
                    ctx.unlock_record(&new_key);
                }
                if ignore {
                    if let ExecutorError::Mysql {
                        code: code @ (3819 | 1452 | 1369),
                        message,
                        ..
                    } = e
                    {
                        super::eval::downgrade_eval_errors_since(
                            &self.constraints.user_variables,
                            eval_snap,
                        );
                        warnings.push(crate::sql::DiagnosticCondition {
                            level: crate::sql::DiagnosticLevel::Warning,
                            code,
                            sqlstate: "01000".to_string(),
                            message,
                        });
                        return Ok(UpdateRowOutcome {
                            updated: false,
                            skipped: true,
                            new_key: old_key,
                            final_row: old_row.clone(),
                            warnings,
                        });
                    }
                }
                return Err(e);
            }

            // 5. Emit delete(old_key) + insert(new_key) + secondary index updates
            let write_mark = ctx.write_set_mark();
            let proof = DmlWriteProof::mint();
            let del = match row_version {
                Some(v) => RowChange::delete_with_version(old_key.clone(), v),
                None => RowChange::delete(old_key.clone()),
            };
            ctx.add_dml_change(del, proof);
            ctx.add_dml_change(
                RowChange::insert(new_key.clone(), new_value).with_auto_inc(auto_next),
                proof,
            );
            maintain_indexes(
                self.indexes,
                Some((&old_key, old_row)),
                Some((&new_key, &new_row)),
                ctx,
                proof,
            );

            // 5b. Enforce parent-side FOREIGN KEY ON UPDATE actions/cascades
            if self.constraints.has_parent_fks {
                if let Some(ref host) = self.constraints.fk_host {
                    if let Err(e) = host
                        .on_parent_update(
                            self.table,
                            old_row,
                            &new_row,
                            self.constraints.cascade_depth,
                            ctx,
                        )
                        .await
                    {
                        ctx.truncate_write_set(write_mark);
                        if new_pk_lock {
                            ctx.unlock_record(&new_key);
                        }
                        if ignore {
                            if let ExecutorError::Mysql {
                                code: code @ 1451,
                                message,
                                ..
                            } = e
                            {
                                warnings.push(crate::sql::DiagnosticCondition {
                                    level: crate::sql::DiagnosticLevel::Warning,
                                    code,
                                    sqlstate: "01000".to_string(),
                                    message,
                                });
                                return Ok(UpdateRowOutcome {
                                    updated: false,
                                    skipped: true,
                                    new_key: old_key,
                                    final_row: old_row.clone(),
                                    warnings,
                                });
                            }
                        }
                        return Err(e);
                    }
                }
            }
        } else {
            if let UniqueCheckOutcome::Duplicate(msg) = lock_and_check_indexes(
                self.indexes,
                Some((&old_key, old_row)),
                (&old_key, &new_row),
                self.mvcc,
                ctx,
            )
            .await?
            {
                if ignore {
                    warnings.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Warning,
                        code: 1062,
                        sqlstate: "23000".to_string(),
                        message: msg,
                    });
                    return Ok(UpdateRowOutcome {
                        updated: false,
                        skipped: true,
                        new_key: old_key,
                        final_row: old_row.clone(),
                        warnings,
                    });
                }
                return Err(ExecutorError::DuplicateKey(msg));
            }

            // 4. Enforce CHECK and child-side FOREIGN KEY constraints
            let eval_snap =
                super::eval::snapshot_eval_warnings_len(&self.constraints.user_variables);
            if let Err(e) = self
                .check_write_constraints(Some(old_row), &new_row, None, ctx)
                .await
            {
                if ignore {
                    if let ExecutorError::Mysql {
                        code: code @ (3819 | 1452 | 1369),
                        message,
                        ..
                    } = e
                    {
                        super::eval::downgrade_eval_errors_since(
                            &self.constraints.user_variables,
                            eval_snap,
                        );
                        warnings.push(crate::sql::DiagnosticCondition {
                            level: crate::sql::DiagnosticLevel::Warning,
                            code,
                            sqlstate: "01000".to_string(),
                            message,
                        });
                        return Ok(UpdateRowOutcome {
                            updated: false,
                            skipped: true,
                            new_key: old_key,
                            final_row: old_row.clone(),
                            warnings,
                        });
                    }
                }
                return Err(e);
            }

            // 5. Emit in-place update + secondary index updates
            let write_mark = ctx.write_set_mark();
            let proof = DmlWriteProof::mint();
            let upd = match row_version {
                Some(v) => RowChange::update_with_version(old_key.clone(), new_value, v),
                None => RowChange::update(old_key.clone(), new_value),
            };
            ctx.add_dml_change(upd.with_auto_inc(auto_next), proof);
            maintain_indexes(
                self.indexes,
                Some((&old_key, old_row)),
                Some((&old_key, &new_row)),
                ctx,
                proof,
            );

            // 5b. Enforce parent-side FOREIGN KEY ON UPDATE actions/cascades
            if self.constraints.has_parent_fks {
                if let Some(ref host) = self.constraints.fk_host {
                    if let Err(e) = host
                        .on_parent_update(
                            self.table,
                            old_row,
                            &new_row,
                            self.constraints.cascade_depth,
                            ctx,
                        )
                        .await
                    {
                        ctx.truncate_write_set(write_mark);
                        if ignore {
                            if let ExecutorError::Mysql {
                                code: code @ 1451,
                                message,
                                ..
                            } = e
                            {
                                warnings.push(crate::sql::DiagnosticCondition {
                                    level: crate::sql::DiagnosticLevel::Warning,
                                    code,
                                    sqlstate: "01000".to_string(),
                                    message,
                                });
                                return Ok(UpdateRowOutcome {
                                    updated: false,
                                    skipped: true,
                                    new_key: old_key,
                                    final_row: old_row.clone(),
                                    warnings,
                                });
                            }
                        }
                        return Err(e);
                    }
                }
            }
        }

        // 6. AFTER UPDATE triggers
        if self.has_after_update {
            if let Some(host) = self.trigger_host {
                host.fire_triggers(
                    self.table,
                    self.columns,
                    TriggerTiming::After,
                    TriggerEvent::Update,
                    Some(old_row),
                    Some(&mut new_row),
                    ctx,
                )
                .await?;
            }
        }

        Ok(UpdateRowOutcome {
            updated: true,
            skipped: false,
            new_key,
            final_row: new_row,
            warnings,
        })
    }

    /// Delete a single locked row through the unified choke point.
    pub async fn delete_row(
        &self,
        key: Vec<u8>,
        old_row: Option<&Row>,
        row_version: Option<u64>,
        ignore: bool,
        ctx: &mut TransactionContext,
    ) -> ExecutorResult<DeleteRowOutcome> {
        // 1. BEFORE DELETE triggers
        if self.has_before_delete {
            if let Some(host) = self.trigger_host {
                host.fire_triggers(
                    self.table,
                    self.columns,
                    TriggerTiming::Before,
                    TriggerEvent::Delete,
                    old_row,
                    None,
                    ctx,
                )
                .await?;
            }
        }

        // 2. Emit tombstone + secondary index deletes under DmlWriteProof
        let write_mark = ctx.write_set_mark();
        let proof = DmlWriteProof::mint();
        let del = match row_version {
            Some(v) => RowChange::delete_with_version(key.clone(), v),
            None => RowChange::delete(key.clone()),
        };
        ctx.add_dml_change(del, proof);
        if let Some(row) = old_row {
            maintain_indexes(self.indexes, Some((&key, row)), None, ctx, proof);
        }

        // 3. Parent-side FOREIGN KEY ON DELETE RESTRICT/CASCADE/SET NULL
        if self.constraints.has_parent_fks {
            if let (Some(ref host), Some(old)) = (&self.constraints.fk_host, old_row) {
                if let Err(e) = host
                    .on_parent_delete(self.table, old, self.constraints.cascade_depth, ctx)
                    .await
                {
                    ctx.truncate_write_set(write_mark);
                    if ignore {
                        if let ExecutorError::Mysql {
                            code: code @ 1451,
                            message,
                            ..
                        } = e
                        {
                            return Ok(DeleteRowOutcome {
                                deleted: false,
                                warning: Some((code, message)),
                            });
                        }
                    }
                    return Err(e);
                }
            }
        }

        // 4. AFTER DELETE triggers
        if self.has_after_delete {
            if let Some(host) = self.trigger_host {
                host.fire_triggers(
                    self.table,
                    self.columns,
                    TriggerTiming::After,
                    TriggerEvent::Delete,
                    old_row,
                    None,
                    ctx,
                )
                .await?;
            }
        }

        Ok(DeleteRowOutcome {
            deleted: true,
            warning: None,
        })
    }

    /// Insert a row into a freshly created `CREATE TABLE ... AS SELECT` table
    /// through the sealed write gate (intra-batch PK + secondary unique check).
    pub async fn insert_row_ctas(
        &self,
        key: Vec<u8>,
        value: Vec<u8>,
        row: &Row,
        ctx: &mut TransactionContext,
    ) -> ExecutorResult<()> {
        if !self.pk_column_indices.is_empty() && ctx.has_buffered_key(&key) {
            return Err(ExecutorError::DuplicateKey(format!(
                "Duplicate entry '{}' for key '{}.PRIMARY'",
                format_pk_duplicate_values(self.pk_column_indices, self.columns, row),
                self.table.table
            )));
        }
        if let UniqueCheckOutcome::Duplicate(msg) =
            lock_and_check_indexes(self.indexes, None, (&key, row), None, ctx).await?
        {
            return Err(ExecutorError::DuplicateKey(msg));
        }
        self.check_write_constraints(None, row, None, ctx).await?;
        let proof = DmlWriteProof::mint();
        ctx.add_dml_change(RowChange::insert(key.clone(), value), proof);
        maintain_indexes(self.indexes, None, Some((&key, row)), ctx, proof);
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn test_dml_write_proof() -> DmlWriteProof {
    DmlWriteProof::mint()
}
