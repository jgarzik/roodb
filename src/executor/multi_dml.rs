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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;

use crate::catalog::TableName;
use crate::planner::logical::ResolvedColumn;
use crate::server::session::UserVariables;
use crate::sql::resolver::parse_default_value;
use crate::txn::{LockMode, MvccStorage};

use super::constraints::TableConstraints;
use super::context::TransactionContext;
use super::datum::Datum;
use super::encoding::{table_key_end, table_key_prefix, TableId};
use super::error::{ExecutorError, ExecutorResult};
use super::eval::{StrictDmlGuard, StrictFlags};
use super::exec_expr::{eval, EvalCtx, ExecExpr};
use super::index_maint::TableIndexes;
use super::row::Row;
use super::row_mutator::RowMutator;
use super::rowcodec::TableLayout;
use super::trigger::TriggerHost;
use super::{Executor, DEFAULT_BATCH_SIZE};

/// Pad a decoded row with column defaults/NULLs if `ALTER TABLE ADD COLUMN`
/// added columns after this row was written to storage.
fn pad_row_to_columns(mut row: Row, columns: &[ResolvedColumn]) -> Row {
    if row.len() >= columns.len() {
        return row;
    }
    for col in &columns[row.len()..] {
        let val = if let Some(ref d) = col.default_value {
            Datum::from_literal(&parse_default_value(d))
        } else {
            Datum::Null
        };
        row.push(val);
    }
    row
}

/// Runtime descriptor for one target table in [`MultiDelete`].
pub struct MultiDeleteTargetExec {
    pub table: TableName,
    pub layout: TableLayout,
    pub columns: Vec<ResolvedColumn>,
    pub indexes: TableIndexes,
    pub constraints: TableConstraints,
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
                        &target.constraints,
                    );
                    let old_row = if mutator.needs_row_for_delete() {
                        match target.layout.decode(&data) {
                            Ok(r) => Some(pad_row_to_columns(r, &target.columns)),
                            Err(e) => {
                                if new_lock {
                                    ctx.unlock_record(&storage_key);
                                }
                                return Err(e);
                            }
                        }
                    } else {
                        None
                    };
                    let outcome = match mutator
                        .delete_row(
                            storage_key.clone(),
                            old_row.as_ref(),
                            row_version,
                            self.ignore,
                            ctx,
                        )
                        .await
                    {
                        Ok(o) => o,
                        Err(e) => {
                            if new_lock {
                                ctx.unlock_record(&storage_key);
                            }
                            return Err(e);
                        }
                    };
                    if outcome.deleted {
                        self.rows_deleted += 1;
                    }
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
    pub constraints: TableConstraints,
    pub col_offset: usize,
    pub key_col_index: usize,
    pub assignments: Vec<(ResolvedColumn, Arc<ExecExpr>)>,
}

/// Join-driven multi-table `UPDATE` executor.
pub struct MultiUpdate {
    source: Box<dyn Executor>,
    targets: Vec<MultiUpdateTargetExec>,
    /// Textual left-to-right assignment order as `(target_idx, assign_idx)`.
    assign_order: Vec<(usize, usize)>,
    params: Arc<[Datum]>,
    mvcc: Arc<MvccStorage>,
    txn_context: Option<TransactionContext>,
    user_variables: UserVariables,
    trigger_host: Option<Arc<dyn TriggerHost>>,
    ignore: bool,
    rows_updated: u64,
    rows_matched: u64,
    done: bool,
    diagnostics: Vec<crate::sql::DiagnosticCondition>,
}

/// Staged in-flight row update for one target alias within a single join row.
struct StagedTargetUpdate {
    current_key: Vec<u8>,
    orig_key: Vec<u8>,
    old_row: Row,
    updated_row: Row,
    row_version: Option<u64>,
    new_lock: bool,
    skipped: bool,
}

impl MultiUpdate {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        source: Box<dyn Executor>,
        targets: Vec<MultiUpdateTargetExec>,
        assign_order: Vec<(usize, usize)>,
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
            assign_order,
            params,
            mvcc,
            txn_context,
            user_variables,
            trigger_host,
            ignore,
            rows_updated: 0,
            rows_matched: 0,
            done: false,
            diagnostics: Vec::new(),
        }
    }

    /// Resolve the current storage key for `(table_id, orig_key)` following any
    /// PK moves applied earlier in this statement (e.g. by a `BEFORE UPDATE`
    /// trigger or an earlier alias of the same table).
    fn resolve_live_key(
        remapped_keys: &HashMap<(TableId, Vec<u8>), Vec<u8>>,
        table_id: TableId,
        orig_key: &[u8],
    ) -> Vec<u8> {
        let mut cur = orig_key.to_vec();
        let mut hops = 0;
        while let Some(next) = remapped_keys.get(&(table_id, cur.clone())) {
            if *next == cur || hops >= 8 {
                break;
            }
            cur = next.clone();
            hops += 1;
        }
        cur
    }

    /// Commit one staged target row through [`RowMutator`] and update
    /// `remapped_keys`, `live_rows_cache`, and `eval_join_row`.
    #[allow(clippy::too_many_arguments)]
    async fn flush_staged_target(
        target: &MultiUpdateTargetExec,
        staged: StagedTargetUpdate,
        mvcc: &MvccStorage,
        trigger_host: Option<&Arc<dyn TriggerHost>>,
        ignore: bool,
        ctx: &mut TransactionContext,
        remapped_keys: &mut HashMap<(TableId, Vec<u8>), Vec<u8>>,
        live_rows_cache: &mut HashMap<(TableId, Vec<u8>), Row>,
        eval_join_row: &mut Row,
        rows_updated: &mut u64,
        rows_matched: &mut u64,
        diagnostics: &mut Vec<crate::sql::DiagnosticCondition>,
    ) -> ExecutorResult<()> {
        *rows_matched += 1;
        if staged.skipped {
            if staged.new_lock && !ctx.locks_gaps() {
                ctx.unlock_record(&staged.current_key);
            }
            return Ok(());
        }

        let mut staged = staged;
        if !target.constraints.on_update_ts_cols.is_empty() {
            let explicit_cols: Vec<usize> =
                target.assignments.iter().map(|(c, _)| c.index).collect();
            target.constraints.apply_on_update_timestamps(
                &staged.old_row,
                &mut staged.updated_row,
                &explicit_cols,
                &target.constraints.user_variables,
            );
        }

        let mutator = RowMutator::new(
            &target.table,
            &target.layout,
            &target.columns,
            &target.pk_column_indices,
            &target.indexes,
            Some(mvcc),
            trigger_host,
            &target.constraints,
        );

        let outcome = match mutator
            .update_row(
                staged.current_key.clone(),
                &staged.old_row,
                staged.updated_row,
                staged.row_version,
                None,
                ignore,
                true,
                ctx,
            )
            .await
        {
            Ok(o) => o,
            Err(e) => {
                if staged.new_lock {
                    ctx.unlock_record(&staged.current_key);
                }
                return Err(e);
            }
        };

        diagnostics.extend(outcome.warnings);

        if outcome.skipped {
            if staged.new_lock && !ctx.locks_gaps() {
                ctx.unlock_record(&staged.current_key);
            }
            return Ok(());
        }

        if outcome.new_key != staged.current_key {
            remapped_keys.insert(
                (target.layout.id, staged.current_key.clone()),
                outcome.new_key.clone(),
            );
            remapped_keys.insert(
                (target.layout.id, staged.orig_key.clone()),
                outcome.new_key.clone(),
            );
        }
        // Keep eval_join_row and live_rows_cache synced with post-BEFORE-UPDATE
        // row values so downstream targets & fan-out rows see the live row.
        for col_idx in 0..outcome.final_row.len() {
            if let Some(d) = outcome.final_row.get_opt(col_idx) {
                let _ = eval_join_row.set(target.col_offset + col_idx, d.clone());
            }
        }
        live_rows_cache.insert(
            (target.layout.id, outcome.new_key.clone()),
            outcome.final_row,
        );

        if outcome.updated {
            *rows_updated += 1;
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for MultiUpdate {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows_updated = 0;
        self.rows_matched = 0;
        self.diagnostics.clear();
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

        // Build effective assignment evaluation order (falls back to sequential
        // per-target order if assign_order was not populated).
        let effective_order: Vec<(usize, usize)> = if !self.assign_order.is_empty() {
            self.assign_order.clone()
        } else {
            self.targets
                .iter()
                .enumerate()
                .flat_map(|(t_idx, t)| (0..t.assignments.len()).map(move |a_idx| (t_idx, a_idx)))
                .collect()
        };

        // Per-target-alias deduplication: each alias updates a physical row at most
        // once across join fan-out, while two distinct aliases of the same table
        // (`UPDATE t1 AS A, t1 AS B SET A.a = 1, B.b = 2`) both apply their own
        // column updates onto the live row in the transaction's write set.
        let mut seen_keys: Vec<HashSet<Vec<u8>>> =
            (0..self.targets.len()).map(|_| HashSet::new()).collect();
        // Tracks PK remaps caused by PK updates or BEFORE UPDATE triggers so
        // later aliases/rows targeting the same physical row find it live.
        let mut remapped_keys: HashMap<(TableId, Vec<u8>), Vec<u8>> = HashMap::new();
        // Tracks live row values after updates so join fan-out rows where an
        // earlier target is deduplicated still see its updated column values.
        let mut live_rows_cache: HashMap<(TableId, Vec<u8>), Row> = HashMap::new();

        let mut matched_row_num: u64 = 0;
        let mut batch = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        loop {
            batch.clear();
            self.source.next_batch(&mut batch).await?;
            if batch.is_empty() {
                break;
            }
            super::cancel::yield_checkpoint().await?;

            for join_row in &batch {
                matched_row_num += 1;
                // Working copy of the join row updated left-to-right as assignments
                // execute, matching MySQL's left-to-right SET evaluation semantics.
                let mut eval_join_row = join_row.clone();

                // Pre-refresh driving-table or self-joined target slices whose row
                // was already updated by an earlier join row. Non-driving tables
                // (`t_idx > 0` without a self-join) follow MySQL's buffered update
                // semantics so later join fan-out rows still read their original
                // values (e.g. `UPDATE t1 STRAIGHT_JOIN t2 SET t1.d=t2.d, t2.d=30`).
                for (t_idx, target) in self.targets.iter().enumerate() {
                    let is_self_joined = self
                        .targets
                        .iter()
                        .enumerate()
                        .any(|(j, other)| j != t_idx && other.layout.id == target.layout.id);
                    if t_idx > 0 && !is_self_joined {
                        continue;
                    }
                    if let Some(Datum::Bytes(orig_key)) = join_row.get_opt(target.key_col_index) {
                        let live_key =
                            Self::resolve_live_key(&remapped_keys, target.layout.id, orig_key);
                        if let Some(cached) = live_rows_cache.get(&(target.layout.id, live_key)) {
                            for col_idx in 0..cached.len() {
                                if let Some(d) = cached.get_opt(col_idx) {
                                    let _ =
                                        eval_join_row.set(target.col_offset + col_idx, d.clone());
                                }
                            }
                        }
                    }
                }

                // Staged per-target updates for this join row (lazily loaded in
                // exact textual SET order so interleaved SET t1.a=..., t2.b=t1.a,
                // t1.c=t2.b evaluates left-to-right).
                let mut staged: Vec<Option<StagedTargetUpdate>> =
                    (0..self.targets.len()).map(|_| None).collect();
                let mut touch_order: Vec<usize> = Vec::with_capacity(self.targets.len());
                let mut skip_target: Vec<bool> = vec![false; self.targets.len()];

                // Helper closure to release any newly acquired locks on error.
                let unlock_all_staged =
                    |staged: &mut [Option<StagedTargetUpdate>], ctx: &TransactionContext| {
                        for slot in staged.iter_mut() {
                            if let Some(st) = slot.take() {
                                if st.new_lock {
                                    ctx.unlock_record(&st.current_key);
                                }
                            }
                        }
                    };

                for &(t_idx, a_idx) in &effective_order {
                    if skip_target[t_idx] {
                        continue;
                    }
                    let target = &self.targets[t_idx];

                    // Lazily lock and load this target's row on its first assignment.
                    if staged[t_idx].is_none() {
                        let orig_key = match join_row.get_opt(target.key_col_index) {
                            Some(Datum::Bytes(k)) => k.clone(),
                            // NULL-extended row on unmatched side of LEFT/RIGHT JOIN: skip.
                            Some(Datum::Null) | None => {
                                skip_target[t_idx] = true;
                                continue;
                            }
                            Some(_) => {
                                if let Some(ref ctx) = self.txn_context {
                                    unlock_all_staged(&mut staged, ctx);
                                }
                                return Err(ExecutorError::Internal(
                                    "MultiUpdate expected storage key bytes".to_string(),
                                ));
                            }
                        };

                        let mut current_key =
                            Self::resolve_live_key(&remapped_keys, target.layout.id, &orig_key);

                        // If an earlier staged target alias in this same join row
                        // holds the SAME physical row (e.g. `UPDATE t1 A, t1 B SET A.x=1, B.y=2`),
                        // flush that earlier alias first so `B` reads `A`'s live changes.
                        let conflicting_earlier: Option<usize> =
                            staged.iter().enumerate().find_map(|(other_idx, slot)| {
                                slot.as_ref().and_then(|st| {
                                    (other_idx != t_idx
                                        && self.targets[other_idx].layout.id == target.layout.id
                                        && st.current_key == current_key)
                                        .then_some(other_idx)
                                })
                            });
                        if let Some(other_idx) = conflicting_earlier {
                            let other_staged = staged[other_idx].take().unwrap();
                            let ctx = self.txn_context.as_mut().ok_or_else(|| {
                                ExecutorError::Internal(
                                    "UPDATE requires transaction context".to_string(),
                                )
                            })?;
                            if let Err(e) = Self::flush_staged_target(
                                &self.targets[other_idx],
                                other_staged,
                                &self.mvcc,
                                self.trigger_host.as_ref(),
                                self.ignore,
                                ctx,
                                &mut remapped_keys,
                                &mut live_rows_cache,
                                &mut eval_join_row,
                                &mut self.rows_updated,
                                &mut self.rows_matched,
                                &mut self.diagnostics,
                            )
                            .await
                            {
                                unlock_all_staged(&mut staged, ctx);
                                return Err(e);
                            }
                            // Re-resolve key in case flushing `other_idx` moved the PK.
                            current_key =
                                Self::resolve_live_key(&remapped_keys, target.layout.id, &orig_key);
                        }

                        if !seen_keys[t_idx].insert(orig_key.clone()) {
                            skip_target[t_idx] = true;
                            continue;
                        }

                        let ctx = self.txn_context.as_mut().ok_or_else(|| {
                            ExecutorError::Internal(
                                "UPDATE requires transaction context".to_string(),
                            )
                        })?;

                        let mut new_lock = false;
                        let current = if ctx.locks_rows() {
                            match ctx.lock_record(&current_key, LockMode::Exclusive).await {
                                Ok(nl) => {
                                    new_lock = nl;
                                    match self.mvcc.get_current(&current_key).await {
                                        Ok(v) => v,
                                        Err(e) => {
                                            if new_lock {
                                                ctx.unlock_record(&current_key);
                                            }
                                            unlock_all_staged(&mut staged, ctx);
                                            return Err(e.into());
                                        }
                                    }
                                }
                                Err(e) => {
                                    unlock_all_staged(&mut staged, ctx);
                                    return Err(e);
                                }
                            }
                        } else {
                            match self
                                .mvcc
                                .get_with_version(&current_key, &ctx.read_view)
                                .await
                            {
                                Ok(v) => v,
                                Err(e) => {
                                    unlock_all_staged(&mut staged, ctx);
                                    return Err(e.into());
                                }
                            }
                        };
                        let live = ctx.with_own_change(&current_key, current);
                        let Some((old_bytes, row_version)) = live else {
                            if new_lock && !ctx.locks_gaps() {
                                ctx.unlock_record(&current_key);
                            }
                            skip_target[t_idx] = true;
                            continue;
                        };

                        let old_row = match target.layout.decode(&old_bytes) {
                            Ok(r) => pad_row_to_columns(r, &target.columns),
                            Err(e) => {
                                if new_lock {
                                    ctx.unlock_record(&current_key);
                                }
                                unlock_all_staged(&mut staged, ctx);
                                return Err(e);
                            }
                        };
                        let updated_row = old_row.clone();

                        // Refresh this target's slice of eval_join_row from the live row.
                        for col_idx in 0..old_row.len() {
                            if let Some(d) = old_row.get_opt(col_idx) {
                                let _ = eval_join_row.set(target.col_offset + col_idx, d.clone());
                            }
                        }

                        staged[t_idx] = Some(StagedTargetUpdate {
                            current_key,
                            orig_key,
                            old_row,
                            updated_row,
                            row_version,
                            new_lock,
                            skipped: false,
                        });
                        touch_order.push(t_idx);
                    }

                    let st = staged[t_idx].as_mut().unwrap();
                    if st.skipped {
                        continue;
                    }

                    let has_before_update = self.trigger_host.as_ref().is_some_and(|h| {
                        h.has_triggers(
                            &target.table,
                            crate::catalog::TriggerTiming::Before,
                            crate::catalog::TriggerEvent::Update,
                        )
                    });

                    let (col, expr) = &target.assignments[a_idx];
                    let eval_ctx = EvalCtx::with_strict(
                        &eval_join_row,
                        &self.params,
                        &self.user_variables,
                        strict,
                    );
                    let raw_val = match eval!(expr, &eval_ctx) {
                        Ok(v) => v,
                        Err(_) if self.ignore => {
                            st.skipped = true;
                            continue;
                        }
                        Err(e) => {
                            if let Some(ref ctx) = self.txn_context {
                                unlock_all_staged(&mut staged, ctx);
                            }
                            return Err(e);
                        }
                    };

                    let sql_mode = super::coerce::sql_mode_from_vars(&self.user_variables);
                    let mut new_val = match super::coerce::coerce_for_column_def(
                        raw_val,
                        col,
                        super::coerce::CoerceContext {
                            col_name: &col.name,
                            table_name: Some(target.table.table.as_str()),
                            row_num: matched_row_num,
                            sql_mode,
                            ignore: self.ignore,
                        },
                    ) {
                        Ok(outcome) => {
                            self.diagnostics.extend(outcome.diagnostics);
                            outcome.value
                        }
                        Err(e) => {
                            if let Some(ref ctx) = self.txn_context {
                                unlock_all_staged(&mut staged, ctx);
                            }
                            return Err(e);
                        }
                    };

                    if !col.nullable && new_val.is_null() && !has_before_update {
                        if self.ignore || !sql_mode.is_strict() {
                            self.diagnostics.push(crate::sql::DiagnosticCondition {
                                level: crate::sql::DiagnosticLevel::Warning,
                                code: 1048,
                                sqlstate: "23000".to_string(),
                                message: format!("Column '{}' cannot be null", col.name),
                            });
                            new_val = if let Some(d) = target
                                .columns
                                .get(col.index)
                                .and_then(|c| c.default_value.as_ref())
                            {
                                super::eval::eval_default_datum(d, Some(&self.user_variables))
                            } else {
                                super::coerce::implicit_default_for_resolved_column(col)
                            };
                        } else {
                            if let Some(ref ctx) = self.txn_context {
                                unlock_all_staged(&mut staged, ctx);
                            }
                            return Err(ExecutorError::NullValue(format!(
                                "Column '{}' cannot be null",
                                col.name
                            )));
                        }
                    }

                    if let Err(e) = st.updated_row.set(col.index, new_val.clone()) {
                        if let Some(ref ctx) = self.txn_context {
                            unlock_all_staged(&mut staged, ctx);
                        }
                        return Err(e);
                    }
                    let _ = eval_join_row.set(target.col_offset + col.index, new_val);
                }

                // Flush all remaining staged targets in first-touched order.
                for t_idx in touch_order {
                    if let Some(st) = staged[t_idx].take() {
                        let ctx = self.txn_context.as_mut().ok_or_else(|| {
                            ExecutorError::Internal(
                                "UPDATE requires transaction context".to_string(),
                            )
                        })?;
                        if let Err(e) = Self::flush_staged_target(
                            &self.targets[t_idx],
                            st,
                            &self.mvcc,
                            self.trigger_host.as_ref(),
                            self.ignore,
                            ctx,
                            &mut remapped_keys,
                            &mut live_rows_cache,
                            &mut eval_join_row,
                            &mut self.rows_updated,
                            &mut self.rows_matched,
                            &mut self.diagnostics,
                        )
                        .await
                        {
                            unlock_all_staged(&mut staged, ctx);
                            return Err(e);
                        }
                    }
                }
            }
        }

        self.done = true;
        out.push(Row::new(vec![
            Datum::Int(self.rows_updated as i64),
            Datum::Int(0),
            Datum::Int(self.rows_matched as i64),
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
