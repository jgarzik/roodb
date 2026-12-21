//! `CHECK` and `FOREIGN KEY` constraint validation, compilation, and helpers.
//!
//! Shared between DDL (`CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `TRUNCATE`)
//! and runtime DML enforcement inside [`super::row_mutator::RowMutator`].

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use parking_lot::RwLock;
use sqlparser::ast as sp;

use crate::catalog::{
    Catalog, CheckConstraintDef, CheckConstraintSpec, ColumnDef, DataType, ForeignKeyDef,
    ForeignKeySpec, ForeignKeyTarget, IndexPartSpec, IndexSpec, ReferentialAction, TableDef,
    TableName,
};
use crate::executor::encoding::TableId;
use crate::planner::logical::ResolvedColumn;
use crate::server::session::UserVariables;
use crate::sql::{Parser, Resolver};
use crate::txn::{LockMode, MvccStorage};

use super::context::TransactionContext;
use super::datum::Datum;
use super::error::{ExecutorError, ExecutorResult};
use super::exec_expr::{evaluate, EvalCtx, ExecExpr};
use super::index_maint::{self, read_current_row, TableIndexes};
use super::row::Row;
use super::row_mutator::RowMutator;
use super::rowcodec::TableLayout;

/// Maximum recursive cascade depth for `ON DELETE/UPDATE CASCADE | SET NULL`
/// (matches InnoDB's documented limit of 15).
pub const MAX_FK_CASCADE_DEPTH: u32 = 15;

/// Boxed future helper for mutually recursive `RowMutator` <-> `FkRuntimeHost`
/// cascade calls.
pub type ConstraintFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Verified, `S`-locked parent exact-PK keys prefetched in one batched
/// `MultiGet` before a multi-row child `INSERT` / `LOAD DATA`.
#[derive(Debug, Default)]
pub struct PrefetchedParents {
    existing_keys: HashSet<Vec<u8>>,
}

impl PrefetchedParents {
    #[inline]
    pub fn contains(&self, key: &[u8]) -> bool {
        self.existing_keys.contains(key)
    }
}

/// Shared runtime host enabling [`RowMutator`] to enforce child-side and
/// parent-side `FOREIGN KEY` constraints (`RESTRICT`, `NO ACTION`, `CASCADE`,
/// `SET NULL`) with InnoDB `S`/`X` row locking and recursive cascades.
pub struct FkRuntimeHost {
    catalog: Arc<RwLock<Catalog>>,
    mvcc: Arc<MvccStorage>,
    user_variables: UserVariables,
    foreign_key_checks: bool,
}

impl FkRuntimeHost {
    pub fn new(
        catalog: Arc<RwLock<Catalog>>,
        mvcc: Arc<MvccStorage>,
        user_variables: UserVariables,
        foreign_key_checks: bool,
    ) -> Self {
        Self {
            catalog,
            mvcc,
            user_variables,
            foreign_key_checks,
        }
    }

    #[inline]
    pub fn foreign_key_checks(&self) -> bool {
        self.foreign_key_checks
    }

    /// Batch-prefetch exact-PK parent keys for a multi-row child `INSERT` using
    /// `MvccStorage::multi_get_current`, acquiring `S`-locks in sorted order.
    pub async fn prefetch_child_fks(
        &self,
        child_table: &TableName,
        rows: &[Row],
        ctx: &TransactionContext,
    ) -> ExecutorResult<PrefetchedParents> {
        let mut out = PrefetchedParents::default();
        if !self.foreign_key_checks || rows.len() < 2 {
            return Ok(out);
        }

        // Snapshot exact-PK child FK descriptors without holding catalog lock across await.
        struct ExactPkFk {
            child_positions: Vec<usize>,
            parent_def: TableDef,
            parent_pk_idx: crate::catalog::IndexDef,
            is_self_ref: bool,
        }
        let specs: Vec<ExactPkFk> = {
            let cat = self.catalog.read();
            let Some(child) = cat.get_table(child_table) else {
                return Ok(out);
            };
            let mut list = Vec::new();
            for fk in &child.foreign_keys {
                let ForeignKeyTarget::Bound {
                    table_id,
                    column_ids: parent_col_ids,
                } = &fk.target
                else {
                    continue;
                };
                if *table_id == child.id {
                    // Self-referencing rows may depend on earlier rows in the same batch;
                    // skip prefetch so each row sees prior inserts in ctx.
                    continue;
                }
                let Some(parent) = cat.table_by_id(*table_id) else {
                    continue;
                };
                let Some(pidx) = parent.find_supporting_index(parent_col_ids) else {
                    continue;
                };
                if !(pidx.is_primary() && pidx.parts.len() == parent_col_ids.len()) {
                    continue;
                }
                let child_positions: Vec<usize> = fk
                    .column_ids
                    .iter()
                    .filter_map(|&cid| child.get_column_index_by_id(cid))
                    .collect();
                if child_positions.len() != fk.column_ids.len() {
                    continue;
                }
                list.push(ExactPkFk {
                    child_positions,
                    parent_def: parent.clone(),
                    parent_pk_idx: pidx.clone(),
                    is_self_ref: false,
                });
            }
            list
        };

        if specs.is_empty() {
            return Ok(out);
        }

        // Deduplicate and sort candidate parent PK keys (deterministic lock order).
        let mut keys_to_fetch: BTreeSet<Vec<u8>> = BTreeSet::new();
        for spec in &specs {
            if spec.is_self_ref {
                continue;
            }
            for row in rows {
                let mut vals = Vec::with_capacity(spec.child_positions.len());
                let mut has_null = false;
                for &pos in &spec.child_positions {
                    let d = row.get(pos).cloned().unwrap_or(Datum::Null);
                    if d.is_null() {
                        has_null = true;
                        break;
                    }
                    vals.push(d);
                }
                if has_null {
                    continue;
                }
                let pk_key = encode_fk_lookup_prefix(&spec.parent_def, &spec.parent_pk_idx, &vals);
                match ctx.get_buffered(&pk_key) {
                    Some(Some(_)) => {
                        out.existing_keys.insert(pk_key);
                    }
                    Some(None) => {}
                    None => {
                        keys_to_fetch.insert(pk_key);
                    }
                }
            }
        }

        if keys_to_fetch.is_empty() {
            return Ok(out);
        }

        let sorted_keys: Vec<Vec<u8>> = keys_to_fetch.into_iter().collect();
        let mut newly_locked = Vec::with_capacity(sorted_keys.len());
        if ctx.locks_rows() {
            for k in &sorted_keys {
                match ctx.lock_record(k, LockMode::Shared).await {
                    Ok(acquired) => newly_locked.push(acquired),
                    Err(e) => {
                        for (i, acq) in newly_locked.into_iter().enumerate() {
                            if acq {
                                ctx.unlock_record(&sorted_keys[i]);
                            }
                        }
                        return Err(e);
                    }
                }
            }
        }
        let fetched = match self.mvcc.multi_get_current(&sorted_keys).await {
            Ok(f) => f,
            Err(e) => {
                if ctx.locks_rows() {
                    for (i, acq) in newly_locked.into_iter().enumerate() {
                        if acq {
                            ctx.unlock_record(&sorted_keys[i]);
                        }
                    }
                }
                return Err(e.into());
            }
        };
        for (i, (k, val)) in sorted_keys.into_iter().zip(fetched).enumerate() {
            if val.is_some() {
                out.existing_keys.insert(k);
            } else if ctx.locks_rows() && newly_locked.get(i).copied().unwrap_or(false) {
                ctx.unlock_record(&k);
            }
        }
        Ok(out)
    }

    /// Enforce child-side `FOREIGN KEY` constraints on `INSERT` / `UPDATE` of
    /// `child_table`.
    pub async fn check_child_fks(
        &self,
        child_table: &TableName,
        old_row: Option<&Row>,
        new_row: &Row,
        prefetched: Option<&PrefetchedParents>,
        ctx: &TransactionContext,
    ) -> ExecutorResult<()> {
        if !self.foreign_key_checks {
            return Ok(());
        }

        // Snapshot child + referenced parent metadata without holding catalog lock across await.
        enum ResolvedParent {
            Missing {
                parent_name: TableName,
                parent_col_names: Vec<String>,
            },
            Found {
                parent: Box<TableDef>,
                parent_idx: crate::catalog::IndexDef,
                parent_col_ids: Vec<u32>,
                parent_col_names: Vec<String>,
            },
        }
        struct ChildFkPlan {
            child_def: TableDef,
            fk: ForeignKeyDef,
            child_positions: Vec<usize>,
            target: ResolvedParent,
        }

        let plans: Vec<ChildFkPlan> = {
            let cat = self.catalog.read();
            let Some(child) = cat.get_table(child_table) else {
                return Ok(());
            };
            if child.foreign_keys.is_empty() {
                return Ok(());
            }
            let mut list = Vec::with_capacity(child.foreign_keys.len());
            for fk in &child.foreign_keys {
                let child_positions: Vec<usize> = fk
                    .column_ids
                    .iter()
                    .filter_map(|&cid| child.get_column_index_by_id(cid))
                    .collect();
                if child_positions.len() != fk.column_ids.len() {
                    continue;
                }
                let target = match &fk.target {
                    ForeignKeyTarget::Bound {
                        table_id,
                        column_ids,
                    } => {
                        let parent_opt = if *table_id == child.id {
                            Some(child)
                        } else {
                            cat.table_by_id(*table_id)
                        };
                        match parent_opt {
                            Some(parent) => {
                                let parent_col_names: Vec<String> = column_ids
                                    .iter()
                                    .filter_map(|&cid| {
                                        parent.get_column_by_id(cid).map(|c| c.name.clone())
                                    })
                                    .collect();
                                match parent.find_supporting_index(column_ids) {
                                    Some(pidx) => ResolvedParent::Found {
                                        parent: Box::new(parent.clone()),
                                        parent_idx: pidx.clone(),
                                        parent_col_ids: column_ids.clone(),
                                        parent_col_names,
                                    },
                                    None => ResolvedParent::Missing {
                                        parent_name: parent.name.clone(),
                                        parent_col_names,
                                    },
                                }
                            }
                            None => ResolvedParent::Missing {
                                parent_name: TableName::new(&child.name.database, "<dropped>"),
                                parent_col_names: Vec::new(),
                            },
                        }
                    }
                    ForeignKeyTarget::Unbound {
                        table_name,
                        column_names,
                    } => {
                        if let Some(parent) = cat.get_table(table_name) {
                            let rcols: Vec<String> = if column_names.is_empty() {
                                parent.primary_key().unwrap_or_default()
                            } else {
                                column_names.clone()
                            };
                            let pids: Option<Vec<u32>> = rcols
                                .iter()
                                .map(|n| parent.get_column_ci(n).map(|c| c.id))
                                .collect();
                            if let Some(parent_col_ids) = pids {
                                if let Some(pidx) = parent.find_supporting_index(&parent_col_ids) {
                                    ResolvedParent::Found {
                                        parent: Box::new(parent.clone()),
                                        parent_idx: pidx.clone(),
                                        parent_col_ids,
                                        parent_col_names: rcols,
                                    }
                                } else {
                                    ResolvedParent::Missing {
                                        parent_name: table_name.clone(),
                                        parent_col_names: rcols,
                                    }
                                }
                            } else {
                                ResolvedParent::Missing {
                                    parent_name: table_name.clone(),
                                    parent_col_names: rcols,
                                }
                            }
                        } else {
                            ResolvedParent::Missing {
                                parent_name: table_name.clone(),
                                parent_col_names: column_names.clone(),
                            }
                        }
                    }
                };
                list.push(ChildFkPlan {
                    child_def: child.clone(),
                    fk: fk.clone(),
                    child_positions,
                    target,
                });
            }
            list
        };

        for plan in &plans {
            let new_vals: Vec<Datum> = plan
                .child_positions
                .iter()
                .map(|&pos| new_row.get(pos).cloned().unwrap_or(Datum::Null))
                .collect();

            match &plan.target {
                ResolvedParent::Missing {
                    parent_name,
                    parent_col_names,
                } => {
                    if check_fk_null_semantics(
                        &new_vals,
                        plan.fk.match_option,
                        &plan.child_def,
                        &plan.fk,
                        parent_name,
                        parent_col_names,
                    )? {
                        continue;
                    }
                    if let Some(old) = old_row {
                        let old_vals: Vec<Datum> = plan
                            .child_positions
                            .iter()
                            .map(|&pos| old.get(pos).cloned().unwrap_or(Datum::Null))
                            .collect();
                        if old_vals == new_vals {
                            continue;
                        }
                    }
                    let detail = format_fk_violation_detail(
                        &plan.child_def,
                        &plan.fk,
                        parent_name,
                        parent_col_names,
                    );
                    return Err(ExecutorError::mysql(
                        1452,
                        "23000",
                        format!(
                            "Cannot add or update a child row: a foreign key constraint fails {detail}"
                        ),
                    ));
                }
                ResolvedParent::Found {
                    parent,
                    parent_idx,
                    parent_col_ids,
                    parent_col_names,
                } => {
                    if check_fk_null_semantics(
                        &new_vals,
                        plan.fk.match_option,
                        &plan.child_def,
                        &plan.fk,
                        &parent.name,
                        parent_col_names,
                    )? {
                        continue;
                    }
                    let new_prefix = encode_fk_lookup_prefix(parent, parent_idx, &new_vals);
                    // On UPDATE, if FK columns did not change (under the parent index's
                    // exact collation encoding), skip re-checking the parent.
                    if let Some(old) = old_row {
                        let old_vals: Vec<Datum> = plan
                            .child_positions
                            .iter()
                            .map(|&pos| old.get(pos).cloned().unwrap_or(Datum::Null))
                            .collect();
                        if !old_vals.iter().any(Datum::is_null)
                            && encode_fk_lookup_prefix(parent, parent_idx, &old_vals) == new_prefix
                        {
                            continue;
                        }
                    }
                    // Self-referencing row referencing itself passes immediately.
                    if parent.id == plan.child_def.id {
                        let self_parent_vals: Vec<Datum> = parent_col_ids
                            .iter()
                            .filter_map(|&cid| {
                                parent
                                    .get_column_index_by_id(cid)
                                    .map(|pos| new_row.get(pos).cloned().unwrap_or(Datum::Null))
                            })
                            .collect();
                        if self_parent_vals.len() == parent_col_ids.len()
                            && !self_parent_vals.iter().any(Datum::is_null)
                            && encode_fk_lookup_prefix(parent, parent_idx, &self_parent_vals)
                                == new_prefix
                        {
                            continue;
                        }
                    }
                    let exact_pk =
                        parent_idx.is_primary() && parent_idx.parts.len() == parent_col_ids.len();
                    if exact_pk
                        && prefetched.is_some_and(|p| p.contains(&new_prefix))
                        && !matches!(ctx.get_buffered(&new_prefix), Some(None))
                    {
                        continue;
                    }
                    let matches = self
                        .find_matching_rows(
                            parent,
                            parent_idx,
                            parent_col_ids,
                            &new_prefix,
                            LockMode::Shared,
                            true,
                            ctx,
                        )
                        .await?;
                    if matches.is_empty() {
                        let detail = format_fk_violation_detail(
                            &plan.child_def,
                            &plan.fk,
                            &parent.name,
                            parent_col_names,
                        );
                        return Err(ExecutorError::mysql(
                            1452,
                            "23000",
                            format!(
                                "Cannot add or update a child row: a foreign key constraint fails {detail}"
                            ),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// Enforce parent-side `FOREIGN KEY` actions (`RESTRICT`, `NO ACTION`,
    /// `CASCADE`, `SET NULL`) after deleting `old_row` from `parent_table`.
    pub fn on_parent_delete<'a>(
        &'a self,
        parent_table: &'a TableName,
        old_row: &'a Row,
        cascade_depth: u32,
        ctx: &'a mut TransactionContext,
    ) -> ConstraintFuture<'a, ExecutorResult<()>> {
        Box::pin(async move {
            if !self.foreign_key_checks {
                return Ok(());
            }
            let refs = self.snapshot_parent_refs(parent_table);
            if refs.is_empty() {
                return Ok(());
            }

            for r in refs {
                let old_pvals: Vec<Datum> = r
                    .parent_positions
                    .iter()
                    .map(|&pos| old_row.get(pos).cloned().unwrap_or(Datum::Null))
                    .collect();
                if old_pvals.iter().any(Datum::is_null) {
                    continue;
                }

                // If the parent index is non-unique and another parent row still holds
                // the same referenced key values, child rows remain valid.
                if let Some(ref pidx) = r.parent_idx {
                    let parent_prefix = encode_fk_lookup_prefix(&r.parent_def, pidx, &old_pvals);
                    let other_parent = self
                        .find_matching_rows(
                            &r.parent_def,
                            pidx,
                            &r.parent_col_ids,
                            &parent_prefix,
                            LockMode::Shared,
                            true,
                            ctx,
                        )
                        .await?;
                    if !other_parent.is_empty() {
                        continue;
                    }
                }

                let child_prefix = encode_fk_lookup_prefix(&r.child_def, &r.child_idx, &old_pvals);
                match r.fk.on_delete {
                    ReferentialAction::Restrict | ReferentialAction::NoAction => {
                        let matched = self
                            .find_matching_rows(
                                &r.child_def,
                                &r.child_idx,
                                &r.fk.column_ids,
                                &child_prefix,
                                LockMode::Shared,
                                true,
                                ctx,
                            )
                            .await?;
                        if !matched.is_empty() {
                            let detail = format_fk_violation_detail(
                                &r.child_def,
                                &r.fk,
                                &r.parent_def.name,
                                &r.parent_col_names,
                            );
                            return Err(ExecutorError::mysql(
                                1451,
                                "23000",
                                format!(
                                    "Cannot delete or update a parent row: a foreign key constraint fails {detail}"
                                ),
                            ));
                        }
                    }
                    ReferentialAction::Cascade => {
                        let matched = self
                            .find_matching_rows(
                                &r.child_def,
                                &r.child_idx,
                                &r.fk.column_ids,
                                &child_prefix,
                                LockMode::Exclusive,
                                false,
                                ctx,
                            )
                            .await?;
                        if matched.is_empty() {
                            continue;
                        }
                        if cascade_depth >= MAX_FK_CASCADE_DEPTH {
                            return Err(ExecutorError::mysql(
                                1451,
                                "23000",
                                format!(
                                    "Cannot delete or update a parent row: foreign key cascade depth exceeded ({MAX_FK_CASCADE_DEPTH})"
                                ),
                            ));
                        }
                        let (child_layout, child_cols, child_pk, child_indexes, child_constraints) =
                            self.build_child_mutator_parts(&r.child_def, cascade_depth + 1)?;
                        let mutator = RowMutator::new(
                            &r.child_def.name,
                            &child_layout,
                            &child_cols,
                            &child_pk,
                            &child_indexes,
                            Some(self.mvcc.as_ref()),
                            None, // MySQL 8.0: FK cascades do not fire child triggers
                            &child_constraints,
                        );
                        for (child_rk, _) in matched {
                            // Re-read current row in case an earlier cascade in this statement
                            // already deleted or moved it.
                            let Some(raw) =
                                read_current_row(&child_rk, Some(self.mvcc.as_ref()), ctx).await?
                            else {
                                continue;
                            };
                            let cur_row = child_layout.decode(&raw)?;
                            if encode_fk_lookup_prefix(
                                &r.child_def,
                                &r.child_idx,
                                &extract_row_vals(&cur_row, &r.child_positions),
                            ) != child_prefix
                            {
                                continue;
                            }
                            mutator
                                .delete_row(child_rk, Some(&cur_row), None, false, ctx)
                                .await?;
                        }
                    }
                    ReferentialAction::SetNull => {
                        let matched = self
                            .find_matching_rows(
                                &r.child_def,
                                &r.child_idx,
                                &r.fk.column_ids,
                                &child_prefix,
                                LockMode::Exclusive,
                                false,
                                ctx,
                            )
                            .await?;
                        if matched.is_empty() {
                            continue;
                        }
                        if cascade_depth >= MAX_FK_CASCADE_DEPTH {
                            return Err(ExecutorError::mysql(
                                1451,
                                "23000",
                                format!(
                                    "Cannot delete or update a parent row: foreign key cascade depth exceeded ({MAX_FK_CASCADE_DEPTH})"
                                ),
                            ));
                        }
                        let (child_layout, child_cols, child_pk, child_indexes, child_constraints) =
                            self.build_child_mutator_parts(&r.child_def, cascade_depth + 1)?;
                        let mutator = RowMutator::new(
                            &r.child_def.name,
                            &child_layout,
                            &child_cols,
                            &child_pk,
                            &child_indexes,
                            Some(self.mvcc.as_ref()),
                            None,
                            &child_constraints,
                        );
                        for (child_rk, _) in matched {
                            let Some(raw) =
                                read_current_row(&child_rk, Some(self.mvcc.as_ref()), ctx).await?
                            else {
                                continue;
                            };
                            let cur_row = child_layout.decode(&raw)?;
                            if encode_fk_lookup_prefix(
                                &r.child_def,
                                &r.child_idx,
                                &extract_row_vals(&cur_row, &r.child_positions),
                            ) != child_prefix
                            {
                                continue;
                            }
                            let mut next_row = cur_row.clone();
                            for &pos in &r.child_positions {
                                next_row.set(pos, Datum::Null)?;
                            }
                            mutator
                                .update_row(
                                    child_rk, &cur_row, next_row, None, None, false, true, ctx,
                                )
                                .await?;
                        }
                    }
                }
            }
            Ok(())
        })
    }

    /// Enforce parent-side `FOREIGN KEY` actions (`RESTRICT`, `NO ACTION`,
    /// `CASCADE`, `SET NULL`) after updating `old_row -> new_row` in `parent_table`.
    pub fn on_parent_update<'a>(
        &'a self,
        parent_table: &'a TableName,
        old_row: &'a Row,
        new_row: &'a Row,
        cascade_depth: u32,
        ctx: &'a mut TransactionContext,
    ) -> ConstraintFuture<'a, ExecutorResult<()>> {
        Box::pin(async move {
            if !self.foreign_key_checks {
                return Ok(());
            }
            let refs = self.snapshot_parent_refs(parent_table);
            if refs.is_empty() {
                return Ok(());
            }

            for r in refs {
                let old_pvals = extract_row_vals(old_row, &r.parent_positions);
                if old_pvals.iter().any(Datum::is_null) {
                    continue;
                }
                let new_pvals = extract_row_vals(new_row, &r.parent_positions);

                // Check whether the referenced parent key actually changed under
                // the parent's supporting index encoding (respecting collations).
                let old_parent_prefix = r
                    .parent_idx
                    .as_ref()
                    .map(|pidx| encode_fk_lookup_prefix(&r.parent_def, pidx, &old_pvals));
                if let (Some(ref pidx), Some(ref old_pp)) = (&r.parent_idx, &old_parent_prefix) {
                    if !new_pvals.iter().any(Datum::is_null)
                        && encode_fk_lookup_prefix(&r.parent_def, pidx, &new_pvals) == *old_pp
                    {
                        continue;
                    }
                    // If another parent row still holds `old_pvals`, children stay valid.
                    let other_parent = self
                        .find_matching_rows(
                            &r.parent_def,
                            pidx,
                            &r.parent_col_ids,
                            old_pp,
                            LockMode::Shared,
                            true,
                            ctx,
                        )
                        .await?;
                    if !other_parent.is_empty() {
                        continue;
                    }
                } else if old_pvals == new_pvals {
                    continue;
                }

                let child_prefix = encode_fk_lookup_prefix(&r.child_def, &r.child_idx, &old_pvals);
                match r.fk.on_update {
                    ReferentialAction::Restrict | ReferentialAction::NoAction => {
                        let matched = self
                            .find_matching_rows(
                                &r.child_def,
                                &r.child_idx,
                                &r.fk.column_ids,
                                &child_prefix,
                                LockMode::Shared,
                                true,
                                ctx,
                            )
                            .await?;
                        if !matched.is_empty() {
                            let detail = format_fk_violation_detail(
                                &r.child_def,
                                &r.fk,
                                &r.parent_def.name,
                                &r.parent_col_names,
                            );
                            return Err(ExecutorError::mysql(
                                1451,
                                "23000",
                                format!(
                                    "Cannot delete or update a parent row: a foreign key constraint fails {detail}"
                                ),
                            ));
                        }
                    }
                    ReferentialAction::Cascade => {
                        let matched = self
                            .find_matching_rows(
                                &r.child_def,
                                &r.child_idx,
                                &r.fk.column_ids,
                                &child_prefix,
                                LockMode::Exclusive,
                                false,
                                ctx,
                            )
                            .await?;
                        if matched.is_empty() {
                            continue;
                        }
                        if cascade_depth >= MAX_FK_CASCADE_DEPTH {
                            return Err(ExecutorError::mysql(
                                1451,
                                "23000",
                                format!(
                                    "Cannot delete or update a parent row: foreign key cascade depth exceeded ({MAX_FK_CASCADE_DEPTH})"
                                ),
                            ));
                        }
                        let (child_layout, child_cols, child_pk, child_indexes, child_constraints) =
                            self.build_child_mutator_parts(&r.child_def, cascade_depth + 1)?;
                        let mutator = RowMutator::new(
                            &r.child_def.name,
                            &child_layout,
                            &child_cols,
                            &child_pk,
                            &child_indexes,
                            Some(self.mvcc.as_ref()),
                            None,
                            &child_constraints,
                        );
                        for (child_rk, _) in matched {
                            let Some(raw) =
                                read_current_row(&child_rk, Some(self.mvcc.as_ref()), ctx).await?
                            else {
                                continue;
                            };
                            let cur_row = child_layout.decode(&raw)?;
                            if encode_fk_lookup_prefix(
                                &r.child_def,
                                &r.child_idx,
                                &extract_row_vals(&cur_row, &r.child_positions),
                            ) != child_prefix
                            {
                                continue;
                            }
                            let mut next_row = cur_row.clone();
                            for (i, &pos) in r.child_positions.iter().enumerate() {
                                let raw_val = new_pvals.get(i).cloned().unwrap_or(Datum::Null);
                                if raw_val.is_null() && !child_cols[pos].nullable {
                                    return Err(ExecutorError::NullValue(format!(
                                        "Column '{}' cannot be null",
                                        child_cols[pos].name
                                    )));
                                }
                                let coerced = if raw_val.is_null() {
                                    Datum::Null
                                } else {
                                    let v = super::eval::coerce_to_column_type(
                                        raw_val,
                                        &child_cols[pos].data_type,
                                    )?;
                                    if let DataType::Varchar(max_len) = child_cols[pos].data_type {
                                        if let Datum::String(ref s) = v {
                                            if s.chars().count() > max_len as usize {
                                                return Err(ExecutorError::mysql(
                                                    1406,
                                                    "22001",
                                                    format!(
                                                        "Data too long for column '{}' at row 1",
                                                        child_cols[pos].name
                                                    ),
                                                ));
                                            }
                                        }
                                    }
                                    v
                                };
                                next_row.set(pos, coerced)?;
                            }
                            mutator
                                .update_row(
                                    child_rk, &cur_row, next_row, None, None, false, true, ctx,
                                )
                                .await?;
                        }
                    }
                    ReferentialAction::SetNull => {
                        let matched = self
                            .find_matching_rows(
                                &r.child_def,
                                &r.child_idx,
                                &r.fk.column_ids,
                                &child_prefix,
                                LockMode::Exclusive,
                                false,
                                ctx,
                            )
                            .await?;
                        if matched.is_empty() {
                            continue;
                        }
                        if cascade_depth >= MAX_FK_CASCADE_DEPTH {
                            return Err(ExecutorError::mysql(
                                1451,
                                "23000",
                                format!(
                                    "Cannot delete or update a parent row: foreign key cascade depth exceeded ({MAX_FK_CASCADE_DEPTH})"
                                ),
                            ));
                        }
                        let (child_layout, child_cols, child_pk, child_indexes, child_constraints) =
                            self.build_child_mutator_parts(&r.child_def, cascade_depth + 1)?;
                        let mutator = RowMutator::new(
                            &r.child_def.name,
                            &child_layout,
                            &child_cols,
                            &child_pk,
                            &child_indexes,
                            Some(self.mvcc.as_ref()),
                            None,
                            &child_constraints,
                        );
                        for (child_rk, _) in matched {
                            let Some(raw) =
                                read_current_row(&child_rk, Some(self.mvcc.as_ref()), ctx).await?
                            else {
                                continue;
                            };
                            let cur_row = child_layout.decode(&raw)?;
                            if encode_fk_lookup_prefix(
                                &r.child_def,
                                &r.child_idx,
                                &extract_row_vals(&cur_row, &r.child_positions),
                            ) != child_prefix
                            {
                                continue;
                            }
                            let mut next_row = cur_row.clone();
                            for &pos in &r.child_positions {
                                next_row.set(pos, Datum::Null)?;
                            }
                            mutator
                                .update_row(
                                    child_rk, &cur_row, next_row, None, None, false, true, ctx,
                                )
                                .await?;
                        }
                    }
                }
            }
            Ok(())
        })
    }

    fn snapshot_parent_refs(&self, parent_table: &TableName) -> Vec<ParentRefPlan> {
        let cat = self.catalog.read();
        let Some(parent) = cat.get_table(parent_table) else {
            return Vec::new();
        };
        let children = cat.referencing_tables(parent.id);
        if children.is_empty() {
            return Vec::new();
        }
        let mut plans = Vec::new();
        for child in children {
            for fk in &child.foreign_keys {
                let ForeignKeyTarget::Bound {
                    table_id,
                    column_ids: parent_col_ids,
                } = &fk.target
                else {
                    continue;
                };
                if *table_id != parent.id {
                    continue;
                }
                let Some(child_idx) = child.find_supporting_index(&fk.column_ids) else {
                    continue;
                };
                let parent_positions: Vec<usize> = parent_col_ids
                    .iter()
                    .filter_map(|&cid| parent.get_column_index_by_id(cid))
                    .collect();
                let child_positions: Vec<usize> = fk
                    .column_ids
                    .iter()
                    .filter_map(|&cid| child.get_column_index_by_id(cid))
                    .collect();
                if parent_positions.len() != parent_col_ids.len()
                    || child_positions.len() != fk.column_ids.len()
                {
                    continue;
                }
                let parent_col_names: Vec<String> = parent_col_ids
                    .iter()
                    .filter_map(|&cid| parent.get_column_by_id(cid).map(|c| c.name.clone()))
                    .collect();
                plans.push(ParentRefPlan {
                    parent_def: parent.clone(),
                    parent_idx: parent.find_supporting_index(parent_col_ids).cloned(),
                    parent_col_ids: parent_col_ids.clone(),
                    parent_positions,
                    parent_col_names,
                    child_def: child.clone(),
                    child_idx: child_idx.clone(),
                    child_positions,
                    fk: fk.clone(),
                });
            }
        }
        plans
    }

    #[allow(clippy::type_complexity)]
    fn build_child_mutator_parts(
        &self,
        child_def: &TableDef,
        cascade_depth: u32,
    ) -> ExecutorResult<(
        TableLayout,
        Vec<ResolvedColumn>,
        Vec<usize>,
        TableIndexes,
        TableConstraints,
    )> {
        let layout = TableLayout::new(child_def.id, child_def.row_shape()?)
            .with_pk_key_parts(child_def.pk_key_parts());
        let cols: Vec<ResolvedColumn> = child_def
            .columns
            .iter()
            .enumerate()
            .map(|(idx, c)| ResolvedColumn {
                table: child_def.name.table.clone(),
                name: c.name.clone(),
                index: idx,
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                default_value: c.default.clone(),
                is_outer_ref: false,
                collation: c.effective_collation(),
                type_meta: c.type_meta,
                enum_set: c.enum_set.clone().map(std::sync::Arc::new),
            })
            .collect();
        let pk_indices: Vec<usize> = child_def
            .primary_key()
            .map(|pks| {
                pks.iter()
                    .filter_map(|n| child_def.get_column_index(n))
                    .collect()
            })
            .unwrap_or_default();
        let indexes = TableIndexes::from_table_def(child_def);
        let host = Arc::new(FkRuntimeHost {
            catalog: Arc::clone(&self.catalog),
            mvcc: Arc::clone(&self.mvcc),
            user_variables: self.user_variables.clone(),
            foreign_key_checks: self.foreign_key_checks,
        });
        let constraints = {
            let cat = self.catalog.read();
            TableConstraints::build(child_def, &cat, host, cascade_depth)?
        };
        Ok((layout, cols, pk_indices, indexes, constraints))
    }

    /// Find live matching clustered `(row_key, decoded_row)` entries in `table`
    /// whose `index` prefix equals `prefix`, reading the latest committed state
    /// merged with `ctx`'s uncommitted write set and acquiring `lock_mode` on
    /// matched records (and waiting on concurrent uncommitted inserts).
    #[allow(clippy::too_many_arguments)]
    async fn find_matching_rows(
        &self,
        table: &TableDef,
        index: &crate::catalog::IndexDef,
        key_col_ids: &[u32],
        prefix: &[u8],
        lock_mode: LockMode,
        stop_at_first: bool,
        ctx: &TransactionContext,
    ) -> ExecutorResult<Vec<(Vec<u8>, Row)>> {
        let exact_pk = index.is_primary() && index.parts.len() == key_col_ids.len();
        let layout =
            TableLayout::new(table.id, table.row_shape()?).with_pk_key_parts(table.pk_key_parts());

        if exact_pk {
            // Fast O(1) point lookup on PRIMARY KEY.
            match ctx.get_buffered(prefix) {
                Some(Some(bytes)) => {
                    let row = layout.decode(&bytes)?;
                    return Ok(vec![(prefix.to_vec(), row)]);
                }
                Some(None) => return Ok(Vec::new()),
                None => {}
            }
            let acquired = if ctx.locks_rows() {
                ctx.lock_record(prefix, lock_mode).await?
            } else {
                false
            };
            if let Some((bytes, _)) = self.mvcc.get_current(prefix).await? {
                let row = layout.decode(&bytes)?;
                return Ok(vec![(prefix.to_vec(), row)]);
            }
            if acquired {
                ctx.unlock_record(prefix);
            }
            return Ok(Vec::new());
        }

        // Secondary index or PK-prefix range scan over [prefix, prefix_end(prefix)).
        let upper = index_maint::prefix_end(prefix);

        // Wait on any uncommitted inserts by concurrent transactions into this prefix.
        if ctx.locks_rows() {
            let mut in_flight = ctx.keys_being_inserted_in(prefix, &upper);
            in_flight.sort();
            in_flight.dedup();
            for ik in in_flight {
                let acquired = ctx.lock_record(&ik, lock_mode).await?;
                if acquired {
                    ctx.unlock_record(&ik);
                }
            }
        }

        // Merge latest committed storage scan with our own uncommitted write set.
        let mut live_index_keys: BTreeMap<Vec<u8>, ()> = BTreeMap::new();
        let mut scan = self
            .mvcc
            .inner()
            .open_scan(Some(prefix.to_vec()), Some(upper.clone()))
            .await
            .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        loop {
            let chunk = scan
                .next_chunk(4096)
                .await
                .map_err(|e| ExecutorError::Internal(e.to_string()))?;
            if chunk.is_empty() {
                break;
            }
            for (k, _) in chunk {
                live_index_keys.insert(k, ());
            }
        }
        for (k, v) in ctx.get_buffered_for_range(prefix, &upper) {
            if v.is_some() {
                live_index_keys.insert(k, ());
            } else {
                live_index_keys.remove(&k);
            }
        }

        let col_positions: Vec<usize> = key_col_ids
            .iter()
            .filter_map(|&cid| table.get_column_index_by_id(cid))
            .collect();
        let mut out = Vec::new();
        let mut seen_rks: HashSet<Vec<u8>> = HashSet::new();

        for ik in live_index_keys.into_keys() {
            let rk = if index.is_primary() {
                ik
            } else {
                let Some((pos, _)) = index_maint::split_index_prefix(table, index, &ik) else {
                    continue;
                };
                index_maint::row_key_from_suffix(table.id, &ik[pos..])
            };
            if !seen_rks.insert(rk.clone()) {
                continue;
            }
            let acquired = if ctx.locks_rows() {
                ctx.lock_record(&rk, lock_mode).await?
            } else {
                false
            };
            let Some(bytes) = read_current_row(&rk, Some(self.mvcc.as_ref()), ctx).await? else {
                if acquired {
                    ctx.unlock_record(&rk);
                }
                continue;
            };
            let row = layout.decode(&bytes)?;
            let vals = extract_row_vals(&row, &col_positions);
            if vals.iter().any(Datum::is_null)
                || encode_fk_lookup_prefix(table, index, &vals) != prefix
            {
                if acquired {
                    ctx.unlock_record(&rk);
                }
                continue;
            }
            out.push((rk, row));
            if stop_at_first {
                break;
            }
        }
        Ok(out)
    }
}

struct ParentRefPlan {
    parent_def: TableDef,
    parent_idx: Option<crate::catalog::IndexDef>,
    parent_col_ids: Vec<u32>,
    parent_positions: Vec<usize>,
    parent_col_names: Vec<String>,
    child_def: TableDef,
    child_idx: crate::catalog::IndexDef,
    child_positions: Vec<usize>,
    fk: ForeignKeyDef,
}

#[inline]
fn extract_row_vals(row: &Row, positions: &[usize]) -> Vec<Datum> {
    positions
        .iter()
        .map(|&pos| row.get(pos).cloned().unwrap_or(Datum::Null))
        .collect()
}

/// Precomputed `CHECK` and `FOREIGN KEY` enforcement state for one target
/// table, constructed once per DML statement and passed into [`RowMutator`].
///
/// Unconstrained tables carry empty checks and `has_child_fks == false`,
/// `has_parent_fks == false`, paying zero per-row allocations or catalog locks.
#[derive(Clone)]
pub struct TableConstraints {
    pub checks: Vec<CompiledCheck>,
    pub has_child_fks: bool,
    pub has_parent_fks: bool,
    pub fk_host: Option<Arc<FkRuntimeHost>>,
    pub user_variables: UserVariables,
    /// Current FK cascade depth (`0` for user statements; `> 0` suppresses
    /// child table triggers per MySQL 8.0 InnoDB rules).
    pub cascade_depth: u32,
    /// Columns declared `ON UPDATE CURRENT_TIMESTAMP` (index + column metadata).
    pub on_update_ts_cols: Vec<(usize, ColumnDef)>,
    /// Compiled generated columns (`GENERATED ALWAYS AS (...) [VIRTUAL | STORED]`),
    /// evaluated in column order after `BEFORE` triggers and before `CHECK`/indexes.
    pub generated_cols: Vec<CompiledGeneratedCol>,
    /// Table name for qualifying generated-column coercion error messages.
    pub table_name: Option<String>,
    /// Compiled `WITH [CASCADED|LOCAL] CHECK OPTION` predicates for DML through
    /// updatable views: `(qualified_view_name, compiled_predicate)`.
    pub view_check_options: Vec<(String, Arc<ExecExpr>)>,
}

/// A compiled generated column evaluator ready for per-row execution inside
/// [`super::row_mutator::RowMutator`] and `ALTER TABLE` rebuilds.
#[derive(Clone)]
pub struct CompiledGeneratedCol {
    pub col_index: usize,
    pub expr: Arc<ExecExpr>,
    pub col_def: ColumnDef,
    /// `(date_col_name, non_temporal_rhs_exprs)` extracted from `DATE [NOT] IN (...)`
    /// comparisons so MySQL 1292 `Incorrect date value` warnings are emitted.
    pub temporal_in_checks: Vec<(String, Vec<Arc<ExecExpr>>)>,
}

impl TableConstraints {
    /// Empty constraint descriptor (used by unconstrained tables and tests).
    pub fn empty() -> Self {
        Self {
            checks: Vec::new(),
            has_child_fks: false,
            has_parent_fks: false,
            fk_host: None,
            user_variables: UserVariables::default(),
            cascade_depth: 0,
            on_update_ts_cols: Vec::new(),
            generated_cols: Vec::new(),
            table_name: None,
            view_check_options: Vec::new(),
        }
    }

    /// Attach compiled view `WITH CHECK OPTION` predicates for DML targeting an
    /// updatable view.
    #[must_use]
    pub fn with_view_check_options(
        mut self,
        view_check_options: Vec<(String, Arc<ExecExpr>)>,
    ) -> Self {
        self.view_check_options = view_check_options;
        self
    }

    /// Build compiled `CHECK` and `FOREIGN KEY` enforcement state for `table_def`.
    pub fn build(
        table_def: &TableDef,
        catalog: &Catalog,
        fk_host: Arc<FkRuntimeHost>,
        cascade_depth: u32,
    ) -> ExecutorResult<Self> {
        let checks = compile_enforced_checks(table_def, catalog)?;
        let generated_cols = validate_and_compile_generated_columns(table_def, catalog)?;
        let fkc_on = fk_host.foreign_key_checks() && !table_def.is_temporary;
        let has_child_fks = fkc_on && !table_def.foreign_keys.is_empty();
        let has_parent_fks =
            fkc_on && table_def.id.0 != 0 && !catalog.referencing_tables(table_def.id).is_empty();
        let user_variables = fk_host.user_variables.clone();
        let host = if has_child_fks || has_parent_fks {
            Some(fk_host)
        } else {
            None
        };
        let on_update_ts_cols: Vec<(usize, ColumnDef)> = table_def
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.on_update_current_timestamp)
            .map(|(i, c)| (i, c.clone()))
            .collect();
        Ok(Self {
            checks,
            has_child_fks,
            has_parent_fks,
            fk_host: host,
            user_variables,
            cascade_depth,
            on_update_ts_cols,
            generated_cols,
            table_name: Some(table_def.name.table.clone()),
            view_check_options: Vec::new(),
        })
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.checks.is_empty()
            && !self.has_child_fks
            && !self.has_parent_fks
            && self.on_update_ts_cols.is_empty()
            && self.generated_cols.is_empty()
    }

    /// Evaluate all generated columns in left-to-right column order and write
    /// their coerced values into `row`.
    pub fn evaluate_generated_columns(
        &self,
        row: &mut Row,
        sql_mode: crate::sql::SqlMode,
        ignore: bool,
        row_num: u64,
    ) -> ExecutorResult<Vec<crate::sql::DiagnosticCondition>> {
        eval_compiled_generated_columns(
            &self.generated_cols,
            row,
            &self.user_variables,
            self.table_name.as_deref(),
            sql_mode,
            ignore,
            row_num,
        )
    }

    /// Populate any `ON UPDATE CURRENT_TIMESTAMP` columns that were not
    /// explicitly assigned when an `UPDATE` or `ON DUPLICATE KEY UPDATE`
    /// actually modifies the row.
    pub fn apply_on_update_timestamps(
        &self,
        old_row: &Row,
        new_row: &mut Row,
        explicit_col_indices: &[usize],
        vars: &UserVariables,
    ) {
        if self.on_update_ts_cols.is_empty() || old_row.values() == new_row.values() {
            return;
        }
        for (idx, col) in &self.on_update_ts_cols {
            if !explicit_col_indices.contains(idx) {
                let ts = super::eval::eval_on_update_timestamp(col, Some(vars));
                let _ = new_row.set(*idx, ts);
            }
        }
    }
}

/// A compiled enforced `CHECK` constraint ready for per-row evaluation in
/// [`super::row_mutator::RowMutator`] or DDL table-scan validation.
#[derive(Clone)]
pub struct CompiledCheck {
    pub name: String,
    pub expr: Arc<ExecExpr>,
}

/// Non-deterministic, session-dependent, or side-effecting functions disallowed
/// in MySQL 8.0 `CHECK` constraints (MySQL error 3814).
const DISALLOWED_CHECK_FUNCTIONS: &[&str] = &[
    "BENCHMARK",
    "CONNECTION_ID",
    "CURDATE",
    "CURRENT_DATE",
    "CURRENT_ROLE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "CURTIME",
    "DATABASE",
    "DEFAULT",
    "FOUND_ROWS",
    "GET_LOCK",
    "IS_FREE_LOCK",
    "IS_USED_LOCK",
    "JSON_MERGE",
    "LAST_INSERT_ID",
    "LOAD_FILE",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "NOW",
    "PS_CURRENT_THREAD_ID",
    "PS_THREAD_ID",
    "RAND",
    "RANDOM_BYTES",
    "RELEASE_ALL_LOCKS",
    "RELEASE_LOCK",
    "ROW_COUNT",
    "SCHEMA",
    "SESSION_USER",
    "SLEEP",
    "STATEMENT_DIGEST",
    "STATEMENT_DIGEST_TEXT",
    "SYSDATE",
    "UPDATEXML",
    "SYSTEM_USER",
    "USER",
    "UTC_DATE",
    "UTC_TIME",
    "UTC_TIMESTAMP",
    "UUID",
    "UUID_SHORT",
    "VALUES",
    "VERSION",
];

/// Parse a standalone SQL boolean expression (as stored in `CHECK (...)`).
pub fn parse_check_expr(expr_sql: &str) -> ExecutorResult<sp::Expr> {
    let select_sql = format!("SELECT ({expr_sql})");
    let stmt = Parser::parse_one(&select_sql).map_err(|e| {
        ExecutorError::mysql(1064, "42000", format!("Invalid CHECK expression: {e}"))
    })?;
    match stmt {
        sp::Statement::Query(q) => match *q.body {
            sp::SetExpr::Select(sel) if sel.projection.len() == 1 => match &sel.projection[0] {
                sp::SelectItem::UnnamedExpr(sp::Expr::Nested(inner)) => Ok((**inner).clone()),
                sp::SelectItem::UnnamedExpr(e) => Ok(e.clone()),
                _ => Err(ExecutorError::mysql(
                    1064,
                    "42000",
                    format!("Invalid CHECK expression: {expr_sql}"),
                )),
            },
            _ => Err(ExecutorError::mysql(
                1064,
                "42000",
                format!("Invalid CHECK expression: {expr_sql}"),
            )),
        },
        _ => Err(ExecutorError::mysql(
            1064,
            "42000",
            format!("Invalid CHECK expression: {expr_sql}"),
        )),
    }
}

/// Walk a `CHECK` expression AST, enforcing MySQL 8.0's structural restrictions
/// (errors 3813–3820) and collecting referenced [`ColumnDef::id`]s.
fn validate_check_ast(
    expr: &sp::Expr,
    table: &TableDef,
    check_name: &str,
    inline_column: Option<&str>,
    catalog: &Catalog,
    referenced_cols: &mut Vec<u32>,
) -> ExecutorResult<()> {
    match expr {
        sp::Expr::Subquery(_)
        | sp::Expr::InSubquery { .. }
        | sp::Expr::Exists { .. }
        | sp::Expr::AnyOp { .. }
        | sp::Expr::AllOp { .. } => {
            return Err(ExecutorError::mysql(
                3815,
                "HY000",
                format!("An expression of a check constraint '{check_name}' contains disallowed function."),
            ));
        }

        sp::Expr::Value(val) => {
            if matches!(val.value, sp::Value::Placeholder(_)) {
                return Err(ExecutorError::mysql(
                    3816,
                    "HY000",
                    format!("An expression of a check constraint '{check_name}' cannot refer to a user or system variable."),
                ));
            }
        }

        sp::Expr::Identifier(ident) => {
            let raw = ident.value.as_str();
            if raw.starts_with('@') {
                return Err(ExecutorError::mysql(
                    3816,
                    "HY000",
                    format!("An expression of a check constraint '{check_name}' cannot refer to a user or system variable."),
                ));
            }
            // Only unquoted niladic SQL functions (not regular/quoted column names)
            // are disallowed as bare identifiers in MySQL 8.0 CHECK constraints.
            if ident.quote_style.is_none() {
                const NILADIC_DISALLOWED: &[&str] = &[
                    "CURRENT_TIMESTAMP",
                    "CURRENT_DATE",
                    "CURRENT_TIME",
                    "CURRENT_USER",
                    "CURRENT_ROLE",
                    "LOCALTIME",
                    "LOCALTIMESTAMP",
                    "UTC_DATE",
                    "UTC_TIME",
                    "UTC_TIMESTAMP",
                ];
                let upper = raw.to_ascii_uppercase();
                if NILADIC_DISALLOWED.contains(&upper.as_str()) {
                    return Err(ExecutorError::mysql(
                        3814,
                        "HY000",
                        format!(
                            "An expression of a check constraint '{check_name}' contains disallowed function: {}.",
                            raw.to_ascii_lowercase()
                        ),
                    ));
                }
            }
            record_check_column(table, check_name, inline_column, raw, referenced_cols)?;
        }

        sp::Expr::CompoundIdentifier(idents) => {
            if let Some(first) = idents.first() {
                if first.value.starts_with('@') {
                    return Err(ExecutorError::mysql(
                        3816,
                        "HY000",
                        format!("An expression of a check constraint '{check_name}' cannot refer to a user or system variable."),
                    ));
                }
            }
            // Only `col` or `table.col` (matching this table) are allowed
            let col_name = match idents.as_slice() {
                [c] => c.value.as_str(),
                [t, c] if t.value.eq_ignore_ascii_case(&table.name.table) => c.value.as_str(),
                [db, t, c]
                    if db.value.eq_ignore_ascii_case(&table.name.database)
                        && t.value.eq_ignore_ascii_case(&table.name.table) =>
                {
                    c.value.as_str()
                }
                _ => {
                    let full: Vec<&str> = idents.iter().map(|i| i.value.as_str()).collect();
                    return Err(ExecutorError::mysql(
                        1054,
                        "42S22",
                        format!(
                            "Unknown column '{}' in 'check constraint {check_name} expression'",
                            full.join(".")
                        ),
                    ));
                }
            };
            record_check_column(table, check_name, inline_column, col_name, referenced_cols)?;
        }

        sp::Expr::Function(func) => {
            let fn_name = func
                .name
                .0
                .last()
                .map(|p| p.to_string())
                .unwrap_or_default();
            let fn_clean = fn_name.trim_matches('`');
            let fn_upper = fn_clean.to_ascii_uppercase();
            let is_unix_ts_no_args = fn_upper == "UNIX_TIMESTAMP"
                && match &func.args {
                    sp::FunctionArguments::None => true,
                    sp::FunctionArguments::List(l) => l.args.is_empty(),
                    _ => false,
                };
            const DISALLOWED_AGGREGATE_FUNCTIONS: &[&str] = &[
                "COUNT",
                "SUM",
                "AVG",
                "MIN",
                "MAX",
                "GROUP_CONCAT",
                "BIT_AND",
                "BIT_OR",
                "BIT_XOR",
                "STD",
                "STDDEV",
                "STDDEV_POP",
                "STDDEV_SAMP",
                "VAR_POP",
                "VAR_SAMP",
                "VARIANCE",
                "JSON_ARRAYAGG",
                "JSON_OBJECTAGG",
                "GROUPING",
                "ANY_VALUE",
            ];
            if DISALLOWED_AGGREGATE_FUNCTIONS.contains(&fn_upper.as_str()) {
                return Err(ExecutorError::mysql(
                    3815,
                    "HY000",
                    format!(
                        "An expression of a check constraint '{check_name}' contains disallowed function."
                    ),
                ));
            }
            if DISALLOWED_CHECK_FUNCTIONS.contains(&fn_upper.as_str())
                || is_unix_ts_no_args
                || catalog
                    .get_procedure(&table.name.database, fn_clean)
                    .is_some()
            {
                return Err(ExecutorError::mysql(
                    3814,
                    "HY000",
                    format!(
                        "An expression of a check constraint '{check_name}' contains disallowed function: {}.",
                        fn_clean.to_ascii_lowercase()
                    ),
                ));
            }
            if func.over.is_some() {
                return Err(ExecutorError::mysql(
                    3814,
                    "HY000",
                    format!(
                        "An expression of a check constraint '{check_name}' contains disallowed function: {}.",
                        fn_clean.to_ascii_lowercase()
                    ),
                ));
            }
            if let sp::FunctionArguments::List(list) = &func.args {
                for arg in &list.args {
                    match arg {
                        sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e))
                        | sp::FunctionArg::Named {
                            arg: sp::FunctionArgExpr::Expr(e),
                            ..
                        }
                        | sp::FunctionArg::ExprNamed {
                            arg: sp::FunctionArgExpr::Expr(e),
                            ..
                        } => {
                            validate_check_ast(
                                e,
                                table,
                                check_name,
                                inline_column,
                                catalog,
                                referenced_cols,
                            )?;
                        }
                        _ => {}
                    }
                }
            }
        }

        sp::Expr::BinaryOp { left, right, .. } => {
            validate_check_ast(
                left,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
            validate_check_ast(
                right,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
        }
        sp::Expr::UnaryOp { expr: inner, .. }
        | sp::Expr::Nested(inner)
        | sp::Expr::IsNull(inner)
        | sp::Expr::IsNotNull(inner)
        | sp::Expr::IsTrue(inner)
        | sp::Expr::IsNotTrue(inner)
        | sp::Expr::IsFalse(inner)
        | sp::Expr::IsNotFalse(inner)
        | sp::Expr::IsUnknown(inner)
        | sp::Expr::IsNotUnknown(inner)
        | sp::Expr::Cast { expr: inner, .. }
        | sp::Expr::Extract { expr: inner, .. }
        | sp::Expr::Collate { expr: inner, .. }
        | sp::Expr::Convert { expr: inner, .. } => {
            validate_check_ast(
                inner,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
        }
        sp::Expr::IsDistinctFrom(l, r) | sp::Expr::IsNotDistinctFrom(l, r) => {
            validate_check_ast(
                l,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
            validate_check_ast(
                r,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
        }
        sp::Expr::Between {
            expr: e, low, high, ..
        } => {
            validate_check_ast(
                e,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
            validate_check_ast(
                low,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
            validate_check_ast(
                high,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
        }
        sp::Expr::InList { expr: e, list, .. } => {
            validate_check_ast(
                e,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
            for item in list {
                validate_check_ast(
                    item,
                    table,
                    check_name,
                    inline_column,
                    catalog,
                    referenced_cols,
                )?;
            }
        }
        sp::Expr::Like {
            expr: e, pattern, ..
        }
        | sp::Expr::ILike {
            expr: e, pattern, ..
        }
        | sp::Expr::RLike {
            expr: e, pattern, ..
        } => {
            validate_check_ast(
                e,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
            validate_check_ast(
                pattern,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
        }
        sp::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                validate_check_ast(
                    op,
                    table,
                    check_name,
                    inline_column,
                    catalog,
                    referenced_cols,
                )?;
            }
            for cw in conditions {
                validate_check_ast(
                    &cw.condition,
                    table,
                    check_name,
                    inline_column,
                    catalog,
                    referenced_cols,
                )?;
                validate_check_ast(
                    &cw.result,
                    table,
                    check_name,
                    inline_column,
                    catalog,
                    referenced_cols,
                )?;
            }
            if let Some(el) = else_result {
                validate_check_ast(
                    el,
                    table,
                    check_name,
                    inline_column,
                    catalog,
                    referenced_cols,
                )?;
            }
        }
        sp::Expr::Tuple(items) => {
            for item in items {
                validate_check_ast(
                    item,
                    table,
                    check_name,
                    inline_column,
                    catalog,
                    referenced_cols,
                )?;
            }
        }
        sp::Expr::Trim {
            expr: e,
            trim_what,
            trim_characters,
            ..
        } => {
            validate_check_ast(
                e,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
            if let Some(tw) = trim_what {
                validate_check_ast(
                    tw,
                    table,
                    check_name,
                    inline_column,
                    catalog,
                    referenced_cols,
                )?;
            }
            if let Some(chars) = trim_characters {
                for ch in chars {
                    validate_check_ast(
                        ch,
                        table,
                        check_name,
                        inline_column,
                        catalog,
                        referenced_cols,
                    )?;
                }
            }
        }
        sp::Expr::Substring {
            expr: e,
            substring_from,
            substring_for,
            ..
        } => {
            validate_check_ast(
                e,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
            if let Some(f) = substring_from {
                validate_check_ast(
                    f,
                    table,
                    check_name,
                    inline_column,
                    catalog,
                    referenced_cols,
                )?;
            }
            if let Some(l) = substring_for {
                validate_check_ast(
                    l,
                    table,
                    check_name,
                    inline_column,
                    catalog,
                    referenced_cols,
                )?;
            }
        }
        sp::Expr::Interval(iv) => {
            validate_check_ast(
                &iv.value,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
        }
        sp::Expr::Position { expr: e, r#in } => {
            validate_check_ast(
                e,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
            validate_check_ast(
                r#in,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
        }
        sp::Expr::Ceil { expr: e, .. } | sp::Expr::Floor { expr: e, .. } => {
            validate_check_ast(
                e,
                table,
                check_name,
                inline_column,
                catalog,
                referenced_cols,
            )?;
        }
        sp::Expr::TypedString(_) => {}
        _ => {}
    }
    Ok(())
}

fn is_boolean_check_expr(expr: &sp::Expr) -> bool {
    match expr {
        sp::Expr::Nested(inner) => is_boolean_check_expr(inner),
        sp::Expr::Value(sp::ValueWithSpan {
            value: sp::Value::Boolean(_) | sp::Value::Null,
            ..
        }) => true,
        sp::Expr::UnaryOp {
            op: sp::UnaryOperator::Not,
            ..
        } => true,
        sp::Expr::BinaryOp { op, .. } => matches!(
            op,
            sp::BinaryOperator::Eq
                | sp::BinaryOperator::NotEq
                | sp::BinaryOperator::Lt
                | sp::BinaryOperator::LtEq
                | sp::BinaryOperator::Gt
                | sp::BinaryOperator::GtEq
                | sp::BinaryOperator::Spaceship
                | sp::BinaryOperator::And
                | sp::BinaryOperator::Or
                | sp::BinaryOperator::Xor
        ),
        sp::Expr::IsNull(_)
        | sp::Expr::IsNotNull(_)
        | sp::Expr::IsTrue(_)
        | sp::Expr::IsNotTrue(_)
        | sp::Expr::IsFalse(_)
        | sp::Expr::IsNotFalse(_)
        | sp::Expr::IsUnknown(_)
        | sp::Expr::IsNotUnknown(_)
        | sp::Expr::InList { .. }
        | sp::Expr::Between { .. }
        | sp::Expr::Like { .. }
        | sp::Expr::ILike { .. }
        | sp::Expr::RLike { .. } => true,
        sp::Expr::Function(func) => {
            let fname = func
                .name
                .0
                .last()
                .map(|p| p.to_string().to_ascii_uppercase())
                .unwrap_or_default();
            matches!(
                fname.as_str(),
                "ISNULL"
                    | "REGEXP_LIKE"
                    | "JSON_VALID"
                    | "JSON_CONTAINS"
                    | "JSON_CONTAINS_PATH"
                    | "JSON_OVERLAPS"
                    | "JSON_SCHEMA_VALID"
                    | "IS_IPV4"
                    | "IS_IPV6"
                    | "IS_IPV4_COMPAT"
                    | "IS_IPV4_MAPPED"
                    | "IS_UUID"
                    | "NOT"
            )
        }
        sp::Expr::Case {
            conditions,
            else_result,
            ..
        } => {
            conditions.iter().all(|c| is_boolean_check_expr(&c.result))
                && else_result
                    .as_ref()
                    .is_none_or(|e| is_boolean_check_expr(e))
        }
        _ => false,
    }
}

fn record_check_column(
    table: &TableDef,
    check_name: &str,
    inline_column: Option<&str>,
    col_name: &str,
    referenced_cols: &mut Vec<u32>,
) -> ExecutorResult<()> {
    if let Some(inline_col) = inline_column {
        if !col_name.eq_ignore_ascii_case(inline_col) {
            return Err(ExecutorError::mysql(
                3813,
                "HY000",
                format!("Column check constraint '{check_name}' references other column."),
            ));
        }
    }
    let col = table.get_column_ci(col_name).ok_or_else(|| {
        ExecutorError::mysql(
            3820,
            "HY000",
            format!("Check constraint '{check_name}' refers to non-existing column '{col_name}'."),
        )
    })?;
    if col.auto_increment {
        return Err(ExecutorError::mysql(
            3818,
            "HY000",
            format!("Check constraint '{check_name}' cannot refer to an auto-increment column."),
        ));
    }
    if !referenced_cols.contains(&col.id) {
        referenced_cols.push(col.id);
    }
    Ok(())
}

/// True if `fk` has a referential action that mutates child column values
/// (`ON DELETE SET NULL`, `ON UPDATE SET NULL`, or `ON UPDATE CASCADE`).
/// MySQL 8.0 forbids referencing such columns in a `CHECK` constraint (error 3823).
#[inline]
pub fn fk_action_mutates_child_column(fk: &ForeignKeyDef) -> bool {
    matches!(fk.on_delete, ReferentialAction::SetNull)
        || matches!(
            fk.on_update,
            ReferentialAction::SetNull | ReferentialAction::Cascade
        )
}

/// Validate a [`CheckConstraintSpec`] against `table` and `catalog`, resolve its
/// constraint name, verify MySQL 8.0 restrictions (3814–3823), and compile the
/// expression to an [`Arc<ExecExpr>`].
pub fn validate_and_compile_check(
    table: &TableDef,
    spec: &CheckConstraintSpec,
    catalog: &Catalog,
    ignore_table: Option<&TableName>,
) -> ExecutorResult<(CheckConstraintDef, Arc<ExecExpr>)> {
    let name = match &spec.name {
        Some(explicit) => {
            if table.check_by_name_ci(explicit).is_some()
                || catalog.check_name_exists_in_database(
                    &table.name.database,
                    explicit,
                    ignore_table,
                )
            {
                return Err(ExecutorError::mysql(
                    3822,
                    "HY000",
                    format!("Duplicate check constraint name '{explicit}'."),
                ));
            }
            explicit.clone()
        }
        None => table.next_check_name(|cand| {
            catalog.check_name_exists_in_database(&table.name.database, cand, ignore_table)
        }),
    };

    let ast = parse_check_expr(&spec.expr_sql)?;
    let mut column_ids = Vec::new();
    validate_check_ast(
        &ast,
        table,
        &name,
        spec.inline_column.as_deref(),
        catalog,
        &mut column_ids,
    )?;
    if !is_boolean_check_expr(&ast) {
        return Err(ExecutorError::mysql(
            3812,
            "HY000",
            format!("An expression of non-boolean type specified to a check constraint '{name}'."),
        ));
    }

    // Reject referencing columns modified by a foreign key referential action (3823).
    for fk in &table.foreign_keys {
        if fk_action_mutates_child_column(fk) {
            for &cid in &column_ids {
                if fk.column_ids.contains(&cid) {
                    let col_name = table
                        .get_column_by_id(cid)
                        .map(|c| c.name.as_str())
                        .unwrap_or("?");
                    return Err(ExecutorError::mysql(
                        3823,
                        "HY000",
                        format!(
                            "Column '{col_name}' cannot be used in a check constraint '{name}': needed in a foreign key constraint '{}' referential action.",
                            fk.name
                        ),
                    ));
                }
            }
        }
    }

    let resolver = Resolver::new(catalog).for_session(None, Some(table.name.database.clone()));
    let resolved = resolver.resolve_table_expr(&ast, table).map_err(|e| {
        ExecutorError::mysql(1064, "42000", format!("Invalid CHECK expression: {e}"))
    })?;
    let compiled = ExecExpr::compile_arc(&resolved);

    let def = CheckConstraintDef {
        name,
        expr_sql: spec.expr_sql.clone(),
        column_ids,
        enforced: spec.enforced,
    };
    Ok((def, compiled))
}

/// Validate and compile all generated columns on `table` in column order.
/// Enforces MySQL 8.0 errors 1221 (`DEFAULT`/`AUTO_INCREMENT` conflict),
/// 3102 (disallowed subquery/`NAME_CONST`), 3106 (virtual PK), 3107
/// (self/forward generated reference), 3109 (auto-increment column reference),
/// 3763 (named disallowed function), 3765 (user/system variables), 1111
/// (aggregate functions), and 1054 (unknown column).
pub fn validate_and_compile_generated_columns(
    table: &TableDef,
    catalog: &Catalog,
) -> ExecutorResult<Vec<CompiledGeneratedCol>> {
    if !table.columns.iter().any(|c| c.generated.is_some()) {
        return Ok(Vec::new());
    }
    let pk_cols = table.primary_key().unwrap_or_default();
    let resolver = Resolver::new(catalog).for_session(None, Some(table.name.database.clone()));
    let mut compiled = Vec::new();
    for (idx, col) in table.columns.iter().enumerate() {
        let Some(ref gen_def) = col.generated else {
            continue;
        };
        if !gen_def.stored && pk_cols.iter().any(|pk| pk.eq_ignore_ascii_case(&col.name)) {
            return Err(ExecutorError::mysql(
                3106,
                "HY000",
                "'Defining a virtual generated column as primary key' is not supported for generated columns.",
            ));
        }
        if col.default.is_some() {
            return Err(ExecutorError::mysql(
                1221,
                "HY000",
                "Incorrect usage of DEFAULT and generated column",
            ));
        }
        if col.auto_increment {
            return Err(ExecutorError::mysql(
                1221,
                "HY000",
                "Incorrect usage of AUTO_INCREMENT and generated column",
            ));
        }
        if col.on_update_current_timestamp {
            return Err(ExecutorError::mysql(
                1221,
                "HY000",
                "Incorrect usage of ON UPDATE and generated column",
            ));
        }
        let ast = parse_check_expr(&gen_def.expr_sql).map_err(|_| {
            ExecutorError::mysql(
                1064,
                "42000",
                format!(
                    "Invalid generated column expression for '{}': {}",
                    col.name, gen_def.expr_sql
                ),
            )
        })?;
        validate_generated_ast(&ast, table, idx, &col.name)?;
        let resolved = resolver.resolve_table_expr(&ast, table).map_err(|e| {
            ExecutorError::mysql(
                1054,
                "42S22",
                format!(
                    "Unknown column or invalid expression in generated column '{}': {e}",
                    col.name
                ),
            )
        })?;
        let mut temporal_in_checks = Vec::new();
        collect_temporal_in_checks(&resolved, &mut temporal_in_checks);
        compiled.push(CompiledGeneratedCol {
            col_index: idx,
            expr: ExecExpr::compile_arc(&resolved),
            col_def: col.clone(),
            temporal_in_checks,
        });
    }
    Ok(compiled)
}

fn collect_temporal_in_checks(
    expr: &crate::planner::logical::ResolvedExpr,
    out: &mut Vec<(String, Vec<Arc<ExecExpr>>)>,
) {
    use crate::planner::logical::ResolvedExpr;
    match expr {
        ResolvedExpr::InList {
            expr: lhs, list, ..
        } => {
            if let ResolvedExpr::Column(c) = lhs.as_ref() {
                if c.data_type == DataType::Timestamp
                    && matches!(
                        c.type_meta.temporal_kind,
                        crate::catalog::TemporalKind::Date
                            | crate::catalog::TemporalKind::DateTime
                            | crate::catalog::TemporalKind::Timestamp
                    )
                {
                    let non_temporal: Vec<Arc<ExecExpr>> = list
                        .iter()
                        .filter(|item| item.data_type() != DataType::Timestamp)
                        .map(ExecExpr::compile_arc)
                        .collect();
                    if !non_temporal.is_empty() {
                        out.push((c.name.clone(), non_temporal));
                    }
                }
            }
            collect_temporal_in_checks(lhs, out);
            for item in list {
                collect_temporal_in_checks(item, out);
            }
        }
        ResolvedExpr::BinaryOp { left, right, .. } => {
            collect_temporal_in_checks(left, out);
            collect_temporal_in_checks(right, out);
        }
        ResolvedExpr::UnaryOp { expr: inner, .. }
        | ResolvedExpr::IsNull { expr: inner, .. }
        | ResolvedExpr::Cast { expr: inner, .. }
        | ResolvedExpr::Collate { expr: inner, .. }
        | ResolvedExpr::BooleanTest { expr: inner, .. } => collect_temporal_in_checks(inner, out),
        ResolvedExpr::Function { args, .. } => {
            for a in args {
                collect_temporal_in_checks(a, out);
            }
        }
        _ => {}
    }
}

/// Named SQL functions disallowed in generated column expressions (MySQL 3763).
const DISALLOWED_GENERATED_NAMED_FUNCTIONS: &[&str] = &[
    "BENCHMARK",
    "CONNECTION_ID",
    "CURDATE",
    "CURRENT_DATE",
    "CURRENT_ROLE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "CURTIME",
    "DATABASE",
    "ENCRYPT",
    "FOUND_ROWS",
    "GET_LOCK",
    "IS_FREE_LOCK",
    "IS_USED_LOCK",
    "JSON_MERGE",
    "LAST_INSERT_ID",
    "LOAD_FILE",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "MASTER_POS_WAIT",
    "MATCH",
    "NOW",
    "RAND",
    "RELEASE_ALL_LOCKS",
    "RELEASE_LOCK",
    "ROLES_GRAPHML",
    "ROW_COUNT",
    "SCHEMA",
    "SESSION_USER",
    "SLEEP",
    "SOURCE_POS_WAIT",
    "STATEMENT_DIGEST",
    "STATEMENT_DIGEST_TEXT",
    "SYSDATE",
    "UPDATEXML",
    "SYSTEM_USER",
    "USER",
    "UTC_DATE",
    "UTC_TIME",
    "UTC_TIMESTAMP",
    "UUID",
    "UUID_SHORT",
    "VALUES",
    "VERSION",
];

const GENERATED_AGGREGATE_FUNCTIONS: &[&str] = &[
    "AVG",
    "BIT_AND",
    "BIT_OR",
    "BIT_XOR",
    "COUNT",
    "GROUP_CONCAT",
    "JSON_ARRAYAGG",
    "JSON_OBJECTAGG",
    "MAX",
    "MIN",
    "STD",
    "STDDEV",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "SUM",
    "VAR_POP",
    "VAR_SAMP",
    "VARIANCE",
];

fn validate_generated_ast(
    expr: &sp::Expr,
    table: &TableDef,
    col_idx: usize,
    gen_col_name: &str,
) -> ExecutorResult<()> {
    match expr {
        sp::Expr::Subquery(_) | sp::Expr::InSubquery { .. } | sp::Expr::Exists { .. } => {
            return Err(ExecutorError::mysql(
                3102,
                "HY000",
                format!(
                    "Expression of generated column '{gen_col_name}' contains a disallowed function."
                ),
            ));
        }
        sp::Expr::Tuple(_) => {
            return Err(ExecutorError::mysql(
                3764,
                "HY000",
                format!(
                    "Expression of generated column '{gen_col_name}' cannot refer to a row value."
                ),
            ));
        }
        sp::Expr::Identifier(ident) => {
            if ident.value.starts_with('@') {
                return Err(ExecutorError::mysql(
                    3765,
                    "HY000",
                    format!(
                        "Expression of generated column '{gen_col_name}' cannot refer user or system variables."
                    ),
                ));
            }
            if ident.quote_style.is_none() {
                let upper = ident.value.to_ascii_uppercase();
                if matches!(
                    upper.as_str(),
                    "CURRENT_DATE"
                        | "CURRENT_TIME"
                        | "CURRENT_TIMESTAMP"
                        | "CURRENT_USER"
                        | "LOCALTIME"
                        | "LOCALTIMESTAMP"
                        | "UTC_DATE"
                        | "UTC_TIME"
                        | "UTC_TIMESTAMP"
                ) {
                    let canonical = match upper.as_str() {
                        "CURRENT_DATE" => "curdate",
                        "CURRENT_TIME" => "curtime",
                        "CURRENT_TIMESTAMP" | "LOCALTIME" | "LOCALTIMESTAMP" => "now",
                        "CURRENT_USER" => "current_user",
                        "UTC_DATE" => "utc_date",
                        "UTC_TIME" => "utc_time",
                        "UTC_TIMESTAMP" => "utc_timestamp",
                        _ => unreachable!(),
                    };
                    return Err(ExecutorError::mysql(
                        3763,
                        "HY000",
                        format!(
                            "Expression of generated column '{gen_col_name}' contains a disallowed function: {canonical}."
                        ),
                    ));
                }
            }
            let Some(ref_idx) = table.get_column_index(&ident.value) else {
                return Err(ExecutorError::mysql(
                    1054,
                    "42S22",
                    format!(
                        "Unknown column '{}' in 'generated column function'",
                        ident.value
                    ),
                ));
            };
            let ref_col = &table.columns[ref_idx];
            if ref_col.auto_increment {
                return Err(ExecutorError::mysql(
                    3109,
                    "HY000",
                    format!(
                        "Generated column '{gen_col_name}' cannot refer to auto-increment column."
                    ),
                ));
            }
            if ref_idx == col_idx || (ref_idx > col_idx && ref_col.generated.is_some()) {
                return Err(ExecutorError::mysql(
                    3107,
                    "HY000",
                    format!(
                        "Generated column '{gen_col_name}' cannot refer to itself or a later generated column."
                    ),
                ));
            }
        }
        sp::Expr::CompoundIdentifier(parts) => {
            if let Some(last) = parts.last() {
                if let Some(ref_idx) = table.get_column_index(&last.value) {
                    let ref_col = &table.columns[ref_idx];
                    if ref_col.auto_increment {
                        return Err(ExecutorError::mysql(
                            3109,
                            "HY000",
                            format!(
                                "Generated column '{gen_col_name}' cannot refer to auto-increment column."
                            ),
                        ));
                    }
                    if ref_idx == col_idx || (ref_idx > col_idx && ref_col.generated.is_some()) {
                        return Err(ExecutorError::mysql(
                            3107,
                            "HY000",
                            format!(
                                "Generated column '{gen_col_name}' cannot refer to itself or a later generated column."
                            ),
                        ));
                    }
                }
            }
        }
        sp::Expr::MatchAgainst { .. } => {
            return Err(ExecutorError::mysql(
                3763,
                "HY000",
                format!(
                    "Expression of generated column '{gen_col_name}' contains a disallowed function: match."
                ),
            ));
        }
        sp::Expr::Function(f) => {
            let raw_name = f
                .name
                .0
                .last()
                .map(|p| p.to_string().trim_matches('`').to_string())
                .unwrap_or_default();
            let fname = raw_name.to_ascii_uppercase();
            if GENERATED_AGGREGATE_FUNCTIONS.contains(&fname.as_str()) {
                return Err(ExecutorError::mysql(
                    1111,
                    "HY000",
                    "Invalid use of group function",
                ));
            }
            if fname == "NAME_CONST" {
                return Err(ExecutorError::mysql(
                    3102,
                    "HY000",
                    format!(
                        "Expression of generated column '{gen_col_name}' contains a disallowed function."
                    ),
                ));
            }
            let arg_count = match &f.args {
                sp::FunctionArguments::List(list) => list.args.len(),
                _ => 0,
            };
            let is_unix_ts_no_args = fname == "UNIX_TIMESTAMP" && arg_count == 0;
            let is_known_builtin = crate::executor::eval::is_builtin_function(&fname);
            let is_disallowed_builtin = DISALLOWED_GENERATED_NAMED_FUNCTIONS
                .contains(&fname.as_str())
                || (fname != "DEFAULT" && DISALLOWED_CHECK_FUNCTIONS.contains(&fname.as_str()));
            if is_disallowed_builtin || is_unix_ts_no_args || !is_known_builtin {
                let display = match fname.as_str() {
                    "CURRENT_DATE" => "curdate".to_string(),
                    "CURRENT_TIME" => "curtime".to_string(),
                    "CURRENT_TIMESTAMP" | "LOCALTIME" | "LOCALTIMESTAMP" => "now".to_string(),
                    "SCHEMA" => "database".to_string(),
                    "SESSION_USER" | "SYSTEM_USER" => "user".to_string(),
                    "VERSION" => "version()".to_string(),
                    "JSON_MERGE" => "json_merge_preserve".to_string(),
                    _ if (!is_known_builtin && !is_disallowed_builtin) || fname == "ENCRYPT" => {
                        format!("`{}`", raw_name.to_ascii_lowercase())
                    }
                    _ => raw_name.to_ascii_lowercase(),
                };
                return Err(ExecutorError::mysql(
                    3763,
                    "HY000",
                    format!(
                        "Expression of generated column '{gen_col_name}' contains a disallowed function: {display}."
                    ),
                ));
            }
            if let sp::FunctionArguments::List(list) = &f.args {
                let first_arg_is_keyword = matches!(
                    fname.as_str(),
                    "GET_FORMAT" | "TIMESTAMPADD" | "TIMESTAMPDIFF"
                );
                for (arg_idx, arg) in list.args.iter().enumerate() {
                    if arg_idx == 0 && first_arg_is_keyword {
                        continue;
                    }
                    if let sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e))
                    | sp::FunctionArg::Named {
                        arg: sp::FunctionArgExpr::Expr(e),
                        ..
                    } = arg
                    {
                        validate_generated_ast(e, table, col_idx, gen_col_name)?;
                    }
                }
            }
        }
        sp::Expr::Nested(e)
        | sp::Expr::UnaryOp { expr: e, .. }
        | sp::Expr::IsNull(e)
        | sp::Expr::IsNotNull(e)
        | sp::Expr::IsTrue(e)
        | sp::Expr::IsFalse(e)
        | sp::Expr::IsUnknown(e)
        | sp::Expr::IsNotTrue(e)
        | sp::Expr::IsNotFalse(e)
        | sp::Expr::IsNotUnknown(e)
        | sp::Expr::Cast { expr: e, .. } => {
            validate_generated_ast(e, table, col_idx, gen_col_name)?;
        }
        sp::Expr::BinaryOp { left, right, .. } => {
            validate_generated_ast(left, table, col_idx, gen_col_name)?;
            validate_generated_ast(right, table, col_idx, gen_col_name)?;
        }
        sp::Expr::Between {
            expr, low, high, ..
        } => {
            validate_generated_ast(expr, table, col_idx, gen_col_name)?;
            validate_generated_ast(low, table, col_idx, gen_col_name)?;
            validate_generated_ast(high, table, col_idx, gen_col_name)?;
        }
        sp::Expr::InList { expr, list, .. } => {
            validate_generated_ast(expr, table, col_idx, gen_col_name)?;
            for item in list {
                validate_generated_ast(item, table, col_idx, gen_col_name)?;
            }
        }
        sp::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                validate_generated_ast(op, table, col_idx, gen_col_name)?;
            }
            for cw in conditions {
                validate_generated_ast(&cw.condition, table, col_idx, gen_col_name)?;
                validate_generated_ast(&cw.result, table, col_idx, gen_col_name)?;
            }
            if let Some(el) = else_result {
                validate_generated_ast(el, table, col_idx, gen_col_name)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Evaluate a list of compiled generated columns in order and write their
/// coerced values into `row`.
pub fn eval_compiled_generated_columns(
    generated_cols: &[CompiledGeneratedCol],
    row: &mut Row,
    vars: &UserVariables,
    table_name: Option<&str>,
    sql_mode: crate::sql::SqlMode,
    ignore: bool,
    row_num: u64,
) -> ExecutorResult<Vec<crate::sql::DiagnosticCondition>> {
    if generated_cols.is_empty() {
        return Ok(Vec::new());
    }
    let mut diags = Vec::new();
    for g in generated_cols {
        let ctx = EvalCtx::new(row, &[], vars);
        for (date_col_name, rhs_list) in &g.temporal_in_checks {
            let mut warned_vals: std::collections::HashSet<String> =
                std::collections::HashSet::new();
            for rhs_expr in rhs_list {
                if let Ok(Datum::String(s)) = evaluate(rhs_expr, &ctx) {
                    if !super::coerce::is_plausible_temporal_string(&s, sql_mode)
                        && warned_vals.insert(s.clone())
                    {
                        diags.push(crate::sql::DiagnosticCondition {
                            level: crate::sql::DiagnosticLevel::Warning,
                            code: 1292,
                            sqlstate: "22007".to_string(),
                            message: format!(
                                "Incorrect date value: '{s}' for column '{date_col_name}' at row {row_num}"
                            ),
                        });
                    }
                }
            }
        }
        let raw_val = evaluate(&g.expr, &ctx)?;
        let coerced = super::coerce::coerce_for_column_def(
            raw_val,
            &g.col_def,
            super::coerce::CoerceContext {
                col_name: &g.col_def.name,
                table_name,
                row_num,
                sql_mode,
                ignore,
            },
        )?;
        diags.extend(coerced.diagnostics);
        row.set(g.col_index, coerced.value)?;
    }
    Ok(diags)
}

/// Compile all currently enforced `CHECK` constraints of `table` into executable
/// [`CompiledCheck`] evaluators. Returns an empty `Vec` with zero work when the
/// table has no enforced `CHECK` constraints.
pub fn compile_enforced_checks(
    table: &TableDef,
    catalog: &Catalog,
) -> ExecutorResult<Vec<CompiledCheck>> {
    if !table.has_enforced_checks() {
        return Ok(Vec::new());
    }
    let resolver = Resolver::new(catalog).for_session(None, Some(table.name.database.clone()));
    let mut compiled = Vec::with_capacity(table.check_constraints.len());
    for chk in &table.check_constraints {
        if !chk.enforced {
            continue;
        }
        let ast = parse_check_expr(&chk.expr_sql)?;
        let resolved = resolver.resolve_table_expr(&ast, table).map_err(|e| {
            ExecutorError::Internal(format!(
                "Failed to compile CHECK constraint '{}': {e}",
                chk.name
            ))
        })?;
        compiled.push(CompiledCheck {
            name: chk.name.clone(),
            expr: ExecExpr::compile_arc(&resolved),
        });
    }
    Ok(compiled)
}

/// Evaluate a single compiled `CHECK` constraint against `row`.
///
/// Follows SQL three-valued logic: `NULL` and truthy values pass; falsy values
/// fail with MySQL error 3819 (`ER_CHECK_CONSTRAINT_VIOLATED`).
pub fn eval_check_constraint(
    check: &CompiledCheck,
    row: &Row,
    user_variables: &UserVariables,
) -> ExecutorResult<()> {
    let snap = super::eval::snapshot_eval_warnings_len(user_variables);
    let ctx = EvalCtx::for_check_constraint(row, &[], user_variables);
    let val = evaluate(&check.expr, &ctx)?;
    // If JSON_SCHEMA_VALID encountered an unsupported `$ref` (Error 1235),
    // fail the CHECK constraint even if wrapped in `NOT (...)`.
    if super::eval::has_eval_error_since(user_variables, snap, 1235) {
        return Err(ExecutorError::mysql(
            3819,
            "HY000",
            format!("Check constraint '{}' is violated.", check.name),
        ));
    }
    if matches!(val, Datum::Null) || val.as_bool().unwrap_or(true) {
        // Discard only per-call Error 3934 diagnostics when the overall CHECK
        // predicate passed, keeping any unrelated warnings (e.g. 1292) intact.
        if super::eval::has_eval_error_since(user_variables, snap, 3934) {
            super::eval::remove_eval_errors_since(user_variables, snap, 3934);
        }
        Ok(())
    } else {
        Err(ExecutorError::mysql(
            3819,
            "HY000",
            format!("Check constraint '{}' is violated.", check.name),
        ))
    }
}

/// Check InnoDB foreign-key column type & collation compatibility between a
/// child column and its referenced parent column (MySQL error 3780).
pub fn fk_columns_compatible(child: &ColumnDef, parent: &ColumnDef) -> bool {
    match (&child.data_type, &parent.data_type) {
        // Exact match for fixed-width integer/sign families
        (DataType::TinyInt, DataType::TinyInt)
        | (DataType::SmallInt, DataType::SmallInt)
        | (DataType::Int, DataType::Int)
        | (DataType::BigInt, DataType::BigInt)
        | (DataType::BigIntUnsigned, DataType::BigIntUnsigned)
        | (DataType::Float, DataType::Float)
        | (DataType::Double, DataType::Double)
        | (DataType::Boolean, DataType::Boolean)
        | (DataType::Timestamp, DataType::Timestamp)
        | (DataType::Blob, DataType::Blob)
        | (DataType::Bit(_), DataType::Bit(_))
        | (DataType::Geometry, DataType::Geometry)
        | (DataType::Json, DataType::Json) => true,

        // DECIMAL must have exact same precision and scale
        (
            DataType::Decimal {
                precision: p1,
                scale: s1,
            },
            DataType::Decimal {
                precision: p2,
                scale: s2,
            },
        ) => p1 == p2 && s1 == s2,

        // String types: InnoDB requires identical charset and collation
        // (lengths may differ, e.g. VARCHAR(50) referencing VARCHAR(100)).
        (DataType::Varchar(_) | DataType::Text, DataType::Varchar(_) | DataType::Text) => {
            child.effective_collation() == parent.effective_collation()
        }

        _ => false,
    }
}

/// Validate a [`ForeignKeySpec`], auto-create a missing child supporting index
/// on `child`, and return the bound (or unbound under `foreign_key_checks = 0`)
/// [`ForeignKeyDef`] plus an optional newly created child [`IndexDef`] ID.
pub fn validate_and_bind_fk(
    child: &mut TableDef,
    spec: &ForeignKeySpec,
    catalog: &Catalog,
    foreign_key_checks: bool,
    ignore_table: Option<&TableName>,
) -> ExecutorResult<(ForeignKeyDef, Option<crate::executor::encoding::IndexId>)> {
    // 1. Validate constraint name uniqueness within the database (1826).
    let fk_name = match &spec.name {
        Some(explicit) => {
            if child.fk_by_name_ci(explicit).is_some()
                || catalog.fk_name_exists_in_database(&child.name.database, explicit, ignore_table)
            {
                return Err(ExecutorError::mysql(
                    1826,
                    "HY000",
                    format!("Duplicate foreign key constraint name '{explicit}'"),
                ));
            }
            explicit.clone()
        }
        None => child.next_fk_name(|cand| {
            catalog.fk_name_exists_in_database(&child.name.database, cand, ignore_table)
        }),
    };

    if spec.columns.is_empty() {
        return Err(ExecutorError::mysql(
            1239,
            "42000",
            format!(
                "Incorrect foreign key definition for '{fk_name}': Key reference and table reference don't match"
            ),
        ));
    }

    // 2. Resolve child column IDs (1072 if missing, 1830 if SET NULL on NOT NULL).
    let mut child_col_ids = Vec::with_capacity(spec.columns.len());
    let mut seen_child_cols = HashSet::new();
    for col_name in &spec.columns {
        let col = child.get_column_ci(col_name).ok_or_else(|| {
            ExecutorError::mysql(
                1072,
                "42000",
                format!("Key column '{col_name}' doesn't exist in table"),
            )
        })?;
        if !seen_child_cols.insert(col.id) {
            return Err(ExecutorError::mysql(
                1215,
                "HY000",
                format!("Cannot add foreign key constraint '{fk_name}'"),
            ));
        }
        if let Some(ref gen_def) = col.generated {
            if !gen_def.stored {
                return Err(ExecutorError::mysql(
                    3733,
                    "HY000",
                    format!(
                        "Foreign key '{fk_name}' uses virtual column '{}' which is not supported.",
                        col.name
                    ),
                ));
            }
            if matches!(spec.on_update, ReferentialAction::SetNull) {
                return Err(ExecutorError::mysql(
                    3104,
                    "HY000",
                    "Cannot define foreign key with ON UPDATE SET NULL clause on a generated column.",
                ));
            }
            if matches!(spec.on_update, ReferentialAction::Cascade) {
                return Err(ExecutorError::mysql(
                    3104,
                    "HY000",
                    "Cannot define foreign key with ON UPDATE CASCADE clause on a generated column.",
                ));
            }
            if matches!(spec.on_delete, ReferentialAction::SetNull) {
                return Err(ExecutorError::mysql(
                    3104,
                    "HY000",
                    "Cannot define foreign key with ON DELETE SET NULL clause on a generated column.",
                ));
            }
        }
        if !col.nullable
            && (matches!(spec.on_delete, ReferentialAction::SetNull)
                || matches!(spec.on_update, ReferentialAction::SetNull))
        {
            return Err(ExecutorError::mysql(
                1830,
                "HY000",
                format!(
                    "Column '{}' cannot be NOT NULL: needed in a foreign key constraint '{fk_name}' SET NULL",
                    col.name
                ),
            ));
        }
        child_col_ids.push(col.id);
    }

    // 3. Reject FK actions that mutate columns referenced by existing CHECKs (3823).
    let candidate_mutates_child = matches!(spec.on_delete, ReferentialAction::SetNull)
        || matches!(
            spec.on_update,
            ReferentialAction::SetNull | ReferentialAction::Cascade
        );
    if candidate_mutates_child {
        for chk in &child.check_constraints {
            for &cid in &child_col_ids {
                if chk.column_ids.contains(&cid) {
                    let col_name = child
                        .get_column_by_id(cid)
                        .map(|c| c.name.as_str())
                        .unwrap_or("?");
                    return Err(ExecutorError::mysql(
                        3823,
                        "HY000",
                        format!(
                            "Column '{col_name}' cannot be used in a check constraint '{}': needed in a foreign key constraint '{fk_name}' referential action.",
                            chk.name
                        ),
                    ));
                }
            }
        }
    }

    // 4. Auto-create a non-unique child secondary index if none supports child_col_ids.
    let mut created_index_id = None;
    if child.find_supporting_index(&child_col_ids).is_none() {
        let preferred_name = spec.name.clone().filter(|n| child.get_index(n).is_none());
        let parts: Vec<IndexPartSpec> = child_col_ids
            .iter()
            .filter_map(|&cid| {
                child.get_column_by_id(cid).map(|c| IndexPartSpec {
                    column: c.name.clone(),
                    descending: false,
                    prefix_len: None,
                })
            })
            .collect();
        let idx_spec = IndexSpec {
            is_primary: false,
            name: preferred_name,
            parts,
            unique: false,
            visible: true,
            comment: String::new(),
            explicit_using_btree: false,
        };
        let idx_id = child
            .apply_index_spec(&idx_spec)
            .map_err(|e| ExecutorError::mysql(1215, "HY000", e.to_string()))?;
        created_index_id = Some(idx_id);
    }

    // 5. Resolve parent table (self-reference or catalog lookup).
    let is_self_ref = spec.ref_table == child.name;
    let parent_opt: Option<&TableDef> = if is_self_ref {
        Some(child)
    } else {
        catalog.get_table(&spec.ref_table)
    };

    let target = match parent_opt {
        Some(parent) => {
            if parent.is_temporary {
                return Err(ExecutorError::mysql(
                    1215,
                    "HY000",
                    "Cannot add foreign key constraint",
                ));
            }
            // If `ref_columns` omitted, default to parent's PRIMARY KEY columns.
            let ref_col_names: Vec<String> = if spec.ref_columns.is_empty() {
                parent.primary_key().unwrap_or_default()
            } else {
                spec.ref_columns.clone()
            };
            if ref_col_names.len() != child_col_ids.len() {
                return Err(ExecutorError::mysql(
                    1239,
                    "42000",
                    format!(
                        "Incorrect foreign key definition for '{fk_name}': Key reference and table reference don't match"
                    ),
                ));
            }
            let mut parent_col_ids = Vec::with_capacity(ref_col_names.len());
            for (pos, rname) in ref_col_names.iter().enumerate() {
                let pcol = parent.get_column_ci(rname).ok_or_else(|| {
                    ExecutorError::mysql(
                        3734,
                        "HY000",
                        format!(
                            "Failed to add the foreign key constraint. Missing column '{rname}' for constraint '{fk_name}' in the referenced table '{}'",
                            parent.name.table
                        ),
                    )
                })?;
                if foreign_key_checks {
                    let ccol = child.get_column_by_id(child_col_ids[pos]).unwrap();
                    if !fk_columns_compatible(ccol, pcol) {
                        return Err(ExecutorError::mysql(
                            3780,
                            "HY000",
                            format!(
                                "Referencing column '{}' and referenced column '{}' in foreign key constraint '{fk_name}' are incompatible.",
                                ccol.name, pcol.name
                            ),
                        ));
                    }
                }
                parent_col_ids.push(pcol.id);
            }
            if foreign_key_checks && parent.find_supporting_index(&parent_col_ids).is_none() {
                return Err(ExecutorError::mysql(
                    1822,
                    "HY000",
                    format!(
                        "Failed to add the foreign key constraint. Missing index for constraint '{fk_name}' in the referenced table '{}'",
                        parent.name.table
                    ),
                ));
            }
            ForeignKeyTarget::Bound {
                table_id: parent.id,
                column_ids: parent_col_ids,
            }
        }
        None => {
            if foreign_key_checks {
                return Err(ExecutorError::mysql(
                    1824,
                    "HY000",
                    format!(
                        "Failed to open the referenced table '{}'",
                        spec.ref_table.table
                    ),
                ));
            }
            if !spec.ref_columns.is_empty() && spec.ref_columns.len() != child_col_ids.len() {
                return Err(ExecutorError::mysql(
                    1239,
                    "42000",
                    format!(
                        "Incorrect foreign key definition for '{fk_name}': Key reference and table reference don't match"
                    ),
                ));
            }
            ForeignKeyTarget::Unbound {
                table_name: spec.ref_table.clone(),
                column_names: spec.ref_columns.clone(),
            }
        }
    };

    Ok((
        ForeignKeyDef {
            name: fk_name,
            column_ids: child_col_ids,
            target,
            on_delete: spec.on_delete,
            on_update: spec.on_update,
            match_option: spec.match_option,
        },
        created_index_id,
    ))
}

/// When a newly created table `parent` satisfies any previously `Unbound`
/// foreign keys on existing child tables, validate (when `foreign_key_checks`)
/// and return updated child [`TableDef`]s with their targets switched to `Bound`.
pub fn rebind_orphan_children(
    parent: &TableDef,
    catalog: &Catalog,
    foreign_key_checks: bool,
) -> ExecutorResult<Vec<TableDef>> {
    let orphans = catalog.unbound_referencing_tables(&parent.name);
    if orphans.is_empty() {
        return Ok(Vec::new());
    }
    let mut updated = Vec::new();
    for child in orphans {
        let mut next_child = child.clone();
        let mut changed = false;
        for fk in &mut next_child.foreign_keys {
            let ForeignKeyTarget::Unbound {
                table_name,
                column_names,
            } = &fk.target
            else {
                continue;
            };
            if *table_name != parent.name {
                continue;
            }
            let ref_col_names: Vec<String> = if column_names.is_empty() {
                parent.primary_key().unwrap_or_default()
            } else {
                column_names.clone()
            };
            if ref_col_names.len() != fk.column_ids.len() {
                if foreign_key_checks {
                    return Err(ExecutorError::mysql(
                        1239,
                        "42000",
                        format!(
                            "Incorrect foreign key definition for '{}': Key reference and table reference don't match",
                            fk.name
                        ),
                    ));
                }
                continue;
            }
            let mut parent_col_ids = Vec::with_capacity(ref_col_names.len());
            let mut all_found = true;
            for (pos, rname) in ref_col_names.iter().enumerate() {
                let Some(pcol) = parent.get_column_ci(rname) else {
                    if foreign_key_checks {
                        return Err(ExecutorError::mysql(
                            3734,
                            "HY000",
                            format!(
                                "Failed to add the foreign key constraint. Missing column '{rname}' for constraint '{}' in the referenced table '{}'",
                                fk.name, parent.name.table
                            ),
                        ));
                    }
                    all_found = false;
                    break;
                };
                if foreign_key_checks {
                    if let Some(ccol) = child.get_column_by_id(fk.column_ids[pos]) {
                        if !fk_columns_compatible(ccol, pcol) {
                            return Err(ExecutorError::mysql(
                                3780,
                                "HY000",
                                format!(
                                    "Referencing column '{}' and referenced column '{}' in foreign key constraint '{}' are incompatible.",
                                    ccol.name, pcol.name, fk.name
                                ),
                            ));
                        }
                    }
                }
                parent_col_ids.push(pcol.id);
            }
            if !all_found {
                continue;
            }
            if foreign_key_checks && parent.find_supporting_index(&parent_col_ids).is_none() {
                return Err(ExecutorError::mysql(
                    1822,
                    "HY000",
                    format!(
                        "Failed to add the foreign key constraint. Missing index for constraint '{}' in the referenced table '{}'",
                        fk.name, parent.name.table
                    ),
                ));
            }
            fk.target = ForeignKeyTarget::Bound {
                table_id: parent.id,
                column_ids: parent_col_ids,
            };
            changed = true;
        }
        if changed {
            updated.push(next_child);
        }
    }
    Ok(updated)
}

/// Produce updated child [`TableDef`]s whose `Bound` FKs pointing at `old_id`
/// are re-pointed to `new_id` (used atomically when a parent table rebuilds via
/// `switch_table`, e.g. `ALTER TABLE` rebuild or `TRUNCATE` under `foreign_key_checks = 0`).
pub fn repoint_children_table_id(
    catalog: &Catalog,
    old_id: TableId,
    new_id: TableId,
) -> Vec<TableDef> {
    let mut updated = Vec::new();
    for child in catalog.referencing_tables(old_id) {
        if child.id == old_id {
            // Self-reference is updated on the rebuilt TableDef directly.
            continue;
        }
        let mut next = child.clone();
        let mut changed = false;
        for fk in &mut next.foreign_keys {
            if let ForeignKeyTarget::Bound { table_id, .. } = &mut fk.target {
                if *table_id == old_id {
                    *table_id = new_id;
                    changed = true;
                }
            }
        }
        if changed {
            updated.push(next);
        }
    }
    updated
}

/// Downgrade all `Bound` FKs referencing `dropped_parent` to `Unbound` (preserving
/// its current table and column names) when `DROP TABLE` runs with
/// `foreign_key_checks = 0`.
pub fn unbind_children_on_drop(catalog: &Catalog, dropped_parent: &TableDef) -> Vec<TableDef> {
    let mut updated = Vec::new();
    for child in catalog.referencing_tables(dropped_parent.id) {
        if child.id == dropped_parent.id {
            continue;
        }
        let mut next = child.clone();
        let mut changed = false;
        for fk in &mut next.foreign_keys {
            if let ForeignKeyTarget::Bound {
                table_id,
                column_ids,
            } = &fk.target
            {
                if *table_id == dropped_parent.id {
                    let column_names = column_ids
                        .iter()
                        .map(|&cid| {
                            dropped_parent
                                .get_column_by_id(cid)
                                .map(|c| c.name.clone())
                                .unwrap_or_default()
                        })
                        .collect();
                    fk.target = ForeignKeyTarget::Unbound {
                        table_name: dropped_parent.name.clone(),
                        column_names,
                    };
                    changed = true;
                }
            }
        }
        if changed {
            updated.push(next);
        }
    }
    updated
}

/// Format the InnoDB foreign-key constraint violation suffix shared by MySQL
/// errors 1451 (`ER_ROW_IS_REFERENCED_2`) and 1452 (`ER_NO_REFERENCED_ROW_2`).
pub fn format_fk_violation_detail(
    child: &TableDef,
    fk: &ForeignKeyDef,
    parent_name: &TableName,
    parent_col_names: &[String],
) -> String {
    let child_cols: Vec<String> = fk
        .column_ids
        .iter()
        .filter_map(|&cid| child.get_column_by_id(cid).map(|c| format!("`{}`", c.name)))
        .collect();
    let p_cols: Vec<String> = parent_col_names.iter().map(|c| format!("`{c}`")).collect();
    let mut actions = String::new();
    if fk.on_delete.modifies_child() {
        actions.push_str(" ON DELETE ");
        actions.push_str(fk.on_delete.sql_name());
    }
    if fk.on_update.modifies_child() {
        actions.push_str(" ON UPDATE ");
        actions.push_str(fk.on_update.sql_name());
    }
    format!(
        "(`{}`.`{}`, CONSTRAINT `{}` FOREIGN KEY ({}) REFERENCES `{}` ({}){})",
        child.name.database,
        child.name.table,
        fk.name,
        child_cols.join(", "),
        parent_name.table,
        p_cols.join(", "),
        actions,
    )
}

/// Encode the storage key prefix `[b't'][table_id][index_id][encoded_fk_vals...]`
/// for looking up `fk_vals` in `table` using its supporting `index`.
pub fn encode_fk_lookup_prefix(
    table: &TableDef,
    index: &crate::catalog::IndexDef,
    fk_vals: &[Datum],
) -> Vec<u8> {
    use super::encoding::index_key_prefix;
    use super::key::{self, KeyPart};

    let mut buf = index_key_prefix(table.id, index.id);
    for (part, val) in index.parts.iter().zip(fk_vals.iter()) {
        let kp = KeyPart {
            descending: part.descending,
            prefix: part.prefix_len.map(|n| n as usize),
            collation: table.index_part_collation(part),
        };
        key::encode_part(&mut buf, val, &kp);
    }
    buf
}

/// True if `fk_vals` is exempt from FK checking under `match_option` because
/// of `NULL` values (`MATCH SIMPLE` / `PARTIAL`: any `NULL` skips; `MATCH FULL`:
/// all `NULL` skips, partial `NULL` fails).
///
/// Returns `Ok(true)` if the row should skip FK validation (NULL bypass),
/// `Ok(false)` if all columns are non-NULL and must match a parent row, or
/// `Err(...)` for a partially-NULL `MATCH FULL` tuple.
pub fn check_fk_null_semantics(
    fk_vals: &[Datum],
    match_option: crate::catalog::MatchOption,
    child: &TableDef,
    fk: &ForeignKeyDef,
    parent_name: &TableName,
    parent_col_names: &[String],
) -> ExecutorResult<bool> {
    let null_count = fk_vals.iter().filter(|d| d.is_null()).count();
    if null_count == 0 {
        return Ok(false);
    }
    match match_option {
        crate::catalog::MatchOption::Simple | crate::catalog::MatchOption::Partial => Ok(true),
        crate::catalog::MatchOption::Full => {
            if null_count == fk_vals.len() {
                Ok(true)
            } else {
                let detail = format_fk_violation_detail(child, fk, parent_name, parent_col_names);
                Err(ExecutorError::mysql(
                    1452,
                    "23000",
                    format!(
                        "Cannot add or update a child row: a foreign key constraint fails {detail}"
                    ),
                ))
            }
        }
    }
}

/// Scan all committed rows of `table` in `storage` and verify every row passes
/// every compiled `CHECK` constraint in `checks` (MySQL error 3819 on first
/// violation). Used by `ALTER TABLE ADD CHECK`, `ALTER CHECK ENFORCED`, and
/// column-type changes on tables with enforced `CHECK` constraints.
pub async fn validate_table_rows_against_checks(
    table: &TableDef,
    checks: &[CompiledCheck],
    storage: &dyn crate::storage::StorageEngine,
) -> ExecutorResult<()> {
    if checks.is_empty() {
        return Ok(());
    }
    let layout = super::rowcodec::TableLayout::new(table.id, table.row_shape()?);
    let start = super::encoding::table_key_prefix(table.id);
    let end = super::encoding::table_key_end(table.id);
    let mut scan = storage
        .open_scan(Some(start), Some(end))
        .await
        .map_err(|e| ExecutorError::Internal(e.to_string()))?;
    let empty_vars = UserVariables::default();
    loop {
        let chunk = scan
            .next_chunk(4096)
            .await
            .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        if chunk.is_empty() {
            break;
        }
        for (_, value) in chunk {
            let row = layout.decode(&value)?;
            for chk in checks {
                eval_check_constraint(chk, &row, &empty_vars)?;
            }
        }
    }
    Ok(())
}

/// Verify one decoded child `row` satisfies `fk` against `parent` in `storage`
/// (MySQL error 1452 on mismatch).
#[allow(clippy::too_many_arguments)]
pub async fn validate_row_against_fk(
    child: &TableDef,
    fk: &ForeignKeyDef,
    child_col_positions: &[usize],
    parent: &TableDef,
    parent_idx: &crate::catalog::IndexDef,
    parent_col_ids: &[u32],
    parent_col_names: &[String],
    row: &Row,
    storage: &dyn crate::storage::StorageEngine,
) -> ExecutorResult<()> {
    let fk_vals: Vec<Datum> = child_col_positions
        .iter()
        .map(|&pos| row.get(pos).cloned().unwrap_or(Datum::Null))
        .collect();
    if check_fk_null_semantics(
        &fk_vals,
        fk.match_option,
        child,
        fk,
        &parent.name,
        parent_col_names,
    )? {
        return Ok(());
    }
    let prefix = encode_fk_lookup_prefix(parent, parent_idx, &fk_vals);
    let exact_pk = parent_idx.is_primary() && parent_idx.parts.len() == parent_col_ids.len();
    let exists = if exact_pk {
        storage
            .get(&prefix)
            .await
            .map_err(|e| ExecutorError::Internal(e.to_string()))?
            .is_some()
    } else {
        let upper = super::index_maint::prefix_end(&prefix);
        let mut pscan = storage
            .open_scan(Some(prefix), Some(upper))
            .await
            .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        !pscan
            .next_chunk(1)
            .await
            .map_err(|e| ExecutorError::Internal(e.to_string()))?
            .is_empty()
    };
    if !exists {
        let detail = format_fk_violation_detail(child, fk, &parent.name, parent_col_names);
        return Err(ExecutorError::mysql(
            1452,
            "23000",
            format!("Cannot add or update a child row: a foreign key constraint fails {detail}"),
        ));
    }
    Ok(())
}

/// Scan all committed rows of `child` in `storage` and verify every non-NULL
/// key tuple for `fk` has a matching parent row in `storage` (MySQL error 1452
/// on first orphan row). Used by `ALTER TABLE ADD FOREIGN KEY` when
/// `foreign_key_checks = 1`.
pub async fn validate_table_rows_against_fk(
    child: &TableDef,
    fk: &ForeignKeyDef,
    catalog: &Catalog,
    storage: &dyn crate::storage::StorageEngine,
) -> ExecutorResult<()> {
    let ForeignKeyTarget::Bound {
        table_id: parent_id,
        column_ids: parent_col_ids,
    } = &fk.target
    else {
        return Ok(());
    };
    let parent = if *parent_id == child.id {
        child
    } else {
        let Some(p) = catalog.table_by_id(*parent_id) else {
            return Err(ExecutorError::mysql(
                1824,
                "HY000",
                "Failed to open the referenced table",
            ));
        };
        p
    };
    let parent_col_names: Vec<String> = parent_col_ids
        .iter()
        .filter_map(|&cid| parent.get_column_by_id(cid).map(|c| c.name.clone()))
        .collect();
    let Some(parent_idx) = parent.find_supporting_index(parent_col_ids) else {
        return Err(ExecutorError::mysql(
            1822,
            "HY000",
            format!(
                "Failed to add the foreign key constraint. Missing index for constraint '{}' in the referenced table '{}'",
                fk.name, parent.name.table
            ),
        ));
    };

    let child_col_positions: Vec<usize> = fk
        .column_ids
        .iter()
        .filter_map(|&cid| child.get_column_index_by_id(cid))
        .collect();
    if child_col_positions.len() != fk.column_ids.len() {
        return Ok(());
    }

    let layout = super::rowcodec::TableLayout::new(child.id, child.row_shape()?);
    let start = super::encoding::table_key_prefix(child.id);
    let end = super::encoding::table_key_end(child.id);
    let mut scan = storage
        .open_scan(Some(start), Some(end))
        .await
        .map_err(|e| ExecutorError::Internal(e.to_string()))?;

    loop {
        let chunk = scan
            .next_chunk(4096)
            .await
            .map_err(|e| ExecutorError::Internal(e.to_string()))?;
        if chunk.is_empty() {
            break;
        }
        for (_, value) in chunk {
            let row = layout.decode(&value)?;
            validate_row_against_fk(
                child,
                fk,
                &child_col_positions,
                parent,
                parent_idx,
                parent_col_ids,
                &parent_col_names,
                &row,
                storage,
            )
            .await?;
        }
    }
    Ok(())
}

/// Check if dropping `index` from `table` is forbidden because it is the sole
/// `Public` index supporting a foreign key on `table` (child side) or on any
/// referencing child table (parent side, when `foreign_key_checks = 1`).
pub fn check_drop_index_fk_protection(
    table: &TableDef,
    index: &crate::catalog::IndexDef,
    catalog: &Catalog,
    foreign_key_checks: bool,
) -> ExecutorResult<()> {
    // Child side: always protected regardless of foreign_key_checks (InnoDB rule).
    for fk in &table.foreign_keys {
        if TableDef::index_supports_columns(index, &fk.column_ids)
            && table.supporting_index_count(&fk.column_ids) <= 1
        {
            return Err(ExecutorError::mysql(
                1553,
                "HY000",
                format!(
                    "Cannot drop index '{}': needed in a foreign key constraint",
                    index.name
                ),
            ));
        }
    }
    // Parent side: protected when foreign_key_checks = 1.
    // Check working `table.foreign_keys` for self-references (not stale catalog copy).
    if foreign_key_checks && table.id.0 != 0 {
        for fk in &table.foreign_keys {
            if let ForeignKeyTarget::Bound {
                table_id,
                column_ids,
            } = &fk.target
            {
                if *table_id == table.id
                    && TableDef::index_supports_columns(index, column_ids)
                    && table.supporting_index_count(column_ids) <= 1
                {
                    return Err(ExecutorError::mysql(
                        1553,
                        "HY000",
                        format!(
                            "Cannot drop index '{}': needed in a foreign key constraint",
                            index.name
                        ),
                    ));
                }
            }
        }
        for child in catalog.referencing_tables(table.id) {
            if child.id == table.id {
                continue;
            }
            for fk in &child.foreign_keys {
                if let ForeignKeyTarget::Bound {
                    table_id,
                    column_ids,
                } = &fk.target
                {
                    if *table_id == table.id
                        && TableDef::index_supports_columns(index, column_ids)
                        && table.supporting_index_count(column_ids) <= 1
                    {
                        return Err(ExecutorError::mysql(
                            1553,
                            "HY000",
                            format!(
                                "Cannot drop index '{}': needed in a foreign key constraint",
                                index.name
                            ),
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Check if dropping `col_id` (`col_name`) on `table` is forbidden by any FK
/// (child side: 1828; parent side: 1829) or multi-column CHECK constraint (3959).
/// Single-column CHECK constraints referencing ONLY `col_id` are permitted and
/// automatically dropped alongside the column (matching MySQL 8.0).
fn expr_references_column(expr: &sp::Expr, col_name: &str) -> bool {
    match expr {
        sp::Expr::Identifier(ident) => ident.value.eq_ignore_ascii_case(col_name),
        sp::Expr::CompoundIdentifier(parts) => parts
            .last()
            .is_some_and(|p| p.value.eq_ignore_ascii_case(col_name)),
        sp::Expr::Nested(e)
        | sp::Expr::UnaryOp { expr: e, .. }
        | sp::Expr::IsNull(e)
        | sp::Expr::IsNotNull(e)
        | sp::Expr::IsTrue(e)
        | sp::Expr::IsFalse(e)
        | sp::Expr::IsUnknown(e)
        | sp::Expr::IsNotTrue(e)
        | sp::Expr::IsNotFalse(e)
        | sp::Expr::IsNotUnknown(e)
        | sp::Expr::Cast { expr: e, .. } => expr_references_column(e, col_name),
        sp::Expr::BinaryOp { left, right, .. } => {
            expr_references_column(left, col_name) || expr_references_column(right, col_name)
        }
        sp::Expr::Between {
            expr, low, high, ..
        } => {
            expr_references_column(expr, col_name)
                || expr_references_column(low, col_name)
                || expr_references_column(high, col_name)
        }
        sp::Expr::InList { expr, list, .. } => {
            expr_references_column(expr, col_name)
                || list.iter().any(|e| expr_references_column(e, col_name))
        }
        sp::Expr::Function(f) => {
            if let sp::FunctionArguments::List(list) = &f.args {
                list.args.iter().any(|arg| match arg {
                    sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(e))
                    | sp::FunctionArg::Named {
                        arg: sp::FunctionArgExpr::Expr(e),
                        ..
                    } => expr_references_column(e, col_name),
                    _ => false,
                })
            } else {
                false
            }
        }
        sp::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand
                .as_ref()
                .is_some_and(|e| expr_references_column(e, col_name))
                || conditions.iter().any(|c| {
                    expr_references_column(&c.condition, col_name)
                        || expr_references_column(&c.result, col_name)
                })
                || else_result
                    .as_ref()
                    .is_some_and(|e| expr_references_column(e, col_name))
        }
        _ => false,
    }
}

pub fn check_drop_column_constraints(
    table: &TableDef,
    col_id: u32,
    col_name: &str,
    catalog: &Catalog,
    foreign_key_checks: bool,
) -> ExecutorResult<()> {
    // Generated column dependency check (MySQL error 3108)
    for col in &table.columns {
        if col.id == col_id {
            continue;
        }
        if let Some(ref gen_def) = col.generated {
            if let Ok(ast) = parse_check_expr(&gen_def.expr_sql) {
                if expr_references_column(&ast, col_name) {
                    return Err(ExecutorError::mysql(
                        3108,
                        "HY000",
                        format!("Column '{col_name}' has a generated column dependency."),
                    ));
                }
            }
        }
    }
    // Child-side FK check (error 1828)
    for fk in &table.foreign_keys {
        if fk.column_ids.contains(&col_id) {
            return Err(ExecutorError::mysql(
                1828,
                "HY000",
                format!(
                    "Cannot drop column '{col_name}': needed in a foreign key constraint '{}'",
                    fk.name
                ),
            ));
        }
    }
    // Parent-side FK check (error 1829), including self-references via working `table`.
    if foreign_key_checks && table.id.0 != 0 {
        for fk in &table.foreign_keys {
            if let ForeignKeyTarget::Bound {
                table_id,
                column_ids,
            } = &fk.target
            {
                if *table_id == table.id && column_ids.contains(&col_id) {
                    return Err(ExecutorError::mysql(
                        1829,
                        "HY000",
                        format!(
                            "Cannot drop column '{col_name}': needed in a foreign key constraint '{}' of table '{}'",
                            fk.name, table.name.table
                        ),
                    ));
                }
            }
        }
        for child in catalog.referencing_tables(table.id) {
            if child.id == table.id {
                continue;
            }
            for fk in &child.foreign_keys {
                if let ForeignKeyTarget::Bound {
                    table_id,
                    column_ids,
                } = &fk.target
                {
                    if *table_id == table.id && column_ids.contains(&col_id) {
                        return Err(ExecutorError::mysql(
                            1829,
                            "HY000",
                            format!(
                                "Cannot drop column '{col_name}': needed in a foreign key constraint '{}' of table '{}'",
                                fk.name, child.name.table
                            ),
                        ));
                    }
                }
            }
        }
    }
    // Multi-column CHECK constraint check (error 3959)
    for chk in &table.check_constraints {
        if chk.column_ids.contains(&col_id) && chk.column_ids.len() > 1 {
            return Err(ExecutorError::mysql(
                3959,
                "HY000",
                format!(
                    "Check constraint '{}' uses column '{col_name}', hence column cannot be dropped or renamed.",
                    chk.name
                ),
            ));
        }
    }
    Ok(())
}

/// Check if renaming `col_id` (`col_name`) is forbidden by any CHECK constraint
/// referencing it (MySQL error 3959).
pub fn check_rename_column_constraints(
    table: &TableDef,
    col_id: u32,
    col_name: &str,
) -> ExecutorResult<()> {
    for chk in &table.check_constraints {
        if chk.column_ids.contains(&col_id) {
            return Err(ExecutorError::mysql(
                3959,
                "HY000",
                format!(
                    "Check constraint '{}' uses column '{col_name}', hence column cannot be dropped or renamed.",
                    chk.name
                ),
            ));
        }
    }
    Ok(())
}

/// Verify that modifying `col_id` on `new_def` preserves FK type/collation
/// compatibility (3780) and `SET NULL` nullability (1830) on both child and
/// parent sides when `foreign_key_checks = 1`.
pub fn check_modify_column_fk_compat(
    new_def: &TableDef,
    col_id: u32,
    catalog: &Catalog,
    foreign_key_checks: bool,
) -> ExecutorResult<()> {
    let Some(new_col) = new_def.get_column_by_id(col_id) else {
        return Ok(());
    };
    // MySQL 8.0 error 3818: a column referenced by a CHECK constraint cannot be AUTO_INCREMENT.
    if new_col.auto_increment {
        for chk in &new_def.check_constraints {
            if chk.column_ids.contains(&col_id) {
                return Err(ExecutorError::mysql(
                    3818,
                    "HY000",
                    format!(
                        "Check constraint '{}' cannot refer to an auto-increment column.",
                        chk.name
                    ),
                ));
            }
        }
    }
    // Child side: SET NULL requires nullable; compatible type with parent.
    for fk in &new_def.foreign_keys {
        if let Some(pos) = fk.column_ids.iter().position(|&id| id == col_id) {
            if !new_col.nullable
                && (matches!(fk.on_delete, ReferentialAction::SetNull)
                    || matches!(fk.on_update, ReferentialAction::SetNull))
            {
                return Err(ExecutorError::mysql(
                    1830,
                    "HY000",
                    format!(
                        "Column '{}' cannot be NOT NULL: needed in a foreign key constraint '{}' SET NULL",
                        new_col.name, fk.name
                    ),
                ));
            }
            if foreign_key_checks {
                if let ForeignKeyTarget::Bound {
                    table_id,
                    column_ids,
                } = &fk.target
                {
                    let parent = if *table_id == new_def.id {
                        Some(new_def)
                    } else {
                        catalog.table_by_id(*table_id)
                    };
                    if let Some(parent) = parent {
                        if let Some(pcol) = column_ids
                            .get(pos)
                            .and_then(|&pid| parent.get_column_by_id(pid))
                        {
                            if !fk_columns_compatible(new_col, pcol) {
                                return Err(ExecutorError::mysql(
                                    3780,
                                    "HY000",
                                    format!(
                                        "Referencing column '{}' and referenced column '{}' in foreign key constraint '{}' are incompatible.",
                                        new_col.name, pcol.name, fk.name
                                    ),
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    // Parent side: compatible type with all referencing child columns (including self-refs).
    if foreign_key_checks && new_def.id.0 != 0 {
        for fk in &new_def.foreign_keys {
            if let ForeignKeyTarget::Bound {
                table_id,
                column_ids,
            } = &fk.target
            {
                if *table_id == new_def.id {
                    if let Some(pos) = column_ids.iter().position(|&id| id == col_id) {
                        if let Some(ccol) = fk
                            .column_ids
                            .get(pos)
                            .and_then(|&cid| new_def.get_column_by_id(cid))
                        {
                            if !fk_columns_compatible(ccol, new_col) {
                                return Err(ExecutorError::mysql(
                                    3780,
                                    "HY000",
                                    format!(
                                        "Referencing column '{}' and referenced column '{}' in foreign key constraint '{}' are incompatible.",
                                        ccol.name, new_col.name, fk.name
                                    ),
                                ));
                            }
                        }
                    }
                }
            }
        }
        for child in catalog.referencing_tables(new_def.id) {
            if child.id == new_def.id {
                continue;
            }
            for fk in &child.foreign_keys {
                if let ForeignKeyTarget::Bound {
                    table_id,
                    column_ids,
                } = &fk.target
                {
                    if *table_id == new_def.id {
                        if let Some(pos) = column_ids.iter().position(|&id| id == col_id) {
                            if let Some(ccol) = fk
                                .column_ids
                                .get(pos)
                                .and_then(|&cid| child.get_column_by_id(cid))
                            {
                                if !fk_columns_compatible(ccol, new_col) {
                                    return Err(ExecutorError::mysql(
                                        3780,
                                        "HY000",
                                        format!(
                                            "Referencing column '{}' and referenced column '{}' in foreign key constraint '{}' are incompatible.",
                                            ccol.name, new_col.name, fk.name
                                        ),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Constraint, MatchOption};
    use crate::collation::CollationId;

    fn mysql_code(err: ExecutorError) -> u16 {
        match err {
            ExecutorError::Mysql { code, .. } => code,
            other => panic!("expected ExecutorError::Mysql, got {other:?}"),
        }
    }

    #[test]
    fn check_validation_enforces_mysql_error_codes() {
        let mut catalog = Catalog::new();
        catalog.create_database("db").unwrap();
        let mut tbl = TableDef::new(TableName::new("db", "t"))
            .with_id(TableId(10))
            .column(
                ColumnDef::new("id", DataType::Int)
                    .nullable(false)
                    .auto_increment(),
            )
            .column(ColumnDef::new("a", DataType::Int))
            .column(ColumnDef::new("b", DataType::Int))
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]));

        // Valid check compiles and evaluates with SQL 3VL
        let (chk, expr) = validate_and_compile_check(
            &tbl,
            &CheckConstraintSpec {
                name: Some("chk_pos".into()),
                expr_sql: "a > 0".into(),
                enforced: true,
                inline_column: Some("a".into()),
            },
            &catalog,
            None,
        )
        .unwrap();
        assert_eq!(chk.name, "chk_pos");
        assert_eq!(chk.column_ids, vec![tbl.get_column("a").unwrap().id]);
        let cc = CompiledCheck {
            name: chk.name.clone(),
            expr,
        };
        let vars = UserVariables::default();
        assert!(eval_check_constraint(
            &cc,
            &Row::new(vec![Datum::Int(1), Datum::Int(5), Datum::Null]),
            &vars
        )
        .is_ok());
        assert!(eval_check_constraint(
            &cc,
            &Row::new(vec![Datum::Int(1), Datum::Null, Datum::Null]),
            &vars
        )
        .is_ok());
        assert_eq!(
            mysql_code(
                eval_check_constraint(
                    &cc,
                    &Row::new(vec![Datum::Int(1), Datum::Int(0), Datum::Null]),
                    &vars
                )
                .unwrap_err()
            ),
            3819
        );
        tbl.check_constraints.push(chk);

        // Duplicate name -> 3822
        assert_eq!(
            mysql_code(
                validate_and_compile_check(
                    &tbl,
                    &CheckConstraintSpec {
                        name: Some("CHK_POS".into()),
                        expr_sql: "b > 0".into(),
                        enforced: true,
                        inline_column: None,
                    },
                    &catalog,
                    None,
                )
                .unwrap_err()
            ),
            3822
        );

        // Non-deterministic function -> 3814
        assert_eq!(
            mysql_code(
                validate_and_compile_check(
                    &tbl,
                    &CheckConstraintSpec {
                        name: None,
                        expr_sql: "a > RAND()".into(),
                        enforced: true,
                        inline_column: None,
                    },
                    &catalog,
                    None,
                )
                .unwrap_err()
            ),
            3814
        );

        // Variable -> 3816 (ER_CHECK_CONSTRAINT_VARIABLES)
        assert_eq!(
            mysql_code(
                validate_and_compile_check(
                    &tbl,
                    &CheckConstraintSpec {
                        name: None,
                        expr_sql: "a > @x".into(),
                        enforced: true,
                        inline_column: None,
                    },
                    &catalog,
                    None,
                )
                .unwrap_err()
            ),
            3816
        );

        // Subquery -> 3815 (ER_CHECK_CONSTRAINT_FUNCTION_IS_NOT_ALLOWED)
        assert_eq!(
            mysql_code(
                validate_and_compile_check(
                    &tbl,
                    &CheckConstraintSpec {
                        name: None,
                        expr_sql: "a IN (SELECT 1)".into(),
                        enforced: true,
                        inline_column: None,
                    },
                    &catalog,
                    None,
                )
                .unwrap_err()
            ),
            3815
        );

        // AUTO_INCREMENT column -> 3818 (ER_CHECK_CONSTRAINT_REFERS_AUTO_INCREMENT_COLUMN)
        assert_eq!(
            mysql_code(
                validate_and_compile_check(
                    &tbl,
                    &CheckConstraintSpec {
                        name: None,
                        expr_sql: "id > 0".into(),
                        enforced: true,
                        inline_column: None,
                    },
                    &catalog,
                    None,
                )
                .unwrap_err()
            ),
            3818
        );

        // Inline column check referencing another column -> 3813 (ER_COLUMN_CHECK_CONSTRAINT_REFERENCES_OTHER_COLUMN)
        assert_eq!(
            mysql_code(
                validate_and_compile_check(
                    &tbl,
                    &CheckConstraintSpec {
                        name: None,
                        expr_sql: "a + b > 0".into(),
                        enforced: true,
                        inline_column: Some("a".into()),
                    },
                    &catalog,
                    None,
                )
                .unwrap_err()
            ),
            3813
        );
    }

    #[test]
    fn fk_validation_auto_index_compat_and_rebind() {
        let mut catalog = Catalog::new();
        catalog.create_database("db").unwrap();

        let parent = TableDef::new(TableName::new("db", "parent"))
            .with_id(TableId(100))
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("unindexed", DataType::Int))
            .column(
                ColumnDef::new("code", DataType::Varchar(20))
                    .collation(CollationId::Utf8mb40900AiCi),
            )
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]));
        catalog.create_table(parent).unwrap();

        let mut child = TableDef::new(TableName::new("db", "child"))
            .with_id(TableId(101))
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("pid", DataType::Int))
            .column(ColumnDef::new("bad_pid", DataType::BigInt))
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]));

        // Missing parent table -> 1824 when foreign_key_checks=1
        assert_eq!(
            mysql_code(
                validate_and_bind_fk(
                    &mut child,
                    &ForeignKeySpec {
                        name: None,
                        columns: vec!["pid".into()],
                        ref_table: TableName::new("db", "missing"),
                        ref_columns: vec!["id".into()],
                        on_delete: ReferentialAction::Restrict,
                        on_update: ReferentialAction::Restrict,
                        match_option: MatchOption::Simple,
                    },
                    &catalog,
                    true,
                    None,
                )
                .unwrap_err()
            ),
            1824
        );

        // Missing parent index -> 1822
        assert_eq!(
            mysql_code(
                validate_and_bind_fk(
                    &mut child,
                    &ForeignKeySpec {
                        name: None,
                        columns: vec!["pid".into()],
                        ref_table: TableName::new("db", "parent"),
                        ref_columns: vec!["unindexed".into()],
                        on_delete: ReferentialAction::Restrict,
                        on_update: ReferentialAction::Restrict,
                        match_option: MatchOption::Simple,
                    },
                    &catalog,
                    true,
                    None,
                )
                .unwrap_err()
            ),
            1822
        );

        // Type mismatch (BIGINT vs INT) -> 3780
        assert_eq!(
            mysql_code(
                validate_and_bind_fk(
                    &mut child,
                    &ForeignKeySpec {
                        name: None,
                        columns: vec!["bad_pid".into()],
                        ref_table: TableName::new("db", "parent"),
                        ref_columns: vec!["id".into()],
                        on_delete: ReferentialAction::Restrict,
                        on_update: ReferentialAction::Restrict,
                        match_option: MatchOption::Simple,
                    },
                    &catalog,
                    true,
                    None,
                )
                .unwrap_err()
            ),
            3780
        );

        // Valid FK binds by ID and auto-creates child index
        let mut child2 = TableDef::new(TableName::new("db", "child"))
            .with_id(TableId(101))
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("pid", DataType::Int))
            .constraint(Constraint::PrimaryKey(vec!["id".to_string()]));
        let (fk, created_idx) = validate_and_bind_fk(
            &mut child2,
            &ForeignKeySpec {
                name: Some("fk_p".into()),
                columns: vec!["pid".into()],
                ref_table: TableName::new("db", "parent"),
                ref_columns: vec!["id".into()],
                on_delete: ReferentialAction::Cascade,
                on_update: ReferentialAction::NoAction,
                match_option: MatchOption::Simple,
            },
            &catalog,
            true,
            None,
        )
        .unwrap();
        assert!(created_idx.is_some());
        assert!(matches!(
            fk.target,
            ForeignKeyTarget::Bound {
                table_id: TableId(100),
                ..
            }
        ));
        child2.foreign_keys.push(fk);

        // Sole supporting child index cannot be dropped (1553)
        let auto_idx = child2.get_index("fk_p").unwrap().clone();
        assert_eq!(
            mysql_code(
                check_drop_index_fk_protection(&child2, &auto_idx, &catalog, true).unwrap_err()
            ),
            1553
        );
    }
}
