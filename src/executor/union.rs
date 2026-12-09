//! Union executor
//!
//! Concatenates results from two child executors.
//! UNION ALL returns all rows; UNION removes duplicates.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use super::datum::Datum;
use super::error::{ExecutorError, ExecutorResult};
use super::exec_expr::ExecExpr;
use super::key::CanonicalKey;
use super::row::Row;
use super::Executor;
use crate::collation::CollationId;
use crate::planner::logical::SetOpKind;
use crate::planner::PhysicalPlan;
use crate::server::session::UserVariables;

/// Set-operation executor (`UNION`, `INTERSECT`, `EXCEPT`, each `ALL` or `DISTINCT`).
///
/// - `UNION ALL` streams `left` then `right` without buffering.
/// - `UNION DISTINCT` streams `left` then `right`, deduplicating via hash set.
/// - `INTERSECT [ALL|DISTINCT]` materializes `right` into a multiset map and
///   streams `left`, emitting matching rows (`min(l, r)` for `ALL`, `1` for `DISTINCT`).
/// - `EXCEPT [ALL|DISTINCT]` materializes `right` into a multiset map and
///   streams `left`, emitting non-matched rows (`max(0, l - r)` for `ALL`,
///   `1 if l > 0 && r == 0` for `DISTINCT`).
pub struct Union {
    left: Box<dyn Executor>,
    right: Box<dyn Executor>,
    op: SetOpKind,
    all: bool,
    left_exhausted: bool,
    right_opened: bool,
    right_counts: HashMap<Vec<CanonicalKey>, usize>,
    collations: Vec<CollationId>,
    seen: Option<HashSet<Vec<CanonicalKey>>>,
    in_batch: Vec<Row>,
}

impl Union {
    pub fn new(left: Box<dyn Executor>, right: Box<dyn Executor>, all: bool) -> Self {
        Self::with_op_and_collations(left, right, SetOpKind::Union, all, Vec::new())
    }

    pub fn with_collations(
        left: Box<dyn Executor>,
        right: Box<dyn Executor>,
        all: bool,
        collations: Vec<CollationId>,
    ) -> Self {
        Self::with_op_and_collations(left, right, SetOpKind::Union, all, collations)
    }

    pub fn with_op_and_collations(
        left: Box<dyn Executor>,
        right: Box<dyn Executor>,
        op: SetOpKind,
        all: bool,
        collations: Vec<CollationId>,
    ) -> Self {
        Union {
            left,
            right,
            op,
            all,
            left_exhausted: false,
            right_opened: false,
            right_counts: HashMap::new(),
            collations,
            seen: if all { None } else { Some(HashSet::new()) },
            in_batch: Vec::new(),
        }
    }
}

#[async_trait]
impl Executor for Union {
    async fn open(&mut self) -> ExecutorResult<()> {
        if self.right_opened {
            self.right.close().await?;
            self.right_opened = false;
        }
        self.right_counts.clear();
        self.in_batch.clear();
        if let Some(ref mut seen) = self.seen {
            seen.clear();
        }
        if matches!(self.op, SetOpKind::Intersect | SetOpKind::Except) {
            self.right.open().await?;
            self.right_opened = true;
            loop {
                self.in_batch.clear();
                self.right.next_batch(&mut self.in_batch).await?;
                if self.in_batch.is_empty() {
                    break;
                }
                for row in self.in_batch.drain(..) {
                    let key = CanonicalKey::from_row_collated(row.values(), &self.collations);
                    *self.right_counts.entry(key).or_insert(0) += 1;
                }
                super::cancel::yield_checkpoint().await?;
            }
            self.right.close().await?;
            self.right_opened = false;
        }
        self.left.open().await?;
        self.left_exhausted = false;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        let mut pulls = 0usize;
        match self.op {
            SetOpKind::Union => loop {
                if pulls > 0 {
                    super::cancel::yield_checkpoint().await?;
                }
                self.in_batch.clear();
                if !self.left_exhausted {
                    self.left.next_batch(&mut self.in_batch).await?;
                    if self.in_batch.is_empty() {
                        self.left_exhausted = true;
                        if !self.right_opened {
                            self.right.open().await?;
                            self.right_opened = true;
                        }
                        self.right.next_batch(&mut self.in_batch).await?;
                    }
                } else {
                    if !self.right_opened {
                        self.right.open().await?;
                        self.right_opened = true;
                    }
                    self.right.next_batch(&mut self.in_batch).await?;
                }
                if self.in_batch.is_empty() {
                    return Ok(());
                }
                pulls += 1;

                if let Some(ref mut seen) = self.seen {
                    for row in self.in_batch.drain(..) {
                        let key = CanonicalKey::from_row_collated(row.values(), &self.collations);
                        if seen.insert(key) {
                            out.push(row);
                        }
                    }
                    if !out.is_empty() {
                        return Ok(());
                    }
                } else {
                    out.append(&mut self.in_batch);
                    return Ok(());
                }
            },
            SetOpKind::Intersect => loop {
                if pulls > 0 {
                    super::cancel::yield_checkpoint().await?;
                }
                self.in_batch.clear();
                self.left.next_batch(&mut self.in_batch).await?;
                if self.in_batch.is_empty() {
                    return Ok(());
                }
                pulls += 1;
                for row in self.in_batch.drain(..) {
                    let key = CanonicalKey::from_row_collated(row.values(), &self.collations);
                    if self.all {
                        if let Some(cnt) = self.right_counts.get_mut(&key) {
                            if *cnt > 0 {
                                *cnt -= 1;
                                out.push(row);
                            }
                        }
                    } else if self.right_counts.contains_key(&key) {
                        if let Some(ref mut seen) = self.seen {
                            if seen.insert(key) {
                                out.push(row);
                            }
                        }
                    }
                }
                if !out.is_empty() {
                    return Ok(());
                }
            },
            SetOpKind::Except => loop {
                if pulls > 0 {
                    super::cancel::yield_checkpoint().await?;
                }
                self.in_batch.clear();
                self.left.next_batch(&mut self.in_batch).await?;
                if self.in_batch.is_empty() {
                    return Ok(());
                }
                pulls += 1;
                for row in self.in_batch.drain(..) {
                    let key = CanonicalKey::from_row_collated(row.values(), &self.collations);
                    if self.all {
                        if let Some(cnt) = self.right_counts.get_mut(&key) {
                            if *cnt > 0 {
                                *cnt -= 1;
                                continue;
                            }
                        }
                        out.push(row);
                    } else if !self.right_counts.contains_key(&key) {
                        if let Some(ref mut seen) = self.seen {
                            if seen.insert(key) {
                                out.push(row);
                            }
                        }
                    }
                }
                if !out.is_empty() {
                    return Ok(());
                }
            },
        }
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.in_batch.clear();
        self.right_counts.clear();
        self.left.close().await?;
        if self.right_opened {
            self.right.close().await?;
            self.right_opened = false;
        }
        Ok(())
    }
}

/// Shared per-execution working tables for active `WITH RECURSIVE` CTEs.
pub type CteWorkTables = Arc<RwLock<HashMap<String, Arc<Vec<Row>>>>>;

/// Leaf executor that scans the current iteration's working table for a
/// `WITH RECURSIVE` CTE.
pub struct CteWorkTableScan {
    name: String,
    work_tables: CteWorkTables,
    rows: Arc<Vec<Row>>,
    pos: usize,
}

impl CteWorkTableScan {
    pub fn new(name: String, work_tables: CteWorkTables) -> Self {
        Self {
            name,
            work_tables,
            rows: Arc::new(Vec::new()),
            pos: 0,
        }
    }
}

#[async_trait]
impl Executor for CteWorkTableScan {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows = self
            .work_tables
            .read()
            .get(&self.name)
            .cloned()
            .unwrap_or_else(|| Arc::new(Vec::new()));
        self.pos = 0;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.pos >= self.rows.len() {
            return Ok(());
        }
        let end = (self.pos + super::DEFAULT_BATCH_SIZE).min(self.rows.len());
        out.extend_from_slice(&self.rows[self.pos..end]);
        self.pos = end;
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.pos = self.rows.len();
        Ok(())
    }
}

/// Iterative fixed-point executor for `WITH RECURSIVE cte AS (seed UNION [ALL] recursive)`.
///
/// Materializes the seed query once, then repeatedly runs the recursive plan against
/// the newly produced working-table rows until a fixed point is reached or
/// `@@cte_max_recursion_depth` is exceeded (MySQL error 3636).
pub struct RecursiveCteExec {
    name: String,
    seed: Box<dyn Executor>,
    recursive_plan: PhysicalPlan,
    recursive_exprs: Vec<Arc<ExecExpr>>,
    all: bool,
    collations: Vec<CollationId>,
    engine: super::engine::ExecutorEngine,
    params: Arc<[Datum]>,
    user_variables: UserVariables,
    result_rows: Vec<Row>,
    pos: usize,
}

impl RecursiveCteExec {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        name: String,
        seed: Box<dyn Executor>,
        recursive_plan: PhysicalPlan,
        recursive_exprs: Vec<Arc<ExecExpr>>,
        all: bool,
        collations: Vec<CollationId>,
        engine: super::engine::ExecutorEngine,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        Self {
            name,
            seed,
            recursive_plan,
            recursive_exprs,
            all,
            collations,
            engine,
            params,
            user_variables,
            result_rows: Vec::new(),
            pos: 0,
        }
    }

    fn max_recursion_depth(&self) -> u64 {
        let key = crate::sql::SysVar::slot_key(
            crate::sql::SysVarScope::Session,
            crate::sql::SysVar::CteMaxRecursionDepth,
        );
        self.user_variables
            .read()
            .get(&key)
            .and_then(|d| match d {
                Datum::UnsignedInt(u) => Some(*u),
                Datum::Int(i) => Some((*i).max(0) as u64),
                _ => d.as_int().map(|v| v.max(0) as u64),
            })
            .unwrap_or(1000)
    }
}

#[async_trait]
impl Executor for RecursiveCteExec {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.result_rows.clear();
        self.pos = 0;

        let max_depth = self.max_recursion_depth();
        let mut seen: Option<HashSet<Vec<CanonicalKey>>> =
            if self.all { None } else { Some(HashSet::new()) };

        // 1. Drain seed branch into initial working table
        self.seed.open().await?;
        let mut working: Vec<Row> = Vec::new();
        let mut batch: Vec<Row> = Vec::new();
        loop {
            batch.clear();
            self.seed.next_batch(&mut batch).await?;
            if batch.is_empty() {
                break;
            }
            for row in batch.drain(..) {
                if let Some(ref mut s) = seen {
                    let key = CanonicalKey::from_row_collated(row.values(), &self.collations);
                    if !s.insert(key) {
                        continue;
                    }
                }
                self.result_rows.push(row.clone());
                working.push(row);
            }
        }
        self.seed.close().await?;

        // 2. Fixed-point iteration over the recursive step
        let mut iterations: u64 = 0;
        let prev_entry = self
            .engine
            .cte_work_tables()
            .read()
            .get(&self.name)
            .cloned();
        let loop_res: ExecutorResult<()> = async {
            while !working.is_empty() {
                super::cancel::yield_checkpoint().await?;
                iterations += 1;
                if iterations > max_depth {
                    return Err(ExecutorError::mysql(
                        3636,
                        "HY000",
                        format!(
                            "Recursive query aborted after {} iterations. \
                             Try increasing @@cte_max_recursion_depth to a larger value.",
                            max_depth
                        ),
                    ));
                }
                self.engine
                    .cte_work_tables()
                    .write()
                    .insert(self.name.clone(), Arc::new(working));

                let mut rec_exec = self.engine.build_compiled_node_with_exprs(
                    &self.recursive_plan,
                    &self.recursive_exprs,
                    &self.params,
                )?;
                rec_exec.open().await?;
                let mut next_working: Vec<Row> = Vec::new();
                loop {
                    batch.clear();
                    rec_exec.next_batch(&mut batch).await?;
                    if batch.is_empty() {
                        break;
                    }
                    for row in batch.drain(..) {
                        if let Some(ref mut s) = seen {
                            let key =
                                CanonicalKey::from_row_collated(row.values(), &self.collations);
                            if !s.insert(key) {
                                continue;
                            }
                        }
                        self.result_rows.push(row.clone());
                        next_working.push(row);
                    }
                }
                rec_exec.close().await?;
                working = next_working;
            }
            Ok(())
        }
        .await;

        // Restore/remove working-table slot so nested or subsequent queries stay clean
        {
            let mut map = self.engine.cte_work_tables().write();
            match prev_entry {
                Some(old) => {
                    map.insert(self.name.clone(), old);
                }
                None => {
                    map.remove(&self.name);
                }
            }
        }
        loop_res
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.pos >= self.result_rows.len() {
            return Ok(());
        }
        let end = (self.pos + super::DEFAULT_BATCH_SIZE).min(self.result_rows.len());
        out.extend_from_slice(&self.result_rows[self.pos..end]);
        self.pos = end;
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.result_rows.clear();
        self.pos = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct VecExec {
        rows: Vec<Row>,
        pos: usize,
    }

    impl VecExec {
        fn boxed(rows: Vec<Row>) -> Box<dyn Executor> {
            Box::new(Self { rows, pos: 0 })
        }
    }

    #[async_trait]
    impl Executor for VecExec {
        async fn open(&mut self) -> ExecutorResult<()> {
            self.pos = 0;
            Ok(())
        }
        async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
            if self.pos < self.rows.len() {
                out.extend_from_slice(&self.rows[self.pos..]);
                self.pos = self.rows.len();
            }
            Ok(())
        }
        async fn close(&mut self) -> ExecutorResult<()> {
            Ok(())
        }
    }

    async fn drain(mut exec: Union) -> Vec<Vec<Datum>> {
        exec.open().await.unwrap();
        let mut out = Vec::new();
        loop {
            let mut batch = Vec::new();
            exec.next_batch(&mut batch).await.unwrap();
            if batch.is_empty() {
                break;
            }
            out.extend(batch.into_iter().map(|r| r.values().to_vec()));
        }
        exec.close().await.unwrap();
        out
    }

    #[tokio::test]
    async fn intersect_and_except_distinct_and_all_with_nulls() {
        let mk = |vals: &[Option<i64>]| {
            vals.iter()
                .map(|v| Row::new(vec![v.map_or(Datum::Null, Datum::Int)]))
                .collect::<Vec<_>>()
        };
        let left = || mk(&[Some(1), Some(1), Some(2), Some(2), Some(3), None, None]);
        let right = || mk(&[Some(1), Some(2), Some(2), Some(4), None]);

        // INTERSECT DISTINCT: 1, 2, NULL
        let res = drain(Union::with_op_and_collations(
            VecExec::boxed(left()),
            VecExec::boxed(right()),
            SetOpKind::Intersect,
            false,
            Vec::new(),
        ))
        .await;
        assert_eq!(
            res,
            vec![vec![Datum::Int(1)], vec![Datum::Int(2)], vec![Datum::Null]]
        );

        // INTERSECT ALL: min(count_l, count_r) -> 1, 2, 2, NULL
        let res = drain(Union::with_op_and_collations(
            VecExec::boxed(left()),
            VecExec::boxed(right()),
            SetOpKind::Intersect,
            true,
            Vec::new(),
        ))
        .await;
        assert_eq!(
            res,
            vec![
                vec![Datum::Int(1)],
                vec![Datum::Int(2)],
                vec![Datum::Int(2)],
                vec![Datum::Null],
            ]
        );

        // EXCEPT DISTINCT: 3
        let res = drain(Union::with_op_and_collations(
            VecExec::boxed(left()),
            VecExec::boxed(right()),
            SetOpKind::Except,
            false,
            Vec::new(),
        ))
        .await;
        assert_eq!(res, vec![vec![Datum::Int(3)]]);

        // EXCEPT ALL: max(0, count_l - count_r) -> 1, 3, NULL
        let res = drain(Union::with_op_and_collations(
            VecExec::boxed(left()),
            VecExec::boxed(right()),
            SetOpKind::Except,
            true,
            Vec::new(),
        ))
        .await;
        assert_eq!(
            res,
            vec![vec![Datum::Int(1)], vec![Datum::Int(3)], vec![Datum::Null]]
        );
    }
}
