//! Sort executor
//!
//! Implements `ORDER BY`. When a `LIMIT` (+ `OFFSET`) is pushed down from the
//! planner (`top_k`), maintains a bounded top-K max-heap in `O(K)` memory and
//! `O(N log K)` time (fast-pathing rejected rows with a single comparison
//! against the heap root); otherwise materializes and sorts all input rows.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

use async_trait::async_trait;

use crate::collation::CollationId;
use crate::planner::logical::ResolvedExpr;

use crate::server::session::UserVariables;

use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::row::Row;
use super::Executor;

/// Maximum `K` for which the bounded top-K binary heap is preferred over full
/// vector sort (also guards against `LIMIT 18446744073709551615 OFFSET N`).
const MAX_TOP_K_HEAP: usize = 65_536;

/// Compare two sort-key tuples according to `dirs` (`true` = ASC, `false` = DESC)
/// and per-key `collations`.
#[inline]
fn cmp_sort_keys(
    keys_a: &[Datum],
    keys_b: &[Datum],
    dirs: &[bool],
    collations: &[CollationId],
) -> Ordering {
    for (i, (key_a, key_b)) in keys_a.iter().zip(keys_b.iter()).enumerate() {
        let ascending = dirs.get(i).copied().unwrap_or(true);
        let col = collations.get(i).copied().unwrap_or(CollationId::DEFAULT);
        let cmp = key_a.cmp_collated(key_b, col);
        let cmp = if ascending { cmp } else { cmp.reverse() };
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    Ordering::Equal
}

/// Entry stored inside the bounded top-K max-heap.
///
/// Ordered so the *worst* retained row (largest key under `dirs`, breaking ties
/// by later arrival `seq` for stability parity with `slice::sort_by`) sits at
/// the root of `BinaryHeap` and is evicted first.
struct HeapEntry {
    keys: Vec<Datum>,
    seq: usize,
    row: Row,
    dirs: Arc<[bool]>,
    collations: Arc<[CollationId]>,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapEntry {}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_sort_keys(&self.keys, &other.keys, &self.dirs, &self.collations)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

/// Sort executor
pub struct Sort {
    /// Input executor
    input: Box<dyn Executor>,
    /// Compiled order by expressions with ascending flag and collation
    order_by: Vec<(Arc<ExecExpr>, bool, CollationId)>,
    /// Optional bounded top-K limit (`limit + offset`) pushed from `Limit`
    top_k: Option<usize>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// Collected and sorted rows
    rows: Vec<Row>,
    /// Current position in sorted rows
    position: usize,
    /// User variables
    user_variables: UserVariables,
}

impl Sort {
    /// Create a new sort executor
    pub fn new(
        input: Box<dyn Executor>,
        order_by: Vec<(ResolvedExpr, bool)>,
        user_variables: UserVariables,
    ) -> Self {
        let compiled = order_by
            .iter()
            .map(|(expr, asc)| {
                (
                    ExecExpr::compile_arc(expr),
                    *asc,
                    expr.expr_collation(CollationId::DEFAULT),
                )
            })
            .collect();
        Self::from_compiled(input, compiled, empty_params(), user_variables)
    }

    /// Create a sort executor from precompiled expressions and parameters.
    pub fn from_compiled(
        input: Box<dyn Executor>,
        order_by: Vec<(Arc<ExecExpr>, bool, CollationId)>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        Sort {
            input,
            order_by,
            top_k: None,
            params,
            rows: Vec::new(),
            position: 0,
            user_variables,
        }
    }

    /// Restrict this sort to retain at most the best `limit` rows using a
    /// bounded top-K heap.
    #[must_use]
    pub fn with_limit(mut self, limit: Option<usize>) -> Self {
        self.top_k = limit;
        self
    }

    /// Stream input batches through a bounded max-heap retaining at most `k` rows.
    async fn open_top_k(&mut self, k: usize, strict: StrictFlags) -> ExecutorResult<()> {
        let dirs: Arc<[bool]> = self.order_by.iter().map(|(_, asc, _)| *asc).collect();
        let collations: Arc<[CollationId]> = self.order_by.iter().map(|(_, _, col)| *col).collect();
        let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::with_capacity(k.min(4096));
        let mut buf = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        let mut batches = 0usize;
        let mut seq = 0usize;

        loop {
            if batches > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            buf.clear();
            self.input.next_batch(&mut buf).await?;
            if buf.is_empty() {
                break;
            }
            for row in buf.drain(..) {
                let ctx = EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                let mut keys = Vec::with_capacity(self.order_by.len());
                for (expr, _, _) in &self.order_by {
                    keys.push(eval!(expr, &ctx)?);
                }
                let row_seq = seq;
                seq += 1;

                if heap.len() < k {
                    heap.push(HeapEntry {
                        keys,
                        seq: row_seq,
                        row,
                        dirs: Arc::clone(&dirs),
                        collations: Arc::clone(&collations),
                    });
                } else if let Some(mut worst) = heap.peek_mut() {
                    if cmp_sort_keys(&keys, &worst.keys, &dirs, &collations) == Ordering::Less {
                        *worst = HeapEntry {
                            keys,
                            seq: row_seq,
                            row,
                            dirs: Arc::clone(&dirs),
                            collations: Arc::clone(&collations),
                        };
                    }
                }
            }
            batches += 1;
        }

        self.rows = heap.into_sorted_vec().into_iter().map(|e| e.row).collect();
        self.record_sort_stats(self.rows.len());
        self.position = 0;
        Ok(())
    }

    fn record_sort_stats(&self, row_count: usize) {
        if self.order_by.is_empty() {
            return;
        }
        let mut w = self.user_variables.write();
        let prev_scans = match w.get("__sys_sort_scan") {
            Some(Datum::Int(n)) => *n,
            _ => 0,
        };
        let prev_rows = match w.get("__sys_sort_rows") {
            Some(Datum::Int(n)) => *n,
            _ => 0,
        };
        w.insert("__sys_sort_scan".to_string(), Datum::Int(prev_scans + 1));
        w.insert(
            "__sys_sort_rows".to_string(),
            Datum::Int(prev_rows + row_count as i64),
        );
    }
}

#[async_trait]
impl Executor for Sort {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        self.position = 0;

        if self.top_k == Some(0) {
            return Ok(());
        }

        self.input.open().await?;
        let strict = StrictFlags::from_vars(&self.user_variables);

        if let Some(k) = self.top_k {
            if k <= MAX_TOP_K_HEAP {
                return self.open_top_k(k, strict).await;
            }
        }

        // Collect all rows in batches with cooperative yielding
        let mut buf = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        let mut batches = 0usize;
        loop {
            if batches > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            buf.clear();
            self.input.next_batch(&mut buf).await?;
            if buf.is_empty() {
                break;
            }
            self.rows.append(&mut buf);
            batches += 1;
        }

        // Sort rows
        // Note: We need to handle errors during sort, but Rust's sort_by
        // doesn't support fallible comparisons. We evaluate sort keys upfront.
        let order_by = &self.order_by;
        let dirs: Vec<bool> = order_by.iter().map(|(_, asc, _)| *asc).collect();
        let collations: Vec<CollationId> = order_by.iter().map(|(_, _, col)| *col).collect();

        // Precompute sort keys for each row, yielding periodically on large inputs
        let mut keyed_rows: Vec<(Vec<super::datum::Datum>, Row)> =
            Vec::with_capacity(self.rows.len());
        for (i, row) in self.rows.drain(..).enumerate() {
            if i > 0 && i.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                super::cancel::yield_checkpoint().await?;
            }
            let ctx = EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
            let mut keys = Vec::with_capacity(order_by.len());
            for (expr, _, _) in order_by {
                keys.push(eval!(expr, &ctx)?);
            }
            keyed_rows.push((keys, row));
        }

        if keyed_rows.len() > super::DEFAULT_BATCH_SIZE * 2 {
            super::cancel::yield_checkpoint().await?;
        }

        // Sort by keys
        keyed_rows
            .sort_by(|(keys_a, _), (keys_b, _)| cmp_sort_keys(keys_a, keys_b, &dirs, &collations));

        // Extract sorted rows
        self.rows = keyed_rows.into_iter().map(|(_, row)| row).collect();
        self.record_sort_stats(self.rows.len());
        self.position = 0;

        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.position >= self.rows.len() {
            return Ok(());
        }
        let end = (self.position + super::DEFAULT_BATCH_SIZE).min(self.rows.len());
        out.extend(self.rows[self.position..end].iter().cloned());
        self.position = end;
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        self.position = 0;
        self.input.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::executor::datum::Datum;
    use crate::planner::logical::ResolvedColumn;
    use crate::server::session::UserVariables;
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn empty_vars() -> UserVariables {
        Arc::new(RwLock::new(HashMap::new()))
    }

    struct MockExecutor {
        rows: Vec<Row>,
        position: usize,
    }

    #[async_trait]
    impl Executor for MockExecutor {
        async fn open(&mut self) -> ExecutorResult<()> {
            self.position = 0;
            Ok(())
        }

        async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
            if self.position < self.rows.len() {
                out.push(self.rows[self.position].clone());
                self.position += 1;
            }
            Ok(())
        }

        async fn close(&mut self) -> ExecutorResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_sort_ascending() {
        let rows = vec![
            Row::new(vec![Datum::Int(3)]),
            Row::new(vec![Datum::Int(1)]),
            Row::new(vec![Datum::Int(2)]),
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });

        let order_by = vec![(
            ResolvedExpr::Column(ResolvedColumn {
                table: "t".to_string(),
                name: "c".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            }),
            true, // ascending
        )];

        let mut sort = Sort::new(input, order_by, empty_vars());
        sort.open().await.unwrap();

        let vals: Vec<_> = crate::executor::collect_rows(&mut sort)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get(0).unwrap().as_int().unwrap())
            .collect();
        assert_eq!(vals, vec![1, 2, 3]);

        sort.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_sort_descending() {
        let rows = vec![
            Row::new(vec![Datum::Int(1)]),
            Row::new(vec![Datum::Int(3)]),
            Row::new(vec![Datum::Int(2)]),
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });

        let order_by = vec![(
            ResolvedExpr::Column(ResolvedColumn {
                table: "t".to_string(),
                name: "c".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            }),
            false, // descending
        )];

        let mut sort = Sort::new(input, order_by, empty_vars());
        sort.open().await.unwrap();

        let vals: Vec<_> = crate::executor::collect_rows(&mut sort)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get(0).unwrap().as_int().unwrap())
            .collect();
        assert_eq!(vals, vec![3, 2, 1]);

        sort.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_sort_respects_cancel_checkpoint() {
        use crate::executor::cancel::{reason, scope, Interrupt};
        use crate::executor::error::ExecutorError;

        let rows: Vec<Row> = (0..1000).map(|i| Row::new(vec![Datum::Int(i)])).collect();
        let input = Box::new(MockExecutor { rows, position: 0 });
        let order_by = vec![(
            ResolvedExpr::Column(ResolvedColumn {
                table: "t".to_string(),
                name: "c".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            }),
            true,
        )];

        let interrupt = Interrupt::new();
        interrupt.raise(reason::KILL_QUERY);
        let mut sort = Sort::new(input, order_by, empty_vars());
        let err = scope(interrupt, sort.open()).await.unwrap_err();
        assert!(matches!(err, ExecutorError::QueryInterrupted));
    }

    #[tokio::test]
    async fn test_sort_top_k_heap_parity_with_full_sort() {
        let rows = vec![
            Row::new(vec![Datum::Int(30), Datum::String("a".into())]),
            Row::new(vec![Datum::Null, Datum::String("null1".into())]),
            Row::new(vec![Datum::Int(10), Datum::String("b".into())]),
            Row::new(vec![Datum::Int(20), Datum::String("c".into())]),
            Row::new(vec![Datum::Int(10), Datum::String("d".into())]),
            Row::new(vec![Datum::Null, Datum::String("null2".into())]),
            Row::new(vec![Datum::Int(50), Datum::String("e".into())]),
            Row::new(vec![Datum::Int(20), Datum::String("f".into())]),
        ];

        let col0 = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "k".to_string(),
            index: 0,
            data_type: DataType::Int,
            nullable: true,
            default_value: None,
            is_outer_ref: false,
            collation: CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });

        for asc in [true, false] {
            let order_by = vec![(col0.clone(), asc)];
            let mut full = Sort::new(
                Box::new(MockExecutor {
                    rows: rows.clone(),
                    position: 0,
                }),
                order_by.clone(),
                empty_vars(),
            );
            full.open().await.unwrap();
            let expected = crate::executor::collect_rows(&mut full).await.unwrap();
            full.close().await.unwrap();

            for k in [0usize, 1, 2, 3, 5, 8, 12] {
                let mut bounded = Sort::new(
                    Box::new(MockExecutor {
                        rows: rows.clone(),
                        position: 0,
                    }),
                    order_by.clone(),
                    empty_vars(),
                )
                .with_limit(Some(k));
                bounded.open().await.unwrap();
                let actual = crate::executor::collect_rows(&mut bounded).await.unwrap();
                bounded.close().await.unwrap();
                assert_eq!(
                    actual,
                    expected[..k.min(expected.len())].to_vec(),
                    "parity mismatch for asc={asc}, k={k}"
                );
            }
        }
    }
}
