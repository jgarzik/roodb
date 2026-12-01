//! Sort executor
//!
//! Implements ORDER BY by collecting all rows, sorting them, then emitting.

use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::logical::ResolvedExpr;

use crate::server::session::UserVariables;

use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::{empty_params, evaluate, EvalCtx, ExecExpr};
use super::row::Row;
use super::Executor;

/// Sort executor
pub struct Sort {
    /// Input executor
    input: Box<dyn Executor>,
    /// Compiled order by expressions with ascending flag
    order_by: Vec<(Arc<ExecExpr>, bool)>,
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
            .map(|(expr, asc)| (ExecExpr::compile_arc(expr), *asc))
            .collect();
        Self::from_compiled(input, compiled, empty_params(), user_variables)
    }

    /// Create a sort executor from precompiled expressions and parameters.
    pub fn from_compiled(
        input: Box<dyn Executor>,
        order_by: Vec<(Arc<ExecExpr>, bool)>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        Sort {
            input,
            order_by,
            params,
            rows: Vec::new(),
            position: 0,
            user_variables,
        }
    }
}

#[async_trait]
impl Executor for Sort {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.input.open().await?;

        // Collect all rows in batches with cooperative yielding
        self.rows.clear();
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
        let strict = StrictFlags::from_vars(&self.user_variables);

        // Precompute sort keys for each row, yielding periodically on large inputs
        let mut keyed_rows: Vec<(Vec<super::datum::Datum>, Row)> =
            Vec::with_capacity(self.rows.len());
        for (i, row) in self.rows.drain(..).enumerate() {
            if i > 0 && i.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                super::cancel::yield_checkpoint().await?;
            }
            let ctx = EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
            let mut keys = Vec::with_capacity(order_by.len());
            for (expr, _) in order_by {
                keys.push(evaluate(expr, &ctx)?);
            }
            keyed_rows.push((keys, row));
        }

        if keyed_rows.len() > super::DEFAULT_BATCH_SIZE * 2 {
            super::cancel::yield_checkpoint().await?;
        }

        // Sort by keys
        keyed_rows.sort_by(|(keys_a, _), (keys_b, _)| {
            for (i, (key_a, key_b)) in keys_a.iter().zip(keys_b.iter()).enumerate() {
                let ascending = order_by.get(i).map(|(_, asc)| *asc).unwrap_or(true);
                let cmp = key_a.cmp(key_b);
                let cmp = if ascending { cmp } else { cmp.reverse() };
                if cmp != std::cmp::Ordering::Equal {
                    return cmp;
                }
            }
            std::cmp::Ordering::Equal
        });

        // Extract sorted rows
        self.rows = keyed_rows.into_iter().map(|(_, row)| row).collect();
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
            }),
            true,
        )];

        let interrupt = Interrupt::new();
        interrupt.raise(reason::KILL_QUERY);
        let mut sort = Sort::new(input, order_by, empty_vars());
        let err = scope(interrupt, sort.open()).await.unwrap_err();
        assert!(matches!(err, ExecutorError::QueryInterrupted));
    }
}
