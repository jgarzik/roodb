//! Join executor
//!
//! Implements nested loop join for all join types.

use std::collections::VecDeque;
use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::logical::{JoinType, ResolvedExpr};

use crate::server::session::UserVariables;

use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::row::Row;
use super::Executor;

/// Nested loop join executor
pub struct NestedLoopJoin {
    /// Left input executor
    left: Box<dyn Executor>,
    /// Right input executor
    right: Box<dyn Executor>,
    /// Join type
    join_type: JoinType,
    /// Optional compiled join condition
    condition: Option<Arc<ExecExpr>>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// Materialized right side rows
    right_rows: Vec<Row>,
    /// Current left row
    current_left: Option<Row>,
    /// Buffered batch of upcoming left rows
    left_batch: VecDeque<Row>,
    /// Reusable scratch buffer for pulling left batches
    left_buf: Vec<Row>,
    /// Current position in right rows
    right_position: usize,
    /// Number of columns in left input (for outer joins)
    left_width: usize,
    /// Number of columns in right input (for outer joins)
    right_width: usize,
    /// For left/full join: whether current left row matched any right row
    left_matched: bool,
    /// For right/full join: which right rows have been matched
    right_matched: Vec<bool>,
    /// For right/full join: position for emitting unmatched right rows
    unmatched_right_pos: usize,
    /// Whether we've finished the main join loop
    main_loop_done: bool,
    /// User variables
    user_variables: UserVariables,
}

impl NestedLoopJoin {
    /// Create a new nested loop join executor
    ///
    /// `left_width` and `right_width` are the expected output widths.
    /// These are needed to create null-padded rows for outer joins
    /// even when one side is empty.
    pub fn new(
        left: Box<dyn Executor>,
        right: Box<dyn Executor>,
        join_type: JoinType,
        condition: Option<ResolvedExpr>,
        left_width: usize,
        right_width: usize,
        user_variables: UserVariables,
    ) -> Self {
        Self::from_compiled(
            left,
            right,
            join_type,
            condition.as_ref().map(ExecExpr::compile_arc),
            empty_params(),
            left_width,
            right_width,
            user_variables,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_compiled(
        left: Box<dyn Executor>,
        right: Box<dyn Executor>,
        join_type: JoinType,
        condition: Option<Arc<ExecExpr>>,
        params: Arc<[Datum]>,
        left_width: usize,
        right_width: usize,
        user_variables: UserVariables,
    ) -> Self {
        NestedLoopJoin {
            left,
            right,
            join_type,
            condition,
            params,
            right_rows: Vec::new(),
            current_left: None,
            left_batch: VecDeque::new(),
            left_buf: Vec::new(),
            right_position: 0,
            left_width,
            right_width,
            left_matched: false,
            right_matched: Vec::new(),
            unmatched_right_pos: 0,
            main_loop_done: false,
            user_variables,
        }
    }

    /// Create a null-padded row of the given width
    fn null_row(width: usize) -> Row {
        Row::new(vec![Datum::Null; width])
    }

    /// Check if the join condition matches for the combined row
    async fn matches(&mut self, combined: &Row) -> ExecutorResult<bool> {
        match &self.condition {
            Some(cond) => {
                let strict = StrictFlags::from_vars(&self.user_variables);
                let ctx =
                    EvalCtx::with_strict(combined, &self.params, &self.user_variables, strict);
                let result = eval!(cond, &ctx)?;
                Ok(result.as_bool().unwrap_or(false))
            }
            None => Ok(true), // No condition = cross join
        }
    }
    /// Pull the next left row from the buffered left batch.
    async fn next_left_row(&mut self) -> ExecutorResult<Option<Row>> {
        if let Some(row) = self.left_batch.pop_front() {
            return Ok(Some(row));
        }
        self.left_buf.clear();
        self.left.next_batch(&mut self.left_buf).await?;
        if self.left_buf.is_empty() {
            return Ok(None);
        }
        self.left_batch.extend(self.left_buf.drain(..));
        Ok(self.left_batch.pop_front())
    }
}

#[async_trait]
impl Executor for NestedLoopJoin {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.left.open().await?;
        self.right.open().await?;

        // Materialize right side in batches with cooperative yielding
        self.right_rows.clear();
        let mut buf = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        let mut batches = 0usize;
        loop {
            if batches > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            buf.clear();
            self.right.next_batch(&mut buf).await?;
            if buf.is_empty() {
                break;
            }
            self.right_rows.append(&mut buf);
            batches += 1;
        }

        // Initialize right_matched for right/full joins
        self.right_matched = vec![false; self.right_rows.len()];
        self.left_batch.clear();
        self.left_buf.clear();

        // Get first left row
        self.current_left = self.next_left_row().await?;

        self.right_position = 0;
        self.left_matched = false;
        self.unmatched_right_pos = 0;
        self.main_loop_done = false;

        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        let mut work = 0usize;
        if !self.main_loop_done {
            while let Some(left_row) = self.current_left.clone() {
                while self.right_position < self.right_rows.len() {
                    if work > 0 && work.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                        super::cancel::yield_checkpoint().await?;
                    }
                    work += 1;

                    let right_row = &self.right_rows[self.right_position];
                    self.right_position += 1;

                    let combined = Row::concat_ref(&left_row, right_row);

                    if self.matches(&combined).await? {
                        self.left_matched = true;
                        if matches!(self.join_type, JoinType::Right | JoinType::Full) {
                            self.right_matched[self.right_position - 1] = true;
                        }
                        out.push(combined);
                        if out.len() >= super::DEFAULT_BATCH_SIZE {
                            return Ok(());
                        }
                    }
                }

                // Finished scanning right side for this left row
                if !self.left_matched && matches!(self.join_type, JoinType::Left | JoinType::Full) {
                    let null_right = Self::null_row(self.right_width);
                    let combined = Row::concat_ref(&left_row, &null_right);
                    out.push(combined);
                }

                self.current_left = self.next_left_row().await?;
                self.right_position = 0;
                self.left_matched = false;

                if out.len() >= super::DEFAULT_BATCH_SIZE {
                    return Ok(());
                }
            }

            self.main_loop_done = true;
        }

        // For right/full outer join, emit unmatched right rows
        if matches!(self.join_type, JoinType::Right | JoinType::Full) {
            while self.unmatched_right_pos < self.right_rows.len() {
                let pos = self.unmatched_right_pos;
                self.unmatched_right_pos += 1;

                if !self.right_matched[pos] {
                    let null_left = Self::null_row(self.left_width);
                    let right_row = self.right_rows[pos].clone();
                    out.push(null_left.concat(right_row));
                    if out.len() >= super::DEFAULT_BATCH_SIZE {
                        return Ok(());
                    }
                }
            }
        }

        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.right_rows.clear();
        self.current_left = None;
        self.left_batch.clear();
        self.left_buf.clear();
        self.right_matched.clear();
        self.left.close().await?;
        self.right.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
    async fn test_cross_join() {
        let left_rows = vec![Row::new(vec![Datum::Int(1)]), Row::new(vec![Datum::Int(2)])];
        let right_rows = vec![
            Row::new(vec![Datum::String("a".to_string())]),
            Row::new(vec![Datum::String("b".to_string())]),
        ];

        let left = Box::new(MockExecutor {
            rows: left_rows,
            position: 0,
        });
        let right = Box::new(MockExecutor {
            rows: right_rows,
            position: 0,
        });

        let mut join = NestedLoopJoin::new(left, right, JoinType::Cross, None, 1, 1, empty_vars());
        join.open().await.unwrap();

        let count = crate::executor::collect_rows(&mut join)
            .await
            .unwrap()
            .len();
        assert_eq!(count, 4); // 2 x 2 = 4

        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_inner_join() {
        use crate::catalog::DataType;
        use crate::planner::logical::{BinaryOp, ResolvedColumn};

        // Left: (id, name)
        let left_rows = vec![
            Row::new(vec![Datum::Int(1), Datum::String("alice".to_string())]),
            Row::new(vec![Datum::Int(2), Datum::String("bob".to_string())]),
            Row::new(vec![Datum::Int(3), Datum::String("carol".to_string())]),
        ];
        // Right: (user_id, order)
        let right_rows = vec![
            Row::new(vec![Datum::Int(1), Datum::String("order1".to_string())]),
            Row::new(vec![Datum::Int(1), Datum::String("order2".to_string())]),
            Row::new(vec![Datum::Int(2), Datum::String("order3".to_string())]),
        ];

        let left = Box::new(MockExecutor {
            rows: left_rows,
            position: 0,
        });
        let right = Box::new(MockExecutor {
            rows: right_rows,
            position: 0,
        });

        // Condition: left.id = right.user_id (columns 0 and 2 in combined)
        let condition = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "l".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "r".to_string(),
                name: "user_id".to_string(),
                index: 2,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })),
            result_type: DataType::Boolean,
        };

        let mut join = NestedLoopJoin::new(
            left,
            right,
            JoinType::Inner,
            Some(condition),
            2,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        assert_eq!(results.len(), 3); // alice matches 2, bob matches 1, carol matches 0

        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_left_join() {
        use crate::catalog::DataType;
        use crate::planner::logical::{BinaryOp, ResolvedColumn};

        let left_rows = vec![
            Row::new(vec![Datum::Int(1)]),
            Row::new(vec![Datum::Int(2)]),
            Row::new(vec![Datum::Int(3)]), // no match
        ];
        let right_rows = vec![
            Row::new(vec![Datum::Int(1), Datum::String("a".to_string())]),
            Row::new(vec![Datum::Int(2), Datum::String("b".to_string())]),
        ];

        let left = Box::new(MockExecutor {
            rows: left_rows,
            position: 0,
        });
        let right = Box::new(MockExecutor {
            rows: right_rows,
            position: 0,
        });

        let condition = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "l".to_string(),
                name: "id".to_string(),
                index: 0,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "r".to_string(),
                name: "id".to_string(),
                index: 1,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })),
            result_type: DataType::Boolean,
        };

        let mut join = NestedLoopJoin::new(
            left,
            right,
            JoinType::Left,
            Some(condition),
            1,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        assert_eq!(results.len(), 3); // 1 matches, 2 matches, 3 gets nulls

        // Check that row 3 has NULL in right columns
        let row3 = &results[2];
        assert_eq!(row3.get(0).unwrap().as_int(), Some(3));
        assert!(row3.get(1).unwrap().is_null());
        assert!(row3.get(2).unwrap().is_null());

        join.close().await.unwrap();
    }
}
