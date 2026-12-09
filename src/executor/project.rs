//! Project executor
//!
//! Projects (transforms) rows by evaluating expressions.

use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::logical::ResolvedExpr;

use crate::server::session::UserVariables;

use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::row::Row;
use super::Executor;

/// Project executor
pub struct Project {
    /// Input executor
    input: Box<dyn Executor>,
    /// Compiled expressions to evaluate
    expressions: Vec<Arc<ExecExpr>>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// User variables
    user_variables: UserVariables,
    /// Reusable input batch buffer
    in_batch: Vec<Row>,
    /// Next unread row index in `in_batch` (used in `row_by_row` mode)
    in_pos: usize,
    /// When true (projections contain side-effectful calls such as `GET_LOCK`
    /// or stored functions), evaluate 1 row per `next_batch` so downstream
    /// `InsertSelect` / `Limit` stop evaluating at the exact failing/limit row.
    row_by_row: bool,
}

impl Project {
    /// Create a new project executor
    pub fn new(
        input: Box<dyn Executor>,
        expressions: Vec<(ResolvedExpr, String)>,
        user_variables: UserVariables,
    ) -> Self {
        let compiled = expressions
            .iter()
            .map(|(expr, _)| ExecExpr::compile_arc(expr))
            .collect();
        Self::from_compiled(input, compiled, empty_params(), user_variables)
    }

    /// Create a project executor from precompiled expressions and parameters.
    pub fn from_compiled(
        input: Box<dyn Executor>,
        expressions: Vec<Arc<ExecExpr>>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        let row_by_row = expressions.iter().any(|e| e.has_side_effects());
        Project {
            input,
            expressions,
            params,
            user_variables,
            in_batch: Vec::new(),
            in_pos: 0,
            row_by_row,
        }
    }
}

#[async_trait]
impl Executor for Project {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.in_batch.clear();
        self.in_pos = 0;
        self.input.open().await
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.row_by_row {
            if self.in_pos >= self.in_batch.len() {
                self.in_batch.clear();
                self.in_pos = 0;
                self.input.next_batch(&mut self.in_batch).await?;
                if self.in_batch.is_empty() {
                    return Ok(());
                }
            }
            let input_row =
                std::mem::replace(&mut self.in_batch[self.in_pos], Row::new(Vec::new()));
            self.in_pos += 1;
            let strict = StrictFlags::from_vars(&self.user_variables);
            let ctx = EvalCtx::with_strict(&input_row, &self.params, &self.user_variables, strict);
            let mut values = Vec::with_capacity(self.expressions.len());
            for expr in &self.expressions {
                values.push(eval!(expr, &ctx)?);
            }
            out.push(Row::new(values));
            return Ok(());
        }
        self.in_batch.clear();
        self.input.next_batch(&mut self.in_batch).await?;
        if self.in_batch.is_empty() {
            return Ok(());
        }
        let strict = StrictFlags::from_vars(&self.user_variables);
        out.reserve(self.in_batch.len());
        for input_row in self.in_batch.drain(..) {
            let ctx = EvalCtx::with_strict(&input_row, &self.params, &self.user_variables, strict);
            let mut values = Vec::with_capacity(self.expressions.len());
            for expr in &self.expressions {
                values.push(eval!(expr, &ctx)?);
            }
            out.push(Row::new(values));
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.in_batch.clear();
        self.in_pos = 0;
        self.input.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::executor::datum::Datum;
    use crate::planner::logical::{BinaryOp, ResolvedColumn};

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

    use crate::server::session::UserVariables;
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn empty_vars() -> UserVariables {
        Arc::new(RwLock::new(HashMap::new()))
    }

    #[tokio::test]
    async fn test_project() {
        let rows = vec![
            Row::new(vec![Datum::Int(1), Datum::Int(10)]),
            Row::new(vec![Datum::Int(2), Datum::Int(20)]),
        ];

        let input = Box::new(MockExecutor { rows, position: 0 });

        // Project: col0, col0 + col1
        let expressions = vec![
            (
                ResolvedExpr::Column(ResolvedColumn {
                    table: "t".to_string(),
                    name: "a".to_string(),
                    index: 0,
                    data_type: DataType::Int,
                    nullable: false,
                    default_value: None,
                    is_outer_ref: false,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                    enum_set: None,
                }),
                "a".to_string(),
            ),
            (
                ResolvedExpr::BinaryOp {
                    left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                        table: "t".to_string(),
                        name: "a".to_string(),
                        index: 0,
                        data_type: DataType::Int,
                        nullable: false,
                        default_value: None,
                        is_outer_ref: false,
                        collation: crate::collation::CollationId::DEFAULT,
                        type_meta: Default::default(),
                        enum_set: None,
                    })),
                    op: BinaryOp::Add,
                    right: Box::new(ResolvedExpr::Column(ResolvedColumn {
                        table: "t".to_string(),
                        name: "b".to_string(),
                        index: 1,
                        data_type: DataType::Int,
                        nullable: false,
                        default_value: None,
                        is_outer_ref: false,
                        collation: crate::collation::CollationId::DEFAULT,
                        type_meta: Default::default(),
                        enum_set: None,
                    })),
                    result_type: DataType::BigInt,
                },
                "sum".to_string(),
            ),
        ];

        let mut project = Project::new(input, expressions, empty_vars());
        project.open().await.unwrap();

        let rows = crate::executor::collect_rows(&mut project).await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].len(), 2);
        assert_eq!(rows[0].get(0).unwrap().as_int(), Some(1));
        assert_eq!(rows[0].get(1).unwrap().as_int(), Some(11));
        assert_eq!(rows[1].get(0).unwrap().as_int(), Some(2));
        assert_eq!(rows[1].get(1).unwrap().as_int(), Some(22));

        project.close().await.unwrap();
    }
}
