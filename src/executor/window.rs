//! Window function executor.
//!
//! Buffers all input rows, groups by PARTITION BY, sorts each partition
//! by ORDER BY, computes window function values, and appends them to rows.

use std::sync::Arc;

use async_trait::async_trait;

use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::key::CanonicalKey;
use super::row::Row;
use crate::collation::CollationId;
use crate::executor::datum::Datum;
use crate::planner::logical::WindowFuncDesc;
use crate::server::session::UserVariables;

use super::Executor;

/// Precompiled window function descriptor.
pub struct CompiledWindowFunc {
    pub name: String,
    pub args: Vec<Arc<ExecExpr>>,
    pub arg_collation: CollationId,
    pub partition_by: Vec<Arc<ExecExpr>>,
    pub partition_collations: Vec<CollationId>,
    pub order_by: Vec<(Arc<ExecExpr>, bool, CollationId)>,
}

/// A window function executor
pub struct Window {
    input: Box<dyn Executor>,
    window_funcs: Vec<CompiledWindowFunc>,
    params: Arc<[Datum]>,
    user_variables: UserVariables,
    /// Buffered output rows (computed in open())
    output: Vec<Row>,
    output_idx: usize,
}

impl Window {
    pub fn new(
        input: Box<dyn Executor>,
        window_funcs: Vec<WindowFuncDesc>,
        user_variables: UserVariables,
    ) -> Self {
        let compiled = window_funcs
            .into_iter()
            .map(
                |(_, name, args, partition_by, order_by, _)| CompiledWindowFunc {
                    name,
                    arg_collation: args.first().map_or(CollationId::DEFAULT, |a| {
                        a.expr_collation(CollationId::DEFAULT)
                    }),
                    args: args.iter().map(ExecExpr::compile_arc).collect(),
                    partition_collations: partition_by
                        .iter()
                        .map(|p| p.expr_collation(CollationId::DEFAULT))
                        .collect(),
                    partition_by: partition_by.iter().map(ExecExpr::compile_arc).collect(),
                    order_by: order_by
                        .iter()
                        .map(|(e, asc)| {
                            (
                                ExecExpr::compile_arc(e),
                                *asc,
                                e.expr_collation(CollationId::DEFAULT),
                            )
                        })
                        .collect(),
                },
            )
            .collect();
        Self::from_compiled(input, compiled, empty_params(), user_variables)
    }

    pub fn from_compiled(
        input: Box<dyn Executor>,
        window_funcs: Vec<CompiledWindowFunc>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        Window {
            input,
            window_funcs,
            params,
            user_variables,
            output: Vec::new(),
            output_idx: 0,
        }
    }
}

#[async_trait]
impl Executor for Window {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.input.open().await?;

        // Buffer all input rows in batches with cooperative yielding
        let mut rows = Vec::new();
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
            rows.append(&mut buf);
            batches += 1;
        }

        if rows.is_empty() {
            return Ok(());
        }

        // For each window function, compute values and store them
        // We'll process one window function at a time and append columns
        let num_input_cols = rows[0].len();
        let num_window_funcs = self.window_funcs.len();

        // Initialize result: each row gets extra columns for window functions
        let mut result_rows: Vec<Vec<Datum>> = rows
            .iter()
            .map(|r| {
                let mut vals: Vec<Datum> = (0..num_input_cols)
                    .map(|i| r.get(i).cloned().unwrap_or(Datum::Null))
                    .collect();
                vals.extend(std::iter::repeat_n(Datum::Null, num_window_funcs));
                vals
            })
            .collect();

        // Every expression the window functions use, evaluated once for
        // each row (awaiting any that waits): partitioning, sorting and
        // framing then look the values up.
        let strict = StrictFlags::from_vars(&self.user_variables);
        // (What fails to evaluate counts as missing, as it always has.)
        let mut values: std::collections::HashMap<usize, Vec<Option<Datum>>> =
            std::collections::HashMap::new();
        for wf in &self.window_funcs {
            let exprs = wf
                .args
                .iter()
                .chain(&wf.partition_by)
                .chain(wf.order_by.iter().map(|(e, _, _)| e));
            for expr in exprs {
                let key = Arc::as_ptr(expr) as usize;
                if values.contains_key(&key) {
                    continue;
                }
                let mut column = Vec::with_capacity(rows.len());
                for row in &rows {
                    let ctx = EvalCtx::with_strict(row, &self.params, &self.user_variables, strict);
                    column.push(eval!(expr, &ctx).ok());
                }
                values.insert(key, column);
            }
        }
        let eval_row = |expr: &Arc<ExecExpr>, row: usize| -> Result<Datum, ()> {
            values[&(Arc::as_ptr(expr) as usize)][row].clone().ok_or(())
        };

        for (wf_idx, wf) in self.window_funcs.iter().enumerate() {
            let name = &wf.name;
            let args = &wf.args;
            let partition_by = &wf.partition_by;
            let order_by = &wf.order_by;
            // Compute partition keys for all rows
            let mut partition_keys: Vec<Vec<Datum>> = Vec::new();
            for row in 0..rows.len() {
                let key: Vec<Datum> = partition_by
                    .iter()
                    .map(|e| eval_row(e, row).unwrap_or(Datum::Null))
                    .collect();
                partition_keys.push(key);
            }

            // Group row indices by canonical partition key
            let mut partitions: Vec<Vec<usize>> = Vec::new();
            let mut partition_map: std::collections::HashMap<Vec<CanonicalKey>, usize> =
                std::collections::HashMap::new();
            for (i, key) in partition_keys.iter().enumerate() {
                let canonical = CanonicalKey::from_row_collated(key, &wf.partition_collations);
                let partition_idx = partition_map.len();
                let idx = *partition_map.entry(canonical).or_insert(partition_idx);
                if idx == partitions.len() {
                    partitions.push(Vec::new());
                }
                partitions[idx].push(i);
            }

            // Sort each partition by ORDER BY
            if !order_by.is_empty() {
                for partition in &mut partitions {
                    partition.sort_by(|&a, &b| {
                        for (expr, ascending, col) in order_by {
                            let va = eval_row(expr, a).unwrap_or(Datum::Null);
                            let vb = eval_row(expr, b).unwrap_or(Datum::Null);
                            let cmp = va.cmp_collated(&vb, *col);
                            let cmp = if *ascending { cmp } else { cmp.reverse() };
                            if cmp != std::cmp::Ordering::Equal {
                                return cmp;
                            }
                        }
                        std::cmp::Ordering::Equal
                    });
                }
            }

            // Compute window function for each row in each partition
            let col_offset = num_input_cols + wf_idx;
            let name_upper = name.to_uppercase();

            for partition in &partitions {
                match name_upper.as_str() {
                    "ROW_NUMBER" => {
                        for (rank, &row_idx) in partition.iter().enumerate() {
                            result_rows[row_idx][col_offset] = Datum::Int((rank + 1) as i64);
                        }
                    }
                    "RANK" => {
                        let mut rank = 1i64;
                        let mut prev_key: Option<Vec<Datum>> = None;
                        for (pos, &row_idx) in partition.iter().enumerate() {
                            let key: Vec<Datum> = order_by
                                .iter()
                                .map(|(e, _, _)| eval_row(e, row_idx).unwrap_or(Datum::Null))
                                .collect();
                            if let Some(ref prev) = prev_key {
                                let same =
                                    key.iter().zip(prev.iter()).zip(order_by.iter()).all(
                                        |((a, b), (_, _, col))| a.cmp_collated(b, *col).is_eq(),
                                    );
                                if !same {
                                    rank = (pos + 1) as i64;
                                }
                            }
                            result_rows[row_idx][col_offset] = Datum::Int(rank);
                            prev_key = Some(key);
                        }
                    }
                    "DENSE_RANK" => {
                        let mut rank = 1i64;
                        let mut prev_key: Option<Vec<Datum>> = None;
                        for &row_idx in partition {
                            let key: Vec<Datum> = order_by
                                .iter()
                                .map(|(e, _, _)| eval_row(e, row_idx).unwrap_or(Datum::Null))
                                .collect();
                            if let Some(ref prev) = prev_key {
                                let same =
                                    key.iter().zip(prev.iter()).zip(order_by.iter()).all(
                                        |((a, b), (_, _, col))| a.cmp_collated(b, *col).is_eq(),
                                    );
                                if !same {
                                    rank += 1;
                                }
                            }
                            result_rows[row_idx][col_offset] = Datum::Int(rank);
                            prev_key = Some(key);
                        }
                    }
                    "NTILE" => {
                        let n = if !args.is_empty() {
                            eval_row(&args[0], partition[0])
                                .ok()
                                .and_then(|d| d.as_int())
                                .unwrap_or(1) as usize
                        } else {
                            1
                        };
                        let n = n.max(1);
                        let total = partition.len();
                        for (pos, &row_idx) in partition.iter().enumerate() {
                            let bucket = (pos * n / total) + 1;
                            result_rows[row_idx][col_offset] = Datum::Int(bucket as i64);
                        }
                    }
                    "SUM" | "COUNT" | "AVG" | "MIN" | "MAX" => {
                        // Aggregate window: compute over entire partition
                        let mut sum = 0.0f64;
                        let mut count = 0i64;
                        let mut min_val: Option<Datum> = None;
                        let mut max_val: Option<Datum> = None;

                        // Check if this is COUNT(*) — arg is a NULL literal placeholder
                        let is_count_star = name_upper == "COUNT"
                            && (args.is_empty()
                                || matches!(
                                    args.first().map(|a| a.as_ref()),
                                    Some(ExecExpr::Literal(Datum::Null))
                                ));

                        for &row_idx in partition {
                            if is_count_star {
                                count += 1;
                            } else if !args.is_empty() {
                                let val = eval_row(&args[0], row_idx).unwrap_or(Datum::Null);
                                if !val.is_null() {
                                    count += 1;
                                    if let Some(f) = val.as_float() {
                                        sum += f;
                                    } else if let Some(i) = val.as_int() {
                                        sum += i as f64;
                                    }
                                    if min_val.as_ref().is_none_or(|m| {
                                        val.cmp_collated(m, wf.arg_collation).is_lt()
                                    }) {
                                        min_val = Some(val.clone());
                                    }
                                    if max_val.as_ref().is_none_or(|m| {
                                        val.cmp_collated(m, wf.arg_collation).is_gt()
                                    }) {
                                        max_val = Some(val.clone());
                                    }
                                }
                            }
                        }

                        let result = match name_upper.as_str() {
                            "SUM" => {
                                if count == 0 {
                                    Datum::Null
                                } else if sum == (sum as i64) as f64 {
                                    Datum::Int(sum as i64)
                                } else {
                                    Datum::Float(sum)
                                }
                            }
                            "COUNT" => Datum::Int(count),
                            "AVG" => {
                                if count == 0 {
                                    Datum::Null
                                } else {
                                    Datum::Float(sum / count as f64)
                                }
                            }
                            "MIN" => min_val.unwrap_or(Datum::Null),
                            "MAX" => max_val.unwrap_or(Datum::Null),
                            _ => Datum::Null,
                        };

                        for &row_idx in partition {
                            result_rows[row_idx][col_offset] = result.clone();
                        }
                    }
                    "LEAD" | "LAG" => {
                        let offset = if args.len() > 1 {
                            eval_row(&args[1], partition[0])
                                .ok()
                                .and_then(|d| d.as_int())
                                .unwrap_or(1) as isize
                        } else {
                            1
                        };
                        let default_val = if args.len() > 2 {
                            eval_row(&args[2], partition[0]).unwrap_or(Datum::Null)
                        } else {
                            Datum::Null
                        };

                        for (pos, &row_idx) in partition.iter().enumerate() {
                            let target_pos = if name_upper == "LEAD" {
                                pos as isize + offset
                            } else {
                                pos as isize - offset
                            };
                            let val = if target_pos >= 0
                                && (target_pos as usize) < partition.len()
                                && !args.is_empty()
                            {
                                let target_row_idx = partition[target_pos as usize];
                                eval_row(&args[0], target_row_idx).unwrap_or(default_val.clone())
                            } else {
                                default_val.clone()
                            };
                            result_rows[row_idx][col_offset] = val;
                        }
                    }
                    "FIRST_VALUE" => {
                        if !partition.is_empty() && !args.is_empty() {
                            let first_row = partition[0];
                            let val = eval_row(&args[0], first_row).unwrap_or(Datum::Null);
                            for &row_idx in partition {
                                result_rows[row_idx][col_offset] = val.clone();
                            }
                        }
                    }
                    "LAST_VALUE" if !partition.is_empty() && !args.is_empty() => {
                        let last_row = *partition.last().unwrap();
                        let val = eval_row(&args[0], last_row).unwrap_or(Datum::Null);
                        for &row_idx in partition {
                            result_rows[row_idx][col_offset] = val.clone();
                        }
                    }
                    _ => {
                        // Unknown window function — leave as NULL
                    }
                }
            }
        }

        // Build output rows
        self.output = result_rows.into_iter().map(Row::new).collect();
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.output_idx < self.output.len() {
            let end = (self.output_idx + super::DEFAULT_BATCH_SIZE).min(self.output.len());
            out.extend(self.output[self.output_idx..end].iter().cloned());
            self.output_idx = end;
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.input.close().await
    }

    fn is_ignore_duplicates(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::planner::logical::{ResolvedColumn, ResolvedExpr};
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    struct MockExec {
        rows: Vec<Row>,
        pos: usize,
    }

    #[async_trait]
    impl Executor for MockExec {
        async fn open(&mut self) -> ExecutorResult<()> {
            self.pos = 0;
            Ok(())
        }
        async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
            if self.pos < self.rows.len() {
                out.push(self.rows[self.pos].clone());
                self.pos += 1;
            }
            Ok(())
        }
        async fn close(&mut self) -> ExecutorResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_window_partition_key_no_concat_collision() {
        // ("a", "bc") and ("ab", "c") previously concatenated to identical "abc"
        let rows = vec![
            Row::new(vec![Datum::String("a".into()), Datum::String("bc".into())]),
            Row::new(vec![Datum::String("ab".into()), Datum::String("c".into())]),
        ];
        let col0 = ResolvedExpr::Column(ResolvedColumn {
            table: "t".into(),
            name: "c0".into(),
            index: 0,
            data_type: DataType::Varchar(16),
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
        });
        let col1 = ResolvedExpr::Column(ResolvedColumn {
            table: "t".into(),
            name: "c1".into(),
            index: 1,
            data_type: DataType::Varchar(16),
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
        });
        let wf = (
            0usize,
            "ROW_NUMBER".to_string(),
            vec![],
            vec![col0, col1],
            vec![],
            DataType::BigInt,
        );
        let vars = Arc::new(RwLock::new(HashMap::new()));
        let mut win = Window::new(Box::new(MockExec { rows, pos: 0 }), vec![wf], vars);
        win.open().await.unwrap();
        let out = crate::executor::collect_rows(&mut win).await.unwrap();
        win.close().await.unwrap();
        assert_eq!(out.len(), 2);
        let r0 = &out[0];
        let r1 = &out[1];

        assert_eq!(*r0.get(2).unwrap(), Datum::Int(1));
        assert_eq!(
            *r1.get(2).unwrap(),
            Datum::Int(1),
            "different partition keys (a,bc) vs (ab,c) must not collide"
        );
    }
}
