//! MySQL 8.0 `JSON_TABLE` table-valued function executor (`WL#8867`).
//!
//! Supports standalone `FROM JSON_TABLE(...) AS jt` via [`JsonTableExecutor`]
//! as well as correlated / lateral joins (`FROM t1 [LEFT|INNER|CROSS] JOIN
//! JSON_TABLE(t1.j, ...) AS jt`) via [`JsonTableJoinExecutor`].

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::planner::logical::{
    JoinType, JsonTableColErrorHandling, ResolvedJsonTable, ResolvedJsonTableColumn,
};
use crate::server::session::UserVariables;

use super::datum::Datum;
use super::error::{ExecutorError, ExecutorResult};
use super::exec_expr::{evaluate, EvalCtx, ExecExpr};
use super::json::{
    convert_json_to_return_type, json_extract_all, parse_json_arg_strict, parse_json_path,
    parse_json_str_strict,
};
use super::row::Row;
use super::{Executor, DEFAULT_BATCH_SIZE};

/// Compute the flattened output column count of a `JSON_TABLE` column item.
fn column_width(col: &ResolvedJsonTableColumn) -> usize {
    match col {
        ResolvedJsonTableColumn::ForOrdinality { .. } | ResolvedJsonTableColumn::Named { .. } => 1,
        ResolvedJsonTableColumn::Nested { columns, .. } => columns.iter().map(column_width).sum(),
    }
}

/// Evaluate a single non-nested `JSON_TABLE` column against `node`.
fn eval_leaf_column(
    node: &Value,
    ordinality: u64,
    col: &ResolvedJsonTableColumn,
) -> ExecutorResult<Datum> {
    match col {
        ResolvedJsonTableColumn::ForOrdinality { .. } => Ok(Datum::UnsignedInt(ordinality)),
        ResolvedJsonTableColumn::Named {
            name,
            return_type,
            path,
            exists,
            on_empty,
            on_error,
            ..
        } => {
            let parsed_path = parse_json_path(path).ok_or_else(|| {
                ExecutorError::mysql(
                    3143,
                    "42000",
                    "Invalid JSON path expression. The error is around character position 1.",
                )
            })?;
            let matches = json_extract_all(node, &parsed_path);
            if *exists {
                return Ok(Datum::Int(if matches.is_empty() { 0 } else { 1 }));
            }
            let apply_default = |def_str: &str| -> ExecutorResult<Datum> {
                let def_val = parse_json_str_strict(def_str, 1, "json_table").map_err(|_| {
                    ExecutorError::mysql(
                        1067,
                        "42000",
                        format!("Invalid default value for '{name}'"),
                    )
                })?;
                convert_json_to_return_type(&def_val, return_type, false).map_err(|_| {
                    ExecutorError::mysql(
                        1067,
                        "42000",
                        format!("Invalid default value for '{name}'"),
                    )
                })
            };
            match matches.len() {
                0 => match on_empty {
                    JsonTableColErrorHandling::Null => Ok(Datum::Null),
                    JsonTableColErrorHandling::Default(s) => apply_default(s),
                    JsonTableColErrorHandling::Error => Err(ExecutorError::mysql(
                        3665,
                        "22035",
                        format!("Missing value for JSON_TABLE column '{name}'"),
                    )),
                },
                1 => match convert_json_to_return_type(matches[0], return_type, false) {
                    Ok(d) => Ok(d),
                    Err(_) => match on_error {
                        JsonTableColErrorHandling::Null => Ok(Datum::Null),
                        JsonTableColErrorHandling::Default(s) => apply_default(s),
                        JsonTableColErrorHandling::Error => Err(ExecutorError::mysql(
                            3666,
                            "2203F",
                            format!(
                                "Can't store an array or an object in the scalar JSON_TABLE column '{name}'"
                            ),
                        )),
                    },
                },
                _ => match on_error {
                    JsonTableColErrorHandling::Null => Ok(Datum::Null),
                    JsonTableColErrorHandling::Default(s) => apply_default(s),
                    JsonTableColErrorHandling::Error => Err(ExecutorError::mysql(
                        3666,
                        "2203F",
                        format!(
                            "Can't store an array or an object in the scalar JSON_TABLE column '{name}'"
                        ),
                    )),
                },
            }
        }
        ResolvedJsonTableColumn::Nested { .. } => unreachable!("nested handled at level"),
    }
}

/// Recursively expand one matched JSON node at a `JSON_TABLE` level into flat
/// rows, following MySQL 8.0 sibling `NESTED PATH` outer-UNION semantics.
fn expand_level(
    node: &Value,
    ordinality: u64,
    cols: &[ResolvedJsonTableColumn],
    out: &mut Vec<Vec<Datum>>,
) -> ExecutorResult<()> {
    let mut widths = Vec::with_capacity(cols.len());
    let mut has_nested = false;
    let mut leaf_vals: Vec<Option<Datum>> = Vec::with_capacity(cols.len());

    for col in cols {
        let w = column_width(col);
        widths.push(w);
        if matches!(col, ResolvedJsonTableColumn::Nested { .. }) {
            has_nested = true;
            leaf_vals.push(None);
        } else {
            leaf_vals.push(Some(eval_leaf_column(node, ordinality, col)?));
        }
    }

    if !has_nested {
        let row: Vec<Datum> = leaf_vals.into_iter().map(Option::unwrap).collect();
        out.push(row);
        return Ok(());
    }

    let total_width: usize = widths.iter().sum();
    let mut any_nested_row = false;

    for (ni, col) in cols.iter().enumerate() {
        let ResolvedJsonTableColumn::Nested {
            path,
            columns: child_cols,
        } = col
        else {
            continue;
        };
        let parsed_path = parse_json_path(path).ok_or_else(|| {
            ExecutorError::mysql(
                3143,
                "42000",
                "Invalid JSON path expression. The error is around character position 1.",
            )
        })?;
        let sub_matches = json_extract_all(node, &parsed_path);
        for (sub_idx, sub_node) in sub_matches.iter().enumerate() {
            let mut sub_rows = Vec::new();
            expand_level(sub_node, (sub_idx + 1) as u64, child_cols, &mut sub_rows)?;
            for sub_row in sub_rows {
                let mut full = Vec::with_capacity(total_width);
                for (ci, w) in widths.iter().enumerate() {
                    if ci == ni {
                        full.extend(sub_row.iter().cloned());
                    } else if let Some(ref d) = leaf_vals[ci] {
                        full.push(d.clone());
                    } else {
                        for _ in 0..*w {
                            full.push(Datum::Null);
                        }
                    }
                }
                out.push(full);
                any_nested_row = true;
            }
        }
    }

    if !any_nested_row {
        let mut full = Vec::with_capacity(total_width);
        for (ci, w) in widths.iter().enumerate() {
            if let Some(ref d) = leaf_vals[ci] {
                full.push(d.clone());
            } else {
                for _ in 0..*w {
                    full.push(Datum::Null);
                }
            }
        }
        out.push(full);
    }

    Ok(())
}

/// Evaluate `json_expr` in `ctx` and materialize all rows for `table`.
pub fn materialize_json_table_rows(
    table: &ResolvedJsonTable,
    json_expr: &ExecExpr,
    ctx: &EvalCtx<'_>,
) -> ExecutorResult<Vec<Row>> {
    let val = evaluate(json_expr, ctx)?;
    if val.is_null() {
        return Ok(Vec::new());
    }
    let Some(doc) = parse_json_arg_strict(&val, 1, "json_table")? else {
        return Ok(Vec::new());
    };
    let root_path = parse_json_path(&table.root_path).ok_or_else(|| {
        ExecutorError::mysql(
            3143,
            "42000",
            "Invalid JSON path expression. The error is around character position 1.",
        )
    })?;
    let matches = json_extract_all(&doc, &root_path);
    let mut flat_rows = Vec::with_capacity(matches.len());
    for (idx, node) in matches.iter().enumerate() {
        expand_level(node, (idx + 1) as u64, &table.columns, &mut flat_rows)?;
    }
    Ok(flat_rows.into_iter().map(Row::new).collect())
}

/// Standalone `JSON_TABLE` executor (no outer table correlation).
pub struct JsonTableExecutor {
    table: ResolvedJsonTable,
    json_expr: Arc<ExecExpr>,
    params: Arc<[Datum]>,
    user_variables: UserVariables,
    rows: Vec<Row>,
    cursor: usize,
}

impl JsonTableExecutor {
    pub fn new(
        table: ResolvedJsonTable,
        json_expr: Arc<ExecExpr>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        Self {
            table,
            json_expr,
            params,
            user_variables,
            rows: Vec::new(),
            cursor: 0,
        }
    }
}

#[async_trait]
impl Executor for JsonTableExecutor {
    async fn open(&mut self) -> ExecutorResult<()> {
        let empty = Row::empty();
        let ctx = EvalCtx::new(&empty, &self.params, &self.user_variables);
        self.rows = materialize_json_table_rows(&self.table, &self.json_expr, &ctx)?;
        self.cursor = 0;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.cursor >= self.rows.len() {
            return Ok(());
        }
        let end = (self.cursor + DEFAULT_BATCH_SIZE).min(self.rows.len());
        out.extend(self.rows[self.cursor..end].iter().cloned());
        self.cursor = end;
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        self.cursor = 0;
        Ok(())
    }
}

/// Lateral / correlated join between a left input executor and a `JSON_TABLE`
/// whose `json_expr` may reference columns from each left row.
pub struct JsonTableJoinExecutor {
    left: Box<dyn Executor>,
    table: ResolvedJsonTable,
    json_expr: Arc<ExecExpr>,
    right_width: usize,
    join_type: JoinType,
    condition: Option<Arc<ExecExpr>>,
    params: Arc<[Datum]>,
    user_variables: UserVariables,
    buffered: Vec<Row>,
    cursor: usize,
}

impl JsonTableJoinExecutor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: Box<dyn Executor>,
        table: ResolvedJsonTable,
        json_expr: Arc<ExecExpr>,
        right_width: usize,
        join_type: JoinType,
        condition: Option<Arc<ExecExpr>>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        Self {
            left,
            table,
            json_expr,
            right_width,
            join_type,
            condition,
            params,
            user_variables,
            buffered: Vec::new(),
            cursor: 0,
        }
    }
}

#[async_trait]
impl Executor for JsonTableJoinExecutor {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.left.open().await?;
        self.buffered.clear();
        self.cursor = 0;

        let mut left_batch = Vec::with_capacity(DEFAULT_BATCH_SIZE);
        loop {
            left_batch.clear();
            self.left.next_batch(&mut left_batch).await?;
            if left_batch.is_empty() {
                break;
            }
            for left_row in &left_batch {
                let left_ctx = EvalCtx::new(left_row, &self.params, &self.user_variables);
                let jt_rows = materialize_json_table_rows(&self.table, &self.json_expr, &left_ctx)?;
                let mut matched = false;
                for right_row in jt_rows {
                    let mut combined = Vec::with_capacity(left_row.len() + right_row.len());
                    combined.extend(left_row.iter().cloned());
                    combined.extend(right_row.iter().cloned());
                    let joined = Row::new(combined);
                    let keep = if let Some(ref cond) = self.condition {
                        let jctx = EvalCtx::new(&joined, &self.params, &self.user_variables);
                        evaluate(cond, &jctx)?.as_bool().unwrap_or(false)
                    } else {
                        true
                    };
                    if keep {
                        self.buffered.push(joined);
                        matched = true;
                    }
                }
                if !matched && matches!(self.join_type, JoinType::Left) {
                    let mut combined = Vec::with_capacity(left_row.len() + self.right_width);
                    combined.extend(left_row.iter().cloned());
                    for _ in 0..self.right_width {
                        combined.push(Datum::Null);
                    }
                    self.buffered.push(Row::new(combined));
                }
            }
        }
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.cursor >= self.buffered.len() {
            return Ok(());
        }
        let end = (self.cursor + DEFAULT_BATCH_SIZE).min(self.buffered.len());
        out.extend(self.buffered[self.cursor..end].iter().cloned());
        self.cursor = end;
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.buffered.clear();
        self.cursor = 0;
        self.left.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::collation::CollationId;
    use crate::executor::json::JsonReturnType;
    use crate::planner::logical::{Literal, ResolvedExpr};

    #[test]
    fn test_json_table_ordinality_exists_defaults_and_nested() {
        let doc_str = r#"[
            {"a": "3", "n": [{"l": 1}, {"l": 11}]},
            {"b": 1, "n": []},
            {"a": [1, 2]}
        ]"#;
        let table = ResolvedJsonTable {
            alias: "tt".to_string(),
            json_expr: ResolvedExpr::Literal(Literal::String(doc_str.to_string())),
            root_path: "$[*]".to_string(),
            columns: vec![
                ResolvedJsonTableColumn::ForOrdinality {
                    name: "id".to_string(),
                },
                ResolvedJsonTableColumn::Named {
                    name: "a".to_string(),
                    data_type: DataType::Varchar(100),
                    return_type: JsonReturnType::Char(Some(100)),
                    path: "$.a".to_string(),
                    exists: false,
                    on_empty: JsonTableColErrorHandling::Default("33".to_string()),
                    on_error: JsonTableColErrorHandling::Default("66".to_string()),
                },
                ResolvedJsonTableColumn::Named {
                    name: "has_b".to_string(),
                    data_type: DataType::Int,
                    return_type: JsonReturnType::Signed,
                    path: "$.b".to_string(),
                    exists: true,
                    on_empty: JsonTableColErrorHandling::Null,
                    on_error: JsonTableColErrorHandling::Null,
                },
                ResolvedJsonTableColumn::Nested {
                    path: "$.n[*]".to_string(),
                    columns: vec![ResolvedJsonTableColumn::Named {
                        name: "l".to_string(),
                        data_type: DataType::Int,
                        return_type: JsonReturnType::Signed,
                        path: "$.l".to_string(),
                        exists: false,
                        on_empty: JsonTableColErrorHandling::Null,
                        on_error: JsonTableColErrorHandling::Null,
                    }],
                },
            ],
            output_columns: vec![
                (
                    "id".to_string(),
                    DataType::BigIntUnsigned,
                    false,
                    CollationId::Binary,
                ),
                (
                    "a".to_string(),
                    DataType::Varchar(100),
                    true,
                    CollationId::DEFAULT,
                ),
                (
                    "has_b".to_string(),
                    DataType::Int,
                    true,
                    CollationId::Binary,
                ),
                ("l".to_string(), DataType::Int, true, CollationId::Binary),
            ],
        };
        let compiled = ExecExpr::compile(&table.json_expr);
        let vars = UserVariables::default();
        let empty = Row::empty();
        let ctx = EvalCtx::new(&empty, &[], &vars);
        let rows = materialize_json_table_rows(&table, &compiled, &ctx).unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0].get(0).unwrap(), &Datum::UnsignedInt(1));
        assert_eq!(rows[0].get(1).unwrap(), &Datum::String("3".to_string()));
        assert_eq!(rows[0].get(2).unwrap(), &Datum::Int(0));
        assert_eq!(rows[0].get(3).unwrap(), &Datum::Int(1));
        assert_eq!(rows[1].get(3).unwrap(), &Datum::Int(11));
        // Row 2: missing $.a -> DEFAULT '33', has_b = 1, empty nested -> NULL
        assert_eq!(rows[2].get(0).unwrap(), &Datum::UnsignedInt(2));
        assert_eq!(rows[2].get(1).unwrap(), &Datum::String("33".to_string()));
        assert_eq!(rows[2].get(2).unwrap(), &Datum::Int(1));
        assert_eq!(rows[2].get(3).unwrap(), &Datum::Null);
        // Row 3: array $.a into scalar -> DEFAULT '66' ON ERROR
        assert_eq!(rows[3].get(0).unwrap(), &Datum::UnsignedInt(3));
        assert_eq!(rows[3].get(1).unwrap(), &Datum::String("66".to_string()));
    }
}
