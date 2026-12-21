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
use super::exec_expr::{eval, EvalCtx, ExecExpr};
use super::json::{
    convert_json_to_return_type, json_extract_all, parse_json_arg_strict, parse_json_path,
    parse_json_str_strict, JsonReturnType,
};
use super::row::Row;
use super::{Executor, DEFAULT_BATCH_SIZE};
use crate::catalog::DataType;

/// Compute the flattened output column count of a `JSON_TABLE` column item.
fn column_width(col: &ResolvedJsonTableColumn) -> usize {
    match col {
        ResolvedJsonTableColumn::ForOrdinality { .. } | ResolvedJsonTableColumn::Named { .. } => 1,
        ResolvedJsonTableColumn::Nested { columns, .. } => columns.iter().map(column_width).sum(),
    }
}

/// Enforce narrow integer bounds (`TINYINT`, `SMALLINT`, `INT`) after
/// `convert_json_to_return_type` converts to 64-bit `Signed` / `Unsigned`.
pub(crate) fn check_column_data_type_bounds(
    datum: Datum,
    data_type: &DataType,
    return_type: &JsonReturnType,
) -> Result<Datum, String> {
    match (data_type, return_type, &datum) {
        (DataType::TinyInt, JsonReturnType::Signed, Datum::Int(v)) if !(-128..=127).contains(v) => {
            Err(format!("Out of range value '{v}' for TINYINT"))
        }
        (DataType::TinyInt, JsonReturnType::Unsigned, Datum::UnsignedInt(v)) if *v > 255 => {
            Err(format!("Out of range value '{v}' for TINYINT UNSIGNED"))
        }
        (DataType::SmallInt, JsonReturnType::Signed, Datum::Int(v))
            if !(-32768..=32767).contains(v) =>
        {
            Err(format!("Out of range value '{v}' for SMALLINT"))
        }
        (DataType::SmallInt, JsonReturnType::Unsigned, Datum::UnsignedInt(v)) if *v > 65535 => {
            Err(format!("Out of range value '{v}' for SMALLINT UNSIGNED"))
        }
        (DataType::Int, JsonReturnType::Signed, Datum::Int(v))
            if !(i64::from(i32::MIN)..=i64::from(i32::MAX)).contains(v) =>
        {
            Err(format!("Out of range value '{v}' for INT"))
        }
        (DataType::Int, JsonReturnType::Unsigned, Datum::UnsignedInt(v))
            if *v > u64::from(u32::MAX) =>
        {
            Err(format!("Out of range value '{v}' for INT UNSIGNED"))
        }
        _ => Ok(datum),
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
            data_type,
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
                let d = convert_json_to_return_type(&def_val, return_type, false)
                    .and_then(|d| check_column_data_type_bounds(d, data_type, return_type))
                    .map_err(|_| {
                        ExecutorError::mysql(
                            1067,
                            "42000",
                            format!("Invalid default value for '{name}'"),
                        )
                    })?;
                Ok(d)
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
                1 => match convert_json_to_return_type(matches[0], return_type, false)
                    .and_then(|d| check_column_data_type_bounds(d, data_type, return_type))
                {
                    Ok(d) => Ok(d),
                    Err(msg) => match on_error {
                        JsonTableColErrorHandling::Null => Ok(Datum::Null),
                        JsonTableColErrorHandling::Default(s) => apply_default(s),
                        JsonTableColErrorHandling::Error => {
                            if matches[0].is_array() || matches[0].is_object() {
                                Err(ExecutorError::mysql(
                                    3666,
                                    "2203F",
                                    format!(
                                        "Can't store an array or an object in the scalar JSON_TABLE column '{name}'"
                                    ),
                                ))
                            } else {
                                Err(ExecutorError::mysql(
                                    1366,
                                    "HY000",
                                    format!(
                                        "Incorrect value for JSON_TABLE column '{name}': {msg}"
                                    ),
                                ))
                            }
                        }
                    },
                },
                _ => {
                    if matches!(return_type, JsonReturnType::Json) {
                        Ok(Datum::Json(Value::Array(
                            matches.into_iter().cloned().collect(),
                        )))
                    } else {
                        match on_error {
                            JsonTableColErrorHandling::Null => Ok(Datum::Null),
                            JsonTableColErrorHandling::Default(s) => apply_default(s),
                            JsonTableColErrorHandling::Error => Err(ExecutorError::mysql(
                                3666,
                                "2203F",
                                format!(
                                    "Can't store an array or an object in the scalar JSON_TABLE column '{name}'"
                                ),
                            )),
                        }
                    }
                }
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

/// Evaluate `json_expr` in `ctx` (supporting subqueries/stored functions via
/// `eval!`) and materialize all rows for `table`.
pub async fn materialize_json_table_rows(
    table: &ResolvedJsonTable,
    json_expr: &ExecExpr,
    ctx: &EvalCtx<'_>,
) -> ExecutorResult<Vec<Row>> {
    let val = eval!(json_expr, ctx)?;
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
        self.rows = materialize_json_table_rows(&self.table, &self.json_expr, &ctx).await?;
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
///
/// Streams left rows lazily in `next_batch()` so `LIMIT` can terminate early
/// without materializing the entire left table.
pub struct JsonTableJoinExecutor {
    left: Box<dyn Executor>,
    table: ResolvedJsonTable,
    json_expr: Arc<ExecExpr>,
    right_width: usize,
    join_type: JoinType,
    condition: Option<Arc<ExecExpr>>,
    params: Arc<[Datum]>,
    user_variables: UserVariables,
    left_batch: Vec<Row>,
    left_idx: usize,
    left_exhausted: bool,
    pending_out: Vec<Row>,
    pending_idx: usize,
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
            left_batch: Vec::new(),
            left_idx: 0,
            left_exhausted: false,
            pending_out: Vec::new(),
            pending_idx: 0,
        }
    }
}

#[async_trait]
impl Executor for JsonTableJoinExecutor {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.left.open().await?;
        self.left_batch.clear();
        self.left_idx = 0;
        self.left_exhausted = false;
        self.pending_out.clear();
        self.pending_idx = 0;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        while out.len() < DEFAULT_BATCH_SIZE {
            // Drain any leftover rows expanded from the previous left row.
            if self.pending_idx < self.pending_out.len() {
                let take =
                    (DEFAULT_BATCH_SIZE - out.len()).min(self.pending_out.len() - self.pending_idx);
                out.extend(
                    self.pending_out[self.pending_idx..self.pending_idx + take]
                        .iter()
                        .cloned(),
                );
                self.pending_idx += take;
                if self.pending_idx >= self.pending_out.len() {
                    self.pending_out.clear();
                    self.pending_idx = 0;
                }
                continue;
            }

            // Refill left batch when exhausted.
            if self.left_idx >= self.left_batch.len() {
                if self.left_exhausted {
                    break;
                }
                self.left_batch.clear();
                self.left_idx = 0;
                self.left.next_batch(&mut self.left_batch).await?;
                if self.left_batch.is_empty() {
                    self.left_exhausted = true;
                    break;
                }
            }

            let left_row = &self.left_batch[self.left_idx];
            self.left_idx += 1;

            let left_ctx = EvalCtx::new(left_row, &self.params, &self.user_variables);
            let jt_rows =
                materialize_json_table_rows(&self.table, &self.json_expr, &left_ctx).await?;
            let mut matched = false;
            for right_row in jt_rows {
                let mut combined = Vec::with_capacity(left_row.len() + right_row.len());
                combined.extend(left_row.iter().cloned());
                combined.extend(right_row.iter().cloned());
                let joined = Row::new(combined);
                let keep = if let Some(ref cond) = self.condition {
                    let jctx = EvalCtx::new(&joined, &self.params, &self.user_variables);
                    eval!(cond, &jctx)?.as_bool().unwrap_or(false)
                } else {
                    true
                };
                if keep {
                    self.pending_out.push(joined);
                    matched = true;
                }
            }
            if !matched && matches!(self.join_type, JoinType::Left) {
                let mut combined = Vec::with_capacity(left_row.len() + self.right_width);
                combined.extend(left_row.iter().cloned());
                for _ in 0..self.right_width {
                    combined.push(Datum::Null);
                }
                self.pending_out.push(Row::new(combined));
            }
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.left_batch.clear();
        self.left_idx = 0;
        self.left_exhausted = false;
        self.pending_out.clear();
        self.pending_idx = 0;
        self.left.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::logical::{BinaryOp, Literal, ResolvedColumn, ResolvedExpr};

    struct VecExecutor {
        rows: Vec<Row>,
        idx: usize,
    }

    #[async_trait]
    impl Executor for VecExecutor {
        async fn open(&mut self) -> ExecutorResult<()> {
            self.idx = 0;
            Ok(())
        }
        async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
            if self.idx < self.rows.len() {
                out.push(self.rows[self.idx].clone());
                self.idx += 1;
            }
            Ok(())
        }
        async fn close(&mut self) -> ExecutorResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_json_table_ordinality_exists_defaults_and_nested() {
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
                    type_meta: Default::default(),
                    return_type: JsonReturnType::Char(Some(100)),
                    path: "$.a".to_string(),
                    exists: false,
                    on_empty: JsonTableColErrorHandling::Default("33".to_string()),
                    on_error: JsonTableColErrorHandling::Default("66".to_string()),
                },
                ResolvedJsonTableColumn::Named {
                    name: "has_b".to_string(),
                    data_type: DataType::Int,
                    type_meta: Default::default(),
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
                        type_meta: Default::default(),
                        return_type: JsonReturnType::Signed,
                        path: "$.l".to_string(),
                        exists: false,
                        on_empty: JsonTableColErrorHandling::Null,
                        on_error: JsonTableColErrorHandling::Null,
                    }],
                },
            ],
        };
        let compiled = ExecExpr::compile(&table.json_expr);
        let vars = UserVariables::default();
        let empty = Row::empty();
        let ctx = EvalCtx::new(&empty, &[], &vars);
        let rows = materialize_json_table_rows(&table, &compiled, &ctx)
            .await
            .unwrap();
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

    #[tokio::test]
    async fn test_json_table_sibling_nested_multi_json_and_narrow_int_error() {
        let doc_str = r#"{"a": [1, 2], "b": [10], "big": 9999999999}"#;
        let table = ResolvedJsonTable {
            alias: "tt".to_string(),
            json_expr: ResolvedExpr::Literal(Literal::String(doc_str.to_string())),
            root_path: "$".to_string(),
            columns: vec![
                ResolvedJsonTableColumn::Named {
                    name: "all_a".to_string(),
                    data_type: DataType::Json,
                    type_meta: Default::default(),
                    return_type: JsonReturnType::Json,
                    path: "$.a[*]".to_string(),
                    exists: false,
                    on_empty: JsonTableColErrorHandling::Null,
                    on_error: JsonTableColErrorHandling::Error,
                },
                ResolvedJsonTableColumn::Named {
                    name: "big_int".to_string(),
                    data_type: DataType::Int,
                    type_meta: Default::default(),
                    return_type: JsonReturnType::Signed,
                    path: "$.big".to_string(),
                    exists: false,
                    on_empty: JsonTableColErrorHandling::Null,
                    on_error: JsonTableColErrorHandling::Default("-1".to_string()),
                },
                ResolvedJsonTableColumn::Nested {
                    path: "$.a[*]".to_string(),
                    columns: vec![ResolvedJsonTableColumn::Named {
                        name: "x".to_string(),
                        data_type: DataType::Int,
                        type_meta: Default::default(),
                        return_type: JsonReturnType::Signed,
                        path: "$".to_string(),
                        exists: false,
                        on_empty: JsonTableColErrorHandling::Null,
                        on_error: JsonTableColErrorHandling::Null,
                    }],
                },
                ResolvedJsonTableColumn::Nested {
                    path: "$.b[*]".to_string(),
                    columns: vec![ResolvedJsonTableColumn::Named {
                        name: "y".to_string(),
                        data_type: DataType::Int,
                        type_meta: Default::default(),
                        return_type: JsonReturnType::Signed,
                        path: "$".to_string(),
                        exists: false,
                        on_empty: JsonTableColErrorHandling::Null,
                        on_error: JsonTableColErrorHandling::Null,
                    }],
                },
            ],
        };
        let compiled = ExecExpr::compile(&table.json_expr);
        let vars = UserVariables::default();
        let empty = Row::empty();
        let ctx = EvalCtx::new(&empty, &[], &vars);
        let rows = materialize_json_table_rows(&table, &compiled, &ctx)
            .await
            .unwrap();
        // Sibling NESTED PATH produces outer-UNION: 2 rows for $.a[*] + 1 row for $.b[*].
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0].get(0).unwrap(),
            &Datum::Json(serde_json::json!([1, 2]))
        );
        // 9999999999 overflows 32-bit INT -> triggers DEFAULT '-1' ON ERROR.
        assert_eq!(rows[0].get(1).unwrap(), &Datum::Int(-1));
        assert_eq!(rows[0].get(2).unwrap(), &Datum::Int(1));
        assert_eq!(rows[0].get(3).unwrap(), &Datum::Null);
        assert_eq!(rows[1].get(2).unwrap(), &Datum::Int(2));
        assert_eq!(rows[1].get(3).unwrap(), &Datum::Null);
        assert_eq!(rows[2].get(2).unwrap(), &Datum::Null);
        assert_eq!(rows[2].get(3).unwrap(), &Datum::Int(10));
    }

    #[tokio::test]
    async fn test_json_table_join_left_and_inner_with_filter_and_reopen() {
        let left_rows = vec![
            Row::new(vec![
                Datum::Int(1),
                Datum::String(r#"[{"v": 10}, {"v": 20}]"#.to_string()),
            ]),
            Row::new(vec![Datum::Int(2), Datum::Null]),
            Row::new(vec![Datum::Int(3), Datum::String(r#"[]"#.to_string())]),
        ];
        let json_col = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "j".to_string(),
            index: 1,
            data_type: DataType::Json,
            nullable: true,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::Binary,
            enum_set: None,
            type_meta: Default::default(),
        });
        let table = ResolvedJsonTable {
            alias: "jt".to_string(),
            json_expr: json_col.clone(),
            root_path: "$[*]".to_string(),
            columns: vec![ResolvedJsonTableColumn::Named {
                name: "v".to_string(),
                data_type: DataType::Int,
                type_meta: Default::default(),
                return_type: JsonReturnType::Signed,
                path: "$.v".to_string(),
                exists: false,
                on_empty: JsonTableColErrorHandling::Null,
                on_error: JsonTableColErrorHandling::Null,
            }],
        };
        let cond = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "jt".to_string(),
                name: "v".to_string(),
                index: 2,
                data_type: DataType::Int,
                nullable: true,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::Binary,
                enum_set: None,
                type_meta: Default::default(),
            })),
            op: BinaryOp::Gt,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(15))),
            result_type: DataType::Boolean,
        };
        let mut exec = JsonTableJoinExecutor::new(
            Box::new(VecExecutor {
                rows: left_rows,
                idx: 0,
            }),
            table,
            ExecExpr::compile_arc(&json_col),
            1,
            JoinType::Left,
            Some(ExecExpr::compile_arc(&cond)),
            Arc::from([]),
            UserVariables::default(),
        );
        // Run twice to verify reopen cleanliness.
        for _ in 0..2 {
            exec.open().await.unwrap();
            let mut out = Vec::new();
            loop {
                let before = out.len();
                exec.next_batch(&mut out).await.unwrap();
                if out.len() == before {
                    break;
                }
            }
            exec.close().await.unwrap();
            assert_eq!(out.len(), 3);
            assert_eq!(out[0].get(0).unwrap(), &Datum::Int(1));
            assert_eq!(out[0].get(2).unwrap(), &Datum::Int(20));
            assert_eq!(out[1].get(0).unwrap(), &Datum::Int(2));
            assert_eq!(out[1].get(2).unwrap(), &Datum::Null);
            assert_eq!(out[2].get(0).unwrap(), &Datum::Int(3));
            assert_eq!(out[2].get(2).unwrap(), &Datum::Null);
        }
    }
}
