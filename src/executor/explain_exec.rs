//! EXPLAIN executor — produces MySQL-compatible traditional 12-column EXPLAIN output
//!
//! Walks the physical plan tree with access to the live Catalog (and session
//! temp tables) to compute real `id`, `select_type`, `table`, `partitions`,
//! `type`, `possible_keys`, `key`, `key_len`, `ref`, `rows`, `filtered`, and
//! `Extra` columns.

use std::fmt::Write as _;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use crate::catalog::{Catalog, DataType, IndexDef, SchemaView, TableDef, TableName};
use crate::executor::datum::Datum;
use crate::planner::cost::CostEstimator;
use crate::planner::key_span::{
    extract_access_path, AccessExtraction, KeyColumnSpec, KeySchema, RangeSource,
};
use crate::planner::logical::{ExplainFormat, ResolvedExpr};
use crate::planner::physical::PhysicalPlan;
use crate::server::temp_store::SessionStorage;

use super::error::ExecutorResult;
use super::row::Row;
use super::Executor;

pub struct ExplainExecutor {
    inner: PhysicalPlan,
    format: ExplainFormat,
    catalog: Arc<RwLock<Catalog>>,
    temp: Option<Arc<SessionStorage>>,
    rows: Vec<Row>,
    cursor: usize,
    diagnostics: Vec<crate::sql::DiagnosticCondition>,
}

impl ExplainExecutor {
    pub fn new(
        inner: PhysicalPlan,
        format: ExplainFormat,
        catalog: Arc<RwLock<Catalog>>,
        temp: Option<Arc<SessionStorage>>,
    ) -> Self {
        Self {
            inner,
            format,
            catalog,
            temp,
            rows: Vec::new(),
            cursor: 0,
            diagnostics: Vec::new(),
        }
    }
}

#[async_trait]
impl Executor for ExplainExecutor {
    async fn open(&mut self) -> ExecutorResult<()> {
        let temp_map = self.temp.as_ref().and_then(|t| t.table_defs_snapshot());
        let catalog_guard = self.catalog.read();
        let view = SchemaView::with_temp(&catalog_guard, temp_map.as_ref());

        self.diagnostics.clear();
        match self.format {
            ExplainFormat::Traditional => {
                self.rows = walk_plan(&self.inner, view);
                if self.rows.is_empty() {
                    self.rows.push(make_explain_row([
                        "1",
                        "SIMPLE",
                        "NULL",
                        "NULL",
                        "NULL",
                        "NULL",
                        "NULL",
                        "NULL",
                        "NULL",
                        "NULL",
                        "NULL",
                        "No tables used",
                    ]));
                }
                if let Some(note) = format_explain_note_1003(&self.inner) {
                    self.diagnostics.push(crate::sql::DiagnosticCondition {
                        level: crate::sql::DiagnosticLevel::Note,
                        code: 1003,
                        sqlstate: "01000".to_string(),
                        message: note,
                    });
                }
            }
            ExplainFormat::Tree => {
                let mut tree = String::new();
                format_tree_node(&self.inner, view, 0, &mut tree);
                if tree.ends_with('\n') {
                    tree.pop();
                }
                self.rows = vec![Row::new(vec![Datum::String(tree)])];
            }
            ExplainFormat::Json => {
                let json = format_explain_json(&self.inner, view);
                self.rows = vec![Row::new(vec![Datum::String(json)])];
            }
        }
        self.cursor = 0;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.cursor < self.rows.len() {
            let end = (self.cursor + super::DEFAULT_BATCH_SIZE).min(self.rows.len());
            out.extend(self.rows[self.cursor..end].iter().cloned());
            self.cursor = end;
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        Ok(())
    }

    fn take_diagnostics(&mut self) -> Vec<crate::sql::DiagnosticCondition> {
        std::mem::take(&mut self.diagnostics)
    }
}

/// Build an EXPLAIN row from 12 column values.
/// `"NULL"` is converted to `Datum::Null`; everything else to `Datum::String`.
fn make_explain_row(cols: [&str; 12]) -> Row {
    Row::new(
        cols.iter()
            .map(|s| {
                if *s == "NULL" {
                    Datum::Null
                } else {
                    Datum::String(s.to_string())
                }
            })
            .collect(),
    )
}

struct ExplainCtx<'a> {
    view: SchemaView<'a>,
    query_id: usize,
    select_type: &'static str,
}

/// Walk the physical plan tree and produce MySQL-format EXPLAIN rows.
fn walk_plan(plan: &PhysicalPlan, view: SchemaView<'_>) -> Vec<Row> {
    let mut rows = Vec::new();
    let mut extra_parts: Vec<String> = Vec::new();
    let mut ctx = ExplainCtx {
        view,
        query_id: 1,
        select_type: "SIMPLE",
    };
    collect_explain_rows(plan, &mut ctx, &mut rows, &mut extra_parts);
    rows
}

fn extra_str(extra: &[String]) -> String {
    if extra.is_empty() {
        "NULL".to_string()
    } else {
        extra.join("; ")
    }
}

/// Push an extra annotation only if it's not already present (dedup).
/// Returns `true` iff a new item was pushed (caller pops only when `true`).
fn push_extra(extra: &mut Vec<String>, value: &str) -> bool {
    if !extra.iter().any(|s| s == value) {
        extra.push(value.to_string());
        true
    } else {
        false
    }
}

/// MySQL-style byte width for a single index key part (`key_len`).
fn column_key_len(data_type: &DataType, nullable: bool, prefix_len: Option<u32>) -> usize {
    let base = match data_type {
        DataType::Boolean | DataType::TinyInt => 1,
        DataType::SmallInt => 2,
        DataType::Int | DataType::Float => 4,
        DataType::BigInt
        | DataType::BigIntUnsigned
        | DataType::Double
        | DataType::Timestamp
        | DataType::Bit(_) => 8,
        DataType::Decimal { precision, .. } => (*precision as usize).div_ceil(2) + 1,
        DataType::Varchar(len) => {
            let chars = prefix_len.unwrap_or(*len) as usize;
            chars * 4 + 2
        }
        DataType::Text | DataType::Blob | DataType::Json | DataType::Geometry => {
            let chars = prefix_len.unwrap_or(0) as usize;
            chars * 4 + 2
        }
    };
    base + usize::from(nullable)
}

/// Sum `key_len` bytes over the first `used_parts` columns of `idx` on `def`.
fn index_key_len(def: &TableDef, idx: &IndexDef, used_parts: usize) -> Option<usize> {
    if used_parts == 0 || idx.parts.is_empty() {
        return None;
    }
    let mut total = 0usize;
    for part in idx.parts.iter().take(used_parts) {
        let col = def.get_column_by_id(part.column_id)?;
        total += column_key_len(&col.data_type, col.nullable, part.prefix_len);
    }
    Some(total)
}

/// Sum `key_len` bytes directly from a `KeySchema` + `TableDef` (for `used_parts`).
fn schema_key_len(def: &TableDef, schema: &KeySchema, used_parts: usize) -> Option<usize> {
    if let Some(idx) = def.get_index_by_id(schema.index_id) {
        return index_key_len(def, idx, used_parts);
    }
    if used_parts == 0 {
        return None;
    }
    let mut total = 0usize;
    for part in schema.parts.iter().take(used_parts) {
        let nullable = def.columns.get(part.col_index).is_some_and(|c| c.nullable);
        total += column_key_len(&part.data_type, nullable, part.prefix.map(|n| n as u32));
    }
    Some(total)
}

/// Build a `KeySchema` for every public visible index on `def` to compute `possible_keys`.
fn public_visible_schemas(def: &TableDef) -> Vec<KeySchema> {
    let mut out = Vec::new();
    for idx in def
        .indexes
        .iter()
        .filter(|i| i.is_public() && i.visible && i.is_primary())
        .chain(
            def.indexes
                .iter()
                .filter(|i| i.is_public() && i.visible && !i.is_primary()),
        )
    {
        let mut parts = Vec::with_capacity(idx.parts.len());
        let mut valid = true;
        for part in &idx.parts {
            if let Some(col_idx) = def.get_column_index_by_id(part.column_id) {
                let col = &def.columns[col_idx];
                parts.push(
                    KeyColumnSpec::plain(col_idx, col.data_type.clone())
                        .with_nullable(col.nullable)
                        .with_descending(part.descending)
                        .with_prefix(part.prefix_len.map(|n| n as usize))
                        .with_collation(def.index_part_collation(part)),
                );
            } else {
                valid = false;
                break;
            }
        }
        if valid && !parts.is_empty() {
            out.push(KeySchema::for_index(
                idx.id,
                idx.name.clone(),
                parts,
                idx.unique,
            ));
        }
    }
    out
}

/// Compute comma-separated `possible_keys` for a table access given the chosen
/// `key_name` (if any) and any remaining/table filter.
fn compute_possible_keys(
    table: &TableName,
    chosen_key: Option<&str>,
    filter: Option<&ResolvedExpr>,
    view: SchemaView<'_>,
) -> String {
    let mut names: Vec<String> = Vec::new();
    if let Some(def) = view.get_table(table) {
        for schema in public_visible_schemas(def) {
            let is_chosen = chosen_key.is_some_and(|k| k == schema.index_name);
            let narrowed = filter.is_some_and(|f| extract_access_path(f, &schema).narrowed);
            if (is_chosen || narrowed) && !names.contains(&schema.index_name) {
                names.push(schema.index_name);
            }
        }
    } else if let Some(k) = chosen_key {
        names.push(k.to_string());
    }
    if names.is_empty() {
        "NULL".to_string()
    } else {
        names.join(",")
    }
}

/// Live table row count (or `1` when empty, matching MySQL `EXPLAIN` rows floor).
fn table_row_estimate(table: &TableName, view: SchemaView<'_>) -> u64 {
    let Some(def) = view.get_table(table) else {
        return CostEstimator::DEFAULT_TABLE_ROWS as u64;
    };
    if def.is_temporary {
        return 1;
    }
    view.catalog.table_stats(def.id).row_count.max(1)
}

/// Estimate `filtered` percentage (`"100.00"` when no residual filter; reduced
/// per top-level AND conjunct otherwise, floored at `1 / est_rows` as in MySQL).
fn filtered_pct(filter: Option<&ResolvedExpr>, est_rows: u64) -> String {
    let Some(f) = filter else {
        return "100.00".to_string();
    };
    fn count_and(expr: &ResolvedExpr) -> usize {
        if let ResolvedExpr::BinaryOp {
            op: crate::planner::logical::BinaryOp::And,
            left,
            right,
            ..
        } = expr
        {
            count_and(left) + count_and(right)
        } else {
            1
        }
    }
    let n = count_and(f).min(4) as i32;
    let rows = est_rows.max(1) as f64;
    let min_pct = (100.0 / rows).min(100.0);
    let pct = (100.0 * 0.1_f64.powi(n)).max(min_pct).clamp(1.0, 100.0);
    format!("{pct:.2}")
}

/// Estimate scanned rows for a `MultiRange` or DML `IndexScan` using `CostEstimator`.
fn estimate_range_rows(
    table: &TableName,
    schema: &KeySchema,
    range_source: &RangeSource,
    covering: bool,
    view: SchemaView<'_>,
) -> u64 {
    let Some(def) = view.get_table(table) else {
        return (range_source.span_count_hint().max(1) * 10) as u64;
    };
    let live_rows = view.catalog.table_stats(def.id).row_count;
    if live_rows == 0 && !def.is_temporary {
        return 1;
    }
    let ext = AccessExtraction {
        source: range_source.clone(),
        residual: Vec::new(),
        narrowed: true,
    };
    let est =
        CostEstimator::estimate_access_path(def.id, schema, &ext, covering, view.catalog).est_rows;
    (est.round() as u64).max(1)
}

/// Determine `(access_type, used_parts, ref_str)` for a `RangeSource` on `schema`.
fn classify_range_source(
    schema: &KeySchema,
    range_source: &RangeSource,
) -> (&'static str, usize, String) {
    match range_source {
        RangeSource::Static(rs) => {
            if rs.spans.len() == 1 {
                let s = &rs.spans[0];
                if !s.prefix_eq.is_empty() && s.tail.is_none() {
                    let k = s.prefix_eq.len();
                    let has_null = s.prefix_eq.iter().any(Datum::is_null);
                    let ty = if schema.unique && k == schema.len() && !has_null {
                        "const"
                    } else {
                        "ref"
                    };
                    let ref_str = vec!["const"; k].join(",");
                    return (ty, k, ref_str);
                }
                if s.prefix_eq.is_empty() && s.tail.is_none() {
                    return ("index", schema.len(), "NULL".to_string());
                }
            }
            let max_parts = rs
                .spans
                .iter()
                .map(|s| s.prefix_eq.len() + usize::from(s.tail.is_some()))
                .max()
                .unwrap_or(1)
                .min(schema.len());
            ("range", max_parts, "NULL".to_string())
        }
        RangeSource::Dynamic(dyn_expr) => {
            if dyn_expr.as_single_point(schema).is_some() {
                let ty = if schema.unique { "const" } else { "ref" };
                let ref_str = vec!["const"; schema.len()].join(",");
                return (ty, schema.len(), ref_str);
            }
            ("range", schema.len(), "NULL".to_string())
        }
    }
}

fn collect_explain_rows(
    plan: &PhysicalPlan,
    ctx: &mut ExplainCtx<'_>,
    rows: &mut Vec<Row>,
    extra: &mut Vec<String>,
) {
    let qid = ctx.query_id.to_string();
    let sel_type = ctx.select_type;

    match plan {
        PhysicalPlan::TableScan { table, filter, .. } => {
            let mut e = extra.clone();
            if filter.is_some() {
                push_extra(&mut e, "Using where");
            }
            let possible = compute_possible_keys(table, None, filter.as_ref(), ctx.view);
            let est_rows = table_row_estimate(table, ctx.view);
            let rows_est = est_rows.to_string();
            let filtered = filtered_pct(filter.as_ref(), est_rows);
            rows.push(make_explain_row([
                &qid,
                sel_type,
                &table.table,
                "NULL",
                "ALL",
                &possible,
                "NULL",
                "NULL",
                "NULL",
                &rows_est,
                &filtered,
                &extra_str(&e),
            ]));
        }

        PhysicalPlan::PointGet {
            table,
            index,
            index_name,
            covering,
            remaining_filter,
            ..
        } => {
            let mut e = extra.clone();
            if *covering {
                push_extra(&mut e, "Using index");
            }
            if remaining_filter.is_some() {
                push_extra(&mut e, "Using where");
            }
            let possible =
                compute_possible_keys(table, Some(index_name), remaining_filter.as_ref(), ctx.view);
            let key_len = ctx
                .view
                .get_table(table)
                .and_then(|def| {
                    def.get_index_by_id(*index)
                        .and_then(|idx| index_key_len(def, idx, idx.parts.len()))
                })
                .map_or_else(|| "NULL".to_string(), |n| n.to_string());
            let filtered = filtered_pct(remaining_filter.as_ref(), 1);
            rows.push(make_explain_row([
                &qid,
                sel_type,
                &table.table,
                "NULL",
                "const",
                &possible,
                index_name,
                &key_len,
                "const",
                "1",
                &filtered,
                &extra_str(&e),
            ]));
        }

        PhysicalPlan::MultiGet {
            table,
            index,
            index_name,
            covering,
            keys,
            remaining_filter,
            ..
        } => {
            let mut e = extra.clone();
            if *covering {
                push_extra(&mut e, "Using index");
            }
            if remaining_filter.is_some() {
                push_extra(&mut e, "Using where");
            }
            let possible =
                compute_possible_keys(table, Some(index_name), remaining_filter.as_ref(), ctx.view);
            let key_len = ctx
                .view
                .get_table(table)
                .and_then(|def| {
                    def.get_index_by_id(*index)
                        .and_then(|idx| index_key_len(def, idx, idx.parts.len()))
                })
                .map_or_else(|| "NULL".to_string(), |n| n.to_string());
            let table_rows = table_row_estimate(table, ctx.view);
            let est_rows = (keys.len() as u64).min(table_rows).max(1);
            let rows_est = est_rows.to_string();
            let filtered = filtered_pct(remaining_filter.as_ref(), est_rows);
            rows.push(make_explain_row([
                &qid,
                sel_type,
                &table.table,
                "NULL",
                "range",
                &possible,
                index_name,
                &key_len,
                "NULL",
                &rows_est,
                &filtered,
                &extra_str(&e),
            ]));
        }

        PhysicalPlan::RangeScan {
            table,
            index,
            index_name,
            covering,
            reverse,
            remaining_filter,
            ..
        } => {
            let mut e = extra.clone();
            if *covering {
                push_extra(&mut e, "Using index");
            }
            if *reverse {
                push_extra(&mut e, "Backward index scan");
            }
            if remaining_filter.is_some() {
                push_extra(&mut e, "Using where");
            }
            let es = if e.is_empty() {
                "Using index condition".to_string()
            } else {
                e.join("; ")
            };
            let possible =
                compute_possible_keys(table, Some(index_name), remaining_filter.as_ref(), ctx.view);
            let key_len = ctx
                .view
                .get_table(table)
                .and_then(|def| {
                    def.get_index_by_id(*index)
                        .and_then(|idx| index_key_len(def, idx, 1))
                })
                .map_or_else(|| "NULL".to_string(), |n| n.to_string());
            let table_rows = table_row_estimate(table, ctx.view);
            let est_rows = ((table_rows as f64 * 0.25).round() as u64)
                .max(1)
                .min(table_rows);
            let rows_est = est_rows.to_string();
            let filtered = filtered_pct(remaining_filter.as_ref(), est_rows);
            rows.push(make_explain_row([
                &qid,
                sel_type,
                &table.table,
                "NULL",
                "range",
                &possible,
                index_name,
                &key_len,
                "NULL",
                &rows_est,
                &filtered,
                &es,
            ]));
        }

        PhysicalPlan::MultiRange {
            table,
            key_schema,
            covering,
            reverse,
            range_source,
            remaining_filter,
            ..
        } => {
            let mut e = extra.clone();
            if *covering {
                push_extra(&mut e, "Using index");
            }
            if *reverse {
                push_extra(&mut e, "Backward index scan");
            }
            if remaining_filter.is_some() {
                push_extra(&mut e, "Using where");
            }
            let es = if e.is_empty() {
                "Using index condition".to_string()
            } else {
                e.join("; ")
            };
            let (access_type, used_parts, ref_str) =
                classify_range_source(key_schema, range_source);
            let possible = compute_possible_keys(
                table,
                Some(&key_schema.index_name),
                remaining_filter.as_ref(),
                ctx.view,
            );
            let key_len = ctx
                .view
                .get_table(table)
                .and_then(|def| schema_key_len(def, key_schema, used_parts))
                .map_or_else(|| "NULL".to_string(), |n| n.to_string());
            let est_rows =
                estimate_range_rows(table, key_schema, range_source, *covering, ctx.view);
            let rows_est = est_rows.to_string();
            let filtered = filtered_pct(remaining_filter.as_ref(), est_rows);
            rows.push(make_explain_row([
                &qid,
                sel_type,
                &table.table,
                "NULL",
                access_type,
                &possible,
                &key_schema.index_name,
                &key_len,
                &ref_str,
                &rows_est,
                &filtered,
                &es,
            ]));
        }

        PhysicalPlan::Empty { .. } => {
            rows.push(make_explain_row([
                &qid,
                sel_type,
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "Impossible WHERE",
            ]));
        }

        PhysicalPlan::Filter { input, .. } => {
            let pushed = push_extra(extra, "Using where");
            collect_explain_rows(input, ctx, rows, extra);
            if pushed {
                extra.pop();
            }
        }

        PhysicalPlan::Project { input, .. } => {
            collect_explain_rows(input, ctx, rows, extra);
        }

        PhysicalPlan::Sort { input, .. } => {
            let pushed = push_extra(extra, "Using filesort");
            collect_explain_rows(input, ctx, rows, extra);
            if pushed {
                extra.pop();
            }
        }

        PhysicalPlan::Limit { input, .. } => {
            collect_explain_rows(input, ctx, rows, extra);
        }

        PhysicalPlan::HashDistinct { input } => {
            let pushed = push_extra(extra, "Using temporary");
            collect_explain_rows(input, ctx, rows, extra);
            if pushed {
                extra.pop();
            }
        }

        PhysicalPlan::HashAggregate {
            input, group_by, ..
        } => {
            let label = if group_by.is_empty()
                && matches!(input.as_ref(), PhysicalPlan::Limit { limit: Some(1), .. })
            {
                "Select tables optimized away"
            } else {
                "Using temporary"
            };
            let pushed = push_extra(extra, label);
            collect_explain_rows(input, ctx, rows, extra);
            if pushed {
                extra.pop();
            }
        }

        PhysicalPlan::NestedLoopJoin { left, right, .. } => {
            collect_explain_rows(left, ctx, rows, extra);
            collect_explain_rows(right, ctx, rows, extra);
        }

        PhysicalPlan::HashJoin { left, right, .. } => {
            collect_explain_rows(left, ctx, rows, extra);
            let pushed = push_extra(extra, "Using join buffer (hash join)");
            collect_explain_rows(right, ctx, rows, extra);
            if pushed {
                extra.pop();
            }
        }

        PhysicalPlan::SingleRow => {
            rows.push(make_explain_row([
                &qid,
                sel_type,
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "No tables used",
            ]));
        }

        PhysicalPlan::JsonTable { table, .. } => {
            rows.push(make_explain_row([
                &qid,
                sel_type,
                &table.alias,
                "NULL",
                "ALL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "2",
                "100.00",
                "Table function: json_table; Using temporary",
            ]));
        }

        PhysicalPlan::JsonTableJoin { left, table, .. } => {
            collect_explain_rows(left, ctx, rows, extra);
            rows.push(make_explain_row([
                &qid,
                sel_type,
                &table.alias,
                "NULL",
                "ALL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "2",
                "100.00",
                "Table function: json_table; Using temporary",
            ]));
        }

        PhysicalPlan::Materialize { input } => {
            collect_explain_rows(input, ctx, rows, extra);
        }

        PhysicalPlan::Insert { table, .. } | PhysicalPlan::InsertSelect { table, .. } => {
            rows.push(make_explain_row([
                &qid,
                "INSERT",
                &table.table,
                "NULL",
                "ALL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "100.00",
                "NULL",
            ]));
        }

        PhysicalPlan::Update {
            table,
            filter,
            key_value,
            multi_keys,
            index_scan,
            order_by,
            ..
        }
        | PhysicalPlan::Delete {
            table,
            filter,
            key_value,
            multi_keys,
            index_scan,
            order_by,
            ..
        } => {
            let dml_type = if matches!(plan, PhysicalPlan::Update { .. }) {
                "UPDATE"
            } else {
                "DELETE"
            };
            let mut e = Vec::new();
            let (access_type, key_opt, key_len, ref_str, rows_est) = if key_value.is_some() {
                let kl = ctx
                    .view
                    .get_table(table)
                    .and_then(|def| {
                        def.primary_index()
                            .and_then(|pk| index_key_len(def, pk, pk.parts.len()))
                    })
                    .map_or_else(|| "NULL".to_string(), |n| n.to_string());
                (
                    "range",
                    Some("PRIMARY"),
                    kl,
                    "const".to_string(),
                    "1".to_string(),
                )
            } else if !multi_keys.is_empty() {
                let kl = ctx
                    .view
                    .get_table(table)
                    .and_then(|def| {
                        def.primary_index()
                            .and_then(|pk| index_key_len(def, pk, pk.parts.len()))
                    })
                    .map_or_else(|| "NULL".to_string(), |n| n.to_string());
                (
                    "range",
                    Some("PRIMARY"),
                    kl,
                    "NULL".to_string(),
                    multi_keys.len().max(1).to_string(),
                )
            } else if let Some(scan) = index_scan {
                let (ty, used_parts, rstr) =
                    classify_range_source(&scan.schema, &scan.range_source);
                let kl = ctx
                    .view
                    .get_table(table)
                    .and_then(|def| schema_key_len(def, &scan.schema, used_parts))
                    .map_or_else(|| "NULL".to_string(), |n| n.to_string());
                let est =
                    estimate_range_rows(table, &scan.schema, &scan.range_source, false, ctx.view)
                        .to_string();
                if scan.reverse {
                    push_extra(&mut e, "Backward index scan");
                }
                (ty, Some(scan.schema.index_name.as_str()), kl, rstr, est)
            } else {
                (
                    "ALL",
                    None,
                    "NULL".to_string(),
                    "NULL".to_string(),
                    table_row_estimate(table, ctx.view).to_string(),
                )
            };
            let possible = compute_possible_keys(table, key_opt, filter.as_ref(), ctx.view);
            if filter.is_some() {
                push_extra(&mut e, "Using where");
            }
            if !order_by.is_empty() {
                push_extra(&mut e, "Using filesort");
            }
            let est_rows = rows_est.parse::<u64>().unwrap_or(1);
            let filtered = filtered_pct(filter.as_ref(), est_rows);
            rows.push(make_explain_row([
                &qid,
                dml_type,
                &table.table,
                "NULL",
                access_type,
                &possible,
                key_opt.unwrap_or("NULL"),
                &key_len,
                &ref_str,
                &rows_est,
                &filtered,
                &extra_str(&e),
            ]));
        }

        PhysicalPlan::Explain { inner, .. } => {
            collect_explain_rows(inner, ctx, rows, extra);
        }

        PhysicalPlan::Union { left, right, .. } => {
            let saved_type = ctx.select_type;
            if ctx.select_type == "SIMPLE" {
                ctx.select_type = "PRIMARY";
            }
            collect_explain_rows(left, ctx, rows, extra);
            ctx.query_id += 1;
            ctx.select_type = "UNION";
            collect_explain_rows(right, ctx, rows, extra);
            ctx.select_type = saved_type;
        }

        PhysicalPlan::RecursiveCte {
            seed, recursive, ..
        } => {
            let saved_type = ctx.select_type;
            ctx.select_type = "DERIVED";
            collect_explain_rows(seed, ctx, rows, extra);
            ctx.query_id += 1;
            ctx.select_type = "UNION";
            collect_explain_rows(recursive, ctx, rows, extra);
            ctx.select_type = saved_type;
        }

        PhysicalPlan::CteWorkTable { name, .. } => {
            rows.push(make_explain_row([
                &qid,
                sel_type,
                name.as_str(),
                "NULL",
                "ALL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "1",
                "100.00",
                "Recursive",
            ]));
        }

        PhysicalPlan::Window { input, .. } => {
            collect_explain_rows(input, ctx, rows, extra);
        }

        PhysicalPlan::MultiDelete { source, .. } | PhysicalPlan::MultiUpdate { source, .. } => {
            collect_explain_rows(source, ctx, rows, extra);
        }

        // DDL, Auth, Analyze — no EXPLAIN rows
        PhysicalPlan::CreateTable { .. }
        | PhysicalPlan::CreateTableAs { .. }
        | PhysicalPlan::AlterTable { .. }
        | PhysicalPlan::RenameTable { .. }
        | PhysicalPlan::CreateView { .. }
        | PhysicalPlan::DropView { .. }
        | PhysicalPlan::DropTable { .. }
        | PhysicalPlan::DropMultipleTables { .. }
        | PhysicalPlan::TruncateTable { .. }
        | PhysicalPlan::CreateIndex { .. }
        | PhysicalPlan::DropIndex { .. }
        | PhysicalPlan::CreateDatabase { .. }
        | PhysicalPlan::AlterDatabase { .. }
        | PhysicalPlan::DropDatabase { .. }
        | PhysicalPlan::CreateUser { .. }
        | PhysicalPlan::DropUser { .. }
        | PhysicalPlan::AlterUser { .. }
        | PhysicalPlan::SetPassword { .. }
        | PhysicalPlan::Grant { .. }
        | PhysicalPlan::Revoke { .. }
        | PhysicalPlan::ShowGrants { .. }
        | PhysicalPlan::ShowIndex { .. }
        | PhysicalPlan::ShowCreateTable { .. }
        | PhysicalPlan::AnalyzeTable { .. }
        | PhysicalPlan::CheckTable { .. } => {}
    }
}

/// Format a physical plan as a MySQL 8.0-style `EXPLAIN FORMAT=TREE` string
/// showing RooDB operators with estimated costs and rows.
fn format_tree_node(plan: &PhysicalPlan, view: SchemaView<'_>, indent: usize, out: &mut String) {
    let pad = "    ".repeat(indent);
    let cost = CostEstimator::estimate(plan, view.catalog);

    match plan {
        PhysicalPlan::TableScan { table, filter, .. } => {
            let rows = table_row_estimate(table, view);
            if filter.is_some() {
                let filtered = ((rows as f64) * 0.1).max(1.0);
                let _ = writeln!(
                    out,
                    "{pad}-> Filter (cost={:.2} rows={:.0})",
                    cost.total(),
                    filtered
                );
                let _ = writeln!(
                    out,
                    "{pad}    -> Table scan on {} (cost={:.2} rows={rows})",
                    table.table,
                    CostEstimator::table_scan_cost(rows as f64, 0)
                );
            } else {
                let _ = writeln!(
                    out,
                    "{pad}-> Table scan on {} (cost={:.2} rows={rows})",
                    table.table,
                    CostEstimator::table_scan_cost(rows as f64, 0)
                );
            }
        }

        PhysicalPlan::PointGet {
            table,
            index_name,
            covering,
            remaining_filter,
            ..
        } => {
            let cov = if *covering { "covering " } else { "" };
            let child_indent = if remaining_filter.is_some() {
                let _ = writeln!(out, "{pad}-> Filter (cost={:.2} rows=1)", cost.total());
                indent + 1
            } else {
                indent
            };
            let cpad = "    ".repeat(child_indent);
            let _ = writeln!(
                out,
                "{cpad}-> Single-row {cov}index lookup on {} using {index_name} (cost=1.00 rows=1)",
                table.table
            );
        }

        PhysicalPlan::MultiGet {
            table,
            index_name,
            covering,
            keys,
            remaining_filter,
            ..
        } => {
            let cov = if *covering { "covering " } else { "" };
            let est_rows = (keys.len() as u64)
                .min(table_row_estimate(table, view))
                .max(1);
            let child_indent = if remaining_filter.is_some() {
                let _ = writeln!(
                    out,
                    "{pad}-> Filter (cost={:.2} rows={est_rows})",
                    cost.total()
                );
                indent + 1
            } else {
                indent
            };
            let cpad = "    ".repeat(child_indent);
            let _ = writeln!(
                out,
                "{cpad}-> Multi-key {cov}index lookup on {} using {index_name} (keys={}) (cost={:.2} rows={est_rows})",
                table.table,
                keys.len(),
                cost.total()
            );
        }

        PhysicalPlan::RangeScan {
            table,
            index_name,
            covering,
            reverse,
            remaining_filter,
            ..
        } => {
            let cov = if *covering { "Covering " } else { "" };
            let rev = if *reverse { " (reverse)" } else { "" };
            let rows = ((table_row_estimate(table, view) as f64 * 0.25).round() as u64).max(1);
            let child_indent = if remaining_filter.is_some() {
                let _ = writeln!(out, "{pad}-> Filter (cost={:.2} rows={rows})", cost.total());
                indent + 1
            } else {
                indent
            };
            let cpad = "    ".repeat(child_indent);
            let _ = writeln!(
                out,
                "{cpad}-> {cov}index range scan on {} using {index_name}{rev} (cost={:.2} rows={rows})",
                table.table,
                cost.total()
            );
        }

        PhysicalPlan::MultiRange {
            table,
            key_schema,
            covering,
            reverse,
            range_source,
            remaining_filter,
            ..
        } => {
            let (ty, _, _) = classify_range_source(key_schema, range_source);
            let op = match ty {
                "const" | "ref" => "index lookup",
                "index" => "index scan",
                _ => "index range scan",
            };
            let cov = if *covering { "Covering " } else { "" };
            let rev = if *reverse { " (reverse)" } else { "" };
            let rows = estimate_range_rows(table, key_schema, range_source, *covering, view);
            let child_indent = if remaining_filter.is_some() {
                let _ = writeln!(out, "{pad}-> Filter (cost={:.2} rows={rows})", cost.total());
                indent + 1
            } else {
                indent
            };
            let cpad = "    ".repeat(child_indent);
            let _ = writeln!(
                out,
                "{cpad}-> {cov}{op} on {} using {}{rev} (spans={}) (cost={:.2} rows={rows})",
                table.table,
                key_schema.index_name,
                range_source.span_count_hint().max(1),
                cost.total()
            );
        }

        PhysicalPlan::Empty { .. } => {
            let _ = writeln!(
                out,
                "{pad}-> Zero rows (Impossible WHERE) (cost=0.00 rows=0)"
            );
        }

        PhysicalPlan::SingleRow => {
            let _ = writeln!(
                out,
                "{pad}-> Rows fetched before execution (cost=0.00 rows=1)"
            );
        }

        PhysicalPlan::JsonTable { table, .. } => {
            let _ = writeln!(
                out,
                "{pad}-> Materialize table function json_table ({}) (cost={:.2} rows={:.0})",
                table.alias,
                cost.total(),
                cost.rows.max(1.0)
            );
        }

        PhysicalPlan::JsonTableJoin { left, table, .. } => {
            let _ = writeln!(
                out,
                "{pad}-> Nested loop join with json_table ({}) (cost={:.2} rows={:.0})",
                table.alias,
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(left, view, indent + 1, out);
        }

        PhysicalPlan::Filter { input, .. } => {
            let _ = writeln!(
                out,
                "{pad}-> Filter (cost={:.2} rows={:.0})",
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(input, view, indent + 1, out);
        }

        PhysicalPlan::Project { input, expressions } => {
            let aliases: Vec<&str> = expressions.iter().map(|(_, a)| a.as_str()).collect();
            let _ = writeln!(
                out,
                "{pad}-> Project [{}] (cost={:.2} rows={:.0})",
                aliases.join(", "),
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(input, view, indent + 1, out);
        }

        PhysicalPlan::Sort {
            input,
            order_by,
            limit,
        } => {
            let dirs: Vec<&str> = order_by
                .iter()
                .map(|(_, asc)| if *asc { "ASC" } else { "DESC" })
                .collect();
            let top_k = match limit {
                Some(k) => format!(" (top-k={k})"),
                None => String::new(),
            };
            let _ = writeln!(
                out,
                "{pad}-> Sort{top_k} [{}] (cost={:.2} rows={:.0})",
                dirs.join(", "),
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(input, view, indent + 1, out);
        }

        PhysicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            let mut desc = String::new();
            if let Some(l) = limit {
                let _ = write!(desc, "{l} row(s)");
            }
            if let Some(o) = offset {
                if !desc.is_empty() {
                    desc.push_str(", ");
                }
                let _ = write!(desc, "offset {o}");
            }
            let _ = writeln!(
                out,
                "{pad}-> Limit: {desc} (cost={:.2} rows={:.0})",
                cost.total(),
                cost.rows
            );
            format_tree_node(input, view, indent + 1, out);
        }

        PhysicalPlan::HashDistinct { input } => {
            let _ = writeln!(
                out,
                "{pad}-> Hash distinct (cost={:.2} rows={:.0})",
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(input, view, indent + 1, out);
        }

        PhysicalPlan::HashAggregate {
            input,
            group_by,
            aggregates,
            with_rollup,
        } => {
            let agg_names: Vec<&str> = aggregates.iter().map(|(a, _)| a.name.as_str()).collect();
            let rollup_tag = if *with_rollup { " [rollup]" } else { "" };
            let _ = writeln!(
                out,
                "{pad}-> Hash aggregate{rollup_tag} (group_by={}, aggs=[{}]) (cost={:.2} rows={:.0})",
                group_by.len(),
                agg_names.join(", "),
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(input, view, indent + 1, out);
        }

        PhysicalPlan::NestedLoopJoin {
            left,
            right,
            join_type,
            ..
        } => {
            let _ = writeln!(
                out,
                "{pad}-> Nested loop {:?} join (cost={:.2} rows={:.0})",
                join_type,
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(left, view, indent + 1, out);
            format_tree_node(right, view, indent + 1, out);
        }

        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            ..
        } => {
            let _ = writeln!(
                out,
                "{pad}-> Hash {:?} join (cost={:.2} rows={:.0})",
                join_type,
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(left, view, indent + 1, out);
            format_tree_node(right, view, indent + 1, out);
        }

        PhysicalPlan::Union {
            left,
            right,
            op,
            all,
        } => {
            let kind = match (op, *all) {
                (crate::planner::logical::SetOpKind::Union, true) => "Union all",
                (crate::planner::logical::SetOpKind::Union, false) => "Union distinct",
                (crate::planner::logical::SetOpKind::Intersect, true) => "Intersect all",
                (crate::planner::logical::SetOpKind::Intersect, false) => "Intersect distinct",
                (crate::planner::logical::SetOpKind::Except, true) => "Except all",
                (crate::planner::logical::SetOpKind::Except, false) => "Except distinct",
            };
            let _ = writeln!(
                out,
                "{pad}-> {kind} (cost={:.2} rows={:.0})",
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(left, view, indent + 1, out);
            format_tree_node(right, view, indent + 1, out);
        }
        PhysicalPlan::RecursiveCte {
            name,
            seed,
            recursive,
            all,
            ..
        } => {
            let kind = if *all {
                "Recursive union all"
            } else {
                "Recursive union distinct"
            };
            let _ = writeln!(
                out,
                "{pad}-> {kind} ({name}) (cost={:.2} rows={:.0})",
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(seed, view, indent + 1, out);
            format_tree_node(recursive, view, indent + 1, out);
        }
        PhysicalPlan::CteWorkTable { name, .. } => {
            let _ = writeln!(
                out,
                "{pad}-> Table scan on {name} (recursive) (cost={:.2} rows=1)",
                cost.total()
            );
        }

        PhysicalPlan::Window { input, .. } => {
            let _ = writeln!(
                out,
                "{pad}-> Window aggregate (cost={:.2} rows={:.0})",
                cost.total(),
                cost.rows.max(1.0)
            );
            format_tree_node(input, view, indent + 1, out);
        }

        PhysicalPlan::Materialize { input } => {
            let _ = writeln!(out, "{pad}-> Materialize (cost={:.2})", cost.total());
            format_tree_node(input, view, indent + 1, out);
        }

        PhysicalPlan::Update {
            table,
            key_value,
            multi_keys,
            index_scan,
            ..
        }
        | PhysicalPlan::Delete {
            table,
            key_value,
            multi_keys,
            index_scan,
            ..
        } => {
            let verb = if matches!(plan, PhysicalPlan::Update { .. }) {
                "Update"
            } else {
                "Delete"
            };
            let (via, rows) = if key_value.is_some() {
                ("using PRIMARY (point lookup)".to_string(), 1)
            } else if !multi_keys.is_empty() {
                (
                    format!("using PRIMARY (multi-key, keys={})", multi_keys.len()),
                    multi_keys.len().max(1) as u64,
                )
            } else if let Some(scan) = index_scan {
                let est = estimate_range_rows(table, &scan.schema, &scan.range_source, false, view);
                let rev = if scan.reverse { " (reverse)" } else { "" };
                (format!("using {}{rev}", scan.schema.index_name), est)
            } else {
                (
                    "via table scan".to_string(),
                    table_row_estimate(table, view),
                )
            };
            let _ = writeln!(
                out,
                "{pad}-> {verb} on {} {via} (cost={:.2} rows={rows})",
                table.table,
                cost.total()
            );
        }

        PhysicalPlan::Insert { table, values, .. } => {
            let _ = writeln!(
                out,
                "{pad}-> Insert into {} (rows={})",
                table.table,
                values.len()
            );
        }

        PhysicalPlan::InsertSelect { table, source, .. } => {
            let _ = writeln!(out, "{pad}-> Insert into {}", table.table);
            format_tree_node(source, view, indent + 1, out);
        }

        PhysicalPlan::MultiDelete {
            source, targets, ..
        } => {
            let names: Vec<&str> = targets.iter().map(|t| t.table.table.as_str()).collect();
            let _ = writeln!(out, "{pad}-> Multi-table delete ({})", names.join(", "));
            format_tree_node(source, view, indent + 1, out);
        }

        PhysicalPlan::MultiUpdate {
            source, targets, ..
        } => {
            let names: Vec<&str> = targets.iter().map(|t| t.table.table.as_str()).collect();
            let _ = writeln!(out, "{pad}-> Multi-table update ({})", names.join(", "));
            format_tree_node(source, view, indent + 1, out);
        }

        PhysicalPlan::Explain { inner, .. } => {
            format_tree_node(inner, view, indent, out);
        }

        other => {
            let _ = writeln!(
                out,
                "{pad}-> {}",
                crate::planner::explain::ExplainOutput::format(other).trim()
            );
        }
    }
}

/// Build a `query_block` JSON object for a single physical plan subtree.
fn format_explain_json_block(
    plan: &PhysicalPlan,
    view: SchemaView<'_>,
    select_id: usize,
) -> serde_json::Value {
    let root_cost = CostEstimator::estimate(plan, view.catalog);

    let mut has_sort = false;
    let mut has_agg = false;
    let mut has_distinct = false;
    let mut has_window = false;
    let mut union_root: Option<&PhysicalPlan> = None;
    fn scan_wrappers<'a>(
        p: &'a PhysicalPlan,
        has_sort: &mut bool,
        has_agg: &mut bool,
        has_distinct: &mut bool,
        has_window: &mut bool,
        union_root: &mut Option<&'a PhysicalPlan>,
    ) {
        match p {
            PhysicalPlan::Union { .. } => {
                *union_root = Some(p);
            }
            PhysicalPlan::Sort { input, .. } => {
                *has_sort = true;
                scan_wrappers(
                    input,
                    has_sort,
                    has_agg,
                    has_distinct,
                    has_window,
                    union_root,
                );
            }
            PhysicalPlan::HashAggregate { input, .. } => {
                *has_agg = true;
                scan_wrappers(
                    input,
                    has_sort,
                    has_agg,
                    has_distinct,
                    has_window,
                    union_root,
                );
            }
            PhysicalPlan::HashDistinct { input } => {
                *has_distinct = true;
                scan_wrappers(
                    input,
                    has_sort,
                    has_agg,
                    has_distinct,
                    has_window,
                    union_root,
                );
            }
            PhysicalPlan::Window { input, .. } => {
                *has_window = true;
                scan_wrappers(
                    input,
                    has_sort,
                    has_agg,
                    has_distinct,
                    has_window,
                    union_root,
                );
            }
            PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::Materialize { input, .. } => {
                scan_wrappers(
                    input,
                    has_sort,
                    has_agg,
                    has_distinct,
                    has_window,
                    union_root,
                );
            }
            _ => {}
        }
    }
    scan_wrappers(
        plan,
        &mut has_sort,
        &mut has_agg,
        &mut has_distinct,
        &mut has_window,
        &mut union_root,
    );

    let wrap = |inner: serde_json::Map<String, serde_json::Value>,
                key: &str,
                extra_fields: &[(&str, serde_json::Value)]|
     -> serde_json::Map<String, serde_json::Value> {
        let mut op = serde_json::Map::new();
        for (k, v) in extra_fields {
            op.insert((*k).to_string(), v.clone());
        }
        for (k, v) in inner {
            op.insert(k, v);
        }
        let mut outer = serde_json::Map::new();
        outer.insert(key.to_string(), serde_json::Value::Object(op));
        outer
    };

    let mut body = serde_json::Map::new();
    if let Some(uplan) = union_root {
        fn collect_union_branches<'a>(
            p: &'a PhysicalPlan,
            out: &mut Vec<&'a PhysicalPlan>,
            any_distinct: &mut bool,
        ) {
            if let PhysicalPlan::Union {
                left, right, all, ..
            } = p
            {
                if !*all {
                    *any_distinct = true;
                }
                collect_union_branches(left, out, any_distinct);
                collect_union_branches(right, out, any_distinct);
            } else {
                out.push(p);
            }
        }
        let mut branches = Vec::new();
        let mut any_distinct = false;
        collect_union_branches(uplan, &mut branches, &mut any_distinct);
        let mut specs = Vec::with_capacity(branches.len());
        let mut ids = Vec::with_capacity(branches.len());
        for (i, branch) in branches.iter().enumerate() {
            let bid = select_id + i;
            ids.push(bid.to_string());
            specs.push(serde_json::json!({
                "dependent": false,
                "cacheable": true,
                "query_block": format_explain_json_block(branch, view, bid),
            }));
        }
        body.insert(
            "union_result".to_string(),
            serde_json::json!({
                "using_temporary_table": any_distinct,
                "table_name": format!("<union{}>", ids.join(",")),
                "access_type": "ALL",
                "query_specifications": specs,
            }),
        );
    } else {
        let rows = walk_plan(plan, view);
        let datum_str = |row: &Row, idx: usize| -> Option<String> {
            match row.get(idx).ok() {
                Some(Datum::Null) | None => None,
                Some(d) => Some(d.to_display_string()),
            }
        };

        let mut tables: Vec<serde_json::Value> = Vec::new();
        let mut block_message: Option<String> = None;

        for row in &rows {
            let tbl_name = datum_str(row, 2);
            let access_type = datum_str(row, 4);
            let possible_keys = datum_str(row, 5);
            let key = datum_str(row, 6);
            let key_len = datum_str(row, 7);
            let ref_col = datum_str(row, 8);
            let est_rows = datum_str(row, 9).and_then(|s| s.parse::<u64>().ok());
            let filtered = datum_str(row, 10);
            let extra = datum_str(row, 11);

            if tbl_name.is_none() {
                if let Some(msg) = extra {
                    block_message = Some(msg);
                }
                continue;
            }

            let mut obj = serde_json::Map::new();
            obj.insert(
                "table_name".to_string(),
                serde_json::Value::String(tbl_name.unwrap_or_default()),
            );
            if let Some(at) = access_type {
                obj.insert("access_type".to_string(), serde_json::Value::String(at));
            }
            if let Some(pk) = possible_keys {
                let arr: Vec<serde_json::Value> = pk
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| serde_json::Value::String(s.to_string()))
                    .collect();
                if !arr.is_empty() {
                    obj.insert("possible_keys".to_string(), serde_json::Value::Array(arr));
                }
            }
            if let Some(k) = key {
                obj.insert("key".to_string(), serde_json::Value::String(k));
            }
            if let Some(kl) = key_len {
                obj.insert("key_length".to_string(), serde_json::Value::String(kl));
            }
            if let Some(r) = ref_col {
                let arr: Vec<serde_json::Value> = r
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| serde_json::Value::String(s.to_string()))
                    .collect();
                if !arr.is_empty() {
                    obj.insert("ref".to_string(), serde_json::Value::Array(arr));
                }
            }
            if let Some(r) = est_rows {
                obj.insert(
                    "rows_examined_per_scan".to_string(),
                    serde_json::Value::Number(r.into()),
                );
                obj.insert(
                    "rows_produced_per_join".to_string(),
                    serde_json::Value::Number(r.into()),
                );
            }
            if let Some(f) = filtered {
                obj.insert("filtered".to_string(), serde_json::Value::String(f));
            }
            if let Some(ex) = extra {
                if ex.contains("Using index") {
                    obj.insert("using_index".to_string(), serde_json::Value::Bool(true));
                }
                if ex.contains("Using where") {
                    obj.insert("using_where".to_string(), serde_json::Value::Bool(true));
                }
            }
            tables.push(serde_json::Value::Object(obj));
        }

        if tables.is_empty() {
            body.insert(
                "message".to_string(),
                serde_json::Value::String(
                    block_message.unwrap_or_else(|| "No tables used".to_string()),
                ),
            );
        } else if tables.len() == 1 {
            body.insert("table".to_string(), tables.pop().unwrap());
        } else {
            let nested: Vec<serde_json::Value> = tables
                .into_iter()
                .map(|t| serde_json::json!({ "table": t }))
                .collect();
            body.insert("nested_loop".to_string(), serde_json::Value::Array(nested));
        }
    }

    if has_distinct {
        body = wrap(
            body,
            "duplicates_removal",
            &[("using_temporary_table", serde_json::Value::Bool(true))],
        );
    }
    if has_agg {
        body = wrap(
            body,
            "grouping_operation",
            &[
                ("using_temporary_table", serde_json::Value::Bool(true)),
                ("using_filesort", serde_json::Value::Bool(false)),
            ],
        );
    }
    if has_window {
        body = wrap(
            body,
            "windowing",
            &[("windows", serde_json::Value::Array(Vec::new()))],
        );
    }
    if has_sort {
        body = wrap(
            body,
            "ordering_operation",
            &[("using_filesort", serde_json::Value::Bool(true))],
        );
    }

    let mut qb = serde_json::Map::new();
    qb.insert("select_id".to_string(), serde_json::json!(select_id));
    qb.insert(
        "cost_info".to_string(),
        serde_json::json!({ "query_cost": format!("{:.2}", root_cost.total()) }),
    );
    for (k, v) in body {
        qb.insert(k, v);
    }
    serde_json::Value::Object(qb)
}

/// Format a physical plan as MySQL 8.0-compatible `EXPLAIN FORMAT=JSON`.
fn format_explain_json(plan: &PhysicalPlan, view: SchemaView<'_>) -> String {
    let root = serde_json::json!({ "query_block": format_explain_json_block(plan, view, 1) });
    serde_json::to_string_pretty(&root).unwrap_or_else(|_| "{}".to_string())
}

/// Format MySQL 8.0 `Note 1003` (`/* select#1 */ select ...`) for traditional
/// `EXPLAIN` output.
fn format_explain_note_1003(plan: &PhysicalPlan) -> Option<String> {
    let mut tables: Vec<TableName> = Vec::new();
    let mut filters: Vec<&ResolvedExpr> = Vec::new();
    let mut projections: Option<&[(ResolvedExpr, String)]> = None;
    collect_note_parts(plan, &mut tables, &mut filters, &mut projections);

    let default_db = tables
        .first()
        .map(|t| t.database.as_str())
        .unwrap_or("test");

    let mut out = String::from("/* select#1 */ select ");
    if let Some(exprs) = projections {
        for (idx, (expr, alias)) in exprs.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let rendered = format_note_expr(expr, default_db, &tables);
            let _ = write!(out, "{rendered} AS `{alias}`");
        }
    } else if let Some(first) = tables.first() {
        let _ = write!(out, "`{}`.`{}`.*", first.database, first.table);
    } else {
        out.push('1');
    }

    if !tables.is_empty() {
        out.push_str(" from ");
        if let Some(from_clause) = render_note_from(plan, default_db, &tables) {
            out.push_str(&from_clause);
        } else {
            for (idx, tbl) in tables.iter().enumerate() {
                if idx > 0 {
                    out.push_str(" join ");
                }
                let _ = write!(out, "`{}`.`{}`", tbl.database, tbl.table);
            }
        }
    }

    if !filters.is_empty() {
        out.push_str(" where ");
        if filters.len() == 1 {
            out.push_str(&format_note_expr(filters[0], default_db, &tables));
        } else {
            out.push('(');
            for (idx, f) in filters.iter().enumerate() {
                if idx > 0 {
                    out.push_str(" and ");
                }
                out.push_str(&format_note_expr(f, default_db, &tables));
            }
            out.push(')');
        }
    }
    Some(out)
}

fn collect_note_parts<'a>(
    plan: &'a PhysicalPlan,
    tables: &mut Vec<TableName>,
    filters: &mut Vec<&'a ResolvedExpr>,
    projections: &mut Option<&'a [(ResolvedExpr, String)]>,
) {
    match plan {
        PhysicalPlan::Project { input, expressions } => {
            if projections.is_none() {
                *projections = Some(expressions.as_slice());
            }
            collect_note_parts(input, tables, filters, projections);
        }
        PhysicalPlan::Filter { input, predicate } => {
            filters.push(predicate);
            collect_note_parts(input, tables, filters, projections);
        }
        PhysicalPlan::TableScan { table, filter, .. } => {
            tables.push(table.clone());
            if let Some(f) = filter {
                filters.push(f);
            }
        }
        PhysicalPlan::PointGet {
            table,
            remaining_filter,
            ..
        }
        | PhysicalPlan::MultiGet {
            table,
            remaining_filter,
            ..
        }
        | PhysicalPlan::RangeScan {
            table,
            remaining_filter,
            ..
        }
        | PhysicalPlan::MultiRange {
            table,
            remaining_filter,
            ..
        } => {
            tables.push(table.clone());
            if let Some(f) = remaining_filter {
                filters.push(f);
            }
        }
        PhysicalPlan::HashJoin { left, right, .. }
        | PhysicalPlan::NestedLoopJoin { left, right, .. } => {
            collect_note_parts(left, tables, filters, projections);
            collect_note_parts(right, tables, filters, projections);
        }
        PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::HashDistinct { input }
        | PhysicalPlan::HashAggregate { input, .. }
        | PhysicalPlan::Window { input, .. } => {
            collect_note_parts(input, tables, filters, projections);
        }
        PhysicalPlan::Explain { inner, .. } => {
            collect_note_parts(inner, tables, filters, projections);
        }
        _ => {}
    }
}

fn find_col_table(plan: &PhysicalPlan, col_idx: usize) -> Option<&TableName> {
    match plan {
        PhysicalPlan::TableScan { table, .. }
        | PhysicalPlan::PointGet { table, .. }
        | PhysicalPlan::MultiGet { table, .. }
        | PhysicalPlan::RangeScan { table, .. }
        | PhysicalPlan::MultiRange { table, .. } => Some(table),
        PhysicalPlan::HashJoin { left, right, .. }
        | PhysicalPlan::NestedLoopJoin { left, right, .. } => {
            let lw = left.output_columns().len();
            if col_idx < lw {
                find_col_table(left, col_idx)
            } else {
                find_col_table(right, col_idx - lw)
            }
        }
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::HashDistinct { input } => find_col_table(input, col_idx),
        PhysicalPlan::Explain { inner, .. } => find_col_table(inner, col_idx),
        _ => None,
    }
}

fn render_note_from(plan: &PhysicalPlan, default_db: &str, tables: &[TableName]) -> Option<String> {
    use crate::planner::logical::JoinType;
    match plan {
        PhysicalPlan::TableScan { table, .. }
        | PhysicalPlan::PointGet { table, .. }
        | PhysicalPlan::MultiGet { table, .. }
        | PhysicalPlan::RangeScan { table, .. }
        | PhysicalPlan::MultiRange { table, .. } => {
            Some(format!("`{}`.`{}`", table.database, table.table))
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            left_keys,
            right_keys,
            condition,
            ..
        } => {
            let l_str = render_note_from(left, default_db, tables)?;
            let r_str = render_note_from(right, default_db, tables)?;
            let kw = match join_type {
                JoinType::Left => "left join",
                JoinType::Right => "right join",
                JoinType::Full => "full join",
                JoinType::Inner | JoinType::Cross => "join",
            };
            let l_cols = left.output_columns();
            let r_cols = right.output_columns();
            let mut on_parts = Vec::new();
            let qual = |side: &PhysicalPlan, idx: usize, col_name: &str| -> String {
                match find_col_table(side, idx) {
                    Some(tn) => format!("`{}`.`{}`.`{col_name}`", tn.database, tn.table),
                    None => format!("`{col_name}`"),
                }
            };
            for (&lk, &rk) in left_keys.iter().zip(right_keys.iter()) {
                if let (Some(lc), Some(rc)) = (l_cols.get(lk), r_cols.get(rk)) {
                    let l_qual = qual(left, lk, &lc.name);
                    let r_qual = qual(right, rk, &rc.name);
                    on_parts.push(format!("({l_qual} = {r_qual})"));
                }
            }
            if let Some(cond) = condition {
                on_parts.push(format_note_expr(cond, default_db, tables));
            }
            if on_parts.is_empty() {
                Some(format!("{l_str} {kw} {r_str}"))
            } else {
                Some(format!(
                    "{l_str} {kw} {r_str} on({})",
                    on_parts.join(" and ")
                ))
            }
        }
        PhysicalPlan::NestedLoopJoin {
            left,
            right,
            join_type,
            condition,
        } => {
            let l_str = render_note_from(left, default_db, tables)?;
            let r_str = render_note_from(right, default_db, tables)?;
            let kw = match join_type {
                JoinType::Left => "left join",
                JoinType::Right => "right join",
                JoinType::Full => "full join",
                JoinType::Inner | JoinType::Cross => "join",
            };
            if let Some(cond) = condition {
                let rendered = format_note_expr(cond, default_db, tables);
                Some(format!("{l_str} {kw} {r_str} on({rendered})"))
            } else {
                Some(format!("{l_str} {kw} {r_str}"))
            }
        }
        PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::HashDistinct { input }
        | PhysicalPlan::HashAggregate { input, .. }
        | PhysicalPlan::Window { input, .. } => render_note_from(input, default_db, tables),
        PhysicalPlan::Explain { inner, .. } => render_note_from(inner, default_db, tables),
        _ => None,
    }
}

fn format_note_expr(expr: &ResolvedExpr, default_db: &str, tables: &[TableName]) -> String {
    use crate::planner::logical::{BinaryOp, Literal, UnaryOp};
    match expr {
        ResolvedExpr::Column(c) => {
            let db = tables
                .iter()
                .find(|t| t.table.eq_ignore_ascii_case(&c.table))
                .map(|t| t.database.as_str())
                .unwrap_or(default_db);
            if c.table.is_empty() {
                format!("`{}`", c.name)
            } else {
                format!("`{db}`.`{}`.`{}`", c.table, c.name)
            }
        }
        ResolvedExpr::Literal(lit) => match lit {
            Literal::Null => "NULL".to_string(),
            Literal::Boolean(b) => {
                if *b {
                    "1".to_string()
                } else {
                    "0".to_string()
                }
            }
            Literal::Integer(n) => n.to_string(),
            Literal::UnsignedInteger(n) => n.to_string(),
            Literal::Float(f) => format!("{f}"),
            Literal::Decimal(value, scale) => {
                crate::executor::datum::format_decimal(*value, *scale)
            }
            Literal::String(s) => format!("'{}'", s.replace('\'', "''")),
            Literal::Blob(b) => format!(
                "0x{}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            ),
            Literal::Placeholder(_) => "?".to_string(),
        },
        ResolvedExpr::BinaryOp {
            left, op, right, ..
        } => {
            let op_str = match op {
                BinaryOp::Eq => "=",
                BinaryOp::NotEq => "<>",
                BinaryOp::Lt => "<",
                BinaryOp::LtEq => "<=",
                BinaryOp::Gt => ">",
                BinaryOp::GtEq => ">=",
                BinaryOp::Spaceship => "<=>",
                BinaryOp::And => "and",
                BinaryOp::Or => "or",
                BinaryOp::Xor => "xor",
                BinaryOp::Add => "+",
                BinaryOp::Sub => "-",
                BinaryOp::Mul => "*",
                BinaryOp::Div => "/",
                BinaryOp::IntDiv => "div",
                BinaryOp::Mod => "%",
                BinaryOp::Like => "like",
                BinaryOp::NotLike => "not like",
                BinaryOp::BitwiseAnd => "&",
                BinaryOp::BitwiseOr => "|",
                BinaryOp::BitwiseXor => "^",
                BinaryOp::ShiftLeft => "<<",
                BinaryOp::ShiftRight => ">>",
                BinaryOp::Assign => ":=",
            };
            format!(
                "({} {} {})",
                format_note_expr(left, default_db, tables),
                op_str,
                format_note_expr(right, default_db, tables)
            )
        }
        ResolvedExpr::UnaryOp {
            op, expr: inner, ..
        } => {
            let op_str = match op {
                UnaryOp::Not => "not ",
                UnaryOp::Neg => "-",
                UnaryOp::BitwiseNot => "~",
                UnaryOp::Plus => "+",
            };
            format!("({op_str}{})", format_note_expr(inner, default_db, tables))
        }
        ResolvedExpr::IsNull {
            expr: inner,
            negated,
        } => {
            let s = format_note_expr(inner, default_db, tables);
            if *negated {
                format!("({s} is not null)")
            } else {
                format!("({s} is null)")
            }
        }
        ResolvedExpr::Function { name, args, .. } => {
            // Unwrap internal comparison coercion helpers so Note 1003 reflects
            // the user-visible column reference.
            if args.len() == 1
                && (name.eq_ignore_ascii_case("__ENUM_TO_INT")
                    || name.eq_ignore_ascii_case("__TIME_TO_NUM")
                    || name.eq_ignore_ascii_case("__YEAR_CMP"))
            {
                return format_note_expr(&args[0], default_db, tables);
            }
            let display_name = if name.eq_ignore_ascii_case("__ROUND_VARSCALE") {
                "round".to_string()
            } else if name.eq_ignore_ascii_case("__TRUNCATE_VARSCALE") {
                "truncate".to_string()
            } else if name.eq_ignore_ascii_case("__HEX_SINGLE_BYTE") {
                "hex".to_string()
            } else {
                name.to_ascii_lowercase()
            };
            let rendered_args: Vec<String> = args
                .iter()
                .map(|a| format_note_expr(a, default_db, tables))
                .collect();
            format!("{display_name}({})", rendered_args.join(","))
        }
        ResolvedExpr::Between {
            expr: inner,
            low,
            high,
            negated,
        } => {
            let neg = if *negated { " not" } else { "" };
            format!(
                "({}{neg} between {} and {})",
                format_note_expr(inner, default_db, tables),
                format_note_expr(low, default_db, tables),
                format_note_expr(high, default_db, tables)
            )
        }
        ResolvedExpr::InList {
            expr: inner,
            list,
            negated,
        } => {
            let neg = if *negated { " not" } else { "" };
            let items: Vec<String> = list
                .iter()
                .map(|x| format_note_expr(x, default_db, tables))
                .collect();
            format!(
                "({}{neg} in ({}))",
                format_note_expr(inner, default_db, tables),
                items.join(",")
            )
        }
        ResolvedExpr::Collate { expr: inner, .. } => format_note_expr(inner, default_db, tables),
        _ => "?".to_string(),
    }
}
