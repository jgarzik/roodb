//! EXPLAIN executor — produces MySQL-compatible traditional 12-column EXPLAIN output
//!
//! Walks the physical plan tree with access to the live Catalog (and session
//! temp tables) to compute real `id`, `select_type`, `table`, `partitions`,
//! `type`, `possible_keys`, `key`, `key_len`, `ref`, `rows`, `filtered`, and
//! `Extra` columns.

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use crate::catalog::{Catalog, DataType, IndexDef, SchemaView, TableDef, TableName};
use crate::executor::datum::Datum;
use crate::planner::cost::CostEstimator;
use crate::planner::key_span::{
    extract_access_path, AccessExtraction, KeyColumnSpec, KeySchema, RangeSource,
};
use crate::planner::logical::ResolvedExpr;
use crate::planner::physical::PhysicalPlan;
use crate::server::temp_store::SessionStorage;

use super::error::ExecutorResult;
use super::row::Row;
use super::Executor;

pub struct ExplainExecutor {
    inner: PhysicalPlan,
    catalog: Arc<RwLock<Catalog>>,
    temp: Option<Arc<SessionStorage>>,
    rows: Vec<Row>,
    cursor: usize,
}

impl ExplainExecutor {
    pub fn new(
        inner: PhysicalPlan,
        catalog: Arc<RwLock<Catalog>>,
        temp: Option<Arc<SessionStorage>>,
    ) -> Self {
        Self {
            inner,
            catalog,
            temp,
            rows: Vec::new(),
            cursor: 0,
        }
    }
}

#[async_trait]
impl Executor for ExplainExecutor {
    async fn open(&mut self) -> ExecutorResult<()> {
        let temp_map = self.temp.as_ref().and_then(|t| t.table_defs_snapshot());
        let catalog_guard = self.catalog.read();
        let view = SchemaView::with_temp(&catalog_guard, temp_map.as_ref());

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
                        .with_prefix(part.prefix_len.map(|n| n as usize)),
                );
            } else {
                valid = false;
                break;
            }
        }
        if valid && !parts.is_empty() {
            out.push(KeySchema {
                index_id: idx.id,
                index_name: idx.name.clone(),
                unique: idx.unique,
                parts,
            });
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
/// per top-level AND conjunct otherwise).
fn filtered_pct(filter: Option<&ResolvedExpr>) -> String {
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
    let pct = (100.0 * 0.1_f64.powi(n)).clamp(1.0, 100.0);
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
            let rows_est = table_row_estimate(table, ctx.view).to_string();
            let filtered = filtered_pct(filter.as_ref());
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
            let filtered = filtered_pct(remaining_filter.as_ref());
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
            let rows_est = (keys.len() as u64).min(table_rows).max(1).to_string();
            let filtered = filtered_pct(remaining_filter.as_ref());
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
            let rows_est = ((table_rows as f64 * 0.25).round() as u64)
                .max(1)
                .min(table_rows)
                .to_string();
            let filtered = filtered_pct(remaining_filter.as_ref());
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
            range_source,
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
            let rows_est =
                estimate_range_rows(table, key_schema, range_source, *covering, ctx.view)
                    .to_string();
            let filtered = filtered_pct(remaining_filter.as_ref());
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

        PhysicalPlan::HashAggregate { input, .. } => {
            let pushed = push_extra(extra, "Using temporary");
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
            ..
        }
        | PhysicalPlan::Delete {
            table,
            filter,
            key_value,
            multi_keys,
            index_scan,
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
            let filtered = filtered_pct(filter.as_ref());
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

        PhysicalPlan::Explain { inner } => {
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

        PhysicalPlan::Window { input, .. } => {
            collect_explain_rows(input, ctx, rows, extra);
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
