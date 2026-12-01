//! EXPLAIN executor — produces MySQL-format EXPLAIN output
//!
//! Walks the physical plan tree and produces rows matching MySQL's 12-column
//! EXPLAIN format: id, select_type, table, partitions, type, possible_keys,
//! key, key_len, ref, rows, filtered, Extra.

use async_trait::async_trait;

use crate::planner::physical::PhysicalPlan;

use super::datum::Datum;
use super::error::ExecutorResult;
use super::row::Row;
use super::Executor;

pub struct ExplainExecutor {
    inner: PhysicalPlan,
    rows: Vec<Row>,
    cursor: usize,
}

impl ExplainExecutor {
    pub fn new(inner: PhysicalPlan) -> Self {
        Self {
            inner,
            rows: Vec::new(),
            cursor: 0,
        }
    }
}

#[async_trait]
impl Executor for ExplainExecutor {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.rows = walk_plan(&self.inner);
        if self.rows.is_empty() {
            // Expression-only queries (e.g., SELECT 1) get a single row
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
/// "NULL" string is converted to Datum::Null, everything else to Datum::String.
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

/// Walk the physical plan tree and produce MySQL-format EXPLAIN rows.
fn walk_plan(plan: &PhysicalPlan) -> Vec<Row> {
    let mut rows = Vec::new();
    let mut extra_parts: Vec<String> = Vec::new();
    collect_explain_rows(plan, &mut rows, &mut extra_parts);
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

fn collect_explain_rows(plan: &PhysicalPlan, rows: &mut Vec<Row>, extra: &mut Vec<String>) {
    match plan {
        PhysicalPlan::TableScan { table, filter, .. } => {
            let mut e = extra.clone();
            if filter.is_some() {
                push_extra(&mut e, "Using where");
            }
            let filtered = if filter.is_some() { "10.00" } else { "100.00" };
            rows.push(make_explain_row([
                "1",
                "SIMPLE",
                &table.table,
                "NULL",
                "ALL",
                "NULL",
                "NULL",
                "NULL",
                "NULL",
                "1000",
                filtered,
                &extra_str(&e),
            ]));
        }

        PhysicalPlan::PointGet {
            table,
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
            let filtered = if remaining_filter.is_some() {
                "10.00"
            } else {
                "100.00"
            };
            rows.push(make_explain_row([
                "1",
                "SIMPLE",
                &table.table,
                "NULL",
                "const",
                index_name,
                index_name,
                "NULL",
                "const",
                "1",
                filtered,
                &extra_str(&e),
            ]));
        }

        PhysicalPlan::MultiGet {
            table,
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
            let rows_est = keys.len().max(1).to_string();
            let filtered = if remaining_filter.is_some() {
                "10.00"
            } else {
                "100.00"
            };
            rows.push(make_explain_row([
                "1",
                "SIMPLE",
                &table.table,
                "NULL",
                "range",
                index_name,
                index_name,
                "NULL",
                "NULL",
                &rows_est,
                filtered,
                &extra_str(&e),
            ]));
        }

        PhysicalPlan::RangeScan {
            table,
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
            let filtered = if remaining_filter.is_some() {
                "10.00"
            } else {
                "100.00"
            };
            rows.push(make_explain_row([
                "1",
                "SIMPLE",
                &table.table,
                "NULL",
                "range",
                index_name,
                index_name,
                "NULL",
                "NULL",
                "100",
                filtered,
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
            let is_ref = range_source.as_static().is_some_and(|rs| {
                rs.spans.len() == 1
                    && !rs.spans[0].prefix_eq.is_empty()
                    && rs.spans[0].tail.is_none()
            });
            let access_type = if is_ref { "ref" } else { "range" };
            let rows_est = (range_source.span_count_hint().max(1) * 10).to_string();
            let filtered = if remaining_filter.is_some() {
                "10.00"
            } else {
                "100.00"
            };
            rows.push(make_explain_row([
                "1",
                "SIMPLE",
                &table.table,
                "NULL",
                access_type,
                &key_schema.index_name,
                &key_schema.index_name,
                "NULL",
                if is_ref { "const" } else { "NULL" },
                &rows_est,
                filtered,
                &es,
            ]));
        }

        PhysicalPlan::Empty { .. } => {
            rows.push(make_explain_row([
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
                "Impossible WHERE",
            ]));
        }

        PhysicalPlan::Filter { input, .. } => {
            let pushed = push_extra(extra, "Using where");
            collect_explain_rows(input, rows, extra);
            if pushed {
                extra.pop();
            }
        }

        PhysicalPlan::Project { input, .. } => {
            collect_explain_rows(input, rows, extra);
        }

        PhysicalPlan::Sort { input, .. } => {
            let pushed = push_extra(extra, "Using filesort");
            collect_explain_rows(input, rows, extra);
            if pushed {
                extra.pop();
            }
        }

        PhysicalPlan::Limit { input, .. } => {
            collect_explain_rows(input, rows, extra);
        }

        PhysicalPlan::HashDistinct { input } => {
            let pushed = push_extra(extra, "Using temporary");
            collect_explain_rows(input, rows, extra);
            if pushed {
                extra.pop();
            }
        }

        PhysicalPlan::HashAggregate { input, .. } => {
            let pushed = push_extra(extra, "Using temporary");
            collect_explain_rows(input, rows, extra);
            if pushed {
                extra.pop();
            }
        }

        PhysicalPlan::NestedLoopJoin { left, right, .. }
        | PhysicalPlan::HashJoin { left, right, .. } => {
            collect_explain_rows(left, rows, extra);
            collect_explain_rows(right, rows, extra);
        }

        PhysicalPlan::SingleRow => {
            rows.push(make_explain_row([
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

        PhysicalPlan::Materialize { input } => {
            collect_explain_rows(input, rows, extra);
        }

        PhysicalPlan::Insert { table, .. } | PhysicalPlan::InsertSelect { table, .. } => {
            rows.push(make_explain_row([
                "1",
                "SIMPLE",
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
            let mut e = Vec::new();
            let (access_type, key, rows_est) = if key_value.is_some() {
                ("range", "PRIMARY", "1".to_string())
            } else if !multi_keys.is_empty() {
                ("range", "PRIMARY", multi_keys.len().to_string())
            } else if let Some(scan) = index_scan {
                let is_ref = scan.range_source.as_static().is_some_and(|rs| {
                    rs.spans.len() == 1
                        && !rs.spans[0].prefix_eq.is_empty()
                        && rs.spans[0].tail.is_none()
                });
                let ty = if is_ref {
                    if scan.schema.unique
                        && scan
                            .range_source
                            .as_static()
                            .is_some_and(|rs| rs.spans[0].prefix_eq.len() == scan.schema.len())
                    {
                        "const"
                    } else {
                        "ref"
                    }
                } else {
                    "range"
                };
                (ty, scan.schema.index_name.as_str(), "10".to_string())
            } else {
                ("ALL", "NULL", "NULL".to_string())
            };
            if filter.is_some() {
                push_extra(&mut e, "Using where");
            }
            rows.push(make_explain_row([
                "1",
                "SIMPLE",
                &table.table,
                "NULL",
                access_type,
                key,
                key,
                "NULL",
                "NULL",
                &rows_est,
                "100.00",
                &extra_str(&e),
            ]));
        }

        PhysicalPlan::Explain { inner } => {
            collect_explain_rows(inner, rows, extra);
        }

        PhysicalPlan::Union { left, right, .. } => {
            collect_explain_rows(left, rows, extra);
            collect_explain_rows(right, rows, extra);
        }

        PhysicalPlan::Window { input, .. } => {
            collect_explain_rows(input, rows, extra);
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
