//! EXPLAIN output formatting
//!
//! Formats query plans for display to users.

use std::fmt::Write;

use crate::planner::physical::PhysicalPlan;

/// Format a physical plan for EXPLAIN output
pub struct ExplainOutput;

impl ExplainOutput {
    /// Format a physical plan as a string
    pub fn format(plan: &PhysicalPlan) -> String {
        let mut output = String::new();
        Self::format_node(plan, 0, &mut output);
        output
    }

    fn format_node(plan: &PhysicalPlan, indent: usize, out: &mut String) {
        let prefix = "  ".repeat(indent);

        match plan {
            PhysicalPlan::TableScan {
                table,
                columns,
                filter,
                ..
            } => {
                let col_names: Vec<_> = columns.iter().map(|c| c.name.as_str()).collect();
                writeln!(
                    out,
                    "{}TableScan: {} [{}]",
                    prefix,
                    table,
                    col_names.join(", ")
                )
                .unwrap();
                if let Some(f) = filter {
                    writeln!(out, "{}  filter: {:?}", prefix, f).unwrap();
                }
            }

            PhysicalPlan::PointGet {
                table,
                columns,
                index_name,
                key_value,
                remaining_filter,
                ..
            } => {
                let col_names: Vec<_> = columns.iter().map(|c| c.name.as_str()).collect();
                writeln!(
                    out,
                    "{}PointGet: {} ({}) [{}] key={:?}",
                    prefix,
                    table,
                    index_name,
                    col_names.join(", "),
                    key_value,
                )
                .unwrap();
                if let Some(f) = remaining_filter {
                    writeln!(out, "{}  remaining_filter: {:?}", prefix, f).unwrap();
                }
            }

            PhysicalPlan::MultiGet {
                table,
                columns,
                index_name,
                keys,
                remaining_filter,
                ..
            } => {
                let col_names: Vec<_> = columns.iter().map(|c| c.name.as_str()).collect();
                writeln!(
                    out,
                    "{}MultiGet: {} ({}) [{}] ({} keys)",
                    prefix,
                    table,
                    index_name,
                    col_names.join(", "),
                    keys.len(),
                )
                .unwrap();
                if let Some(f) = remaining_filter {
                    writeln!(out, "{}  remaining_filter: {:?}", prefix, f).unwrap();
                }
            }

            PhysicalPlan::RangeScan {
                table,
                columns,
                index_name,
                reverse,
                start_key,
                end_key,
                inclusive_start,
                inclusive_end,
                remaining_filter,
                ..
            } => {
                let col_names: Vec<_> = columns.iter().map(|c| c.name.as_str()).collect();
                let start_bound = if *inclusive_start { "[" } else { "(" };
                let end_bound = if *inclusive_end { "]" } else { ")" };
                let dir = if *reverse { " reverse" } else { "" };
                writeln!(
                    out,
                    "{}RangeScan: {} ({}{}) [{}] {}{:?}, {:?}{}",
                    prefix,
                    table,
                    index_name,
                    dir,
                    col_names.join(", "),
                    start_bound,
                    start_key,
                    end_key,
                    end_bound,
                )
                .unwrap();
                if let Some(f) = remaining_filter {
                    writeln!(out, "{}  remaining_filter: {:?}", prefix, f).unwrap();
                }
            }

            PhysicalPlan::MultiRange {
                table,
                columns,
                key_schema,
                reverse,
                range_source,
                remaining_filter,
                ..
            } => {
                let col_names: Vec<_> = columns.iter().map(|c| c.name.as_str()).collect();
                let dir = if *reverse { " reverse" } else { "" };
                writeln!(
                    out,
                    "{}MultiRange: {} ({}{}) [{}] ({} spans)",
                    prefix,
                    table,
                    key_schema.index_name,
                    dir,
                    col_names.join(", "),
                    range_source.span_count_hint(),
                )
                .unwrap();
                if let Some(f) = remaining_filter {
                    writeln!(out, "{}  remaining_filter: {:?}", prefix, f).unwrap();
                }
            }

            PhysicalPlan::Empty { .. } => {
                writeln!(out, "{}Empty (Impossible WHERE)", prefix).unwrap();
            }

            PhysicalPlan::Filter { input, predicate } => {
                writeln!(out, "{}Filter: {:?}", prefix, predicate).unwrap();
                Self::format_node(input, indent + 1, out);
            }

            PhysicalPlan::Project { input, expressions } => {
                let aliases: Vec<_> = expressions.iter().map(|(_, a)| a.as_str()).collect();
                writeln!(out, "{}Project: [{}]", prefix, aliases.join(", ")).unwrap();
                Self::format_node(input, indent + 1, out);
            }

            PhysicalPlan::NestedLoopJoin {
                left,
                right,
                join_type,
                condition,
            } => {
                writeln!(out, "{}NestedLoopJoin: {:?}", prefix, join_type).unwrap();
                if let Some(cond) = condition {
                    writeln!(out, "{}  condition: {:?}", prefix, cond).unwrap();
                }
                writeln!(out, "{}  left:", prefix).unwrap();
                Self::format_node(left, indent + 2, out);
                writeln!(out, "{}  right:", prefix).unwrap();
                Self::format_node(right, indent + 2, out);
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
                let keys: Vec<_> = left_keys
                    .iter()
                    .zip(right_keys.iter())
                    .map(|(l, r)| format!("L{} = R{}", l, r))
                    .collect();
                writeln!(
                    out,
                    "{}HashJoin: {:?} on [{}]",
                    prefix,
                    join_type,
                    keys.join(", ")
                )
                .unwrap();
                if let Some(cond) = condition {
                    writeln!(out, "{}  remaining: {:?}", prefix, cond).unwrap();
                }
                writeln!(out, "{}  left:", prefix).unwrap();
                Self::format_node(left, indent + 2, out);
                writeln!(out, "{}  right:", prefix).unwrap();
                Self::format_node(right, indent + 2, out);
            }

            PhysicalPlan::HashAggregate {
                input,
                group_by,
                aggregates,
                with_rollup,
            } => {
                let agg_names: Vec<_> = aggregates.iter().map(|(a, _)| a.name.as_str()).collect();
                if *with_rollup {
                    writeln!(out, "{}HashAggregate (WITH ROLLUP)", prefix).unwrap();
                } else {
                    writeln!(out, "{}HashAggregate", prefix).unwrap();
                }
                if !group_by.is_empty() {
                    writeln!(out, "{}  group by: {} expressions", prefix, group_by.len()).unwrap();
                }
                if !aggregates.is_empty() {
                    writeln!(out, "{}  aggregates: [{}]", prefix, agg_names.join(", ")).unwrap();
                }
                Self::format_node(input, indent + 1, out);
            }

            PhysicalPlan::Sort {
                input,
                order_by,
                limit,
            } => {
                let dirs: Vec<_> = order_by
                    .iter()
                    .map(|(_, asc)| if *asc { "ASC" } else { "DESC" })
                    .collect();
                if let Some(k) = limit {
                    writeln!(out, "{}Sort (top-k={}): [{}]", prefix, k, dirs.join(", ")).unwrap();
                } else {
                    writeln!(out, "{}Sort: [{}]", prefix, dirs.join(", ")).unwrap();
                }
                Self::format_node(input, indent + 1, out);
            }

            PhysicalPlan::Limit {
                input,
                limit,
                offset,
            } => {
                let mut parts = Vec::new();
                if let Some(l) = limit {
                    parts.push(format!("limit={}", l));
                }
                if let Some(o) = offset {
                    parts.push(format!("offset={}", o));
                }
                writeln!(out, "{}Limit: {}", prefix, parts.join(", ")).unwrap();
                Self::format_node(input, indent + 1, out);
            }

            PhysicalPlan::HashDistinct { input } => {
                writeln!(out, "{}HashDistinct", prefix).unwrap();
                Self::format_node(input, indent + 1, out);
            }

            PhysicalPlan::Union {
                left,
                right,
                op,
                all,
            } => {
                let label = match (op, *all) {
                    (crate::planner::logical::SetOpKind::Union, true) => "UNION ALL",
                    (crate::planner::logical::SetOpKind::Union, false) => "UNION",
                    (crate::planner::logical::SetOpKind::Intersect, true) => "INTERSECT ALL",
                    (crate::planner::logical::SetOpKind::Intersect, false) => "INTERSECT",
                    (crate::planner::logical::SetOpKind::Except, true) => "EXCEPT ALL",
                    (crate::planner::logical::SetOpKind::Except, false) => "EXCEPT",
                };
                writeln!(out, "{}{}", prefix, label).unwrap();
                Self::format_node(left, indent + 1, out);
                Self::format_node(right, indent + 1, out);
            }

            PhysicalPlan::RecursiveCte {
                name,
                seed,
                recursive,
                all,
                ..
            } => {
                let op = if *all { "UNION ALL" } else { "UNION" };
                writeln!(out, "{}RecursiveCte ({}, {})", prefix, name, op).unwrap();
                Self::format_node(seed, indent + 1, out);
                Self::format_node(recursive, indent + 1, out);
            }

            PhysicalPlan::CteWorkTable { name, .. } => {
                writeln!(out, "{}CteWorkTable ({})", prefix, name).unwrap();
            }

            PhysicalPlan::SingleRow => {
                writeln!(out, "{}SingleRow (TABLE_DEE)", prefix).unwrap();
            }

            PhysicalPlan::JsonTable { table, .. } => {
                writeln!(out, "{}JsonTable ({})", prefix, table.alias).unwrap();
            }

            PhysicalPlan::JsonTableJoin {
                left,
                table,
                join_type,
                ..
            } => {
                writeln!(
                    out,
                    "{}JsonTableJoin ({:?}, {})",
                    prefix, join_type, table.alias
                )
                .unwrap();
                Self::format_node(left, indent + 1, out);
            }

            PhysicalPlan::Insert { table, values, .. } => {
                writeln!(out, "{}Insert: {} ({} rows)", prefix, table, values.len()).unwrap();
            }

            PhysicalPlan::InsertSelect { table, source, .. } => {
                writeln!(out, "{}InsertSelect: {}", prefix, table).unwrap();
                Self::format_node(source, indent + 1, out);
            }

            PhysicalPlan::Update {
                table,
                filter,
                index_scan,
                ..
            } => {
                writeln!(out, "{}Update: {}", prefix, table).unwrap();
                if let Some(scan) = index_scan {
                    writeln!(out, "{}  index: {}", prefix, scan.schema.index_name).unwrap();
                }
                if let Some(f) = filter {
                    writeln!(out, "{}  filter: {:?}", prefix, f).unwrap();
                }
            }

            PhysicalPlan::Delete {
                table,
                filter,
                index_scan,
                ..
            } => {
                writeln!(out, "{}Delete: {}", prefix, table).unwrap();
                if let Some(scan) = index_scan {
                    writeln!(out, "{}  index: {}", prefix, scan.schema.index_name).unwrap();
                }
                if let Some(f) = filter {
                    writeln!(out, "{}  filter: {:?}", prefix, f).unwrap();
                }
            }

            PhysicalPlan::MultiDelete {
                source, targets, ..
            } => {
                let names: Vec<String> = targets.iter().map(|t| t.table.to_string()).collect();
                writeln!(out, "{}MultiDelete: {}", prefix, names.join(", ")).unwrap();
                Self::format_node(source, indent + 1, out);
            }

            PhysicalPlan::MultiUpdate {
                source, targets, ..
            } => {
                let names: Vec<String> = targets.iter().map(|t| t.table.to_string()).collect();
                writeln!(out, "{}MultiUpdate: {}", prefix, names.join(", ")).unwrap();
                Self::format_node(source, indent + 1, out);
            }

            PhysicalPlan::CreateTable { name, .. } => {
                writeln!(out, "{}CreateTable: {}", prefix, name).unwrap();
            }
            PhysicalPlan::CreateTableAs { name, source, .. } => {
                writeln!(out, "{}CreateTableAs: {}", prefix, name).unwrap();
                Self::format_node(source, indent + 1, out);
            }
            PhysicalPlan::AlterTable { table, .. } => {
                writeln!(out, "{}AlterTable: {}", prefix, table).unwrap();
            }
            PhysicalPlan::RenameTable { pairs } => {
                let desc = pairs
                    .iter()
                    .map(|(old, new)| format!("{old} TO {new}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(out, "{}RenameTable: {}", prefix, desc).unwrap();
            }

            PhysicalPlan::DropTable { name, .. } => {
                writeln!(out, "{}DropTable: {}", prefix, name).unwrap();
            }

            PhysicalPlan::DropMultipleTables { names, .. } => {
                let names: Vec<String> = names.iter().map(ToString::to_string).collect();
                writeln!(out, "{}DropMultipleTables: {}", prefix, names.join(", ")).unwrap();
            }

            PhysicalPlan::TruncateTable { table } => {
                writeln!(out, "{}TruncateTable: {}", prefix, table).unwrap();
            }

            PhysicalPlan::CreateIndex { table, spec, .. } => {
                let idx_name = spec.name.as_deref().unwrap_or("");
                writeln!(out, "{}CreateIndex: {} on {}", prefix, idx_name, table).unwrap();
            }

            PhysicalPlan::DropIndex { name, table, .. } => {
                if let Some(table) = table {
                    writeln!(out, "{}DropIndex: {} on {}", prefix, name, table).unwrap();
                } else {
                    writeln!(out, "{}DropIndex: {}", prefix, name).unwrap();
                }
            }
            PhysicalPlan::Materialize { input } => {
                writeln!(out, "{}Materialize", prefix).unwrap();
                Self::format_node(input, indent + 1, out);
            }
            PhysicalPlan::CreateView { name, .. } => {
                writeln!(out, "{}CreateView: {}", prefix, name).unwrap();
            }
            PhysicalPlan::DropView { name, .. } => {
                writeln!(out, "{}DropView: {}", prefix, name).unwrap();
            }

            PhysicalPlan::CreateUser { username, host, .. } => {
                writeln!(out, "{}CreateUser: {}@{}", prefix, username, host.as_str()).unwrap();
            }

            PhysicalPlan::DropUser { username, host, .. } => {
                writeln!(out, "{}DropUser: {}@{}", prefix, username, host.as_str()).unwrap();
            }

            PhysicalPlan::AlterUser { username, host, .. } => {
                writeln!(out, "{}AlterUser: {}@{}", prefix, username, host.as_str()).unwrap();
            }

            PhysicalPlan::SetPassword { username, host, .. } => {
                writeln!(out, "{}SetPassword: {}@{}", prefix, username, host.as_str()).unwrap();
            }

            PhysicalPlan::Grant {
                grantee,
                grantee_host,
                ..
            } => {
                writeln!(
                    out,
                    "{}Grant: to {}@{}",
                    prefix,
                    grantee,
                    grantee_host.as_str()
                )
                .unwrap();
            }

            PhysicalPlan::Revoke {
                grantee,
                grantee_host,
                ..
            } => {
                writeln!(
                    out,
                    "{}Revoke: from {}@{}",
                    prefix,
                    grantee,
                    grantee_host.as_str()
                )
                .unwrap();
            }

            PhysicalPlan::ShowGrants { for_user } => {
                if let Some((user, host)) = for_user {
                    writeln!(out, "{}ShowGrants: for {}@{}", prefix, user, host.as_str()).unwrap();
                } else {
                    writeln!(out, "{}ShowGrants: for current user", prefix).unwrap();
                }
            }
            PhysicalPlan::ShowIndex { table } => {
                writeln!(out, "{}ShowIndex: {}", prefix, table).unwrap();
            }
            PhysicalPlan::ShowCreateTable { table, .. } => {
                writeln!(out, "{}ShowCreateTable: {}", prefix, table).unwrap();
            }

            PhysicalPlan::CreateDatabase {
                name,
                if_not_exists,
                ..
            } => {
                writeln!(
                    out,
                    "{}CreateDatabase: {} (if_not_exists={})",
                    prefix, name, if_not_exists
                )
                .unwrap();
            }

            PhysicalPlan::AlterDatabase { name, collation } => {
                writeln!(
                    out,
                    "{}AlterDatabase: {} (collation={})",
                    prefix, name, collation
                )
                .unwrap();
            }

            PhysicalPlan::DropDatabase { name, if_exists } => {
                writeln!(
                    out,
                    "{}DropDatabase: {} (if_exists={})",
                    prefix, name, if_exists
                )
                .unwrap();
            }

            PhysicalPlan::AnalyzeTable { tables } => {
                let list = tables
                    .iter()
                    .map(|t| t.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(out, "{}AnalyzeTable: {}", prefix, list).unwrap();
            }
            PhysicalPlan::CheckTable { tables } => {
                let list = tables
                    .iter()
                    .map(|t| t.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                writeln!(out, "{}CheckTable: {}", prefix, list).unwrap();
            }

            PhysicalPlan::Window { input, .. } => {
                writeln!(out, "{}Window", prefix).unwrap();
                Self::format_node(input, indent + 1, out);
            }

            PhysicalPlan::Explain { inner, .. } => {
                writeln!(out, "{}Explain:", prefix).unwrap();
                Self::format_node(inner, indent + 1, out);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::logical::LogicalPlanBuilder;
    use crate::planner::optimizer::Optimizer;
    use crate::planner::physical::PhysicalPlanner;
    use crate::planner::test_utils::test_catalog;
    use crate::sql::{Parser, Resolver, TypeChecker};

    #[test]
    fn test_explain_simple_select() {
        let catalog = test_catalog();
        let sql = "SELECT id, name FROM users WHERE age > 18";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let logical = LogicalPlanBuilder::build(resolved).unwrap();
        let optimized = Optimizer::new().optimize(logical);
        let physical = PhysicalPlanner::plan(optimized, &catalog).unwrap();

        let explain = ExplainOutput::format(&physical);
        assert!(explain.contains("Project"));
        assert!(explain.contains("TableScan"));
        assert!(explain.contains("users"));
    }

    #[test]
    fn test_explain_with_limit() {
        let catalog = test_catalog();
        let sql = "SELECT * FROM users LIMIT 10";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let logical = LogicalPlanBuilder::build(resolved).unwrap();
        let optimized = Optimizer::new().optimize(logical);
        let physical = PhysicalPlanner::plan(optimized, &catalog).unwrap();

        let explain = ExplainOutput::format(&physical);
        assert!(explain.contains("Limit"));
        assert!(explain.contains("limit=10"));
    }
}
