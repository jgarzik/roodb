//! Logical plan builder
//!
//! Converts resolved SQL statements into logical query plans.

use super::{
    BinaryOp, JoinType, Literal, ResolvedColumn, ResolvedExpr, ResolvedQuery, ResolvedSelect,
    ResolvedSelectItem, ResolvedStatement, ResolvedTableRef, ResolvedUnion, UnaryOp,
    WindowFuncDesc,
};
use crate::catalog::DataType;

use super::expr::{AggregateFunc, OutputColumn};
use super::LogicalPlan;
use crate::planner::error::PlannerResult;

/// Internal aggregate function name used to capture the first row's value of a
/// non-grouped column (when `ONLY_FULL_GROUP_BY` is disabled or the column is
/// functionally dependent on `GROUP BY`).
pub(crate) const FIRST_ROW_AGG: &str = "__FIRST_ROW";

/// Builder for logical query plans
pub struct LogicalPlanBuilder;

impl LogicalPlanBuilder {
    /// Build a logical plan from a resolved statement
    pub fn build(stmt: ResolvedStatement) -> PlannerResult<LogicalPlan> {
        match stmt {
            ResolvedStatement::Select(select) => Self::build_select(select),
            ResolvedStatement::Union(u) => Self::build_union(u),
            ResolvedStatement::Insert {
                table,
                columns,
                values,
                ignore,
                replace,
                on_duplicate,
                view_checks,
                ..
            } => Ok(LogicalPlan::Insert {
                table,
                columns,
                values,
                ignore,
                replace,
                on_duplicate,
                view_checks,
            }),
            ResolvedStatement::InsertSelect {
                table,
                columns,
                source,
                column_map,
                ignore,
                replace,
                on_duplicate,
                view_checks,
                ..
            } => {
                let source_plan = Self::build(*source)?;
                Ok(LogicalPlan::InsertSelect {
                    table,
                    columns,
                    source: Box::new(source_plan),
                    column_map,
                    ignore,
                    replace,
                    on_duplicate,
                    view_checks,
                })
            }
            ResolvedStatement::Update {
                table,
                assignments,
                filter,
                order_by,
                limit,
                index_hints,
                ignore,
                view_checks,
                ..
            } => {
                let assigns = assignments
                    .into_iter()
                    .map(|a| (a.column, a.value))
                    .collect();
                Ok(LogicalPlan::Update {
                    table,
                    assignments: assigns,
                    filter,
                    order_by,
                    limit,
                    index_hints,
                    ignore,
                    view_checks,
                })
            }
            ResolvedStatement::Delete {
                table,
                filter,
                order_by,
                limit,
                index_hints,
                ignore,
                ..
            } => Ok(LogicalPlan::Delete {
                table,
                filter,
                order_by,
                limit,
                index_hints,
                ignore,
            }),
            ResolvedStatement::MultiDelete {
                source,
                targets,
                non_target_tables,
                ignore,
            } => {
                let source_plan = Self::build_select_source(&source)?;
                Ok(LogicalPlan::MultiDelete {
                    source: Box::new(source_plan),
                    targets,
                    non_target_tables,
                    ignore,
                })
            }
            ResolvedStatement::MultiUpdate {
                source,
                targets,
                assign_order,
                non_target_tables,
                ignore,
            } => {
                let source_plan = Self::build_select_source(&source)?;
                Ok(LogicalPlan::MultiUpdate {
                    source: Box::new(source_plan),
                    targets,
                    assign_order,
                    non_target_tables,
                    ignore,
                })
            }
            ResolvedStatement::CreateTable {
                name,
                columns,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation,
                comment,
            } => Ok(LogicalPlan::CreateTable {
                name,
                columns,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation,
                comment,
            }),
            ResolvedStatement::CreateTableAs {
                name,
                columns,
                constraints,
                indexes,
                foreign_keys,
                check_constraints,
                auto_increment,
                if_not_exists,
                default_collation,
                comment,
                source,
            } => {
                let source_plan = Self::build(*source)?;
                Ok(LogicalPlan::CreateTableAs {
                    name,
                    columns,
                    constraints,
                    indexes,
                    foreign_keys,
                    check_constraints,
                    auto_increment,
                    if_not_exists,
                    default_collation,
                    comment,
                    source: Box::new(source_plan),
                })
            }
            ResolvedStatement::AlterTable {
                table,
                ops,
                algorithm,
                lock,
            } => Ok(LogicalPlan::AlterTable {
                table,
                ops,
                algorithm,
                lock,
            }),
            ResolvedStatement::RenameTable { pairs } => Ok(LogicalPlan::RenameTable { pairs }),
            ResolvedStatement::DropTable {
                name,
                if_exists,
                temporary,
            } => Ok(LogicalPlan::DropTable {
                name,
                if_exists,
                temporary,
            }),
            ResolvedStatement::TruncateTable { table } => Ok(LogicalPlan::TruncateTable { table }),
            ResolvedStatement::CreateView {
                name,
                query_sql,
                or_replace,
            } => Ok(LogicalPlan::CreateView {
                name,
                query_sql,
                or_replace,
            }),
            ResolvedStatement::DropView { name, if_exists } => {
                Ok(LogicalPlan::DropView { name, if_exists })
            }
            // Multi-table DROP: plan as first table, remaining handled by executor
            ResolvedStatement::DropMultipleTables {
                names,
                if_exists,
                temporary,
            } => Ok(LogicalPlan::DropMultipleTables {
                names,
                if_exists,
                temporary,
            }),
            ResolvedStatement::CreateIndex {
                table,
                spec,
                algorithm,
                lock,
            } => Ok(LogicalPlan::CreateIndex {
                table,
                spec,
                algorithm,
                lock,
            }),
            ResolvedStatement::DropIndex {
                name,
                table,
                algorithm,
                lock,
            } => Ok(LogicalPlan::DropIndex {
                name,
                table,
                algorithm,
                lock,
            }),

            // Auth statements - passthrough to logical plan
            ResolvedStatement::CreateUser {
                username,
                host,
                password,
                if_not_exists,
            } => Ok(LogicalPlan::CreateUser {
                username,
                host,
                password,
                if_not_exists,
            }),
            ResolvedStatement::DropUser {
                username,
                host,
                if_exists,
            } => Ok(LogicalPlan::DropUser {
                username,
                host,
                if_exists,
            }),
            ResolvedStatement::AlterUser {
                username,
                host,
                password,
            } => Ok(LogicalPlan::AlterUser {
                username,
                host,
                password,
            }),
            ResolvedStatement::SetPassword {
                username,
                host,
                password,
            } => Ok(LogicalPlan::SetPassword {
                username,
                host,
                password,
            }),
            ResolvedStatement::Grant {
                privileges,
                object,
                grantee,
                grantee_host,
                with_grant_option,
            } => Ok(LogicalPlan::Grant {
                privileges,
                object,
                grantee,
                grantee_host,
                with_grant_option,
            }),
            ResolvedStatement::Revoke {
                privileges,
                object,
                grantee,
                grantee_host,
            } => Ok(LogicalPlan::Revoke {
                privileges,
                object,
                grantee,
                grantee_host,
            }),
            ResolvedStatement::ShowGrants { for_user } => Ok(LogicalPlan::ShowGrants { for_user }),
            ResolvedStatement::ShowIndex { table } => Ok(LogicalPlan::ShowIndex { table }),
            ResolvedStatement::ShowCreateTable { table, is_view } => {
                Ok(LogicalPlan::ShowCreateTable { table, is_view })
            }

            ResolvedStatement::AnalyzeTable { tables } => Ok(LogicalPlan::AnalyzeTable { tables }),
            ResolvedStatement::CheckTable { tables } => Ok(LogicalPlan::CheckTable { tables }),

            ResolvedStatement::Explain { inner, format } => {
                let inner_plan = Self::build(*inner)?;
                Ok(LogicalPlan::Explain {
                    inner: Box::new(inner_plan),
                    format,
                })
            }

            // Database DDL - passthrough
            ResolvedStatement::CreateDatabase {
                name,
                if_not_exists,
                collation,
            } => Ok(LogicalPlan::CreateDatabase {
                name,
                if_not_exists,
                collation,
            }),
            ResolvedStatement::AlterDatabase { name, collation } => {
                Ok(LogicalPlan::AlterDatabase { name, collation })
            }
            ResolvedStatement::DropDatabase { name, if_exists } => {
                Ok(LogicalPlan::DropDatabase { name, if_exists })
            }
        }
    }

    /// Build the FROM + JOIN + WHERE driving plan shared by `SELECT` and
    /// join-driven multi-table `DELETE`/`UPDATE`.
    fn build_select_source(select: &ResolvedSelect) -> PlannerResult<LogicalPlan> {
        let mut plan = Self::build_from(&select.from)?;

        for join in &select.joins {
            let right = Self::build_table_source(&join.table)?;
            plan = LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(right),
                join_type: join.join_type,
                condition: join.condition.clone(),
            };
        }

        if let Some(ref filter) = select.filter {
            plan = LogicalPlan::Filter {
                input: Box::new(plan),
                predicate: filter.clone(),
            };
        }

        Ok(plan)
    }

    /// Build logical plan for SELECT statement
    fn build_select(mut select: ResolvedSelect) -> PlannerResult<LogicalPlan> {
        let mut plan = Self::build_select_source(&select)?;

        // 3. Apply GROUP BY / aggregates (`ANY_VALUE` alone does not collapse rows)
        let has_aggregates = Self::has_true_aggregates(&select.columns)
            || select
                .having
                .as_ref()
                .is_some_and(Self::expr_has_true_aggregate);
        let is_agg_query = !select.group_by.is_empty() || has_aggregates;
        let has_windows = Self::has_window_functions(&select.columns)
            || select
                .order_by
                .iter()
                .any(|item| Self::expr_has_window_function(&item.expr));
        let orig_columns_for_agg_order = if is_agg_query && has_windows {
            Some(select.columns.clone())
        } else {
            None
        };
        let mut agg_sorted_before_project = false;
        if is_agg_query {
            let mut all_aggs = Self::collect_all_aggregates(
                &select.group_by,
                &select.columns,
                select.having.as_ref(),
            );
            let sort_agg_before_project = !select.distinct && !select.order_by.is_empty();
            if has_windows || sort_agg_before_project {
                let next_idx = select.columns.len() + 1;
                for item in &select.order_by {
                    Self::collect_aggregates(&item.expr, next_idx, None, &mut all_aggs);
                    Self::collect_implicit_first_rows(&item.expr, &select.group_by, &mut all_aggs);
                }
            }

            plan = LogicalPlan::Aggregate {
                input: Box::new(plan),
                group_by: select.group_by.clone(),
                aggregates: all_aggs.clone(),
                with_rollup: select.with_rollup,
            };

            if let Some(ref having) = select.having {
                let transformed_having =
                    Self::rewrite_agg_refs(having, &select.group_by, &all_aggs);
                plan = LogicalPlan::Filter {
                    input: Box::new(plan),
                    predicate: transformed_having,
                };
            }

            if has_windows {
                // Keep plan at Aggregate (+ HAVING) so Window evaluates directly
                // over [group_by..., all_aggs...]. Rewrite aggregate/group refs
                // inside SELECT expressions (including inside window args/OVER)
                // and ORDER BY while preserving original column display names.
                for (idx, item) in select.columns.iter_mut().enumerate() {
                    match item {
                        ResolvedSelectItem::Expr { expr, alias } => {
                            if alias.is_none() {
                                *alias = Some(Self::expr_name(expr, idx));
                            }
                            *expr = Self::rewrite_agg_refs(expr, &select.group_by, &all_aggs);
                        }
                        ResolvedSelectItem::Columns(cols) => {
                            for col in cols.iter_mut() {
                                let rewritten = Self::rewrite_agg_refs(
                                    &ResolvedExpr::Column(col.clone()),
                                    &select.group_by,
                                    &all_aggs,
                                );
                                if let ResolvedExpr::Column(c) = rewritten {
                                    *col = c;
                                }
                            }
                        }
                    }
                }
                if !select.distinct {
                    for item in &mut select.order_by {
                        item.expr = Self::rewrite_agg_refs(&item.expr, &select.group_by, &all_aggs);
                    }
                }
            } else {
                // Sort over [group_by..., all_aggs...] before post-aggregate projection
                // when DISTINCT is absent so ORDER BY expressions such as `GROUPING(...)`
                // or aggregates omitted from the SELECT list are evaluated directly.
                if sort_agg_before_project {
                    let order_by: Vec<_> = select
                        .order_by
                        .iter()
                        .map(|item| {
                            (
                                Self::rewrite_agg_refs(&item.expr, &select.group_by, &all_aggs),
                                item.ascending,
                            )
                        })
                        .collect();
                    plan = LogicalPlan::Sort {
                        input: Box::new(plan),
                        order_by,
                    };
                    agg_sorted_before_project = true;
                }

                // After aggregation, apply LIMIT/OFFSET before post-aggregate projection
                // when there are no window functions, DISTINCT, or ORDER BY, so projection
                // expressions are not evaluated past LIMIT.
                let agg_limit_before_project = !select.distinct
                    && select.order_by.is_empty()
                    && (select.limit.is_some() || select.offset.is_some());
                if agg_limit_before_project {
                    plan = LogicalPlan::Limit {
                        input: Box::new(plan),
                        limit: select.limit,
                        offset: select.offset,
                    };
                }

                plan = Self::build_post_aggregate_project(
                    plan,
                    &select.columns,
                    &select.group_by,
                    &all_aggs,
                )?;
                if agg_limit_before_project {
                    return Ok(plan);
                }
            }
        } else if let Some(ref having) = select.having {
            // Non-aggregate SELECT with HAVING: aliases were already expanded by
            // `Resolver::resolve_expr_with_aliases`, so apply directly as a Filter.
            plan = LogicalPlan::Filter {
                input: Box::new(plan),
                predicate: having.clone(),
            };
        }

        // 4. Detect and apply window functions AFTER aggregation
        // This ensures aggregate results are available as column refs, and handles
        // both top-level window functions and window functions nested inside scalar
        // expressions (e.g. `ROUND(PERCENT_RANK() OVER (...), 4)`).
        if has_windows {
            let num_input_cols = plan.output_columns().len();
            let mut window_funcs = Vec::new();

            for (idx, item) in select.columns.iter_mut().enumerate() {
                if let ResolvedSelectItem::Expr { expr, alias } = item {
                    if Self::expr_has_window_function(expr) {
                        if alias.is_none() {
                            *alias = Some(Self::expr_name(expr, idx));
                        }
                        Self::extract_and_rewrite_window_funcs(
                            expr,
                            idx,
                            num_input_cols,
                            &mut window_funcs,
                        );
                    }
                }
            }
            if !is_agg_query || !select.distinct {
                for item in &mut select.order_by {
                    if Self::expr_has_window_function(&item.expr) {
                        Self::extract_and_rewrite_window_funcs(
                            &mut item.expr,
                            0,
                            num_input_cols,
                            &mut window_funcs,
                        );
                    }
                }
            }

            if !window_funcs.is_empty() {
                plan = LogicalPlan::Window {
                    input: Box::new(plan),
                    window_funcs,
                };
            }

            if is_agg_query {
                if !select.distinct && !select.order_by.is_empty() {
                    let order_by: Vec<_> = select
                        .order_by
                        .iter()
                        .map(|item| (item.expr.clone(), item.ascending))
                        .collect();
                    plan = LogicalPlan::Sort {
                        input: Box::new(plan),
                        order_by,
                    };
                    agg_sorted_before_project = true;
                }
                plan = Self::build_project(plan, &select.columns)?;
            }
        }

        if !is_agg_query {
            // 6. For non-aggregate queries: ORDER BY before Project
            if !select.order_by.is_empty() {
                let order_by: Vec<_> = select
                    .order_by
                    .iter()
                    .map(|item| (item.expr.clone(), item.ascending))
                    .collect();
                plan = LogicalPlan::Sort {
                    input: Box::new(plan),
                    order_by,
                };
            }

            // Without DISTINCT, apply LIMIT/OFFSET before Project so SELECT-list
            // expressions (e.g. `@x := @x + 1`, `SLEEP()`, errors) are never
            // evaluated for rows skipped by OFFSET or past LIMIT.
            if !select.distinct && (select.limit.is_some() || select.offset.is_some()) {
                plan = LogicalPlan::Limit {
                    input: Box::new(plan),
                    limit: select.limit,
                    offset: select.offset,
                };
                return Self::build_project(plan, &select.columns);
            }

            // Apply projection (SELECT list) — now with window exprs already rewritten
            plan = Self::build_project(plan, &select.columns)?;
        }

        // 5. Apply DISTINCT
        if select.distinct {
            plan = LogicalPlan::Distinct {
                input: Box::new(plan),
            };
        }

        // 6. Apply ORDER BY for aggregate queries (after projection)
        if !select.order_by.is_empty() && is_agg_query && !agg_sorted_before_project {
            let order_ref_cols = orig_columns_for_agg_order
                .as_deref()
                .unwrap_or(&select.columns);
            let transformed_order_by: Vec<_> = select
                .order_by
                .iter()
                .map(|item| {
                    let transformed_expr =
                        Self::transform_to_output_columns(&item.expr, order_ref_cols);
                    (transformed_expr, item.ascending)
                })
                .collect();
            plan = LogicalPlan::Sort {
                input: Box::new(plan),
                order_by: transformed_order_by,
            };
        }

        // 7. Apply LIMIT/OFFSET
        if select.limit.is_some() || select.offset.is_some() {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                limit: select.limit,
                offset: select.offset,
            };
        }

        Ok(plan)
    }

    /// Build scan nodes for FROM clause
    fn build_from(tables: &[ResolvedTableRef]) -> PlannerResult<LogicalPlan> {
        if tables.is_empty() {
            return Ok(LogicalPlan::SingleRow);
        }

        let mut plan = Self::build_table_source(&tables[0])?;

        for table in &tables[1..] {
            let right = Self::build_table_source(table)?;
            plan = LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(right),
                join_type: JoinType::Cross,
                condition: None,
            };
        }

        Ok(plan)
    }

    /// Build a logical plan from a resolved query (`SELECT` or `UNION`).
    pub fn build_query(query: ResolvedQuery) -> PlannerResult<LogicalPlan> {
        match query {
            ResolvedQuery::Select(select) => Self::build_select(*select),
            ResolvedQuery::Union(u) => Self::build_union(u),
            ResolvedQuery::RecursiveCte(r) => {
                let seed = Self::build_query(*r.seed)?;
                let recursive = Self::build_query(*r.recursive)?;
                let columns: Vec<OutputColumn> = r
                    .columns
                    .into_iter()
                    .enumerate()
                    .map(|(i, (name, data_type, nullable, collation))| OutputColumn {
                        id: i,
                        name,
                        data_type,
                        nullable,
                        collation,
                        type_meta: Default::default(),
                    })
                    .collect();
                Ok(LogicalPlan::RecursiveCte {
                    name: r.name,
                    seed: Box::new(seed),
                    recursive: Box::new(recursive),
                    all: r.all,
                    columns,
                })
            }
            ResolvedQuery::CteWorkTable { name, columns } => {
                let out_cols = columns
                    .into_iter()
                    .enumerate()
                    .map(|(i, (name, data_type, nullable, collation))| OutputColumn {
                        id: i,
                        name,
                        data_type,
                        nullable,
                        collation,
                        type_meta: Default::default(),
                    })
                    .collect();
                Ok(LogicalPlan::CteWorkTable {
                    name,
                    columns: out_cols,
                })
            }
        }
    }

    /// Build a logical plan from a resolved UNION with optional trailing ORDER BY and LIMIT/OFFSET.
    pub fn build_union(u: ResolvedUnion) -> PlannerResult<LogicalPlan> {
        let left_plan = Self::build_query(*u.left)?;
        let right_plan = Self::build_query(*u.right)?;
        let mut plan = LogicalPlan::Union {
            left: Box::new(left_plan),
            right: Box::new(right_plan),
            op: u.op,
            all: u.all,
        };
        if !u.order_by.is_empty() {
            let order_by = u
                .order_by
                .into_iter()
                .map(|item| (item.expr, item.ascending))
                .collect();
            plan = LogicalPlan::Sort {
                input: Box::new(plan),
                order_by,
            };
        }
        if u.limit.is_some() || u.offset.is_some() {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                limit: u.limit,
                offset: u.offset,
            };
        }
        Ok(plan)
    }

    /// Build a plan node for a single table source (physical table, derived table, or JSON_TABLE)
    fn build_table_source(table: &ResolvedTableRef) -> PlannerResult<LogicalPlan> {
        if let Some(jt) = &table.json_table {
            let metas = jt.flat_type_metas();
            let columns: Vec<OutputColumn> = table
                .columns
                .iter()
                .enumerate()
                .map(|(i, (name, data_type, nullable, collation))| OutputColumn {
                    id: i,
                    name: name.clone(),
                    data_type: data_type.clone(),
                    nullable: *nullable,
                    collation: *collation,
                    type_meta: metas.get(i).copied().unwrap_or_default(),
                })
                .collect();
            Ok(LogicalPlan::JsonTable {
                table: *jt.clone(),
                columns,
            })
        } else if let Some(inner_query) = &table.inner_query {
            let alias = table.alias.clone().unwrap_or_else(|| table.name.clone());
            let inner_plan = Self::build_query(*inner_query.clone())?;
            Ok(LogicalPlan::DerivedTable {
                input: Box::new(inner_plan),
                alias,
            })
        } else {
            Ok(Self::table_scan(table))
        }
    }

    /// Create a table scan node
    fn table_scan(table: &ResolvedTableRef) -> LogicalPlan {
        let mut columns: Vec<OutputColumn> = table
            .columns
            .iter()
            .enumerate()
            .map(|(i, (name, data_type, nullable, collation))| OutputColumn {
                id: i,
                name: name.clone(),
                data_type: data_type.clone(),
                nullable: *nullable,
                collation: *collation,
                type_meta: Default::default(),
            })
            .collect();

        if table.include_storage_key {
            columns.push(OutputColumn {
                id: columns.len(),
                name: "__roodb_key__".to_string(),
                data_type: DataType::Blob,
                nullable: true,
                collation: crate::collation::CollationId::Binary,
                type_meta: Default::default(),
            });
        }

        LogicalPlan::Scan {
            // A stored table by its catalog name; anything else (there is
            // nothing else that is scanned by name today) by the name the
            // query gave it.
            table: table
                .table
                .clone()
                .unwrap_or_else(|| crate::catalog::TableName::bare(table.name.clone())),
            columns,
            filter: None,
            index_hints: table.index_hints.clone(),
            include_storage_key: table.include_storage_key,
            scan_lock: table.scan_lock,
        }
    }

    /// Check if any SELECT item contains a window function (top-level or nested).
    fn has_window_functions(columns: &[ResolvedSelectItem]) -> bool {
        columns.iter().any(|item| match item {
            ResolvedSelectItem::Expr { expr, .. } => Self::expr_has_window_function(expr),
            ResolvedSelectItem::Columns(_) => false,
        })
    }

    /// Recursively check if an expression contains a `WindowFunction`.
    fn expr_has_window_function(expr: &ResolvedExpr) -> bool {
        match expr {
            ResolvedExpr::WindowFunction { .. } => true,
            ResolvedExpr::BinaryOp { left, right, .. } => {
                Self::expr_has_window_function(left) || Self::expr_has_window_function(right)
            }
            ResolvedExpr::UnaryOp { expr: inner, .. }
            | ResolvedExpr::IsNull { expr: inner, .. }
            | ResolvedExpr::Cast { expr: inner, .. }
            | ResolvedExpr::BooleanTest { expr: inner, .. }
            | ResolvedExpr::Collate { expr: inner, .. }
            | ResolvedExpr::InSubquery { expr: inner, .. }
            | ResolvedExpr::QuantifiedSubquery { expr: inner, .. } => {
                Self::expr_has_window_function(inner)
            }
            ResolvedExpr::Function { args, order_by, .. } => {
                args.iter().any(Self::expr_has_window_function)
                    || order_by
                        .iter()
                        .any(|(e, _)| Self::expr_has_window_function(e))
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                operand
                    .as_ref()
                    .is_some_and(|e| Self::expr_has_window_function(e))
                    || conditions.iter().any(Self::expr_has_window_function)
                    || results.iter().any(Self::expr_has_window_function)
                    || else_result
                        .as_ref()
                        .is_some_and(|e| Self::expr_has_window_function(e))
            }
            ResolvedExpr::InList {
                expr: inner, list, ..
            } => {
                Self::expr_has_window_function(inner)
                    || list.iter().any(Self::expr_has_window_function)
            }
            ResolvedExpr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                Self::expr_has_window_function(inner)
                    || Self::expr_has_window_function(low)
                    || Self::expr_has_window_function(high)
            }
            _ => false,
        }
    }

    /// Recursively extract every `WindowFunction` inside `expr`, appending each
    /// `WindowFuncDesc` to `window_funcs` and rewriting the node in-place to a
    /// column reference pointing at `num_input_cols + wf_idx`.
    fn extract_and_rewrite_window_funcs(
        expr: &mut ResolvedExpr,
        output_idx: usize,
        num_input_cols: usize,
        window_funcs: &mut Vec<WindowFuncDesc>,
    ) {
        if matches!(expr, ResolvedExpr::WindowFunction { .. }) {
            let col = expr.expr_collation(crate::collation::CollationId::DEFAULT);
            let ResolvedExpr::WindowFunction {
                name,
                args,
                partition_by,
                order_by,
                result_type,
                frame,
            } = expr
            else {
                unreachable!()
            };
            let dt = result_type.clone();
            let desc = WindowFuncDesc {
                output_idx,
                name: name.clone(),
                args: args.clone(),
                partition_by: partition_by.clone(),
                order_by: order_by.clone(),
                result_type: dt.clone(),
                frame: frame.as_deref().copied(),
            };
            let wf_idx = window_funcs
                .iter()
                .position(|existing| Self::window_funcs_equal(existing, &desc))
                .unwrap_or_else(|| {
                    let idx = window_funcs.len();
                    window_funcs.push(desc);
                    idx
                });
            *expr = ResolvedExpr::Column(ResolvedColumn {
                table: String::new(),
                name: format!("__window_{}", wf_idx),
                index: num_input_cols + wf_idx,
                data_type: dt,
                nullable: true,
                default_value: None,
                is_outer_ref: false,
                collation: col,
                type_meta: Default::default(),
                enum_set: None,
            });
            return;
        }
        match expr {
            ResolvedExpr::BinaryOp { left, right, .. } => {
                Self::extract_and_rewrite_window_funcs(
                    left,
                    output_idx,
                    num_input_cols,
                    window_funcs,
                );
                Self::extract_and_rewrite_window_funcs(
                    right,
                    output_idx,
                    num_input_cols,
                    window_funcs,
                );
            }
            ResolvedExpr::UnaryOp { expr: inner, .. }
            | ResolvedExpr::IsNull { expr: inner, .. }
            | ResolvedExpr::Cast { expr: inner, .. }
            | ResolvedExpr::BooleanTest { expr: inner, .. }
            | ResolvedExpr::Collate { expr: inner, .. }
            | ResolvedExpr::InSubquery { expr: inner, .. }
            | ResolvedExpr::QuantifiedSubquery { expr: inner, .. } => {
                Self::extract_and_rewrite_window_funcs(
                    inner,
                    output_idx,
                    num_input_cols,
                    window_funcs,
                );
            }
            ResolvedExpr::Function { args, order_by, .. } => {
                for arg in args {
                    Self::extract_and_rewrite_window_funcs(
                        arg,
                        output_idx,
                        num_input_cols,
                        window_funcs,
                    );
                }
                for (e, _) in order_by {
                    Self::extract_and_rewrite_window_funcs(
                        e,
                        output_idx,
                        num_input_cols,
                        window_funcs,
                    );
                }
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    Self::extract_and_rewrite_window_funcs(
                        op,
                        output_idx,
                        num_input_cols,
                        window_funcs,
                    );
                }
                for c in conditions {
                    Self::extract_and_rewrite_window_funcs(
                        c,
                        output_idx,
                        num_input_cols,
                        window_funcs,
                    );
                }
                for r in results {
                    Self::extract_and_rewrite_window_funcs(
                        r,
                        output_idx,
                        num_input_cols,
                        window_funcs,
                    );
                }
                if let Some(el) = else_result {
                    Self::extract_and_rewrite_window_funcs(
                        el,
                        output_idx,
                        num_input_cols,
                        window_funcs,
                    );
                }
            }
            ResolvedExpr::InList {
                expr: inner, list, ..
            } => {
                Self::extract_and_rewrite_window_funcs(
                    inner,
                    output_idx,
                    num_input_cols,
                    window_funcs,
                );
                for item in list {
                    Self::extract_and_rewrite_window_funcs(
                        item,
                        output_idx,
                        num_input_cols,
                        window_funcs,
                    );
                }
            }
            ResolvedExpr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                Self::extract_and_rewrite_window_funcs(
                    inner,
                    output_idx,
                    num_input_cols,
                    window_funcs,
                );
                Self::extract_and_rewrite_window_funcs(
                    low,
                    output_idx,
                    num_input_cols,
                    window_funcs,
                );
                Self::extract_and_rewrite_window_funcs(
                    high,
                    output_idx,
                    num_input_cols,
                    window_funcs,
                );
            }
            _ => {}
        }
    }

    fn window_funcs_equal(a: &WindowFuncDesc, b: &WindowFuncDesc) -> bool {
        a.name == b.name
            && a.frame == b.frame
            && a.args.len() == b.args.len()
            && a.args
                .iter()
                .zip(b.args.iter())
                .all(|(x, y)| Self::exprs_equal(x, y))
            && a.partition_by.len() == b.partition_by.len()
            && a.partition_by
                .iter()
                .zip(b.partition_by.iter())
                .all(|(x, y)| Self::exprs_equal(x, y))
            && a.order_by.len() == b.order_by.len()
            && a.order_by
                .iter()
                .zip(b.order_by.iter())
                .all(|((xe, xa), (ye, ya))| xa == ya && Self::exprs_equal(xe, ye))
    }

    fn has_true_aggregates(columns: &[ResolvedSelectItem]) -> bool {
        columns.iter().any(|item| match item {
            ResolvedSelectItem::Expr { expr, .. } => Self::expr_has_true_aggregate(expr),
            ResolvedSelectItem::Columns(_) => false,
        })
    }

    /// Check if a function name is a known aggregate function
    fn is_aggregate_name(name: &str) -> bool {
        matches!(
            name,
            "COUNT"
                | "SUM"
                | "AVG"
                | "MIN"
                | "MAX"
                | "BIT_AND"
                | "BIT_OR"
                | "BIT_XOR"
                | "STDDEV"
                | "STD"
                | "STDDEV_POP"
                | "STDDEV_SAMP"
                | "VARIANCE"
                | "VAR_POP"
                | "VAR_SAMP"
                | "ANY_VALUE"
                | "GROUP_CONCAT"
                | "JSON_ARRAYAGG"
                | "JSON_OBJECTAGG"
                | "GROUPING"
        )
    }

    /// Check if expression contains any aggregate function (including `ANY_VALUE`)
    fn expr_has_aggregate(expr: &ResolvedExpr) -> bool {
        Self::expr_has_aggregate_inner(expr, true)
    }

    /// Check if expression contains a true aggregate function (excluding `ANY_VALUE`,
    /// which acts as a scalar passthrough when no `GROUP BY` or real aggregate is present).
    fn expr_has_true_aggregate(expr: &ResolvedExpr) -> bool {
        Self::expr_has_aggregate_inner(expr, false)
    }

    fn expr_has_aggregate_inner(expr: &ResolvedExpr, include_any_value: bool) -> bool {
        match expr {
            ResolvedExpr::Function { name, args, .. } => {
                let upper = name.to_uppercase();
                let is_agg =
                    Self::is_aggregate_name(&upper) && (include_any_value || upper != "ANY_VALUE");
                if is_agg {
                    true
                } else {
                    args.iter()
                        .any(|a| Self::expr_has_aggregate_inner(a, include_any_value))
                }
            }
            ResolvedExpr::BinaryOp { left, right, .. } => {
                Self::expr_has_aggregate_inner(left, include_any_value)
                    || Self::expr_has_aggregate_inner(right, include_any_value)
            }
            ResolvedExpr::UnaryOp { expr, .. }
            | ResolvedExpr::IsNull { expr, .. }
            | ResolvedExpr::Cast { expr, .. }
            | ResolvedExpr::BooleanTest { expr, .. }
            | ResolvedExpr::Collate { expr, .. }
            | ResolvedExpr::InSubquery { expr, .. }
            | ResolvedExpr::QuantifiedSubquery { expr, .. } => {
                Self::expr_has_aggregate_inner(expr, include_any_value)
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                operand
                    .as_ref()
                    .is_some_and(|e| Self::expr_has_aggregate_inner(e, include_any_value))
                    || conditions
                        .iter()
                        .any(|e| Self::expr_has_aggregate_inner(e, include_any_value))
                    || results
                        .iter()
                        .any(|e| Self::expr_has_aggregate_inner(e, include_any_value))
                    || else_result
                        .as_ref()
                        .is_some_and(|e| Self::expr_has_aggregate_inner(e, include_any_value))
            }
            ResolvedExpr::InList { expr, list, .. } => {
                Self::expr_has_aggregate_inner(expr, include_any_value)
                    || list
                        .iter()
                        .any(|e| Self::expr_has_aggregate_inner(e, include_any_value))
            }
            ResolvedExpr::Between {
                expr, low, high, ..
            } => {
                Self::expr_has_aggregate_inner(expr, include_any_value)
                    || Self::expr_has_aggregate_inner(low, include_any_value)
                    || Self::expr_has_aggregate_inner(high, include_any_value)
            }
            ResolvedExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                args.iter()
                    .any(|e| Self::expr_has_aggregate_inner(e, include_any_value))
                    || partition_by
                        .iter()
                        .any(|e| Self::expr_has_aggregate_inner(e, include_any_value))
                    || order_by
                        .iter()
                        .any(|(e, _)| Self::expr_has_aggregate_inner(e, include_any_value))
            }
            // ScalarSubquery and ExistsSubquery are self-contained
            _ => false,
        }
    }

    /// Collect implicit `__FIRST_ROW(col)` aggregates for any non-outer column
    /// referenced outside aggregate arguments and outside `GROUP BY` expressions.
    fn collect_implicit_first_rows(
        expr: &ResolvedExpr,
        group_by: &[ResolvedExpr],
        out: &mut Vec<(AggregateFunc, String)>,
    ) {
        if Self::extract_aggregate(expr).is_some() {
            return;
        }
        if Self::find_in_group_by(expr, group_by).is_some() {
            return;
        }
        match expr {
            ResolvedExpr::Column(col) => {
                if col.is_outer_ref {
                    return;
                }
                let agg = AggregateFunc::new(
                    FIRST_ROW_AGG.to_string(),
                    vec![ResolvedExpr::Column(col.clone())],
                    false,
                    col.data_type.clone(),
                );
                if !out
                    .iter()
                    .any(|(a, _)| Self::aggregates_match_func(a, &agg))
                {
                    out.push((agg, format!("__first_{}", col.index)));
                }
            }
            ResolvedExpr::BinaryOp { left, right, .. } => {
                Self::collect_implicit_first_rows(left, group_by, out);
                Self::collect_implicit_first_rows(right, group_by, out);
            }
            ResolvedExpr::UnaryOp { expr: inner, .. }
            | ResolvedExpr::Cast { expr: inner, .. }
            | ResolvedExpr::IsNull { expr: inner, .. }
            | ResolvedExpr::BooleanTest { expr: inner, .. }
            | ResolvedExpr::Collate { expr: inner, .. } => {
                Self::collect_implicit_first_rows(inner, group_by, out);
            }
            ResolvedExpr::Function { args, .. } => {
                for arg in args {
                    Self::collect_implicit_first_rows(arg, group_by, out);
                }
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    Self::collect_implicit_first_rows(op, group_by, out);
                }
                for c in conditions {
                    Self::collect_implicit_first_rows(c, group_by, out);
                }
                for r in results {
                    Self::collect_implicit_first_rows(r, group_by, out);
                }
                if let Some(el) = else_result {
                    Self::collect_implicit_first_rows(el, group_by, out);
                }
            }
            ResolvedExpr::InList {
                expr: inner, list, ..
            } => {
                Self::collect_implicit_first_rows(inner, group_by, out);
                for item in list {
                    Self::collect_implicit_first_rows(item, group_by, out);
                }
            }
            ResolvedExpr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                Self::collect_implicit_first_rows(inner, group_by, out);
                Self::collect_implicit_first_rows(low, group_by, out);
                Self::collect_implicit_first_rows(high, group_by, out);
            }
            ResolvedExpr::InSubquery { expr: inner, .. }
            | ResolvedExpr::QuantifiedSubquery { expr: inner, .. } => {
                Self::collect_implicit_first_rows(inner, group_by, out);
            }
            _ => {}
        }
    }

    /// Recursively collect aggregate functions from an expression tree.
    /// Deduplicates so that `max(big)` appearing twice produces one aggregate.
    fn collect_aggregates(
        expr: &ResolvedExpr,
        idx: usize,
        alias: Option<&str>,
        out: &mut Vec<(AggregateFunc, String)>,
    ) {
        if let Some(agg) = Self::extract_aggregate(expr) {
            // Check if this aggregate is already collected (dedup)
            let already = out
                .iter()
                .any(|(a, _)| Self::aggregates_match_func(a, &agg));
            if !already {
                let name = alias
                    .map(|a| a.to_string())
                    .unwrap_or_else(|| format!("agg_{}", idx));
                out.push((agg, name));
            }
            return; // Don't recurse into the aggregate's own args
        }
        // Recurse into sub-expressions to find nested aggregates
        match expr {
            ResolvedExpr::BinaryOp { left, right, .. } => {
                Self::collect_aggregates(left, idx, None, out);
                Self::collect_aggregates(right, idx, None, out);
            }
            ResolvedExpr::UnaryOp { expr: inner, .. } => {
                Self::collect_aggregates(inner, idx, None, out);
            }
            ResolvedExpr::Function { args, .. } => {
                for arg in args {
                    Self::collect_aggregates(arg, idx, None, out);
                }
            }
            ResolvedExpr::Cast { expr: inner, .. } => {
                Self::collect_aggregates(inner, idx, None, out);
            }
            ResolvedExpr::IsNull { expr: inner, .. } => {
                Self::collect_aggregates(inner, idx, None, out);
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    Self::collect_aggregates(op, idx, None, out);
                }
                for cond in conditions {
                    Self::collect_aggregates(cond, idx, None, out);
                }
                for res in results {
                    Self::collect_aggregates(res, idx, None, out);
                }
                if let Some(el) = else_result {
                    Self::collect_aggregates(el, idx, None, out);
                }
            }
            ResolvedExpr::InList { expr, list, .. } => {
                Self::collect_aggregates(expr, idx, None, out);
                for item in list {
                    Self::collect_aggregates(item, idx, None, out);
                }
            }
            ResolvedExpr::Between {
                expr, low, high, ..
            } => {
                Self::collect_aggregates(expr, idx, None, out);
                Self::collect_aggregates(low, idx, None, out);
                Self::collect_aggregates(high, idx, None, out);
            }
            ResolvedExpr::BooleanTest { expr, .. } => {
                Self::collect_aggregates(expr, idx, None, out);
            }
            ResolvedExpr::Collate { expr, .. } => {
                Self::collect_aggregates(expr, idx, None, out);
            }
            // InSubquery / QuantifiedSubquery: collect aggregates from the outer expr only
            ResolvedExpr::InSubquery { expr, .. }
            | ResolvedExpr::QuantifiedSubquery { expr, .. } => {
                Self::collect_aggregates(expr, idx, None, out);
            }
            ResolvedExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for arg in args {
                    Self::collect_aggregates(arg, idx, None, out);
                }
                for part in partition_by {
                    Self::collect_aggregates(part, idx, None, out);
                }
                for (ob, _) in order_by {
                    Self::collect_aggregates(ob, idx, None, out);
                }
            }
            // ScalarSubquery and ExistsSubquery are self-contained, no outer aggregates to collect
            _ => {}
        }
    }

    /// Check if two AggregateFunc instances represent the same aggregate.
    fn aggregates_match_func(a: &AggregateFunc, b: &AggregateFunc) -> bool {
        a.name == b.name
            && a.distinct == b.distinct
            && a.separator == b.separator
            && a.args.len() == b.args.len()
            && a.args
                .iter()
                .zip(b.args.iter())
                .all(|(x, y)| Self::exprs_equal(x, y))
            && a.order_by.len() == b.order_by.len()
            && a.order_by
                .iter()
                .zip(b.order_by.iter())
                .all(|((xe, xa), (ye, ya))| xa == ya && Self::exprs_equal(xe, ye))
    }

    /// Extract aggregate function from expression
    fn extract_aggregate(expr: &ResolvedExpr) -> Option<AggregateFunc> {
        match expr {
            ResolvedExpr::Function {
                name,
                args,
                distinct,
                result_type,
                separator,
                order_by,
            } => {
                let upper = name.to_uppercase();
                if Self::is_aggregate_name(&upper) {
                    let mut agg =
                        AggregateFunc::new(upper, args.clone(), *distinct, result_type.clone());
                    agg.separator = separator.clone();
                    agg.order_by = order_by.clone();
                    Some(agg)
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Build projection node
    fn build_project(
        input: LogicalPlan,
        columns: &[ResolvedSelectItem],
    ) -> PlannerResult<LogicalPlan> {
        let mut expressions = Vec::new();

        for (idx, item) in columns.iter().enumerate() {
            match item {
                ResolvedSelectItem::Expr { expr, alias } => {
                    let name = alias.clone().unwrap_or_else(|| Self::expr_name(expr, idx));
                    expressions.push((expr.clone(), name));
                }
                ResolvedSelectItem::Columns(cols) => {
                    // Expanded wildcard - add each column
                    for col in cols {
                        let expr = ResolvedExpr::Column(col.clone());
                        expressions.push((expr, col.name.clone()));
                    }
                }
            }
        }

        Ok(LogicalPlan::Project {
            input: Box::new(input),
            expressions,
        })
    }

    /// Build projection after aggregate node
    ///
    /// The aggregate output is: [group_by_cols..., aggregate_results...]
    /// We need to transform the original expressions to reference these output columns.
    fn build_post_aggregate_project(
        input: LogicalPlan,
        columns: &[ResolvedSelectItem],
        group_by: &[ResolvedExpr],
        all_aggs: &[(AggregateFunc, String)],
    ) -> PlannerResult<LogicalPlan> {
        let mut expressions = Vec::new();

        for (idx, item) in columns.iter().enumerate() {
            match item {
                ResolvedSelectItem::Expr { expr, alias } => {
                    let name = alias.clone().unwrap_or_else(|| Self::expr_name(expr, idx));

                    if matches!(expr, ResolvedExpr::WindowFunction { .. }) {
                        // Window functions get a NULL placeholder — the real value
                        // is computed by the Window executor and picked up by the
                        // final projection after Window.
                        expressions.push((ResolvedExpr::Literal(Literal::Null), name));
                    } else {
                        let rewritten = Self::rewrite_agg_refs(expr, group_by, all_aggs);
                        expressions.push((rewritten, name));
                    }
                }
                ResolvedSelectItem::Columns(cols) => {
                    for col in cols {
                        let expr = ResolvedExpr::Column(col.clone());
                        let rewritten = Self::rewrite_agg_refs(&expr, group_by, all_aggs);
                        expressions.push((rewritten, col.name.clone()));
                    }
                }
            }
        }

        Ok(LogicalPlan::Project {
            input: Box::new(input),
            expressions,
        })
    }

    /// Rewrite an expression by replacing aggregate function calls with
    /// column references to the aggregate output, and group-by column
    /// references with their output indices. For example,
    /// `max(big) - 1` becomes `Column(agg_idx) - 1`.
    fn rewrite_agg_refs(
        expr: &ResolvedExpr,
        group_by: &[ResolvedExpr],
        all_aggs: &[(AggregateFunc, String)],
    ) -> ResolvedExpr {
        let group_by_len = group_by.len();

        // If this expression itself is a direct aggregate, replace it
        if let Some(agg) = Self::extract_aggregate(expr) {
            if let Some(pos) = all_aggs
                .iter()
                .position(|(a, _)| Self::aggregates_match_func(a, &agg))
            {
                let col_idx = group_by_len + pos;
                let result_type = Self::get_aggregate_result_type(expr);
                return ResolvedExpr::Column(ResolvedColumn {
                    table: String::new(),
                    name: all_aggs[pos].1.clone(),
                    index: col_idx,
                    data_type: result_type,
                    nullable: true,
                    default_value: None,
                    is_outer_ref: false,
                    collation: expr.expr_collation(crate::collation::CollationId::DEFAULT),
                    type_meta: Default::default(),
                    enum_set: None,
                });
            }
        }

        // If this is a column reference that matches a group-by expression,
        // rewrite it to point to the group-by output index.
        if let Some(gb_idx) = Self::find_in_group_by(expr, group_by) {
            let result_type = Self::get_expr_type(expr);
            let type_meta = match expr {
                ResolvedExpr::Column(c) => c.type_meta,
                _ => Default::default(),
            };
            return ResolvedExpr::Column(ResolvedColumn {
                table: String::new(),
                name: format!("gb_{}", gb_idx),
                index: gb_idx,
                data_type: result_type,
                nullable: true,
                default_value: None,
                is_outer_ref: false,
                collation: expr.expr_collation(crate::collation::CollationId::DEFAULT),
                type_meta,
                enum_set: None,
            });
        }

        // If this is a non-grouped, non-outer column reference, rewrite it to
        // its implicit `__FIRST_ROW` aggregate output slot.
        if let ResolvedExpr::Column(col) = expr {
            if !col.is_outer_ref {
                if let Some(pos) = all_aggs.iter().position(|(a, _)| {
                    a.name == FIRST_ROW_AGG
                        && a.args.len() == 1
                        && Self::exprs_equal(&a.args[0], expr)
                }) {
                    return ResolvedExpr::Column(ResolvedColumn {
                        table: String::new(),
                        name: col.name.clone(),
                        index: group_by_len + pos,
                        data_type: col.data_type.clone(),
                        nullable: true,
                        default_value: None,
                        is_outer_ref: false,
                        collation: col.collation,
                        type_meta: col.type_meta,
                        enum_set: None,
                    });
                }
            }
        }

        // Recurse into sub-expressions
        match expr {
            ResolvedExpr::BinaryOp {
                left,
                op,
                right,
                result_type,
            } => ResolvedExpr::BinaryOp {
                left: Box::new(Self::rewrite_agg_refs(left, group_by, all_aggs)),
                op: *op,
                right: Box::new(Self::rewrite_agg_refs(right, group_by, all_aggs)),
                result_type: result_type.clone(),
            },
            ResolvedExpr::UnaryOp {
                op,
                expr: inner,
                result_type,
            } => ResolvedExpr::UnaryOp {
                op: *op,
                expr: Box::new(Self::rewrite_agg_refs(inner, group_by, all_aggs)),
                result_type: result_type.clone(),
            },
            ResolvedExpr::Cast {
                expr: inner,
                target_type,
            } => ResolvedExpr::Cast {
                expr: Box::new(Self::rewrite_agg_refs(inner, group_by, all_aggs)),
                target_type: target_type.clone(),
            },
            ResolvedExpr::IsNull {
                expr: inner,
                negated,
            } => ResolvedExpr::IsNull {
                expr: Box::new(Self::rewrite_agg_refs(inner, group_by, all_aggs)),
                negated: *negated,
            },
            ResolvedExpr::Function {
                name,
                args,
                distinct,
                result_type,
                separator,
                order_by,
            } => {
                // Guard: do not recurse into aggregate function args.
                // Aggregate args are evaluated pre-aggregation, not post-.
                // If we reach here, the aggregate was not found in all_aggs
                // (should not happen with correct exprs_equal), return as-is.
                if Self::extract_aggregate(expr).is_some() {
                    return expr.clone();
                }
                ResolvedExpr::Function {
                    name: name.clone(),
                    args: args
                        .iter()
                        .map(|a| Self::rewrite_agg_refs(a, group_by, all_aggs))
                        .collect(),
                    distinct: *distinct,
                    result_type: result_type.clone(),
                    separator: separator.clone(),
                    order_by: order_by
                        .iter()
                        .map(|(e, asc)| (Self::rewrite_agg_refs(e, group_by, all_aggs), *asc))
                        .collect(),
                }
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                result_type,
            } => ResolvedExpr::Case {
                operand: operand
                    .as_ref()
                    .map(|e| Box::new(Self::rewrite_agg_refs(e, group_by, all_aggs))),
                conditions: conditions
                    .iter()
                    .map(|c| Self::rewrite_agg_refs(c, group_by, all_aggs))
                    .collect(),
                results: results
                    .iter()
                    .map(|r| Self::rewrite_agg_refs(r, group_by, all_aggs))
                    .collect(),
                else_result: else_result
                    .as_ref()
                    .map(|e| Box::new(Self::rewrite_agg_refs(e, group_by, all_aggs))),
                result_type: result_type.clone(),
            },
            ResolvedExpr::InList {
                expr,
                list,
                negated,
            } => ResolvedExpr::InList {
                expr: Box::new(Self::rewrite_agg_refs(expr, group_by, all_aggs)),
                list: list
                    .iter()
                    .map(|e| Self::rewrite_agg_refs(e, group_by, all_aggs))
                    .collect(),
                negated: *negated,
            },
            ResolvedExpr::Between {
                expr,
                low,
                high,
                negated,
            } => ResolvedExpr::Between {
                expr: Box::new(Self::rewrite_agg_refs(expr, group_by, all_aggs)),
                low: Box::new(Self::rewrite_agg_refs(low, group_by, all_aggs)),
                high: Box::new(Self::rewrite_agg_refs(high, group_by, all_aggs)),
                negated: *negated,
            },
            ResolvedExpr::BooleanTest { expr, test } => ResolvedExpr::BooleanTest {
                expr: Box::new(Self::rewrite_agg_refs(expr, group_by, all_aggs)),
                test: *test,
            },
            ResolvedExpr::Collate {
                expr,
                collation,
                coercibility,
            } => ResolvedExpr::Collate {
                expr: Box::new(Self::rewrite_agg_refs(expr, group_by, all_aggs)),
                collation: *collation,
                coercibility: *coercibility,
            },
            // Subqueries are self-contained, pass through
            ResolvedExpr::ScalarSubquery { .. } => expr.clone(),
            ResolvedExpr::InSubquery {
                expr: inner,
                query,
                negated,
            } => ResolvedExpr::InSubquery {
                expr: Box::new(Self::rewrite_agg_refs(inner, group_by, all_aggs)),
                query: query.clone(),
                negated: *negated,
            },
            ResolvedExpr::QuantifiedSubquery {
                expr: inner,
                op,
                is_all,
                query,
            } => ResolvedExpr::QuantifiedSubquery {
                expr: Box::new(Self::rewrite_agg_refs(inner, group_by, all_aggs)),
                op: *op,
                is_all: *is_all,
                query: query.clone(),
            },
            ResolvedExpr::ExistsSubquery { .. } => expr.clone(),
            ResolvedExpr::WindowFunction {
                name,
                args,
                partition_by,
                order_by,
                result_type,
                frame,
            } => ResolvedExpr::WindowFunction {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|a| Self::rewrite_agg_refs(a, group_by, all_aggs))
                    .collect(),
                partition_by: partition_by
                    .iter()
                    .map(|p| Self::rewrite_agg_refs(p, group_by, all_aggs))
                    .collect(),
                order_by: order_by
                    .iter()
                    .map(|(e, asc)| (Self::rewrite_agg_refs(e, group_by, all_aggs), *asc))
                    .collect(),
                result_type: result_type.clone(),
                frame: frame.clone(),
            },
            // For other expression types (Column, Literal, etc.), pass through
            other => other.clone(),
        }
    }

    /// Get the result type for an aggregate expression
    fn get_aggregate_result_type(expr: &ResolvedExpr) -> DataType {
        match expr {
            ResolvedExpr::Function {
                name, result_type, ..
            } => {
                let upper = name.to_uppercase();
                match upper.as_str() {
                    "COUNT" => DataType::BigInt,
                    "STDDEV" | "STD" | "STDDEV_POP" | "STDDEV_SAMP" | "VARIANCE" | "VAR_POP"
                    | "VAR_SAMP" => DataType::Double,
                    _ => result_type.clone(),
                }
            }
            _ => DataType::Int,
        }
    }

    /// Get the type of an expression
    fn get_expr_type(expr: &ResolvedExpr) -> DataType {
        match expr {
            ResolvedExpr::Column(col) => col.data_type.clone(),
            ResolvedExpr::Literal(lit) => match lit {
                Literal::Integer(_) => DataType::BigInt,
                Literal::UnsignedInteger(_) => DataType::BigIntUnsigned,
                Literal::Float(_) => DataType::Double,
                Literal::String(_) => DataType::Text,
                Literal::Boolean(_) => DataType::Boolean,
                Literal::Null => DataType::Int,
                Literal::Blob(_) => DataType::Blob,
                Literal::Decimal(value, scale) => {
                    let digits = if *value == 0 {
                        1
                    } else {
                        value.unsigned_abs().ilog10() as u8 + 1
                    };
                    DataType::Decimal {
                        precision: digits.max(*scale),
                        scale: *scale,
                    }
                }
                Literal::Placeholder(_) => DataType::BigInt,
            },
            ResolvedExpr::Function { result_type, .. } => result_type.clone(),
            ResolvedExpr::BinaryOp { result_type, .. } => result_type.clone(),
            other => other.data_type(),
        }
    }

    /// Find if an expression matches one in the group-by list
    pub(crate) fn find_in_group_by(
        expr: &ResolvedExpr,
        group_by: &[ResolvedExpr],
    ) -> Option<usize> {
        group_by
            .iter()
            .enumerate()
            .find_map(|(idx, gb_expr)| Self::exprs_equal(expr, gb_expr).then_some(idx))
    }

    /// Check if two expressions are structurally equal
    pub(crate) fn exprs_equal(a: &ResolvedExpr, b: &ResolvedExpr) -> bool {
        match (a, b) {
            (ResolvedExpr::Column(ca), ResolvedExpr::Column(cb)) => {
                ca.table == cb.table && ca.name == cb.name && ca.index == cb.index
            }
            (ResolvedExpr::Literal(la), ResolvedExpr::Literal(lb)) => la == lb,
            (
                ResolvedExpr::BinaryOp {
                    left: la,
                    op: oa,
                    right: ra,
                    ..
                },
                ResolvedExpr::BinaryOp {
                    left: lb,
                    op: ob,
                    right: rb,
                    ..
                },
            ) => oa == ob && Self::exprs_equal(la, lb) && Self::exprs_equal(ra, rb),
            (
                ResolvedExpr::UnaryOp {
                    op: oa, expr: ea, ..
                },
                ResolvedExpr::UnaryOp {
                    op: ob, expr: eb, ..
                },
            ) => oa == ob && Self::exprs_equal(ea, eb),
            (
                ResolvedExpr::Function {
                    name: na,
                    args: aa,
                    distinct: da,
                    separator: sa,
                    order_by: oa,
                    ..
                },
                ResolvedExpr::Function {
                    name: nb,
                    args: ab,
                    distinct: db,
                    separator: sb,
                    order_by: ob,
                    ..
                },
            ) => {
                na == nb
                    && da == db
                    && sa == sb
                    && aa.len() == ab.len()
                    && aa
                        .iter()
                        .zip(ab.iter())
                        .all(|(x, y)| Self::exprs_equal(x, y))
                    && oa.len() == ob.len()
                    && oa
                        .iter()
                        .zip(ob.iter())
                        .all(|((xe, xasc), (ye, yasc))| xasc == yasc && Self::exprs_equal(xe, ye))
            }
            (
                ResolvedExpr::Cast {
                    expr: ea,
                    target_type: ta,
                },
                ResolvedExpr::Cast {
                    expr: eb,
                    target_type: tb,
                },
            ) => ta == tb && Self::exprs_equal(ea, eb),
            (
                ResolvedExpr::Case {
                    operand: oa,
                    conditions: ca,
                    results: ra,
                    else_result: ea,
                    ..
                },
                ResolvedExpr::Case {
                    operand: ob,
                    conditions: cb,
                    results: rb,
                    else_result: eb,
                    ..
                },
            ) => {
                let operands_eq = match (oa.as_ref(), ob.as_ref()) {
                    (Some(a), Some(b)) => Self::exprs_equal(a, b),
                    (None, None) => true,
                    _ => false,
                };
                let else_eq = match (ea.as_ref(), eb.as_ref()) {
                    (Some(a), Some(b)) => Self::exprs_equal(a, b),
                    (None, None) => true,
                    _ => false,
                };
                operands_eq
                    && ca.len() == cb.len()
                    && ra.len() == rb.len()
                    && ca
                        .iter()
                        .zip(cb.iter())
                        .all(|(x, y)| Self::exprs_equal(x, y))
                    && ra
                        .iter()
                        .zip(rb.iter())
                        .all(|(x, y)| Self::exprs_equal(x, y))
                    && else_eq
            }
            (
                ResolvedExpr::IsNull {
                    expr: ea,
                    negated: na,
                },
                ResolvedExpr::IsNull {
                    expr: eb,
                    negated: nb,
                },
            ) => na == nb && Self::exprs_equal(ea, eb),
            (
                ResolvedExpr::InList {
                    expr: ea,
                    list: la,
                    negated: na,
                },
                ResolvedExpr::InList {
                    expr: eb,
                    list: lb,
                    negated: nb,
                },
            ) => {
                na == nb
                    && Self::exprs_equal(ea, eb)
                    && la.len() == lb.len()
                    && la
                        .iter()
                        .zip(lb.iter())
                        .all(|(x, y)| Self::exprs_equal(x, y))
            }
            (
                ResolvedExpr::Between {
                    expr: ea,
                    low: la,
                    high: ha,
                    negated: na,
                },
                ResolvedExpr::Between {
                    expr: eb,
                    low: lb,
                    high: hb,
                    negated: nb,
                },
            ) => {
                na == nb
                    && Self::exprs_equal(ea, eb)
                    && Self::exprs_equal(la, lb)
                    && Self::exprs_equal(ha, hb)
            }
            (
                ResolvedExpr::BooleanTest { expr: ea, test: ta },
                ResolvedExpr::BooleanTest { expr: eb, test: tb },
            ) => ta == tb && Self::exprs_equal(ea, eb),
            (
                ResolvedExpr::Collate {
                    expr: ea,
                    collation: ca,
                    coercibility: coa,
                },
                ResolvedExpr::Collate {
                    expr: eb,
                    collation: cb,
                    coercibility: cob,
                },
            ) => ca == cb && coa == cob && Self::exprs_equal(ea, eb),
            // ExistsSubquery: compare by negation (queries are opaque here)
            (
                ResolvedExpr::ExistsSubquery { negated: na, .. },
                ResolvedExpr::ExistsSubquery { negated: nb, .. },
            ) => na == nb,
            (
                ResolvedExpr::WindowFunction {
                    name: na,
                    args: aa,
                    partition_by: pa,
                    order_by: oa,
                    frame: fa,
                    ..
                },
                ResolvedExpr::WindowFunction {
                    name: nb,
                    args: ab,
                    partition_by: pb,
                    order_by: ob,
                    frame: fb,
                    ..
                },
            ) => {
                na == nb
                    && fa == fb
                    && aa.len() == ab.len()
                    && aa
                        .iter()
                        .zip(ab.iter())
                        .all(|(x, y)| Self::exprs_equal(x, y))
                    && pa.len() == pb.len()
                    && pa
                        .iter()
                        .zip(pb.iter())
                        .all(|(x, y)| Self::exprs_equal(x, y))
                    && oa.len() == ob.len()
                    && oa
                        .iter()
                        .zip(ob.iter())
                        .all(|((xe, xa), (ye, ya))| xa == ya && Self::exprs_equal(xe, ye))
            }
            (
                ResolvedExpr::SystemVariable {
                    var: va, scope: sa, ..
                },
                ResolvedExpr::SystemVariable {
                    var: vb, scope: sb, ..
                },
            ) => va == vb && sa == sb,
            (ResolvedExpr::UserVariable { name: na }, ResolvedExpr::UserVariable { name: nb }) => {
                na == nb
            }
            _ => false,
        }
    }

    /// Collect all explicit aggregates and implicit `__FIRST_ROW` captures from
    /// SELECT columns and HAVING clause.
    fn collect_all_aggregates(
        group_by: &[ResolvedExpr],
        columns: &[ResolvedSelectItem],
        having: Option<&ResolvedExpr>,
    ) -> Vec<(AggregateFunc, String)> {
        let mut aggs = Vec::new();
        for (idx, item) in columns.iter().enumerate() {
            if let ResolvedSelectItem::Expr { expr, alias } = item {
                Self::collect_aggregates(expr, idx, alias.as_deref(), &mut aggs);
            }
        }
        if let Some(having_expr) = having {
            let next_idx = columns.len();
            Self::collect_aggregates(having_expr, next_idx, None, &mut aggs);
        }
        // Append implicit `__FIRST_ROW` captures for non-grouped columns so
        // post-aggregate Project/Filter never read out-of-bounds or wrong slots.
        for item in columns {
            match item {
                ResolvedSelectItem::Expr { expr, .. } => {
                    if !matches!(expr, ResolvedExpr::WindowFunction { .. }) {
                        Self::collect_implicit_first_rows(expr, group_by, &mut aggs);
                    }
                }
                ResolvedSelectItem::Columns(cols) => {
                    for col in cols {
                        let expr = ResolvedExpr::Column(col.clone());
                        Self::collect_implicit_first_rows(&expr, group_by, &mut aggs);
                    }
                }
            }
        }
        if let Some(having_expr) = having {
            Self::collect_implicit_first_rows(having_expr, group_by, &mut aggs);
        }
        aggs
    }

    /// Check if two aggregate expressions match (same function, distinct, separator,
    /// order_by, and arguments).
    fn aggregates_match(a: &ResolvedExpr, b: &ResolvedExpr) -> bool {
        match (a, b) {
            (
                ResolvedExpr::Function {
                    name: name_a,
                    args: args_a,
                    distinct: distinct_a,
                    separator: sep_a,
                    order_by: ob_a,
                    ..
                },
                ResolvedExpr::Function {
                    name: name_b,
                    args: args_b,
                    distinct: distinct_b,
                    separator: sep_b,
                    order_by: ob_b,
                    ..
                },
            ) => {
                if name_a.to_uppercase() != name_b.to_uppercase()
                    || distinct_a != distinct_b
                    || sep_a != sep_b
                    || args_a.len() != args_b.len()
                    || ob_a.len() != ob_b.len()
                {
                    return false;
                }
                args_a.iter().zip(args_b.iter()).all(|(aa, ab)| {
                    Self::exprs_equal(aa, ab)
                        || (matches!(aa, ResolvedExpr::Literal(Literal::Null))
                            && matches!(ab, ResolvedExpr::Literal(Literal::Null)))
                }) && ob_a
                    .iter()
                    .zip(ob_b.iter())
                    .all(|((ea, asca), (eb, ascb))| asca == ascb && Self::exprs_equal(ea, eb))
            }
            _ => false,
        }
    }

    /// Generate a name for an expression
    pub fn expr_name(expr: &ResolvedExpr, _idx: usize) -> String {
        Self::expr_to_sql(expr)
    }

    /// Reconstruct SQL-like text from a resolved expression for column naming.
    /// MySQL uses the original SQL text as the column name for expressions.
    fn expr_to_sql(expr: &ResolvedExpr) -> String {
        match expr {
            ResolvedExpr::Column(col) => col.name.clone(),
            ResolvedExpr::Function { name, args, .. } => {
                if name.eq_ignore_ascii_case("COUNT") && args.is_empty() {
                    return "COUNT(*)".to_string();
                }
                let arg_strs: Vec<String> = args.iter().map(Self::expr_to_sql).collect();
                // Undo internal name mangling for display; preserve original casing
                let display_name = if let Some(stripped) = name.strip_prefix("_ROODB_") {
                    stripped.to_string()
                } else {
                    name.clone()
                };
                format!("{}({})", display_name, arg_strs.join(","))
            }
            ResolvedExpr::Literal(lit) => match lit {
                Literal::Integer(i) => i.to_string(),
                Literal::UnsignedInteger(u) => u.to_string(),
                Literal::Float(f) => f.to_string(),
                Literal::String(s) => format!("'{}'", s),
                Literal::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
                Literal::Null => "NULL".to_string(),
                Literal::Blob(_) => "blob".to_string(),
                Literal::Decimal(value, scale) => {
                    crate::executor::datum::format_decimal(*value, *scale)
                }
                Literal::Placeholder(n) => format!("?{}", n),
            },
            ResolvedExpr::BinaryOp {
                left, op, right, ..
            } => {
                let op_str = match op {
                    BinaryOp::Add => "+",
                    BinaryOp::Sub => "-",
                    BinaryOp::Mul => "*",
                    BinaryOp::Div => "/",
                    BinaryOp::Mod => "%",
                    BinaryOp::Eq => "=",
                    BinaryOp::NotEq => "<>",
                    BinaryOp::Lt => "<",
                    BinaryOp::LtEq => "<=",
                    BinaryOp::Gt => ">",
                    BinaryOp::GtEq => ">=",
                    BinaryOp::And => "AND",
                    BinaryOp::Or => "OR",
                    BinaryOp::Like => "LIKE",
                    BinaryOp::NotLike => "NOT LIKE",
                    BinaryOp::BitwiseOr => "|",
                    BinaryOp::BitwiseAnd => "&",
                    BinaryOp::BitwiseXor => "^",
                    BinaryOp::ShiftLeft => "<<",
                    BinaryOp::ShiftRight => ">>",
                    BinaryOp::IntDiv => "DIV",
                    BinaryOp::Xor => "XOR",
                    BinaryOp::Spaceship => "<=>",
                    BinaryOp::Assign => ":=",
                };
                format!(
                    "{} {} {}",
                    Self::expr_to_sql(left),
                    op_str,
                    Self::expr_to_sql(right)
                )
            }
            ResolvedExpr::UnaryOp { op, expr, .. } => {
                let op_str = match op {
                    UnaryOp::Not => "NOT ",
                    UnaryOp::Neg => "-",
                    UnaryOp::Plus => "",
                    UnaryOp::BitwiseNot => "~",
                };
                format!("{}{}", op_str, Self::expr_to_sql(expr))
            }
            ResolvedExpr::IsNull { expr, negated } => {
                if *negated {
                    format!("{} IS NOT NULL", Self::expr_to_sql(expr))
                } else {
                    format!("{} IS NULL", Self::expr_to_sql(expr))
                }
            }
            ResolvedExpr::Cast {
                expr, target_type, ..
            } => {
                format!(
                    "CAST({} AS {})",
                    Self::expr_to_sql(expr),
                    target_type.sql_name()
                )
            }
            ResolvedExpr::UserVariable { name } => format!("@{}", name),
            ResolvedExpr::SystemVariable { display_name, .. } => display_name.clone(),
            ResolvedExpr::Case { .. } => "CASE".to_string(),
            ResolvedExpr::BooleanTest { expr, test } => {
                format!("{} IS {:?}", Self::expr_to_sql(expr), test)
            }
            ResolvedExpr::InList {
                expr,
                list,
                negated,
            } => {
                let expr_sql = Self::expr_to_sql(expr);
                let neg = if *negated { " NOT" } else { "" };
                let items: Vec<String> = list.iter().map(Self::expr_to_sql).collect();
                format!("{}{} IN ({})", expr_sql, neg, items.join(", "))
            }
            ResolvedExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let neg = if *negated { " NOT" } else { "" };
                format!(
                    "{}{} BETWEEN {} AND {}",
                    Self::expr_to_sql(expr),
                    neg,
                    Self::expr_to_sql(low),
                    Self::expr_to_sql(high)
                )
            }
            ResolvedExpr::ScalarSubquery { .. } => "(SELECT ...)".to_string(),
            ResolvedExpr::InSubquery { expr, negated, .. } => {
                let neg = if *negated { " NOT" } else { "" };
                format!("{}{} IN (SELECT ...)", Self::expr_to_sql(expr), neg)
            }
            ResolvedExpr::QuantifiedSubquery {
                expr, op, is_all, ..
            } => {
                let q = if *is_all { "ALL" } else { "ANY" };
                format!("{} {:?} {} (SELECT ...)", Self::expr_to_sql(expr), op, q)
            }
            ResolvedExpr::ExistsSubquery { negated, .. } => {
                if *negated {
                    "NOT EXISTS (SELECT ...)".to_string()
                } else {
                    "EXISTS (SELECT ...)".to_string()
                }
            }
            ResolvedExpr::WindowFunction { name, args, .. } => {
                let arg_strs: Vec<String> = args.iter().map(Self::expr_to_sql).collect();
                format!("{}({})", name, arg_strs.join(", "))
            }
            ResolvedExpr::Collate {
                expr,
                collation,
                coercibility,
            } => {
                if *coercibility == crate::collation::Coercibility::Explicit {
                    format!(
                        "{} COLLATE {}",
                        Self::expr_to_sql(expr),
                        collation.sql_name()
                    )
                } else {
                    Self::expr_to_sql(expr)
                }
            }
        }
    }

    /// Transform an expression to use output column indices from the projection
    ///
    /// ORDER BY expressions use input (joined) column indices, but after projection
    /// the row only has output columns. This function maps input column references
    /// to their corresponding output column indices.
    fn transform_to_output_columns(
        expr: &ResolvedExpr,
        columns: &[ResolvedSelectItem],
    ) -> ResolvedExpr {
        // First check if the whole expression matches any SELECT item (handles
        // aggregate functions, window functions, and aliased expressions in ORDER BY).
        {
            let mut output_idx = 0usize;
            for item in columns {
                match item {
                    ResolvedSelectItem::Expr {
                        expr: sel_expr,
                        alias,
                    } => {
                        if Self::exprs_equal(expr, sel_expr)
                            || (Self::expr_has_aggregate(expr)
                                && Self::aggregates_match(expr, sel_expr))
                        {
                            let name = alias.clone().unwrap_or_default();
                            return ResolvedExpr::Column(ResolvedColumn {
                                table: String::new(),
                                name,
                                index: output_idx,
                                data_type: expr.data_type(),
                                nullable: true,
                                default_value: None,
                                is_outer_ref: false,
                                collation: expr
                                    .expr_collation(crate::collation::CollationId::DEFAULT),
                                type_meta: Default::default(),
                                enum_set: None,
                            });
                        }
                        output_idx += 1;
                    }
                    ResolvedSelectItem::Columns(cols) => {
                        output_idx += cols.len();
                    }
                }
            }
        }
        match expr {
            ResolvedExpr::Column(col) => {
                // Find this column in the SELECT list
                let mut output_idx = 0usize;
                for item in columns {
                    match item {
                        ResolvedSelectItem::Expr { expr: sel_expr, .. } => {
                            if let ResolvedExpr::Column(sel_col) = sel_expr {
                                // Match by table and name (or just name if table is empty)
                                if (col.table.is_empty()
                                    || sel_col.table.is_empty()
                                    || col.table == sel_col.table)
                                    && col.name == sel_col.name
                                {
                                    // Found match - use output index
                                    return ResolvedExpr::Column(ResolvedColumn {
                                        table: col.table.clone(),
                                        name: col.name.clone(),
                                        index: output_idx,
                                        data_type: col.data_type.clone(),
                                        nullable: col.nullable,
                                        default_value: None,
                                        is_outer_ref: false,
                                        collation: col.collation,
                                        type_meta: Default::default(),
                                        enum_set: None,
                                    });
                                }
                            }
                            output_idx += 1;
                        }
                        ResolvedSelectItem::Columns(cols) => {
                            // Wildcard expansion - check each column
                            for expanded_col in cols {
                                if (col.table.is_empty()
                                    || expanded_col.table.is_empty()
                                    || col.table == expanded_col.table)
                                    && col.name == expanded_col.name
                                {
                                    return ResolvedExpr::Column(ResolvedColumn {
                                        table: col.table.clone(),
                                        name: col.name.clone(),
                                        index: output_idx,
                                        data_type: col.data_type.clone(),
                                        nullable: col.nullable,
                                        default_value: None,
                                        is_outer_ref: false,
                                        collation: col.collation,
                                        type_meta: Default::default(),
                                        enum_set: None,
                                    });
                                }
                                output_idx += 1;
                            }
                        }
                    }
                }
                // Column not found in SELECT - keep original (may cause error at runtime)
                expr.clone()
            }
            ResolvedExpr::BinaryOp {
                left,
                op,
                right,
                result_type,
            } => ResolvedExpr::BinaryOp {
                left: Box::new(Self::transform_to_output_columns(left, columns)),
                op: *op,
                right: Box::new(Self::transform_to_output_columns(right, columns)),
                result_type: result_type.clone(),
            },
            ResolvedExpr::UnaryOp {
                op,
                expr: inner,
                result_type,
            } => ResolvedExpr::UnaryOp {
                op: *op,
                expr: Box::new(Self::transform_to_output_columns(inner, columns)),
                result_type: result_type.clone(),
            },
            ResolvedExpr::Function {
                name,
                args,
                distinct,
                result_type,
                separator,
                order_by,
            } => ResolvedExpr::Function {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|a| Self::transform_to_output_columns(a, columns))
                    .collect(),
                distinct: *distinct,
                result_type: result_type.clone(),
                separator: separator.clone(),
                order_by: order_by
                    .iter()
                    .map(|(e, asc)| (Self::transform_to_output_columns(e, columns), *asc))
                    .collect(),
            },
            ResolvedExpr::IsNull {
                expr: inner,
                negated,
            } => ResolvedExpr::IsNull {
                expr: Box::new(Self::transform_to_output_columns(inner, columns)),
                negated: *negated,
            },
            ResolvedExpr::Cast {
                expr: inner,
                target_type,
            } => ResolvedExpr::Cast {
                expr: Box::new(Self::transform_to_output_columns(inner, columns)),
                target_type: target_type.clone(),
            },
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                result_type,
            } => ResolvedExpr::Case {
                operand: operand
                    .as_ref()
                    .map(|e| Box::new(Self::transform_to_output_columns(e, columns))),
                conditions: conditions
                    .iter()
                    .map(|c| Self::transform_to_output_columns(c, columns))
                    .collect(),
                results: results
                    .iter()
                    .map(|r| Self::transform_to_output_columns(r, columns))
                    .collect(),
                else_result: else_result
                    .as_ref()
                    .map(|e| Box::new(Self::transform_to_output_columns(e, columns))),
                result_type: result_type.clone(),
            },
            ResolvedExpr::InList {
                expr: inner,
                list,
                negated,
            } => ResolvedExpr::InList {
                expr: Box::new(Self::transform_to_output_columns(inner, columns)),
                list: list
                    .iter()
                    .map(|e| Self::transform_to_output_columns(e, columns))
                    .collect(),
                negated: *negated,
            },
            ResolvedExpr::Between {
                expr: inner,
                low,
                high,
                negated,
            } => ResolvedExpr::Between {
                expr: Box::new(Self::transform_to_output_columns(inner, columns)),
                low: Box::new(Self::transform_to_output_columns(low, columns)),
                high: Box::new(Self::transform_to_output_columns(high, columns)),
                negated: *negated,
            },
            ResolvedExpr::BooleanTest { expr: inner, test } => ResolvedExpr::BooleanTest {
                expr: Box::new(Self::transform_to_output_columns(inner, columns)),
                test: *test,
            },
            ResolvedExpr::Collate {
                expr: inner,
                collation,
                coercibility,
            } => ResolvedExpr::Collate {
                expr: Box::new(Self::transform_to_output_columns(inner, columns)),
                collation: *collation,
                coercibility: *coercibility,
            },
            // Subqueries are self-contained, pass through
            ResolvedExpr::ScalarSubquery { .. } => expr.clone(),
            ResolvedExpr::InSubquery {
                expr: inner,
                query,
                negated,
            } => ResolvedExpr::InSubquery {
                expr: Box::new(Self::transform_to_output_columns(inner, columns)),
                query: query.clone(),
                negated: *negated,
            },
            ResolvedExpr::QuantifiedSubquery {
                expr: inner,
                op,
                is_all,
                query,
            } => ResolvedExpr::QuantifiedSubquery {
                expr: Box::new(Self::transform_to_output_columns(inner, columns)),
                op: *op,
                is_all: *is_all,
                query: query.clone(),
            },
            ResolvedExpr::ExistsSubquery { .. } => expr.clone(),
            // Other expression types pass through unchanged
            _ => expr.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::test_utils::test_catalog;
    use crate::sql::{Parser, Resolver, TypeChecker};

    #[test]
    fn test_build_simple_select() {
        let catalog = test_catalog();
        let sql = "SELECT id, name FROM users";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let plan = LogicalPlanBuilder::build(resolved).unwrap();

        // Should be: Project -> Scan
        assert!(matches!(plan, LogicalPlan::Project { .. }));
    }

    #[test]
    fn test_build_select_with_filter() {
        let catalog = test_catalog();
        let sql = "SELECT id FROM users WHERE age > 18";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let plan = LogicalPlanBuilder::build(resolved).unwrap();

        // Should be: Project -> Filter -> Scan
        match plan {
            LogicalPlan::Project { input, .. } => {
                assert!(matches!(*input, LogicalPlan::Filter { .. }));
            }
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_build_insert() {
        let catalog = test_catalog();
        let sql = "INSERT INTO users (id, name) VALUES (1, 'Alice')";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let plan = LogicalPlanBuilder::build(resolved).unwrap();
        assert!(matches!(plan, LogicalPlan::Insert { .. }));
    }
}
