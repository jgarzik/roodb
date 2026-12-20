//! Query optimizer
//!
//! Applies optimization rules to logical plans to improve execution efficiency.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::catalog::DataType;
use crate::collation::CollationId;
use crate::executor::datum::Datum;
use crate::executor::eval::eval_unary_op;
use crate::executor::key::CanonicalKey;
use crate::planner::logical::{
    BinaryOp, JoinType, Literal, LogicalPlan, ResolvedColumn, ResolvedExpr, UnaryOp,
};

/// Maximum number of general expression nodes normalized/deduplicated per
/// predicate before falling back to pass-through (guards planning latency).
pub const MAX_NORM_NODES: usize = 65_536;

/// Maximum number of items folded into a single `IN (...)` list by
/// `PredicateNormalize`.
pub const MAX_IN_ITEMS: usize = 200_000;

/// Optimization rule trait
pub trait OptimizationRule: Send + Sync {
    /// Rule name for debugging
    fn name(&self) -> &'static str;

    /// Apply the rule to a logical plan
    fn apply(&self, plan: LogicalPlan) -> LogicalPlan;
}

/// Push filter predicates down through the plan tree
pub struct PredicatePushdown;

impl OptimizationRule for PredicatePushdown {
    fn name(&self) -> &'static str {
        "predicate_pushdown"
    }

    fn apply(&self, plan: LogicalPlan) -> LogicalPlan {
        self.transform(plan)
    }
}

impl PredicatePushdown {
    fn transform(&self, plan: LogicalPlan) -> LogicalPlan {
        match plan {
            // Push filter into scan
            LogicalPlan::Filter { input, predicate } => {
                let transformed_input = self.transform(*input);
                match transformed_input {
                    // Merge filter into scan if scan has no filter
                    LogicalPlan::Scan {
                        table,
                        columns,
                        filter: None,
                        index_hints,
                        include_storage_key,
                        scan_lock,
                    } => LogicalPlan::Scan {
                        table,
                        columns,
                        filter: Some(predicate),
                        index_hints,
                        include_storage_key,
                        scan_lock,
                    },
                    // Merge filter into scan if scan already has filter (AND them)
                    LogicalPlan::Scan {
                        table,
                        columns,
                        filter: Some(existing),
                        index_hints,
                        include_storage_key,
                        scan_lock,
                    } => LogicalPlan::Scan {
                        table,
                        columns,
                        filter: Some(ResolvedExpr::BinaryOp {
                            left: Box::new(existing),
                            op: BinaryOp::And,
                            right: Box::new(predicate),
                            result_type: DataType::Boolean,
                        }),
                        index_hints,
                        include_storage_key,
                        scan_lock,
                    },
                    // Push conjuncts into Cross / Inner joins so Scan filters
                    // and HashJoin equi-keys are unlocked for comma-joins
                    // (including MultiUpdate and MultiDelete).
                    LogicalPlan::Join {
                        left,
                        right,
                        join_type: join_type @ (JoinType::Cross | JoinType::Inner),
                        condition,
                    } if !matches!(*right, LogicalPlan::JsonTable { .. }) => {
                        let left_width = left.output_columns().len();
                        let right_width = right.output_columns().len();
                        let total_width = left_width + right_width;
                        let mut conjuncts = Vec::new();
                        split_and_conjuncts(predicate, &mut conjuncts);

                        let mut left_preds = Vec::new();
                        let mut right_preds = Vec::new();
                        let mut join_preds = Vec::new();
                        let mut remaining_preds = Vec::new();

                        for c in conjuncts {
                            match classify_join_conjunct(&c, left_width, total_width) {
                                JoinConjunctSide::LeftOnly => left_preds.push(c),
                                JoinConjunctSide::RightOnly => {
                                    let mut shifted = c;
                                    shift_expr_cols_down(&mut shifted, left_width);
                                    right_preds.push(shifted);
                                }
                                JoinConjunctSide::Both => join_preds.push(c),
                                JoinConjunctSide::KeepAbove => remaining_preds.push(c),
                            }
                        }

                        let new_left = if let Some(lp) = combine_and_conjuncts(left_preds) {
                            Box::new(self.transform(LogicalPlan::Filter {
                                input: left,
                                predicate: lp,
                            }))
                        } else {
                            left
                        };
                        let new_right = if let Some(rp) = combine_and_conjuncts(right_preds) {
                            Box::new(self.transform(LogicalPlan::Filter {
                                input: right,
                                predicate: rp,
                            }))
                        } else {
                            right
                        };
                        let new_join_type = if !join_preds.is_empty() {
                            JoinType::Inner
                        } else {
                            join_type
                        };
                        let new_condition = match (condition, combine_and_conjuncts(join_preds)) {
                            (Some(a), Some(b)) => Some(ResolvedExpr::BinaryOp {
                                left: Box::new(a),
                                op: BinaryOp::And,
                                right: Box::new(b),
                                result_type: DataType::Boolean,
                            }),
                            (Some(a), None) => Some(a),
                            (None, Some(b)) => Some(b),
                            (None, None) => None,
                        };
                        let join_plan = LogicalPlan::Join {
                            left: new_left,
                            right: new_right,
                            join_type: new_join_type,
                            condition: new_condition,
                        };
                        if let Some(rem) = combine_and_conjuncts(remaining_preds) {
                            LogicalPlan::Filter {
                                input: Box::new(join_plan),
                                predicate: rem,
                            }
                        } else {
                            join_plan
                        }
                    }
                    // Otherwise keep the filter
                    other => LogicalPlan::Filter {
                        input: Box::new(other),
                        predicate,
                    },
                }
            }

            // Recursively transform children
            LogicalPlan::Project { input, expressions } => LogicalPlan::Project {
                input: Box::new(self.transform(*input)),
                expressions,
            },

            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
            } => LogicalPlan::Join {
                left: Box::new(self.transform(*left)),
                right: Box::new(self.transform(*right)),
                join_type,
                condition,
            },

            LogicalPlan::Aggregate {
                input,
                group_by,
                aggregates,
                with_rollup,
            } => LogicalPlan::Aggregate {
                input: Box::new(self.transform(*input)),
                group_by,
                aggregates,
                with_rollup,
            },

            LogicalPlan::Sort { input, order_by } => LogicalPlan::Sort {
                input: Box::new(self.transform(*input)),
                order_by,
            },

            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => LogicalPlan::Limit {
                input: Box::new(self.transform(*input)),
                limit,
                offset,
            },

            LogicalPlan::Distinct { input } => LogicalPlan::Distinct {
                input: Box::new(self.transform(*input)),
            },

            LogicalPlan::Union {
                left,
                right,
                op,
                all,
            } => LogicalPlan::Union {
                left: Box::new(self.transform(*left)),
                right: Box::new(self.transform(*right)),
                op,
                all,
            },

            LogicalPlan::RecursiveCte {
                name,
                seed,
                recursive,
                all,
                columns,
            } => LogicalPlan::RecursiveCte {
                name,
                seed: Box::new(self.transform(*seed)),
                recursive: Box::new(self.transform(*recursive)),
                all,
                columns,
            },

            LogicalPlan::DerivedTable { input, alias } => LogicalPlan::DerivedTable {
                input: Box::new(self.transform(*input)),
                alias,
            },

            LogicalPlan::Window {
                input,
                window_funcs,
            } => LogicalPlan::Window {
                input: Box::new(self.transform(*input)),
                window_funcs,
            },

            LogicalPlan::InsertSelect {
                table,
                columns,
                source,
                column_map,
                ignore,
                replace,
                on_duplicate,
                view_checks,
            } => LogicalPlan::InsertSelect {
                table,
                columns,
                source: Box::new(self.transform(*source)),
                column_map,
                ignore,
                replace,
                on_duplicate,
                view_checks,
            },

            LogicalPlan::CreateTableAs {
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
            } => LogicalPlan::CreateTableAs {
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
                source: Box::new(self.transform(*source)),
            },

            LogicalPlan::MultiDelete {
                source,
                targets,
                non_target_tables,
                ignore,
            } => LogicalPlan::MultiDelete {
                source: Box::new(self.transform(*source)),
                targets,
                non_target_tables,
                ignore,
            },

            LogicalPlan::MultiUpdate {
                source,
                targets,
                assign_order,
                non_target_tables,
                ignore,
            } => LogicalPlan::MultiUpdate {
                source: Box::new(self.transform(*source)),
                targets,
                assign_order,
                non_target_tables,
                ignore,
            },

            LogicalPlan::Explain { inner, format } => LogicalPlan::Explain {
                inner: Box::new(self.transform(*inner)),
                format,
            },

            // Leaf nodes and other DML/DDL pass through unchanged
            other => other,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinConjunctSide {
    LeftOnly,
    RightOnly,
    Both,
    KeepAbove,
}

fn split_and_conjuncts(expr: ResolvedExpr, out: &mut Vec<ResolvedExpr>) {
    match expr {
        ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            split_and_conjuncts(*left, out);
            split_and_conjuncts(*right, out);
        }
        other => out.push(other),
    }
}

fn combine_and_conjuncts(conjuncts: Vec<ResolvedExpr>) -> Option<ResolvedExpr> {
    conjuncts
        .into_iter()
        .reduce(|acc, c| ResolvedExpr::BinaryOp {
            left: Box::new(acc),
            op: BinaryOp::And,
            right: Box::new(c),
            result_type: DataType::Boolean,
        })
}

fn classify_join_conjunct(
    expr: &ResolvedExpr,
    left_width: usize,
    total_width: usize,
) -> JoinConjunctSide {
    struct Scan {
        left: bool,
        right: bool,
        unpushable: bool,
    }
    fn walk(e: &ResolvedExpr, lw: usize, tw: usize, s: &mut Scan) {
        if s.unpushable {
            return;
        }
        match e {
            ResolvedExpr::Column(c) => {
                if c.is_outer_ref || c.index >= tw {
                    s.unpushable = true;
                } else if c.index < lw {
                    s.left = true;
                } else {
                    s.right = true;
                }
            }
            ResolvedExpr::Literal(_) => {}
            ResolvedExpr::BinaryOp { left, right, .. } => {
                walk(left, lw, tw, s);
                walk(right, lw, tw, s);
            }
            ResolvedExpr::UnaryOp { expr, .. }
            | ResolvedExpr::Cast { expr, .. }
            | ResolvedExpr::IsNull { expr, .. }
            | ResolvedExpr::BooleanTest { expr, .. }
            | ResolvedExpr::Collate { expr, .. } => walk(expr, lw, tw, s),
            ResolvedExpr::Between {
                expr, low, high, ..
            } => {
                walk(expr, lw, tw, s);
                walk(low, lw, tw, s);
                walk(high, lw, tw, s);
            }
            ResolvedExpr::InList { expr, list, .. } => {
                walk(expr, lw, tw, s);
                for item in list {
                    walk(item, lw, tw, s);
                }
            }
            ResolvedExpr::Function { args, order_by, .. } => {
                for a in args {
                    walk(a, lw, tw, s);
                }
                for (o, _) in order_by {
                    walk(o, lw, tw, s);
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
                    walk(op, lw, tw, s);
                }
                for c in conditions.iter().chain(results) {
                    walk(c, lw, tw, s);
                }
                if let Some(el) = else_result {
                    walk(el, lw, tw, s);
                }
            }
            // Subqueries, user-variable assignments, window functions, etc. stay above the join.
            _ => s.unpushable = true,
        }
    }
    let mut scan = Scan {
        left: false,
        right: false,
        unpushable: false,
    };
    walk(expr, left_width, total_width, &mut scan);
    if scan.unpushable {
        JoinConjunctSide::KeepAbove
    } else if scan.left && scan.right {
        JoinConjunctSide::Both
    } else if scan.left {
        JoinConjunctSide::LeftOnly
    } else if scan.right {
        JoinConjunctSide::RightOnly
    } else {
        JoinConjunctSide::KeepAbove
    }
}

fn shift_expr_cols_down(expr: &mut ResolvedExpr, delta: usize) {
    match expr {
        ResolvedExpr::Column(c) => {
            if !c.is_outer_ref {
                c.index -= delta;
            }
        }
        ResolvedExpr::BinaryOp { left, right, .. } => {
            shift_expr_cols_down(left, delta);
            shift_expr_cols_down(right, delta);
        }
        ResolvedExpr::UnaryOp { expr, .. }
        | ResolvedExpr::Cast { expr, .. }
        | ResolvedExpr::IsNull { expr, .. }
        | ResolvedExpr::BooleanTest { expr, .. }
        | ResolvedExpr::Collate { expr, .. } => shift_expr_cols_down(expr, delta),
        ResolvedExpr::Between {
            expr, low, high, ..
        } => {
            shift_expr_cols_down(expr, delta);
            shift_expr_cols_down(low, delta);
            shift_expr_cols_down(high, delta);
        }
        ResolvedExpr::InList { expr, list, .. } => {
            shift_expr_cols_down(expr, delta);
            for item in list {
                shift_expr_cols_down(item, delta);
            }
        }
        ResolvedExpr::Function { args, order_by, .. } => {
            for a in args {
                shift_expr_cols_down(a, delta);
            }
            for (o, _) in order_by {
                shift_expr_cols_down(o, delta);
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
                shift_expr_cols_down(op, delta);
            }
            for c in conditions.iter_mut().chain(results) {
                shift_expr_cols_down(c, delta);
            }
            if let Some(el) = else_result {
                shift_expr_cols_down(el, delta);
            }
        }
        _ => {}
    }
}

/// Merge consecutive filter nodes
pub struct FilterMerge;

impl OptimizationRule for FilterMerge {
    fn name(&self) -> &'static str {
        "filter_merge"
    }

    fn apply(&self, plan: LogicalPlan) -> LogicalPlan {
        self.transform(plan)
    }
}

impl FilterMerge {
    fn transform(&self, plan: LogicalPlan) -> LogicalPlan {
        match plan {
            // Merge consecutive filters
            LogicalPlan::Filter { input, predicate } => {
                let transformed_input = self.transform(*input);
                match transformed_input {
                    LogicalPlan::Filter {
                        input: inner_input,
                        predicate: inner_predicate,
                    } => {
                        // Combine predicates with AND
                        LogicalPlan::Filter {
                            input: inner_input,
                            predicate: ResolvedExpr::BinaryOp {
                                left: Box::new(inner_predicate),
                                op: BinaryOp::And,
                                right: Box::new(predicate),
                                result_type: DataType::Boolean,
                            },
                        }
                    }
                    other => LogicalPlan::Filter {
                        input: Box::new(other),
                        predicate,
                    },
                }
            }

            // Recursively transform children
            LogicalPlan::Project { input, expressions } => LogicalPlan::Project {
                input: Box::new(self.transform(*input)),
                expressions,
            },

            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
            } => LogicalPlan::Join {
                left: Box::new(self.transform(*left)),
                right: Box::new(self.transform(*right)),
                join_type,
                condition,
            },

            LogicalPlan::Aggregate {
                input,
                group_by,
                aggregates,
                with_rollup,
            } => LogicalPlan::Aggregate {
                input: Box::new(self.transform(*input)),
                group_by,
                aggregates,
                with_rollup,
            },

            LogicalPlan::Sort { input, order_by } => LogicalPlan::Sort {
                input: Box::new(self.transform(*input)),
                order_by,
            },

            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => LogicalPlan::Limit {
                input: Box::new(self.transform(*input)),
                limit,
                offset,
            },

            LogicalPlan::Distinct { input } => LogicalPlan::Distinct {
                input: Box::new(self.transform(*input)),
            },

            LogicalPlan::Union {
                left,
                right,
                op,
                all,
            } => LogicalPlan::Union {
                left: Box::new(self.transform(*left)),
                right: Box::new(self.transform(*right)),
                op,
                all,
            },

            LogicalPlan::RecursiveCte {
                name,
                seed,
                recursive,
                all,
                columns,
            } => LogicalPlan::RecursiveCte {
                name,
                seed: Box::new(self.transform(*seed)),
                recursive: Box::new(self.transform(*recursive)),
                all,
                columns,
            },

            LogicalPlan::DerivedTable { input, alias } => LogicalPlan::DerivedTable {
                input: Box::new(self.transform(*input)),
                alias,
            },

            LogicalPlan::Window {
                input,
                window_funcs,
            } => LogicalPlan::Window {
                input: Box::new(self.transform(*input)),
                window_funcs,
            },

            LogicalPlan::InsertSelect {
                table,
                columns,
                source,
                column_map,
                ignore,
                replace,
                on_duplicate,
                view_checks,
            } => LogicalPlan::InsertSelect {
                table,
                columns,
                source: Box::new(self.transform(*source)),
                column_map,
                ignore,
                replace,
                on_duplicate,
                view_checks,
            },

            LogicalPlan::CreateTableAs {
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
            } => LogicalPlan::CreateTableAs {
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
                source: Box::new(self.transform(*source)),
            },

            LogicalPlan::Explain { inner, format } => LogicalPlan::Explain {
                inner: Box::new(self.transform(*inner)),
                format,
            },

            LogicalPlan::MultiDelete {
                source,
                targets,
                non_target_tables,
                ignore,
            } => LogicalPlan::MultiDelete {
                source: Box::new(self.transform(*source)),
                targets,
                non_target_tables,
                ignore,
            },

            LogicalPlan::MultiUpdate {
                source,
                targets,
                assign_order,
                non_target_tables,
                ignore,
            } => LogicalPlan::MultiUpdate {
                source: Box::new(self.transform(*source)),
                targets,
                assign_order,
                non_target_tables,
                ignore,
            },

            // Leaf nodes and other DML/DDL pass through unchanged
            other => other,
        }
    }
}

/// Iterative, stack-safe canonical predicate normalization rule.
///
/// Normalizes filter-context predicates (`Scan.filter`, `Filter.predicate`,
/// `Join.condition` for inner joins, `Update.filter`, `Delete.filter`):
/// - Flattens arbitrarily deep `AND` / `OR` chains without recursion (safe on
///   100,000+ clause chains) and rebuilds balanced trees (depth `O(log n)`).
/// - Folds `col = c1 OR col = c2 ...` and `col IN (...) OR col = c` into a
///   deduplicated `InList` (or single `col = c`), up to [`MAX_IN_ITEMS`].
/// - Intersects `col IN (A) AND col IN (B)` and tightens constant bounds on
///   the same column, folding empty intersections/ranges to `FALSE`.
/// - Deduplicates identical pure conjuncts/disjuncts.
/// - Preserves 3VL semantics, `@var :=` side effects, nondeterministic
///   functions, and observable errors via strict purity guards.
pub struct PredicateNormalize {
    connection_collation: CollationId,
}

impl Default for PredicateNormalize {
    fn default() -> Self {
        Self {
            connection_collation: CollationId::DEFAULT,
        }
    }
}

impl OptimizationRule for PredicateNormalize {
    fn name(&self) -> &'static str {
        "predicate_normalize"
    }

    fn apply(&self, plan: LogicalPlan) -> LogicalPlan {
        self.transform(plan)
    }
}

impl PredicateNormalize {
    pub fn with_collation(connection_collation: CollationId) -> Self {
        Self {
            connection_collation,
        }
    }

    fn transform(&self, plan: LogicalPlan) -> LogicalPlan {
        let cc = self.connection_collation;
        match plan {
            LogicalPlan::Scan {
                table,
                columns,
                filter,
                index_hints,
                include_storage_key,
                scan_lock,
            } => LogicalPlan::Scan {
                table,
                columns,
                filter: filter.map(|p| normalize_filter_predicate_with_collation(p, cc)),
                index_hints,
                include_storage_key,
                scan_lock,
            },

            LogicalPlan::Filter { input, predicate } => LogicalPlan::Filter {
                input: Box::new(self.transform(*input)),
                predicate: normalize_filter_predicate_with_collation(predicate, cc),
            },

            LogicalPlan::Project { input, expressions } => LogicalPlan::Project {
                input: Box::new(self.transform(*input)),
                expressions,
            },

            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
            } => {
                let condition = if join_type == JoinType::Inner {
                    condition.map(|p| normalize_filter_predicate_with_collation(p, cc))
                } else {
                    condition
                };
                LogicalPlan::Join {
                    left: Box::new(self.transform(*left)),
                    right: Box::new(self.transform(*right)),
                    join_type,
                    condition,
                }
            }

            LogicalPlan::Aggregate {
                input,
                group_by,
                aggregates,
                with_rollup,
            } => LogicalPlan::Aggregate {
                input: Box::new(self.transform(*input)),
                group_by,
                aggregates,
                with_rollup,
            },

            LogicalPlan::Sort { input, order_by } => LogicalPlan::Sort {
                input: Box::new(self.transform(*input)),
                order_by,
            },

            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => LogicalPlan::Limit {
                input: Box::new(self.transform(*input)),
                limit,
                offset,
            },

            LogicalPlan::Distinct { input } => LogicalPlan::Distinct {
                input: Box::new(self.transform(*input)),
            },

            LogicalPlan::Union {
                left,
                right,
                op,
                all,
            } => LogicalPlan::Union {
                left: Box::new(self.transform(*left)),
                right: Box::new(self.transform(*right)),
                op,
                all,
            },

            LogicalPlan::RecursiveCte {
                name,
                seed,
                recursive,
                all,
                columns,
            } => LogicalPlan::RecursiveCte {
                name,
                seed: Box::new(self.transform(*seed)),
                recursive: Box::new(self.transform(*recursive)),
                all,
                columns,
            },

            LogicalPlan::DerivedTable { input, alias } => LogicalPlan::DerivedTable {
                input: Box::new(self.transform(*input)),
                alias,
            },

            LogicalPlan::Window {
                input,
                window_funcs,
            } => LogicalPlan::Window {
                input: Box::new(self.transform(*input)),
                window_funcs,
            },

            LogicalPlan::InsertSelect {
                table,
                columns,
                source,
                column_map,
                ignore,
                replace,
                on_duplicate,
                view_checks,
            } => LogicalPlan::InsertSelect {
                table,
                columns,
                source: Box::new(self.transform(*source)),
                column_map,
                ignore,
                replace,
                on_duplicate,
                view_checks,
            },

            LogicalPlan::CreateTableAs {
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
            } => LogicalPlan::CreateTableAs {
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
                source: Box::new(self.transform(*source)),
            },

            LogicalPlan::Update {
                table,
                assignments,
                filter,
                order_by,
                limit,
                index_hints,
                ignore,
                view_checks,
            } => LogicalPlan::Update {
                table,
                assignments,
                filter: filter.map(normalize_filter_predicate),
                order_by,
                limit,
                index_hints,
                ignore,
                view_checks,
            },

            LogicalPlan::Delete {
                table,
                filter,
                order_by,
                limit,
                index_hints,
                ignore,
            } => LogicalPlan::Delete {
                table,
                filter: filter.map(normalize_filter_predicate),
                order_by,
                limit,
                index_hints,
                ignore,
            },

            LogicalPlan::MultiDelete {
                source,
                targets,
                non_target_tables,
                ignore,
            } => LogicalPlan::MultiDelete {
                source: Box::new(self.transform(*source)),
                targets,
                non_target_tables,
                ignore,
            },

            LogicalPlan::MultiUpdate {
                source,
                targets,
                assign_order,
                non_target_tables,
                ignore,
            } => LogicalPlan::MultiUpdate {
                source: Box::new(self.transform(*source)),
                targets,
                assign_order,
                non_target_tables,
                ignore,
            },

            LogicalPlan::Explain { inner, format } => LogicalPlan::Explain {
                inner: Box::new(self.transform(*inner)),
                format,
            },

            other => other,
        }
    }
}

/// Deduplication key for constant datums in `IN` lists and `OR`-equality folding.
/// Keeps `Float` separate from exact numerics so DOUBLE-promoted and exact
/// constants are never silently conflated during optimization.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ConstKey {
    canonical: CanonicalKey,
    is_float: bool,
}

impl ConstKey {
    fn from_datum(d: &Datum, collation: CollationId) -> Self {
        Self {
            canonical: CanonicalKey::from_datum(d, collation),
            is_float: matches!(d, Datum::Float(_)),
        }
    }
}

/// Coarse value family used to guard constant contradiction/bound comparisons
/// so mixed string/numeric predicates are never folded unsafely.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueFamily {
    Numeric,
    String,
    Bool,
    Bytes,
    Timestamp,
    Other,
}

fn value_family(d: &Datum) -> ValueFamily {
    match d {
        Datum::Int(_)
        | Datum::UnsignedInt(_)
        | Datum::Float(_)
        | Datum::Decimal { .. }
        | Datum::Bit { .. } => ValueFamily::Numeric,
        Datum::String(_) => ValueFamily::String,
        Datum::Bool(_) => ValueFamily::Bool,
        Datum::Bytes(_) => ValueFamily::Bytes,
        Datum::Timestamp(_) => ValueFamily::Timestamp,
        _ => ValueFamily::Other,
    }
}

fn column_family(dt: &DataType) -> ValueFamily {
    match dt {
        DataType::TinyInt
        | DataType::SmallInt
        | DataType::Int
        | DataType::BigInt
        | DataType::BigIntUnsigned
        | DataType::Float
        | DataType::Double
        | DataType::Decimal { .. }
        | DataType::Bit(_) => ValueFamily::Numeric,
        DataType::Boolean => ValueFamily::Bool,
        DataType::Varchar(_) | DataType::Text => ValueFamily::String,
        DataType::Blob => ValueFamily::Bytes,
        DataType::Timestamp => ValueFamily::Timestamp,
        DataType::Json | DataType::Geometry => ValueFamily::Other,
    }
}

/// True when comparing constants of `d`'s family against a column of `dt`
/// follows the same ordering/equality semantics as direct constant comparison
/// (i.e. no implicit cross-type coercion such as string->timestamp or string->int).
fn datum_matches_column_type(dt: &DataType, d: &Datum) -> bool {
    let cf = column_family(dt);
    let df = value_family(d);
    cf != ValueFamily::Other && df != ValueFamily::Other && cf == df
}

fn is_volatile_function(name: &str) -> bool {
    matches!(
        name.to_ascii_uppercase().as_str(),
        "RAND"
            | "UUID"
            | "UUID_SHORT"
            | "NOW"
            | "SYSDATE"
            | "CURRENT_TIMESTAMP"
            | "CURDATE"
            | "CURTIME"
            | "CURRENT_DATE"
            | "CURRENT_TIME"
            | "LOCALTIME"
            | "LOCALTIMESTAMP"
            | "UNIX_TIMESTAMP"
            | "SLEEP"
            | "BENCHMARK"
            | "GET_LOCK"
            | "RELEASE_LOCK"
            | "IS_FREE_LOCK"
            | "IS_USED_LOCK"
            | "RELEASE_ALL_LOCKS"
            | "LAST_INSERT_ID"
            | "ROW_COUNT"
            | "CONNECTION_ID"
            | "FOUND_ROWS"
            | "USER"
            | "CURRENT_USER"
            | "CURRENT_ROLE"
            | "SESSION_USER"
            | "SYSTEM_USER"
            | "DATABASE"
            | "SCHEMA"
            | "VERSION"
    )
}

/// Iterative purity check: true iff `root` has no side effects (`@var :=`),
/// user variable reads (which could depend on sibling `@var :=`), subqueries,
/// window functions, or volatile/nondeterministic functions.
fn is_pure_deterministic(root: &ResolvedExpr) -> bool {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            ResolvedExpr::Column(_) | ResolvedExpr::Literal(_) => {}
            ResolvedExpr::UserVariable { .. }
            | ResolvedExpr::SystemVariable { .. }
            | ResolvedExpr::ScalarSubquery { .. }
            | ResolvedExpr::InSubquery { .. }
            | ResolvedExpr::QuantifiedSubquery { .. }
            | ResolvedExpr::ExistsSubquery { .. }
            | ResolvedExpr::WindowFunction { .. } => return false,
            ResolvedExpr::BinaryOp {
                op: BinaryOp::Assign,
                ..
            } => return false,
            ResolvedExpr::BinaryOp { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
            ResolvedExpr::UnaryOp { expr: inner, .. }
            | ResolvedExpr::IsNull { expr: inner, .. }
            | ResolvedExpr::BooleanTest { expr: inner, .. }
            | ResolvedExpr::Cast { expr: inner, .. }
            | ResolvedExpr::Collate { expr: inner, .. } => {
                stack.push(inner);
            }
            ResolvedExpr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                stack.push(high);
                stack.push(low);
                stack.push(inner);
            }
            ResolvedExpr::InList {
                expr: inner, list, ..
            } => {
                for item in list {
                    stack.push(item);
                }
                stack.push(inner);
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for c in conditions {
                    stack.push(c);
                }
                for r in results {
                    stack.push(r);
                }
                if let Some(el) = else_result {
                    stack.push(el);
                }
            }
            ResolvedExpr::Function { name, args, .. } => {
                if is_volatile_function(name) {
                    return false;
                }
                for a in args {
                    stack.push(a);
                }
            }
        }
    }
    true
}

/// Conservative iterative check: true iff evaluating `root` cannot raise a
/// runtime evaluation error (e.g., BIGINT overflow, invalid CAST, invalid
/// function args) and has no side effects. Used to guard contradiction/tautology
/// elimination so observable errors are never silently suppressed.
fn is_error_free_filter_expr(root: &ResolvedExpr) -> bool {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            ResolvedExpr::Column(_) | ResolvedExpr::Literal(_) => {}
            ResolvedExpr::UnaryOp {
                op: UnaryOp::Not | UnaryOp::Plus,
                expr: inner,
                ..
            } => {
                stack.push(inner);
            }
            ResolvedExpr::UnaryOp {
                op: UnaryOp::Neg,
                expr: inner,
                ..
            } => {
                // Unary negation of a constant literal is safe (already folded or
                // promotes to Decimal); negation of a column can overflow i64::MIN.
                if try_const_datum(inner).is_none() {
                    return false;
                }
            }
            ResolvedExpr::IsNull { expr: inner, .. }
            | ResolvedExpr::BooleanTest { expr: inner, .. }
            | ResolvedExpr::Collate { expr: inner, .. } => {
                stack.push(inner);
            }
            ResolvedExpr::BinaryOp {
                left,
                op:
                    BinaryOp::Eq
                    | BinaryOp::NotEq
                    | BinaryOp::Lt
                    | BinaryOp::LtEq
                    | BinaryOp::Gt
                    | BinaryOp::GtEq
                    | BinaryOp::Spaceship
                    | BinaryOp::And
                    | BinaryOp::Or
                    | BinaryOp::Xor,
                right,
                ..
            } => {
                stack.push(right);
                stack.push(left);
            }
            ResolvedExpr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                stack.push(high);
                stack.push(low);
                stack.push(inner);
            }
            ResolvedExpr::InList {
                expr: inner, list, ..
            } => {
                for item in list {
                    stack.push(item);
                }
                stack.push(inner);
            }
            _ => return false,
        }
    }
    true
}

/// Fold a compile-time constant literal (or unary `+`/`-` on a literal).
/// Returns `None` for `Literal::Placeholder(_)` and non-constant expressions.
fn try_const_datum(expr: &ResolvedExpr) -> Option<Datum> {
    match expr {
        ResolvedExpr::Collate { expr: inner, .. } => try_const_datum(inner),
        ResolvedExpr::Literal(Literal::Placeholder(_)) => None,
        ResolvedExpr::Literal(lit) => Some(Datum::from_literal(lit)),
        ResolvedExpr::UnaryOp {
            op: UnaryOp::Plus,
            expr: inner,
            ..
        } => try_const_datum(inner),
        ResolvedExpr::UnaryOp {
            op: UnaryOp::Neg,
            expr: inner,
            ..
        } => {
            let val = try_const_datum(inner)?;
            match eval_unary_op(&UnaryOp::Neg, &val) {
                Ok(v) => Some(v),
                Err(_) => match val {
                    Datum::UnsignedInt(u) => Some(Datum::Decimal {
                        value: -(u as i128),
                        scale: 0,
                    }),
                    Datum::Int(i) => Some(Datum::Decimal {
                        value: -(i as i128),
                        scale: 0,
                    }),
                    _ => None,
                },
            }
        }
        _ => None,
    }
}

/// Iteratively flatten a tree of `target_op` (`And` or `Or`) by value into
/// left-to-right terms without recursion or recursive `Drop`.
fn flatten_binary_owned(root: ResolvedExpr, target_op: BinaryOp) -> Vec<ResolvedExpr> {
    let mut stack = vec![root];
    let mut out = Vec::new();
    while let Some(node) = stack.pop() {
        match node {
            ResolvedExpr::BinaryOp {
                left, op, right, ..
            } if op == target_op => {
                stack.push(*right);
                stack.push(*left);
            }
            other => out.push(other),
        }
    }
    out
}

/// Rebuild a non-empty list of expressions into a balanced binary tree of `op`
/// (`O(log n)` depth), preserving left-to-right evaluation order with zero recursion.
fn rebuild_balanced(mut items: Vec<ResolvedExpr>, op: BinaryOp) -> ResolvedExpr {
    debug_assert!(!items.is_empty());
    while items.len() > 1 {
        let mut next = Vec::with_capacity(items.len().div_ceil(2));
        let mut iter = items.into_iter();
        while let Some(left) = iter.next() {
            if let Some(right) = iter.next() {
                next.push(ResolvedExpr::BinaryOp {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                    result_type: DataType::Boolean,
                });
            } else {
                next.push(left);
            }
        }
        items = next;
    }
    items.pop().unwrap()
}

/// Build a canonical structural string fingerprint for deduplicating pure
/// leaf expressions (only called on small/medium subtrees within budget).
fn structural_key(root: &ResolvedExpr) -> Option<String> {
    let mut out = String::new();
    let mut stack = vec![root];
    let mut visited = 0usize;
    while let Some(expr) = stack.pop() {
        visited += 1;
        if visited > 128 {
            return None;
        }
        match expr {
            ResolvedExpr::Column(c) => {
                out.push_str(&format!("C({},{});", c.index, c.is_outer_ref));
            }
            ResolvedExpr::Literal(lit) => {
                out.push_str(&format!("L({:?});", lit));
            }
            ResolvedExpr::BinaryOp {
                left, op, right, ..
            } => {
                out.push_str(&format!("B({:?});", op));
                stack.push(right);
                stack.push(left);
            }
            ResolvedExpr::UnaryOp { op, expr: e, .. } => {
                out.push_str(&format!("U({:?});", op));
                stack.push(e);
            }
            ResolvedExpr::IsNull { expr: e, negated } => {
                out.push_str(&format!("N({});", negated));
                stack.push(e);
            }
            ResolvedExpr::BooleanTest { expr: e, test } => {
                out.push_str(&format!("T({:?});", test));
                stack.push(e);
            }
            ResolvedExpr::Between {
                expr: e,
                low,
                high,
                negated,
            } => {
                out.push_str(&format!("BW({});", negated));
                stack.push(high);
                stack.push(low);
                stack.push(e);
            }
            ResolvedExpr::InList {
                expr: e,
                list,
                negated,
            } => {
                if list.len() > 64 {
                    return None;
                }
                out.push_str(&format!("IN({},{});", negated, list.len()));
                for item in list {
                    stack.push(item);
                }
                stack.push(e);
            }
            ResolvedExpr::Function { name, args, .. } => {
                out.push_str(&format!("F({},{});", name.to_ascii_uppercase(), args.len()));
                for a in args {
                    stack.push(a);
                }
            }
            ResolvedExpr::Cast {
                expr: e,
                target_type,
                ..
            } => {
                out.push_str(&format!("CS({:?});", target_type));
                stack.push(e);
            }
            ResolvedExpr::Collate {
                expr: e,
                collation,
                coercibility,
            } => {
                out.push_str(&format!("CL({:?},{:?});", collation, coercibility));
                stack.push(e);
            }
            _ => return None,
        }
    }
    Some(out)
}

/// Public entry point for iterative filter-context predicate normalization.
pub fn normalize_filter_predicate(root: ResolvedExpr) -> ResolvedExpr {
    normalize_filter_predicate_with_collation(root, CollationId::DEFAULT)
}

/// Filter-context predicate normalization with explicit connection collation.
pub fn normalize_filter_predicate_with_collation(
    root: ResolvedExpr,
    conn_col: CollationId,
) -> ResolvedExpr {
    enum Frame {
        Enter(ResolvedExpr),
        BuildAnd(usize),
        BuildOr(usize),
    }

    let mut frames = vec![Frame::Enter(root)];
    let mut values: Vec<ResolvedExpr> = Vec::new();
    let mut budget = MAX_NORM_NODES;

    while let Some(frame) = frames.pop() {
        match frame {
            Frame::Enter(expr) => match expr {
                ResolvedExpr::BinaryOp {
                    op: BinaryOp::And, ..
                } => {
                    let terms = flatten_binary_owned(expr, BinaryOp::And);
                    let count = terms.len();
                    frames.push(Frame::BuildAnd(count));
                    for t in terms.into_iter().rev() {
                        frames.push(Frame::Enter(t));
                    }
                }
                ResolvedExpr::BinaryOp {
                    op: BinaryOp::Or, ..
                } => {
                    let terms = flatten_binary_owned(expr, BinaryOp::Or);
                    let count = terms.len();
                    frames.push(Frame::BuildOr(count));
                    for t in terms.into_iter().rev() {
                        frames.push(Frame::Enter(t));
                    }
                }
                other => {
                    let simplified = simplify_leaf_filter(other, conn_col);
                    values.push(simplified);
                }
            },
            Frame::BuildOr(n) => {
                let start = values.len() - n;
                let disjuncts: Vec<ResolvedExpr> = values.drain(start..).collect();
                let res = simplify_or(disjuncts, &mut budget, conn_col);
                values.push(res);
            }
            Frame::BuildAnd(n) => {
                let start = values.len() - n;
                let conjuncts: Vec<ResolvedExpr> = values.drain(start..).collect();
                let res = simplify_and(conjuncts, &mut budget, conn_col);
                values.push(res);
            }
        }
    }

    values
        .pop()
        .unwrap_or(ResolvedExpr::Literal(Literal::Boolean(true)))
}

fn simplify_leaf_filter(expr: ResolvedExpr, conn_col: CollationId) -> ResolvedExpr {
    match expr {
        ResolvedExpr::InList {
            expr: lhs,
            list,
            negated,
        } => {
            if !is_pure_deterministic(&lhs) {
                return ResolvedExpr::InList {
                    expr: lhs,
                    list,
                    negated,
                };
            }
            // Check whether every list item is a compile-time constant
            let mut const_items: Vec<(Datum, ResolvedExpr)> = Vec::with_capacity(list.len());
            let mut all_const = true;
            for item in &list {
                if let Some(d) = try_const_datum(item) {
                    const_items.push((d, item.clone()));
                } else {
                    all_const = false;
                    break;
                }
            }
            if !all_const {
                return ResolvedExpr::InList {
                    expr: lhs,
                    list,
                    negated,
                };
            }

            let mut attrs = Vec::with_capacity(list.len() + 1);
            attrs.push(lhs.collation_attr(conn_col));
            for item in &list {
                attrs.push(item.collation_attr(conn_col));
            }
            let Ok(in_attr) = crate::collation::derive_collation_many(&attrs, "IN", true) else {
                return ResolvedExpr::InList {
                    expr: lhs,
                    list,
                    negated,
                };
            };
            let in_collation = in_attr.collation;

            let lhs_safe = is_error_free_filter_expr(&lhs);
            let mut has_null = false;
            let mut seen = HashSet::new();
            let mut deduped = Vec::with_capacity(const_items.len());
            for (d, item_expr) in const_items {
                if d.is_null() {
                    has_null = true;
                    continue;
                }
                if seen.insert(ConstKey::from_datum(&d, in_collation)) {
                    deduped.push(item_expr);
                }
            }

            if negated {
                if has_null && lhs_safe {
                    // `x NOT IN (..., NULL)` can never be TRUE.
                    return ResolvedExpr::Literal(Literal::Boolean(false));
                }
                if has_null {
                    // Keep original NULL so error-prone LHS still evaluates.
                    deduped.push(ResolvedExpr::Literal(Literal::Null));
                }
                if deduped.is_empty() && lhs_safe {
                    return ResolvedExpr::Literal(Literal::Boolean(true));
                }
                ResolvedExpr::InList {
                    expr: lhs,
                    list: deduped,
                    negated: true,
                }
            } else {
                // Filter context: NULL items in positive IN can never make it TRUE.
                if deduped.is_empty() && lhs_safe {
                    return ResolvedExpr::Literal(Literal::Boolean(false));
                }
                if deduped.len() == 1 {
                    return ResolvedExpr::BinaryOp {
                        left: lhs,
                        op: BinaryOp::Eq,
                        right: Box::new(deduped.pop().unwrap()),
                        result_type: DataType::Boolean,
                    };
                }
                ResolvedExpr::InList {
                    expr: lhs,
                    list: deduped,
                    negated: false,
                }
            }
        }

        ResolvedExpr::Between {
            expr: lhs,
            low,
            high,
            negated: false,
        } => {
            if is_pure_deterministic(&lhs) && is_error_free_filter_expr(&lhs) {
                if let (Some(ld), Some(hd)) = (try_const_datum(&low), try_const_datum(&high)) {
                    if ld.is_null() || hd.is_null() {
                        return ResolvedExpr::Literal(Literal::Boolean(false));
                    }
                    let lhs_ty = lhs.data_type();
                    if datum_matches_column_type(&lhs_ty, &ld)
                        && datum_matches_column_type(&lhs_ty, &hd)
                    {
                        if let Ok(btw_attr) = crate::collation::derive_collation_many(
                            &[
                                lhs.collation_attr(conn_col),
                                low.collation_attr(conn_col),
                                high.collation_attr(conn_col),
                            ],
                            "BETWEEN",
                            true,
                        ) {
                            let col = btw_attr.collation;
                            if ld.sql_cmp(&hd, col).is_gt() {
                                return ResolvedExpr::Literal(Literal::Boolean(false));
                            }
                            if ld.sql_eq(&hd, col) {
                                return ResolvedExpr::BinaryOp {
                                    left: lhs,
                                    op: BinaryOp::Eq,
                                    right: low,
                                    result_type: DataType::Boolean,
                                };
                            }
                        }
                    }
                }
            }
            ResolvedExpr::Between {
                expr: lhs,
                low,
                high,
                negated: false,
            }
        }

        ResolvedExpr::BinaryOp {
            left,
            op,
            right,
            result_type,
        } if matches!(
            op,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        ) =>
        {
            match (try_const_datum(&left), try_const_datum(&right)) {
                (Some(ld), Some(rd)) => {
                    if ld.is_null() || rd.is_null() {
                        return ResolvedExpr::Literal(Literal::Boolean(false));
                    }
                    if value_family(&ld) == value_family(&rd) {
                        if let Ok(cmp_col) =
                            ResolvedExpr::comparison_collation(&left, &right, "=", conn_col)
                        {
                            let cmp = ld.sql_cmp(&rd, cmp_col);
                            let res = match op {
                                BinaryOp::Eq => cmp.is_eq(),
                                BinaryOp::NotEq => cmp.is_ne(),
                                BinaryOp::Lt => cmp.is_lt(),
                                BinaryOp::LtEq => cmp.is_le(),
                                BinaryOp::Gt => cmp.is_gt(),
                                BinaryOp::GtEq => cmp.is_ge(),
                                _ => unreachable!(),
                            };
                            return ResolvedExpr::Literal(Literal::Boolean(res));
                        }
                    }
                }
                (Some(ld), None) if ld.is_null() && is_error_free_filter_expr(&right) => {
                    return ResolvedExpr::Literal(Literal::Boolean(false));
                }
                (None, Some(rd)) if rd.is_null() && is_error_free_filter_expr(&left) => {
                    return ResolvedExpr::Literal(Literal::Boolean(false));
                }
                _ => {}
            }
            ResolvedExpr::BinaryOp {
                left,
                op,
                right,
                result_type,
            }
        }

        other => other,
    }
}

/// Extract `(col, value_expr, optional_const_datum)` from `col = val` or `val = col`
/// where `col` is a non-outer-ref column and `val` is either a constant datum or
/// a `?` placeholder.
fn extract_col_eq_const_or_param(
    expr: &ResolvedExpr,
    conn_col: CollationId,
) -> Option<(ResolvedColumn, ResolvedExpr, Option<Datum>)> {
    let ResolvedExpr::BinaryOp {
        left,
        op: BinaryOp::Eq,
        right,
        ..
    } = expr
    else {
        return None;
    };
    let check_rhs = |rhs: &ResolvedExpr| -> Option<Option<Datum>> {
        if matches!(rhs, ResolvedExpr::Literal(Literal::Placeholder(_))) {
            Some(None)
        } else {
            try_const_datum(rhs).map(Some)
        }
    };
    if let ResolvedExpr::Column(col) = left.as_ref() {
        if !col.is_outer_ref {
            if matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
                && ResolvedExpr::comparison_collation(left, right, "=", conn_col).ok()
                    != Some(col.collation)
            {
                return None;
            }
            if let Some(d_opt) = check_rhs(right) {
                return Some((col.clone(), right.as_ref().clone(), d_opt));
            }
        }
    }
    if let ResolvedExpr::Column(col) = right.as_ref() {
        if !col.is_outer_ref {
            if matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
                && ResolvedExpr::comparison_collation(left, right, "=", conn_col).ok()
                    != Some(col.collation)
            {
                return None;
            }
            if let Some(d_opt) = check_rhs(left) {
                return Some((col.clone(), left.as_ref().clone(), d_opt));
            }
        }
    }
    None
}

type ConstOrParamItem = (ResolvedExpr, Option<Datum>);

/// Extract `(col, items)` from `col IN (c1, c2, ...)` (`negated == false`) where
/// every item is a constant datum or `?` placeholder.
fn extract_col_in_consts_or_params(
    expr: &ResolvedExpr,
    conn_col: CollationId,
) -> Option<(ResolvedColumn, Vec<ConstOrParamItem>)> {
    let ResolvedExpr::InList {
        expr: lhs,
        list,
        negated: false,
    } = expr
    else {
        return None;
    };
    let ResolvedExpr::Column(col) = lhs.as_ref() else {
        return None;
    };
    if col.is_outer_ref {
        return None;
    }
    let mut out = Vec::with_capacity(list.len());
    let is_str = matches!(col.data_type, DataType::Varchar(_) | DataType::Text);
    for item in list {
        if is_str
            && ResolvedExpr::comparison_collation(lhs, item, "IN", conn_col).ok()
                != Some(col.collation)
        {
            return None;
        }
        if matches!(item, ResolvedExpr::Literal(Literal::Placeholder(_))) {
            out.push((item.clone(), None));
        } else {
            let d = try_const_datum(item)?;
            out.push((item.clone(), Some(d)));
        }
    }
    Some((col.clone(), out))
}

struct OrInGroup {
    col: ResolvedColumn,
    seen: HashSet<ConstKey>,
    items: Vec<ResolvedExpr>,
    slot_index: usize,
}

fn simplify_or(
    disjuncts: Vec<ResolvedExpr>,
    budget: &mut usize,
    conn_col: CollationId,
) -> ResolvedExpr {
    if disjuncts.is_empty() {
        return ResolvedExpr::Literal(Literal::Boolean(false));
    }
    if disjuncts.len() == 1 {
        return disjuncts.into_iter().next().unwrap();
    }

    // Purity guard: if any disjunct has side effects, volatile functions, or
    // subqueries, preserve original evaluation order verbatim.
    if !disjuncts.iter().all(is_pure_deterministic) {
        return rebuild_balanced(disjuncts, BinaryOp::Or);
    }

    let all_error_free = disjuncts.iter().all(is_error_free_filter_expr);
    if !all_error_free {
        return rebuild_balanced(disjuncts, BinaryOp::Or);
    }

    enum OrSlot {
        Expr(ResolvedExpr),
        Group(usize), // index into `groups`
    }

    let mut slots: Vec<OrSlot> = Vec::new();
    let mut groups: Vec<OrInGroup> = Vec::new();
    let mut col_to_group: HashMap<usize, usize> = HashMap::new();
    let mut seen_other: HashSet<String> = HashSet::new();

    for d in disjuncts {
        match &d {
            ResolvedExpr::Literal(Literal::Boolean(true)) if all_error_free => {
                return ResolvedExpr::Literal(Literal::Boolean(true));
            }
            ResolvedExpr::Literal(Literal::Boolean(false))
            | ResolvedExpr::Literal(Literal::Null) => {
                continue;
            }
            _ => {}
        }

        if let Some((col, val_expr, const_opt)) = extract_col_eq_const_or_param(&d, conn_col) {
            if let Some(ref datum) = const_opt {
                if datum.is_null() {
                    continue;
                }
            }
            let g_idx = if let Some(&idx) = col_to_group.get(&col.index) {
                idx
            } else {
                let idx = groups.len();
                let slot_index = slots.len();
                slots.push(OrSlot::Group(idx));
                groups.push(OrInGroup {
                    col: col.clone(),
                    seen: HashSet::new(),
                    items: Vec::new(),
                    slot_index,
                });
                col_to_group.insert(col.index, idx);
                idx
            };
            let g = &mut groups[g_idx];
            if g.items.len() < MAX_IN_ITEMS {
                match const_opt {
                    Some(datum) => {
                        if g.seen.insert(ConstKey::from_datum(&datum, g.col.collation)) {
                            g.items.push(val_expr);
                        }
                    }
                    None => {
                        g.items.push(val_expr);
                    }
                }
                continue;
            }
        } else if let Some((col, items)) = extract_col_in_consts_or_params(&d, conn_col) {
            let g_idx = if let Some(&idx) = col_to_group.get(&col.index) {
                idx
            } else {
                let idx = groups.len();
                let slot_index = slots.len();
                slots.push(OrSlot::Group(idx));
                groups.push(OrInGroup {
                    col: col.clone(),
                    seen: HashSet::new(),
                    items: Vec::new(),
                    slot_index,
                });
                col_to_group.insert(col.index, idx);
                idx
            };
            let g = &mut groups[g_idx];
            if g.items.len() + items.len() <= MAX_IN_ITEMS {
                for (val_expr, const_opt) in items {
                    match const_opt {
                        Some(datum) => {
                            if datum.is_null() {
                                continue;
                            }
                            if g.seen.insert(ConstKey::from_datum(&datum, g.col.collation)) {
                                g.items.push(val_expr);
                            }
                        }
                        None => {
                            g.items.push(val_expr);
                        }
                    }
                }
                continue;
            }
        }

        if *budget > 0 {
            *budget -= 1;
            if let Some(key) = structural_key(&d) {
                if !seen_other.insert(key) {
                    continue;
                }
            }
        }
        slots.push(OrSlot::Expr(d));
    }

    let mut group_opts: Vec<Option<OrInGroup>> = groups.into_iter().map(Some).collect();
    let mut out = Vec::with_capacity(slots.len());
    for slot in slots {
        match slot {
            OrSlot::Expr(e) => out.push(e),
            OrSlot::Group(idx) => {
                let Some(mut g) = group_opts[idx].take() else {
                    continue;
                };
                let _ = g.slot_index;
                match g.items.len() {
                    0 => {}
                    1 => out.push(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::Column(g.col)),
                        op: BinaryOp::Eq,
                        right: Box::new(g.items.pop().unwrap()),
                        result_type: DataType::Boolean,
                    }),
                    _ => out.push(ResolvedExpr::InList {
                        expr: Box::new(ResolvedExpr::Column(g.col)),
                        list: g.items,
                        negated: false,
                    }),
                }
            }
        }
    }

    if out.is_empty() {
        ResolvedExpr::Literal(Literal::Boolean(false))
    } else {
        rebuild_balanced(out, BinaryOp::Or)
    }
}

struct ColAndDomain {
    col: ResolvedColumn,
    /// Single constant equality (`col = c`)
    eq: Option<(Datum, ResolvedExpr)>,
    /// Intersected constant IN list (`col IN (c1, c2, ...)`)
    in_set: Option<Vec<(Datum, ResolvedExpr)>>,
    /// Tightest constant lower bound `(value, inclusive, value_expr)`
    low: Option<(Datum, bool, ResolvedExpr)>,
    /// Tightest constant upper bound `(value, inclusive, value_expr)`
    high: Option<(Datum, bool, ResolvedExpr)>,
    /// Any additional predicates on this column that couldn't be compared
    /// statically (e.g., mixed value families)
    extra: Vec<ResolvedExpr>,
}

impl ColAndDomain {
    fn new(col: ResolvedColumn) -> Self {
        Self {
            col,
            eq: None,
            in_set: None,
            low: None,
            high: None,
            extra: Vec::new(),
        }
    }

    /// Add `col = val`. Returns `false` on proven contradiction.
    fn add_eq(&mut self, val: Datum, expr: ResolvedExpr) -> bool {
        if val.is_null() {
            return false;
        }
        if let Some((ref cur, _)) = self.eq {
            if value_family(cur) == value_family(&val) {
                return cur.sql_eq(&val, self.col.collation);
            }
            self.extra.push(ResolvedExpr::BinaryOp {
                left: Box::new(ResolvedExpr::Column(self.col.clone())),
                op: BinaryOp::Eq,
                right: Box::new(expr),
                result_type: DataType::Boolean,
            });
            return true;
        }
        self.eq = Some((val, expr));
        true
    }

    /// Add `col IN (vals...)`. Returns `false` on proven contradiction.
    fn add_in(&mut self, vals: Vec<(Datum, ResolvedExpr)>) -> bool {
        let non_null: Vec<(Datum, ResolvedExpr)> =
            vals.into_iter().filter(|(d, _)| !d.is_null()).collect();
        if non_null.is_empty() {
            return false;
        }
        match self.in_set.take() {
            None => {
                self.in_set = Some(non_null);
                true
            }
            Some(existing) => {
                // Intersect existing with non_null using Datum::sql_eq (via
                // exact/float key lookup for O(n + m) performance on large sets).
                let col = self.col.collation;
                let rhs_keys: HashSet<ConstKey> = non_null
                    .iter()
                    .map(|(d, _)| ConstKey::from_datum(d, col))
                    .collect();
                let rhs_has_float = non_null.iter().any(|(d, _)| matches!(d, Datum::Float(_)));
                let mut intersected = Vec::new();
                for (d, e) in existing {
                    let matched = if !rhs_has_float && !matches!(d, Datum::Float(_)) {
                        rhs_keys.contains(&ConstKey::from_datum(&d, col))
                    } else {
                        non_null.iter().any(|(rd, _)| d.sql_eq(rd, col))
                    };
                    if matched {
                        intersected.push((d, e));
                    }
                }
                if intersected.is_empty() {
                    return false;
                }
                self.in_set = Some(intersected);
                true
            }
        }
    }

    /// Add `col > val` or `col >= val`.
    fn add_low(&mut self, val: Datum, inclusive: bool, val_expr: ResolvedExpr) -> bool {
        if val.is_null() {
            return false;
        }
        match &mut self.low {
            None => {
                self.low = Some((val, inclusive, val_expr));
                true
            }
            Some((cur_val, cur_inc, cur_expr)) => {
                if value_family(cur_val) != value_family(&val) {
                    self.extra.push(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::Column(self.col.clone())),
                        op: if inclusive {
                            BinaryOp::GtEq
                        } else {
                            BinaryOp::Gt
                        },
                        right: Box::new(val_expr),
                        result_type: DataType::Boolean,
                    });
                    return true;
                }
                let cmp = val.sql_cmp(cur_val, self.col.collation);
                if cmp.is_gt() || (cmp.is_eq() && !inclusive && *cur_inc) {
                    *cur_val = val;
                    *cur_inc = inclusive;
                    *cur_expr = val_expr;
                }
                true
            }
        }
    }

    /// Add `col < val` or `col <= val`.
    fn add_high(&mut self, val: Datum, inclusive: bool, val_expr: ResolvedExpr) -> bool {
        if val.is_null() {
            return false;
        }
        match &mut self.high {
            None => {
                self.high = Some((val, inclusive, val_expr));
                true
            }
            Some((cur_val, cur_inc, cur_expr)) => {
                if value_family(cur_val) != value_family(&val) {
                    self.extra.push(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::Column(self.col.clone())),
                        op: if inclusive {
                            BinaryOp::LtEq
                        } else {
                            BinaryOp::Lt
                        },
                        right: Box::new(val_expr),
                        result_type: DataType::Boolean,
                    });
                    return true;
                }
                let cmp = val.sql_cmp(cur_val, self.col.collation);
                if cmp.is_lt() || (cmp.is_eq() && !inclusive && *cur_inc) {
                    *cur_val = val;
                    *cur_inc = inclusive;
                    *cur_expr = val_expr;
                }
                true
            }
        }
    }

    /// Reconcile `eq`, `in_set`, `low`, `high` and emit minimal conjuncts.
    /// Returns `None` on proven contradiction.
    fn finish(mut self) -> Option<Vec<ResolvedExpr>> {
        let mut out = Vec::new();

        let col = self.col.collation;
        // 1. Check low vs high bounds
        if let (Some((lv, li, le)), Some((hv, hi, _))) = (&self.low, &self.high) {
            if value_family(lv) == value_family(hv) {
                let cmp = lv.sql_cmp(hv, col);
                if cmp.is_gt() || (cmp.is_eq() && (!*li || !*hi)) {
                    return None;
                }
                if cmp.is_eq() && *li && *hi {
                    // x >= c AND x <= c -> x = c
                    let val = lv.clone();
                    let expr = le.clone();
                    self.low = None;
                    self.high = None;
                    if !self.add_eq(val, expr) {
                        return None;
                    }
                }
            }
        }

        // 2. If `eq` is set, validate against `in_set`, `low`, and `high`
        if let Some((eq_val, eq_expr)) = self.eq.take() {
            if let Some(in_vals) = self.in_set.take() {
                if !in_vals.iter().any(|(d, _)| eq_val.sql_eq(d, col)) {
                    // Only declare contradiction if all in_vals share family with eq_val
                    if in_vals
                        .iter()
                        .all(|(d, _)| value_family(d) == value_family(&eq_val))
                    {
                        return None;
                    }
                    // Otherwise retain the IN list
                    out.push(ResolvedExpr::InList {
                        expr: Box::new(ResolvedExpr::Column(self.col.clone())),
                        list: in_vals.into_iter().map(|(_, e)| e).collect(),
                        negated: false,
                    });
                }
            }
            if let Some((lv, li, le)) = self.low.take() {
                if value_family(&eq_val) == value_family(&lv) {
                    let cmp = eq_val.sql_cmp(&lv, col);
                    let ok = if li { cmp.is_ge() } else { cmp.is_gt() };
                    if !ok {
                        return None;
                    }
                } else {
                    out.push(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::Column(self.col.clone())),
                        op: if li { BinaryOp::GtEq } else { BinaryOp::Gt },
                        right: Box::new(le),
                        result_type: DataType::Boolean,
                    });
                }
            }
            if let Some((hv, hi, he)) = self.high.take() {
                if value_family(&eq_val) == value_family(&hv) {
                    let cmp = eq_val.sql_cmp(&hv, col);
                    let ok = if hi { cmp.is_le() } else { cmp.is_lt() };
                    if !ok {
                        return None;
                    }
                } else {
                    out.push(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::Column(self.col.clone())),
                        op: if hi { BinaryOp::LtEq } else { BinaryOp::Lt },
                        right: Box::new(he),
                        result_type: DataType::Boolean,
                    });
                }
            }
            out.push(ResolvedExpr::BinaryOp {
                left: Box::new(ResolvedExpr::Column(self.col.clone())),
                op: BinaryOp::Eq,
                right: Box::new(eq_expr),
                result_type: DataType::Boolean,
            });
            out.extend(self.extra);
            return Some(out);
        }

        // 3. If `in_set` is set, filter it against same-family `low`/`high` bounds
        if let Some(mut in_vals) = self.in_set.take() {
            if let Some((lv, li, le)) = self.low.take() {
                if in_vals
                    .iter()
                    .all(|(d, _)| value_family(d) == value_family(&lv))
                {
                    in_vals.retain(|(d, _)| {
                        let cmp = d.sql_cmp(&lv, col);
                        if li {
                            cmp.is_ge()
                        } else {
                            cmp.is_gt()
                        }
                    });
                } else {
                    out.push(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::Column(self.col.clone())),
                        op: if li { BinaryOp::GtEq } else { BinaryOp::Gt },
                        right: Box::new(le),
                        result_type: DataType::Boolean,
                    });
                }
            }
            if let Some((hv, hi, he)) = self.high.take() {
                if in_vals
                    .iter()
                    .all(|(d, _)| value_family(d) == value_family(&hv))
                {
                    in_vals.retain(|(d, _)| {
                        let cmp = d.sql_cmp(&hv, col);
                        if hi {
                            cmp.is_le()
                        } else {
                            cmp.is_lt()
                        }
                    });
                } else {
                    out.push(ResolvedExpr::BinaryOp {
                        left: Box::new(ResolvedExpr::Column(self.col.clone())),
                        op: if hi { BinaryOp::LtEq } else { BinaryOp::Lt },
                        right: Box::new(he),
                        result_type: DataType::Boolean,
                    });
                }
            }
            match in_vals.len() {
                0 => return None,
                1 => out.push(ResolvedExpr::BinaryOp {
                    left: Box::new(ResolvedExpr::Column(self.col.clone())),
                    op: BinaryOp::Eq,
                    right: Box::new(in_vals.pop().unwrap().1),
                    result_type: DataType::Boolean,
                }),
                _ => out.push(ResolvedExpr::InList {
                    expr: Box::new(ResolvedExpr::Column(self.col.clone())),
                    list: in_vals.into_iter().map(|(_, e)| e).collect(),
                    negated: false,
                }),
            }
            out.extend(self.extra);
            return Some(out);
        }

        // 4. Emit surviving range bounds
        if let Some((_, li, le)) = self.low {
            out.push(ResolvedExpr::BinaryOp {
                left: Box::new(ResolvedExpr::Column(self.col.clone())),
                op: if li { BinaryOp::GtEq } else { BinaryOp::Gt },
                right: Box::new(le),
                result_type: DataType::Boolean,
            });
        }
        if let Some((_, hi, he)) = self.high {
            out.push(ResolvedExpr::BinaryOp {
                left: Box::new(ResolvedExpr::Column(self.col.clone())),
                op: if hi { BinaryOp::LtEq } else { BinaryOp::Lt },
                right: Box::new(he),
                result_type: DataType::Boolean,
            });
        }
        out.extend(self.extra);
        Some(out)
    }
}

enum ConstColPred {
    Eq(ResolvedColumn, Datum, ResolvedExpr),
    In(ResolvedColumn, Vec<(Datum, ResolvedExpr)>),
    Bound {
        col: ResolvedColumn,
        lower: bool,
        inclusive: bool,
        datum: Datum,
        val_expr: ResolvedExpr,
    },
    Between {
        col: ResolvedColumn,
        low: (Datum, ResolvedExpr),
        high: (Datum, ResolvedExpr),
    },
}

fn classify_const_col_pred(expr: &ResolvedExpr, conn_col: CollationId) -> Option<ConstColPred> {
    match expr {
        ResolvedExpr::BinaryOp {
            left, op, right, ..
        } => {
            if let ResolvedExpr::Column(col) = left.as_ref() {
                if !col.is_outer_ref {
                    if matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
                        && ResolvedExpr::comparison_collation(left, right, "=", conn_col).ok()
                            != Some(col.collation)
                    {
                        return None;
                    }
                    if let Some(d) = try_const_datum(right) {
                        if !d.is_null() && !datum_matches_column_type(&col.data_type, &d) {
                            return None;
                        }
                        return match op {
                            BinaryOp::Eq => {
                                Some(ConstColPred::Eq(col.clone(), d, right.as_ref().clone()))
                            }
                            BinaryOp::Gt => Some(ConstColPred::Bound {
                                col: col.clone(),
                                lower: true,
                                inclusive: false,
                                datum: d,
                                val_expr: right.as_ref().clone(),
                            }),
                            BinaryOp::GtEq => Some(ConstColPred::Bound {
                                col: col.clone(),
                                lower: true,
                                inclusive: true,
                                datum: d,
                                val_expr: right.as_ref().clone(),
                            }),
                            BinaryOp::Lt => Some(ConstColPred::Bound {
                                col: col.clone(),
                                lower: false,
                                inclusive: false,
                                datum: d,
                                val_expr: right.as_ref().clone(),
                            }),
                            BinaryOp::LtEq => Some(ConstColPred::Bound {
                                col: col.clone(),
                                lower: false,
                                inclusive: true,
                                datum: d,
                                val_expr: right.as_ref().clone(),
                            }),
                            _ => None,
                        };
                    }
                }
            }
            if let ResolvedExpr::Column(col) = right.as_ref() {
                if !col.is_outer_ref {
                    if matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
                        && ResolvedExpr::comparison_collation(left, right, "=", conn_col).ok()
                            != Some(col.collation)
                    {
                        return None;
                    }
                    if let Some(d) = try_const_datum(left) {
                        if !d.is_null() && !datum_matches_column_type(&col.data_type, &d) {
                            return None;
                        }
                        return match op {
                            BinaryOp::Eq => {
                                Some(ConstColPred::Eq(col.clone(), d, left.as_ref().clone()))
                            }
                            BinaryOp::Lt => Some(ConstColPred::Bound {
                                col: col.clone(),
                                lower: true,
                                inclusive: false,
                                datum: d,
                                val_expr: left.as_ref().clone(),
                            }),
                            BinaryOp::LtEq => Some(ConstColPred::Bound {
                                col: col.clone(),
                                lower: true,
                                inclusive: true,
                                datum: d,
                                val_expr: left.as_ref().clone(),
                            }),
                            BinaryOp::Gt => Some(ConstColPred::Bound {
                                col: col.clone(),
                                lower: false,
                                inclusive: false,
                                datum: d,
                                val_expr: left.as_ref().clone(),
                            }),
                            BinaryOp::GtEq => Some(ConstColPred::Bound {
                                col: col.clone(),
                                lower: false,
                                inclusive: true,
                                datum: d,
                                val_expr: left.as_ref().clone(),
                            }),
                            _ => None,
                        };
                    }
                }
            }
            None
        }
        ResolvedExpr::InList {
            expr: lhs,
            list,
            negated: false,
        } => {
            let ResolvedExpr::Column(col) = lhs.as_ref() else {
                return None;
            };
            if col.is_outer_ref {
                return None;
            }
            let mut vals = Vec::with_capacity(list.len());
            let is_str = matches!(col.data_type, DataType::Varchar(_) | DataType::Text);
            for item in list {
                if is_str
                    && ResolvedExpr::comparison_collation(lhs, item, "IN", conn_col).ok()
                        != Some(col.collation)
                {
                    return None;
                }
                let d = try_const_datum(item)?;
                if !d.is_null() && !datum_matches_column_type(&col.data_type, &d) {
                    return None;
                }
                vals.push((d, item.clone()));
            }
            Some(ConstColPred::In(col.clone(), vals))
        }
        ResolvedExpr::Between {
            expr: lhs,
            low,
            high,
            negated: false,
        } => {
            let ResolvedExpr::Column(col) = lhs.as_ref() else {
                return None;
            };
            if col.is_outer_ref {
                return None;
            }
            let ld = try_const_datum(low)?;
            let hd = try_const_datum(high)?;
            if matches!(col.data_type, DataType::Varchar(_) | DataType::Text)
                && (ResolvedExpr::comparison_collation(lhs, low, "BETWEEN", conn_col).ok()
                    != Some(col.collation)
                    || ResolvedExpr::comparison_collation(lhs, high, "BETWEEN", conn_col).ok()
                        != Some(col.collation))
            {
                return None;
            }
            if (!ld.is_null() && !datum_matches_column_type(&col.data_type, &ld))
                || (!hd.is_null() && !datum_matches_column_type(&col.data_type, &hd))
            {
                return None;
            }
            Some(ConstColPred::Between {
                col: col.clone(),
                low: (ld, low.as_ref().clone()),
                high: (hd, high.as_ref().clone()),
            })
        }
        _ => None,
    }
}

fn simplify_and(
    conjuncts: Vec<ResolvedExpr>,
    budget: &mut usize,
    conn_col: CollationId,
) -> ResolvedExpr {
    if conjuncts.is_empty() {
        return ResolvedExpr::Literal(Literal::Boolean(true));
    }
    if conjuncts.len() == 1 {
        return conjuncts.into_iter().next().unwrap();
    }

    // Purity guard: preserve side effects / volatile functions verbatim.
    if !conjuncts.iter().all(is_pure_deterministic) {
        return rebuild_balanced(conjuncts, BinaryOp::And);
    }

    let all_error_free = conjuncts.iter().all(is_error_free_filter_expr);
    if !all_error_free {
        // Preserve original left-to-right evaluation order so short-circuit
        // AND never suppresses runtime errors from non-error-free conjuncts.
        return rebuild_balanced(conjuncts, BinaryOp::And);
    }

    let mut domains: BTreeMap<usize, ColAndDomain> = BTreeMap::new();
    let mut others: Vec<ResolvedExpr> = Vec::new();
    let mut seen_other: HashSet<String> = HashSet::new();

    for c in conjuncts {
        match &c {
            ResolvedExpr::Literal(Literal::Boolean(true)) => continue,
            ResolvedExpr::Literal(Literal::Boolean(false))
            | ResolvedExpr::Literal(Literal::Null) => {
                return ResolvedExpr::Literal(Literal::Boolean(false));
            }
            _ => {}
        }

        if let Some(pred) = classify_const_col_pred(&c, conn_col) {
            let contradicted = match pred {
                ConstColPred::Eq(col, d, e) => {
                    let dom = domains
                        .entry(col.index)
                        .or_insert_with(|| ColAndDomain::new(col));
                    !dom.add_eq(d, e)
                }
                ConstColPred::In(col, vals) => {
                    let dom = domains
                        .entry(col.index)
                        .or_insert_with(|| ColAndDomain::new(col));
                    !dom.add_in(vals)
                }
                ConstColPred::Bound {
                    col,
                    lower,
                    inclusive,
                    datum,
                    val_expr,
                } => {
                    let dom = domains
                        .entry(col.index)
                        .or_insert_with(|| ColAndDomain::new(col));
                    let ok = if lower {
                        dom.add_low(datum, inclusive, val_expr)
                    } else {
                        dom.add_high(datum, inclusive, val_expr)
                    };
                    !ok
                }
                ConstColPred::Between {
                    col,
                    low: (ld, le),
                    high: (hd, he),
                } => {
                    let dom = domains
                        .entry(col.index)
                        .or_insert_with(|| ColAndDomain::new(col));
                    !dom.add_low(ld, true, le) || !dom.add_high(hd, true, he)
                }
            };
            if contradicted {
                return ResolvedExpr::Literal(Literal::Boolean(false));
            }
            continue;
        }

        if *budget > 0 {
            *budget -= 1;
            if let Some(key) = structural_key(&c) {
                if !seen_other.insert(key) {
                    continue;
                }
            }
        }
        others.push(c);
    }

    let mut out = Vec::new();
    for (_, dom) in domains {
        match dom.finish() {
            Some(exprs) => out.extend(exprs),
            None => {
                return ResolvedExpr::Literal(Literal::Boolean(false));
            }
        }
    }
    out.extend(others);

    if out.is_empty() {
        ResolvedExpr::Literal(Literal::Boolean(true))
    } else {
        rebuild_balanced(out, BinaryOp::And)
    }
}

/// Query optimizer that applies a sequence of optimization rules
pub struct Optimizer {
    rules: Vec<Box<dyn OptimizationRule>>,
}

impl Default for Optimizer {
    fn default() -> Self {
        Self::new()
    }
}

impl Optimizer {
    /// Create a new optimizer with default rules
    pub fn new() -> Self {
        Self::with_collation(CollationId::DEFAULT)
    }

    /// Create a new optimizer using `connection_collation` for constant folding.
    pub fn with_collation(connection_collation: CollationId) -> Self {
        Self {
            rules: vec![
                Box::new(FilterMerge),
                Box::new(PredicatePushdown),
                Box::new(PredicateNormalize::with_collation(connection_collation)),
            ],
        }
    }

    /// Create an optimizer with custom rules
    pub fn with_rules(rules: Vec<Box<dyn OptimizationRule>>) -> Self {
        Self { rules }
    }

    /// Optimize a logical plan by applying all rules
    pub fn optimize(&self, plan: LogicalPlan) -> LogicalPlan {
        let mut current = plan;
        for rule in &self.rules {
            current = rule.apply(current);
        }
        current
    }

    /// Get the names of all optimization rules
    pub fn rule_names(&self) -> Vec<&'static str> {
        self.rules.iter().map(|r| r.name()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::logical::expr::OutputColumn;
    use crate::planner::logical::LogicalPlanBuilder;
    use crate::planner::logical::{Literal, ResolvedColumn};
    use crate::planner::test_utils::test_catalog;
    use crate::sql::{Parser, Resolver, TypeChecker};

    fn make_scan() -> LogicalPlan {
        LogicalPlan::Scan {
            table: "test".into(),
            columns: vec![OutputColumn {
                id: 0,
                name: "id".to_string(),
                data_type: DataType::Int,
                nullable: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
            }],
            filter: None,
            index_hints: Vec::new(),
            include_storage_key: false,
            scan_lock: None,
        }
    }

    fn make_col(index: usize, name: &str) -> ResolvedExpr {
        ResolvedExpr::Column(ResolvedColumn {
            table: "test".to_string(),
            name: name.to_string(),
            index,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        })
    }

    fn make_filter(input: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Filter {
            input: Box::new(input),
            predicate: ResolvedExpr::BinaryOp {
                left: Box::new(make_col(0, "id")),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(10))),
                result_type: DataType::Boolean,
            },
        }
    }

    #[test]
    fn test_predicate_pushdown_into_scan() {
        let scan = make_scan();
        let filter = make_filter(scan);

        let rule = PredicatePushdown;
        let result = rule.apply(filter);

        // Filter should be pushed into scan
        match result {
            LogicalPlan::Scan { filter, .. } => {
                assert!(filter.is_some());
            }
            _ => panic!("Expected Scan with filter"),
        }
    }

    #[test]
    fn test_filter_merge() {
        let scan = make_scan();
        let filter1 = make_filter(scan);
        let filter2 = make_filter(filter1);

        let rule = FilterMerge;
        let result = rule.apply(filter2);

        // Should be single filter with AND predicate
        match result {
            LogicalPlan::Filter { input, predicate } => {
                assert!(matches!(*input, LogicalPlan::Scan { .. }));
                assert!(matches!(
                    predicate,
                    ResolvedExpr::BinaryOp {
                        op: BinaryOp::And,
                        ..
                    }
                ));
            }
            _ => panic!("Expected Filter"),
        }
    }

    #[test]
    fn test_optimizer_pushes_filter_to_scan() {
        let catalog = test_catalog();
        let sql = "SELECT id FROM users WHERE age > 18";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let logical = LogicalPlanBuilder::build(resolved).unwrap();
        let optimizer = Optimizer::new();
        let optimized = optimizer.optimize(logical);

        // After optimization, filter should be pushed into scan
        // Plan should be: Project -> Scan (with filter)
        match optimized {
            LogicalPlan::Project { input, .. } => match *input {
                LogicalPlan::Scan { filter, .. } => {
                    assert!(filter.is_some(), "Filter should be pushed to scan");
                }
                _ => panic!("Expected Scan after optimization"),
            },
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_normalize_100k_or_chain_stack_safe_and_folds_to_in() {
        // Build a 100,000-clause left-leaning OR chain: id = 0 OR id = 1 OR ...
        let n = 100_000i64;
        let mut expr = ResolvedExpr::BinaryOp {
            left: Box::new(make_col(0, "id")),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(0))),
            result_type: DataType::Boolean,
        };
        for i in 1..n {
            let term = ResolvedExpr::BinaryOp {
                left: Box::new(make_col(0, "id")),
                op: BinaryOp::Eq,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(i))),
                result_type: DataType::Boolean,
            };
            expr = ResolvedExpr::BinaryOp {
                left: Box::new(expr),
                op: BinaryOp::Or,
                right: Box::new(term),
                result_type: DataType::Boolean,
            };
        }

        let normalized = normalize_filter_predicate(expr);
        match normalized {
            ResolvedExpr::InList {
                expr,
                list,
                negated,
            } => {
                assert!(!negated);
                assert!(matches!(*expr, ResolvedExpr::Column(c) if c.index == 0));
                assert_eq!(list.len(), n as usize);
            }
            other => panic!("Expected folded InList, got {:?}", other),
        }
    }

    #[test]
    fn test_normalize_in_intersection_and_contradiction() {
        let col = make_col(0, "id");
        let in_a = ResolvedExpr::InList {
            expr: Box::new(col.clone()),
            list: vec![
                ResolvedExpr::Literal(Literal::Integer(1)),
                ResolvedExpr::Literal(Literal::Integer(2)),
                ResolvedExpr::Literal(Literal::Integer(3)),
            ],
            negated: false,
        };
        let in_b = ResolvedExpr::InList {
            expr: Box::new(col.clone()),
            list: vec![
                ResolvedExpr::Literal(Literal::Integer(2)),
                ResolvedExpr::Literal(Literal::Integer(3)),
                ResolvedExpr::Literal(Literal::Integer(4)),
            ],
            negated: false,
        };
        let both = ResolvedExpr::BinaryOp {
            left: Box::new(in_a.clone()),
            op: BinaryOp::And,
            right: Box::new(in_b),
            result_type: DataType::Boolean,
        };
        match normalize_filter_predicate(both) {
            ResolvedExpr::InList { list, negated, .. } => {
                assert!(!negated);
                assert_eq!(list.len(), 2);
            }
            other => panic!("Expected intersected InList of len 2, got {:?}", other),
        }

        // Disjoint IN lists -> Literal(Boolean(false))
        let in_c = ResolvedExpr::InList {
            expr: Box::new(col.clone()),
            list: vec![
                ResolvedExpr::Literal(Literal::Integer(10)),
                ResolvedExpr::Literal(Literal::Integer(20)),
            ],
            negated: false,
        };
        let disjoint = ResolvedExpr::BinaryOp {
            left: Box::new(in_a),
            op: BinaryOp::And,
            right: Box::new(in_c),
            result_type: DataType::Boolean,
        };
        assert!(matches!(
            normalize_filter_predicate(disjoint),
            ResolvedExpr::Literal(Literal::Boolean(false))
        ));

        // Contradictory range: id > 10 AND id < 5 -> FALSE
        let bad_range = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(col.clone()),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(10))),
                result_type: DataType::Boolean,
            }),
            op: BinaryOp::And,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(col.clone()),
                op: BinaryOp::Lt,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(5))),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        assert!(matches!(
            normalize_filter_predicate(bad_range),
            ResolvedExpr::Literal(Literal::Boolean(false))
        ));

        // id >= 5 AND id <= 5 -> id = 5
        let collapsed = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(col.clone()),
                op: BinaryOp::GtEq,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(5))),
                result_type: DataType::Boolean,
            }),
            op: BinaryOp::And,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(col),
                op: BinaryOp::LtEq,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(5))),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        assert!(matches!(
            normalize_filter_predicate(collapsed),
            ResolvedExpr::BinaryOp {
                op: BinaryOp::Eq,
                ..
            }
        ));
    }

    #[test]
    fn test_normalize_preserves_side_effects_and_volatile_functions() {
        let col = make_col(0, "id");
        // (@x := 1) AND id = 2 AND id = 3 must NOT drop (@x := 1) via contradiction
        let assign = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::UserVariable {
                name: "x".to_string(),
            }),
            op: BinaryOp::Assign,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::BigInt,
        };
        let eq2 = ResolvedExpr::BinaryOp {
            left: Box::new(col.clone()),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(2))),
            result_type: DataType::Boolean,
        };
        let eq3 = ResolvedExpr::BinaryOp {
            left: Box::new(col.clone()),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(3))),
            result_type: DataType::Boolean,
        };
        let impure = ResolvedExpr::BinaryOp {
            left: Box::new(assign),
            op: BinaryOp::And,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(eq2),
                op: BinaryOp::And,
                right: Box::new(eq3),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        let normalized = normalize_filter_predicate(impure);
        assert!(
            !matches!(normalized, ResolvedExpr::Literal(Literal::Boolean(false))),
            "impure predicate with @x := must not be collapsed to FALSE"
        );

        // id = 1 OR RAND() > 0.5 must NOT fold/reorder across RAND()
        let rand_gt = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Function {
                name: "RAND".to_string(),
                args: vec![],
                distinct: false,
                separator: None,
                order_by: Vec::new(),
                result_type: DataType::Double,
            }),
            op: BinaryOp::Gt,
            right: Box::new(ResolvedExpr::Literal(Literal::Float(0.5))),
            result_type: DataType::Boolean,
        };
        let eq1 = ResolvedExpr::BinaryOp {
            left: Box::new(col),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::Boolean,
        };
        let volatile_or = ResolvedExpr::BinaryOp {
            left: Box::new(eq1.clone()),
            op: BinaryOp::Or,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(rand_gt),
                op: BinaryOp::Or,
                right: Box::new(eq1),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        let normalized = normalize_filter_predicate(volatile_or);
        assert!(matches!(
            normalized,
            ResolvedExpr::BinaryOp {
                op: BinaryOp::Or,
                ..
            }
        ));
    }

    #[test]
    fn test_optimizer_recurses_into_union_and_derived_table() {
        let inner_scan = make_scan();
        let inner_filter = make_filter(inner_scan);
        let derived = LogicalPlan::DerivedTable {
            input: Box::new(inner_filter),
            alias: "sub".to_string(),
        };
        let union = LogicalPlan::Union {
            left: Box::new(derived),
            right: Box::new(make_filter(make_scan())),
            op: crate::planner::logical::SetOpKind::Union,
            all: true,
        };
        let optimized = Optimizer::new().optimize(union);
        match optimized {
            LogicalPlan::Union { left, right, .. } => {
                match *left {
                    LogicalPlan::DerivedTable { input, .. } => {
                        assert!(
                            matches!(
                                *input,
                                LogicalPlan::Scan {
                                    filter: Some(_),
                                    ..
                                }
                            ),
                            "Filter inside DerivedTable must be pushed into Scan"
                        );
                    }
                    other => panic!("Expected DerivedTable, got {:?}", other),
                }
                assert!(
                    matches!(
                        *right,
                        LogicalPlan::Scan {
                            filter: Some(_),
                            ..
                        }
                    ),
                    "Filter inside Union right branch must be pushed into Scan"
                );
            }
            other => panic!("Expected Union, got {:?}", other),
        }
    }

    #[test]
    fn test_normalize_does_not_fold_cross_family_string_bounds_on_typed_columns() {
        let ts_col = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "ts".to_string(),
            index: 0,
            data_type: DataType::Timestamp,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let int_col = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "id".to_string(),
            index: 1,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });

        // ts BETWEEN '20200201' AND '2020-12-01' must NOT fold to FALSE
        let between_ts = ResolvedExpr::Between {
            expr: Box::new(ts_col.clone()),
            low: Box::new(ResolvedExpr::Literal(Literal::String(
                "20200201".to_string(),
            ))),
            high: Box::new(ResolvedExpr::Literal(Literal::String(
                "2020-12-01".to_string(),
            ))),
            negated: false,
        };
        let norm_bt = normalize_filter_predicate(between_ts);
        assert!(
            !matches!(norm_bt, ResolvedExpr::Literal(Literal::Boolean(false))),
            "Timestamp BETWEEN string bounds must not fold lexicographically to FALSE"
        );

        // ts >= '20200201' AND ts <= '2020-12-01' must NOT fold to FALSE
        let range_ts = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(ts_col.clone()),
                op: BinaryOp::GtEq,
                right: Box::new(ResolvedExpr::Literal(Literal::String(
                    "20200201".to_string(),
                ))),
                result_type: DataType::Boolean,
            }),
            op: BinaryOp::And,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(ts_col),
                op: BinaryOp::LtEq,
                right: Box::new(ResolvedExpr::Literal(Literal::String(
                    "2020-12-01".to_string(),
                ))),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        let norm_rts = normalize_filter_predicate(range_ts);
        assert!(
            !matches!(norm_rts, ResolvedExpr::Literal(Literal::Boolean(false))),
            "Timestamp >= / <= string bounds must not fold lexicographically to FALSE"
        );

        // int_col >= '9' AND int_col <= '10' must NOT fold to FALSE
        let range_int = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(int_col.clone()),
                op: BinaryOp::GtEq,
                right: Box::new(ResolvedExpr::Literal(Literal::String("9".to_string()))),
                result_type: DataType::Boolean,
            }),
            op: BinaryOp::And,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(int_col.clone()),
                op: BinaryOp::LtEq,
                right: Box::new(ResolvedExpr::Literal(Literal::String("10".to_string()))),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        let norm_ri = normalize_filter_predicate(range_int);
        assert!(
            !matches!(norm_ri, ResolvedExpr::Literal(Literal::Boolean(false))),
            "INT >= '9' AND INT <= '10' must not fold lexicographically to FALSE"
        );

        // int_col > '5' AND int_col > '10' must keep both predicates (not drop > '10')
        let tight_int = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(int_col.clone()),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::String("5".to_string()))),
                result_type: DataType::Boolean,
            }),
            op: BinaryOp::And,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(int_col),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::String("10".to_string()))),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        let norm_ti = normalize_filter_predicate(tight_int);
        assert!(
            matches!(
                norm_ti,
                ResolvedExpr::BinaryOp {
                    op: BinaryOp::And,
                    ..
                }
            ),
            "INT > '5' AND INT > '10' must not drop > '10' via string ordering, got {norm_ti:?}"
        );
    }

    #[test]
    fn test_normalize_and_preserves_error_raising_conjunct_order() {
        let id_col = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "id".to_string(),
            index: 0,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let div_zero = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
                op: BinaryOp::Div,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(0))),
                result_type: DataType::Double,
            }),
            op: BinaryOp::Gt,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(0))),
            result_type: DataType::Boolean,
        };
        let pred = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(ResolvedExpr::BinaryOp {
                    left: Box::new(id_col.clone()),
                    op: BinaryOp::Eq,
                    right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
                    result_type: DataType::Boolean,
                }),
                op: BinaryOp::And,
                right: Box::new(ResolvedExpr::BinaryOp {
                    left: Box::new(id_col),
                    op: BinaryOp::Eq,
                    right: Box::new(ResolvedExpr::Literal(Literal::Integer(2))),
                    result_type: DataType::Boolean,
                }),
                result_type: DataType::Boolean,
            }),
            op: BinaryOp::And,
            right: Box::new(div_zero),
            result_type: DataType::Boolean,
        };
        let normalized = normalize_filter_predicate(pred);
        let terms = flatten_binary_owned(normalized, BinaryOp::And);
        assert!(
            !terms
                .iter()
                .any(|t| matches!(t, ResolvedExpr::Literal(Literal::Boolean(false)))),
            "AND with non-error-free conjunct must not prepend Literal(false), got {terms:?}"
        );
        assert_eq!(terms.len(), 3);
    }

    #[test]
    fn test_predicate_pushdown_into_cross_join() {
        use crate::planner::logical::OutputColumn;

        let make_col = |id: usize, name: &str| OutputColumn {
            id,
            name: name.to_string(),
            data_type: DataType::Int,
            nullable: false,
            collation: CollationId::DEFAULT,
            type_meta: Default::default(),
        };
        let left_scan = LogicalPlan::Scan {
            table: "mt1".into(),
            columns: vec![make_col(0, "id1")],
            filter: None,
            index_hints: Vec::new(),
            include_storage_key: false,
            scan_lock: None,
        };
        let right_scan = LogicalPlan::Scan {
            table: "mt2".into(),
            columns: vec![make_col(0, "id2")],
            filter: None,
            index_hints: Vec::new(),
            include_storage_key: false,
            scan_lock: None,
        };
        let col_ref = |table: &str, name: &str, index: usize| {
            ResolvedExpr::Column(ResolvedColumn {
                table: table.to_string(),
                name: name.to_string(),
                index,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })
        };
        // WHERE mt1.id1 = mt2.id2 AND mt1.id1 > 90 AND mt2.id2 < 100
        let pred = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(ResolvedExpr::BinaryOp {
                    left: Box::new(col_ref("mt1", "id1", 0)),
                    op: BinaryOp::Eq,
                    right: Box::new(col_ref("mt2", "id2", 1)),
                    result_type: DataType::Boolean,
                }),
                op: BinaryOp::And,
                right: Box::new(ResolvedExpr::BinaryOp {
                    left: Box::new(col_ref("mt1", "id1", 0)),
                    op: BinaryOp::Gt,
                    right: Box::new(ResolvedExpr::Literal(Literal::Integer(90))),
                    result_type: DataType::Boolean,
                }),
                result_type: DataType::Boolean,
            }),
            op: BinaryOp::And,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(col_ref("mt2", "id2", 1)),
                op: BinaryOp::Lt,
                right: Box::new(ResolvedExpr::Literal(Literal::Integer(100))),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(left_scan),
                right: Box::new(right_scan),
                join_type: JoinType::Cross,
                condition: None,
            }),
            predicate: pred,
        };

        let optimized = PredicatePushdown.apply(plan);
        match optimized {
            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
            } => {
                assert_eq!(join_type, JoinType::Inner);
                assert!(condition.is_some());
                match *left {
                    LogicalPlan::Scan { filter, .. } => assert!(filter.is_some()),
                    other => panic!("expected pushed Scan on left, got {other:?}"),
                }
                match *right {
                    LogicalPlan::Scan {
                        filter:
                            Some(ResolvedExpr::BinaryOp {
                                left: col_e,
                                op: BinaryOp::Lt,
                                ..
                            }),
                        ..
                    } => {
                        // Right-side column index must be shifted from 1 down to 0.
                        assert!(matches!(*col_e, ResolvedExpr::Column(c) if c.index == 0));
                    }
                    other => panic!("expected shifted Scan filter on right, got {other:?}"),
                }
            }
            other => panic!("expected Join after pushdown, got {other:?}"),
        }
    }
}
