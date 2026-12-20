//! Statistics-driven cost model for query planning and access-path selection.
//!
//! Uses live per-table row counts (`Catalog::table_stats`) maintained at Raft
//! apply and per-index distinct-prefix cardinalities (`Catalog::index_stats`)
//! collected by `ANALYZE TABLE` to estimate cardinality and execution cost for
//! `TableScan`, `PointGet`, `MultiGet`, `RangeScan`, and `MultiRange` across
//! `PRIMARY` and all secondary indexes (covering and non-covering).

use crate::catalog::Catalog;
use crate::executor::datum::Datum;
use crate::executor::encoding::TableId;
use crate::planner::key_span::{AccessExtraction, BoundVal, KeySchema, RangeSource};
use crate::planner::physical::PhysicalPlan;

/// Cost estimate for a physical plan node.
#[derive(Debug, Clone, Default)]
pub struct Cost {
    /// Estimated number of rows produced.
    pub rows: f64,
    /// CPU cost (arbitrary units).
    pub cpu: f64,
    /// I/O cost (arbitrary units).
    pub io: f64,
}

impl Cost {
    /// Calculate total cost (I/O weighted higher than CPU).
    pub fn total(&self) -> f64 {
        self.cpu + self.io * 10.0
    }

    /// Create a zero cost.
    pub fn zero() -> Self {
        Self::default()
    }
}

/// Estimated cardinality and total cost for a single index access path.
#[derive(Debug, Clone, Copy)]
pub struct AccessCost {
    /// Estimated rows scanned from the index / clustered table.
    pub est_rows: f64,
    /// Comparable total cost (lower is better; directly comparable with
    /// [`CostEstimator::table_scan_cost`]).
    pub cost: f64,
}

/// Cost estimator for physical plans and access-path selection.
pub struct CostEstimator;

impl CostEstimator {
    /// Fallback row count when a table has no recorded live rows (empty or
    /// unit-test catalog without storage writes).
    pub const DEFAULT_TABLE_ROWS: f64 = 1000.0;

    /// Fallback selectivity for general residual filters.
    const DEFAULT_SELECTIVITY: f64 = 0.1;

    /// Effective table row count for cost comparisons.
    pub fn table_rows(table_id: TableId, catalog: &Catalog) -> f64 {
        let rc = catalog.table_stats(table_id).row_count;
        if rc > 0 {
            rc as f64
        } else {
            Self::DEFAULT_TABLE_ROWS
        }
    }

    /// Cost of a full clustered table scan (baseline against which index
    /// access paths compete unless `FORCE INDEX` is active).
    pub fn table_scan_cost(table_rows: f64, filter_terms: usize) -> f64 {
        let per_row = 1.5 + 0.02 * (filter_terms as f64);
        1.0 + table_rows * per_row
    }

    /// Distinct cardinality (`n_diff`) for the `prefix_len`-column prefix
    /// (1-based) of `schema`, using `ANALYZE TABLE` statistics when available
    /// and a selectivity heuristic otherwise.
    pub fn prefix_n_diff(
        table_id: TableId,
        schema: &KeySchema,
        prefix_len: usize,
        table_rows: f64,
        catalog: &Catalog,
    ) -> f64 {
        if prefix_len == 0 {
            return 1.0;
        }
        if let Some(nd) = catalog.index_prefix_cardinality(table_id, schema.index_id, prefix_len) {
            return (nd.max(1) as f64).min(table_rows.max(1.0));
        }
        if schema.unique && prefix_len >= schema.len() {
            return table_rows.max(1.0);
        }
        // Unanalyzed non-unique index heuristic: each bound equality column
        // cuts cardinality by ~10x (clamped to [2, table_rows]).
        let heuristic = 10.0_f64.powi(prefix_len as i32);
        heuristic.min(table_rows.max(1.0)).max(2.0)
    }

    /// Estimate the rows scanned and total execution cost of an index access
    /// path (`schema`, `ext`, `covering`).
    pub fn estimate_access_path(
        table_id: TableId,
        schema: &KeySchema,
        ext: &AccessExtraction,
        covering: bool,
        catalog: &Catalog,
    ) -> AccessCost {
        let table_rows = Self::table_rows(table_id, catalog);
        let residual_penalty = 0.02 * (ext.residual.len() as f64);

        let (est_rows, num_seeks, is_single_pk_point, is_unique_multi_point) = match &ext.source {
            RangeSource::Static(rs) => {
                if rs.is_empty() {
                    return AccessCost {
                        est_rows: 0.0,
                        cost: 0.0,
                    };
                }
                if let Some(points) = rs.all_full_points(schema) {
                    let has_null = points.iter().flatten().any(Datum::is_null);
                    if schema.unique && !has_null {
                        let k = points.len();
                        let est = (k as f64).min(table_rows);
                        (est, k, k == 1 && schema.is_primary(), k > 1)
                    } else {
                        let nd = Self::prefix_n_diff(
                            table_id,
                            schema,
                            schema.len(),
                            table_rows,
                            catalog,
                        );
                        let est =
                            ((points.len() as f64) * (table_rows / nd).max(1.0)).min(table_rows);
                        (est, points.len(), false, false)
                    }
                } else {
                    let mut total_rows = 0.0;
                    for span in &rs.spans {
                        let eq_len = span.prefix_eq.len();
                        let has_null_eq = span.prefix_eq.iter().any(Datum::is_null);
                        let base = if eq_len == 0 {
                            table_rows
                        } else if schema.unique && eq_len == schema.len() && !has_null_eq {
                            1.0
                        } else {
                            let nd =
                                Self::prefix_n_diff(table_id, schema, eq_len, table_rows, catalog);
                            (table_rows / nd).max(1.0)
                        };
                        let tail_factor = match &span.tail {
                            None => 1.0,
                            Some(t) => {
                                let low_open = matches!(t.low, BoundVal::Unbounded);
                                let low_not_null_only =
                                    matches!(t.low, BoundVal::Excluded(Datum::Null));
                                let high_open = matches!(t.high, BoundVal::Unbounded);
                                if low_not_null_only && high_open {
                                    0.95
                                } else if !low_open && !low_not_null_only && !high_open {
                                    0.15
                                } else {
                                    0.30
                                }
                            }
                        };
                        total_rows += (base * tail_factor).max(1.0);
                    }
                    let est = total_rows.min(table_rows);
                    (est, rs.spans.len().max(1), false, false)
                }
            }
            RangeSource::Dynamic(dyn_expr) => {
                if dyn_expr.as_single_point(schema).is_some() {
                    if schema.unique {
                        (1.0, 1, schema.is_primary(), false)
                    } else {
                        let nd = Self::prefix_n_diff(
                            table_id,
                            schema,
                            schema.len(),
                            table_rows,
                            catalog,
                        );
                        ((table_rows / nd).max(1.0), 1, false, false)
                    }
                } else if let Some(pts) = dyn_expr.as_multi_points(schema) {
                    let k = pts.len().max(1);
                    if schema.unique {
                        ((k as f64).min(table_rows), k, false, true)
                    } else {
                        let nd = Self::prefix_n_diff(
                            table_id,
                            schema,
                            schema.len(),
                            table_rows,
                            catalog,
                        );
                        (
                            ((k as f64) * (table_rows / nd).max(1.0)).min(table_rows),
                            k,
                            false,
                            false,
                        )
                    }
                } else {
                    let (eq_prefix, has_range) = dyn_expr.prefix_shape();
                    let est = if eq_prefix > 0 {
                        let nd =
                            Self::prefix_n_diff(table_id, schema, eq_prefix, table_rows, catalog);
                        let base = (table_rows / nd).max(1.0);
                        if has_range {
                            (base * 0.25).max(1.0)
                        } else {
                            base
                        }
                    } else {
                        (table_rows * 0.25).max(1.0)
                    };
                    (est, 1, false, false)
                }
            }
        };

        let seeks = num_seeks as f64;
        let cost = if is_single_pk_point {
            1.0 + residual_penalty
        } else if schema.is_primary() {
            if is_unique_multi_point {
                0.5 + est_rows * (1.0 + residual_penalty)
            } else {
                0.5 * seeks + est_rows * (1.1 + residual_penalty)
            }
        } else if covering {
            // Compact index-only scan without clustered row MultiGet.
            0.5 * seeks + est_rows * (0.9 + residual_penalty)
        } else {
            // Secondary index scan + batched clustered-key MultiGet lookup.
            // Crosses over with TableScan (~1.5 * N) at ~33% selectivity.
            0.5 * seeks + est_rows * (4.5 + residual_penalty)
        };

        AccessCost { est_rows, cost }
    }

    /// Estimate the cost of executing a physical plan.
    pub fn estimate(plan: &PhysicalPlan, catalog: &Catalog) -> Cost {
        Self::estimate_node(plan, catalog)
    }

    fn estimate_node(plan: &PhysicalPlan, catalog: &Catalog) -> Cost {
        match plan {
            PhysicalPlan::TableScan { table, filter, .. } => {
                let table_rows = catalog
                    .get_table(table)
                    .map(|d| Self::table_rows(d.id, catalog))
                    .unwrap_or(Self::DEFAULT_TABLE_ROWS);
                let rows = if filter.is_some() {
                    (table_rows * Self::DEFAULT_SELECTIVITY).max(1.0)
                } else {
                    table_rows
                };
                Cost {
                    rows,
                    cpu: table_rows,
                    io: (table_rows / 100.0).max(0.1),
                }
            }

            PhysicalPlan::Filter { input, .. } => {
                let input_cost = Self::estimate_node(input, catalog);
                Cost {
                    rows: (input_cost.rows * Self::DEFAULT_SELECTIVITY).max(1.0),
                    cpu: input_cost.cpu + input_cost.rows,
                    io: input_cost.io,
                }
            }

            PhysicalPlan::Project { input, .. } => {
                let input_cost = Self::estimate_node(input, catalog);
                Cost {
                    rows: input_cost.rows,
                    cpu: input_cost.cpu + input_cost.rows * 0.1,
                    io: input_cost.io,
                }
            }

            PhysicalPlan::NestedLoopJoin { left, right, .. } => {
                let left_cost = Self::estimate_node(left, catalog);
                let right_cost = Self::estimate_node(right, catalog);
                let rows = left_cost.rows * right_cost.rows * Self::DEFAULT_SELECTIVITY;
                Cost {
                    rows,
                    cpu: left_cost.cpu + left_cost.rows * right_cost.cpu,
                    io: left_cost.io + left_cost.rows * right_cost.io,
                }
            }

            PhysicalPlan::HashJoin { left, right, .. } => {
                let left_cost = Self::estimate_node(left, catalog);
                let right_cost = Self::estimate_node(right, catalog);
                let rows = left_cost.rows * right_cost.rows * Self::DEFAULT_SELECTIVITY;
                Cost {
                    rows,
                    cpu: left_cost.cpu + right_cost.cpu + left_cost.rows + right_cost.rows,
                    io: left_cost.io + right_cost.io,
                }
            }

            PhysicalPlan::HashAggregate { input, .. } => {
                let input_cost = Self::estimate_node(input, catalog);
                let rows = (input_cost.rows * 0.1).max(1.0);
                Cost {
                    rows,
                    cpu: input_cost.cpu + input_cost.rows,
                    io: input_cost.io,
                }
            }

            PhysicalPlan::Sort { input, limit, .. } => {
                let input_cost = Self::estimate_node(input, catalog);
                let n = input_cost.rows;
                let (out_rows, log_factor) = match limit {
                    Some(k) => {
                        let kf = (*k as f64).min(n);
                        (kf, (kf.max(2.0)).ln())
                    }
                    None => (n, n.ln().max(1.0)),
                };
                Cost {
                    rows: out_rows,
                    cpu: input_cost.cpu + n * log_factor,
                    io: input_cost.io,
                }
            }

            PhysicalPlan::Limit { input, limit, .. } => {
                let input_cost = Self::estimate_node(input, catalog);
                let rows = match limit {
                    Some(l) => (*l as f64).min(input_cost.rows),
                    None => input_cost.rows,
                };
                Cost {
                    rows,
                    cpu: input_cost.cpu,
                    io: input_cost.io,
                }
            }

            PhysicalPlan::HashDistinct { input } => {
                let input_cost = Self::estimate_node(input, catalog);
                let rows = input_cost.rows * 0.5;
                Cost {
                    rows,
                    cpu: input_cost.cpu + input_cost.rows,
                    io: input_cost.io,
                }
            }

            PhysicalPlan::Union { left, right, .. } => {
                let left_cost = Self::estimate_node(left, catalog);
                let right_cost = Self::estimate_node(right, catalog);
                Cost {
                    rows: left_cost.rows + right_cost.rows,
                    cpu: left_cost.cpu + right_cost.cpu,
                    io: left_cost.io + right_cost.io,
                }
            }

            PhysicalPlan::RecursiveCte {
                seed, recursive, ..
            } => {
                let seed_cost = Self::estimate_node(seed, catalog);
                let rec_cost = Self::estimate_node(recursive, catalog);
                Cost {
                    rows: seed_cost.rows + rec_cost.rows * 10.0,
                    cpu: seed_cost.cpu + rec_cost.cpu * 10.0,
                    io: seed_cost.io + rec_cost.io * 10.0,
                }
            }

            PhysicalPlan::CteWorkTable { .. } => Cost {
                rows: 10.0,
                cpu: 1.0,
                io: 0.0,
            },

            PhysicalPlan::Insert { values, .. } => Cost {
                rows: values.len() as f64,
                cpu: values.len() as f64,
                io: 1.0,
            },

            PhysicalPlan::InsertSelect { source, .. } => {
                let source_cost = Self::estimate_node(source, catalog);
                Cost {
                    rows: source_cost.rows,
                    cpu: source_cost.cpu + source_cost.rows,
                    io: source_cost.io + 1.0,
                }
            }

            PhysicalPlan::Update { table, .. } | PhysicalPlan::Delete { table, .. } => {
                let table_rows = catalog
                    .get_table(table)
                    .map(|d| Self::table_rows(d.id, catalog))
                    .unwrap_or(Self::DEFAULT_TABLE_ROWS);
                Cost {
                    rows: (table_rows * Self::DEFAULT_SELECTIVITY).max(1.0),
                    cpu: table_rows,
                    io: (table_rows / 100.0).max(0.1),
                }
            }

            PhysicalPlan::SingleRow => Cost {
                rows: 1.0,
                cpu: 1.0,
                io: 0.0,
            },

            PhysicalPlan::JsonTable { .. } => Cost {
                rows: 2.0,
                cpu: 2.0,
                io: 0.0,
            },

            PhysicalPlan::JsonTableJoin { left, .. } => {
                let lc = Self::estimate_node(left, catalog);
                Cost {
                    rows: (lc.rows * 2.0).max(1.0),
                    cpu: lc.cpu + lc.rows * 2.0,
                    io: lc.io,
                }
            }

            PhysicalPlan::PointGet { .. } => Cost {
                rows: 1.0,
                cpu: 1.0,
                io: 0.5,
            },

            PhysicalPlan::MultiGet { keys, .. } => {
                let n = keys.len().max(1) as f64;
                Cost {
                    rows: n,
                    cpu: n,
                    io: (n / 16.0).max(0.5),
                }
            }

            PhysicalPlan::RangeScan { table, .. } | PhysicalPlan::MultiRange { table, .. } => {
                let table_rows = catalog
                    .get_table(table)
                    .map(|d| Self::table_rows(d.id, catalog))
                    .unwrap_or(Self::DEFAULT_TABLE_ROWS);
                let rows = (table_rows * Self::DEFAULT_SELECTIVITY).max(1.0);
                Cost {
                    rows,
                    cpu: rows,
                    io: (rows / 100.0).max(0.5),
                }
            }

            PhysicalPlan::Empty { .. } => Cost::zero(),

            PhysicalPlan::Window { input, .. } => {
                let input_cost = Self::estimate_node(input, catalog);
                Cost {
                    rows: input_cost.rows,
                    cpu: input_cost.cpu + input_cost.rows,
                    io: input_cost.io,
                }
            }

            PhysicalPlan::CreateTable { .. }
            | PhysicalPlan::CreateTableAs { .. }
            | PhysicalPlan::AlterTable { .. }
            | PhysicalPlan::RenameTable { .. }
            | PhysicalPlan::Materialize { .. }
            | PhysicalPlan::CreateView { .. }
            | PhysicalPlan::DropView { .. }
            | PhysicalPlan::DropTable { .. }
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
            | PhysicalPlan::CheckTable { .. }
            | PhysicalPlan::Explain { .. }
            | PhysicalPlan::DropMultipleTables { .. } => Cost::zero(),
            PhysicalPlan::MultiDelete { source, .. } | PhysicalPlan::MultiUpdate { source, .. } => {
                Self::estimate_node(source, catalog)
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
    fn test_cost_estimate_simple_scan() {
        let catalog = test_catalog();
        let sql = "SELECT * FROM users";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let logical = LogicalPlanBuilder::build(resolved).unwrap();
        let optimized = Optimizer::new().optimize(logical);
        let physical = PhysicalPlanner::plan(optimized, &catalog).unwrap();

        let cost = CostEstimator::estimate(&physical, &catalog);
        assert!(cost.rows > 0.0);
        assert!(cost.cpu > 0.0);
    }

    #[test]
    fn test_cost_estimate_filter_reduces_rows() {
        let catalog = test_catalog();
        let sql = "SELECT * FROM users WHERE age > 18";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let logical = LogicalPlanBuilder::build(resolved).unwrap();
        let optimized = Optimizer::new().optimize(logical);
        let physical = PhysicalPlanner::plan(optimized, &catalog).unwrap();

        let cost = CostEstimator::estimate(&physical, &catalog);
        assert!(cost.rows < CostEstimator::DEFAULT_TABLE_ROWS);
    }
}
