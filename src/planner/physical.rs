//! Physical plan representation and planner
//!
//! Physical plans represent how a query will actually be executed,
//! including specific algorithm choices (e.g., nested loop vs hash join).

use crate::catalog::TableName;
use crate::catalog::{Catalog, ColumnDef, Constraint, DataType, SchemaView, TableDef};
use crate::executor::datum::Datum;
use crate::executor::encoding::IndexId;
use crate::planner::error::PlannerResult;
use crate::planner::key_span::{
    datum_to_key_expr, extract_access_path, AccessExtraction, BoundVal, KeyColumnSpec, KeySchema,
    RangeSet, RangeSource,
};
use crate::planner::logical::expr::{AggregateFunc, OutputColumn};
use crate::planner::logical::{BinaryOp, JoinType, ResolvedColumn, ResolvedExpr};
use crate::planner::logical::{Literal, LogicalPlan};
use crate::sql::privileges::{HostPattern, Privilege, PrivilegeObject};

/// Index scan access path for `UPDATE` and `DELETE` (primary range/multi-range
/// or any secondary index point/multi-get/range/multi-range).
#[derive(Debug, Clone)]
pub struct DmlIndexScan {
    pub schema: KeySchema,
    pub range_source: RangeSource,
    /// Scan index entries in reverse (descending) key order to satisfy `ORDER BY`.
    pub reverse: bool,
}

struct DmlAccessPlan {
    key_value: Option<ResolvedExpr>,
    key_type: Option<DataType>,
    multi_keys: Vec<Vec<ResolvedExpr>>,
    multi_key_types: Vec<DataType>,
    index_scan: Option<DmlIndexScan>,
    filter: Option<ResolvedExpr>,
    /// True if `index_scan` already yields rows in the requested `ORDER BY`
    /// order so in-memory sorting in `Update`/`Delete` can be skipped.
    order_satisfied: bool,
}

impl DmlAccessPlan {
    fn full_scan(filter: Option<ResolvedExpr>) -> Self {
        Self {
            key_value: None,
            key_type: None,
            multi_keys: Vec::new(),
            multi_key_types: Vec::new(),
            index_scan: None,
            filter,
            order_satisfied: false,
        }
    }
}

/// Request parameters for index-ordered `ORDER BY` access-path selection.
struct OrderedAccessRequest<'a> {
    table: &'a TableName,
    filter: Option<&'a ResolvedExpr>,
    order_by: &'a [(ResolvedExpr, bool)],
    required_cols: Option<&'a [usize]>,
    index_hints: &'a [crate::planner::logical::ResolvedIndexHint],
    limit_hint: Option<usize>,
}

/// Physical descriptor for one target table in a join-driven multi-table `DELETE`.
#[derive(Debug, Clone)]
pub struct PhysicalMultiDeleteTarget {
    pub table: TableName,
    pub alias: String,
    pub key_col_index: usize,
}

/// Physical descriptor for one target table in a join-driven multi-table `UPDATE`.
#[derive(Debug, Clone)]
pub struct PhysicalMultiUpdateTarget {
    pub table: TableName,
    pub alias: String,
    pub col_offset: usize,
    pub key_col_index: usize,
    pub pk_column_indices: Vec<usize>,
    pub assignments: Vec<(ResolvedColumn, ResolvedExpr)>,
    pub view_checks: Vec<(String, ResolvedExpr)>,
}

/// Physical plan node
#[derive(Debug, Clone)]
pub enum PhysicalPlan {
    /// Full table scan
    TableScan {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Optional filter to apply during scan
        filter: Option<ResolvedExpr>,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
        /// When true (multi-table DML target scan), append `Datum::Bytes(storage_key)`
        /// as the trailing column of every emitted row.
        include_storage_key: bool,
        /// Per-scan locking-read directive (`FOR UPDATE` / `FOR SHARE`).
        scan_lock: Option<crate::executor::context::ScanLock>,
    },

    /// Point lookup by primary key or unique secondary index
    PointGet {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Index ID (`ROWS` = 0 for PRIMARY, `>= 1` for unique secondary index)
        index: IndexId,
        /// SQL index name (`"PRIMARY"` or secondary index name)
        index_name: String,
        /// True if all required columns can be served from the index key alone
        covering: bool,
        /// Positional index of the single key column in the table row
        key_col_index: usize,
        /// Key value to look up
        key_value: ResolvedExpr,
        /// The key column's type: the value is put in it before it is
        /// looked up.
        key_type: DataType,
        /// Residual filter predicates not proven by the lookup itself
        remaining_filter: Option<ResolvedExpr>,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
        /// Per-scan locking-read directive (`FOR UPDATE` / `FOR SHARE`).
        scan_lock: Option<crate::executor::context::ScanLock>,
    },

    /// Batched multi-key lookup (primary key or unique secondary index)
    MultiGet {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Index ID (`ROWS` = 0 for PRIMARY, `>= 1` for unique secondary index)
        index: IndexId,
        /// SQL index name (`"PRIMARY"` or secondary index name)
        index_name: String,
        /// True if all required columns can be served from the index key alone
        covering: bool,
        /// Positional indices of key columns in the table row
        key_col_indices: Vec<usize>,
        /// Key tuples to look up (each inner vec has length `key_types.len()`)
        keys: Vec<Vec<ResolvedExpr>>,
        /// Declared column types for each key part
        key_types: Vec<DataType>,
        /// Residual filter predicates not proven by the key lookups
        remaining_filter: Option<ResolvedExpr>,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
        /// Per-scan locking-read directive (`FOR UPDATE` / `FOR SHARE`).
        scan_lock: Option<crate::executor::context::ScanLock>,
    },

    /// Range scan by key bounds (primary or single-column ascending secondary index)
    RangeScan {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Index ID (`ROWS` = 0 for PRIMARY, `>= 1` for secondary index)
        index: IndexId,
        /// SQL index name (`"PRIMARY"` or secondary index name)
        index_name: String,
        /// True if all required columns can be served from the index key alone
        covering: bool,
        /// Scan keys in reverse (descending) index order
        reverse: bool,
        /// Positional index of the single key column in the table row
        key_col_index: usize,
        /// Start bound (None = unbounded start)
        start_key: Option<ResolvedExpr>,
        /// End bound (None = unbounded end)
        end_key: Option<ResolvedExpr>,
        /// Whether start bound is inclusive
        inclusive_start: bool,
        /// Whether end bound is inclusive
        inclusive_end: bool,
        /// Any remaining filter predicates that couldn't be pushed to storage bounds
        remaining_filter: Option<ResolvedExpr>,
        /// The key column's type: the bounds are put in it.
        key_type: DataType,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
        /// Per-scan locking-read directive (`FOR UPDATE` / `FOR SHARE`).
        scan_lock: Option<crate::executor::context::ScanLock>,
    },

    /// Multi-range streaming scan over disjoint/composite key spans (static or placeholder-dynamic)
    MultiRange {
        table: TableName,
        columns: Vec<OutputColumn>,
        /// Index ID (`ROWS` = 0 for PRIMARY, `>= 1` for secondary index; mirrors `key_schema.index_id`)
        index: IndexId,
        /// True if all required columns can be served from the index key alone
        covering: bool,
        /// Scan spans and entries in reverse (descending) index order
        reverse: bool,
        /// Static `RangeSet` or placeholder-evaluated `DynamicRangeExpr`
        range_source: RangeSource,
        /// Key schema used to encode spans into storage byte ranges
        key_schema: KeySchema,
        /// Residual filter predicates not proven by `range_source`
        remaining_filter: Option<ResolvedExpr>,
        /// Subset of output column positions required by ancestors (`None` = all)
        required_cols: Option<Vec<usize>>,
        /// Per-scan locking-read directive (`FOR UPDATE` / `FOR SHARE`).
        scan_lock: Option<crate::executor::context::ScanLock>,
    },

    /// Proven-empty result set (0 rows, zero storage I/O).
    /// Retains `(table, scan_lock)` when folded from a locking scan so read-only
    /// (1792), secondary (1290), and `SharedWrite` MDL checks still apply.
    Empty {
        columns: Vec<OutputColumn>,
        locked_table: Option<Box<(TableName, crate::executor::context::ScanLock)>>,
    },

    /// Filter rows based on a predicate
    Filter {
        input: Box<PhysicalPlan>,
        predicate: ResolvedExpr,
    },

    /// Project columns
    Project {
        input: Box<PhysicalPlan>,
        /// (expression, alias)
        expressions: Vec<(ResolvedExpr, String)>,
    },

    /// Nested loop join (fallback for non-equi joins and cross joins)
    NestedLoopJoin {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        join_type: JoinType,
        condition: Option<ResolvedExpr>,
    },

    /// Hash join for equi-joins (O(n+m) vs O(n*m) nested loop)
    HashJoin {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        join_type: JoinType,
        /// Equi-join key column indices in the left input
        left_keys: Vec<usize>,
        /// Equi-join key column indices in the right input
        right_keys: Vec<usize>,
        /// Derived comparison collation for each equi-join key pair
        key_collations: Vec<crate::collation::CollationId>,
        /// Remaining non-equi condition (evaluated on combined row)
        condition: Option<ResolvedExpr>,
    },

    /// Hash-based aggregation
    HashAggregate {
        input: Box<PhysicalPlan>,
        group_by: Vec<ResolvedExpr>,
        /// (aggregate function, output alias)
        aggregates: Vec<(AggregateFunc, String)>,
        /// Emit MySQL `WITH ROLLUP` super-aggregate rows
        with_rollup: bool,
    },

    /// In-memory sort (optionally bounded to a top-K heap when `limit` is pushed down)
    Sort {
        input: Box<PhysicalPlan>,
        /// (expression, ascending)
        order_by: Vec<(ResolvedExpr, bool)>,
        /// Optional bounded top-K limit (`limit + offset`) pushed from an enclosing `Limit`
        limit: Option<usize>,
    },

    /// Limit rows returned
    Limit {
        input: Box<PhysicalPlan>,
        limit: Option<u64>,
        offset: Option<u64>,
    },

    /// Hash-based distinct
    HashDistinct { input: Box<PhysicalPlan> },

    /// Set operation (`UNION` / `INTERSECT` / `EXCEPT`) of two query plans
    Union {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        op: crate::planner::logical::SetOpKind,
        all: bool,
    },

    /// Recursive CTE (`WITH RECURSIVE`)
    RecursiveCte {
        name: String,
        seed: Box<PhysicalPlan>,
        recursive: Box<PhysicalPlan>,
        all: bool,
        columns: Vec<OutputColumn>,
    },

    /// Current iteration's working table for a recursive CTE
    CteWorkTable {
        name: String,
        columns: Vec<OutputColumn>,
    },

    /// Single empty row (TABLE_DEE)
    SingleRow,

    /// Standalone `JSON_TABLE(...)` table-valued function
    JsonTable {
        table: crate::planner::logical::ResolvedJsonTable,
        columns: Vec<OutputColumn>,
    },

    /// Correlated / lateral join with a `JSON_TABLE(...)` on the right side
    JsonTableJoin {
        left: Box<PhysicalPlan>,
        table: crate::planner::logical::ResolvedJsonTable,
        right_columns: Vec<OutputColumn>,
        join_type: JoinType,
        condition: Option<ResolvedExpr>,
    },

    /// Window function computation
    Window {
        input: Box<PhysicalPlan>,
        window_funcs: Vec<crate::planner::logical::WindowFuncDesc>,
    },

    // ============ DML Operations ============
    /// INSERT (or REPLACE) rows into a table
    Insert {
        table: TableName,
        columns: Vec<ResolvedColumn>,
        values: Vec<Vec<ResolvedExpr>>,
        /// Column indices that are auto_increment (value generated if NULL)
        auto_increment_indices: Vec<usize>,
        /// Primary key column indices for PK-based storage keys
        pk_column_indices: Vec<usize>,
        /// IGNORE modifier — suppress errors, convert to warnings
        ignore: bool,
        /// REPLACE semantics — delete conflicting PK/UNIQUE rows before insert
        replace: bool,
        /// ON DUPLICATE KEY UPDATE: (column_index, new_value_expr)
        on_duplicate: Vec<(usize, ResolvedExpr)>,
        /// View `WITH CHECK OPTION` predicates `(qualified_view_name, predicate)`.
        view_checks: Vec<(String, ResolvedExpr)>,
    },

    /// INSERT (or REPLACE) ... SELECT — insert rows from a source query
    InsertSelect {
        table: TableName,
        columns: Vec<ResolvedColumn>,
        source: Box<PhysicalPlan>,
        /// Column indices that are auto_increment (value generated if NULL)
        auto_increment_indices: Vec<usize>,
        /// Primary key column indices for PK-based storage keys
        pk_column_indices: Vec<usize>,
        /// Maps source column index → target column index for partial column lists.
        /// None when all columns are targeted (1:1 mapping).
        column_map: Option<Vec<usize>>,
        /// IGNORE modifier — suppress errors, convert to warnings
        ignore: bool,
        /// REPLACE semantics — delete conflicting PK/UNIQUE rows before insert
        replace: bool,
        /// ON DUPLICATE KEY UPDATE: (column_index, new_value_expr)
        on_duplicate: Vec<(usize, ResolvedExpr)>,
        /// View `WITH CHECK OPTION` predicates `(qualified_view_name, predicate)`.
        view_checks: Vec<(String, ResolvedExpr)>,
    },

    /// UPDATE rows in a table
    Update {
        table: TableName,
        /// (column, new value)
        assignments: Vec<(ResolvedColumn, ResolvedExpr)>,
        filter: Option<ResolvedExpr>,
        /// PK value for PointGet fast path (O(1) instead of full scan)
        key_value: Option<ResolvedExpr>,
        /// The key column's type, where `key_value` is set.
        key_type: Option<DataType>,
        /// PK tuples for batched MultiGet DML fast path (deadlock-safe sorted locking)
        multi_keys: Vec<Vec<ResolvedExpr>>,
        /// PK column types where `multi_keys` is non-empty
        multi_key_types: Vec<DataType>,
        /// Index range/multi-range scan path (PRIMARY ranges or any secondary index)
        index_scan: Option<DmlIndexScan>,
        order_by: Vec<(ResolvedExpr, bool)>,
        limit: Option<usize>,
        /// Primary key column indices (positions in the full table row)
        pk_column_indices: Vec<usize>,
        ignore: bool,
        /// View `WITH CHECK OPTION` predicates `(qualified_view_name, predicate)`.
        view_checks: Vec<(String, ResolvedExpr)>,
    },

    /// DELETE rows from a table
    Delete {
        table: TableName,
        filter: Option<ResolvedExpr>,
        /// PK value for PointGet fast path (O(1) instead of full scan)
        key_value: Option<ResolvedExpr>,
        /// The key column's type, where `key_value` is set.
        key_type: Option<DataType>,
        /// PK tuples for batched MultiGet DML fast path (deadlock-safe sorted locking)
        multi_keys: Vec<Vec<ResolvedExpr>>,
        /// PK column types where `multi_keys` is non-empty
        multi_key_types: Vec<DataType>,
        /// Index range/multi-range scan path (PRIMARY ranges or any secondary index)
        index_scan: Option<DmlIndexScan>,
        order_by: Vec<(ResolvedExpr, bool)>,
        limit: Option<usize>,
        ignore: bool,
    },

    /// Join-driven multi-table DELETE
    MultiDelete {
        source: Box<PhysicalPlan>,
        targets: Vec<PhysicalMultiDeleteTarget>,
        non_target_tables: Vec<TableName>,
        ignore: bool,
    },

    /// Join-driven multi-table UPDATE
    MultiUpdate {
        source: Box<PhysicalPlan>,
        targets: Vec<PhysicalMultiUpdateTarget>,
        assign_order: Vec<(usize, usize)>,
        non_target_tables: Vec<TableName>,
        ignore: bool,
    },

    // ============ DDL Operations ============
    /// CREATE TABLE
    CreateTable {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        indexes: Vec<crate::catalog::IndexSpec>,
        foreign_keys: Vec<crate::catalog::ForeignKeySpec>,
        check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
        auto_increment: Option<u64>,
        if_not_exists: bool,
        default_collation: crate::collation::CollationId,
        comment: Option<String>,
    },

    /// CREATE TABLE ... SELECT
    CreateTableAs {
        name: TableName,
        columns: Vec<ColumnDef>,
        constraints: Vec<Constraint>,
        indexes: Vec<crate::catalog::IndexSpec>,
        foreign_keys: Vec<crate::catalog::ForeignKeySpec>,
        check_constraints: Vec<crate::catalog::CheckConstraintSpec>,
        auto_increment: Option<u64>,
        if_not_exists: bool,
        default_collation: crate::collation::CollationId,
        comment: Option<String>,
        source: Box<PhysicalPlan>,
    },

    /// ALTER TABLE
    AlterTable {
        table: TableName,
        ops: Vec<crate::planner::logical::AlterTableOp>,
        algorithm: crate::planner::logical::AlterAlgorithm,
        lock: crate::planner::logical::AlterLock,
    },
    /// RENAME TABLE old1 TO new1 [, old2 TO new2, ...]
    RenameTable { pairs: Vec<(TableName, TableName)> },

    /// DROP [TEMPORARY] TABLE
    DropTable {
        name: TableName,
        if_exists: bool,
        temporary: bool,
    },

    /// DROP [TEMPORARY] TABLE t1, t2, t3 (multiple tables)
    DropMultipleTables {
        names: Vec<TableName>,
        if_exists: bool,
        temporary: bool,
    },

    /// TRUNCATE TABLE
    TruncateTable { table: TableName },

    /// Materialized derived table (subquery in FROM)
    Materialize { input: Box<PhysicalPlan> },

    /// CREATE VIEW
    CreateView {
        name: TableName,
        query_sql: String,
        or_replace: bool,
    },

    /// DROP VIEW
    DropView { name: TableName, if_exists: bool },

    /// CREATE INDEX
    CreateIndex {
        table: TableName,
        spec: crate::catalog::IndexSpec,
        algorithm: crate::planner::logical::AlterAlgorithm,
        lock: crate::planner::logical::AlterLock,
    },

    /// DROP INDEX
    DropIndex {
        name: String,
        table: Option<TableName>,
        algorithm: crate::planner::logical::AlterAlgorithm,
        lock: crate::planner::logical::AlterLock,
    },

    /// CREATE DATABASE
    CreateDatabase {
        name: String,
        if_not_exists: bool,
        collation: crate::collation::CollationId,
    },

    /// ALTER DATABASE
    AlterDatabase {
        name: String,
        collation: crate::collation::CollationId,
    },

    /// DROP DATABASE
    DropDatabase { name: String, if_exists: bool },

    // ============ Auth Operations ============
    /// CREATE USER
    CreateUser {
        username: String,
        host: HostPattern,
        password: Option<String>,
        if_not_exists: bool,
    },

    /// DROP USER
    DropUser {
        username: String,
        host: HostPattern,
        if_exists: bool,
    },

    /// ALTER USER
    AlterUser {
        username: String,
        host: HostPattern,
        password: Option<String>,
    },

    /// SET PASSWORD
    SetPassword {
        username: String,
        host: HostPattern,
        password: String,
    },

    /// GRANT privileges
    Grant {
        privileges: Vec<Privilege>,
        object: PrivilegeObject,
        grantee: String,
        grantee_host: HostPattern,
        with_grant_option: bool,
    },

    /// REVOKE privileges
    Revoke {
        privileges: Vec<Privilege>,
        object: PrivilegeObject,
        grantee: String,
        grantee_host: HostPattern,
    },

    /// SHOW GRANTS
    ShowGrants {
        for_user: Option<(String, HostPattern)>,
    },
    /// SHOW {INDEX | INDEXES | KEYS}
    ShowIndex { table: TableName },
    /// SHOW CREATE TABLE
    ShowCreateTable { table: TableName, is_view: bool },

    /// ANALYZE TABLE t1 [, t2, ...]
    AnalyzeTable { tables: Vec<TableName> },
    /// CHECK TABLE t1 [, t2 ...]
    CheckTable { tables: Vec<TableName> },

    /// EXPLAIN — wraps the inner plan for MySQL-format EXPLAIN output
    Explain {
        inner: Box<PhysicalPlan>,
        format: crate::planner::logical::ExplainFormat,
    },
}

impl PhysicalPlan {
    /// Get the output columns of this plan node using default connection collation.
    /// Return the source table name (or `""` for computed expressions) for each
    /// output column, used for MySQL wire protocol `Table`/`Org_table` metadata.
    pub fn output_table_names(&self) -> Vec<String> {
        match self {
            PhysicalPlan::TableScan { table, columns, .. }
            | PhysicalPlan::PointGet { table, columns, .. }
            | PhysicalPlan::MultiGet { table, columns, .. }
            | PhysicalPlan::RangeScan { table, columns, .. }
            | PhysicalPlan::MultiRange { table, columns, .. } => {
                vec![table.table.clone(); columns.len()]
            }
            PhysicalPlan::Project { expressions, .. } => expressions
                .iter()
                .map(|(expr, _)| match expr {
                    crate::planner::logical::ResolvedExpr::Column(c) => c.table.clone(),
                    _ => String::new(),
                })
                .collect(),
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::HashDistinct { input, .. } => input.output_table_names(),
            PhysicalPlan::NestedLoopJoin { left, right, .. }
            | PhysicalPlan::HashJoin { left, right, .. } => {
                let mut tables = left.output_table_names();
                tables.extend(right.output_table_names());
                tables
            }
            PhysicalPlan::JsonTable { table, columns } => {
                vec![table.alias.clone(); columns.len()]
            }
            PhysicalPlan::JsonTableJoin {
                left,
                table,
                right_columns,
                ..
            } => {
                let mut tables = left.output_table_names();
                tables.extend(std::iter::repeat_n(
                    table.alias.clone(),
                    right_columns.len(),
                ));
                tables
            }
            _ => Vec::new(),
        }
    }

    pub fn output_columns(&self) -> Vec<OutputColumn> {
        self.output_columns_with_collation(crate::collation::CollationId::DEFAULT)
    }

    /// Get the output columns of this plan node using `conn_col` for bare literals.
    pub fn output_columns_with_collation(
        &self,
        conn_col: crate::collation::CollationId,
    ) -> Vec<OutputColumn> {
        match self {
            PhysicalPlan::TableScan { columns, .. }
            | PhysicalPlan::PointGet { columns, .. }
            | PhysicalPlan::MultiGet { columns, .. }
            | PhysicalPlan::RangeScan { columns, .. }
            | PhysicalPlan::MultiRange { columns, .. }
            | PhysicalPlan::Empty { columns, .. } => columns.clone(),

            PhysicalPlan::Filter { input, .. } => input.output_columns_with_collation(conn_col),

            PhysicalPlan::Project { input, expressions } => {
                let input_cols = input.output_columns_with_collation(conn_col);
                expressions
                    .iter()
                    .enumerate()
                    .map(|(i, (expr, alias))| OutputColumn {
                        id: i,
                        name: alias.clone(),
                        data_type: expr.data_type(),
                        nullable: expr.is_nullable(),
                        collation: expr.expr_collation(conn_col),
                        type_meta: match expr {
                            crate::planner::logical::ResolvedExpr::Column(c) => {
                                if c.type_meta == Default::default() {
                                    input_cols
                                        .get(c.index)
                                        .map(|ic| ic.type_meta)
                                        .unwrap_or_default()
                                } else {
                                    c.type_meta
                                }
                            }
                            _ => Default::default(),
                        },
                    })
                    .collect()
            }

            PhysicalPlan::NestedLoopJoin { left, right, .. }
            | PhysicalPlan::HashJoin { left, right, .. } => {
                let mut cols = left.output_columns_with_collation(conn_col);
                let offset = cols.len();
                for mut col in right.output_columns_with_collation(conn_col) {
                    col.id += offset;
                    cols.push(col);
                }
                cols
            }

            PhysicalPlan::HashAggregate {
                group_by,
                aggregates,
                ..
            } => {
                let mut cols: Vec<OutputColumn> = group_by
                    .iter()
                    .enumerate()
                    .map(|(i, expr)| OutputColumn {
                        id: i,
                        name: format!("group_{}", i),
                        data_type: expr.data_type(),
                        nullable: expr.is_nullable(),
                        collation: expr.expr_collation(conn_col),
                        type_meta: match expr {
                            crate::planner::logical::ResolvedExpr::Column(c) => c.type_meta,
                            _ => Default::default(),
                        },
                    })
                    .collect();
                let offset = cols.len();
                for (i, (agg, alias)) in aggregates.iter().enumerate() {
                    let collation =
                        if matches!(agg.result_type, DataType::Blob | DataType::Geometry) {
                            crate::collation::CollationId::Binary
                        } else if let Some(first_arg) = agg.args.first() {
                            if matches!(agg.result_type, DataType::Varchar(_) | DataType::Text) {
                                first_arg.expr_collation(conn_col)
                            } else {
                                conn_col
                            }
                        } else {
                            conn_col
                        };
                    let type_meta = match agg.args.first() {
                        Some(crate::planner::logical::ResolvedExpr::Column(c)) => {
                            match agg.name.to_ascii_uppercase().as_str() {
                                "MIN" | "MAX" | "SUM" => crate::catalog::ColumnTypeMeta {
                                    float_scale: c.type_meta.float_scale,
                                    ..Default::default()
                                },
                                "AVG" => crate::catalog::ColumnTypeMeta {
                                    float_scale: c
                                        .type_meta
                                        .float_scale
                                        .map(|d| d.saturating_add(4)),
                                    ..Default::default()
                                },
                                _ => Default::default(),
                            }
                        }
                        _ => Default::default(),
                    };
                    cols.push(OutputColumn {
                        id: offset + i,
                        name: alias.clone(),
                        data_type: agg.result_type.clone(),
                        nullable: true,
                        collation,
                        type_meta,
                    });
                }
                cols
            }

            PhysicalPlan::Sort { input, .. } => input.output_columns_with_collation(conn_col),
            PhysicalPlan::Limit { input, .. } => input.output_columns_with_collation(conn_col),
            PhysicalPlan::HashDistinct { input } => input.output_columns_with_collation(conn_col),
            PhysicalPlan::Union { left, right, .. } => {
                let mut cols = left.output_columns_with_collation(conn_col);
                let rcols = right.output_columns_with_collation(conn_col);
                for (lc, rc) in cols.iter_mut().zip(rcols.iter()) {
                    lc.data_type = crate::planner::logical::widen_union_data_type(
                        &lc.data_type,
                        &rc.data_type,
                    );
                    lc.nullable = lc.nullable || rc.nullable;
                    if matches!(lc.data_type, DataType::Varchar(_) | DataType::Text)
                        && matches!(rc.data_type, DataType::Varchar(_) | DataType::Text)
                    {
                        if let Ok(attr) = crate::collation::derive_collation(
                            crate::collation::CollationAttr::implicit(lc.collation),
                            crate::collation::CollationAttr::implicit(rc.collation),
                            "UNION",
                        ) {
                            lc.collation = attr.collation;
                        }
                    }
                }
                cols
            }
            PhysicalPlan::Materialize { input } => input.output_columns_with_collation(conn_col),
            PhysicalPlan::RecursiveCte { columns, .. }
            | PhysicalPlan::CteWorkTable { columns, .. } => columns.clone(),
            PhysicalPlan::Window { input, .. } => input.output_columns_with_collation(conn_col),
            PhysicalPlan::SingleRow => vec![],
            PhysicalPlan::JsonTable { columns, .. } => columns.clone(),
            PhysicalPlan::JsonTableJoin {
                left,
                right_columns,
                join_type,
                ..
            } => {
                let mut cols = left.output_columns_with_collation(conn_col);
                let mut right_cols = right_columns.clone();
                if matches!(join_type, JoinType::Left | JoinType::Full) {
                    for c in &mut right_cols {
                        c.nullable = true;
                    }
                }
                let base = cols.len();
                for (i, c) in right_cols.iter_mut().enumerate() {
                    c.id = base + i;
                }
                cols.extend(right_cols);
                cols
            }

            // DML/DDL operations don't produce query output
            PhysicalPlan::Insert { .. }
            | PhysicalPlan::InsertSelect { .. }
            | PhysicalPlan::Update { .. }
            | PhysicalPlan::Delete { .. }
            | PhysicalPlan::MultiDelete { .. }
            | PhysicalPlan::MultiUpdate { .. }
            | PhysicalPlan::CreateTable { .. }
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
            | PhysicalPlan::DropDatabase { .. } => vec![],

            // Auth operations don't produce query output columns
            PhysicalPlan::CreateUser { .. }
            | PhysicalPlan::DropUser { .. }
            | PhysicalPlan::AlterUser { .. }
            | PhysicalPlan::SetPassword { .. }
            | PhysicalPlan::Grant { .. }
            | PhysicalPlan::Revoke { .. }
            | PhysicalPlan::ShowGrants { .. } => vec![],

            // SHOW INDEX returns MySQL 8.0's 15-column result set
            PhysicalPlan::ShowIndex { .. } => vec![
                OutputColumn {
                    id: 0,
                    name: "Table".to_string(),
                    data_type: DataType::Varchar(64),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 1,
                    name: "Non_unique".to_string(),
                    data_type: DataType::BigInt,
                    nullable: false,
                    collation: crate::collation::CollationId::Binary,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 2,
                    name: "Key_name".to_string(),
                    data_type: DataType::Varchar(64),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 3,
                    name: "Seq_in_index".to_string(),
                    data_type: DataType::BigInt,
                    nullable: false,
                    collation: crate::collation::CollationId::Binary,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 4,
                    name: "Column_name".to_string(),
                    data_type: DataType::Varchar(64),
                    nullable: true,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 5,
                    name: "Collation".to_string(),
                    data_type: DataType::Varchar(1),
                    nullable: true,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 6,
                    name: "Cardinality".to_string(),
                    data_type: DataType::BigInt,
                    nullable: true,
                    collation: crate::collation::CollationId::Binary,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 7,
                    name: "Sub_part".to_string(),
                    data_type: DataType::BigInt,
                    nullable: true,
                    collation: crate::collation::CollationId::Binary,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 8,
                    name: "Packed".to_string(),
                    data_type: DataType::Varchar(10),
                    nullable: true,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 9,
                    name: "Null".to_string(),
                    data_type: DataType::Varchar(3),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 10,
                    name: "Index_type".to_string(),
                    data_type: DataType::Varchar(16),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 11,
                    name: "Comment".to_string(),
                    data_type: DataType::Varchar(16),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 12,
                    name: "Index_comment".to_string(),
                    data_type: DataType::Varchar(1024),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 13,
                    name: "Visible".to_string(),
                    data_type: DataType::Varchar(3),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 14,
                    name: "Expression".to_string(),
                    data_type: DataType::Text,
                    nullable: true,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
            ],

            // SHOW CREATE TABLE returns (Table, Create Table);
            // SHOW CREATE VIEW returns MySQL 8.0's 4 columns.
            PhysicalPlan::ShowCreateTable { is_view, .. } => {
                if *is_view {
                    vec![
                        OutputColumn {
                            id: 0,
                            name: "View".to_string(),
                            data_type: DataType::Varchar(64),
                            nullable: false,
                            collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                            type_meta: Default::default(),
                        },
                        OutputColumn {
                            id: 1,
                            name: "Create View".to_string(),
                            data_type: DataType::Text,
                            nullable: false,
                            collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                            type_meta: Default::default(),
                        },
                        OutputColumn {
                            id: 2,
                            name: "character_set_client".to_string(),
                            data_type: DataType::Varchar(32),
                            nullable: false,
                            collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                            type_meta: Default::default(),
                        },
                        OutputColumn {
                            id: 3,
                            name: "collation_connection".to_string(),
                            data_type: DataType::Varchar(64),
                            nullable: false,
                            collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                            type_meta: Default::default(),
                        },
                    ]
                } else {
                    vec![
                        OutputColumn {
                            id: 0,
                            name: "Table".to_string(),
                            data_type: DataType::Varchar(64),
                            nullable: false,
                            collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                            type_meta: Default::default(),
                        },
                        OutputColumn {
                            id: 1,
                            name: "Create Table".to_string(),
                            data_type: DataType::Text,
                            nullable: false,
                            collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                            type_meta: Default::default(),
                        },
                    ]
                }
            }

            // EXPLAIN returns MySQL-format 12-column result set (TRADITIONAL)
            // or single-column EXPLAIN text (FORMAT=TREE).
            PhysicalPlan::Explain { format, .. } => match format {
                crate::planner::logical::ExplainFormat::Tree
                | crate::planner::logical::ExplainFormat::Json => vec![OutputColumn {
                    id: 0,
                    name: "EXPLAIN".to_string(),
                    data_type: DataType::Text,
                    nullable: false,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                }],
                crate::planner::logical::ExplainFormat::Traditional => {
                    let col_names = [
                        "id",
                        "select_type",
                        "table",
                        "partitions",
                        "type",
                        "possible_keys",
                        "key",
                        "key_len",
                        "ref",
                        "rows",
                        "filtered",
                        "Extra",
                    ];
                    col_names
                        .iter()
                        .enumerate()
                        .map(|(i, name)| OutputColumn {
                            id: i,
                            name: name.to_string(),
                            data_type: DataType::Varchar(255),
                            nullable: true,
                            collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                            type_meta: Default::default(),
                        })
                        .collect()
                }
            },

            // ANALYZE TABLE / CHECK TABLE return a 4-column status result set
            PhysicalPlan::AnalyzeTable { .. } | PhysicalPlan::CheckTable { .. } => vec![
                OutputColumn {
                    id: 0,
                    name: "Table".to_string(),
                    data_type: DataType::Varchar(255),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 1,
                    name: "Op".to_string(),
                    data_type: DataType::Varchar(255),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 2,
                    name: "Msg_type".to_string(),
                    data_type: DataType::Varchar(255),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
                OutputColumn {
                    id: 3,
                    name: "Msg_text".to_string(),
                    data_type: DataType::Varchar(255),
                    nullable: false,
                    collation: crate::collation::CollationId::Utf8mb3GeneralCi,
                    type_meta: Default::default(),
                },
            ],
        }
    }

    /// Check if this is a DDL statement
    /// Whether the plan reads table definitions and statistics rather than
    /// rows (`SHOW CREATE TABLE`, `SHOW INDEX`, `CHECK TABLE`, `ANALYZE
    /// TABLE`, `EXPLAIN`, `SHOW GRANTS`): it shows the catalog as it is
    /// now, whatever snapshot its transaction reads, as MySQL does.
    pub fn reads_catalog(&self) -> bool {
        matches!(
            self,
            PhysicalPlan::ShowIndex { .. }
                | PhysicalPlan::ShowCreateTable { .. }
                | PhysicalPlan::AnalyzeTable { .. }
                | PhysicalPlan::CheckTable { .. }
                | PhysicalPlan::ShowGrants { .. }
                | PhysicalPlan::Explain { .. }
        )
    }

    /// Whether the plan reads a table's definition and nothing of its
    /// rows (`SHOW CREATE TABLE`, `SHOW INDEX`): it needs only a metadata
    /// lock that `LOCK TABLES ... WRITE` lets through, as MySQL's `SH`.
    pub fn reads_definition_only(&self) -> bool {
        matches!(
            self,
            PhysicalPlan::ShowIndex { .. } | PhysicalPlan::ShowCreateTable { .. }
        )
    }

    /// Strongest per-scan locking-read mode (`Exclusive` > `Shared`) present
    /// anywhere in this physical plan, including nested derived tables and
    /// subqueries inside expressions.
    pub fn max_scan_lock_mode(&self) -> Option<crate::txn::LockMode> {
        use crate::txn::LockMode;
        fn merge(a: Option<LockMode>, b: Option<LockMode>) -> Option<LockMode> {
            match (a, b) {
                (Some(LockMode::Exclusive), _) | (_, Some(LockMode::Exclusive)) => {
                    Some(LockMode::Exclusive)
                }
                (Some(LockMode::Shared), _) | (_, Some(LockMode::Shared)) => Some(LockMode::Shared),
                (None, None) => None,
            }
        }
        fn query_lock_mode(q: &crate::planner::logical::ResolvedQuery) -> Option<LockMode> {
            match q {
                crate::planner::logical::ResolvedQuery::Select(sel) => select_lock_mode(sel),
                crate::planner::logical::ResolvedQuery::Union(u) => {
                    let mut acc = merge(query_lock_mode(&u.left), query_lock_mode(&u.right));
                    for ob in &u.order_by {
                        acc = merge(acc, expr_lock_mode(&ob.expr));
                    }
                    acc
                }
                crate::planner::logical::ResolvedQuery::RecursiveCte(r) => {
                    merge(query_lock_mode(&r.seed), query_lock_mode(&r.recursive))
                }
                crate::planner::logical::ResolvedQuery::CteWorkTable { .. } => None,
            }
        }
        fn select_lock_mode(sel: &crate::planner::logical::ResolvedSelect) -> Option<LockMode> {
            let mut acc = None;
            for t in sel.from.iter().chain(sel.joins.iter().map(|j| &j.table)) {
                if let Some(ref inner) = t.inner_query {
                    acc = merge(acc, query_lock_mode(inner));
                } else if let Some(ref jt) = t.json_table {
                    acc = merge(acc, expr_lock_mode(&jt.json_expr));
                } else {
                    acc = merge(acc, t.scan_lock.map(|l| l.mode));
                }
            }
            for j in &sel.joins {
                if let Some(ref c) = j.condition {
                    acc = merge(acc, expr_lock_mode(c));
                }
            }
            if let Some(ref f) = sel.filter {
                acc = merge(acc, expr_lock_mode(f));
            }
            for item in &sel.columns {
                if let crate::planner::logical::ResolvedSelectItem::Expr { expr, .. } = item {
                    acc = merge(acc, expr_lock_mode(expr));
                }
            }
            if let Some(ref h) = sel.having {
                acc = merge(acc, expr_lock_mode(h));
            }
            for ob in &sel.order_by {
                acc = merge(acc, expr_lock_mode(&ob.expr));
            }
            acc
        }
        fn expr_lock_mode(expr: &ResolvedExpr) -> Option<LockMode> {
            match expr {
                ResolvedExpr::ScalarSubquery { query, .. }
                | ResolvedExpr::ExistsSubquery { query, .. } => query_lock_mode(query),
                ResolvedExpr::InSubquery { expr, query, .. }
                | ResolvedExpr::QuantifiedSubquery { expr, query, .. } => {
                    merge(expr_lock_mode(expr), query_lock_mode(query))
                }
                ResolvedExpr::BinaryOp { left, right, .. } => {
                    merge(expr_lock_mode(left), expr_lock_mode(right))
                }
                ResolvedExpr::UnaryOp { expr, .. }
                | ResolvedExpr::Cast { expr, .. }
                | ResolvedExpr::IsNull { expr, .. }
                | ResolvedExpr::BooleanTest { expr, .. }
                | ResolvedExpr::Collate { expr, .. } => expr_lock_mode(expr),
                ResolvedExpr::Function { args, order_by, .. } => {
                    let acc = args.iter().fold(None, |a, e| merge(a, expr_lock_mode(e)));
                    order_by
                        .iter()
                        .fold(acc, |a, (e, _)| merge(a, expr_lock_mode(e)))
                }
                ResolvedExpr::Case {
                    operand,
                    conditions,
                    results,
                    else_result,
                    ..
                } => {
                    let mut acc = operand.as_deref().and_then(expr_lock_mode);
                    for c in conditions {
                        acc = merge(acc, expr_lock_mode(c));
                    }
                    for r in results {
                        acc = merge(acc, expr_lock_mode(r));
                    }
                    merge(acc, else_result.as_deref().and_then(expr_lock_mode))
                }
                ResolvedExpr::InList { expr, list, .. } => {
                    let acc = expr_lock_mode(expr);
                    list.iter().fold(acc, |a, e| merge(a, expr_lock_mode(e)))
                }
                ResolvedExpr::Between {
                    expr, low, high, ..
                } => merge(
                    expr_lock_mode(expr),
                    merge(expr_lock_mode(low), expr_lock_mode(high)),
                ),
                ResolvedExpr::WindowFunction {
                    args,
                    partition_by,
                    order_by,
                    ..
                } => {
                    let mut acc = args.iter().fold(None, |a, e| merge(a, expr_lock_mode(e)));
                    for p in partition_by {
                        acc = merge(acc, expr_lock_mode(p));
                    }
                    for (o, _) in order_by {
                        acc = merge(acc, expr_lock_mode(o));
                    }
                    acc
                }
                _ => None,
            }
        }
        match self {
            PhysicalPlan::TableScan {
                filter, scan_lock, ..
            } => merge(
                scan_lock.map(|l| l.mode),
                filter.as_ref().and_then(expr_lock_mode),
            ),
            PhysicalPlan::Empty { locked_table, .. } => {
                locked_table.as_deref().map(|(_, l)| l.mode)
            }
            PhysicalPlan::PointGet {
                key_value,
                remaining_filter,
                scan_lock,
                ..
            } => merge(
                merge(scan_lock.map(|l| l.mode), expr_lock_mode(key_value)),
                remaining_filter.as_ref().and_then(expr_lock_mode),
            ),
            PhysicalPlan::MultiGet {
                keys,
                remaining_filter,
                scan_lock,
                ..
            } => {
                let mut acc = scan_lock.map(|l| l.mode);
                for k in keys.iter().flatten() {
                    acc = merge(acc, expr_lock_mode(k));
                }
                merge(acc, remaining_filter.as_ref().and_then(expr_lock_mode))
            }
            PhysicalPlan::RangeScan {
                start_key,
                end_key,
                remaining_filter,
                scan_lock,
                ..
            } => {
                let mut acc = scan_lock.map(|l| l.mode);
                if let Some(s) = start_key {
                    acc = merge(acc, expr_lock_mode(s));
                }
                if let Some(e) = end_key {
                    acc = merge(acc, expr_lock_mode(e));
                }
                merge(acc, remaining_filter.as_ref().and_then(expr_lock_mode))
            }
            PhysicalPlan::MultiRange {
                remaining_filter,
                scan_lock,
                ..
            } => merge(
                scan_lock.map(|l| l.mode),
                remaining_filter.as_ref().and_then(expr_lock_mode),
            ),
            PhysicalPlan::Filter { input, predicate } => {
                merge(input.max_scan_lock_mode(), expr_lock_mode(predicate))
            }
            PhysicalPlan::Project { input, expressions } => {
                let mut acc = input.max_scan_lock_mode();
                for (e, _) in expressions {
                    acc = merge(acc, expr_lock_mode(e));
                }
                acc
            }
            PhysicalPlan::NestedLoopJoin {
                left,
                right,
                condition,
                ..
            }
            | PhysicalPlan::HashJoin {
                left,
                right,
                condition,
                ..
            } => merge(
                merge(left.max_scan_lock_mode(), right.max_scan_lock_mode()),
                condition.as_ref().and_then(expr_lock_mode),
            ),
            PhysicalPlan::Union { left, right, .. } => {
                merge(left.max_scan_lock_mode(), right.max_scan_lock_mode())
            }
            PhysicalPlan::RecursiveCte {
                seed, recursive, ..
            } => merge(seed.max_scan_lock_mode(), recursive.max_scan_lock_mode()),
            PhysicalPlan::HashAggregate {
                input,
                group_by,
                aggregates,
                ..
            } => {
                let mut acc = input.max_scan_lock_mode();
                for g in group_by {
                    acc = merge(acc, expr_lock_mode(g));
                }
                for (agg, _) in aggregates {
                    for a in &agg.args {
                        acc = merge(acc, expr_lock_mode(a));
                    }
                    for (ob, _) in &agg.order_by {
                        acc = merge(acc, expr_lock_mode(ob));
                    }
                }
                acc
            }
            PhysicalPlan::Sort {
                input, order_by, ..
            } => {
                let mut acc = input.max_scan_lock_mode();
                for (e, _) in order_by {
                    acc = merge(acc, expr_lock_mode(e));
                }
                acc
            }
            PhysicalPlan::Window {
                input,
                window_funcs,
                ..
            } => {
                let mut acc = input.max_scan_lock_mode();
                for wf in window_funcs {
                    for e in wf
                        .args
                        .iter()
                        .chain(&wf.partition_by)
                        .chain(wf.order_by.iter().map(|(e, _)| e))
                    {
                        acc = merge(acc, expr_lock_mode(e));
                    }
                }
                acc
            }
            PhysicalPlan::MultiUpdate {
                source, targets, ..
            } => {
                let mut acc = source.max_scan_lock_mode();
                for t in targets {
                    for (_, e) in &t.assignments {
                        acc = merge(acc, expr_lock_mode(e));
                    }
                }
                acc
            }
            PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::HashDistinct { input }
            | PhysicalPlan::InsertSelect { source: input, .. }
            | PhysicalPlan::CreateTableAs { source: input, .. }
            | PhysicalPlan::MultiDelete { source: input, .. } => input.max_scan_lock_mode(),
            PhysicalPlan::Insert { values, .. } => {
                let mut acc = None;
                for row in values {
                    for e in row {
                        acc = merge(acc, expr_lock_mode(e));
                    }
                }
                acc
            }
            PhysicalPlan::Update {
                assignments,
                filter,
                ..
            } => {
                let mut acc = filter.as_ref().and_then(expr_lock_mode);
                for (_, e) in assignments {
                    acc = merge(acc, expr_lock_mode(e));
                }
                acc
            }
            PhysicalPlan::Delete { filter, .. } => filter.as_ref().and_then(expr_lock_mode),
            PhysicalPlan::JsonTable { table, .. } => expr_lock_mode(&table.json_expr),
            PhysicalPlan::JsonTableJoin {
                left,
                table,
                condition,
                ..
            } => {
                let acc = merge(left.max_scan_lock_mode(), expr_lock_mode(&table.json_expr));
                merge(acc, condition.as_ref().and_then(expr_lock_mode))
            }
            _ => None,
        }
    }

    /// True if any scan in this plan (including inside subqueries) carries a
    /// `FOR UPDATE` or `FOR SHARE` lock.
    pub fn has_locking_read(&self) -> bool {
        self.max_scan_lock_mode().is_some()
    }

    /// True if any scan in this plan (including inside subqueries) carries a
    /// `FOR UPDATE` (exclusive) lock.
    pub fn has_exclusive_locking_read(&self) -> bool {
        self.max_scan_lock_mode() == Some(crate::txn::LockMode::Exclusive)
    }

    /// Collect all tables scanned with an exclusive `FOR UPDATE` lock anywhere
    /// in this plan (including nested subqueries in expressions).
    pub fn exclusive_lock_tables(&self) -> Vec<TableName> {
        use crate::txn::LockMode;
        fn collect_expr(expr: &ResolvedExpr, out: &mut Vec<TableName>) {
            use ResolvedExpr as E;
            match expr {
                E::Column(_)
                | E::Literal(_)
                | E::UserVariable { .. }
                | E::SystemVariable { .. } => {}
                E::BinaryOp { left, right, .. } => {
                    collect_expr(left, out);
                    collect_expr(right, out);
                }
                E::UnaryOp { expr, .. }
                | E::IsNull { expr, .. }
                | E::BooleanTest { expr, .. }
                | E::Cast { expr, .. }
                | E::Collate { expr, .. } => collect_expr(expr, out),
                E::Function { args, order_by, .. } => {
                    for a in args {
                        collect_expr(a, out);
                    }
                    for (ob, _) in order_by {
                        collect_expr(ob, out);
                    }
                }
                E::InList { expr, list, .. } => {
                    collect_expr(expr, out);
                    for e in list {
                        collect_expr(e, out);
                    }
                }
                E::Between {
                    expr, low, high, ..
                } => {
                    collect_expr(expr, out);
                    collect_expr(low, out);
                    collect_expr(high, out);
                }
                E::Case {
                    operand,
                    conditions,
                    results,
                    else_result,
                    ..
                } => {
                    if let Some(o) = operand {
                        collect_expr(o, out);
                    }
                    for c in conditions {
                        collect_expr(c, out);
                    }
                    for r in results {
                        collect_expr(r, out);
                    }
                    if let Some(e) = else_result {
                        collect_expr(e, out);
                    }
                }
                E::ScalarSubquery { query, .. } | E::ExistsSubquery { query, .. } => {
                    collect_query(query, out);
                }
                E::InSubquery { expr, query, .. } | E::QuantifiedSubquery { expr, query, .. } => {
                    collect_expr(expr, out);
                    collect_query(query, out);
                }
                E::WindowFunction {
                    args,
                    partition_by,
                    order_by,
                    ..
                } => {
                    for e in args
                        .iter()
                        .chain(partition_by)
                        .chain(order_by.iter().map(|(e, _)| e))
                    {
                        collect_expr(e, out);
                    }
                }
            }
        }
        fn collect_table_ref(
            t: &crate::planner::logical::ResolvedTableRef,
            out: &mut Vec<TableName>,
        ) {
            if let Some(ref inner) = t.inner_query {
                collect_query(inner, out);
                return;
            }
            if let Some(ref jt) = t.json_table {
                collect_expr(&jt.json_expr, out);
                return;
            }
            if t.scan_lock.is_some_and(|l| l.mode == LockMode::Exclusive) {
                if let Some(ref tbl) = t.table {
                    out.push(tbl.clone());
                }
            }
        }
        fn collect_query(q: &crate::planner::logical::ResolvedQuery, out: &mut Vec<TableName>) {
            match q {
                crate::planner::logical::ResolvedQuery::Select(s) => collect_select(s, out),
                crate::planner::logical::ResolvedQuery::Union(u) => {
                    collect_query(&u.left, out);
                    collect_query(&u.right, out);
                    for o in &u.order_by {
                        collect_expr(&o.expr, out);
                    }
                }
                crate::planner::logical::ResolvedQuery::RecursiveCte(r) => {
                    collect_query(&r.seed, out);
                    collect_query(&r.recursive, out);
                }
                crate::planner::logical::ResolvedQuery::CteWorkTable { .. } => {}
            }
        }
        fn collect_select(s: &crate::planner::logical::ResolvedSelect, out: &mut Vec<TableName>) {
            for t in &s.from {
                collect_table_ref(t, out);
            }
            for j in &s.joins {
                collect_table_ref(&j.table, out);
                if let Some(ref c) = j.condition {
                    collect_expr(c, out);
                }
            }
            if let Some(ref f) = s.filter {
                collect_expr(f, out);
            }
            for item in &s.columns {
                if let crate::planner::logical::ResolvedSelectItem::Expr { expr, .. } = item {
                    collect_expr(expr, out);
                }
            }
            if let Some(ref h) = s.having {
                collect_expr(h, out);
            }
            for o in &s.order_by {
                collect_expr(&o.expr, out);
            }
        }
        fn collect_plan(plan: &PhysicalPlan, out: &mut Vec<TableName>) {
            match plan {
                PhysicalPlan::TableScan {
                    table,
                    scan_lock,
                    filter,
                    ..
                } => {
                    if scan_lock.is_some_and(|l| l.mode == LockMode::Exclusive) {
                        out.push(table.clone());
                    }
                    if let Some(f) = filter {
                        collect_expr(f, out);
                    }
                }
                PhysicalPlan::PointGet {
                    table,
                    scan_lock,
                    key_value,
                    remaining_filter,
                    ..
                } => {
                    if scan_lock.is_some_and(|l| l.mode == LockMode::Exclusive) {
                        out.push(table.clone());
                    }
                    collect_expr(key_value, out);
                    if let Some(f) = remaining_filter {
                        collect_expr(f, out);
                    }
                }
                PhysicalPlan::MultiGet {
                    table,
                    scan_lock,
                    keys,
                    remaining_filter,
                    ..
                } => {
                    if scan_lock.is_some_and(|l| l.mode == LockMode::Exclusive) {
                        out.push(table.clone());
                    }
                    for k in keys.iter().flatten() {
                        collect_expr(k, out);
                    }
                    if let Some(f) = remaining_filter {
                        collect_expr(f, out);
                    }
                }
                PhysicalPlan::RangeScan {
                    table,
                    scan_lock,
                    start_key,
                    end_key,
                    remaining_filter,
                    ..
                } => {
                    if scan_lock.is_some_and(|l| l.mode == LockMode::Exclusive) {
                        out.push(table.clone());
                    }
                    if let Some(s) = start_key {
                        collect_expr(s, out);
                    }
                    if let Some(e) = end_key {
                        collect_expr(e, out);
                    }
                    if let Some(f) = remaining_filter {
                        collect_expr(f, out);
                    }
                }
                PhysicalPlan::MultiRange {
                    table,
                    scan_lock,
                    remaining_filter,
                    ..
                } => {
                    if scan_lock.is_some_and(|l| l.mode == LockMode::Exclusive) {
                        out.push(table.clone());
                    }
                    if let Some(f) = remaining_filter {
                        collect_expr(f, out);
                    }
                }
                PhysicalPlan::Filter { input, predicate } => {
                    collect_plan(input, out);
                    collect_expr(predicate, out);
                }
                PhysicalPlan::Project { input, expressions } => {
                    collect_plan(input, out);
                    for (e, _) in expressions {
                        collect_expr(e, out);
                    }
                }
                PhysicalPlan::NestedLoopJoin {
                    left,
                    right,
                    condition,
                    ..
                }
                | PhysicalPlan::HashJoin {
                    left,
                    right,
                    condition,
                    ..
                } => {
                    collect_plan(left, out);
                    collect_plan(right, out);
                    if let Some(c) = condition {
                        collect_expr(c, out);
                    }
                }
                PhysicalPlan::HashAggregate {
                    input,
                    group_by,
                    aggregates,
                    ..
                } => {
                    collect_plan(input, out);
                    for g in group_by {
                        collect_expr(g, out);
                    }
                    for (a, _) in aggregates {
                        for arg in &a.args {
                            collect_expr(arg, out);
                        }
                        for (ob, _) in &a.order_by {
                            collect_expr(ob, out);
                        }
                    }
                }
                PhysicalPlan::Sort {
                    input, order_by, ..
                } => {
                    collect_plan(input, out);
                    for (e, _) in order_by {
                        collect_expr(e, out);
                    }
                }
                PhysicalPlan::Limit { input, .. } | PhysicalPlan::HashDistinct { input } => {
                    collect_plan(input, out);
                }
                PhysicalPlan::Window {
                    input,
                    window_funcs,
                    ..
                } => {
                    collect_plan(input, out);
                    for wf in window_funcs {
                        for e in wf
                            .args
                            .iter()
                            .chain(&wf.partition_by)
                            .chain(wf.order_by.iter().map(|(e, _)| e))
                        {
                            collect_expr(e, out);
                        }
                    }
                }
                PhysicalPlan::Union { left, right, .. } => {
                    collect_plan(left, out);
                    collect_plan(right, out);
                }
                PhysicalPlan::RecursiveCte {
                    seed, recursive, ..
                } => {
                    collect_plan(seed, out);
                    collect_plan(recursive, out);
                }
                PhysicalPlan::Empty {
                    locked_table: Some(lt),
                    ..
                } => {
                    if lt.1.mode == LockMode::Exclusive {
                        out.push(lt.0.clone());
                    }
                }
                PhysicalPlan::InsertSelect { source, .. }
                | PhysicalPlan::CreateTableAs { source, .. }
                | PhysicalPlan::MultiDelete { source, .. } => {
                    collect_plan(source, out);
                }
                PhysicalPlan::MultiUpdate {
                    source, targets, ..
                } => {
                    collect_plan(source, out);
                    for t in targets {
                        for (_, e) in &t.assignments {
                            collect_expr(e, out);
                        }
                    }
                }
                PhysicalPlan::JsonTable { table, .. } => {
                    collect_expr(&table.json_expr, out);
                }
                PhysicalPlan::JsonTableJoin {
                    left,
                    table,
                    condition,
                    ..
                } => {
                    collect_plan(left, out);
                    collect_expr(&table.json_expr, out);
                    if let Some(cond) = condition {
                        collect_expr(cond, out);
                    }
                }
                PhysicalPlan::Insert { values, .. } => {
                    for row in values {
                        for e in row {
                            collect_expr(e, out);
                        }
                    }
                }
                PhysicalPlan::Update {
                    assignments,
                    filter,
                    ..
                } => {
                    if let Some(f) = filter {
                        collect_expr(f, out);
                    }
                    for (_, e) in assignments {
                        collect_expr(e, out);
                    }
                }
                PhysicalPlan::Delete {
                    filter: Some(f), ..
                } => {
                    collect_expr(f, out);
                }
                _ => {}
            }
        }
        let mut out = Vec::new();
        collect_plan(self, &mut out);
        out
    }

    /// True if any table scan in this plan (or nested subquery) has NO explicit
    /// `ScanLock`, meaning it performs a plain MVCC read that should use the
    /// transaction's consistent read view under `REPEATABLE READ`.
    pub fn has_unlocked_scan(&self) -> bool {
        fn expr_has_unlocked(expr: &ResolvedExpr) -> bool {
            use ResolvedExpr as E;
            match expr {
                E::Column(_)
                | E::Literal(_)
                | E::UserVariable { .. }
                | E::SystemVariable { .. } => false,
                E::BinaryOp { left, right, .. } => {
                    expr_has_unlocked(left) || expr_has_unlocked(right)
                }
                E::UnaryOp { expr, .. }
                | E::IsNull { expr, .. }
                | E::BooleanTest { expr, .. }
                | E::Cast { expr, .. }
                | E::Collate { expr, .. } => expr_has_unlocked(expr),
                E::Function { args, order_by, .. } => {
                    args.iter().any(expr_has_unlocked)
                        || order_by.iter().any(|(e, _)| expr_has_unlocked(e))
                }
                E::InList { expr, list, .. } => {
                    expr_has_unlocked(expr) || list.iter().any(expr_has_unlocked)
                }
                E::Between {
                    expr, low, high, ..
                } => expr_has_unlocked(expr) || expr_has_unlocked(low) || expr_has_unlocked(high),
                E::Case {
                    operand,
                    conditions,
                    results,
                    else_result,
                    ..
                } => {
                    operand.as_deref().is_some_and(expr_has_unlocked)
                        || conditions.iter().any(expr_has_unlocked)
                        || results.iter().any(expr_has_unlocked)
                        || else_result.as_deref().is_some_and(expr_has_unlocked)
                }
                E::ScalarSubquery { query, .. } | E::ExistsSubquery { query, .. } => {
                    query_has_unlocked(query)
                }
                E::InSubquery { expr, query, .. } | E::QuantifiedSubquery { expr, query, .. } => {
                    expr_has_unlocked(expr) || query_has_unlocked(query)
                }
                E::WindowFunction {
                    args,
                    partition_by,
                    order_by,
                    ..
                } => {
                    args.iter().any(expr_has_unlocked)
                        || partition_by.iter().any(expr_has_unlocked)
                        || order_by.iter().any(|(e, _)| expr_has_unlocked(e))
                }
            }
        }
        fn table_ref_has_unlocked(t: &crate::planner::logical::ResolvedTableRef) -> bool {
            if let Some(ref inner) = t.inner_query {
                return query_has_unlocked(inner);
            }
            if let Some(ref jt) = t.json_table {
                return expr_has_unlocked(&jt.json_expr);
            }
            t.table.is_some() && t.scan_lock.is_none()
        }
        fn query_has_unlocked(q: &crate::planner::logical::ResolvedQuery) -> bool {
            match q {
                crate::planner::logical::ResolvedQuery::Select(s) => select_has_unlocked(s),
                crate::planner::logical::ResolvedQuery::Union(u) => {
                    query_has_unlocked(&u.left)
                        || query_has_unlocked(&u.right)
                        || u.order_by.iter().any(|o| expr_has_unlocked(&o.expr))
                }
                crate::planner::logical::ResolvedQuery::RecursiveCte(r) => {
                    query_has_unlocked(&r.seed) || query_has_unlocked(&r.recursive)
                }
                crate::planner::logical::ResolvedQuery::CteWorkTable { .. } => false,
            }
        }
        fn select_has_unlocked(s: &crate::planner::logical::ResolvedSelect) -> bool {
            s.from.iter().any(table_ref_has_unlocked)
                || s.joins.iter().any(|j| {
                    table_ref_has_unlocked(&j.table)
                        || j.condition.as_ref().is_some_and(expr_has_unlocked)
                })
                || s.filter.as_ref().is_some_and(expr_has_unlocked)
                || s.columns.iter().any(|item| match item {
                    crate::planner::logical::ResolvedSelectItem::Expr { expr, .. } => {
                        expr_has_unlocked(expr)
                    }
                    _ => false,
                })
                || s.having.as_ref().is_some_and(expr_has_unlocked)
                || s.order_by.iter().any(|o| expr_has_unlocked(&o.expr))
        }

        match self {
            PhysicalPlan::TableScan {
                scan_lock, filter, ..
            } => scan_lock.is_none() || filter.as_ref().is_some_and(expr_has_unlocked),
            PhysicalPlan::PointGet {
                scan_lock,
                key_value,
                remaining_filter,
                ..
            } => {
                scan_lock.is_none()
                    || expr_has_unlocked(key_value)
                    || remaining_filter.as_ref().is_some_and(expr_has_unlocked)
            }
            PhysicalPlan::MultiGet {
                scan_lock,
                keys,
                remaining_filter,
                ..
            } => {
                scan_lock.is_none()
                    || keys.iter().flatten().any(expr_has_unlocked)
                    || remaining_filter.as_ref().is_some_and(expr_has_unlocked)
            }
            PhysicalPlan::RangeScan {
                scan_lock,
                start_key,
                end_key,
                remaining_filter,
                ..
            } => {
                scan_lock.is_none()
                    || start_key.as_ref().is_some_and(expr_has_unlocked)
                    || end_key.as_ref().is_some_and(expr_has_unlocked)
                    || remaining_filter.as_ref().is_some_and(expr_has_unlocked)
            }
            PhysicalPlan::MultiRange {
                scan_lock,
                remaining_filter,
                ..
            } => scan_lock.is_none() || remaining_filter.as_ref().is_some_and(expr_has_unlocked),
            PhysicalPlan::Filter { input, predicate } => {
                input.has_unlocked_scan() || expr_has_unlocked(predicate)
            }
            PhysicalPlan::Project { input, expressions } => {
                input.has_unlocked_scan() || expressions.iter().any(|(e, _)| expr_has_unlocked(e))
            }
            PhysicalPlan::NestedLoopJoin {
                left,
                right,
                condition,
                ..
            }
            | PhysicalPlan::HashJoin {
                left,
                right,
                condition,
                ..
            } => {
                left.has_unlocked_scan()
                    || right.has_unlocked_scan()
                    || condition.as_ref().is_some_and(expr_has_unlocked)
            }
            PhysicalPlan::HashAggregate {
                input,
                group_by,
                aggregates,
                ..
            } => {
                input.has_unlocked_scan()
                    || group_by.iter().any(expr_has_unlocked)
                    || aggregates.iter().any(|(a, _)| {
                        a.args.iter().any(expr_has_unlocked)
                            || a.order_by.iter().any(|(e, _)| expr_has_unlocked(e))
                    })
            }
            PhysicalPlan::Sort {
                input, order_by, ..
            } => input.has_unlocked_scan() || order_by.iter().any(|(e, _)| expr_has_unlocked(e)),
            PhysicalPlan::Limit { input, .. } | PhysicalPlan::HashDistinct { input } => {
                input.has_unlocked_scan()
            }
            PhysicalPlan::Window {
                input,
                window_funcs,
                ..
            } => {
                input.has_unlocked_scan()
                    || window_funcs.iter().any(|wf| {
                        wf.args.iter().any(expr_has_unlocked)
                            || wf.partition_by.iter().any(expr_has_unlocked)
                            || wf.order_by.iter().any(|(e, _)| expr_has_unlocked(e))
                    })
            }
            PhysicalPlan::Union { left, right, .. } => {
                left.has_unlocked_scan() || right.has_unlocked_scan()
            }
            PhysicalPlan::RecursiveCte {
                seed, recursive, ..
            } => seed.has_unlocked_scan() || recursive.has_unlocked_scan(),
            PhysicalPlan::JsonTable { table, .. } => expr_has_unlocked(&table.json_expr),
            PhysicalPlan::JsonTableJoin {
                left,
                table,
                condition,
                ..
            } => {
                left.has_unlocked_scan()
                    || expr_has_unlocked(&table.json_expr)
                    || condition.as_ref().is_some_and(expr_has_unlocked)
            }
            _ => false,
        }
    }

    pub fn is_ddl(&self) -> bool {
        matches!(
            self,
            PhysicalPlan::CreateTable { .. }
                | PhysicalPlan::AlterTable { .. }
                | PhysicalPlan::RenameTable { .. }
                | PhysicalPlan::DropTable { .. }
                | PhysicalPlan::DropMultipleTables { .. }
                | PhysicalPlan::TruncateTable { .. }
                | PhysicalPlan::CreateIndex { .. }
                | PhysicalPlan::DropIndex { .. }
                | PhysicalPlan::CreateDatabase { .. }
                | PhysicalPlan::AlterDatabase { .. }
                | PhysicalPlan::DropDatabase { .. }
        )
    }

    /// Check if this is a DML statement
    pub fn is_dml(&self) -> bool {
        matches!(
            self,
            PhysicalPlan::Insert { .. }
                | PhysicalPlan::InsertSelect { .. }
                | PhysicalPlan::Update { .. }
                | PhysicalPlan::Delete { .. }
                | PhysicalPlan::MultiDelete { .. }
                | PhysicalPlan::MultiUpdate { .. }
        )
    }

    /// Distinct target base tables written by this DML plan (empty for non-DML).
    pub fn write_targets(&self) -> Vec<TableName> {
        match self {
            PhysicalPlan::Insert { table, .. }
            | PhysicalPlan::InsertSelect { table, .. }
            | PhysicalPlan::Update { table, .. }
            | PhysicalPlan::Delete { table, .. } => vec![table.clone()],
            PhysicalPlan::MultiDelete { targets, .. } => {
                let mut out: Vec<TableName> = targets.iter().map(|t| t.table.clone()).collect();
                out.sort_unstable();
                out.dedup();
                out
            }
            PhysicalPlan::MultiUpdate { targets, .. } => {
                let mut out: Vec<TableName> = targets.iter().map(|t| t.table.clone()).collect();
                out.sort_unstable();
                out.dedup();
                out
            }
            _ => Vec::new(),
        }
    }
}

/// Extract equi-join key pairs from a join condition.
///
/// Returns `(equi_keys, remaining_condition)` where:
/// - `equi_keys` is a vec of `(left_col_index, right_col_index)` pairs
///   (right indices are relative to the right input, i.e., offset by left_width)
/// - `remaining_condition` is the non-equi portion of the condition, if any
fn extract_equi_keys(
    condition: &ResolvedExpr,
    left_width: usize,
) -> (
    Vec<(usize, usize, crate::collation::CollationId)>,
    Option<ResolvedExpr>,
) {
    let mut equi_keys = Vec::new();
    let mut remaining_parts = Vec::new();
    collect_equi_keys(condition, left_width, &mut equi_keys, &mut remaining_parts);

    let remaining = if remaining_parts.is_empty() {
        None
    } else {
        Some(
            remaining_parts
                .into_iter()
                .reduce(|acc, part| ResolvedExpr::BinaryOp {
                    left: Box::new(acc),
                    op: BinaryOp::And,
                    right: Box::new(part),
                    result_type: DataType::Boolean,
                })
                .unwrap(),
        )
    };

    (equi_keys, remaining)
}

/// Return whether two columns compare identically under `CanonicalKey` hashing
/// as under MySQL's `=` operator. Cross-type comparisons (such as `VARCHAR = INT`,
/// `ENUM = INT`, `DATETIME(0) = DATETIME(6)`, or `TIME = VARCHAR`) require `=`'s
/// coercion semantics and must stay in the residual join condition rather than
/// becoming hash-join equi-keys.
fn equi_key_types_compatible(
    lc: &crate::planner::logical::ResolvedColumn,
    rc: &crate::planner::logical::ResolvedColumn,
) -> bool {
    if lc.type_meta.is_year != rc.type_meta.is_year {
        return false;
    }
    let l_time = lc.type_meta.text_kind == crate::catalog::TextKind::Time;
    let r_time = rc.type_meta.text_kind == crate::catalog::TextKind::Time;
    if l_time || r_time {
        return l_time && r_time && lc.type_meta.fsp == rc.type_meta.fsp;
    }
    let is_num = |dt: &DataType| {
        matches!(
            dt,
            DataType::Boolean
                | DataType::TinyInt
                | DataType::SmallInt
                | DataType::Int
                | DataType::BigInt
                | DataType::BigIntUnsigned
                | DataType::Float
                | DataType::Double
                | DataType::Decimal { .. }
        )
    };
    let is_str = |dt: &DataType| matches!(dt, DataType::Varchar(_) | DataType::Text);
    match (&lc.data_type, &rc.data_type) {
        (a, b) if is_num(a) && is_num(b) => true,
        (a, b) if is_str(a) && is_str(b) => true,
        (DataType::Blob, DataType::Blob) => true,
        (DataType::Bit(_), DataType::Bit(_)) => true,
        (DataType::Json, DataType::Json) => true,
        (DataType::Timestamp, DataType::Timestamp) => {
            lc.type_meta.temporal_kind == rc.type_meta.temporal_kind
                && lc.type_meta.fsp == rc.type_meta.fsp
        }
        _ => false,
    }
}

/// Recursively collect equi-join key pairs from AND-connected conditions.
fn collect_equi_keys(
    expr: &ResolvedExpr,
    left_width: usize,
    equi_keys: &mut Vec<(usize, usize, crate::collation::CollationId)>,
    remaining: &mut Vec<ResolvedExpr>,
) {
    match expr {
        ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            collect_equi_keys(left, left_width, equi_keys, remaining);
            collect_equi_keys(right, left_width, equi_keys, remaining);
        }
        ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => {
            // Check if this is Column(left_side) = Column(right_side)
            if let (ResolvedExpr::Column(lc), ResolvedExpr::Column(rc)) =
                (left.unwrap_collate(), right.unwrap_collate())
            {
                if equi_key_types_compatible(lc, rc) {
                    if let Ok(cmp_col) = ResolvedExpr::comparison_collation(
                        left,
                        right,
                        "=",
                        crate::collation::CollationId::DEFAULT,
                    ) {
                        if lc.index < left_width && rc.index >= left_width {
                            equi_keys.push((lc.index, rc.index - left_width, cmp_col));
                            return;
                        }
                        if rc.index < left_width && lc.index >= left_width {
                            equi_keys.push((rc.index, lc.index - left_width, cmp_col));
                            return;
                        }
                    }
                }
            }
            // Not an equi-join on left/right columns
            remaining.push(expr.clone());
        }
        _ => {
            remaining.push(expr.clone());
        }
    }
}

/// Physical planner - converts logical plans to physical plans
pub struct PhysicalPlanner;

impl PhysicalPlanner {
    /// Look up auto_increment and primary key column indices from the schema view.
    fn lookup_insert_metadata(
        table: &TableName,
        columns: &[ResolvedColumn],
        catalog: SchemaView<'_>,
    ) -> (Vec<usize>, Vec<usize>) {
        if let Some(table_def) = catalog.get_table(table) {
            let auto_inc: Vec<usize> = columns
                .iter()
                .enumerate()
                .filter(|(_, col)| {
                    table_def
                        .get_column(&col.name)
                        .is_some_and(|cd| cd.auto_increment)
                })
                .map(|(i, _)| i)
                .collect();
            let pk_indices: Vec<usize> = if let Some(pk_cols) = table_def.primary_key() {
                pk_cols
                    .iter()
                    .filter_map(|pk_name| {
                        columns
                            .iter()
                            .position(|c| c.name.eq_ignore_ascii_case(pk_name))
                    })
                    .collect()
            } else {
                vec![]
            };
            (auto_inc, pk_indices)
        } else {
            (vec![], vec![])
        }
    }

    /// Convert a logical plan to a physical plan
    pub fn plan(logical: LogicalPlan, catalog: &Catalog) -> PlannerResult<PhysicalPlan> {
        Self::plan_node(logical, SchemaView::new(catalog), None, None)
    }

    /// Convert a logical plan to a physical plan with a session's temporary
    /// tables overlaid on top of the shared catalog.
    pub fn plan_with_temp(
        logical: LogicalPlan,
        catalog: &Catalog,
        temp: Option<&std::collections::HashMap<TableName, TableDef>>,
    ) -> PlannerResult<PhysicalPlan> {
        Self::plan_node(logical, SchemaView::with_temp(catalog, temp), None, None)
    }

    /// Build a [`KeySchema`] for `table_name`'s primary key (single or composite).
    fn pk_key_schema(table_name: &TableName, catalog: SchemaView<'_>) -> Option<KeySchema> {
        let table_def = catalog.get_table(table_name)?;
        if let Some(pk_idx) = table_def.primary_index() {
            if pk_idx.parts.is_empty() {
                return None;
            }
            let mut parts = Vec::with_capacity(pk_idx.parts.len());
            let mut usable_prefix = pk_idx.parts.len();
            for (pos, part) in pk_idx.parts.iter().enumerate() {
                let col_idx = table_def.get_column_index_by_id(part.column_id)?;
                let col = &table_def.columns[col_idx];
                if usable_prefix == pk_idx.parts.len()
                    && (col.type_meta.text_kind == crate::catalog::TextKind::Time
                        || col.type_meta.is_year)
                {
                    usable_prefix = pos;
                }
                parts.push(
                    KeyColumnSpec::plain(col_idx, col.data_type.clone())
                        .with_descending(part.descending)
                        .with_prefix(part.prefix_len.map(|n| n as usize))
                        .with_collation(table_def.index_part_collation(part))
                        .with_temporal(col.type_meta.temporal_kind, col.type_meta.fsp.unwrap_or(0)),
                );
            }
            if usable_prefix == 0 {
                return None;
            }
            return Some(KeySchema::new(parts, true).with_usable_prefix(usable_prefix));
        }
        let pk_cols = table_def.primary_key()?;
        if pk_cols.is_empty() {
            return None;
        }
        let mut parts = Vec::with_capacity(pk_cols.len());
        let mut usable_prefix = pk_cols.len();
        for (pos, col_name) in pk_cols.iter().enumerate() {
            let idx = table_def.get_column_index(col_name)?;
            let col = &table_def.columns[idx];
            if usable_prefix == pk_cols.len()
                && (col.type_meta.text_kind == crate::catalog::TextKind::Time
                    || col.type_meta.is_year)
            {
                usable_prefix = pos;
            }
            parts.push(
                KeyColumnSpec::plain(idx, col.data_type.clone())
                    .with_collation(col.effective_collation())
                    .with_temporal(col.type_meta.temporal_kind, col.type_meta.fsp.unwrap_or(0)),
            );
        }
        if usable_prefix == 0 {
            return None;
        }
        Some(KeySchema::new(parts, true).with_usable_prefix(usable_prefix))
    }

    fn combine_and(parts: Vec<ResolvedExpr>) -> Option<ResolvedExpr> {
        parts
            .into_iter()
            .reduce(|acc, expr| ResolvedExpr::BinaryOp {
                left: Box::new(acc),
                op: BinaryOp::And,
                right: Box::new(expr),
                result_type: DataType::Boolean,
            })
    }

    /// Build [`KeySchema`]s for `PRIMARY` (if any) and every `Public` visible
    /// secondary index on `table_name`.
    fn candidate_key_schemas(table_name: &TableName, catalog: SchemaView<'_>) -> Vec<KeySchema> {
        let Some(table_def) = catalog.get_table(table_name) else {
            return Vec::new();
        };
        let mut schemas = Vec::new();
        if let Some(pk) = Self::pk_key_schema(table_name, catalog) {
            schemas.push(pk);
        }
        for idx in &table_def.indexes {
            if idx.is_primary() || !idx.is_public() || !idx.visible {
                continue;
            }
            let mut parts = Vec::with_capacity(idx.parts.len());
            let mut valid = true;
            let mut usable_prefix = idx.parts.len();
            for (pos, part) in idx.parts.iter().enumerate() {
                let Some(col_idx) = table_def.get_column_index_by_id(part.column_id) else {
                    valid = false;
                    break;
                };
                let col = &table_def.columns[col_idx];
                if usable_prefix == idx.parts.len()
                    && (col.type_meta.text_kind == crate::catalog::TextKind::Time
                        || col.type_meta.is_year)
                {
                    usable_prefix = pos;
                }
                parts.push(
                    KeyColumnSpec::plain(col_idx, col.data_type.clone())
                        .with_nullable(col.nullable)
                        .with_descending(part.descending)
                        .with_prefix(part.prefix_len.map(|n| n as usize))
                        .with_collation(table_def.index_part_collation(part))
                        .with_temporal(col.type_meta.temporal_kind, col.type_meta.fsp.unwrap_or(0)),
                );
            }
            if valid && usable_prefix > 0 {
                schemas.push(
                    KeySchema::for_index(idx.id, idx.name.clone(), parts, idx.unique)
                        .with_usable_prefix(usable_prefix),
                );
            }
        }
        schemas
    }

    /// Count top-level `AND` conjuncts in a filter expression for table-scan
    /// CPU cost comparison.
    fn count_conjuncts(expr: &ResolvedExpr) -> usize {
        if let ResolvedExpr::BinaryOp {
            op: crate::planner::logical::BinaryOp::And,
            left,
            right,
            ..
        } = expr
        {
            Self::count_conjuncts(left) + Self::count_conjuncts(right)
        } else {
            1
        }
    }

    /// Return `true` if a secondary index scan over `schema` can satisfy all
    /// `required_cols` and `residual` filter columns directly from the index
    /// key (non-prefixed binary-collation index parts + primary key suffix)
    /// without fetching clustered rows.
    fn is_index_covering(
        table_name: &TableName,
        schema: &KeySchema,
        residual: &[ResolvedExpr],
        required_cols: Option<&[usize]>,
        catalog: SchemaView<'_>,
    ) -> bool {
        if schema.is_primary() {
            return false;
        }
        let Some(table_def) = catalog.get_table(table_name) else {
            return false;
        };
        let mut needed = std::collections::BTreeSet::new();
        match required_cols {
            Some(cols) => {
                for &c in cols {
                    needed.insert(c);
                }
            }
            None => {
                for c in 0..table_def.columns.len() {
                    needed.insert(c);
                }
            }
        }
        for expr in residual {
            crate::executor::exec_expr::collect_resolved_expr_columns(expr, &mut needed);
        }

        let mut covered = std::collections::BTreeSet::new();
        for part in &schema.parts {
            if !part.is_prefix_truncated()
                && crate::executor::key::is_decodable(&part.data_type, part.collation)
            {
                covered.insert(part.col_index);
            }
        }
        if let Some(pk_cols) = table_def.primary_key() {
            for pk_name in &pk_cols {
                if let Some(idx) = table_def.get_column_index(pk_name) {
                    let col = &table_def.columns[idx];
                    if crate::executor::key::is_decodable(&col.data_type, col.effective_collation())
                    {
                        covered.insert(idx);
                    }
                }
            }
        }
        needed.is_subset(&covered)
    }

    /// Select the lowest-cost index access path across `PRIMARY` and all `Public`
    /// visible secondary indexes using [`crate::planner::cost::CostEstimator`]
    /// (live table row counts + `ANALYZE TABLE` prefix cardinalities), comparing
    /// against full `TableScan` and honouring any `USE`/`FORCE`/`IGNORE INDEX`
    /// hints targeting access-path (`JOIN`) scope.
    /// Returns `None` if `TableScan` is cheaper or no index narrows the scan, or
    /// `Some((schema, ext, covering))`.
    fn select_best_access(
        table: &TableName,
        filter: &ResolvedExpr,
        required_cols: Option<&[usize]>,
        index_hints: &[crate::planner::logical::ResolvedIndexHint],
        catalog: SchemaView<'_>,
    ) -> Option<(KeySchema, AccessExtraction, bool)> {
        use crate::planner::cost::CostEstimator;
        use crate::planner::logical::IndexHintKind;

        let table_id = catalog
            .get_table(table)
            .map(|d| d.id)
            .unwrap_or(crate::executor::encoding::TableId(0));
        let table_rows = CostEstimator::table_rows(table_id, catalog.catalog);
        let full_scan_cost =
            CostEstimator::table_scan_cost(table_rows, Self::count_conjuncts(filter));

        let mut use_or_force: Option<Vec<IndexId>> = None;
        let mut ignored: std::collections::HashSet<IndexId> = std::collections::HashSet::new();
        let mut forced: std::collections::HashSet<IndexId> = std::collections::HashSet::new();
        for hint in index_hints {
            if !hint.applies_to_join() {
                continue;
            }
            match hint.kind {
                IndexHintKind::Use => {
                    use_or_force
                        .get_or_insert_with(Vec::new)
                        .extend(hint.indexes.iter().copied());
                }
                IndexHintKind::Force => {
                    forced.extend(hint.indexes.iter().copied());
                    use_or_force
                        .get_or_insert_with(Vec::new)
                        .extend(hint.indexes.iter().copied());
                }
                IndexHintKind::Ignore => {
                    ignored.extend(hint.indexes.iter().copied());
                }
            }
        }

        let candidates: Vec<KeySchema> = Self::candidate_key_schemas(table, catalog)
            .into_iter()
            .filter(|s| {
                use_or_force
                    .as_ref()
                    .is_none_or(|allowed| allowed.contains(&s.index_id))
                    && !ignored.contains(&s.index_id)
            })
            .collect();

        // Tuple for deterministic cost + tie-break comparison:
        // (cost, !is_primary, !covering, residual_len, index_id)
        type Score = (f64, bool, bool, usize, IndexId);
        let score_lt = |a: &Score, b: &Score| -> bool {
            let diff = a.0 - b.0;
            if diff.abs() > 1e-9 {
                diff < 0.0
            } else {
                (a.1, a.2, a.3, a.4) < (b.1, b.2, b.3, b.4)
            }
        };

        let mut best: Option<(Score, KeySchema, AccessExtraction, bool)> = None;

        for schema in candidates {
            let ext = extract_access_path(filter, &schema);
            if !ext.narrowed {
                continue;
            }
            // Any proven contradiction proves the entire WHERE clause is false.
            if ext.as_static().is_some_and(|rs| rs.is_empty()) {
                return Some((schema, ext, false));
            }
            let covering =
                Self::is_index_covering(table, &schema, &ext.residual, required_cols, catalog);
            let is_forced = forced.contains(&schema.index_id);
            let access = CostEstimator::estimate_access_path(
                table_id,
                &schema,
                &ext,
                covering,
                catalog.catalog,
            );
            // Unless FORCE INDEX is specified, fall back to full TableScan when
            // scanning the table is cheaper than an index probe + row lookups.
            if !is_forced && access.cost > full_scan_cost {
                continue;
            }
            let score: Score = (
                access.cost,
                !schema.is_primary(),
                !covering,
                ext.residual.len(),
                schema.index_id,
            );
            if best
                .as_ref()
                .is_none_or(|(best_score, _, _, _)| score_lt(&score, best_score))
            {
                best = Some((score, schema, ext, covering));
            }
        }

        best.map(|(_, schema, ext, covering)| (schema, ext, covering))
    }

    /// Return `(fixed_eq_cols, is_unique_single_row)` for `source` over `schema`.
    ///
    /// A column is fixed to a constant equality value across the scan only when
    /// `source` consists of a single span whose prefix (or point tail) binds it
    /// to a single value. `is_unique_single_row` is true when a unique index
    /// fixes every key part to a non-NULL value (so at most one row can match).
    fn extract_fixed_eq_cols(
        schema: &KeySchema,
        source: &RangeSource,
    ) -> (std::collections::HashSet<usize>, bool) {
        let mut fixed = std::collections::HashSet::new();
        let mut unique_single = false;
        match source {
            RangeSource::Static(rs) if rs.spans.len() == 1 => {
                let span = &rs.spans[0];
                let mut any_null = false;
                for (i, val) in span.prefix_eq.iter().enumerate() {
                    if let Some(part) = schema.parts.get(i) {
                        fixed.insert(part.col_index);
                        if val.is_null() {
                            any_null = true;
                        }
                    }
                }
                if let Some(ref tail) = span.tail {
                    if let Some(pt) = tail.as_point() {
                        if let Some(part) = schema.parts.get(span.prefix_eq.len()) {
                            fixed.insert(part.col_index);
                            if pt.is_null() {
                                any_null = true;
                            }
                        }
                    }
                }
                if schema.unique
                    && !any_null
                    && schema.parts.iter().all(|p| fixed.contains(&p.col_index))
                {
                    unique_single = true;
                }
            }
            RangeSource::Dynamic(dyn_expr) if dyn_expr.as_single_point(schema).is_some() => {
                for part in &schema.parts {
                    fixed.insert(part.col_index);
                }
                if schema.unique {
                    unique_single = true;
                }
            }
            _ => {}
        }
        (fixed, unique_single)
    }

    /// Return `Some(reverse)` if scanning `schema` (in forward order when
    /// `reverse == false` or reverse order when `reverse == true`) produces rows
    /// already ordered according to `order_by`, given `fixed_eq_cols` (columns
    /// held constant across the scan) and `unique_single_row`.
    fn index_satisfies_order(
        schema: &KeySchema,
        table_def: &TableDef,
        order_by: &[(ResolvedExpr, bool)],
        fixed_eq_cols: &std::collections::HashSet<usize>,
        unique_single_row: bool,
    ) -> Option<bool> {
        if order_by.is_empty() {
            return None;
        }
        if unique_single_row {
            return Some(false);
        }

        // Only pure non-outer column references (and literals) can be satisfied
        // directly by index key order.
        let mut order_items: Vec<(usize, bool, Option<crate::collation::CollationId>)> =
            Vec::with_capacity(order_by.len());
        for (expr, asc) in order_by {
            match expr {
                ResolvedExpr::Column(rc) if !rc.is_outer_ref => {
                    let req_col = matches!(rc.data_type, DataType::Varchar(_) | DataType::Text)
                        .then_some(rc.collation);
                    order_items.push((rc.index, *asc, req_col));
                }
                ResolvedExpr::Collate {
                    expr: inner,
                    collation,
                    ..
                } => {
                    if let ResolvedExpr::Column(rc) = inner.unwrap_collate() {
                        if !rc.is_outer_ref {
                            let req_col =
                                matches!(rc.data_type, DataType::Varchar(_) | DataType::Text)
                                    .then_some(*collation);
                            order_items.push((rc.index, *asc, req_col));
                            continue;
                        }
                    }
                    return None;
                }
                ResolvedExpr::Literal(_) => {}
                _ => return None,
            }
        }
        if order_items.is_empty() {
            return Some(false);
        }

        // Effective key parts: index parts followed by PK suffix for secondary indexes.
        // Each entry is `(col_index, descending, usable_for_order, collation)`.
        let mut effective_parts: Vec<(usize, bool, bool, crate::collation::CollationId)> =
            Vec::with_capacity(schema.len() + 2);
        for (pos, part) in schema.parts.iter().enumerate() {
            let usable = pos < schema.usable_prefix_len
                && !part.is_prefix_truncated()
                && !matches!(part.data_type, DataType::Json | DataType::Geometry);
            effective_parts.push((part.col_index, part.descending, usable, part.collation));
        }
        if !schema.is_primary() {
            if let Some(pk_cols) = table_def.primary_key() {
                for pk_name in &pk_cols {
                    if let Some(col_idx) = table_def.get_column_index(pk_name) {
                        if !effective_parts.iter().any(|(c, _, _, _)| *c == col_idx) {
                            let col = &table_def.columns[col_idx];
                            let usable =
                                !matches!(col.data_type, DataType::Json | DataType::Geometry);
                            effective_parts.push((
                                col_idx,
                                false,
                                usable,
                                col.effective_collation(),
                            ));
                        }
                    }
                }
            }
        }

        let matches_dir = |reverse: bool| -> bool {
            let mut order_idx = 0usize;
            let mut part_idx = 0usize;
            let mut seen_cols = std::collections::HashSet::new();
            while order_idx < order_items.len() {
                let (ord_col, ord_asc, req_col) = order_items[order_idx];
                if fixed_eq_cols.contains(&ord_col) || seen_cols.contains(&ord_col) {
                    order_idx += 1;
                    continue;
                }
                while part_idx < effective_parts.len()
                    && fixed_eq_cols.contains(&effective_parts[part_idx].0)
                {
                    part_idx += 1;
                }
                if part_idx >= effective_parts.len() {
                    return false;
                }
                let (part_col, part_desc, usable, part_collation) = effective_parts[part_idx];
                let effective_asc = part_desc == reverse;
                let collation_ok = req_col.is_none_or(|c| c == part_collation);
                if part_col == ord_col && usable && collation_ok && effective_asc == ord_asc {
                    seen_cols.insert(ord_col);
                    order_idx += 1;
                    part_idx += 1;
                } else {
                    return false;
                }
            }
            true
        };

        if matches_dir(false) {
            Some(false)
        } else if matches_dir(true) {
            Some(true)
        } else {
            None
        }
    }

    /// Select an index access path that eliminates `ORDER BY` (in forward or
    /// reverse scan direction) whenever it is cheaper than unordered access +
    /// in-memory sort, or forced via `FORCE INDEX [FOR ORDER BY]`.
    ///
    /// Returns `Some((schema, ext, covering, reverse))` when sort can be
    /// eliminated.
    fn select_ordered_access(
        req: &OrderedAccessRequest<'_>,
        catalog: SchemaView<'_>,
    ) -> Option<(KeySchema, AccessExtraction, bool, bool)> {
        use crate::planner::cost::CostEstimator;
        use crate::planner::logical::IndexHintKind;

        let table_def = catalog.get_table(req.table)?;
        let table_id = table_def.id;
        let table_rows = CostEstimator::table_rows(table_id, catalog.catalog);

        // Compute baseline cost: best unordered access + in-memory sort.
        let (base_scan_cost, base_rows) = if let Some(f) = req.filter {
            if let Some((b_schema, b_ext, b_cov)) =
                Self::select_best_access(req.table, f, req.required_cols, req.index_hints, catalog)
            {
                if b_ext.as_static().is_some_and(|rs| rs.is_empty()) {
                    return Some((b_schema, b_ext, false, false));
                }
                let ac = CostEstimator::estimate_access_path(
                    table_id,
                    &b_schema,
                    &b_ext,
                    b_cov,
                    catalog.catalog,
                );
                (ac.cost, ac.est_rows)
            } else {
                (
                    CostEstimator::table_scan_cost(table_rows, Self::count_conjuncts(f)),
                    table_rows,
                )
            }
        } else {
            (CostEstimator::table_scan_cost(table_rows, 0), table_rows)
        };

        let sort_cost = match req.limit_hint {
            Some(k) => {
                let eff_k = (k.max(2) as f64).min(base_rows.max(2.0));
                base_rows * eff_k.log2() * 0.15
            }
            None => base_rows * base_rows.max(2.0).log2() * 0.15,
        };
        let baseline_total = base_scan_cost + sort_cost;

        let mut use_or_force: Option<Vec<IndexId>> = None;
        let mut ignored: std::collections::HashSet<IndexId> = std::collections::HashSet::new();
        let mut forced: std::collections::HashSet<IndexId> = std::collections::HashSet::new();
        for hint in req.index_hints {
            if !hint.applies_to_order_by() {
                continue;
            }
            match hint.kind {
                IndexHintKind::Use => {
                    use_or_force
                        .get_or_insert_with(Vec::new)
                        .extend(hint.indexes.iter().copied());
                }
                IndexHintKind::Force => {
                    forced.extend(hint.indexes.iter().copied());
                    use_or_force
                        .get_or_insert_with(Vec::new)
                        .extend(hint.indexes.iter().copied());
                }
                IndexHintKind::Ignore => {
                    ignored.extend(hint.indexes.iter().copied());
                }
            }
        }

        let candidates: Vec<KeySchema> = Self::candidate_key_schemas(req.table, catalog)
            .into_iter()
            .filter(|s| {
                use_or_force
                    .as_ref()
                    .is_none_or(|allowed| allowed.contains(&s.index_id))
                    && !ignored.contains(&s.index_id)
            })
            .collect();

        // Score tuple: (cost, !is_primary, !covering, reverse, residual_len, index_id)
        type Score = (f64, bool, bool, bool, usize, IndexId);
        let score_lt = |a: &Score, b: &Score| -> bool {
            let diff = a.0 - b.0;
            if diff.abs() > 1e-9 {
                diff < 0.0
            } else {
                (a.1, a.2, a.3, a.4, a.5) < (b.1, b.2, b.3, b.4, b.5)
            }
        };

        let mut best: Option<(Score, KeySchema, AccessExtraction, bool, bool)> = None;

        for schema in candidates {
            let ext = match req.filter {
                Some(f) => {
                    let e = extract_access_path(f, &schema);
                    if e.narrowed {
                        e
                    } else {
                        AccessExtraction {
                            source: RangeSource::Static(RangeSet::full()),
                            residual: vec![f.clone()],
                            narrowed: false,
                        }
                    }
                }
                None => AccessExtraction {
                    source: RangeSource::Static(RangeSet::full()),
                    residual: Vec::new(),
                    narrowed: false,
                },
            };

            if ext.as_static().is_some_and(|rs| rs.is_empty()) {
                return Some((schema, ext, false, false));
            }

            let (fixed_eq, unique_single) = Self::extract_fixed_eq_cols(&schema, &ext.source);
            let Some(reverse) = Self::index_satisfies_order(
                &schema,
                table_def,
                req.order_by,
                &fixed_eq,
                unique_single,
            ) else {
                continue;
            };

            let covering = Self::is_index_covering(
                req.table,
                &schema,
                &ext.residual,
                req.required_cols,
                catalog,
            );
            let is_forced = forced.contains(&schema.index_id);

            let access = CostEstimator::estimate_access_path(
                table_id,
                &schema,
                &ext,
                covering,
                catalog.catalog,
            );
            let scanned = match req.limit_hint {
                Some(0) => 0.0,
                Some(k) => {
                    if ext.residual.is_empty() {
                        access.est_rows.min(k as f64)
                    } else {
                        let res_conj = ext
                            .residual
                            .iter()
                            .map(Self::count_conjuncts)
                            .sum::<usize>()
                            .clamp(1, 3) as i32;
                        let sel = 0.1_f64.powi(res_conj);
                        ((k as f64) / sel).min(access.est_rows)
                    }
                }
                None => access.est_rows,
            };
            let per_row = if schema.is_primary() {
                1.1
            } else if covering {
                0.9
            } else {
                4.5
            } + 0.02 * (ext.residual.len() as f64);
            let ordered_cost = 0.5 + scanned * per_row + if reverse { 0.01 } else { 0.0 };

            if !is_forced && ordered_cost > baseline_total {
                continue;
            }

            let score: Score = (
                ordered_cost,
                !schema.is_primary(),
                !covering,
                reverse,
                ext.residual.len(),
                schema.index_id,
            );
            if best
                .as_ref()
                .is_none_or(|(best_score, _, _, _, _)| score_lt(&score, best_score))
            {
                best = Some((score, schema, ext, covering, reverse));
            }
        }

        best.map(|(_, schema, ext, covering, reverse)| (schema, ext, covering, reverse))
    }

    /// Optimize single-table ungrouped `SELECT MIN(col)` / `SELECT MAX(col)`
    /// into a single-seek forward or reverse index scan wrapped in `Limit(1)`.
    ///
    /// Returns `Some(child_plan)` to place underneath `HashAggregate` (which
    /// maps 0 rows to `[NULL]` and 1 row to `[min_or_max]`).
    fn try_plan_min_max_from_index(
        input: &LogicalPlan,
        aggregates: &[(AggregateFunc, String)],
        catalog: SchemaView<'_>,
    ) -> Option<PhysicalPlan> {
        use crate::planner::logical::IndexHintKind;

        if aggregates.len() != 1 {
            return None;
        }
        let (agg, _) = &aggregates[0];
        let is_min = if agg.name.eq_ignore_ascii_case("MIN") {
            true
        } else if agg.name.eq_ignore_ascii_case("MAX") {
            false
        } else {
            return None;
        };
        if agg.args.len() != 1 {
            return None;
        }
        let ResolvedExpr::Column(rc) = &agg.args[0] else {
            return None;
        };
        if rc.is_outer_ref {
            return None;
        }

        let LogicalPlan::Scan {
            table,
            columns,
            filter,
            index_hints,
            include_storage_key: false,
            scan_lock: None,
        } = input
        else {
            return None;
        };

        if let Some(ref f) = filter {
            if matches!(f, ResolvedExpr::Literal(Literal::Boolean(false))) {
                return Some(PhysicalPlan::Empty {
                    columns: columns.clone(),
                    locked_table: None,
                });
            }
        }

        let table_def = catalog.get_table(table)?;
        let col_nullable = table_def.columns.get(rc.index).is_some_and(|c| c.nullable);

        // MIN/MAX ignore NULLs. For nullable indexed columns, add `col IS NOT NULL`
        // so the storage range skips all leading/trailing NULL keys in 1 seek.
        let effective_filter: Option<ResolvedExpr> = if col_nullable {
            let not_null = ResolvedExpr::IsNull {
                expr: Box::new(ResolvedExpr::Column(rc.clone())),
                negated: true,
            };
            match filter {
                Some(f) => Some(ResolvedExpr::BinaryOp {
                    left: Box::new(f.clone()),
                    op: BinaryOp::And,
                    right: Box::new(not_null),
                    result_type: DataType::Boolean,
                }),
                None => Some(not_null),
            }
        } else {
            filter.clone()
        };

        let mut use_or_force: Option<Vec<IndexId>> = None;
        let mut ignored: std::collections::HashSet<IndexId> = std::collections::HashSet::new();
        for hint in index_hints {
            if !hint.applies_to_join() && !hint.applies_to_order_by() {
                continue;
            }
            match hint.kind {
                IndexHintKind::Use | IndexHintKind::Force => {
                    use_or_force
                        .get_or_insert_with(Vec::new)
                        .extend(hint.indexes.iter().copied());
                }
                IndexHintKind::Ignore => {
                    ignored.extend(hint.indexes.iter().copied());
                }
            }
        }

        let required_cols = if columns.len() > 1 {
            Some(vec![rc.index])
        } else {
            None
        };
        let order_by = [(ResolvedExpr::Column(rc.clone()), is_min)];

        // Score: (residual_len, !is_index_only_or_pk, !covering, !is_primary, reverse, index_id)
        type Score = (usize, bool, bool, bool, bool, IndexId);
        let mut best: Option<(Score, KeySchema, AccessExtraction, bool, bool)> = None;

        for schema in Self::candidate_key_schemas(table, catalog) {
            if use_or_force
                .as_ref()
                .is_some_and(|allowed| !allowed.contains(&schema.index_id))
                || ignored.contains(&schema.index_id)
            {
                continue;
            }

            let ext = match effective_filter {
                Some(ref f) => {
                    let e = extract_access_path(f, &schema);
                    if e.narrowed {
                        e
                    } else {
                        AccessExtraction {
                            source: RangeSource::Static(RangeSet::full()),
                            residual: vec![f.clone()],
                            narrowed: false,
                        }
                    }
                }
                None => AccessExtraction {
                    source: RangeSource::Static(RangeSet::full()),
                    residual: Vec::new(),
                    narrowed: false,
                },
            };

            if ext.as_static().is_some_and(|rs| rs.is_empty()) {
                return Some(PhysicalPlan::Empty {
                    columns: columns.clone(),
                    locked_table: None,
                });
            }

            let (fixed_eq, unique_single) = Self::extract_fixed_eq_cols(&schema, &ext.source);
            let Some(reverse) = Self::index_satisfies_order(
                &schema,
                table_def,
                &order_by,
                &fixed_eq,
                unique_single,
            ) else {
                continue;
            };

            let covering = Self::is_index_covering(
                table,
                &schema,
                &ext.residual,
                required_cols.as_deref(),
                catalog,
            );
            // Only rewrite when zero residual (true 1-key seek) or when the
            // scan needs no extra clustered lookups (PRIMARY or covering).
            if !ext.residual.is_empty() && !schema.is_primary() && !covering {
                continue;
            }

            let score: Score = (
                ext.residual.len(),
                !(covering || schema.is_primary()),
                !covering,
                !schema.is_primary(),
                reverse,
                schema.index_id,
            );
            if best
                .as_ref()
                .is_none_or(|(best_score, _, _, _, _)| score < *best_score)
            {
                best = Some((score, schema, ext, covering, reverse));
            }
        }

        let (_, schema, ext, covering, reverse) = best?;
        let scan = Self::lower_access_path(
            table.clone(),
            columns.clone(),
            schema,
            ext,
            (covering, reverse),
            required_cols,
            None,
        );
        Some(PhysicalPlan::Limit {
            input: Box::new(scan),
            limit: Some(1),
            offset: None,
        })
    }

    /// Lower a narrowed [`AccessExtraction`] over `schema` into a physical scan
    /// operator (`Empty`, `PointGet`, `MultiGet`, `RangeScan`, or `MultiRange`).
    fn lower_access_path(
        table: TableName,
        columns: Vec<OutputColumn>,
        schema: KeySchema,
        ext: AccessExtraction,
        (covering, reverse): (bool, bool),
        required_cols: Option<Vec<usize>>,
        scan_lock: Option<crate::executor::context::ScanLock>,
    ) -> PhysicalPlan {
        let remaining_filter = Self::combine_and(ext.residual);
        let index = schema.index_id;
        let index_name = schema.index_name.clone();
        let plain_parts = schema.usable_prefix_len == schema.len()
            && schema.parts.iter().all(|p| {
                !p.descending
                    && !p.is_prefix_truncated()
                    && !matches!(p.data_type, DataType::Timestamp)
            })
            && (!schema.is_primary() || schema.unique);

        match ext.source {
            RangeSource::Static(range_set) => {
                if range_set.is_empty() {
                    return PhysicalPlan::Empty {
                        columns,
                        locked_table: scan_lock.map(|l| Box::new((table, l))),
                    };
                }
                if schema.unique && plain_parts {
                    if let Some(points) = range_set.all_full_points(&schema) {
                        let has_null = points.iter().flatten().any(Datum::is_null);
                        if !has_null {
                            if points.len() == 1 && schema.len() == 1 {
                                if let Some(kv) = datum_to_key_expr(&points[0][0]) {
                                    return PhysicalPlan::PointGet {
                                        table,
                                        columns,
                                        index,
                                        index_name,
                                        covering,
                                        key_col_index: schema.parts[0].col_index,
                                        key_value: kv,
                                        key_type: schema.parts[0].data_type.clone(),
                                        remaining_filter,
                                        required_cols,
                                        scan_lock,
                                    };
                                }
                            }
                            if !reverse {
                                let maybe_keys: Option<Vec<Vec<ResolvedExpr>>> = points
                                    .iter()
                                    .map(|tuple| tuple.iter().map(datum_to_key_expr).collect())
                                    .collect();
                                if let Some(keys) = maybe_keys {
                                    let key_col_indices =
                                        schema.parts.iter().map(|p| p.col_index).collect();
                                    let key_types =
                                        schema.parts.iter().map(|p| p.data_type.clone()).collect();
                                    return PhysicalPlan::MultiGet {
                                        table,
                                        columns,
                                        index,
                                        index_name,
                                        covering,
                                        key_col_indices,
                                        keys,
                                        key_types,
                                        remaining_filter,
                                        required_cols,
                                        scan_lock,
                                    };
                                }
                            }
                        }
                    }
                }

                // Single contiguous non-NULL range on an ascending 1-col non-prefixed key -> RangeScan.
                if range_set.spans.len() == 1 && schema.len() == 1 && plain_parts {
                    if let Some(ref tail) = range_set.spans[0].tail {
                        let has_null_or_sortkey_bound = matches!(
                            (&tail.low, &tail.high),
                            (
                                BoundVal::Included(Datum::Null)
                                    | BoundVal::Excluded(Datum::Null)
                                    | BoundVal::SortKeyIncluded(_)
                                    | BoundVal::SortKeyExcluded(_),
                                _
                            ) | (
                                _,
                                BoundVal::Included(Datum::Null)
                                    | BoundVal::Excluded(Datum::Null)
                                    | BoundVal::SortKeyIncluded(_)
                                    | BoundVal::SortKeyExcluded(_)
                            )
                        );
                        if !has_null_or_sortkey_bound {
                            let (start_key, inclusive_start) = match &tail.low {
                                BoundVal::Unbounded => (None, false),
                                BoundVal::Included(d) => (datum_to_key_expr(d), true),
                                BoundVal::Excluded(d) => (datum_to_key_expr(d), false),
                                BoundVal::SortKeyIncluded(_) | BoundVal::SortKeyExcluded(_) => {
                                    unreachable!()
                                }
                            };
                            let (end_key, inclusive_end) = match &tail.high {
                                BoundVal::Unbounded => (None, false),
                                BoundVal::Included(d) => (datum_to_key_expr(d), true),
                                BoundVal::Excluded(d) => (datum_to_key_expr(d), false),
                                BoundVal::SortKeyIncluded(_) | BoundVal::SortKeyExcluded(_) => {
                                    unreachable!()
                                }
                            };
                            if start_key.is_some() || end_key.is_some() {
                                return PhysicalPlan::RangeScan {
                                    table,
                                    columns,
                                    index,
                                    index_name,
                                    covering,
                                    reverse,
                                    key_col_index: schema.parts[0].col_index,
                                    key_type: schema.parts[0].data_type.clone(),
                                    start_key,
                                    end_key,
                                    inclusive_start,
                                    inclusive_end,
                                    remaining_filter,
                                    required_cols,
                                    scan_lock,
                                };
                            }
                        }
                    }
                }

                PhysicalPlan::MultiRange {
                    table,
                    columns,
                    index,
                    covering,
                    reverse,
                    range_source: RangeSource::Static(range_set),
                    key_schema: schema,
                    remaining_filter,
                    required_cols,
                    scan_lock,
                }
            }
            RangeSource::Dynamic(dyn_expr) => {
                if schema.unique && plain_parts {
                    if let Some(kv) = dyn_expr.as_single_point(&schema) {
                        return PhysicalPlan::PointGet {
                            table,
                            columns,
                            index,
                            index_name,
                            covering,
                            key_col_index: schema.parts[0].col_index,
                            key_value: kv,
                            key_type: schema.parts[0].data_type.clone(),
                            remaining_filter,
                            required_cols,
                            scan_lock,
                        };
                    }
                    if !reverse {
                        if let Some(keys) = dyn_expr.as_multi_points(&schema) {
                            let key_col_indices =
                                schema.parts.iter().map(|p| p.col_index).collect();
                            let key_types =
                                schema.parts.iter().map(|p| p.data_type.clone()).collect();
                            return PhysicalPlan::MultiGet {
                                table,
                                columns,
                                index,
                                index_name,
                                covering,
                                key_col_indices,
                                keys,
                                key_types,
                                remaining_filter,
                                required_cols,
                                scan_lock,
                            };
                        }
                    }
                }
                if plain_parts {
                    if let Some((start_key, inclusive_start, end_key, inclusive_end)) =
                        dyn_expr.as_single_range(&schema)
                    {
                        return PhysicalPlan::RangeScan {
                            table,
                            columns,
                            index,
                            index_name,
                            covering,
                            reverse,
                            key_col_index: schema.parts[0].col_index,
                            key_type: schema.parts[0].data_type.clone(),
                            start_key,
                            end_key,
                            inclusive_start,
                            inclusive_end,
                            remaining_filter,
                            required_cols,
                            scan_lock,
                        };
                    }
                }
                PhysicalPlan::MultiRange {
                    table,
                    columns,
                    index,
                    covering,
                    reverse,
                    range_source: RangeSource::Dynamic(dyn_expr),
                    key_schema: schema,
                    remaining_filter,
                    required_cols,
                    scan_lock,
                }
            }
        }
    }

    /// Select the best access path for `UPDATE` / `DELETE` across `PRIMARY` and
    /// all public visible secondary indexes (honouring index hints, `ORDER BY`,
    /// and `LIMIT`).
    fn extract_dml_access(
        table: &TableName,
        filter: Option<ResolvedExpr>,
        order_by: &[(ResolvedExpr, bool)],
        limit: Option<usize>,
        index_hints: &[crate::planner::logical::ResolvedIndexHint],
        catalog: SchemaView<'_>,
    ) -> DmlAccessPlan {
        // When ORDER BY is present, try an index-ordered scan (forward or
        // reverse) so the executor streams rows in ORDER BY order and stops
        // after `LIMIT` rows without sorting the table in memory.
        if !order_by.is_empty() {
            if let Some(ref f) = filter {
                if matches!(f, ResolvedExpr::Literal(Literal::Boolean(false))) {
                    return DmlAccessPlan::full_scan(Some(ResolvedExpr::Literal(
                        Literal::Boolean(false),
                    )));
                }
            }
            let req = OrderedAccessRequest {
                table,
                filter: filter.as_ref(),
                order_by,
                required_cols: None,
                index_hints,
                limit_hint: limit,
            };
            if let Some((schema, ext, _covering, reverse)) =
                Self::select_ordered_access(&req, catalog)
            {
                if ext.source.as_static().is_some_and(|rs| rs.is_empty()) {
                    return DmlAccessPlan::full_scan(Some(ResolvedExpr::Literal(
                        Literal::Boolean(false),
                    )));
                }
                return DmlAccessPlan {
                    key_value: None,
                    key_type: None,
                    multi_keys: Vec::new(),
                    multi_key_types: Vec::new(),
                    index_scan: Some(DmlIndexScan {
                        schema,
                        range_source: ext.source,
                        reverse,
                    }),
                    filter: Self::combine_and(ext.residual),
                    order_satisfied: true,
                };
            }
        }

        let allow_point_fast_path = order_by.is_empty() && limit.is_none();
        let Some(f) = filter else {
            return DmlAccessPlan::full_scan(None);
        };
        let Some((schema, ext, _covering)) =
            Self::select_best_access(table, &f, None, index_hints, catalog)
        else {
            return DmlAccessPlan::full_scan(Some(f));
        };

        let residual = Self::combine_and(ext.residual);
        if ext.source.as_static().is_some_and(|rs| rs.is_empty()) {
            return DmlAccessPlan::full_scan(Some(ResolvedExpr::Literal(Literal::Boolean(false))));
        }

        let dml_plain_parts = schema.unique
            && schema.usable_prefix_len == schema.len()
            && schema.parts.iter().all(|p| {
                !p.descending
                    && !p.is_prefix_truncated()
                    && !matches!(p.data_type, DataType::Timestamp)
            });
        if schema.is_primary() && allow_point_fast_path && dml_plain_parts {
            match &ext.source {
                RangeSource::Static(range_set) => {
                    if let Some(points) = range_set.all_full_points(&schema) {
                        if !points.iter().flatten().any(Datum::is_null) {
                            if points.len() == 1 && schema.len() == 1 {
                                if let Some(kv) = datum_to_key_expr(&points[0][0]) {
                                    return DmlAccessPlan {
                                        key_value: Some(kv),
                                        key_type: Some(schema.parts[0].data_type.clone()),
                                        multi_keys: Vec::new(),
                                        multi_key_types: Vec::new(),
                                        index_scan: None,
                                        filter: residual,
                                        order_satisfied: false,
                                    };
                                }
                            } else {
                                let maybe_keys: Option<Vec<Vec<ResolvedExpr>>> = points
                                    .iter()
                                    .map(|tuple| tuple.iter().map(datum_to_key_expr).collect())
                                    .collect();
                                if let Some(keys) = maybe_keys {
                                    let key_types =
                                        schema.parts.iter().map(|p| p.data_type.clone()).collect();
                                    return DmlAccessPlan {
                                        key_value: None,
                                        key_type: None,
                                        multi_keys: keys,
                                        multi_key_types: key_types,
                                        index_scan: None,
                                        filter: residual,
                                        order_satisfied: false,
                                    };
                                }
                            }
                        }
                    }
                }
                RangeSource::Dynamic(dyn_expr) => {
                    if let Some(kv) = dyn_expr.as_single_point(&schema) {
                        return DmlAccessPlan {
                            key_value: Some(kv),
                            key_type: Some(schema.parts[0].data_type.clone()),
                            multi_keys: Vec::new(),
                            multi_key_types: Vec::new(),
                            index_scan: None,
                            filter: residual,
                            order_satisfied: false,
                        };
                    }
                    if let Some(keys) = dyn_expr.as_multi_points(&schema) {
                        let key_types = schema.parts.iter().map(|p| p.data_type.clone()).collect();
                        return DmlAccessPlan {
                            key_value: None,
                            key_type: None,
                            multi_keys: keys,
                            multi_key_types: key_types,
                            index_scan: None,
                            filter: residual,
                            order_satisfied: false,
                        };
                    }
                }
            }
        }

        DmlAccessPlan {
            key_value: None,
            key_type: None,
            multi_keys: Vec::new(),
            multi_key_types: Vec::new(),
            index_scan: Some(DmlIndexScan {
                schema,
                range_source: ext.source,
                reverse: false,
            }),
            filter: residual,
            order_satisfied: false,
        }
    }

    /// Plan a single logical node, propagating the set of output column
    /// indices required by ancestor operators (`None` = all columns required)
    /// and any enclosing `LIMIT + OFFSET` row hint for order-by/top-K costing.
    fn plan_node(
        logical: LogicalPlan,
        catalog: SchemaView<'_>,
        needed: Option<std::collections::BTreeSet<usize>>,
        limit_hint: Option<usize>,
    ) -> PlannerResult<PhysicalPlan> {
        use crate::executor::exec_expr::collect_resolved_expr_columns;
        use std::collections::BTreeSet;

        match logical {
            LogicalPlan::Scan {
                table,
                columns,
                filter,
                index_hints,
                include_storage_key,
                scan_lock,
            } => {
                if include_storage_key {
                    if let Some(ref f) = filter {
                        if matches!(f, ResolvedExpr::Literal(Literal::Boolean(false))) {
                            return Ok(PhysicalPlan::Empty {
                                columns,
                                locked_table: scan_lock.map(|l| Box::new((table, l))),
                            });
                        }
                    }
                    return Ok(PhysicalPlan::TableScan {
                        table,
                        columns,
                        filter,
                        required_cols: None,
                        include_storage_key: true,
                        scan_lock,
                    });
                }

                let required_cols = needed.and_then(|set| {
                    let cols: Vec<usize> =
                        set.into_iter().filter(|&idx| idx < columns.len()).collect();
                    if cols.len() < columns.len() {
                        Some(cols)
                    } else {
                        None
                    }
                });

                if let Some(ref f) = filter {
                    // Proven contradiction (even without a PK) -> zero-I/O Empty plan.
                    if matches!(f, ResolvedExpr::Literal(Literal::Boolean(false))) {
                        return Ok(PhysicalPlan::Empty {
                            columns,
                            locked_table: scan_lock.map(|l| Box::new((table, l))),
                        });
                    }

                    if let Some((schema, ext, covering)) = Self::select_best_access(
                        &table,
                        f,
                        required_cols.as_deref(),
                        &index_hints,
                        catalog,
                    ) {
                        return Ok(Self::lower_access_path(
                            table,
                            columns,
                            schema,
                            ext,
                            (covering, false),
                            required_cols,
                            scan_lock,
                        ));
                    }
                }
                Ok(PhysicalPlan::TableScan {
                    table,
                    columns,
                    filter,
                    required_cols,
                    include_storage_key: false,
                    scan_lock,
                })
            }

            LogicalPlan::Filter { input, predicate } => {
                let child_needed = needed.map(|mut set| {
                    collect_resolved_expr_columns(&predicate, &mut set);
                    set
                });
                Ok(PhysicalPlan::Filter {
                    input: Box::new(Self::plan_node(*input, catalog, child_needed, None)?),
                    predicate,
                })
            }

            LogicalPlan::Project { input, expressions } => {
                let mut child_needed = BTreeSet::new();
                for (expr, _) in &expressions {
                    collect_resolved_expr_columns(expr, &mut child_needed);
                }
                Ok(PhysicalPlan::Project {
                    input: Box::new(Self::plan_node(
                        *input,
                        catalog,
                        Some(child_needed),
                        limit_hint,
                    )?),
                    expressions,
                })
            }

            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
            } => {
                if matches!(
                    join_type,
                    JoinType::Cross | JoinType::Inner | JoinType::Left
                ) {
                    if let LogicalPlan::JsonTable {
                        table: jt,
                        columns: right_columns,
                    } = *right
                    {
                        let left_width = left.output_columns().len();
                        let left_needed = needed.map(|set| {
                            let mut ln = BTreeSet::new();
                            for idx in set {
                                if idx < left_width {
                                    ln.insert(idx);
                                }
                            }
                            let mut expr_cols = BTreeSet::new();
                            collect_resolved_expr_columns(&jt.json_expr, &mut expr_cols);
                            if let Some(ref cond) = condition {
                                collect_resolved_expr_columns(cond, &mut expr_cols);
                            }
                            for idx in expr_cols {
                                if idx < left_width {
                                    ln.insert(idx);
                                }
                            }
                            ln
                        });
                        let left_plan =
                            Box::new(Self::plan_node(*left, catalog, left_needed, None)?);
                        return Ok(PhysicalPlan::JsonTableJoin {
                            left: left_plan,
                            table: jt,
                            right_columns,
                            join_type,
                            condition,
                        });
                    }
                }
                let left_width = left.output_columns().len();
                let (left_needed, right_needed) = match needed {
                    Some(set) => {
                        let mut ln = BTreeSet::new();
                        let mut rn = BTreeSet::new();
                        for idx in set {
                            if idx < left_width {
                                ln.insert(idx);
                            } else {
                                rn.insert(idx - left_width);
                            }
                        }
                        if let Some(ref cond) = condition {
                            let mut cond_cols = BTreeSet::new();
                            collect_resolved_expr_columns(cond, &mut cond_cols);
                            for idx in cond_cols {
                                if idx < left_width {
                                    ln.insert(idx);
                                } else {
                                    rn.insert(idx - left_width);
                                }
                            }
                        }
                        (Some(ln), Some(rn))
                    }
                    None => (None, None),
                };

                let left_plan = Box::new(Self::plan_node(*left, catalog, left_needed, None)?);
                let right_plan = Box::new(Self::plan_node(*right, catalog, right_needed, None)?);

                // Try to extract equi-join keys for hash join
                if join_type != JoinType::Cross {
                    if let Some(ref cond) = condition {
                        let (equi_keys, remaining) = extract_equi_keys(cond, left_width);
                        if !equi_keys.is_empty() {
                            let mut left_keys = Vec::with_capacity(equi_keys.len());
                            let mut right_keys = Vec::with_capacity(equi_keys.len());
                            let mut key_collations = Vec::with_capacity(equi_keys.len());
                            for (lk, rk, col) in equi_keys {
                                left_keys.push(lk);
                                right_keys.push(rk);
                                key_collations.push(col);
                            }
                            return Ok(PhysicalPlan::HashJoin {
                                left: left_plan,
                                right: right_plan,
                                join_type,
                                left_keys,
                                right_keys,
                                key_collations,
                                condition: remaining,
                            });
                        }
                    }
                }

                // Fallback to nested loop join
                Ok(PhysicalPlan::NestedLoopJoin {
                    left: left_plan,
                    right: right_plan,
                    join_type,
                    condition,
                })
            }

            LogicalPlan::Aggregate {
                input,
                group_by,
                aggregates,
                with_rollup,
            } => {
                if group_by.is_empty() && !with_rollup {
                    if let Some(min_max_input) =
                        Self::try_plan_min_max_from_index(&input, &aggregates, catalog)
                    {
                        return Ok(PhysicalPlan::HashAggregate {
                            input: Box::new(min_max_input),
                            group_by,
                            aggregates,
                            with_rollup: false,
                        });
                    }
                }
                let mut child_needed = BTreeSet::new();
                for g in &group_by {
                    collect_resolved_expr_columns(g, &mut child_needed);
                }
                for (agg, _) in &aggregates {
                    for arg in &agg.args {
                        collect_resolved_expr_columns(arg, &mut child_needed);
                    }
                    for (ob, _) in &agg.order_by {
                        collect_resolved_expr_columns(ob, &mut child_needed);
                    }
                }
                Ok(PhysicalPlan::HashAggregate {
                    input: Box::new(Self::plan_node(*input, catalog, Some(child_needed), None)?),
                    group_by,
                    aggregates,
                    with_rollup,
                })
            }

            LogicalPlan::Sort { input, order_by } => {
                // Attempt index-ordered scan elimination when sorting a single table scan.
                if let LogicalPlan::Scan {
                    table,
                    columns,
                    filter,
                    index_hints,
                    include_storage_key: false,
                    scan_lock,
                } = *input
                {
                    if let Some(ref f) = filter {
                        if matches!(f, ResolvedExpr::Literal(Literal::Boolean(false))) {
                            return Ok(PhysicalPlan::Empty {
                                columns,
                                locked_table: scan_lock.map(|l| Box::new((table, l))),
                            });
                        }
                    }
                    let scan_required_cols = needed.as_ref().and_then(|set| {
                        let cols: Vec<usize> = set
                            .iter()
                            .copied()
                            .filter(|&idx| idx < columns.len())
                            .collect();
                        if cols.len() < columns.len() {
                            Some(cols)
                        } else {
                            None
                        }
                    });
                    let req = OrderedAccessRequest {
                        table: &table,
                        filter: filter.as_ref(),
                        order_by: &order_by,
                        required_cols: scan_required_cols.as_deref(),
                        index_hints: &index_hints,
                        limit_hint,
                    };
                    if let Some((schema, ext, covering, reverse)) =
                        Self::select_ordered_access(&req, catalog)
                    {
                        return Ok(Self::lower_access_path(
                            table,
                            columns,
                            schema,
                            ext,
                            (covering, reverse),
                            scan_required_cols,
                            scan_lock,
                        ));
                    }
                    let child_needed = needed.map(|mut set| {
                        for (expr, _) in &order_by {
                            collect_resolved_expr_columns(expr, &mut set);
                        }
                        set
                    });
                    let child_plan = Self::plan_node(
                        LogicalPlan::Scan {
                            table,
                            columns,
                            filter,
                            index_hints,
                            include_storage_key: false,
                            scan_lock,
                        },
                        catalog,
                        child_needed,
                        None,
                    )?;
                    if matches!(
                        child_plan,
                        PhysicalPlan::Empty { .. } | PhysicalPlan::PointGet { .. }
                    ) {
                        return Ok(child_plan);
                    }
                    return Ok(PhysicalPlan::Sort {
                        input: Box::new(child_plan),
                        order_by,
                        limit: limit_hint,
                    });
                }

                let child_needed = needed.map(|mut set| {
                    for (expr, _) in &order_by {
                        collect_resolved_expr_columns(expr, &mut set);
                    }
                    set
                });
                let child_plan = Self::plan_node(*input, catalog, child_needed, None)?;
                if matches!(
                    child_plan,
                    PhysicalPlan::Empty { .. } | PhysicalPlan::PointGet { .. }
                ) {
                    return Ok(child_plan);
                }
                Ok(PhysicalPlan::Sort {
                    input: Box::new(child_plan),
                    order_by,
                    limit: limit_hint,
                })
            }

            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => {
                let child_limit = limit.map(|l| {
                    usize::try_from(l.saturating_add(offset.unwrap_or(0))).unwrap_or(usize::MAX)
                });
                Ok(PhysicalPlan::Limit {
                    input: Box::new(Self::plan_node(*input, catalog, needed, child_limit)?),
                    limit,
                    offset,
                })
            }

            LogicalPlan::Distinct { input } => Ok(PhysicalPlan::HashDistinct {
                input: Box::new(Self::plan_node(*input, catalog, None, None)?),
            }),

            LogicalPlan::Window {
                input,
                window_funcs,
            } => {
                let input_width = input.output_columns().len();
                let child_needed = needed.map(|set| {
                    let mut cn: BTreeSet<usize> =
                        set.into_iter().filter(|&i| i < input_width).collect();
                    for wf in &window_funcs {
                        for a in &wf.args {
                            collect_resolved_expr_columns(a, &mut cn);
                        }
                        for p in &wf.partition_by {
                            collect_resolved_expr_columns(p, &mut cn);
                        }
                        for (o, _) in &wf.order_by {
                            collect_resolved_expr_columns(o, &mut cn);
                        }
                    }
                    cn
                });
                Ok(PhysicalPlan::Window {
                    input: Box::new(Self::plan_node(*input, catalog, child_needed, None)?),
                    window_funcs,
                })
            }
            LogicalPlan::Union {
                left,
                right,
                op,
                all,
            } => {
                let branch_needed = if op == crate::planner::logical::SetOpKind::Union && all {
                    needed
                } else {
                    None
                };
                Ok(PhysicalPlan::Union {
                    left: Box::new(Self::plan_node(
                        *left,
                        catalog,
                        branch_needed.clone(),
                        None,
                    )?),
                    right: Box::new(Self::plan_node(*right, catalog, branch_needed, None)?),
                    op,
                    all,
                })
            }

            LogicalPlan::RecursiveCte {
                name,
                seed,
                recursive,
                all,
                columns,
            } => Ok(PhysicalPlan::RecursiveCte {
                name,
                seed: Box::new(Self::plan_node(*seed, catalog, None, None)?),
                recursive: Box::new(Self::plan_node(*recursive, catalog, None, None)?),
                all,
                columns,
            }),

            LogicalPlan::CteWorkTable { name, columns } => {
                Ok(PhysicalPlan::CteWorkTable { name, columns })
            }

            LogicalPlan::SingleRow => Ok(PhysicalPlan::SingleRow),

            LogicalPlan::JsonTable { table, columns } => {
                Ok(PhysicalPlan::JsonTable { table, columns })
            }

            // DML passthrough
            LogicalPlan::Insert {
                table,
                columns,
                values,
                ignore,
                replace,
                on_duplicate,
                view_checks,
            } => {
                let (auto_increment_indices, pk_column_indices) =
                    Self::lookup_insert_metadata(&table, &columns, catalog);
                Ok(PhysicalPlan::Insert {
                    table,
                    columns,
                    values,
                    auto_increment_indices,
                    pk_column_indices,
                    ignore,
                    replace,
                    on_duplicate,
                    view_checks,
                })
            }

            LogicalPlan::InsertSelect {
                table,
                columns,
                source,
                column_map,
                ignore,
                replace,
                on_duplicate,
                view_checks,
            } => {
                let source_plan = Self::plan_node(*source, catalog, None, None)?;
                let (auto_increment_indices, pk_column_indices) =
                    Self::lookup_insert_metadata(&table, &columns, catalog);
                Ok(PhysicalPlan::InsertSelect {
                    table,
                    columns,
                    source: Box::new(source_plan),
                    auto_increment_indices,
                    pk_column_indices,
                    column_map,
                    ignore,
                    replace,
                    on_duplicate,
                    view_checks,
                })
            }

            LogicalPlan::Update {
                table,
                assignments,
                filter,
                order_by,
                limit,
                index_hints,
                ignore,
                view_checks,
            } => {
                let access = Self::extract_dml_access(
                    &table,
                    filter,
                    &order_by,
                    limit,
                    &index_hints,
                    catalog,
                );
                let final_order_by = if access.order_satisfied {
                    Vec::new()
                } else {
                    order_by
                };
                // Look up PK column indices so the executor can detect PK changes
                let pk_column_indices = if let Some(table_def) = catalog.get_table(&table) {
                    if let Some(pk_cols) = table_def.primary_key() {
                        pk_cols
                            .iter()
                            .filter_map(|pk_name| {
                                table_def
                                    .columns
                                    .iter()
                                    .position(|c| c.name.eq_ignore_ascii_case(pk_name))
                            })
                            .collect()
                    } else {
                        vec![]
                    }
                } else {
                    vec![]
                };
                Ok(PhysicalPlan::Update {
                    table,
                    assignments,
                    filter: access.filter,
                    key_value: access.key_value,
                    key_type: access.key_type,
                    multi_keys: access.multi_keys,
                    multi_key_types: access.multi_key_types,
                    index_scan: access.index_scan,
                    order_by: final_order_by,
                    limit,
                    pk_column_indices,
                    ignore,
                    view_checks,
                })
            }

            LogicalPlan::Delete {
                table,
                filter,
                order_by,
                limit,
                index_hints,
                ignore,
            } => {
                let access = Self::extract_dml_access(
                    &table,
                    filter,
                    &order_by,
                    limit,
                    &index_hints,
                    catalog,
                );
                let final_order_by = if access.order_satisfied {
                    Vec::new()
                } else {
                    order_by
                };
                Ok(PhysicalPlan::Delete {
                    table,
                    filter: access.filter,
                    key_value: access.key_value,
                    key_type: access.key_type,
                    multi_keys: access.multi_keys,
                    multi_key_types: access.multi_key_types,
                    index_scan: access.index_scan,
                    order_by: final_order_by,
                    limit,
                    ignore,
                })
            }

            LogicalPlan::MultiDelete {
                source,
                targets,
                non_target_tables,
                ignore,
            } => {
                let source_phys = Self::plan_node(*source, catalog, None, None)?;
                let phys_targets = targets
                    .into_iter()
                    .map(|t| PhysicalMultiDeleteTarget {
                        table: t.table,
                        alias: t.alias,
                        key_col_index: t.key_col_index,
                    })
                    .collect();
                Ok(PhysicalPlan::MultiDelete {
                    source: Box::new(source_phys),
                    targets: phys_targets,
                    non_target_tables,
                    ignore,
                })
            }

            LogicalPlan::MultiUpdate {
                source,
                targets,
                assign_order,
                non_target_tables,
                ignore,
            } => {
                let source_phys = Self::plan_node(*source, catalog, None, None)?;
                let phys_targets = targets
                    .into_iter()
                    .map(|t| {
                        let pk_column_indices = if let Some(table_def) = catalog.get_table(&t.table)
                        {
                            if let Some(pk_cols) = table_def.primary_key() {
                                pk_cols
                                    .iter()
                                    .filter_map(|pk_name| {
                                        table_def
                                            .columns
                                            .iter()
                                            .position(|c| c.name.eq_ignore_ascii_case(pk_name))
                                    })
                                    .collect()
                            } else {
                                vec![]
                            }
                        } else {
                            vec![]
                        };
                        let assignments = t
                            .assignments
                            .into_iter()
                            .map(|a| (a.column, a.value))
                            .collect();
                        PhysicalMultiUpdateTarget {
                            table: t.table,
                            alias: t.alias,
                            col_offset: t.col_offset,
                            key_col_index: t.key_col_index,
                            pk_column_indices,
                            assignments,
                            view_checks: t.view_checks,
                        }
                    })
                    .collect();
                Ok(PhysicalPlan::MultiUpdate {
                    source: Box::new(source_phys),
                    targets: phys_targets,
                    assign_order,
                    non_target_tables,
                    ignore,
                })
            }

            // DDL passthrough
            LogicalPlan::CreateTable {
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
            } => Ok(PhysicalPlan::CreateTable {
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
            } => {
                let source_plan = Self::plan_node(*source, catalog, None, None)?;
                Ok(PhysicalPlan::CreateTableAs {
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

            LogicalPlan::AlterTable {
                table,
                ops,
                algorithm,
                lock,
            } => Ok(PhysicalPlan::AlterTable {
                table,
                ops,
                algorithm,
                lock,
            }),
            LogicalPlan::RenameTable { pairs } => Ok(PhysicalPlan::RenameTable { pairs }),

            LogicalPlan::DerivedTable { input, .. } => {
                let inner = Self::plan_node(*input, catalog, needed, None)?;
                Ok(PhysicalPlan::Materialize {
                    input: Box::new(inner),
                })
            }

            LogicalPlan::CreateView {
                name,
                query_sql,
                or_replace,
            } => Ok(PhysicalPlan::CreateView {
                name,
                query_sql,
                or_replace,
            }),

            LogicalPlan::DropView { name, if_exists } => {
                Ok(PhysicalPlan::DropView { name, if_exists })
            }

            LogicalPlan::DropTable {
                name,
                if_exists,
                temporary,
            } => Ok(PhysicalPlan::DropTable {
                name,
                if_exists,
                temporary,
            }),

            LogicalPlan::DropMultipleTables {
                names,
                if_exists,
                temporary,
            } => Ok(PhysicalPlan::DropMultipleTables {
                names,
                if_exists,
                temporary,
            }),

            LogicalPlan::TruncateTable { table } => Ok(PhysicalPlan::TruncateTable { table }),

            LogicalPlan::CreateIndex {
                table,
                spec,
                algorithm,
                lock,
            } => Ok(PhysicalPlan::CreateIndex {
                table,
                spec,
                algorithm,
                lock,
            }),

            LogicalPlan::DropIndex {
                name,
                table,
                algorithm,
                lock,
            } => Ok(PhysicalPlan::DropIndex {
                name,
                table,
                algorithm,
                lock,
            }),

            // Database DDL passthrough
            LogicalPlan::CreateDatabase {
                name,
                if_not_exists,
                collation,
            } => Ok(PhysicalPlan::CreateDatabase {
                name,
                if_not_exists,
                collation,
            }),

            LogicalPlan::AlterDatabase { name, collation } => {
                Ok(PhysicalPlan::AlterDatabase { name, collation })
            }

            LogicalPlan::DropDatabase { name, if_exists } => {
                Ok(PhysicalPlan::DropDatabase { name, if_exists })
            }

            // Auth operations - passthrough
            LogicalPlan::CreateUser {
                username,
                host,
                password,
                if_not_exists,
            } => Ok(PhysicalPlan::CreateUser {
                username,
                host,
                password,
                if_not_exists,
            }),
            LogicalPlan::DropUser {
                username,
                host,
                if_exists,
            } => Ok(PhysicalPlan::DropUser {
                username,
                host,
                if_exists,
            }),
            LogicalPlan::AlterUser {
                username,
                host,
                password,
            } => Ok(PhysicalPlan::AlterUser {
                username,
                host,
                password,
            }),
            LogicalPlan::SetPassword {
                username,
                host,
                password,
            } => Ok(PhysicalPlan::SetPassword {
                username,
                host,
                password,
            }),
            LogicalPlan::Grant {
                privileges,
                object,
                grantee,
                grantee_host,
                with_grant_option,
            } => Ok(PhysicalPlan::Grant {
                privileges,
                object,
                grantee,
                grantee_host,
                with_grant_option,
            }),
            LogicalPlan::Revoke {
                privileges,
                object,
                grantee,
                grantee_host,
            } => Ok(PhysicalPlan::Revoke {
                privileges,
                object,
                grantee,
                grantee_host,
            }),
            LogicalPlan::ShowGrants { for_user } => Ok(PhysicalPlan::ShowGrants { for_user }),
            LogicalPlan::ShowIndex { table } => Ok(PhysicalPlan::ShowIndex { table }),
            LogicalPlan::ShowCreateTable { table, is_view } => {
                Ok(PhysicalPlan::ShowCreateTable { table, is_view })
            }

            LogicalPlan::AnalyzeTable { tables } => Ok(PhysicalPlan::AnalyzeTable { tables }),
            LogicalPlan::CheckTable { tables } => Ok(PhysicalPlan::CheckTable { tables }),

            LogicalPlan::Explain { inner, format } => {
                let inner_plan = Self::plan_node(*inner, catalog, None, None)?;
                Ok(PhysicalPlan::Explain {
                    inner: Box::new(inner_plan),
                    format,
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::logical::LogicalPlanBuilder;
    use crate::planner::optimizer::Optimizer;
    use crate::planner::test_utils::test_catalog;
    use crate::sql::{Parser, Resolver, TypeChecker};

    /// Helper: parse SQL through the full pipeline (optimizer included)
    fn plan_sql(catalog: &Catalog, sql: &str) -> PhysicalPlan {
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();
        let logical = LogicalPlanBuilder::build(resolved).unwrap();
        let optimized = Optimizer::new().optimize(logical);
        PhysicalPlanner::plan(optimized, catalog).unwrap()
    }

    #[test]
    fn test_physical_plan_select() {
        let catalog = test_catalog();
        let physical = plan_sql(&catalog, "SELECT id, name FROM users WHERE age > 18");

        // Should produce: Project -> TableScan(filter: ...)
        match physical {
            PhysicalPlan::Project { input, .. } => {
                assert!(
                    matches!(
                        *input,
                        PhysicalPlan::TableScan {
                            filter: Some(_),
                            ..
                        }
                    ),
                    "Expected TableScan with pushed-down filter"
                );
            }
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_physical_plan_range_scan_between() {
        let catalog = test_catalog();
        let physical = plan_sql(
            &catalog,
            "SELECT id, name FROM users WHERE id BETWEEN 10 AND 20",
        );

        // Should produce: Project -> RangeScan (BETWEEN on PK)
        match physical {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    ref table,
                    inclusive_start,
                    inclusive_end,
                    ref remaining_filter,
                    ..
                } => {
                    assert_eq!(table.table, "users");
                    assert!(inclusive_start);
                    assert!(inclusive_end);
                    assert!(remaining_filter.is_none());
                }
                _ => panic!("Expected RangeScan, got {:?}", *input),
            },
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_physical_plan_range_scan_comparison() {
        let catalog = test_catalog();
        let physical = plan_sql(&catalog, "SELECT id FROM users WHERE id >= 5 AND id < 15");

        // Integer PK: `id >= 5 AND id < 15` canonicalizes to `[5, 14]`.
        match physical {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    start_key,
                    end_key,
                    inclusive_start,
                    inclusive_end,
                    ..
                } => {
                    assert!(matches!(
                        start_key,
                        Some(ResolvedExpr::Literal(Literal::Integer(5)))
                    ));
                    assert!(matches!(
                        end_key,
                        Some(ResolvedExpr::Literal(Literal::Integer(14)))
                    ));
                    assert!(inclusive_start);
                    assert!(inclusive_end);
                }
                _ => panic!("Expected RangeScan, got {:?}", *input),
            },
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_physical_plan_no_range_scan_non_pk() {
        let catalog = test_catalog();
        let physical = plan_sql(&catalog, "SELECT id FROM users WHERE age BETWEEN 18 AND 65");

        // age is NOT the PK, so should NOT use RangeScan
        match physical {
            PhysicalPlan::Project { input, .. } => {
                assert!(
                    !matches!(*input, PhysicalPlan::RangeScan { .. }),
                    "Should NOT use RangeScan for non-PK column"
                );
            }
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_physical_plan_insert() {
        let catalog = test_catalog();
        let sql = "INSERT INTO users (id, name) VALUES (1, 'Alice')";
        let stmt = Parser::parse_one(sql).unwrap();
        let resolver = Resolver::new(&catalog);
        let resolved = resolver.resolve(stmt).unwrap();
        TypeChecker::check(&resolved).unwrap();

        let logical = LogicalPlanBuilder::build(resolved).unwrap();
        let physical = PhysicalPlanner::plan(logical, &catalog).unwrap();

        assert!(matches!(physical, PhysicalPlan::Insert { .. }));
    }

    #[test]
    fn test_extract_range_scan_repeated_bounds_tighten() {
        let catalog = test_catalog();
        // Both orders: id > 100 AND id > 10, and id > 10 AND id > 100
        // Discrete integer canonicalization turns `> 100` into `>= 101`.
        for sql in [
            "SELECT id FROM users WHERE id > 100 AND id > 10",
            "SELECT id FROM users WHERE id > 10 AND id > 100",
        ] {
            let physical = plan_sql(&catalog, sql);
            match physical {
                PhysicalPlan::Project { input, .. } => match *input {
                    PhysicalPlan::RangeScan {
                        start_key,
                        inclusive_start,
                        ..
                    } => {
                        assert!(
                            matches!(
                                start_key,
                                Some(ResolvedExpr::Literal(Literal::Integer(101)))
                            ),
                            "tighter lower bound > 100 (>= 101) must win for `{sql}`, got {start_key:?}"
                        );
                        assert!(inclusive_start);
                    }
                    other => panic!("Expected RangeScan for `{sql}`, got {other:?}"),
                },
                other => panic!("Expected Project for `{sql}`, got {other:?}"),
            }
        }

        // id >= 10 AND id > 10 -> strict > 10 (>= 11) wins
        let physical = plan_sql(&catalog, "SELECT id FROM users WHERE id >= 10 AND id > 10");
        match physical {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    start_key,
                    inclusive_start,
                    ..
                } => {
                    assert!(matches!(
                        start_key,
                        Some(ResolvedExpr::Literal(Literal::Integer(11)))
                    ));
                    assert!(inclusive_start, "strict `> 10` canonicalizes to `>= 11`");
                }
                other => panic!("Expected RangeScan, got {other:?}"),
            },
            other => panic!("Expected Project, got {other:?}"),
        }

        // id < 10 AND id < 20 -> tighter < 10 (<= 9) wins
        let physical = plan_sql(&catalog, "SELECT id FROM users WHERE id < 10 AND id < 20");
        match physical {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    end_key,
                    inclusive_end,
                    ..
                } => {
                    assert!(
                        matches!(end_key, Some(ResolvedExpr::Literal(Literal::Integer(9)))),
                        "tighter upper bound < 10 (<= 9) must win, got {end_key:?}"
                    );
                    assert!(inclusive_end);
                }
                other => panic!("Expected RangeScan, got {other:?}"),
            },
            other => panic!("Expected Project, got {other:?}"),
        }
    }

    #[test]
    fn test_extract_range_scan_flattened_and_and_between() {
        let catalog = test_catalog();
        for sql in [
            "SELECT id FROM users WHERE id >= 10 AND id <= 20 AND age > 5",
            "SELECT id FROM users WHERE id BETWEEN 10 AND 20 AND age > 5",
        ] {
            let physical = plan_sql(&catalog, sql);
            match physical {
                PhysicalPlan::Project { input, .. } => match *input {
                    PhysicalPlan::RangeScan {
                        start_key,
                        end_key,
                        inclusive_start,
                        inclusive_end,
                        remaining_filter,
                        ..
                    } => {
                        assert!(matches!(
                            start_key,
                            Some(ResolvedExpr::Literal(Literal::Integer(10)))
                        ));
                        assert!(matches!(
                            end_key,
                            Some(ResolvedExpr::Literal(Literal::Integer(20)))
                        ));
                        assert!(inclusive_start);
                        assert!(inclusive_end);
                        assert!(
                            remaining_filter.is_some(),
                            "age > 5 must remain in remaining_filter for `{sql}`"
                        );
                    }
                    other => panic!("Expected RangeScan for `{sql}`, got {other:?}"),
                },
                other => panic!("Expected Project for `{sql}`, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_extract_range_scan_rejects_non_constant_and_outer_ref() {
        let catalog = test_catalog();
        for sql in [
            "SELECT id FROM users WHERE id > age",
            "SELECT id FROM users WHERE id BETWEEN age AND 100",
            "SELECT id FROM users WHERE id > RAND()",
            "SELECT id FROM users WHERE id > (@x := @x + 1)",
        ] {
            let physical = plan_sql(&catalog, sql);
            match physical {
                PhysicalPlan::Project { input, .. } => {
                    assert!(
                        matches!(*input, PhysicalPlan::TableScan { .. }),
                        "Non-constant RHS in `{sql}` must stay TableScan, got {input:?}"
                    );
                }
                other => panic!("Expected Project for `{sql}`, got {other:?}"),
            }
        }

        // Outer-ref column with index == pk_col_index must NOT match PointGet or RangeScan
        let outer_col = ResolvedExpr::Column(ResolvedColumn {
            table: "outer_t".into(),
            name: "id".into(),
            index: 0,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: true,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let eq_filter = ResolvedExpr::BinaryOp {
            left: Box::new(outer_col.clone()),
            op: BinaryOp::Eq,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::Boolean,
        };
        let gt_filter = ResolvedExpr::BinaryOp {
            left: Box::new(outer_col),
            op: BinaryOp::Gt,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::Boolean,
        };
        let pk_schema =
            PhysicalPlanner::pk_key_schema(&TableName::bare("users"), SchemaView::new(&catalog))
                .unwrap();
        assert!(!extract_access_path(&eq_filter, &pk_schema).narrowed);
        assert!(!extract_access_path(&gt_filter, &pk_schema).narrowed);
    }

    #[test]
    fn test_extract_range_scan_preserves_repeated_placeholder_bound() {
        let catalog = test_catalog();
        let pk_col = ResolvedExpr::Column(ResolvedColumn {
            table: "users".into(),
            name: "id".into(),
            index: 0,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let filter = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(pk_col.clone()),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::Placeholder(0))),
                result_type: DataType::Boolean,
            }),
            op: BinaryOp::And,
            right: Box::new(ResolvedExpr::BinaryOp {
                left: Box::new(pk_col),
                op: BinaryOp::Gt,
                right: Box::new(ResolvedExpr::Literal(Literal::Placeholder(1))),
                result_type: DataType::Boolean,
            }),
            result_type: DataType::Boolean,
        };
        let logical = LogicalPlan::Scan {
            table: TableName::bare("users"),
            columns: vec![],
            filter: Some(filter),
            index_hints: Vec::new(),
            include_storage_key: false,
            scan_lock: None,
        };
        let plan = PhysicalPlanner::plan(logical, &catalog).unwrap();
        match plan {
            PhysicalPlan::MultiRange {
                range_source: RangeSource::Dynamic(_),
                remaining_filter,
                ..
            } => {
                // Both placeholder bounds are evaluated and intersected dynamically in MultiRange::open().
                assert!(remaining_filter.is_none());
            }
            other => {
                panic!("Expected dynamic MultiRange for repeated placeholder bounds, got {other:?}")
            }
        }
    }

    #[test]
    fn test_required_cols_propagated_to_scans_and_point_get() {
        let catalog = test_catalog();

        // SELECT id FROM users WHERE age > 18 -> TableScan requires only [0] (id)
        let plan = plan_sql(&catalog, "SELECT id FROM users WHERE age > 18");
        match plan {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::TableScan { required_cols, .. } => {
                    assert_eq!(required_cols, Some(vec![0]));
                }
                other => panic!("Expected TableScan, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }

        // SELECT COUNT(*) FROM users WHERE age > 18 -> TableScan requires [] (zero output cols)
        let plan = plan_sql(&catalog, "SELECT COUNT(*) FROM users WHERE age > 18");
        fn find_scan_req(p: &PhysicalPlan) -> Option<Option<Vec<usize>>> {
            match p {
                PhysicalPlan::TableScan { required_cols, .. } => Some(required_cols.clone()),
                PhysicalPlan::Project { input, .. }
                | PhysicalPlan::HashAggregate { input, .. }
                | PhysicalPlan::Filter { input, .. } => find_scan_req(input),
                _ => None,
            }
        }
        assert_eq!(find_scan_req(&plan), Some(Some(vec![])));

        // SELECT name FROM users WHERE id = 1 -> PointGet requires only [1] (name)
        let plan = plan_sql(&catalog, "SELECT name FROM users WHERE id = 1");
        match plan {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::PointGet {
                    required_cols,
                    remaining_filter,
                    ..
                } => {
                    assert_eq!(required_cols, Some(vec![1]));
                    assert!(remaining_filter.is_none());
                }
                other => panic!("Expected PointGet, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }
    }

    #[test]
    fn test_key_span_plans_multiget_multirange_empty_and_proof_residual() {
        let catalog = test_catalog();

        // 1. Sparse IN and equivalent OR both plan to MultiGet with zero residual
        for sql in [
            "SELECT name FROM users WHERE id IN (1, 10, 100)",
            "SELECT name FROM users WHERE id = 1 OR id = 10 OR id = 100",
        ] {
            match plan_sql(&catalog, sql) {
                PhysicalPlan::Project { input, .. } => match *input {
                    PhysicalPlan::MultiGet {
                        keys,
                        remaining_filter,
                        required_cols,
                        ..
                    } => {
                        assert_eq!(keys.len(), 3, "SQL: {sql}");
                        assert!(
                            remaining_filter.is_none(),
                            "proven PK IN drops residual: {sql}"
                        );
                        assert_eq!(required_cols, Some(vec![1]));
                    }
                    other => panic!("Expected MultiGet for {sql}, got {:?}", other),
                },
                other => panic!("Expected Project for {sql}, got {:?}", other),
            }
        }

        // 2. Dense integer IN (1, 2, 3, 4, 5) coalesces to single RangeScan [1, 5]
        match plan_sql(
            &catalog,
            "SELECT name FROM users WHERE id IN (1, 2, 3, 4, 5)",
        ) {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::RangeScan {
                    remaining_filter, ..
                } => {
                    assert!(remaining_filter.is_none());
                }
                other => panic!("Expected coalesced RangeScan, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }

        // 3. Overlapping + disjoint ranges -> MultiRange with 2 merged spans, zero residual
        match plan_sql(
            &catalog,
            "SELECT name FROM users WHERE (id >= 1 AND id <= 5) OR (id >= 3 AND id <= 8) OR (id >= 20 AND id <= 30)",
        ) {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::MultiRange {
                    range_source,
                    remaining_filter,
                    ..
                } => {
                    assert_eq!(range_source.as_static().unwrap().spans.len(), 2);
                    assert!(remaining_filter.is_none());
                }
                other => panic!("Expected MultiRange, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }

        // 4. PointGet + non-key filter retains ONLY non-key residual
        match plan_sql(&catalog, "SELECT name FROM users WHERE id = 5 AND age > 18") {
            PhysicalPlan::Project { input, .. } => match *input {
                PhysicalPlan::PointGet {
                    remaining_filter, ..
                } => {
                    assert!(remaining_filter.is_some());
                }
                other => panic!("Expected PointGet with residual, got {:?}", other),
            },
            other => panic!("Expected Project, got {:?}", other),
        }

        // 5. Contradiction -> Empty (zero I/O)
        match plan_sql(&catalog, "SELECT name FROM users WHERE id = 5 AND id = 6") {
            PhysicalPlan::Project { input, .. } => {
                assert!(matches!(*input, PhysicalPlan::Empty { .. }));
            }
            other => panic!("Expected Project(Empty), got {:?}", other),
        }

        // 6. UPDATE / DELETE with sparse PK IN -> MultiGet DML fast path
        match plan_sql(
            &catalog,
            "UPDATE users SET age = 99 WHERE id IN (1, 10, 100)",
        ) {
            PhysicalPlan::Update {
                multi_keys, filter, ..
            } => {
                assert_eq!(multi_keys.len(), 3);
                assert!(filter.is_none());
            }
            other => panic!("Expected Update with multi_keys, got {:?}", other),
        }
        match plan_sql(&catalog, "DELETE FROM users WHERE id IN (1, 10, 100)") {
            PhysicalPlan::Delete {
                multi_keys, filter, ..
            } => {
                assert_eq!(multi_keys.len(), 3);
                assert!(filter.is_none());
            }
            other => panic!("Expected Delete with multi_keys, got {:?}", other),
        }
    }
}
