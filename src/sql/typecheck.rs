//! Type checking for resolved SQL statements
//!
//! The type checker verifies:
//! - Type compatibility in expressions
//! - Assignment types match column types in INSERT/UPDATE
//! - Aggregate function usage is valid

use std::collections::HashSet;

use crate::catalog::DataType;
use crate::planner::logical::builder::LogicalPlanBuilder;
use crate::planner::logical::{
    BinaryOp, Literal, ResolvedAssignment, ResolvedColumn, ResolvedExpr, ResolvedSelect,
    ResolvedSelectItem, ResolvedStatement,
};
use crate::sql::error::{SqlError, SqlResult};
use crate::sql::sql_mode::SqlMode;

/// Type checker
pub struct TypeChecker;

impl TypeChecker {
    /// Check a resolved statement under the default MySQL 8.0 `sql_mode`.
    pub fn check(stmt: &ResolvedStatement) -> SqlResult<()> {
        Self::check_with_mode(stmt, SqlMode::DEFAULT)
    }

    /// Check a resolved statement under an explicit session `sql_mode`.
    pub fn check_with_mode(stmt: &ResolvedStatement, sql_mode: SqlMode) -> SqlResult<()> {
        match stmt {
            ResolvedStatement::CreateTable { .. } => Ok(()),
            ResolvedStatement::AlterTable { .. }
            | ResolvedStatement::RenameTable { .. }
            | ResolvedStatement::ShowIndex { .. }
            | ResolvedStatement::ShowCreateTable { .. }
            | ResolvedStatement::CheckTable { .. } => Ok(()),
            ResolvedStatement::DropTable { .. } => Ok(()),
            ResolvedStatement::TruncateTable { .. } => Ok(()),
            ResolvedStatement::CreateIndex { .. } => Ok(()),
            ResolvedStatement::DropIndex { .. } => Ok(()),
            ResolvedStatement::Insert {
                columns, values, ..
            } => Self::check_insert(columns, values, sql_mode),
            ResolvedStatement::InsertSelect { source, .. } => {
                Self::check_with_mode(source, sql_mode)
            }
            ResolvedStatement::Update {
                assignments,
                filter,
                ..
            } => Self::check_update(assignments, filter, sql_mode),
            ResolvedStatement::Delete { filter, .. } => Self::check_delete(filter, sql_mode),
            ResolvedStatement::MultiDelete { source, .. } => Self::check_select(source, sql_mode),
            ResolvedStatement::MultiUpdate {
                source, targets, ..
            } => {
                Self::check_select(source, sql_mode)?;
                for target in targets {
                    Self::check_update(&target.assignments, &None, sql_mode)?;
                }
                Ok(())
            }
            ResolvedStatement::Select(select) => Self::check_select(select, sql_mode),
            ResolvedStatement::CreateTableAs { source, .. } => {
                Self::check_with_mode(source, sql_mode)
            }
            ResolvedStatement::CreateView { .. } | ResolvedStatement::DropView { .. } => Ok(()),

            // Database DDL doesn't need type checking
            ResolvedStatement::CreateDatabase { .. }
            | ResolvedStatement::AlterDatabase { .. }
            | ResolvedStatement::DropDatabase { .. } => Ok(()),

            // Auth statements don't need type checking
            ResolvedStatement::CreateUser { .. }
            | ResolvedStatement::AlterUser { .. }
            | ResolvedStatement::DropUser { .. }
            | ResolvedStatement::SetPassword { .. }
            | ResolvedStatement::Grant { .. }
            | ResolvedStatement::Revoke { .. }
            | ResolvedStatement::ShowGrants { .. } => Ok(()),

            // ANALYZE TABLE doesn't need type checking
            ResolvedStatement::AnalyzeTable { .. } => Ok(()),

            // Multi-table DROP doesn't need type checking
            ResolvedStatement::DropMultipleTables { .. } => Ok(()),

            // UNION - type check both sides
            ResolvedStatement::Union(u) => Self::check_union(u, sql_mode),

            // EXPLAIN - type check the inner statement
            ResolvedStatement::Explain { inner, .. } => Self::check_with_mode(inner, sql_mode),
        }
    }

    /// Check INSERT statement
    fn check_insert(
        columns: &[ResolvedColumn],
        values: &[Vec<ResolvedExpr>],
        sql_mode: SqlMode,
    ) -> SqlResult<()> {
        // NOT NULL enforcement happens in Resolver (when no BEFORE INSERT trigger
        // or IGNORE is present) and at runtime in RowMutator::enforce_not_null
        // after BEFORE INSERT triggers have had a chance to populate NEW columns.
        for row in values {
            for (col, expr) in columns.iter().zip(row.iter()) {
                Self::check_type_compatible(&col.data_type, &expr.data_type(), expr)?;
                Self::check_expr_subqueries(expr, sql_mode)?;
            }
        }
        Ok(())
    }

    /// Check UPDATE statement
    fn check_update(
        assignments: &[ResolvedAssignment],
        filter: &Option<ResolvedExpr>,
        sql_mode: SqlMode,
    ) -> SqlResult<()> {
        for assign in assignments {
            Self::check_type_compatible(
                &assign.column.data_type,
                &assign.value.data_type(),
                &assign.value,
            )?;
            Self::check_expr_subqueries(&assign.value, sql_mode)?;

            // MySQL: UPDATE SET col=NULL on NOT NULL column silently sets to default.
            // Don't reject at typecheck time — let the executor handle coercion.
        }

        // Check filter is boolean
        if let Some(filter) = filter {
            Self::check_is_boolean(filter)?;
            Self::check_expr_subqueries_inner(filter, sql_mode, true)?;
        }

        Ok(())
    }

    /// Check DELETE statement
    fn check_delete(filter: &Option<ResolvedExpr>, sql_mode: SqlMode) -> SqlResult<()> {
        if let Some(filter) = filter {
            Self::check_is_boolean(filter)?;
            Self::check_expr_subqueries_inner(filter, sql_mode, true)?;
        }
        Ok(())
    }

    /// Enforce MySQL 8.0 error 1525 (`ER_WRONG_VALUE`, or 1292
    /// `ER_TRUNCATED_WRONG_VALUE` in DML `UPDATE`/`DELETE` predicates) when
    /// comparing a `DATE`/`DATETIME`/`TIMESTAMP` column against an invalid
    /// temporal string literal.
    fn check_temporal_literal_cmp(
        col_side: &ResolvedExpr,
        lit_side: &ResolvedExpr,
        sql_mode: SqlMode,
        in_dml: bool,
    ) -> SqlResult<()> {
        let ResolvedExpr::Column(col) = col_side else {
            return Ok(());
        };
        if col.data_type != DataType::Timestamp {
            return Ok(());
        }
        let ResolvedExpr::Literal(Literal::String(s)) = lit_side else {
            return Ok(());
        };
        let trimmed = s.trim();
        let cmp_mode = if sql_mode.is_strict()
            && sql_mode.contains(SqlMode::NO_ZERO_DATE)
            && !sql_mode.contains(SqlMode::ALLOW_INVALID_DATES)
        {
            sql_mode
        } else {
            sql_mode.without_zero_date_flags()
        };
        if !crate::executor::coerce::is_plausible_temporal_string(trimmed, cmp_mode) {
            let (code, state, msg) = if in_dml {
                let kind_word = match col.type_meta.temporal_kind {
                    crate::catalog::TemporalKind::Date => "date",
                    _ => "datetime",
                };
                (
                    1292,
                    "22007",
                    format!(
                        "Incorrect {kind_word} value: '{s}' for column '{}' at row 1",
                        col.name
                    ),
                )
            } else {
                let kind_name = match col.type_meta.temporal_kind {
                    crate::catalog::TemporalKind::Date => "DATE",
                    _ => "DATETIME",
                };
                (1525, "HY000", format!("Incorrect {kind_name} value: '{s}'"))
            };
            return Err(SqlError::mysql(code, state, msg));
        }
        Ok(())
    }

    /// Recursively check any subqueries nested inside an expression.
    fn check_expr_subqueries(expr: &ResolvedExpr, sql_mode: SqlMode) -> SqlResult<()> {
        Self::check_expr_subqueries_inner(expr, sql_mode, false)
    }

    fn check_expr_subqueries_inner(
        expr: &ResolvedExpr,
        sql_mode: SqlMode,
        in_dml: bool,
    ) -> SqlResult<()> {
        match expr {
            ResolvedExpr::ScalarSubquery { query, .. }
            | ResolvedExpr::ExistsSubquery { query, .. } => Self::check_query(query, sql_mode),
            ResolvedExpr::InSubquery {
                expr: inner, query, ..
            }
            | ResolvedExpr::QuantifiedSubquery {
                expr: inner, query, ..
            } => {
                Self::check_expr_subqueries(inner, sql_mode)?;
                Self::check_query(query, sql_mode)
            }
            ResolvedExpr::BinaryOp {
                op, left, right, ..
            } => {
                if matches!(
                    op,
                    crate::planner::logical::BinaryOp::Eq
                        | crate::planner::logical::BinaryOp::NotEq
                        | crate::planner::logical::BinaryOp::Lt
                        | crate::planner::logical::BinaryOp::LtEq
                        | crate::planner::logical::BinaryOp::Gt
                        | crate::planner::logical::BinaryOp::GtEq
                ) {
                    Self::check_temporal_literal_cmp(left, right, sql_mode, in_dml)?;
                    Self::check_temporal_literal_cmp(right, left, sql_mode, in_dml)?;
                }
                Self::check_expr_subqueries_inner(left, sql_mode, in_dml)?;
                Self::check_expr_subqueries_inner(right, sql_mode, in_dml)
            }
            ResolvedExpr::UnaryOp { expr: inner, .. }
            | ResolvedExpr::Cast { expr: inner, .. }
            | ResolvedExpr::IsNull { expr: inner, .. }
            | ResolvedExpr::BooleanTest { expr: inner, .. }
            | ResolvedExpr::Collate { expr: inner, .. } => {
                Self::check_expr_subqueries_inner(inner, sql_mode, in_dml)
            }
            ResolvedExpr::Function { args, order_by, .. } => {
                for a in args {
                    Self::check_expr_subqueries(a, sql_mode)?;
                }
                for (ob, _) in order_by {
                    Self::check_expr_subqueries(ob, sql_mode)?;
                }
                Ok(())
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    Self::check_expr_subqueries(op, sql_mode)?;
                }
                for c in conditions {
                    Self::check_expr_subqueries(c, sql_mode)?;
                }
                for r in results {
                    Self::check_expr_subqueries(r, sql_mode)?;
                }
                if let Some(el) = else_result {
                    Self::check_expr_subqueries(el, sql_mode)?;
                }
                Ok(())
            }
            ResolvedExpr::InList {
                expr: inner, list, ..
            } => {
                Self::check_expr_subqueries(inner, sql_mode)?;
                for item in list {
                    Self::check_expr_subqueries(item, sql_mode)?;
                }
                Ok(())
            }
            ResolvedExpr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                if in_dml {
                    Self::check_temporal_literal_cmp(inner, low, sql_mode, true)?;
                    Self::check_temporal_literal_cmp(inner, high, sql_mode, true)?;
                }
                Self::check_expr_subqueries_inner(inner, sql_mode, in_dml)?;
                Self::check_expr_subqueries_inner(low, sql_mode, in_dml)?;
                Self::check_expr_subqueries_inner(high, sql_mode, in_dml)
            }
            ResolvedExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for a in args {
                    Self::check_expr_subqueries(a, sql_mode)?;
                }
                for p in partition_by {
                    Self::check_expr_subqueries(p, sql_mode)?;
                }
                for (o, _) in order_by {
                    Self::check_expr_subqueries(o, sql_mode)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Check a ResolvedQuery (SELECT or UNION)
    fn check_query(
        query: &crate::planner::logical::ResolvedQuery,
        sql_mode: SqlMode,
    ) -> SqlResult<()> {
        match query {
            crate::planner::logical::ResolvedQuery::Select(select) => {
                Self::check_select(select, sql_mode)
            }
            crate::planner::logical::ResolvedQuery::Union(u) => Self::check_union(u, sql_mode),
            crate::planner::logical::ResolvedQuery::RecursiveCte(r) => {
                Self::check_query(&r.seed, sql_mode)?;
                Self::check_query(&r.recursive, sql_mode)
            }
            crate::planner::logical::ResolvedQuery::CteWorkTable { .. } => Ok(()),
        }
    }

    /// Check a ResolvedUnion
    fn check_union(
        union: &crate::planner::logical::ResolvedUnion,
        sql_mode: SqlMode,
    ) -> SqlResult<()> {
        Self::check_query(&union.left, sql_mode)?;
        Self::check_query(&union.right, sql_mode)?;
        for item in &union.order_by {
            Self::check_expr_subqueries(&item.expr, sql_mode)?;
        }
        Ok(())
    }

    /// Check SELECT statement
    fn check_select(select: &ResolvedSelect, sql_mode: SqlMode) -> SqlResult<()> {
        // Recursively check derived tables / views in FROM and JOINs
        for tbl in &select.from {
            if let Some(inner) = &tbl.inner_query {
                Self::check_query(inner, sql_mode)?;
            }
        }
        for join in &select.joins {
            if let Some(inner) = &join.table.inner_query {
                Self::check_query(inner, sql_mode)?;
            }
            if let Some(cond) = &join.condition {
                Self::check_expr_subqueries(cond, sql_mode)?;
            }
        }

        // Check filter is boolean & check its subqueries (and forbid direct aggregates -> 1111)
        if let Some(filter) = &select.filter {
            if Self::expr_has_aggregate(filter) {
                return Err(SqlError::mysql(
                    1111,
                    "HY000",
                    "Invalid use of group function",
                ));
            }
            Self::check_is_boolean(filter)?;
            Self::check_expr_subqueries(filter, sql_mode)?;
        }

        // Forbid aggregate functions directly inside GROUP BY (MySQL 1111)
        // and window functions inside GROUP BY (MySQL 1056).
        for g in &select.group_by {
            if Self::expr_has_aggregate(g) {
                return Err(SqlError::mysql(
                    1111,
                    "HY000",
                    "Invalid use of group function",
                ));
            }
            if Self::expr_has_window(g) {
                return Err(SqlError::mysql(
                    1056,
                    "42000",
                    "Can't group on window function",
                ));
            }
        }

        // Check HAVING is boolean & check its subqueries
        if let Some(having) = &select.having {
            Self::check_is_boolean(having)?;
            Self::check_expr_subqueries(having, sql_mode)?;
        }

        for item in &select.columns {
            if let ResolvedSelectItem::Expr { expr, .. } = item {
                Self::check_expr_subqueries(expr, sql_mode)?;
            }
        }
        for ob in &select.order_by {
            Self::check_expr_subqueries(&ob.expr, sql_mode)?;
        }

        // ONLY_FULL_GROUP_BY enforcement (MySQL 8.0 errors 1140 and 1055)
        if sql_mode.contains(SqlMode::ONLY_FULL_GROUP_BY) {
            Self::check_only_full_group_by(select)?;
        }

        Ok(())
    }

    /// Collect global column indices constrained to a constant via top-level
    /// `AND` conjuncts `col = <literal>` in `WHERE`.
    fn collect_where_constant_cols(expr: &ResolvedExpr, out: &mut HashSet<usize>) {
        if let ResolvedExpr::BinaryOp {
            op, left, right, ..
        } = expr
        {
            match op {
                BinaryOp::And => {
                    Self::collect_where_constant_cols(left, out);
                    Self::collect_where_constant_cols(right, out);
                }
                BinaryOp::Eq => {
                    if let (ResolvedExpr::Column(c), ResolvedExpr::Literal(_))
                    | (ResolvedExpr::Literal(_), ResolvedExpr::Column(c)) =
                        (left.as_ref(), right.as_ref())
                    {
                        if !c.is_outer_ref {
                            out.insert(c.index);
                        }
                    }
                }
                _ => {}
            }
        }
    }

    /// Compute the set of column indices functionally determined by `GROUP BY`
    /// (direct `GROUP BY` columns, top-level `WHERE col = literal` constants,
    /// and all columns of any table whose PRIMARY KEY or UNIQUE NOT NULL key
    /// is covered by already-determined columns).
    fn compute_determined_columns(select: &ResolvedSelect) -> HashSet<usize> {
        let mut determined = HashSet::new();
        for gb in &select.group_by {
            if let ResolvedExpr::Column(c) = gb {
                if !c.is_outer_ref {
                    determined.insert(c.index);
                }
            }
        }
        if let Some(filter) = &select.filter {
            Self::collect_where_constant_cols(filter, &mut determined);
        }

        // Fixed-point propagation across PRIMARY KEY / UNIQUE NOT NULL keys
        loop {
            let before = determined.len();
            let mut offset = 0usize;
            for tbl in select
                .from
                .iter()
                .chain(select.joins.iter().map(|j| &j.table))
            {
                let width = tbl.columns.len();
                for key_cols in &tbl.unique_not_null_keys {
                    if !key_cols.is_empty()
                        && key_cols
                            .iter()
                            .all(|&local| determined.contains(&(offset + local)))
                    {
                        for local in 0..width {
                            determined.insert(offset + local);
                        }
                    }
                }
                offset += width;
            }
            if determined.len() == before {
                break;
            }
        }
        determined
    }

    fn expr_has_window(expr: &ResolvedExpr) -> bool {
        match expr {
            ResolvedExpr::WindowFunction { .. } => true,
            ResolvedExpr::BinaryOp { left, right, .. } => {
                Self::expr_has_window(left) || Self::expr_has_window(right)
            }
            ResolvedExpr::UnaryOp { expr, .. }
            | ResolvedExpr::Cast { expr, .. }
            | ResolvedExpr::IsNull { expr, .. }
            | ResolvedExpr::BooleanTest { expr, .. }
            | ResolvedExpr::Collate { expr, .. } => Self::expr_has_window(expr),
            ResolvedExpr::Function { args, .. } => args.iter().any(Self::expr_has_window),
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                operand.as_deref().is_some_and(Self::expr_has_window)
                    || conditions.iter().any(Self::expr_has_window)
                    || results.iter().any(Self::expr_has_window)
                    || else_result.as_deref().is_some_and(Self::expr_has_window)
            }
            ResolvedExpr::Between {
                expr, low, high, ..
            } => {
                Self::expr_has_window(expr)
                    || Self::expr_has_window(low)
                    || Self::expr_has_window(high)
            }
            ResolvedExpr::InList { expr, list, .. } => {
                Self::expr_has_window(expr) || list.iter().any(Self::expr_has_window)
            }
            _ => false,
        }
    }

    fn format_col_for_ofgb(select: &ResolvedSelect, col: &ResolvedColumn) -> String {
        if col.table.is_empty() {
            return col.name.clone();
        }
        if !col.is_outer_ref {
            let mut offset = 0usize;
            for tbl in select
                .from
                .iter()
                .chain(select.joins.iter().map(|j| &j.table))
            {
                let width = tbl.columns.len();
                if col.index >= offset && col.index < offset + width {
                    if let Some(ref tn) = tbl.table {
                        if !tn.database.is_empty() {
                            return format!("{}.{}.{}", tn.database, col.table, col.name);
                        }
                    }
                    break;
                }
                offset += width;
            }
        }
        format!("{}.{}", col.table, col.name)
    }

    fn check_only_full_group_by(select: &ResolvedSelect) -> SqlResult<()> {
        let has_aggregate = select.columns.iter().any(Self::item_has_aggregate)
            || select.having.as_ref().is_some_and(Self::expr_has_aggregate)
            || select
                .order_by
                .iter()
                .any(|o| Self::expr_has_aggregate(&o.expr));

        if select.group_by.is_empty() {
            if !has_aggregate {
                return Ok(());
            }
            let determined = Self::compute_determined_columns(select);
            let mut pos = 0usize;
            for item in &select.columns {
                match item {
                    ResolvedSelectItem::Expr { expr, .. } => {
                        pos += 1;
                        if let Some(col) = Self::first_ungrouped_column(expr, &[], &determined) {
                            return Err(SqlError::mysql(
                                1140,
                                "42000",
                                format!(
                                    "In aggregated query without GROUP BY, expression #{} of SELECT list \
                                     contains nonaggregated column '{}'; this is incompatible with \
                                     sql_mode=only_full_group_by",
                                    pos,
                                    Self::format_col_for_ofgb(select, col)
                                ),
                            ));
                        }
                    }
                    ResolvedSelectItem::Columns(cols) => {
                        for col in cols {
                            pos += 1;
                            if !col.is_outer_ref && !determined.contains(&col.index) {
                                return Err(SqlError::mysql(
                                    1140,
                                    "42000",
                                    format!(
                                        "In aggregated query without GROUP BY, expression #{} of SELECT list \
                                         contains nonaggregated column '{}'; this is incompatible with \
                                         sql_mode=only_full_group_by",
                                        pos,
                                        Self::format_col_for_ofgb(select, col)
                                    ),
                                ));
                            }
                        }
                    }
                }
            }
            if let Some(having) = &select.having {
                if let Some(col) = Self::first_ungrouped_column(having, &[], &determined) {
                    return Err(SqlError::mysql(
                        1140,
                        "42000",
                        format!(
                            "In aggregated query without GROUP BY, HAVING clause contains \
                             nonaggregated column '{}'; this is incompatible with \
                             sql_mode=only_full_group_by",
                            Self::format_col_for_ofgb(select, col)
                        ),
                    ));
                }
            }
            for (idx, ob) in select.order_by.iter().enumerate() {
                if let Some(col) = Self::first_ungrouped_column(&ob.expr, &[], &determined) {
                    return Err(SqlError::mysql(
                        1140,
                        "42000",
                        format!(
                            "In aggregated query without GROUP BY, expression #{} of ORDER BY clause \
                             contains nonaggregated column '{}'; this is incompatible with \
                             sql_mode=only_full_group_by",
                            idx + 1,
                            Self::format_col_for_ofgb(select, col)
                        ),
                    ));
                }
            }
            return Ok(());
        }

        // GROUP BY is present
        let determined = Self::compute_determined_columns(select);
        let mut pos = 0usize;
        for item in &select.columns {
            match item {
                ResolvedSelectItem::Expr { expr, .. } => {
                    pos += 1;
                    if let Some(col) =
                        Self::first_ungrouped_column(expr, &select.group_by, &determined)
                    {
                        return Err(SqlError::mysql(
                            1055,
                            "42000",
                            format!(
                                "Expression #{} of SELECT list is not in GROUP BY clause and contains \
                                 nonaggregated column '{}' which is not functionally dependent on \
                                 columns in GROUP BY clause; this is incompatible with \
                                 sql_mode=only_full_group_by",
                                pos,
                                Self::format_col_for_ofgb(select, col)
                            ),
                        ));
                    }
                }
                ResolvedSelectItem::Columns(cols) => {
                    for col in cols {
                        pos += 1;
                        if !col.is_outer_ref && !determined.contains(&col.index) {
                            return Err(SqlError::mysql(
                                1055,
                                "42000",
                                format!(
                                    "Expression #{} of SELECT list is not in GROUP BY clause and contains \
                                     nonaggregated column '{}' which is not functionally dependent on \
                                     columns in GROUP BY clause; this is incompatible with \
                                     sql_mode=only_full_group_by",
                                    pos,
                                    Self::format_col_for_ofgb(select, col)
                                ),
                            ));
                        }
                    }
                }
            }
        }
        if let Some(having) = &select.having {
            if let Some(col) = Self::first_ungrouped_column(having, &select.group_by, &determined) {
                return Err(SqlError::mysql(
                    1055,
                    "42000",
                    format!(
                        "HAVING clause is not in GROUP BY clause and contains nonaggregated \
                         column '{}' which is not functionally dependent on columns in GROUP BY \
                         clause; this is incompatible with sql_mode=only_full_group_by",
                        Self::format_col_for_ofgb(select, col)
                    ),
                ));
            }
        }
        for (idx, ob) in select.order_by.iter().enumerate() {
            if let Some(col) = Self::first_ungrouped_column(&ob.expr, &select.group_by, &determined)
            {
                return Err(SqlError::mysql(
                    1055,
                    "42000",
                    format!(
                        "Expression #{} of ORDER BY clause is not in GROUP BY clause and contains \
                         nonaggregated column '{}' which is not functionally dependent on \
                         columns in GROUP BY clause; this is incompatible with \
                         sql_mode=only_full_group_by",
                        idx + 1,
                        Self::format_col_for_ofgb(select, col)
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Check if expression is definitely NULL or will evaluate to NULL at runtime
    /// (e.g. `1/NULL`, `NULL + 5`, `COALESCE(NULL)`)
    fn is_definitely_null(expr: &ResolvedExpr) -> bool {
        use crate::planner::logical::BinaryOp;
        match expr {
            ResolvedExpr::Literal(Literal::Null) => true,
            ResolvedExpr::BinaryOp {
                op, left, right, ..
            } => {
                // AND/OR use SQL three-valued logic where NULL doesn't always propagate:
                //   NULL OR TRUE = TRUE,  NULL AND FALSE = FALSE
                // Only arithmetic, comparison, bitwise, and string ops guarantee
                // NULL propagation when either operand is NULL.
                match op {
                    BinaryOp::And | BinaryOp::Or => false,
                    _ => Self::is_definitely_null(left) || Self::is_definitely_null(right),
                }
            }
            ResolvedExpr::UnaryOp { expr: inner, .. } => Self::is_definitely_null(inner),
            _ => false,
        }
    }

    /// Check if expression evaluates to boolean
    /// MySQL treats non-zero numeric values as true, so accept numeric types too
    fn check_is_boolean(expr: &ResolvedExpr) -> SqlResult<()> {
        let dt = expr.data_type();
        // MySQL allows comparison results, strings, and JSON in boolean contexts
        if dt == DataType::Boolean || dt.is_numeric() || dt.is_string() || dt == DataType::Json {
            Ok(())
        } else {
            Err(SqlError::TypeMismatch {
                expected: DataType::Boolean,
                found: dt,
            })
        }
    }

    /// Check if expression is a placeholder (compatible with any type)
    fn is_placeholder(expr: &ResolvedExpr) -> bool {
        matches!(expr, ResolvedExpr::Literal(Literal::Placeholder(_)))
    }

    /// Check if two types are compatible
    fn check_type_compatible(
        target: &DataType,
        source: &DataType,
        expr: &ResolvedExpr,
    ) -> SqlResult<()> {
        // A literal NULL is compatible with any type — the NOT NULL constraint
        // handles rejection at runtime. Expressions that merely *contain* a NULL
        // (e.g. COALESCE('x', NULL)) still need type checking on their result type.
        if Self::is_definitely_null(expr) {
            return Ok(());
        }

        // Placeholders are compatible with any type (resolved at execution time)
        if Self::is_placeholder(expr) {
            return Ok(());
        }

        if types_compatible(target, source) {
            Ok(())
        } else {
            Err(SqlError::TypeMismatch {
                expected: target.clone(),
                found: source.clone(),
            })
        }
    }

    /// True if `name` is an SQL aggregate function (excluding `ANY_VALUE`,
    /// which suppresses `ONLY_FULL_GROUP_BY` without making a query aggregated
    /// on its own).
    fn is_true_aggregate(name: &str) -> bool {
        matches!(
            name.to_ascii_uppercase().as_str(),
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
                | "GROUP_CONCAT"
                | "JSON_ARRAYAGG"
                | "JSON_OBJECTAGG"
                | "GROUPING"
        )
    }

    /// Check if a SELECT item contains a true aggregate function
    fn item_has_aggregate(item: &ResolvedSelectItem) -> bool {
        match item {
            ResolvedSelectItem::Expr { expr, .. } => Self::expr_has_aggregate(expr),
            ResolvedSelectItem::Columns(_) => false,
        }
    }

    /// Check if expression contains a true aggregate function
    fn expr_has_aggregate(expr: &ResolvedExpr) -> bool {
        match expr {
            ResolvedExpr::Function { name, args, .. } => {
                Self::is_true_aggregate(name) || args.iter().any(Self::expr_has_aggregate)
            }
            ResolvedExpr::BinaryOp { left, right, .. } => {
                Self::expr_has_aggregate(left) || Self::expr_has_aggregate(right)
            }
            ResolvedExpr::UnaryOp { expr, .. }
            | ResolvedExpr::Cast { expr, .. }
            | ResolvedExpr::IsNull { expr, .. }
            | ResolvedExpr::BooleanTest { expr, .. }
            | ResolvedExpr::Collate { expr, .. } => Self::expr_has_aggregate(expr),
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                operand
                    .as_ref()
                    .is_some_and(|e| Self::expr_has_aggregate(e))
                    || conditions.iter().any(Self::expr_has_aggregate)
                    || results.iter().any(Self::expr_has_aggregate)
                    || else_result
                        .as_ref()
                        .is_some_and(|e| Self::expr_has_aggregate(e))
            }
            ResolvedExpr::InList { expr, list, .. } => {
                Self::expr_has_aggregate(expr) || list.iter().any(Self::expr_has_aggregate)
            }
            ResolvedExpr::Between {
                expr, low, high, ..
            } => {
                Self::expr_has_aggregate(expr)
                    || Self::expr_has_aggregate(low)
                    || Self::expr_has_aggregate(high)
            }
            ResolvedExpr::InSubquery { expr, .. }
            | ResolvedExpr::QuantifiedSubquery { expr, .. } => Self::expr_has_aggregate(expr),
            ResolvedExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                args.iter().any(Self::expr_has_aggregate)
                    || partition_by.iter().any(Self::expr_has_aggregate)
                    || order_by.iter().any(|(o, _)| Self::expr_has_aggregate(o))
            }
            _ => false,
        }
    }

    /// Return the first column in `expr` that is neither aggregated, wrapped in
    /// `ANY_VALUE(...)`, structurally equal to a `GROUP BY` expression, nor in
    /// `determined`.
    fn first_ungrouped_column<'a>(
        expr: &'a ResolvedExpr,
        group_by: &[ResolvedExpr],
        determined: &HashSet<usize>,
    ) -> Option<&'a ResolvedColumn> {
        if !group_by.is_empty() && LogicalPlanBuilder::find_in_group_by(expr, group_by).is_some() {
            return None;
        }
        match expr {
            ResolvedExpr::Column(col) => {
                if col.is_outer_ref || determined.contains(&col.index) {
                    None
                } else {
                    Some(col)
                }
            }
            ResolvedExpr::Function { name, args, .. } => {
                if Self::is_true_aggregate(name) || name.eq_ignore_ascii_case("ANY_VALUE") {
                    None
                } else {
                    args.iter()
                        .find_map(|a| Self::first_ungrouped_column(a, group_by, determined))
                }
            }
            ResolvedExpr::BinaryOp { left, right, .. } => {
                Self::first_ungrouped_column(left, group_by, determined)
                    .or_else(|| Self::first_ungrouped_column(right, group_by, determined))
            }
            ResolvedExpr::UnaryOp { expr: inner, .. }
            | ResolvedExpr::Cast { expr: inner, .. }
            | ResolvedExpr::IsNull { expr: inner, .. }
            | ResolvedExpr::BooleanTest { expr: inner, .. }
            | ResolvedExpr::Collate { expr: inner, .. } => {
                Self::first_ungrouped_column(inner, group_by, determined)
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => operand
                .as_deref()
                .and_then(|e| Self::first_ungrouped_column(e, group_by, determined))
                .or_else(|| {
                    conditions
                        .iter()
                        .find_map(|c| Self::first_ungrouped_column(c, group_by, determined))
                })
                .or_else(|| {
                    results
                        .iter()
                        .find_map(|r| Self::first_ungrouped_column(r, group_by, determined))
                })
                .or_else(|| {
                    else_result
                        .as_deref()
                        .and_then(|e| Self::first_ungrouped_column(e, group_by, determined))
                }),
            ResolvedExpr::InList {
                expr: inner, list, ..
            } => Self::first_ungrouped_column(inner, group_by, determined).or_else(|| {
                list.iter()
                    .find_map(|e| Self::first_ungrouped_column(e, group_by, determined))
            }),
            ResolvedExpr::Between {
                expr: inner,
                low,
                high,
                ..
            } => Self::first_ungrouped_column(inner, group_by, determined)
                .or_else(|| Self::first_ungrouped_column(low, group_by, determined))
                .or_else(|| Self::first_ungrouped_column(high, group_by, determined)),
            ResolvedExpr::InSubquery { expr: inner, .. }
            | ResolvedExpr::QuantifiedSubquery { expr: inner, .. } => {
                Self::first_ungrouped_column(inner, group_by, determined)
            }
            ResolvedExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => args
                .iter()
                .find_map(|a| Self::first_ungrouped_column(a, group_by, determined))
                .or_else(|| {
                    partition_by
                        .iter()
                        .find_map(|p| Self::first_ungrouped_column(p, group_by, determined))
                })
                .or_else(|| {
                    order_by
                        .iter()
                        .find_map(|(o, _)| Self::first_ungrouped_column(o, group_by, determined))
                }),
            ResolvedExpr::UserVariable { .. }
            | ResolvedExpr::SystemVariable { .. }
            | ResolvedExpr::Literal(_)
            | ResolvedExpr::ScalarSubquery { .. }
            | ResolvedExpr::ExistsSubquery { .. } => None,
        }
    }
}

/// Check if types are compatible for assignment/comparison
fn types_compatible(target: &DataType, source: &DataType) -> bool {
    // Note: NULL literals default to Int type in the parser.
    // The match below handles numeric type compatibility, which covers this case.

    match (target, source) {
        // Same types are always compatible
        (a, b) if a == b => true,

        // All numeric types are compatible with each other
        (a, b) if a.is_numeric() && b.is_numeric() => true,

        // All string types are compatible with each other
        (DataType::Varchar(_), DataType::Text)
        | (DataType::Text, DataType::Varchar(_))
        | (DataType::Varchar(_), DataType::Varchar(_)) => true,

        // String literals can be assigned to timestamps
        (DataType::Timestamp, DataType::Text) | (DataType::Timestamp, DataType::Varchar(_)) => true,

        // Integer literals can be booleans (0/1), and booleans/comparisons can
        // be stored into any numeric or string column (MySQL stores 0/1).
        (DataType::Boolean, b) if b.is_numeric() => true,
        (a, DataType::Boolean) if a.is_numeric() || a.is_string() => true,
        // Numeric literals/expressions (e.g. YYYYMMDD or CURRENT_TIMESTAMP) into timestamps
        (DataType::Timestamp, b) if b.is_numeric() => true,
        // Temporal values (NOW(), CURDATE(), DATE/DATETIME columns) into numeric/string/blob columns
        (a, DataType::Timestamp)
            if a.is_numeric() || a.is_string() || matches!(a, DataType::Blob) =>
        {
            true
        }

        // Bit is numeric-compatible and accepts Blob (hex literals)
        (DataType::Bit(_), b) if b.is_numeric() => true,
        (a, DataType::Bit(_)) if a.is_numeric() => true,
        (DataType::Bit(_), DataType::Blob) | (DataType::Blob, DataType::Bit(_)) => true,

        // Blob (hex literals like 0x01) can be inserted into string columns
        (DataType::Varchar(_), DataType::Blob) | (DataType::Text, DataType::Blob) => true,
        (DataType::Blob, DataType::Varchar(_)) | (DataType::Blob, DataType::Text) => true,

        // MySQL implicitly converts strings/blobs to numbers and vice versa
        (a, DataType::Text) | (a, DataType::Varchar(_)) | (a, DataType::Blob) if a.is_numeric() => {
            true
        }
        (DataType::Text, b) | (DataType::Varchar(_), b) | (DataType::Blob, b) if b.is_numeric() => {
            true
        }

        // Geometry is compatible with Blob (WKB binary storage)
        (DataType::Geometry, DataType::Blob) | (DataType::Blob, DataType::Geometry) => true,
        (DataType::Geometry, DataType::Geometry) => true,

        // JSON columns validate any incoming value at runtime via `coerce_json`
        // (returning MySQL 3140 for non-JSON / invalid JSON text and 3144 for binary).
        (DataType::Json, _)
        | (DataType::Text, DataType::Json)
        | (DataType::Varchar(_), DataType::Json) => true,

        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, ColumnDef, TableDef};
    use crate::sql::parser::Parser;
    use crate::sql::resolver::Resolver;

    fn test_catalog() -> Catalog {
        let mut catalog = Catalog::new();

        let users = TableDef::new("users")
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("name", DataType::Varchar(100)))
            .column(ColumnDef::new("age", DataType::Int));

        catalog.create_table(users).unwrap();
        catalog
    }

    fn resolve_and_check(catalog: &Catalog, sql: &str) -> SqlResult<()> {
        let stmt = Parser::parse_one(sql)?;
        let resolver = Resolver::new(catalog);
        let resolved = resolver.resolve(stmt)?;
        TypeChecker::check(&resolved)
    }

    #[test]
    fn test_typecheck_comparison() {
        let catalog = test_catalog();

        // Valid: compare int to int
        assert!(resolve_and_check(&catalog, "SELECT * FROM users WHERE id = 1").is_ok());

        // Valid: compare string to string
        assert!(resolve_and_check(&catalog, "SELECT * FROM users WHERE name = 'Alice'").is_ok());
    }

    #[test]
    fn test_typecheck_insert() {
        let catalog = test_catalog();

        // Valid: correct types
        assert!(resolve_and_check(
            &catalog,
            "INSERT INTO users (id, name, age) VALUES (1, 'Alice', 25)"
        )
        .is_ok());

        // Invalid: NULL for NOT NULL column would be caught if we track nullability properly
        // For now, literals aren't marked as null in our implementation
    }

    #[test]
    fn test_typecheck_update() {
        let catalog = test_catalog();

        // Valid: correct types
        assert!(resolve_and_check(&catalog, "UPDATE users SET name = 'Bob' WHERE id = 1").is_ok());

        // Valid: update int column with int
        assert!(resolve_and_check(&catalog, "UPDATE users SET age = 30 WHERE id = 1").is_ok());
    }

    #[test]
    fn test_typecheck_aggregate_without_group_by() {
        let catalog = test_catalog();

        // Valid: only aggregates
        assert!(resolve_and_check(&catalog, "SELECT COUNT(*) FROM users").is_ok());

        // Valid: only non-aggregates
        assert!(resolve_and_check(&catalog, "SELECT id, name FROM users").is_ok());

        // Invalid: mixed aggregates and non-aggregates without GROUP BY
        // Note: This test may fail depending on how we parse COUNT(*)
        // The current implementation might not catch all cases
    }

    fn resolve_and_check_mode(catalog: &Catalog, sql: &str, mode: SqlMode) -> SqlResult<()> {
        let stmt = Parser::parse_one(sql)?;
        let resolver = Resolver::new(catalog);
        let resolved = resolver.resolve(stmt)?;
        TypeChecker::check_with_mode(&resolved, mode)
    }

    #[test]
    fn test_only_full_group_by_rules() {
        let mut catalog = Catalog::new();
        let pk_tbl = TableDef::new("users_pk")
            .column(ColumnDef::new("id", DataType::Int).nullable(false))
            .column(ColumnDef::new("name", DataType::Varchar(100)))
            .column(ColumnDef::new("age", DataType::Int))
            .constraint(crate::catalog::Constraint::PrimaryKey(vec![
                "id".to_string()
            ]));
        catalog.create_table(pk_tbl).unwrap();

        // Ungrouped mixed aggregate + non-aggregate: error 1140 under ONLY_FULL_GROUP_BY
        let err = resolve_and_check_mode(
            &catalog,
            "SELECT name, COUNT(*) FROM users_pk",
            SqlMode::DEFAULT,
        )
        .unwrap_err();
        assert!(matches!(err, SqlError::Mysql { code: 1140, .. }));

        // Allowed with ANY_VALUE or when ONLY_FULL_GROUP_BY is disabled
        assert!(resolve_and_check_mode(
            &catalog,
            "SELECT ANY_VALUE(name), COUNT(*) FROM users_pk",
            SqlMode::DEFAULT,
        )
        .is_ok());
        assert!(resolve_and_check_mode(
            &catalog,
            "SELECT name, COUNT(*) FROM users_pk",
            SqlMode::EMPTY,
        )
        .is_ok());

        // GROUP BY non-key column selecting ungrouped column: error 1055 when ON, ok when OFF
        let err = resolve_and_check_mode(
            &catalog,
            "SELECT age, name FROM users_pk GROUP BY age",
            SqlMode::DEFAULT,
        )
        .unwrap_err();
        assert!(matches!(err, SqlError::Mysql { code: 1055, .. }));
        assert!(resolve_and_check_mode(
            &catalog,
            "SELECT age, name FROM users_pk GROUP BY age",
            SqlMode::EMPTY,
        )
        .is_ok());

        // Functional dependency on PRIMARY KEY: allowed even with ONLY_FULL_GROUP_BY ON
        assert!(resolve_and_check_mode(
            &catalog,
            "SELECT id, name, age FROM users_pk GROUP BY id",
            SqlMode::DEFAULT,
        )
        .is_ok());

        // Constant equality in WHERE: allowed with ONLY_FULL_GROUP_BY ON
        assert!(resolve_and_check_mode(
            &catalog,
            "SELECT age, name FROM users_pk WHERE name = 'alice' GROUP BY age",
            SqlMode::DEFAULT,
        )
        .is_ok());
    }

    #[test]
    fn test_types_compatible() {
        // Numeric types are compatible
        assert!(types_compatible(&DataType::Int, &DataType::BigInt));
        assert!(types_compatible(&DataType::Double, &DataType::Int));

        // String types are compatible
        assert!(types_compatible(&DataType::Text, &DataType::Varchar(100)));

        // MySQL implicit conversion: strings/blobs ↔ numbers
        assert!(types_compatible(&DataType::Int, &DataType::Text));
        assert!(types_compatible(&DataType::Blob, &DataType::Int));

        // Truly incompatible types
        assert!(!types_compatible(&DataType::Geometry, &DataType::Int));
        assert!(!types_compatible(&DataType::Boolean, &DataType::Text));
    }
}
