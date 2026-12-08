//! Trigger execution engine
//!
//! Defines the [`TriggerHost`] callback invoked by [`super::row_mutator::RowMutator`]
//! during `BEFORE`/`AFTER` `INSERT`/`UPDATE`/`DELETE` mutations, plus AST helpers
//! for substituting `NEW.col` and `OLD.col` references and extracting `SET NEW.col = expr`
//! assignments in `BEFORE` triggers.

use std::collections::HashMap;

use async_trait::async_trait;
use sqlparser::ast as sp;

use crate::catalog::{TableName, TriggerEvent, TriggerTiming};
use crate::planner::logical::ResolvedColumn;

use super::context::TransactionContext;
use super::datum::Datum;
use super::error::{ExecutorError, ExecutorResult};
use super::row::Row;

/// Runtime callback allowing [`super::row_mutator::RowMutator`] to fire
/// table triggers inside the executing statement's transaction context.
///
/// Implementations live in the query layer (where full SQL resolution,
/// DEFINER privilege enforcement, 1422/1442 guards, and nested execution live).
#[async_trait]
pub trait TriggerHost: Send + Sync {
    /// Fast check: whether `table` has any triggers for `(timing, event)`.
    ///
    /// Called once when constructing a [`super::row_mutator::RowMutator`] so
    /// tables without triggers pay zero per-row overhead.
    fn has_triggers(&self, table: &TableName, timing: TriggerTiming, event: TriggerEvent) -> bool;

    /// Fire all triggers registered on `table` for `(timing, event)` in
    /// definition order.
    ///
    /// For `BEFORE INSERT` / `BEFORE UPDATE`, `new_row` is `Some(&mut Row)` so
    /// `SET NEW.col = expr` assignments mutate the row in place before PK/index
    /// encoding and storage writes.
    #[allow(clippy::too_many_arguments)]
    async fn fire_triggers(
        &self,
        table: &TableName,
        columns: &[ResolvedColumn],
        timing: TriggerTiming,
        event: TriggerEvent,
        old_row: Option<&Row>,
        new_row: Option<&mut Row>,
        ctx: &mut TransactionContext,
    ) -> ExecutorResult<()>;
}

/// Column values for `NEW` and/or `OLD` rows available inside a trigger body.
/// Keys are lower-cased column names for case-insensitive MySQL lookup.
#[derive(Debug, Default)]
pub struct TriggerRowValues {
    pub new_vals: Option<HashMap<String, sp::Value>>,
    pub old_vals: Option<HashMap<String, sp::Value>>,
}

impl TriggerRowValues {
    /// Build lookup maps from the table's column descriptors and optional `OLD`/`NEW` rows.
    pub fn from_rows(
        columns: &[ResolvedColumn],
        old_row: Option<&Row>,
        new_row: Option<&Row>,
    ) -> Self {
        let old_vals = old_row.map(|row| {
            columns
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    let d = row.get(i).cloned().unwrap_or(Datum::Null);
                    (c.name.to_ascii_lowercase(), datum_to_sp_value(&d))
                })
                .collect()
        });
        let new_vals = new_row.map(|row| {
            columns
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    let d = row.get(i).cloned().unwrap_or(Datum::Null);
                    (c.name.to_ascii_lowercase(), datum_to_sp_value(&d))
                })
                .collect()
        });
        Self { new_vals, old_vals }
    }
}

/// A parsed `SET` assignment targeting a `NEW.col` or `OLD.col` pseudo-column,
/// or a non-row target (e.g. `@user_var` or session variable).
#[derive(Debug)]
pub enum TriggerSetItem {
    /// `SET NEW.<col> = <expr>`
    NewColumn {
        col_name: String,
        value: Box<sp::Expr>,
    },
    /// `SET OLD.<col> = <expr>` (always illegal in MySQL, error 1362)
    OldColumn,
    /// Any other `SET` assignment (e.g. `SET @v = ...`) to execute normally
    Other(Box<sp::Statement>),
}

/// Inspect a `SET` statement inside a trigger body and split out any
/// `NEW.col = expr` / `OLD.col = expr` assignments while preserving order.
///
/// Returns `None` if `stmt` is not a `SET` statement.
pub fn split_trigger_set(stmt: &sp::Statement) -> Option<Vec<TriggerSetItem>> {
    let sp::Statement::Set(set) = stmt else {
        return None;
    };
    match set {
        sp::Set::SingleAssignment {
            scope: None,
            variable,
            values,
            ..
        } if values.len() == 1 => {
            if let Some((qualifier, col)) = extract_row_qualifier(variable) {
                if qualifier.eq_ignore_ascii_case("NEW") {
                    return Some(vec![TriggerSetItem::NewColumn {
                        col_name: col,
                        value: Box::new(values[0].clone()),
                    }]);
                }
                if qualifier.eq_ignore_ascii_case("OLD") {
                    return Some(vec![TriggerSetItem::OldColumn]);
                }
            }
            None
        }
        sp::Set::MultipleAssignments { assignments } => {
            let has_row_target = assignments
                .iter()
                .any(|a| extract_row_qualifier(&a.name).is_some());
            if !has_row_target {
                return None;
            }
            let mut items = Vec::with_capacity(assignments.len());
            for a in assignments {
                if let Some((qualifier, col)) = extract_row_qualifier(&a.name) {
                    if qualifier.eq_ignore_ascii_case("NEW") {
                        items.push(TriggerSetItem::NewColumn {
                            col_name: col,
                            value: Box::new(a.value.clone()),
                        });
                        continue;
                    }
                    if qualifier.eq_ignore_ascii_case("OLD") {
                        items.push(TriggerSetItem::OldColumn);
                        continue;
                    }
                }
                items.push(TriggerSetItem::Other(Box::new(sp::Statement::Set(
                    sp::Set::SingleAssignment {
                        scope: None,
                        hivevar: false,
                        variable: a.name.clone(),
                        values: vec![a.value.clone()],
                    },
                ))));
            }
            Some(items)
        }
        _ => None,
    }
}

fn extract_row_qualifier(name: &sp::ObjectName) -> Option<(String, String)> {
    if name.0.len() == 2 {
        let q = name.0[0].as_ident()?.value.clone();
        let c = name.0[1].as_ident()?.value.clone();
        if q.eq_ignore_ascii_case("NEW") || q.eq_ignore_ascii_case("OLD") {
            return Some((q, c));
        }
    }
    None
}

/// Validate `NEW`/`OLD` references in a trigger statement for `(timing, event)`
/// and substitute them with the corresponding literal values.
pub fn substitute_trigger_stmt(
    stmt: &sp::Statement,
    vals: &TriggerRowValues,
    event: TriggerEvent,
) -> ExecutorResult<sp::Statement> {
    let mut cloned = stmt.clone();
    substitute_stmt(&mut cloned, vals, event)?;
    Ok(cloned)
}

/// Substitute `NEW.col` / `OLD.col` inside a single expression.
pub fn substitute_trigger_expr(
    expr: &sp::Expr,
    vals: &TriggerRowValues,
    event: TriggerEvent,
) -> ExecutorResult<sp::Expr> {
    let mut cloned = expr.clone();
    substitute_expr(&mut cloned, vals, event)?;
    Ok(cloned)
}

fn substitute_stmt(
    stmt: &mut sp::Statement,
    vals: &TriggerRowValues,
    event: TriggerEvent,
) -> ExecutorResult<()> {
    match stmt {
        sp::Statement::Insert(insert) => {
            if let Some(ref mut source) = insert.source {
                substitute_query(source, vals, event)?;
            }
            if let Some(sp::OnInsert::DuplicateKeyUpdate(ref mut assignments)) = insert.on {
                for a in assignments {
                    substitute_expr(&mut a.value, vals, event)?;
                }
            }
            for a in &mut insert.assignments {
                substitute_expr(&mut a.value, vals, event)?;
            }
        }
        sp::Statement::Update(update) => {
            substitute_table_with_joins(&mut update.table, vals, event)?;
            for assignment in &mut update.assignments {
                substitute_expr(&mut assignment.value, vals, event)?;
            }
            if let Some(ref mut sel) = update.selection {
                substitute_expr(sel, vals, event)?;
            }
            if let Some(ref mut returning) = update.returning {
                for item in returning {
                    match item {
                        sp::SelectItem::UnnamedExpr(e)
                        | sp::SelectItem::ExprWithAlias { expr: e, .. } => {
                            substitute_expr(e, vals, event)?;
                        }
                        _ => {}
                    }
                }
            }
            if let Some(ref mut limit) = update.limit {
                substitute_expr(limit, vals, event)?;
            }
        }
        sp::Statement::Delete(delete) => {
            match &mut delete.from {
                sp::FromTable::WithFromKeyword(tables) | sp::FromTable::WithoutKeyword(tables) => {
                    for t in tables {
                        substitute_table_with_joins(t, vals, event)?;
                    }
                }
            }
            if let Some(ref mut using) = delete.using {
                for t in using {
                    substitute_table_with_joins(t, vals, event)?;
                }
            }
            if let Some(ref mut sel) = delete.selection {
                substitute_expr(sel, vals, event)?;
            }
            for ob in &mut delete.order_by {
                substitute_expr(&mut ob.expr, vals, event)?;
            }
            if let Some(ref mut limit) = delete.limit {
                substitute_expr(limit, vals, event)?;
            }
        }
        sp::Statement::Query(query) => {
            substitute_query(query, vals, event)?;
        }
        sp::Statement::Set(set) => match set {
            sp::Set::SingleAssignment { values, .. } => {
                for v in values {
                    substitute_expr(v, vals, event)?;
                }
            }
            sp::Set::MultipleAssignments { assignments } => {
                for a in assignments {
                    substitute_expr(&mut a.value, vals, event)?;
                }
            }
            _ => {}
        },
        _ => {}
    }
    Ok(())
}

fn substitute_query(
    query: &mut sp::Query,
    vals: &TriggerRowValues,
    event: TriggerEvent,
) -> ExecutorResult<()> {
    if let Some(ref mut with) = query.with {
        for cte in &mut with.cte_tables {
            substitute_query(&mut cte.query, vals, event)?;
        }
    }
    substitute_set_expr(&mut query.body, vals, event)?;
    if let Some(ref mut order_by) = query.order_by {
        if let sp::OrderByKind::Expressions(ref mut exprs) = order_by.kind {
            for ob in exprs {
                substitute_expr(&mut ob.expr, vals, event)?;
            }
        }
    }
    if let Some(ref mut limit_clause) = query.limit_clause {
        match limit_clause {
            sp::LimitClause::LimitOffset { limit, offset, .. } => {
                if let Some(ref mut l) = limit {
                    substitute_expr(l, vals, event)?;
                }
                if let Some(ref mut o) = offset {
                    substitute_expr(&mut o.value, vals, event)?;
                }
            }
            sp::LimitClause::OffsetCommaLimit { offset, limit } => {
                substitute_expr(offset, vals, event)?;
                substitute_expr(limit, vals, event)?;
            }
        }
    }
    Ok(())
}

fn substitute_set_expr(
    body: &mut sp::SetExpr,
    vals: &TriggerRowValues,
    event: TriggerEvent,
) -> ExecutorResult<()> {
    match body {
        sp::SetExpr::Values(values) => {
            for row in &mut values.rows {
                for expr in row {
                    substitute_expr(expr, vals, event)?;
                }
            }
        }
        sp::SetExpr::Select(select) => {
            for item in &mut select.projection {
                if let sp::SelectItem::UnnamedExpr(ref mut expr)
                | sp::SelectItem::ExprWithAlias { ref mut expr, .. } = item
                {
                    substitute_expr(expr, vals, event)?;
                }
            }
            for twj in &mut select.from {
                substitute_table_with_joins(twj, vals, event)?;
            }
            if let Some(ref mut sel) = select.selection {
                substitute_expr(sel, vals, event)?;
            }
            if let sp::GroupByExpr::Expressions(ref mut exprs, _) = select.group_by {
                for e in exprs {
                    substitute_expr(e, vals, event)?;
                }
            }
            if let Some(ref mut having) = select.having {
                substitute_expr(having, vals, event)?;
            }
        }
        sp::SetExpr::SetOperation { left, right, .. } => {
            substitute_set_expr(left, vals, event)?;
            substitute_set_expr(right, vals, event)?;
        }
        sp::SetExpr::Query(q) => {
            substitute_query(q, vals, event)?;
        }
        _ => {}
    }
    Ok(())
}

fn substitute_table_with_joins(
    twj: &mut sp::TableWithJoins,
    vals: &TriggerRowValues,
    event: TriggerEvent,
) -> ExecutorResult<()> {
    substitute_table_factor(&mut twj.relation, vals, event)?;
    for join in &mut twj.joins {
        substitute_table_factor(&mut join.relation, vals, event)?;
        match &mut join.join_operator {
            sp::JoinOperator::Join(sp::JoinConstraint::On(e))
            | sp::JoinOperator::Inner(sp::JoinConstraint::On(e))
            | sp::JoinOperator::Left(sp::JoinConstraint::On(e))
            | sp::JoinOperator::LeftOuter(sp::JoinConstraint::On(e))
            | sp::JoinOperator::Right(sp::JoinConstraint::On(e))
            | sp::JoinOperator::RightOuter(sp::JoinConstraint::On(e))
            | sp::JoinOperator::FullOuter(sp::JoinConstraint::On(e))
            | sp::JoinOperator::StraightJoin(sp::JoinConstraint::On(e)) => {
                substitute_expr(e, vals, event)?;
            }
            _ => {}
        }
    }
    Ok(())
}

fn substitute_table_factor(
    tf: &mut sp::TableFactor,
    vals: &TriggerRowValues,
    event: TriggerEvent,
) -> ExecutorResult<()> {
    match tf {
        sp::TableFactor::Derived { subquery, .. } => {
            substitute_query(subquery, vals, event)?;
        }
        sp::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            substitute_table_with_joins(table_with_joins, vals, event)?;
        }
        _ => {}
    }
    Ok(())
}

fn substitute_expr(
    expr: &mut sp::Expr,
    vals: &TriggerRowValues,
    event: TriggerEvent,
) -> ExecutorResult<()> {
    match expr {
        sp::Expr::CompoundIdentifier(parts) => {
            if parts.len() == 2 {
                let qual = &parts[0].value;
                let col_lower = parts[1].value.to_ascii_lowercase();
                if qual.eq_ignore_ascii_case("NEW") {
                    if let Some(ref map) = vals.new_vals {
                        if let Some(val) = map.get(&col_lower) {
                            *expr = sp::Expr::value(val.clone());
                        } else {
                            return Err(ExecutorError::mysql(
                                1054,
                                "42S22",
                                format!("Unknown column '{}' in 'NEW'", parts[1].value),
                            ));
                        }
                    } else {
                        let ev = match event {
                            TriggerEvent::Delete => "DELETE",
                            TriggerEvent::Insert => "INSERT",
                            TriggerEvent::Update => "UPDATE",
                        };
                        return Err(ExecutorError::mysql(
                            1363,
                            "HY000",
                            format!("There is no NEW row in on {} trigger", ev),
                        ));
                    }
                } else if qual.eq_ignore_ascii_case("OLD") {
                    if let Some(ref map) = vals.old_vals {
                        if let Some(val) = map.get(&col_lower) {
                            *expr = sp::Expr::value(val.clone());
                        } else {
                            return Err(ExecutorError::mysql(
                                1054,
                                "42S22",
                                format!("Unknown column '{}' in 'OLD'", parts[1].value),
                            ));
                        }
                    } else {
                        let ev = match event {
                            TriggerEvent::Insert => "INSERT",
                            TriggerEvent::Update => "UPDATE",
                            TriggerEvent::Delete => "DELETE",
                        };
                        return Err(ExecutorError::mysql(
                            1363,
                            "HY000",
                            format!("There is no OLD row in on {} trigger", ev),
                        ));
                    }
                }
            }
        }
        sp::Expr::Function(func) => {
            if let sp::FunctionArguments::List(ref mut list) = func.args {
                for arg in &mut list.args {
                    match arg {
                        sp::FunctionArg::Unnamed(sp::FunctionArgExpr::Expr(ref mut e))
                        | sp::FunctionArg::Named {
                            arg: sp::FunctionArgExpr::Expr(ref mut e),
                            ..
                        } => {
                            substitute_expr(e, vals, event)?;
                        }
                        _ => {}
                    }
                }
            }
        }
        sp::Expr::BinaryOp { left, right, .. } => {
            substitute_expr(left, vals, event)?;
            substitute_expr(right, vals, event)?;
        }
        sp::Expr::UnaryOp { expr: inner, .. }
        | sp::Expr::Nested(inner)
        | sp::Expr::Cast { expr: inner, .. }
        | sp::Expr::IsNull(inner)
        | sp::Expr::IsNotNull(inner)
        | sp::Expr::IsTrue(inner)
        | sp::Expr::IsFalse(inner)
        | sp::Expr::IsNotTrue(inner)
        | sp::Expr::IsNotFalse(inner)
        | sp::Expr::Extract { expr: inner, .. }
        | sp::Expr::Ceil { expr: inner, .. }
        | sp::Expr::Floor { expr: inner, .. }
        | sp::Expr::Collate { expr: inner, .. } => {
            substitute_expr(inner, vals, event)?;
        }
        sp::Expr::Convert { expr: inner, .. } => {
            substitute_expr(inner, vals, event)?;
        }
        sp::Expr::Like {
            expr: inner,
            pattern,
            ..
        }
        | sp::Expr::ILike {
            expr: inner,
            pattern,
            ..
        }
        | sp::Expr::RLike {
            expr: inner,
            pattern,
            ..
        } => {
            substitute_expr(inner, vals, event)?;
            substitute_expr(pattern, vals, event)?;
        }
        sp::Expr::Trim {
            expr: inner,
            trim_what,
            trim_characters,
            ..
        } => {
            substitute_expr(inner, vals, event)?;
            if let Some(ref mut w) = trim_what {
                substitute_expr(w, vals, event)?;
            }
            if let Some(ref mut chars) = trim_characters {
                for c in chars {
                    substitute_expr(c, vals, event)?;
                }
            }
        }
        sp::Expr::Substring {
            expr: inner,
            substring_from,
            substring_for,
            ..
        } => {
            substitute_expr(inner, vals, event)?;
            if let Some(ref mut f) = substring_from {
                substitute_expr(f, vals, event)?;
            }
            if let Some(ref mut l) = substring_for {
                substitute_expr(l, vals, event)?;
            }
        }
        sp::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(ref mut op) = operand {
                substitute_expr(op, vals, event)?;
            }
            for cw in conditions {
                substitute_expr(&mut cw.condition, vals, event)?;
                substitute_expr(&mut cw.result, vals, event)?;
            }
            if let Some(ref mut e) = else_result {
                substitute_expr(e, vals, event)?;
            }
        }
        sp::Expr::InList {
            expr: inner, list, ..
        } => {
            substitute_expr(inner, vals, event)?;
            for item in list {
                substitute_expr(item, vals, event)?;
            }
        }
        sp::Expr::InSubquery {
            expr: inner,
            subquery,
            ..
        } => {
            substitute_expr(inner, vals, event)?;
            substitute_query(subquery, vals, event)?;
        }
        sp::Expr::Subquery(subquery) | sp::Expr::Exists { subquery, .. } => {
            substitute_query(subquery, vals, event)?;
        }
        sp::Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            substitute_expr(inner, vals, event)?;
            substitute_expr(low, vals, event)?;
            substitute_expr(high, vals, event)?;
        }
        sp::Expr::Tuple(items) => {
            for item in items {
                substitute_expr(item, vals, event)?;
            }
        }
        sp::Expr::Interval(interval) => {
            substitute_expr(&mut interval.value, vals, event)?;
        }
        _ => {}
    }
    Ok(())
}

/// Convert a Datum to a sqlparser Value for AST substitution
pub fn datum_to_sp_value(datum: &Datum) -> sp::Value {
    match datum {
        Datum::Null => sp::Value::Null,
        Datum::Bool(b) => sp::Value::Boolean(*b),
        Datum::Int(i) => sp::Value::Number(i.to_string(), false),
        Datum::UnsignedInt(u) => sp::Value::Number(u.to_string(), false),
        Datum::Float(f) => sp::Value::Number(format!("{}", f), false),
        Datum::String(s) => sp::Value::SingleQuotedString(s.clone()),
        Datum::Decimal { value, scale } => {
            if *scale == 0 {
                sp::Value::Number(value.to_string(), false)
            } else {
                let sign = if *value < 0 { "-" } else { "" };
                let abs_val = value.unsigned_abs();
                let divisor = 10u128.pow(*scale as u32);
                let int_part = abs_val / divisor;
                let frac_part = abs_val % divisor;
                sp::Value::Number(
                    format!(
                        "{}{}.{:0>width$}",
                        sign,
                        int_part,
                        frac_part,
                        width = *scale as usize
                    ),
                    false,
                )
            }
        }
        Datum::Bytes(b) | Datum::Geometry(b) => {
            let hex: String = b.iter().map(|byte| format!("{:02X}", byte)).collect();
            sp::Value::HexStringLiteral(hex)
        }
        Datum::Bit { value, .. } => sp::Value::Number(value.to_string(), false),
        Datum::Timestamp(ts) => {
            sp::Value::SingleQuotedString(crate::protocol::roodb::types::format_timestamp(*ts))
        }
        Datum::Json(v) => {
            sp::Value::SingleQuotedString(serde_json::to_string(v).unwrap_or_default())
        }
    }
}
