//! Stored procedure interpreter
//!
//! Tree-walking interpreter over sqlparser AST for stored procedure bodies.
//! Each DML/DDL in the body re-enters the existing SQL pipeline.
//! Control flow (IF/WHILE/CASE) and variable ops (DECLARE/SET/FETCH) are
//! handled directly by the interpreter.

use std::collections::HashMap;

use async_trait::async_trait;

use crate::catalog::{ParamMode, ProcedureDef};
use crate::executor::context::TransactionContext;
use crate::executor::datum::Datum;
use crate::executor::error::ExecutorResult;
use crate::executor::eval::{eval_binary_op, eval_function, eval_unary_op};
use crate::executor::row::Row;
use crate::planner::logical::{BinaryOp, UnaryOp};
use crate::server::session::UserVariables;

/// Runtime host invoked by the executor to resolve and execute MySQL stored
/// functions inside the invoking statement's transaction context (mirroring
/// [`crate::executor::trigger::TriggerHost`]).
#[async_trait]
pub trait StoredFunctionHost: Send + Sync {
    /// Resolve whether `raw_name` (either `func` or `db.func`) refers to a
    /// stored function in the catalog. Returns `Some((database, func_name))`
    /// when it should dispatch to a stored function rather than a built-in.
    fn resolve_stored_function(&self, raw_name: &str) -> Option<(String, String)>;

    /// Execute the stored function `database.name(args...)` inside the
    /// invoking statement's transaction context and return its coerced result.
    async fn call_stored_function(
        &self,
        database: &str,
        name: &str,
        args: Vec<Datum>,
        ctx: Option<&TransactionContext>,
    ) -> ExecutorResult<Datum>;
}

/// Control flow signal from procedure body execution
pub enum ProcControlFlow {
    Continue,
    Return,
}

/// State of a declared cursor
pub enum CursorState {
    /// Cursor declared but not yet opened
    Declared { query_sql: String },
    /// Cursor opened with buffered rows (retains `query_sql` so CLOSE + re-OPEN works)
    Open {
        query_sql: String,
        rows: Vec<Row>,
        position: usize,
    },
    /// Cursor has been closed
    Closed,
}

/// Per-execution context for a stored procedure
pub struct ProcedureContext {
    /// DECLARE'd variables and procedure parameters
    pub locals: HashMap<String, Datum>,
    /// Declared cursors
    pub cursors: HashMap<String, CursorState>,
    /// Whether last FETCH found a row (true = found, false = exhausted)
    pub found: bool,
    /// Total rows affected by DML within the procedure
    pub rows_affected: u64,
    /// Top-level DECLARE HANDLERs: (handler_type, sqlstate, handler_sql)
    pub handlers: Vec<(String, String, String)>,
}

impl Default for ProcedureContext {
    fn default() -> Self {
        Self {
            locals: HashMap::new(),
            cursors: HashMap::new(),
            found: true,
            rows_affected: 0,
            handlers: Vec::new(),
        }
    }
}

impl ProcedureContext {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Evaluate a sqlparser Expr in the context of procedure local variables and user variables.
/// This is a direct evaluator that doesn't go through the full resolve/plan pipeline.
pub fn eval_sp_expr(
    expr: &sqlparser::ast::Expr,
    ctx: &ProcedureContext,
    user_vars: &UserVariables,
) -> Result<Datum, String> {
    use sqlparser::ast::Expr;
    use sqlparser::ast::UnaryOperator;
    use sqlparser::ast::Value;

    match expr {
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => {
                if let Ok(i) = n.parse::<i64>() {
                    Ok(Datum::Int(i))
                } else if let Ok(f) = n.parse::<f64>() {
                    Ok(Datum::Float(f))
                } else {
                    Ok(Datum::String(n.clone()))
                }
            }
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => {
                Ok(Datum::String(s.clone()))
            }
            Value::Boolean(b) => Ok(Datum::Bool(*b)),
            Value::Null => Ok(Datum::Null),
            _ => Ok(Datum::String(v.to_string())),
        },

        Expr::Identifier(ident) => {
            let name = ident.value.to_lowercase();
            // User variables (@var): strip leading @ for lookup (session
            // store keys are stored without the prefix)
            if let Some(var_name) = ident.value.strip_prefix('@') {
                if !var_name.starts_with('@') {
                    // Single @: user variable
                    let key = crate::sql::parser::user_variable_key(var_name);
                    let vars = user_vars.read();
                    return Ok(vars.get(&key).cloned().unwrap_or(Datum::Null));
                }
            }
            // Check locals first, then user variables by bare name
            if let Some(val) = ctx.locals.get(&name) {
                return Ok(val.clone());
            }
            let vars = user_vars.read();
            if let Some(val) = vars.get(&name) {
                return Ok(val.clone());
            }
            // NULL for undefined variables in procedure context
            Ok(Datum::Null)
        }

        Expr::CompoundIdentifier(parts) => {
            // Handle @var as compound identifier
            let full_name = parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join(".");
            let name = full_name.to_lowercase();
            if let Some(val) = ctx.locals.get(&name) {
                return Ok(val.clone());
            }
            Ok(Datum::Null)
        }

        // Handle @user_variable
        Expr::AtTimeZone { .. } => Ok(Datum::Null), // not relevant

        // BinaryOp
        Expr::BinaryOp { left, op, right } => {
            use sqlparser::ast::BinaryOperator;

            // Handle assignment (:=)
            if matches!(op, BinaryOperator::DuckIntegerDivide) {
                // This shouldn't happen for :=, but handle normally
            }

            let lval = eval_sp_expr(left, ctx, user_vars)?;
            let rval = eval_sp_expr(right, ctx, user_vars)?;

            let resolved_op = match op {
                BinaryOperator::Plus => BinaryOp::Add,
                BinaryOperator::Minus => BinaryOp::Sub,
                BinaryOperator::Multiply => BinaryOp::Mul,
                BinaryOperator::Divide => BinaryOp::Div,
                BinaryOperator::Modulo => BinaryOp::Mod,
                BinaryOperator::Eq => BinaryOp::Eq,
                BinaryOperator::NotEq => BinaryOp::NotEq,
                BinaryOperator::Lt => BinaryOp::Lt,
                BinaryOperator::LtEq => BinaryOp::LtEq,
                BinaryOperator::Gt => BinaryOp::Gt,
                BinaryOperator::GtEq => BinaryOp::GtEq,
                BinaryOperator::And => BinaryOp::And,
                BinaryOperator::Or => BinaryOp::Or,
                _ => return Err(format!("Unsupported binary operator in procedure: {}", op)),
            };
            eval_binary_op(&resolved_op, &lval, &rval).map_err(|e| e.to_string())
        }

        // UnaryOp
        Expr::UnaryOp { op, expr } => {
            let val = eval_sp_expr(expr, ctx, user_vars)?;
            let resolved_op = match op {
                UnaryOperator::Minus => UnaryOp::Neg,
                UnaryOperator::Not => UnaryOp::Not,
                UnaryOperator::Plus => return Ok(val),
                _ => return Err(format!("Unsupported unary operator in procedure: {}", op)),
            };
            eval_unary_op(&resolved_op, &val).map_err(|e| e.to_string())
        }

        // IS NULL / IS NOT NULL
        Expr::IsNull(inner) => {
            let val = eval_sp_expr(inner, ctx, user_vars)?;
            Ok(Datum::Bool(val.is_null()))
        }
        Expr::IsNotNull(inner) => {
            let val = eval_sp_expr(inner, ctx, user_vars)?;
            Ok(Datum::Bool(!val.is_null()))
        }

        // Function call
        Expr::Function(func) => {
            let name = func.name.to_string();
            let args: Vec<Datum> = match &func.args {
                sqlparser::ast::FunctionArguments::List(arg_list) => {
                    let mut vals = Vec::new();
                    for arg in &arg_list.args {
                        match arg {
                            sqlparser::ast::FunctionArg::Unnamed(
                                sqlparser::ast::FunctionArgExpr::Expr(e),
                            ) => {
                                vals.push(eval_sp_expr(e, ctx, user_vars)?);
                            }
                            sqlparser::ast::FunctionArg::Named {
                                arg: sqlparser::ast::FunctionArgExpr::Expr(e),
                                ..
                            } => {
                                vals.push(eval_sp_expr(e, ctx, user_vars)?);
                            }
                            _ => {}
                        }
                    }
                    vals
                }
                sqlparser::ast::FunctionArguments::None => vec![],
                sqlparser::ast::FunctionArguments::Subquery(_) => {
                    return Err("Subquery function args not supported in procedures".to_string());
                }
            };
            eval_function(&name, &args, None).map_err(|e| e.to_string())
        }

        // Nested expression
        Expr::Nested(inner) => eval_sp_expr(inner, ctx, user_vars),

        // BETWEEN
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let val = eval_sp_expr(expr, ctx, user_vars)?;
            let lo = eval_sp_expr(low, ctx, user_vars)?;
            let hi = eval_sp_expr(high, ctx, user_vars)?;
            let ge_lo = eval_binary_op(&BinaryOp::GtEq, &val, &lo).map_err(|e| e.to_string())?;
            let le_hi = eval_binary_op(&BinaryOp::LtEq, &val, &hi).map_err(|e| e.to_string())?;
            let result =
                eval_binary_op(&BinaryOp::And, &ge_lo, &le_hi).map_err(|e| e.to_string())?;
            if *negated {
                match result {
                    Datum::Bool(b) => Ok(Datum::Bool(!b)),
                    _ => Ok(result),
                }
            } else {
                Ok(result)
            }
        }

        // IN list
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let val = eval_sp_expr(expr, ctx, user_vars)?;
            if val.is_null() {
                return Ok(Datum::Null);
            }
            let mut found = false;
            let mut has_null = false;
            for item in list {
                let item_val = eval_sp_expr(item, ctx, user_vars)?;
                if item_val.is_null() {
                    has_null = true;
                    continue;
                }
                if let Ok(Datum::Bool(true)) = eval_binary_op(&BinaryOp::Eq, &val, &item_val) {
                    found = true;
                    break;
                }
            }
            if !found && has_null {
                Ok(Datum::Null)
            } else {
                Ok(Datum::Bool(if *negated { !found } else { found }))
            }
        }

        // CASE expression
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(operand) = operand {
                let op_val = eval_sp_expr(operand, ctx, user_vars)?;
                for case_when in conditions {
                    let cond_val = eval_sp_expr(&case_when.condition, ctx, user_vars)?;
                    if let Ok(Datum::Bool(true)) = eval_binary_op(&BinaryOp::Eq, &op_val, &cond_val)
                    {
                        return eval_sp_expr(&case_when.result, ctx, user_vars);
                    }
                }
            } else {
                for case_when in conditions {
                    let cond_val = eval_sp_expr(&case_when.condition, ctx, user_vars)?;
                    if datum_is_true(&cond_val) {
                        return eval_sp_expr(&case_when.result, ctx, user_vars);
                    }
                }
            }
            if let Some(else_expr) = else_result {
                eval_sp_expr(else_expr, ctx, user_vars)
            } else {
                Ok(Datum::Null)
            }
        }

        // Handle other expression types we can stringify
        _ => {
            // Fallback: try to evaluate as a resolved expression through the normal path
            // For now, just produce a string representation
            Err(format!(
                "Unsupported expression in procedure context: {}",
                expr
            ))
        }
    }
}

/// Check if a Datum represents a truthy value
pub fn datum_is_true(d: &Datum) -> bool {
    match d {
        Datum::Bool(b) => *b,
        Datum::Int(i) => *i != 0,
        Datum::Float(f) => *f != 0.0,
        Datum::Null => false,
        Datum::String(s) => !s.is_empty() && s != "0",
        _ => false,
    }
}

/// Build a ProcedureContext from a ProcedureDef and call arguments.
/// Evaluates IN/INOUT argument expressions and binds them to parameters.
pub fn build_procedure_context(
    proc_def: &ProcedureDef,
    call_args: &[sqlparser::ast::Expr],
    user_vars: &UserVariables,
) -> Result<ProcedureContext, String> {
    if call_args.len() != proc_def.params.len() {
        return Err(format!(
            "Procedure '{}' expects {} arguments, got {}",
            proc_def.name,
            proc_def.params.len(),
            call_args.len()
        ));
    }

    let mut ctx = ProcedureContext::new();

    // Empty context for evaluating call args (no locals yet)
    let eval_ctx = ProcedureContext::new();

    for (param, arg_expr) in proc_def.params.iter().zip(call_args.iter()) {
        let param_name = param.name.to_lowercase();
        match param.mode {
            ParamMode::In | ParamMode::InOut => {
                let val = eval_sp_expr(arg_expr, &eval_ctx, user_vars)?;
                // Check BIGINT overflow: if param type is BIGINT and value is Float
                // that exceeds i64 range, the literal overflowed during parsing
                let param_type_upper = param.data_type.to_uppercase();
                if param_type_upper.contains("BIGINT") && !param_type_upper.contains("UNSIGNED") {
                    if let Datum::Float(f) = &val {
                        // 2^63 exactly — values >= this overflow BIGINT
                        const MAX_BIGINT_F64: f64 = 9_223_372_036_854_775_808.0;
                        if *f >= MAX_BIGINT_F64 || *f < i64::MIN as f64 {
                            return Err(format!(
                                "Out of range value for column '{}' at row 1",
                                param.name
                            ));
                        }
                    }
                    // Also check UnsignedInt values that exceed i64::MAX
                    if let Datum::UnsignedInt(u) = &val {
                        if *u > i64::MAX as u64 {
                            return Err(format!(
                                "Out of range value for column '{}' at row 1",
                                param.name
                            ));
                        }
                    }
                }
                ctx.locals.insert(param_name, val);
            }
            ParamMode::Out => {
                ctx.locals.insert(param_name, Datum::Null);
            }
        }
    }

    Ok(ctx)
}

/// Back-propagate OUT/INOUT parameters to user variables after procedure execution.
pub fn propagate_out_params(
    proc_def: &ProcedureDef,
    call_args: &[sqlparser::ast::Expr],
    ctx: &ProcedureContext,
    user_vars: &UserVariables,
) {
    for (param, arg_expr) in proc_def.params.iter().zip(call_args.iter()) {
        if param.mode == ParamMode::In {
            continue;
        }
        // Only propagate if the call arg was a @variable
        if let Some(var_name) = extract_user_var_name(arg_expr) {
            let param_name = param.name.to_lowercase();
            if let Some(val) = ctx.locals.get(&param_name) {
                user_vars.write().insert(var_name, val.clone());
            }
        }
    }
}

/// Evaluate a DECLARE variable's default assignment to a Datum.
/// Unwraps any DeclareAssignment variant to get the Expr, evaluates it via eval_sp_expr.
pub fn eval_declare_default(
    assignment: &sqlparser::ast::DeclareAssignment,
    ctx: &ProcedureContext,
    user_vars: &UserVariables,
) -> Datum {
    use sqlparser::ast::DeclareAssignment;
    let expr = match assignment {
        DeclareAssignment::Expr(e)
        | DeclareAssignment::Default(e)
        | DeclareAssignment::DuckAssignment(e)
        | DeclareAssignment::For(e)
        | DeclareAssignment::MsSqlAssignment(e) => e,
    };
    eval_sp_expr(expr, ctx, user_vars).unwrap_or(Datum::Null)
}

/// Extract @var_name from a sqlparser expression, if it is a user variable reference
fn extract_user_var_name(expr: &sqlparser::ast::Expr) -> Option<String> {
    // In MySQL, @var is parsed by sqlparser as various forms
    // Check for Identifier starting with @ prefix - sqlparser often represents @x as
    // an identifier in SET context
    if let sqlparser::ast::Expr::Identifier(ident) = expr {
        if let Some(stripped) = ident.value.strip_prefix('@') {
            return Some(crate::sql::parser::user_variable_key(stripped));
        }
    }
    None
}

/// `sql` with each local variable it names as a value replaced by the
/// variable's value: an unqualified identifier in an expression, as MySQL
/// resolves a routine's names (a local hides a column of the same name).
/// Not a string's text, a longer name, a qualified name, a column list, a
/// key part that names a column (`PRIMARY KEY (a)`; an expression key part
/// such as `((a + 1))` is an expression), a `SET` target or an alias. An
/// `ORDER BY` or `GROUP BY` item is an expression, as MySQL reads it. Text
/// sqlparser cannot read is substituted by
/// tokens: a bare word that is neither qualified, qualifying nor called.
pub fn substitute_locals(sql: &str, locals: &HashMap<String, Datum>) -> String {
    use sqlparser::ast::{Expr, VisitMut, VisitorMut};
    use std::ops::ControlFlow;

    if locals.is_empty() {
        return sql.to_string();
    }
    let value_of = |ident: &sqlparser::ast::Ident| -> Option<&Datum> {
        if matches!(ident.quote_style, Some('\'') | Some('"')) {
            return None;
        }
        locals.get(&ident.value.to_lowercase())
    };
    match crate::sql::Parser::parse_one(sql) {
        Ok(mut stmt) => {
            struct Replace<'a, F: Fn(&sqlparser::ast::Ident) -> Option<&'a Datum>>(F);
            impl<'a, F: Fn(&sqlparser::ast::Ident) -> Option<&'a Datum>> VisitorMut for Replace<'a, F> {
                type Break = ();
                fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
                    if let Expr::Identifier(ident) = expr {
                        if let Some(value) = (self.0)(ident) {
                            if let Some(parsed) = literal_expr(value) {
                                *expr = parsed;
                            }
                        }
                    }
                    ControlFlow::Continue(())
                }
            }
            // A key part that is a bare name names a column: set those
            // aside while the rest is visited (an expression key part is
            // visited, as MySQL reads a local there).
            let mut replace = Replace(value_of);
            let mut names: Vec<Vec<sqlparser::ast::IndexColumn>> = key_part_lists(&mut stmt)
                .into_iter()
                .map(std::mem::take)
                .collect();
            let _ = stmt.visit(&mut replace);
            for list in &mut names {
                for part in list.iter_mut() {
                    if !matches!(part.column.expr, Expr::Identifier(_)) {
                        let _ = part.visit(&mut replace);
                    }
                }
            }
            for (slot, list) in key_part_lists(&mut stmt).into_iter().zip(names) {
                *slot = list;
            }
            render_sql(&stmt)
        }
        Err(_) => {
            use sqlparser::tokenizer::{Token, Tokenizer};
            let dialect = sqlparser::dialect::MySqlDialect {};
            let Ok(tokens) = Tokenizer::new(&dialect, sql).tokenize_with_location() else {
                return sql.to_string();
            };
            // Byte offset of a 1-based (line, column-in-characters) location.
            let offset = byte_offsets(sql);
            let significant = |i: usize| !matches!(tokens[i].token, Token::Whitespace(_));
            let mut out = String::with_capacity(sql.len());
            let mut copied = 0;
            for (i, token) in tokens.iter().enumerate() {
                let Token::Word(word) = &token.token else {
                    continue;
                };
                let prev = (0..i)
                    .rev()
                    .find(|&j| significant(j))
                    .map(|j| &tokens[j].token);
                let next = (i + 1..tokens.len())
                    .find(|&j| significant(j))
                    .map(|j| &tokens[j].token);
                // Not a name after `.` or `@` (a user variable's: `@`x``).
                if matches!(prev, Some(Token::Period | Token::AtSign))
                    || matches!(next, Some(Token::Period | Token::LParen))
                {
                    continue;
                }
                let Some(value) = value_of(&sqlparser::ast::Ident {
                    value: word.value.clone(),
                    quote_style: word.quote_style,
                    span: sqlparser::tokenizer::Span::empty(),
                }) else {
                    continue;
                };
                let (Some(start), Some(end)) = (
                    offset(token.span.start.line, token.span.start.column),
                    offset(token.span.end.line, token.span.end.column),
                ) else {
                    return sql.to_string();
                };
                if start < copied || end < start {
                    return sql.to_string();
                }
                out.push_str(&sql[copied..start]);
                out.push_str(&value.to_sql_literal());
                copied = end;
            }
            out.push_str(&sql[copied..]);
            out
        }
    }
}

/// The key part lists of a statement's keys (`PRIMARY KEY`, `UNIQUE`,
/// `KEY`/`INDEX`, `FULLTEXT`/`SPATIAL` in CREATE TABLE and ALTER TABLE ...
/// ADD, and CREATE INDEX), in the same order on every call.
fn key_part_lists(
    stmt: &mut sqlparser::ast::Statement,
) -> Vec<&mut Vec<sqlparser::ast::IndexColumn>> {
    use sqlparser::ast::{AlterTableOperation, Statement, TableConstraint};
    fn of(constraint: &mut TableConstraint) -> Option<&mut Vec<sqlparser::ast::IndexColumn>> {
        match constraint {
            TableConstraint::Unique(c) => Some(&mut c.columns),
            TableConstraint::PrimaryKey(c) => Some(&mut c.columns),
            TableConstraint::Index(c) => Some(&mut c.columns),
            TableConstraint::FulltextOrSpatial(c) => Some(&mut c.columns),
            TableConstraint::ForeignKey(_) | TableConstraint::Check(_) => None,
        }
    }
    match stmt {
        Statement::CreateTable(create) => create.constraints.iter_mut().filter_map(of).collect(),
        Statement::AlterTable(alter) => alter
            .operations
            .iter_mut()
            .filter_map(|op| match op {
                AlterTableOperation::AddConstraint { constraint, .. } => of(constraint),
                _ => None,
            })
            .collect(),
        Statement::CreateIndex(create) => vec![&mut create.columns],
        _ => Vec::new(),
    }
}

/// For `sql`, the byte offset of a tokenizer location (1-based line, and
/// column in characters).
pub fn byte_offsets(sql: &str) -> impl Fn(u64, u64) -> Option<usize> + '_ {
    let line_starts: Vec<usize> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(i, _)| i + 1))
        .collect();
    move |line: u64, column: u64| -> Option<usize> {
        let start = *line_starts.get((line as usize).checked_sub(1)?)?;
        let rest = &sql[start..];
        let skip = (column as usize).checked_sub(1)?;
        Some(start + rest.char_indices().nth(skip).map_or(rest.len(), |(i, _)| i))
    }
}

/// `sql` (a statement prepared with `PREPARE ... FROM`) with its `?`
/// placeholders, in order, replaced by the literals of `values` (`None`:
/// `NULL`). A `?` inside a string or a comment is not a placeholder; text
/// sqlparser cannot tokenize is returned as it is, to fail as it would.
pub fn bind_placeholders(sql: &str, values: &[Option<Datum>]) -> String {
    use sqlparser::tokenizer::{Token, Tokenizer};
    let dialect = sqlparser::dialect::MySqlDialect {};
    let Ok(tokens) = Tokenizer::new(&dialect, sql).tokenize_with_location() else {
        return sql.to_string();
    };
    let offset = byte_offsets(sql);
    let mut values = values.iter();
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0;
    for token in &tokens {
        if !matches!(&token.token, Token::Placeholder(p) if p == "?") {
            continue;
        }
        let Some(value) = values.next() else {
            break;
        };
        let (Some(start), Some(end)) = (
            offset(token.span.start.line, token.span.start.column),
            offset(token.span.end.line, token.span.end.column),
        ) else {
            return sql.to_string();
        };
        if start < copied || end < start {
            return sql.to_string();
        }
        out.push_str(&sql[copied..start]);
        out.push_str(
            &value
                .as_ref()
                .map_or_else(|| "NULL".to_string(), Datum::to_sql_literal),
        );
        copied = end;
    }
    out.push_str(&sql[copied..]);
    out
}

/// The expression a value's SQL literal reads as: all of the literal, or
/// none.
fn literal_expr(value: &Datum) -> Option<sqlparser::ast::Expr> {
    use sqlparser::tokenizer::Token;
    let literal = value.to_sql_literal();
    let dialect = sqlparser::dialect::MySqlDialect {};
    let mut parser = sqlparser::parser::Parser::new(&dialect)
        .try_with_sql(&literal)
        .ok()?;
    let expr = parser.parse_expr().ok()?;
    (parser.peek_token().token == Token::EOF).then_some(expr)
}

/// A statement's text, to be read again by RooDB's (MySQL's) parser: as
/// sqlparser prints it, but each string literal written as MySQL reads it,
/// backslashes escaped and quotes doubled. sqlparser's own printing guesses
/// whether a value is already escaped (a quote after a backslash, or two
/// quotes, are printed as they are), so a value such as `\'` would end its
/// literal early and the rest of it would be read as SQL.
pub fn render_sql<T>(node: &T) -> String
where
    T: Clone + std::fmt::Display + sqlparser::ast::VisitMut,
{
    use sqlparser::ast::{Value, VisitorMut};
    use std::ops::ControlFlow;
    struct Exact;
    impl VisitorMut for Exact {
        type Break = ();
        fn post_visit_value(&mut self, value: &mut Value) -> ControlFlow<()> {
            let text = match value {
                Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => {
                    mysql_string_literal(s)
                }
                Value::NationalStringLiteral(s) => format!("N{}", mysql_string_literal(s)),
                _ => return ControlFlow::Continue(()),
            };
            // Printed as it is.
            *value = Value::Placeholder(text);
            ControlFlow::Continue(())
        }
    }
    let mut node = node.clone();
    let _ = node.visit(&mut Exact);
    node.to_string()
}

/// `s` as a MySQL string literal: quoted, backslashes escaped, quotes
/// doubled.
pub fn mysql_string_literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

#[cfg(test)]
mod substitution_tests {
    use super::*;

    fn locals() -> HashMap<String, Datum> {
        HashMap::from([
            ("v".to_string(), Datum::Int(60)),
            ("s".to_string(), Datum::String("it's".to_string())),
            ("b".to_string(), Datum::String("\\".to_string())),
            (
                "evil".to_string(),
                Datum::String("x\\', 1); DROP TABLE t; -- ".to_string()),
            ),
        ])
    }

    /// Reads `sql` back as MySQL would and gives the string literals in it.
    fn strings_in(sql: &str) -> Vec<String> {
        use sqlparser::ast::{Value, Visit, Visitor};
        use std::ops::ControlFlow;
        struct Strings(Vec<String>);
        impl Visitor for Strings {
            type Break = ();
            fn post_visit_value(&mut self, value: &Value) -> ControlFlow<()> {
                if let Value::SingleQuotedString(s) = value {
                    self.0.push(s.clone());
                }
                ControlFlow::Continue(())
            }
        }
        let stmt = crate::sql::Parser::parse_one(sql).unwrap();
        let mut strings = Strings(Vec::new());
        let _ = stmt.visit(&mut strings);
        strings.0
    }

    #[test]
    fn locals_replace_only_values() {
        let locals = locals();
        // Parsed: only expression identifiers change.
        assert_eq!(
            substitute_locals(
                "INSERT INTO t (id, v) VALUES ('level3 v', v + `V`), (t.v, s)",
                &locals
            ),
            "INSERT INTO t (id, v) VALUES ('level3 v', 60 + 60), (t.v, 'it''s')"
        );
        // Not parsed: bare words, the rest of the text kept byte for byte.
        assert_eq!(
            substitute_locals("FROB v, 'v\\\\', t.v, v(1),\n  vv, v", &locals),
            "FROB 60, 'v\\\\', t.v, v(1),\n  vv, 60"
        );
    }

    /// A value is one literal, whatever its text: backslashes and quotes
    /// in it cannot end it early, and the statement's own literals keep
    /// their backslashes.
    #[test]
    fn values_with_backslashes_stay_one_literal() {
        let locals = locals();
        let sql = substitute_locals("INSERT INTO t VALUES (b, evil, 'a\\\\b', 'c\\'d')", &locals);
        assert_eq!(
            strings_in(&sql),
            ["\\", "x\\', 1); DROP TABLE t; -- ", "a\\b", "c'd"]
        );
        // The token path splices the same safe literal.
        let sql = substitute_locals("FROB b, evil", &locals);
        assert_eq!(sql, "FROB '\\\\', 'x\\\\'', 1); DROP TABLE t; -- '");
        // A statement printed for reading again keeps its literals.
        let stmt = crate::sql::Parser::parse_one("SELECT 'a\\\\b', 'q''\\\\'").unwrap();
        assert_eq!(strings_in(&render_sql(&stmt)), ["a\\b", "q'\\"]);
    }

    /// A key part that names a column is a name, not a value; a key part
    /// that is an expression is one (MySQL reads a local there).
    #[test]
    fn key_column_names_are_not_values() {
        let locals = locals();
        assert_eq!(
            substitute_locals(
                "CREATE TABLE t (v INT, s INT, PRIMARY KEY (v), UNIQUE KEY u (s, v), \
                 KEY k (v), FULLTEXT KEY f (s), CHECK (v > 0))",
                &locals
            ),
            "CREATE TABLE t (v INT, s INT, PRIMARY KEY (v), UNIQUE KEY u (s, v), \
             KEY k (v), FULLTEXT KEY f (s), CHECK (60 > 0))"
        );
        assert_eq!(
            substitute_locals("CREATE INDEX i ON t (v, (v + 1))", &locals),
            "CREATE INDEX i ON t(v, (60 + 1))"
        );
        assert_eq!(
            substitute_locals(
                "ALTER TABLE t ADD KEY k (v DESC), ADD PRIMARY KEY (s)",
                &locals
            ),
            "ALTER TABLE t ADD KEY k (v DESC), ADD PRIMARY KEY (s)"
        );
    }
}
