//! Unified typed runtime for MySQL stored procedures, stored functions, and
//! compound statements (`RoutineStmt`).
//!
//! Replaces the legacy string-splitting `normalize_declare_stmts`, `FETCH`
//! regexes, message-text SQLSTATE guessing, and lossy 1105 error wrapping with:
//! - Lexical block scoping (`RoutineScopeFrame`) for variables, conditions,
//!   cursors, and handlers
//! - Exact MySQL 8.0 handler precedence (errno > SQLSTATE / named condition >
//!   NOT FOUND / SQLWARNING / SQLEXCEPTION), `CONTINUE` vs `EXIT` block
//!   unwinding, and `BEGIN ... END` compound handler actions
//! - `LOOP` / `REPEAT` / `WHILE` / `LEAVE` / `ITERATE` / labels
//! - `SIGNAL` and `RESIGNAL` with condition stack
//! - Native `Resolver` `routine_locals` binding (so `ORDER BY local_var` /
//!   `GROUP BY local_var` are constants, never column ordinals)
//! - Real SQL expression evaluation for `CALL` arguments (supporting
//!   subqueries), `IF`/`WHILE`/`REPEAT`/`CASE`, `SET`, `DECLARE DEFAULT`,
//!   `RETURN`, and `SIGNAL SET`
//! - Lossless MySQL `QueryError` propagation (no 1105 wrapping).

use std::collections::HashMap;

use sqlparser::tokenizer::Token;

use crate::catalog::system_tables::SYSTEM_PROCEDURES;
use crate::catalog::{ColumnDef, ParamMode, ProcedureDef};
use crate::executor::datum::Datum;
use crate::executor::procedure::{datum_is_true, CursorState};
use crate::executor::row::Row;
use crate::protocol::roodb::error::{codes, states};
use crate::raft::ChangeSet;
use crate::server::query::error::{ProtocolResult, QueryError};
use crate::server::query::sink::OkCommand;
use crate::sql::routine::{
    contains_lock_tables, contains_return, parse_routine_body, tokenize_with_byte_spans,
    ConditionValue, HandlerAction, HandlerCondition, HandlerDecl, IntoTarget, ParsedCreateRoutine,
    RoutineBlock, RoutineStmt, SignalItem, SignalTarget,
};
use crate::sql::{RequiredPrivilege, RoutineKind};

use super::{lock_tables, protocol_error_to_query_error, QueryEngine};

/// Maximum loop iterations inside a single routine execution (guards infinite loops).
pub(super) const MAX_LOOP_ITERATIONS: usize = 100_000;

/// Maximum nested CALL / function recursion depth.
const MAX_ROUTINE_DEPTH: u32 = 64;

/// A raised SQL condition (error, warning, or NOT FOUND) with exact code & SQLSTATE.
#[derive(Debug, Clone)]
pub(super) struct ConditionInfo {
    pub code: u16,
    pub sqlstate: String,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConditionClass {
    NotFound,
    Warning,
    Exception,
}

impl ConditionInfo {
    pub(super) fn from_query_error(e: QueryError) -> Self {
        Self {
            code: e.code,
            sqlstate: e.sqlstate.into_owned(),
            message: e.message,
        }
    }

    pub(super) fn into_query_error(self) -> QueryError {
        QueryError::new(self.code, self.sqlstate, self.message)
    }

    pub(super) fn not_found() -> Self {
        Self {
            code: 1329,
            sqlstate: "02000".to_string(),
            message: "No data - zero rows fetched, selected, or processed".to_string(),
        }
    }

    fn class(&self) -> ConditionClass {
        if self.sqlstate.starts_with("02") {
            ConditionClass::NotFound
        } else if self.sqlstate.starts_with("01") {
            ConditionClass::Warning
        } else {
            ConditionClass::Exception
        }
    }
}

/// Control-flow signal returned while walking `RoutineStmt`.
#[derive(Debug)]
pub(super) enum RoutineFlow {
    Continue,
    Leave(String),
    Iterate(String),
    Return(Option<Datum>),
    /// Unwind to the `BEGIN ... END` block with `block_id` after an `EXIT` handler.
    ExitBlock(usize),
}

pub(super) struct RoutineScopeFrame {
    pub block_id: usize,
    /// `(var_name, prev_value, prev_type)` saved for restoration when exiting this block.
    pub saved_vars: Vec<(String, Option<Datum>, Option<String>)>,
    /// Named `DECLARE cond CONDITION FOR ...` entries in this block.
    pub conditions: HashMap<String, ConditionValue>,
    /// `(cursor_name, prev_cursor)` saved for restoration when exiting this block.
    pub saved_cursors: Vec<(String, Option<CursorState>)>,
    /// Handlers declared in this block (temporarily masked when running inside one).
    pub handlers: Vec<HandlerDecl>,
    pub handlers_active: bool,
}

/// Per-invocation runtime state for a stored procedure, stored function, or
/// compound trigger body.
pub(super) struct RoutineRuntime {
    pub kind: RoutineKind,
    pub routine_db: String,
    pub routine_name: String,
    pub locals: HashMap<String, Datum>,
    pub local_types: HashMap<String, String>,
    pub cursors: HashMap<String, CursorState>,
    pub scopes: Vec<RoutineScopeFrame>,
    pub active_conditions: Vec<ConditionInfo>,
    pub rows_affected: u64,
    pub next_block_id: usize,
    pub iteration_count: usize,
}

impl RoutineRuntime {
    pub(super) fn new(kind: RoutineKind, routine_db: String, routine_name: String) -> Self {
        Self {
            kind,
            routine_db,
            routine_name,
            locals: HashMap::new(),
            local_types: HashMap::new(),
            cursors: HashMap::new(),
            scopes: Vec::new(),
            active_conditions: Vec::new(),
            rows_affected: 0,
            next_block_id: 1,
            iteration_count: 0,
        }
    }

    pub(super) fn resolve_named_condition(&self, name: &str) -> Option<&ConditionValue> {
        for frame in self.scopes.iter().rev() {
            if let Some(cv) = frame.conditions.get(name) {
                return Some(cv);
            }
        }
        None
    }

    fn resolve_named_condition_at(
        &self,
        name: &str,
        max_frame_idx: usize,
    ) -> Option<&ConditionValue> {
        for frame in self.scopes[..=max_frame_idx].iter().rev() {
            if let Some(cv) = frame.conditions.get(name) {
                return Some(cv);
            }
        }
        None
    }

    /// Find the highest-precedence matching handler across active scope frames
    /// (innermost scope first; within a scope: MySQL error code > SQLSTATE > class).
    pub(super) fn find_handler(&self, cond: &ConditionInfo) -> Option<(usize, usize, HandlerDecl)> {
        let class = cond.class();
        for (frame_idx, frame) in self.scopes.iter().enumerate().rev() {
            if !frame.handlers_active {
                continue;
            }
            // Priority 1: exact MySQL error code
            for (h_idx, h) in frame.handlers.iter().enumerate() {
                for hc in &h.conditions {
                    let matched = match hc {
                        HandlerCondition::MysqlError(c) => *c == cond.code,
                        HandlerCondition::Named(n) => matches!(
                            self.resolve_named_condition_at(n, frame_idx),
                            Some(ConditionValue::MysqlError(c)) if *c == cond.code
                        ),
                        _ => false,
                    };
                    if matched {
                        return Some((frame_idx, h_idx, h.clone()));
                    }
                }
            }
            // Priority 2: exact SQLSTATE
            for (h_idx, h) in frame.handlers.iter().enumerate() {
                for hc in &h.conditions {
                    let matched = match hc {
                        HandlerCondition::SqlState(s) => s.eq_ignore_ascii_case(&cond.sqlstate),
                        HandlerCondition::Named(n) => matches!(
                            self.resolve_named_condition_at(n, frame_idx),
                            Some(ConditionValue::SqlState(s)) if s.eq_ignore_ascii_case(&cond.sqlstate)
                        ),
                        _ => false,
                    };
                    if matched {
                        return Some((frame_idx, h_idx, h.clone()));
                    }
                }
            }
            // Priority 3: general condition class
            for (h_idx, h) in frame.handlers.iter().enumerate() {
                for hc in &h.conditions {
                    let matched = match hc {
                        HandlerCondition::NotFound => class == ConditionClass::NotFound,
                        HandlerCondition::SqlWarning => class == ConditionClass::Warning,
                        HandlerCondition::SqlException => class == ConditionClass::Exception,
                        _ => false,
                    };
                    if matched {
                        return Some((frame_idx, h_idx, h.clone()));
                    }
                }
            }
        }
        None
    }
}

/// Parse a MySQL column/parameter/return type string into a catalog `ColumnDef`
/// for strict/non-strict coercion.
pub(super) fn parse_routine_column_def(name: &str, type_sql: &str) -> Option<ColumnDef> {
    let escaped = name.replace('`', "``");
    let synthetic = format!("CREATE TABLE __rt (`{escaped}` {type_sql})");
    let stmt = crate::sql::Parser::parse_one(&synthetic).ok()?;
    let sqlparser::ast::Statement::CreateTable(ct) = stmt else {
        return None;
    };
    let col = ct.columns.first()?;
    crate::sql::resolver::convert_column_def_pub(col).ok()
}

/// Coerce a `Datum` to a declared MySQL routine parameter / local / return type.
pub(super) fn coerce_routine_datum(
    val: Datum,
    name: &str,
    type_sql: &str,
    sql_mode: crate::sql::SqlMode,
    session_warnings: &mut crate::sql::DiagnosticsArea,
) -> Result<Datum, QueryError> {
    if val.is_null() {
        return Ok(Datum::Null);
    }
    let Some(col_def) = parse_routine_column_def(name, type_sql) else {
        return Ok(val);
    };
    let ctx = crate::executor::coerce::CoerceContext {
        col_name: name,
        table_name: None,
        row_num: 1,
        sql_mode,
        ignore: false,
    };
    match crate::executor::coerce::coerce_for_column(
        val,
        &col_def.data_type,
        &col_def.type_meta,
        ctx,
    ) {
        Ok(res) => {
            for d in res.diagnostics {
                session_warnings.push(d.level, d.code, d.sqlstate, d.message);
            }
            Ok(res.value)
        }
        Err(e) => {
            let (code, state, msg) = super::executor_error_code_and_state(&e);
            Err(QueryError::new(code, state, msg))
        }
    }
}

/// Parse a `CALL [db.]name[(arg1, arg2, ...)]` statement via the MySQL tokenizer
/// so arbitrary expressions (including subqueries like `CALL p((1) IN (SELECT ...))`)
/// and zero-arg `CALL p` (without parens) are extracted losslessly.
pub(super) fn parse_call_statement(sql: &str) -> Option<Result<(String, Vec<String>), QueryError>> {
    let toks = tokenize_with_byte_spans(sql).ok()?;

    if toks.is_empty() {
        return None;
    }
    let is_call = matches!(
        &toks[0].0,
        Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("CALL")
    );
    if !is_call {
        return None;
    }

    let mut pos = 1usize;
    let first = match toks.get(pos) {
        Some((Token::Word(w), _, _)) => {
            pos += 1;
            w.value.clone()
        }
        _ => {
            return Some(Err(QueryError::new(
                1064,
                "42000",
                "You have an error in your SQL syntax near 'CALL'",
            )));
        }
    };
    let name = if matches!(toks.get(pos), Some((Token::Period, _, _))) {
        pos += 1;
        match toks.get(pos) {
            Some((Token::Word(w), _, _)) => {
                pos += 1;
                format!("{first}.{}", w.value)
            }
            _ => {
                return Some(Err(QueryError::new(
                    1064,
                    "42000",
                    "Expected procedure name after '.'",
                )));
            }
        }
    } else {
        first
    };

    let mut args = Vec::new();
    if matches!(toks.get(pos), Some((Token::LParen, _, _))) {
        pos += 1;
        if matches!(toks.get(pos), Some((Token::RParen, _, _))) {
            pos += 1;
        } else {
            let mut arg_start = pos;
            let mut depth = 0usize;
            loop {
                match toks.get(pos) {
                    None => {
                        return Some(Err(QueryError::new(
                            1064,
                            "42000",
                            "Unclosed '(' in CALL argument list",
                        )));
                    }
                    Some((Token::LParen, _, _)) => {
                        depth += 1;
                        pos += 1;
                    }
                    Some((Token::RParen, _, _)) if depth > 0 => {
                        depth -= 1;
                        pos += 1;
                    }
                    Some((Token::Comma, _, _)) if depth == 0 => {
                        if pos <= arg_start {
                            return Some(Err(QueryError::new(
                                1064,
                                "42000",
                                "Empty argument in CALL",
                            )));
                        }
                        let s = toks[arg_start].1;
                        let e = toks[pos - 1].2;
                        args.push(sql[s..e].trim().to_string());
                        pos += 1;
                        arg_start = pos;
                    }
                    Some((Token::RParen, _, _)) if depth == 0 => {
                        if pos <= arg_start {
                            return Some(Err(QueryError::new(
                                1064,
                                "42000",
                                "Empty argument in CALL",
                            )));
                        }
                        let s = toks[arg_start].1;
                        let e = toks[pos - 1].2;
                        args.push(sql[s..e].trim().to_string());
                        pos += 1;
                        break;
                    }
                    Some(_) => pos += 1,
                }
            }
        }
    }

    // Consume optional trailing ';'
    while matches!(toks.get(pos), Some((Token::SemiColon, _, _))) {
        pos += 1;
    }
    if pos < toks.len() {
        return Some(Err(QueryError::new(
            1064,
            "42000",
            format!("Unexpected tokens after CALL `{name}`"),
        )));
    }
    Some(Ok((name, args)))
}

/// Extract an OUT/INOUT target reference from a CALL argument expression text.
pub(super) fn extract_out_target(arg_sql: &str) -> Option<IntoTarget> {
    let trimmed = arg_sql.trim();
    if let Some(uvar) = crate::sql::parser::user_variable_ref(trimmed) {
        return Some(IntoTarget::UserVar(uvar));
    }
    let toks = tokenize_with_byte_spans(trimmed).ok()?;
    if let [(Token::Word(w), _, _)] = toks.as_slice() {
        if !matches!(w.quote_style, Some('\'') | Some('"')) && !w.value.starts_with('@') {
            return Some(IntoTarget::Local(w.value.to_ascii_lowercase()));
        }
    }
    None
}

/// Parse a routine `SET lhs1 = rhs1, lhs2 = rhs2, ...` statement into raw
/// `(target_text, expr_sql)` pairs if it assigns to local or user variables
/// (returning `None` for `SET TRANSACTION`, `SET NAMES`, `SET CHARACTER SET`,
/// `SET GLOBAL/SESSION/LOCAL ...`, `SET @@...`, or `SET ROLE/PASSWORD`).
pub(super) fn parse_routine_var_set(sql: &str) -> Option<Vec<(String, String)>> {
    let toks = tokenize_with_byte_spans(sql).ok()?;

    if toks.len() < 4 {
        return None;
    }
    let is_set = matches!(
        &toks[0].0,
        Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("SET")
    );
    if !is_set {
        return None;
    }
    // Exclude non-local/user-var SET forms (only when not assigning to a local
    // of that name, e.g. `SET transaction = 1` assigns a local named `transaction`).
    let second_is_assign = matches!(toks.get(2), Some((Token::Eq | Token::Assignment, _, _)))
        || (matches!(toks.get(2), Some((Token::Colon, _, _)))
            && matches!(toks.get(3), Some((Token::Eq, _, _))));
    if let Token::Word(w) = &toks[1].0 {
        if w.quote_style.is_none()
            && (w.value.starts_with("@@")
                || (!second_is_assign
                    && (w.value.eq_ignore_ascii_case("GLOBAL")
                        || w.value.eq_ignore_ascii_case("SESSION")
                        || w.value.eq_ignore_ascii_case("LOCAL")
                        || w.value.eq_ignore_ascii_case("TRANSACTION")
                        || w.value.eq_ignore_ascii_case("NAMES")
                        || w.value.eq_ignore_ascii_case("CHARACTER")
                        || w.value.eq_ignore_ascii_case("CHARSET")
                        || w.value.eq_ignore_ascii_case("PASSWORD")
                        || w.value.eq_ignore_ascii_case("ROLE")
                        || w.value.eq_ignore_ascii_case("DEFAULT"))))
        {
            return None;
        }
    }

    let mut pairs = Vec::new();
    let mut pos = 1usize;
    while pos < toks.len() {
        if matches!(toks[pos].0, Token::SemiColon) {
            break;
        }
        // Parse LHS: `@var`, `@'quoted'`, `` @`quoted` ``, or bare `local_var`
        let lhs_start = toks[pos].1;
        let lhs_end = if matches!(toks[pos].0, Token::AtSign) {
            if pos + 1 >= toks.len() {
                return None;
            }
            pos += 2;
            toks[pos - 1].2
        } else if matches!(&toks[pos].0, Token::Word(w) if !w.value.starts_with("@@")) {
            let end = toks[pos].2;
            pos += 1;
            end
        } else {
            return None;
        };
        // Expect `=` or `:=` (`MySqlDialect` tokenizes `:=` as `Token::Assignment`)
        if matches!(toks.get(pos), Some((Token::Eq | Token::Assignment, _, _))) {
            pos += 1;
        } else if matches!(toks.get(pos), Some((Token::Colon, _, _)))
            && matches!(toks.get(pos + 1), Some((Token::Eq, _, _)))
        {
            pos += 2;
        } else {
            return None;
        }
        // Collect RHS expression until top-level `,` or `;` or EOF
        let rhs_start_idx = pos;
        let mut depth = 0usize;
        let mut case_depth = 0usize;
        while pos < toks.len() {
            if depth == 0
                && case_depth == 0
                && matches!(toks[pos].0, Token::Comma | Token::SemiColon)
            {
                break;
            }
            match &toks[pos].0 {
                Token::LParen => depth += 1,
                Token::RParen => depth = depth.saturating_sub(1),
                Token::Word(w)
                    if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("CASE") =>
                {
                    case_depth += 1;
                }
                Token::Word(w)
                    if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("END") =>
                {
                    case_depth = case_depth.saturating_sub(1);
                }
                _ => {}
            }
            pos += 1;
        }
        if pos <= rhs_start_idx {
            return None;
        }
        let lhs = sql[lhs_start..lhs_end].trim().to_string();
        let rhs = sql[toks[rhs_start_idx].1..toks[pos - 1].2]
            .trim()
            .to_string();
        pairs.push((lhs, rhs));
        if matches!(toks.get(pos), Some((Token::Comma, _, _))) {
            pos += 1;
        }
    }
    if pairs.is_empty() {
        None
    } else {
        Some(pairs)
    }
}

fn default_signal_message(sqlstate: &str) -> String {
    if sqlstate.starts_with("01") {
        "Unhandled user-defined warning condition".to_string()
    } else if sqlstate.starts_with("02") {
        "Unhandled user-defined not found condition".to_string()
    } else {
        "Unhandled user-defined exception condition".to_string()
    }
}

impl QueryEngine {
    /// Unified `CREATE PROCEDURE` / `CREATE FUNCTION` handler backed by the
    /// tokenizer-driven `src/sql/routine.rs` parser.
    pub(super) async fn handle_create_routine(
        &mut self,
        parsed: ParsedCreateRoutine,
    ) -> ProtocolResult<()> {
        let (database, routine_name) = self.routine_name(&parsed.name)?;
        let definer = match self.resolve_and_check_definer(parsed.definer) {
            Ok(d) => d,
            Err(e) => return self.send_authz_error(&e).await,
        };
        let sql_security = parsed
            .sql_security
            .unwrap_or(crate::sql::SqlSecurity::Definer);

        // Check CREATE ROUTINE privilege BEFORE committing or acquiring MDL.
        let auth = match self
            .authorize_requirements(&[RequiredPrivilege::create_routine(&database).into()])
        {
            Ok(a) => a,
            Err(e) => return self.send_authz_error(&e).await,
        };

        // As in MySQL: a body may not create a nested PROCEDURE/FUNCTION/TRIGGER/EVENT (1303).
        if let Some(kind) = crate::sql::routine::contains_nested_routine_create(&parsed.body) {
            return self
                .send_error(
                    1303,
                    "2F003",
                    &format!("Can't create a {kind} from within another stored routine"),
                )
                .await;
        }

        // As in MySQL: a body may not lock or unlock tables (1314).
        if let Some(what) = contains_lock_tables(&parsed.body) {
            let e = lock_tables::not_in_routine(what);
            return self.send_error(e.code, &e.sqlstate, &e.message).await;
        }

        // As in MySQL: RETURN is only allowed in a FUNCTION (1313).
        if parsed.kind == RoutineKind::Procedure && contains_return(&parsed.body) {
            return self
                .send_error(1313, "42000", "RETURN is only allowed in a FUNCTION")
                .await;
        }

        // Holding table locks, no routine may be created (1192).
        if self.session.locked_tables.is_some() {
            let e = lock_tables::locked_or_active();
            return self.send_error(e.code, &e.sqlstate, &e.message).await;
        }

        // Schema change: commit open transaction first.
        if !self.begin_schema_change(&auth, Vec::new()).await? {
            return Ok(());
        }

        // Procedures and functions in a database share their namespace.
        if self
            .catalog
            .read()
            .procedure_exists(&database, &routine_name)
        {
            let kind_str = match parsed.kind {
                RoutineKind::Procedure => "PROCEDURE",
                RoutineKind::Function => "FUNCTION",
            };
            return self
                .send_error(
                    1304,
                    "42000",
                    &format!("{kind_str} {routine_name} already exists"),
                )
                .await;
        }

        let proc_def = ProcedureDef {
            database,
            name: routine_name,
            params: parsed.params,
            body_sql: parsed.body_sql,
            returns_type: parsed.returns_type,
            definer,
            sql_security,
        };

        use crate::catalog::system_tables::procedure_def_to_row;
        let change =
            crate::catalog::store::insert_row(SYSTEM_PROCEDURES, &procedure_def_to_row(&proc_def));
        let changeset = ChangeSet::new_with_changes(vec![change]);
        match self.raft_node.propose_changes(changeset).await {
            Ok(()) => self.send_ok().await,
            Err(e) => {
                self.send_error(
                    codes::ER_UNKNOWN_ERROR,
                    states::GENERAL_ERROR,
                    &format!("Failed to create routine: {e}"),
                )
                .await
            }
        }
    }

    /// Top-level `CALL [db.]name[(args...)]` handler.
    pub(super) async fn handle_call_sql(&mut self, sql: &str) -> ProtocolResult<()> {
        let (proc_name, arg_exprs) = match parse_call_statement(sql) {
            Some(Ok(parsed)) => parsed,
            Some(Err(e)) => return self.send_error(e.code, &e.sqlstate, &e.message).await,
            None => {
                return self
                    .send_error(1064, "42000", "Invalid CALL statement")
                    .await;
            }
        };

        match self.invoke_procedure(&proc_name, &arg_exprs, None).await {
            Ok(affected) => self.send_row_count(OkCommand::Call, affected, 0).await,
            Err(e) => self.send_error(e.code, &e.sqlstate, &e.message).await,
        }
    }

    /// Invoke a stored procedure (top-level or nested inside another routine).
    /// Returns affected rows or a lossless MySQL [`QueryError`].
    pub(super) fn invoke_procedure<'a>(
        &'a mut self,
        raw_name: &'a str,
        arg_exprs: &'a [String],
        mut caller_rt: Option<&'a mut RoutineRuntime>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, QueryError>> + Send + 'a>>
    {
        Box::pin(async move {
            crate::executor::cancel::yield_checkpoint()
                .await
                .map_err(|e| {
                    let (code, state, msg) = super::executor_error_code_and_state(&e);
                    QueryError::new(code, state, msg)
                })?;

            if self.routine_depth >= MAX_ROUTINE_DEPTH {
                return Err(QueryError::new(
                    1456,
                    "HY000",
                    format!(
                        "Recursive limit {MAX_ROUTINE_DEPTH} (as set by the max_sp_recursion_depth variable) was exceeded for routine {raw_name}"
                    ),
                ));
            }

            let (database, proc_name) = self
                .routine_name(raw_name)
                .map_err(|e| protocol_error_to_query_error(&e))?;

            // Check EXECUTE privilege BEFORE revealing whether the routine exists.
            if let Err(err) = self.authorize_requirements(&[RequiredPrivilege::execute_routine(
                RoutineKind::Procedure,
                &database,
                &proc_name,
            )
            .into()])
            {
                return Err(QueryError::new(err.code, err.sql_state, err.message));
            }

            let proc_def = {
                let catalog = self.catalog.read();
                catalog.get_procedure(&database, &proc_name).cloned()
            };
            let Some(proc_def) = proc_def.filter(|d| d.returns_type.is_none()) else {
                return Err(QueryError::new(
                    1305,
                    "42000",
                    format!("PROCEDURE {database}.{proc_name} does not exist"),
                ));
            };

            if arg_exprs.len() != proc_def.params.len() {
                return Err(QueryError::new(
                    1318,
                    "42000",
                    format!(
                        "Incorrect number of arguments for PROCEDURE {database}.{proc_name}; expected {}, got {}",
                        proc_def.params.len(),
                        arg_exprs.len()
                    ),
                ));
            }

            // Evaluate IN / INOUT arguments in the CALLER's database and local scope.
            let mut bound_args: Vec<(String, Datum, String)> =
                Vec::with_capacity(proc_def.params.len());
            let mut out_targets: Vec<(String, Option<IntoTarget>)> = Vec::new();
            for (param, arg_sql) in proc_def.params.iter().zip(arg_exprs.iter()) {
                let pname = param.name.to_ascii_lowercase();
                let target = if param.mode != ParamMode::In {
                    let t = extract_out_target(arg_sql);
                    match &t {
                        None => {
                            return Err(QueryError::new(
                                1414,
                                "42000",
                                format!(
                                    "OUT or INOUT argument for routine {database}.{proc_name} is not a variable"
                                ),
                            ));
                        }
                        Some(IntoTarget::Local(lvar)) => match caller_rt.as_deref() {
                            None => {
                                return Err(QueryError::new(
                                    1414,
                                    "42000",
                                    format!(
                                        "OUT or INOUT argument for routine {database}.{proc_name} is not a variable"
                                    ),
                                ));
                            }
                            Some(crt) if !crt.locals.contains_key(lvar) => {
                                return Err(QueryError::new(
                                    1327,
                                    "42000",
                                    format!("Undeclared variable: {lvar}"),
                                ));
                            }
                            Some(_) => {}
                        },
                        Some(IntoTarget::UserVar(_)) => {}
                    }
                    t
                } else {
                    None
                };

                let raw_val = match param.mode {
                    ParamMode::Out => Datum::Null,
                    ParamMode::In | ParamMode::InOut => {
                        self.eval_expr_in_scope(arg_sql, caller_rt.as_deref())
                            .await?
                    }
                };
                let coerced = if param.mode == ParamMode::Out {
                    Datum::Null
                } else {
                    coerce_routine_datum(
                        raw_val,
                        &pname,
                        &param.data_type,
                        self.session.sql_mode(),
                        self.session.diagnostics_mut(),
                    )?
                };
                bound_args.push((pname.clone(), coerced, param.data_type.clone()));
                if param.mode != ParamMode::In {
                    out_targets.push((pname, target));
                }
            }

            // Parse body AST
            let body = parse_routine_body(&proc_def.body_sql)
                .map_err(|e| QueryError::new(e.code, e.sqlstate, e.message))?;

            // Push DEFINER security context if needed (1449 if missing)
            let pushed_definer = if proc_def.sql_security == crate::sql::SqlSecurity::Definer {
                if let Err(err) = self
                    .session
                    .push_definer_context(&self.acl_store, &proc_def.definer)
                {
                    return Err(QueryError::new(err.code, err.sql_state, err.message));
                }
                true
            } else {
                false
            };

            let prev_db = self.session.database.clone();
            let prev_locals = self.routine_locals.take();
            self.session.set_database(Some(database.clone()));
            self.routine_depth += 1;

            let mut rt = RoutineRuntime::new(RoutineKind::Procedure, database, proc_name);
            for (pname, val, ptype) in bound_args {
                rt.locals.insert(pname.clone(), val);
                rt.local_types.insert(pname, ptype);
            }

            let exec_res = self.exec_routine_stmt(&body, &mut rt).await;

            self.routine_depth -= 1;
            self.session.set_database(prev_db);
            self.routine_locals = prev_locals;
            if pushed_definer {
                self.session.pop_security_context();
            }

            exec_res?;

            // Propagate OUT / INOUT parameters back to caller @vars or caller locals
            for (pname, target) in out_targets {
                let val = rt.locals.get(&pname).cloned().unwrap_or(Datum::Null);
                match target {
                    Some(IntoTarget::UserVar(uvar)) => {
                        self.session.set_user_variable(&uvar, val);
                    }
                    Some(IntoTarget::Local(lvar)) => {
                        if let Some(ref mut crt) = caller_rt {
                            let coerced = if let Some(ty) = crt.local_types.get(&lvar) {
                                coerce_routine_datum(
                                    val,
                                    &lvar,
                                    ty,
                                    self.session.sql_mode(),
                                    self.session.diagnostics_mut(),
                                )?
                            } else {
                                val
                            };
                            crt.locals.insert(lvar, coerced);
                        }
                    }
                    None => {}
                }
            }

            Ok(rt.rows_affected)
        })
    }

    /// Evaluate a SQL expression string inside the current routine scope
    /// (with a fast path for bare locals, `@user_vars`, and simple literals,
    /// falling back to the full SQL pipeline so subqueries, functions, and
    /// all MySQL operators work identically to top-level SQL).
    async fn eval_expr_in_scope(
        &mut self,
        expr_sql: &str,
        rt: Option<&RoutineRuntime>,
    ) -> Result<Datum, QueryError> {
        let trimmed = expr_sql.trim();
        if trimmed.eq_ignore_ascii_case("NULL") {
            return Ok(Datum::Null);
        }
        if trimmed.eq_ignore_ascii_case("TRUE") {
            return Ok(Datum::Bool(true));
        }
        if trimmed.eq_ignore_ascii_case("FALSE") {
            return Ok(Datum::Bool(false));
        }
        if let Ok(i) = trimmed.parse::<i64>() {
            return Ok(Datum::Int(i));
        }
        // Fast path for bare `@user_var`
        if let Some(uvar) = crate::sql::parser::user_variable_ref(trimmed) {
            return Ok(self
                .session
                .user_variables()
                .read()
                .get(&uvar)
                .cloned()
                .unwrap_or(Datum::Null));
        }
        // Fast path for bare routine local variable
        if let Some(rt) = rt {
            if !trimmed.is_empty()
                && trimmed
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                if let Some(v) = rt.locals.get(&trimmed.to_ascii_lowercase()) {
                    return Ok(v.clone());
                }
            }
        }

        // Full SQL pipeline evaluation with `routine_locals` bound in Resolver
        let prev_locals = self.routine_locals.take();
        if let Some(rt) = rt {
            self.routine_locals = Some(rt.locals.clone());
        }
        let select_sql = format!("SELECT ({trimmed})");
        let res = self.execute_select_buffered_typed(&select_sql).await;
        self.routine_locals = prev_locals;

        let (_, rows) = res?;
        Ok(rows
            .first()
            .and_then(|r| r.get_opt(0))
            .cloned()
            .unwrap_or(Datum::Null))
    }

    /// Execute a single `RoutineStmt`, catching and dispatching SQL conditions
    /// through the lexical handler stack.
    pub(super) fn exec_routine_stmt<'a>(
        &'a mut self,
        stmt: &'a RoutineStmt,
        rt: &'a mut RoutineRuntime,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<RoutineFlow, QueryError>> + Send + 'a>,
    > {
        Box::pin(async move {
            match stmt {
                RoutineStmt::Block(block) => self.exec_routine_block(block, rt).await,

                RoutineStmt::If {
                    branches,
                    else_stmts,
                } => {
                    for (cond_sql, stmts) in branches {
                        let cond_val = match self.eval_expr_in_scope(cond_sql, Some(rt)).await {
                            Ok(v) => v,
                            Err(e) => {
                                return self
                                    .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                    .await;
                            }
                        };
                        if datum_is_true(&cond_val) {
                            return self.exec_stmt_list(stmts, rt).await;
                        }
                    }
                    self.exec_stmt_list(else_stmts, rt).await
                }

                RoutineStmt::Case {
                    operand_sql,
                    whens,
                    else_stmts,
                } => {
                    let op_val = if let Some(op_sql) = operand_sql {
                        match self.eval_expr_in_scope(op_sql, Some(rt)).await {
                            Ok(v) => Some(v),
                            Err(e) => {
                                return self
                                    .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                    .await;
                            }
                        }
                    } else {
                        None
                    };
                    for (when_sql, stmts) in whens {
                        let matched = if let Some(ref lhs) = op_val {
                            let rhs = match self.eval_expr_in_scope(when_sql, Some(rt)).await {
                                Ok(v) => v,
                                Err(e) => {
                                    return self
                                        .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                        .await;
                                }
                            };
                            !lhs.is_null()
                                && !rhs.is_null()
                                && lhs.sql_eq(&rhs, self.session.collation_connection)
                        } else {
                            let v = match self.eval_expr_in_scope(when_sql, Some(rt)).await {
                                Ok(v) => v,
                                Err(e) => {
                                    return self
                                        .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                        .await;
                                }
                            };
                            datum_is_true(&v)
                        };
                        if matched {
                            return self.exec_stmt_list(stmts, rt).await;
                        }
                    }
                    if !else_stmts.is_empty() {
                        return self.exec_stmt_list(else_stmts, rt).await;
                    }
                    // MySQL 8.0: CASE statement with no matching WHEN and no ELSE raises 1339 (20000)
                    let cond = ConditionInfo {
                        code: 1339,
                        sqlstate: "20000".to_string(),
                        message: "Case not found for CASE statement".to_string(),
                    };
                    self.dispatch_condition(cond, rt).await
                }

                RoutineStmt::While {
                    label,
                    cond_sql,
                    stmts,
                } => {
                    loop {
                        rt.iteration_count += 1;
                        crate::executor::cancel::yield_checkpoint()
                            .await
                            .map_err(|e| {
                                let (code, state, msg) = super::executor_error_code_and_state(&e);
                                QueryError::new(code, state, msg)
                            })?;
                        if rt.iteration_count > MAX_LOOP_ITERATIONS {
                            return Err(QueryError::new(
                                1456,
                                states::GENERAL_ERROR,
                                "Routine WHILE loop exceeded maximum iterations (100000)",
                            ));
                        }
                        let cond_val = match self.eval_expr_in_scope(cond_sql, Some(rt)).await {
                            Ok(v) => v,
                            Err(e) => {
                                return self
                                    .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                    .await;
                            }
                        };
                        if !datum_is_true(&cond_val) {
                            break;
                        }
                        match self.exec_stmt_list(stmts, rt).await? {
                            RoutineFlow::Continue => {}
                            RoutineFlow::Iterate(lbl) if label.as_deref() == Some(lbl.as_str()) => {
                                continue;
                            }
                            RoutineFlow::Leave(lbl) if label.as_deref() == Some(lbl.as_str()) => {
                                break;
                            }
                            other => return Ok(other),
                        }
                    }
                    Ok(RoutineFlow::Continue)
                }

                RoutineStmt::Loop { label, stmts } => {
                    loop {
                        rt.iteration_count += 1;
                        crate::executor::cancel::yield_checkpoint()
                            .await
                            .map_err(|e| {
                                let (code, state, msg) = super::executor_error_code_and_state(&e);
                                QueryError::new(code, state, msg)
                            })?;
                        if rt.iteration_count > MAX_LOOP_ITERATIONS {
                            return Err(QueryError::new(
                                1456,
                                states::GENERAL_ERROR,
                                "Routine LOOP exceeded maximum iterations (100000)",
                            ));
                        }
                        match self.exec_stmt_list(stmts, rt).await? {
                            RoutineFlow::Continue => {}
                            RoutineFlow::Iterate(lbl) if label.as_deref() == Some(lbl.as_str()) => {
                                continue;
                            }
                            RoutineFlow::Leave(lbl) if label.as_deref() == Some(lbl.as_str()) => {
                                break;
                            }
                            other => return Ok(other),
                        }
                    }
                    Ok(RoutineFlow::Continue)
                }

                RoutineStmt::Repeat {
                    label,
                    stmts,
                    until_sql,
                } => {
                    loop {
                        rt.iteration_count += 1;
                        crate::executor::cancel::yield_checkpoint()
                            .await
                            .map_err(|e| {
                                let (code, state, msg) = super::executor_error_code_and_state(&e);
                                QueryError::new(code, state, msg)
                            })?;
                        if rt.iteration_count > MAX_LOOP_ITERATIONS {
                            return Err(QueryError::new(
                                1456,
                                states::GENERAL_ERROR,
                                "Routine REPEAT loop exceeded maximum iterations (100000)",
                            ));
                        }
                        match self.exec_stmt_list(stmts, rt).await? {
                            RoutineFlow::Continue => {}
                            RoutineFlow::Iterate(lbl) if label.as_deref() == Some(lbl.as_str()) => {
                                // ITERATE jumps straight to the UNTIL test in MySQL REPEAT
                            }
                            RoutineFlow::Leave(lbl) if label.as_deref() == Some(lbl.as_str()) => {
                                break;
                            }
                            other => return Ok(other),
                        }
                        let done_val = match self.eval_expr_in_scope(until_sql, Some(rt)).await {
                            Ok(v) => v,
                            Err(e) => {
                                return self
                                    .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                    .await;
                            }
                        };
                        if datum_is_true(&done_val) {
                            break;
                        }
                    }
                    Ok(RoutineFlow::Continue)
                }

                RoutineStmt::Leave { label } => Ok(RoutineFlow::Leave(label.clone())),
                RoutineStmt::Iterate { label } => Ok(RoutineFlow::Iterate(label.clone())),

                RoutineStmt::Return { expr_sql } => {
                    if rt.kind != RoutineKind::Function {
                        return Err(QueryError::new(
                            1313,
                            "42000",
                            "RETURN is only allowed in a FUNCTION",
                        ));
                    }
                    let val = if let Some(sql) = expr_sql {
                        match self.eval_expr_in_scope(sql, Some(rt)).await {
                            Ok(v) => Some(v),
                            Err(e) => {
                                return self
                                    .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                    .await;
                            }
                        }
                    } else {
                        None
                    };
                    Ok(RoutineFlow::Return(val))
                }

                RoutineStmt::Signal { target, items } => {
                    let cond = match self.build_signal_condition(Some(target), items, rt).await {
                        Ok(c) => c,
                        Err(e) => {
                            return self
                                .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                .await;
                        }
                    };
                    self.dispatch_signal(cond, rt).await
                }

                RoutineStmt::Resignal { target, items } => {
                    let Some(active) = rt.active_conditions.last().cloned() else {
                        return self
                            .dispatch_condition(
                                ConditionInfo {
                                    code: 1645,
                                    sqlstate: "0K000".to_string(),
                                    message: "RESIGNAL when handler not active".to_string(),
                                },
                                rt,
                            )
                            .await;
                    };
                    let cond = match self
                        .apply_resignal_overrides(active, target.as_ref(), items, rt)
                        .await
                    {
                        Ok(c) => c,
                        Err(e) => {
                            return self
                                .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                .await;
                        }
                    };
                    self.dispatch_signal(cond, rt).await
                }

                RoutineStmt::OpenCursor { name } => {
                    let query_sql = match rt.cursors.get(name) {
                        Some(CursorState::Declared { query_sql }) => query_sql.clone(),
                        Some(CursorState::Closed) => {
                            // Re-opening a closed cursor requires its original query_sql;
                            // if closed, we store Declared on close (see CloseCursor below).
                            return self
                                .dispatch_condition(
                                    ConditionInfo {
                                        code: 1324,
                                        sqlstate: "42000".to_string(),
                                        message: format!("Undefined CURSOR: {name}"),
                                    },
                                    rt,
                                )
                                .await;
                        }
                        Some(CursorState::Open { .. }) => {
                            return self
                                .dispatch_condition(
                                    ConditionInfo {
                                        code: 1325,
                                        sqlstate: "24000".to_string(),
                                        message: "Cursor is already open".to_string(),
                                    },
                                    rt,
                                )
                                .await;
                        }
                        None => {
                            return self
                                .dispatch_condition(
                                    ConditionInfo {
                                        code: 1324,
                                        sqlstate: "42000".to_string(),
                                        message: format!("Undefined CURSOR: {name}"),
                                    },
                                    rt,
                                )
                                .await;
                        }
                    };

                    let prev_locals = self.routine_locals.replace(rt.locals.clone());
                    let res = self.execute_select_buffered_typed(&query_sql).await;
                    self.routine_locals = prev_locals;

                    match res {
                        Ok((_, rows)) => {
                            rt.cursors.insert(
                                name.clone(),
                                CursorState::Open {
                                    query_sql,
                                    rows,
                                    position: 0,
                                },
                            );
                            Ok(RoutineFlow::Continue)
                        }
                        Err(e) => {
                            self.dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                .await
                        }
                    }
                }

                RoutineStmt::Fetch { cursor, targets } => {
                    let next_row: Result<Option<Row>, ConditionInfo> =
                        match rt.cursors.get_mut(cursor) {
                            Some(CursorState::Open { rows, position, .. }) => {
                                if *position < rows.len() {
                                    let row = rows[*position].clone();
                                    *position += 1;
                                    Ok(Some(row))
                                } else {
                                    Ok(None)
                                }
                            }
                            Some(CursorState::Declared { .. } | CursorState::Closed) => {
                                Err(ConditionInfo {
                                    code: 1326,
                                    sqlstate: "24000".to_string(),
                                    message: "Cursor is not open".to_string(),
                                })
                            }
                            None => Err(ConditionInfo {
                                code: 1324,
                                sqlstate: "42000".to_string(),
                                message: format!("Undefined CURSOR: {cursor}"),
                            }),
                        };

                    match next_row {
                        Ok(Some(row)) => {
                            if row.len() != targets.len() {
                                return self
                                    .dispatch_condition(
                                        ConditionInfo {
                                            code: 1328,
                                            sqlstate: "HY000".to_string(),
                                            message: "Incorrect number of FETCH variables"
                                                .to_string(),
                                        },
                                        rt,
                                    )
                                    .await;
                            }
                            for (i, target) in targets.iter().enumerate() {
                                let val = row.get_opt(i).cloned().unwrap_or(Datum::Null);
                                if let Err(e) = self.assign_into_target(target, val, rt) {
                                    return self
                                        .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                        .await;
                                }
                            }
                            Ok(RoutineFlow::Continue)
                        }
                        Ok(None) => {
                            self.dispatch_condition(ConditionInfo::not_found(), rt)
                                .await
                        }
                        Err(cond) => self.dispatch_condition(cond, rt).await,
                    }
                }

                RoutineStmt::CloseCursor { name } => {
                    let close_res = match rt.cursors.get(name) {
                        Some(CursorState::Open { query_sql, .. }) => {
                            let q = query_sql.clone();
                            rt.cursors
                                .insert(name.clone(), CursorState::Declared { query_sql: q });
                            Ok(())
                        }
                        Some(CursorState::Declared { .. } | CursorState::Closed) => {
                            Err(ConditionInfo {
                                code: 1326,
                                sqlstate: "24000".to_string(),
                                message: "Cursor is not open".to_string(),
                            })
                        }
                        None => Err(ConditionInfo {
                            code: 1324,
                            sqlstate: "42000".to_string(),
                            message: format!("Undefined CURSOR: {name}"),
                        }),
                    };
                    match close_res {
                        Ok(()) => Ok(RoutineFlow::Continue),
                        Err(cond) => self.dispatch_condition(cond, rt).await,
                    }
                }

                RoutineStmt::SelectInto {
                    select_sql,
                    targets,
                } => {
                    let prev_locals = self.routine_locals.replace(rt.locals.clone());
                    let diag_snap = self.session.diagnostics.snapshot();
                    let res = self
                        .execute_select_into(select_sql, targets, true, Some(&rt.local_types))
                        .await;
                    if let Some(updated) = self.routine_locals.take() {
                        rt.locals = updated;
                    }
                    self.routine_locals = prev_locals;

                    match res {
                        Ok(true) => Ok(RoutineFlow::Continue),
                        Ok(false) => {
                            // 0 rows -> NOT FOUND (SQLSTATE 02000). If a handler catches it,
                            // roll back the 1329 warning added by execute_select_into.
                            let handled = rt.find_handler(&ConditionInfo::not_found()).is_some();
                            if handled {
                                self.session.diagnostics_mut().restore_snapshot(diag_snap);
                            }
                            self.dispatch_condition(ConditionInfo::not_found(), rt)
                                .await
                        }
                        Err(e) => {
                            self.dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                .await
                        }
                    }
                }

                RoutineStmt::Sql(sql) => self.exec_routine_leaf_sql(sql, rt).await,
            }
        })
    }

    async fn exec_routine_block(
        &mut self,
        block: &RoutineBlock,
        rt: &mut RoutineRuntime,
    ) -> Result<RoutineFlow, QueryError> {
        let block_id = rt.next_block_id;
        rt.next_block_id += 1;

        let mut saved_vars = Vec::new();
        for decl in &block.vars {
            let default_val = if let Some(ref dsql) = decl.default_sql {
                match self.eval_expr_in_scope(dsql, Some(rt)).await {
                    Ok(v) => v,
                    Err(e) => {
                        // Restore already-pushed vars before propagating
                        for (name, prev_v, prev_t) in saved_vars.into_iter().rev() {
                            restore_local(
                                &mut rt.locals,
                                &mut rt.local_types,
                                name,
                                prev_v,
                                prev_t,
                            );
                        }
                        return self
                            .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                            .await;
                    }
                }
            } else {
                Datum::Null
            };

            for name in &decl.names {
                let coerced = match coerce_routine_datum(
                    default_val.clone(),
                    name,
                    &decl.data_type,
                    self.session.sql_mode(),
                    self.session.diagnostics_mut(),
                ) {
                    Ok(v) => v,
                    Err(e) => {
                        for (n, pv, pt) in saved_vars.into_iter().rev() {
                            restore_local(&mut rt.locals, &mut rt.local_types, n, pv, pt);
                        }
                        return self
                            .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                            .await;
                    }
                };
                let prev_v = rt.locals.insert(name.clone(), coerced);
                let prev_t = rt.local_types.insert(name.clone(), decl.data_type.clone());
                saved_vars.push((name.clone(), prev_v, prev_t));
            }
        }

        let mut conditions = HashMap::new();
        for c in &block.conditions {
            conditions.insert(c.name.clone(), c.value.clone());
        }

        let mut saved_cursors = Vec::new();
        for cur in &block.cursors {
            let prev = rt.cursors.insert(
                cur.name.clone(),
                CursorState::Declared {
                    query_sql: cur.query_sql.clone(),
                },
            );
            saved_cursors.push((cur.name.clone(), prev));
        }

        rt.scopes.push(RoutineScopeFrame {
            block_id,
            saved_vars,
            conditions,
            saved_cursors,
            handlers: block.handlers.clone(),
            handlers_active: true,
        });

        let body_res = self.exec_stmt_list(&block.stmts, rt).await;

        // Pop scope frame and restore shadowed locals & cursors
        if let Some(frame) = rt.scopes.pop() {
            for (name, prev_v, prev_t) in frame.saved_vars.into_iter().rev() {
                restore_local(&mut rt.locals, &mut rt.local_types, name, prev_v, prev_t);
            }
            for (cname, prev_c) in frame.saved_cursors.into_iter().rev() {
                match prev_c {
                    Some(c) => {
                        rt.cursors.insert(cname, c);
                    }
                    None => {
                        rt.cursors.remove(&cname);
                    }
                }
            }
        }

        match body_res? {
            RoutineFlow::ExitBlock(id) if id == block_id => Ok(RoutineFlow::Continue),
            RoutineFlow::Leave(lbl) if block.label.as_deref() == Some(lbl.as_str()) => {
                Ok(RoutineFlow::Continue)
            }
            other => Ok(other),
        }
    }

    async fn exec_stmt_list(
        &mut self,
        stmts: &[RoutineStmt],
        rt: &mut RoutineRuntime,
    ) -> Result<RoutineFlow, QueryError> {
        for s in stmts {
            match self.exec_routine_stmt(s, rt).await? {
                RoutineFlow::Continue => {}
                other => return Ok(other),
            }
        }
        Ok(RoutineFlow::Continue)
    }

    fn assign_into_target(
        &mut self,
        target: &IntoTarget,
        val: Datum,
        rt: &mut RoutineRuntime,
    ) -> Result<(), QueryError> {
        match target {
            IntoTarget::UserVar(uvar) => {
                self.session.set_user_variable(uvar, val);
                Ok(())
            }
            IntoTarget::Local(lvar) => {
                if !rt.locals.contains_key(lvar) {
                    return Err(QueryError::new(
                        1327,
                        "42000",
                        format!("Undeclared variable: {lvar}"),
                    ));
                }
                let coerced = if let Some(ty) = rt.local_types.get(lvar) {
                    coerce_routine_datum(
                        val,
                        lvar,
                        ty,
                        self.session.sql_mode(),
                        self.session.diagnostics_mut(),
                    )?
                } else {
                    val
                };
                rt.locals.insert(lvar.clone(), coerced);
                Ok(())
            }
        }
    }

    async fn build_signal_condition(
        &mut self,
        target: Option<&SignalTarget>,
        items: &[(SignalItem, String)],
        rt: &mut RoutineRuntime,
    ) -> Result<ConditionInfo, QueryError> {
        let mut cond = match target {
            Some(SignalTarget::SqlState(state)) => {
                let code = if state.starts_with("01") {
                    1642
                } else if state.starts_with("02") {
                    1643
                } else {
                    1644
                };
                ConditionInfo {
                    code,
                    sqlstate: state.clone(),
                    message: default_signal_message(state),
                }
            }
            Some(SignalTarget::ConditionName(name)) => match rt.resolve_named_condition(name) {
                Some(ConditionValue::SqlState(state)) => {
                    let code = if state.starts_with("01") {
                        1642
                    } else if state.starts_with("02") {
                        1643
                    } else {
                        1644
                    };
                    ConditionInfo {
                        code,
                        sqlstate: state.clone(),
                        message: default_signal_message(state),
                    }
                }
                Some(ConditionValue::MysqlError(code)) => ConditionInfo {
                    code: *code,
                    sqlstate: "HY000".to_string(),
                    message: format!("Error {code}"),
                },
                None => {
                    return Err(QueryError::new(
                        1319,
                        "42000",
                        format!("Undefined CONDITION: {name}"),
                    ));
                }
            },
            None => unreachable!("SIGNAL always carries a target"),
        };
        self.apply_signal_items(&mut cond, items, rt).await?;
        Ok(cond)
    }

    async fn apply_resignal_overrides(
        &mut self,
        mut cond: ConditionInfo,
        target: Option<&SignalTarget>,
        items: &[(SignalItem, String)],
        rt: &mut RoutineRuntime,
    ) -> Result<ConditionInfo, QueryError> {
        if let Some(t) = target {
            cond = self.build_signal_condition(Some(t), &[], rt).await?;
        }
        self.apply_signal_items(&mut cond, items, rt).await?;
        Ok(cond)
    }

    async fn apply_signal_items(
        &mut self,
        cond: &mut ConditionInfo,
        items: &[(SignalItem, String)],
        rt: &mut RoutineRuntime,
    ) -> Result<(), QueryError> {
        for (item, expr_sql) in items {
            let val = self.eval_expr_in_scope(expr_sql, Some(rt)).await?;
            match item {
                SignalItem::MessageText => {
                    let s = val.to_display_string();
                    cond.message = s.chars().take(128).collect();
                }
                SignalItem::MysqlErrno => {
                    let Some(n) = val.as_int().filter(|&v| (1..=65535).contains(&v)) else {
                        return Err(QueryError::new(
                            1647,
                            "HY000",
                            "Data truncated for condition item 'MYSQL_ERRNO'",
                        ));
                    };
                    cond.code = n as u16;
                }
                _ => {
                    // Other SQL/PSM condition items evaluated for side effects / errors.
                }
            }
        }
        Ok(())
    }

    async fn dispatch_signal(
        &mut self,
        cond: ConditionInfo,
        rt: &mut RoutineRuntime,
    ) -> Result<RoutineFlow, QueryError> {
        if cond.class() == ConditionClass::Warning {
            if rt.find_handler(&cond).is_some() {
                return self.dispatch_condition(cond, rt).await;
            }
            self.session.add_warning("Warning", cond.code, cond.message);
            return Ok(RoutineFlow::Continue);
        }
        self.dispatch_condition(cond, rt).await
    }

    /// Dispatch a raised condition against the lexical handler stack.
    /// If a handler matches, executes its body (with that frame's handlers masked
    /// to prevent self-recursion) and returns `Continue` or `ExitBlock(block_id)`.
    /// Otherwise propagates the lossless `QueryError`.
    async fn dispatch_condition(
        &mut self,
        cond: ConditionInfo,
        rt: &mut RoutineRuntime,
    ) -> Result<RoutineFlow, QueryError> {
        // Never allow SQLEXCEPTION handlers to swallow KILL QUERY (1317) or deadlock (1213).
        if cond.code == 1317 || cond.code == 1213 {
            return Err(cond.into_query_error());
        }
        let Some((frame_idx, _h_idx, handler)) = rt.find_handler(&cond) else {
            return Err(cond.into_query_error());
        };
        let target_block_id = rt.scopes[frame_idx].block_id;

        // Mask handlers at `frame_idx..` while the handler body executes
        let prev_active: Vec<bool> = rt.scopes[frame_idx..]
            .iter()
            .map(|f| f.handlers_active)
            .collect();
        for f in &mut rt.scopes[frame_idx..] {
            f.handlers_active = false;
        }
        rt.active_conditions.push(cond);

        let handler_res = self.exec_routine_stmt(&handler.body, rt).await;

        rt.active_conditions.pop();
        for (f, was_active) in rt.scopes[frame_idx..].iter_mut().zip(prev_active) {
            f.handlers_active = was_active;
        }

        match handler_res? {
            RoutineFlow::Continue => match handler.action {
                HandlerAction::Continue => Ok(RoutineFlow::Continue),
                HandlerAction::Exit => Ok(RoutineFlow::ExitBlock(target_block_id)),
            },
            other => Ok(other),
        }
    }

    /// Execute a leaf SQL statement inside a routine (`SET`, `CALL`, `SELECT`,
    /// `SHOW`, DML, DDL, transaction/savepoint, etc.) with lossless error
    /// dispatch through the handler stack.
    async fn exec_routine_leaf_sql(
        &mut self,
        sql: &str,
        rt: &mut RoutineRuntime,
    ) -> Result<RoutineFlow, QueryError> {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return Ok(RoutineFlow::Continue);
        }

        // 1. Nested CALL
        if let Some(parsed_call) = parse_call_statement(trimmed) {
            let call_res = match parsed_call {
                Ok((proc_name, arg_exprs)) => {
                    self.invoke_procedure(&proc_name, &arg_exprs, Some(rt))
                        .await
                }
                Err(e) => Err(e),
            };
            return match call_res {
                Ok(affected) => {
                    rt.rows_affected += affected;
                    Ok(RoutineFlow::Continue)
                }
                Err(e) => {
                    self.dispatch_condition(ConditionInfo::from_query_error(e), rt)
                        .await
                }
            };
        }

        // 2. Routine `SET local = expr, @user_var = expr, ...`
        if let Some(assignments) = parse_routine_var_set(trimmed) {
            // Only intercept as routine variable assignment if every LHS is either
            // `@user_var` or an in-scope routine local (otherwise fall through to
            // system-variable `SET` handling in `execute_sql_silent_typed`).
            let all_local_or_uvar = assignments.iter().all(|(lhs, _)| {
                lhs.starts_with('@')
                    || rt
                        .locals
                        .contains_key(&lhs.trim_matches('`').to_ascii_lowercase())
            });
            if all_local_or_uvar {
                for (lhs, rhs_sql) in assignments {
                    let val = match self.eval_expr_in_scope(&rhs_sql, Some(rt)).await {
                        Ok(v) => v,
                        Err(e) => {
                            return self
                                .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                                .await;
                        }
                    };
                    let target = if let Some(uvar) = crate::sql::parser::user_variable_ref(&lhs) {
                        IntoTarget::UserVar(uvar)
                    } else {
                        IntoTarget::Local(lhs.trim_matches('`').to_ascii_lowercase())
                    };
                    if let Err(e) = self.assign_into_target(&target, val, rt) {
                        return self
                            .dispatch_condition(ConditionInfo::from_query_error(e), rt)
                            .await;
                    }
                }
                return Ok(RoutineFlow::Continue);
            }
        }

        // 3. `SELECT` / `WITH` / `(SELECT ...)` / `SHOW` / `DO` classification
        // using tokenizer spans so leading comments, newlines, tabs, and
        // parenthesized set queries are handled accurately.
        let lead_toks = tokenize_with_byte_spans(trimmed).ok();
        let lead_kind = lead_toks
            .as_deref()
            .and_then(|ts| ts.first())
            .map(|(t, _, end)| match t {
                Token::LParen => ("(", *end),
                Token::Word(w) if w.quote_style.is_none() => {
                    if w.value.eq_ignore_ascii_case("SELECT") {
                        ("SELECT", *end)
                    } else if w.value.eq_ignore_ascii_case("WITH") {
                        ("WITH", *end)
                    } else if w.value.eq_ignore_ascii_case("SHOW") {
                        ("SHOW", *end)
                    } else if w.value.eq_ignore_ascii_case("DO") {
                        ("DO", *end)
                    } else {
                        ("", *end)
                    }
                }
                _ => ("", *end),
            });

        if matches!(lead_kind, Some(("SELECT" | "WITH" | "SHOW" | "(", _))) {
            let accepts_multi = if self.in_prepared_call {
                self.out.accepts_ps_multiple_results()
            } else {
                self.out.accepts_multiple_results()
            };
            if !accepts_multi {
                return self
                    .dispatch_condition(
                        ConditionInfo {
                            code: 1312,
                            sqlstate: "0A000".to_string(),
                            message: format!(
                                "PROCEDURE {}.{} can't return a result set in the given context",
                                rt.routine_db, rt.routine_name
                            ),
                        },
                        rt,
                    )
                    .await;
            }
            if matches!(lead_kind, Some(("SHOW", _))) {
                let prev_locals = self.routine_locals.replace(rt.locals.clone());
                let show_res = self.try_handle_show_command(trimmed).await;
                self.routine_locals = prev_locals;
                return match show_res {
                    Ok(Some(())) => Ok(RoutineFlow::Continue),
                    Ok(None) => Ok(RoutineFlow::Continue),
                    Err(e) => {
                        self.dispatch_condition(
                            ConditionInfo::from_query_error(protocol_error_to_query_error(&e)),
                            rt,
                        )
                        .await
                    }
                };
            }
            let prev_locals = self.routine_locals.replace(rt.locals.clone());
            let sel_res = self.execute_select_buffered_typed(trimmed).await;
            self.routine_locals = prev_locals;
            return match sel_res {
                Ok((columns, rows)) => {
                    self.send_collected_result_set(&columns, rows)
                        .await
                        .map_err(|e| protocol_error_to_query_error(&e))?;
                    Ok(RoutineFlow::Continue)
                }
                Err(e) => {
                    self.dispatch_condition(ConditionInfo::from_query_error(e), rt)
                        .await
                }
            };
        }

        // 4. All other SQL (DO, DML, DDL, transaction/savepoint, SET sysvar, etc.)
        if let Some(("DO", do_end)) = lead_kind {
            let expr_list = trimmed[do_end..].trim().trim_end_matches(';').trim();
            if expr_list.is_empty() {
                return self
                    .dispatch_condition(
                        ConditionInfo {
                            code: 1064,
                            sqlstate: "42000".to_string(),
                            message: "You have an error in your SQL syntax near ''".to_string(),
                        },
                        rt,
                    )
                    .await;
            }
            let select_sql = format!("SELECT {expr_list}");
            let prev_locals = self.routine_locals.replace(rt.locals.clone());
            let do_res = self.execute_select_buffered_typed(&select_sql).await;
            self.routine_locals = prev_locals;
            return match do_res {
                Ok(_) => Ok(RoutineFlow::Continue),
                Err(e) => {
                    self.dispatch_condition(ConditionInfo::from_query_error(e), rt)
                        .await
                }
            };
        }

        let prev_locals = self.routine_locals.replace(rt.locals.clone());
        let exec_res = self.execute_sql_silent_typed(trimmed).await;
        self.routine_locals = prev_locals;

        match exec_res {
            Ok(affected) => {
                rt.rows_affected += affected;
                Ok(RoutineFlow::Continue)
            }
            Err(e) => {
                // Deadlock already rolled back the open transaction inside execute_sql_silent_typed
                self.dispatch_condition(ConditionInfo::from_query_error(e), rt)
                    .await
            }
        }
    }
}

pub(super) fn restore_local(
    locals: &mut HashMap<String, Datum>,
    local_types: &mut HashMap<String, String>,
    name: String,
    prev_v: Option<Datum>,
    prev_t: Option<String>,
) {
    match prev_v {
        Some(v) => {
            locals.insert(name.clone(), v);
        }
        None => {
            locals.remove(&name);
        }
    }
    match prev_t {
        Some(t) => {
            local_types.insert(name, t);
        }
        None => {
            local_types.remove(&name);
        }
    }
}
