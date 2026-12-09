//! Tokenizer-driven parser and typed AST for MySQL stored routines, compound
//! trigger bodies, and multi-variable `SELECT ... INTO`.
//!
//! Replaces string splitting (`normalize_declare_stmts`) and regex rewrites
//! (`FETCH`, `INTO`, `CREATE FUNCTION`) with a single lossless token-stream
//! parser over `sqlparser::tokenizer::Tokenizer` (`MySqlDialect`). Because the
//! tokenizer respects string literals, escapes, backticks, and SQL comments,
//! semicolons and keywords inside strings or comments never break parsing.

use sqlparser::dialect::MySqlDialect;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::catalog::{ParamMode, ProcedureParam};
use crate::sql::acl_stmt::{extract_definer_and_security, AccountRef};
use crate::sql::parser::user_variable_key;
use crate::sql::{RoutineKind, SqlSecurity};

/// Structured parse error carrying exact MySQL error code and SQLSTATE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutineParseError {
    pub code: u16,
    pub sqlstate: &'static str,
    pub message: String,
}

impl RoutineParseError {
    pub fn syntax(msg: impl Into<String>) -> Self {
        Self {
            code: 1064,
            sqlstate: "42000",
            message: msg.into(),
        }
    }

    pub fn mysql(code: u16, sqlstate: &'static str, msg: impl Into<String>) -> Self {
        Self {
            code,
            sqlstate,
            message: msg.into(),
        }
    }
}

pub type RoutineParseResult<T> = Result<T, RoutineParseError>;

/// Target of `FETCH ... INTO` or `SELECT ... INTO`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntoTarget {
    /// Session user variable (`@x`, `@'j 1'`, `` @`j 2` ``) stored in canonical lowercase key form.
    UserVar(String),
    /// Routine local variable or parameter (lowercased).
    Local(String),
}

/// `DECLARE var1, var2 TYPE [DEFAULT expr];`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VarDecl {
    pub names: Vec<String>,
    pub data_type: String,
    pub default_sql: Option<String>,
}

/// Value bound to a named `DECLARE cond CONDITION FOR ...`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionValue {
    SqlState(String),
    MysqlError(u16),
}

/// `DECLARE cond_name CONDITION FOR {SQLSTATE [VALUE] 'xxxxx' | errno};`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConditionDecl {
    pub name: String,
    pub value: ConditionValue,
}

/// `DECLARE cur CURSOR FOR select_stmt;`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorDecl {
    pub name: String,
    pub query_sql: String,
}

/// Handler action kind (`CONTINUE` vs `EXIT`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandlerAction {
    Continue,
    Exit,
}

/// Condition matcher in `DECLARE ... HANDLER FOR <cond> [, <cond> ...]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandlerCondition {
    MysqlError(u16),
    SqlState(String),
    Named(String),
    SqlWarning,
    NotFound,
    SqlException,
}

/// `DECLARE {CONTINUE | EXIT} HANDLER FOR cond[, ...] action_stmt;`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerDecl {
    pub action: HandlerAction,
    pub conditions: Vec<HandlerCondition>,
    pub body: Box<RoutineStmt>,
}

/// Target of `SIGNAL` or `RESIGNAL`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalTarget {
    SqlState(String),
    ConditionName(String),
}

/// Condition information item in `SIGNAL / RESIGNAL ... SET item = expr`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalItem {
    ClassOrigin,
    SubclassOrigin,
    MessageText,
    MysqlErrno,
    ConstraintCatalog,
    ConstraintSchema,
    ConstraintName,
    CatalogName,
    SchemaName,
    TableName,
    ColumnName,
    CursorName,
}

/// A `BEGIN ... END` compound block with scoped declarations and statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutineBlock {
    pub label: Option<String>,
    pub vars: Vec<VarDecl>,
    pub conditions: Vec<ConditionDecl>,
    pub cursors: Vec<CursorDecl>,
    pub handlers: Vec<HandlerDecl>,
    pub stmts: Vec<RoutineStmt>,
}

/// Typed AST node for stored procedures, stored functions, and compound triggers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutineStmt {
    Block(RoutineBlock),
    If {
        branches: Vec<(String, Vec<RoutineStmt>)>,
        else_stmts: Vec<RoutineStmt>,
    },
    Case {
        operand_sql: Option<String>,
        whens: Vec<(String, Vec<RoutineStmt>)>,
        else_stmts: Vec<RoutineStmt>,
    },
    While {
        label: Option<String>,
        cond_sql: String,
        stmts: Vec<RoutineStmt>,
    },
    Loop {
        label: Option<String>,
        stmts: Vec<RoutineStmt>,
    },
    Repeat {
        label: Option<String>,
        stmts: Vec<RoutineStmt>,
        until_sql: String,
    },
    Leave {
        label: String,
    },
    Iterate {
        label: String,
    },
    Return {
        expr_sql: Option<String>,
    },
    Signal {
        target: SignalTarget,
        items: Vec<(SignalItem, String)>,
    },
    Resignal {
        target: Option<SignalTarget>,
        items: Vec<(SignalItem, String)>,
    },
    OpenCursor {
        name: String,
    },
    Fetch {
        cursor: String,
        targets: Vec<IntoTarget>,
    },
    CloseCursor {
        name: String,
    },
    SelectInto {
        select_sql: String,
        targets: Vec<IntoTarget>,
    },
    /// Leaf SQL statement (`SET`, `INSERT`, `UPDATE`, `DELETE`, `SELECT`, DDL, `CALL`, etc.).
    Sql(String),
}

/// Extracted parts of a `SELECT ... INTO target1, target2 ...` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectIntoParts {
    /// Original SELECT with the top-level `INTO ...` clause stripped cleanly.
    pub select_sql: String,
    pub targets: Vec<IntoTarget>,
}

/// Parsed `CREATE [DEFINER = ...] {PROCEDURE | FUNCTION} ...` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCreateRoutine {
    pub kind: RoutineKind,
    pub name: String,
    pub params: Vec<ProcedureParam>,
    pub returns_type: Option<String>,
    pub body_sql: String,
    pub body: RoutineStmt,
    pub definer: Option<AccountRef>,
    pub sql_security: Option<SqlSecurity>,
}

/// A non-whitespace token together with its exact `[start, end)` byte range in `src`.
#[derive(Debug, Clone)]
struct Tok {
    token: Token,
    start: usize,
    end: usize,
}

/// Maximum compound-statement nesting depth accepted by the routine parser.
const MAX_PARSE_DEPTH: usize = 128;

/// Convert `(1-based line, 1-based char col)` token spans from `Tokenizer` into
/// exact byte offsets in `sql` in O(N) total time (safe against huge single-line SQL).
pub(crate) fn tokenize_with_byte_spans(sql: &str) -> Result<Vec<(Token, usize, usize)>, String> {
    let dialect = MySqlDialect {};
    let raw = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| format!("Syntax error: {e}"))?;

    // Monotonic O(N) cursor tracking (line, col, byte_offset) across `sql`.
    let mut cur_line: u64 = 1;
    let mut cur_col: u64 = 1;
    let mut cur_byte: usize = 0;
    let bytes_len = sql.len();
    let mut advance_to = |target_line: u64, target_col: u64| -> usize {
        if target_line < cur_line || (target_line == cur_line && target_col < cur_col) {
            cur_line = 1;
            cur_col = 1;
            cur_byte = 0;
        }
        while cur_byte < bytes_len
            && (cur_line < target_line || (cur_line == target_line && cur_col < target_col))
        {
            let ch = sql[cur_byte..].chars().next().unwrap();
            cur_byte += ch.len_utf8();
            if ch == '\n' {
                cur_line += 1;
                cur_col = 1;
            } else {
                cur_col += 1;
            }
        }
        cur_byte
    };

    let mut out = Vec::with_capacity(raw.len());
    for tws in raw {
        if matches!(tws.token, Token::Whitespace(_)) {
            continue;
        }
        let start = advance_to(tws.span.start.line, tws.span.start.column);
        let end = advance_to(tws.span.end.line, tws.span.end.column).max(start);
        out.push((tws.token, start, end));
    }
    Ok(out)
}

fn tokenize_spans(sql: &str) -> RoutineParseResult<Vec<Tok>> {
    let raw = tokenize_with_byte_spans(sql).map_err(RoutineParseError::syntax)?;
    Ok(raw
        .into_iter()
        .map(|(token, start, end)| Tok { token, start, end })
        .collect())
}

/// Recursive-descent parser over tokenized MySQL compound statements.
struct Cursor<'a> {
    src: &'a str,
    toks: Vec<Tok>,
    pos: usize,
    depth: usize,
}

impl<'a> Cursor<'a> {
    fn new(src: &'a str) -> RoutineParseResult<Self> {
        let toks = tokenize_spans(src)?;
        Ok(Self {
            src,
            toks,
            pos: 0,
            depth: 0,
        })
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.toks.len()
    }

    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    fn peek_at(&self, offset: usize) -> Option<&Tok> {
        self.toks.get(self.pos + offset)
    }

    fn next_tok(&mut self) -> Option<&Tok> {
        let t = self.toks.get(self.pos)?;
        self.pos += 1;
        Some(t)
    }

    /// True if token at `self.pos + offset` is an unquoted word matching `kw` (ASCII CI).
    fn is_kw_at(&self, offset: usize, kw: &str) -> bool {
        matches!(
            self.peek_at(offset),
            Some(Tok {
                token: Token::Word(w),
                ..
            }) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw)
        )
    }

    fn is_kw(&self, kw: &str) -> bool {
        self.is_kw_at(0, kw)
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.is_kw(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> RoutineParseResult<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(RoutineParseError::syntax(format!(
                "Expected `{kw}` near `{}`",
                self.near_text()
            )))
        }
    }

    fn is_tok(&self, pred: impl FnOnce(&Token) -> bool) -> bool {
        self.peek().is_some_and(|t| pred(&t.token))
    }

    fn eat_tok(&mut self, pred: impl FnOnce(&Token) -> bool) -> bool {
        if self.is_tok(pred) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn near_text(&self) -> String {
        match self.peek() {
            Some(t) => {
                let end = (t.start + 32).min(self.src.len());
                let mut end = end;
                while !self.src.is_char_boundary(end) {
                    end -= 1;
                }
                self.src[t.start..end].to_string()
            }
            None => "<end of input>".to_string(),
        }
    }

    fn slice_range(&self, start_idx: usize, end_idx: usize) -> String {
        if start_idx >= end_idx || start_idx >= self.toks.len() {
            return String::new();
        }
        let b_start = self.toks[start_idx].start;
        let b_end = self.toks[end_idx - 1].end;
        self.src[b_start..b_end].trim().to_string()
    }

    fn parse_ident(&mut self) -> RoutineParseResult<String> {
        match self.next_tok() {
            Some(Tok {
                token: Token::Word(w),
                ..
            }) => Ok(w.value.clone()),
            _ => Err(RoutineParseError::syntax(format!(
                "Expected identifier near `{}`",
                self.near_text()
            ))),
        }
    }

    /// Parse a target variable for `INTO` (`@var`, `@'quoted'`, `@"quoted"`, `` @`quoted` ``, or local `var`).
    fn parse_into_target(&mut self) -> RoutineParseResult<IntoTarget> {
        match self.peek() {
            Some(Tok {
                token: Token::Word(w),
                ..
            }) if w.quote_style.is_none() && w.value.starts_with('@') => {
                let raw = w.value.clone();
                self.pos += 1;
                if raw.starts_with("@@") {
                    return Err(RoutineParseError::syntax(format!(
                        "Cannot use system variable `{raw}` as INTO target"
                    )));
                }
                let inner = raw.trim_start_matches('@');
                Ok(IntoTarget::UserVar(user_variable_key(inner)))
            }
            Some(Tok {
                token: Token::AtSign,
                ..
            }) => {
                self.pos += 1;
                let name = match self.next_tok() {
                    Some(Tok {
                        token: Token::Word(w),
                        ..
                    }) => w.value.clone(),
                    Some(Tok {
                        token: Token::SingleQuotedString(s) | Token::DoubleQuotedString(s),
                        ..
                    }) => s.clone(),
                    _ => {
                        return Err(RoutineParseError::syntax(format!(
                            "Expected variable name after `@` near `{}`",
                            self.near_text()
                        )));
                    }
                };
                Ok(IntoTarget::UserVar(user_variable_key(&name)))
            }
            Some(Tok {
                token: Token::Word(w),
                ..
            }) => {
                let name = w.value.to_ascii_lowercase();
                self.pos += 1;
                Ok(IntoTarget::Local(name))
            }
            _ => Err(RoutineParseError::syntax(format!(
                "Expected variable name in INTO clause near `{}`",
                self.near_text()
            ))),
        }
    }

    fn parse_string_literal(&mut self) -> RoutineParseResult<String> {
        match self.next_tok() {
            Some(Tok {
                token: Token::SingleQuotedString(s) | Token::DoubleQuotedString(s),
                ..
            }) => Ok(s.clone()),
            _ => Err(RoutineParseError::syntax(format!(
                "Expected string literal near `{}`",
                self.near_text()
            ))),
        }
    }

    /// Consume tokens up to (not including) a top-level (paren-depth 0) delimiter
    /// matched by `stop`, respecting nested `(...)` and `CASE ... END` inside expressions.
    fn collect_expr_until(
        &mut self,
        stop: impl Fn(&Cursor<'a>) -> bool,
    ) -> RoutineParseResult<String> {
        let start = self.pos;
        let mut paren_depth: usize = 0;
        let mut case_depth: usize = 0;
        while !self.is_eof() {
            if paren_depth == 0 && case_depth == 0 && stop(self) {
                break;
            }
            match &self.toks[self.pos].token {
                Token::LParen => {
                    paren_depth += 1;
                    self.pos += 1;
                }
                Token::RParen => {
                    paren_depth = paren_depth.saturating_sub(1);
                    self.pos += 1;
                }
                Token::Word(w)
                    if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("CASE") =>
                {
                    case_depth += 1;
                    self.pos += 1;
                }
                Token::Word(w)
                    if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("END") =>
                {
                    if case_depth > 0 {
                        case_depth -= 1;
                        self.pos += 1;
                    } else if paren_depth == 0 {
                        break;
                    } else {
                        self.pos += 1;
                    }
                }
                _ => self.pos += 1,
            }
        }
        let s = self.slice_range(start, self.pos);
        if s.is_empty() {
            return Err(RoutineParseError::syntax(format!(
                "Expected expression near `{}`",
                self.near_text()
            )));
        }
        Ok(s)
    }

    /// Parse a single statement (which may be a compound block, loop, IF, CASE,
    /// SIGNAL/RESIGNAL, cursor op, RETURN, SELECT..INTO, or leaf SQL).
    /// Consumes a trailing `;` if present when `consume_semi` is true.
    fn parse_stmt(&mut self) -> RoutineParseResult<RoutineStmt> {
        if self.depth >= MAX_PARSE_DEPTH {
            return Err(RoutineParseError::syntax(
                "Maximum compound statement nesting depth exceeded",
            ));
        }
        self.depth += 1;
        let res = self.parse_stmt_inner();
        self.depth -= 1;
        res
    }

    fn parse_stmt_inner(&mut self) -> RoutineParseResult<RoutineStmt> {
        // Optional leading label: `<ident> : {BEGIN | WHILE | LOOP | REPEAT}`
        let label = if matches!(
            self.peek(),
            Some(Tok {
                token: Token::Word(_),
                ..
            })
        ) && matches!(
            self.peek_at(1),
            Some(Tok {
                token: Token::Colon,
                ..
            })
        ) {
            let lbl = self.parse_ident()?.to_ascii_lowercase();
            self.pos += 1; // ':'
            Some(lbl)
        } else {
            None
        };

        if self.is_kw("BEGIN") && !self.is_begin_work_txn() {
            return self.parse_block(label).map(RoutineStmt::Block);
        }
        if self.is_kw("WHILE") {
            return self.parse_while(label);
        }
        if self.is_kw("LOOP") {
            return self.parse_loop(label);
        }
        if self.is_kw("REPEAT") {
            return self.parse_repeat(label);
        }
        if label.is_some() {
            return Err(RoutineParseError::syntax(format!(
                "Statement label must precede BEGIN, LOOP, REPEAT, or WHILE near `{}`",
                self.near_text()
            )));
        }

        if self.is_kw("IF") {
            return self.parse_if();
        }
        if self.is_kw("CASE") {
            return self.parse_case();
        }
        if self.is_kw("LEAVE") {
            self.pos += 1;
            let lbl = self.parse_ident()?.to_ascii_lowercase();
            return Ok(RoutineStmt::Leave { label: lbl });
        }
        if self.is_kw("ITERATE") {
            self.pos += 1;
            let lbl = self.parse_ident()?.to_ascii_lowercase();
            return Ok(RoutineStmt::Iterate { label: lbl });
        }
        if self.is_kw("RETURN") {
            self.pos += 1;
            if self.is_eof() || self.is_tok(|t| matches!(t, Token::SemiColon)) {
                return Ok(RoutineStmt::Return { expr_sql: None });
            }
            let expr_sql =
                self.collect_expr_until(|c| c.is_tok(|t| matches!(t, Token::SemiColon)))?;
            return Ok(RoutineStmt::Return {
                expr_sql: Some(expr_sql),
            });
        }
        if self.is_kw("SIGNAL") {
            return self.parse_signal();
        }
        if self.is_kw("RESIGNAL") {
            return self.parse_resignal();
        }
        if self.is_kw("OPEN") {
            self.pos += 1;
            let name = self.parse_ident()?.to_ascii_lowercase();
            return Ok(RoutineStmt::OpenCursor { name });
        }
        if self.is_kw("CLOSE") {
            self.pos += 1;
            let name = self.parse_ident()?.to_ascii_lowercase();
            return Ok(RoutineStmt::CloseCursor { name });
        }
        if self.is_kw("FETCH") {
            return self.parse_fetch();
        }

        // Leaf SQL statement: consume up to top-level `;` (or EOF / block-ender keyword at depth 0)
        let sql = self.collect_leaf_sql()?;
        if let Some(parts) = extract_select_into(&sql)? {
            return Ok(RoutineStmt::SelectInto {
                select_sql: parts.select_sql,
                targets: parts.targets,
            });
        }
        Ok(RoutineStmt::Sql(sql))
    }

    /// True if `BEGIN` here is `BEGIN [WORK]` transaction start rather than a compound block.
    /// In MySQL routine bodies, `BEGIN;` or `BEGIN WORK;` is a transaction start if immediately
    /// followed by `;` or `WORK` (or EOF).
    fn is_begin_work_txn(&self) -> bool {
        if !self.is_kw("BEGIN") {
            return false;
        }
        match self.peek_at(1) {
            None => true,
            Some(Tok {
                token: Token::SemiColon,
                ..
            }) => true,
            Some(Tok {
                token: Token::Word(w),
                ..
            }) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("WORK") => {
                matches!(
                    self.peek_at(2),
                    None | Some(Tok {
                        token: Token::SemiColon,
                        ..
                    })
                )
            }
            _ => false,
        }
    }

    fn collect_leaf_sql(&mut self) -> RoutineParseResult<String> {
        let start = self.pos;
        let mut paren_depth: usize = 0;
        let mut case_depth: usize = 0;
        while !self.is_eof() {
            if paren_depth == 0 && case_depth == 0 && self.is_tok(|t| matches!(t, Token::SemiColon))
            {
                break;
            }
            match &self.toks[self.pos].token {
                Token::LParen => {
                    paren_depth += 1;
                    self.pos += 1;
                }
                Token::RParen => {
                    paren_depth = paren_depth.saturating_sub(1);
                    self.pos += 1;
                }
                Token::Word(w)
                    if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("CASE") =>
                {
                    case_depth += 1;
                    self.pos += 1;
                }
                Token::Word(w)
                    if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("END") =>
                {
                    if case_depth > 0 {
                        case_depth -= 1;
                        self.pos += 1;
                    } else if paren_depth == 0 {
                        break;
                    } else {
                        self.pos += 1;
                    }
                }
                _ => self.pos += 1,
            }
        }
        let s = self.slice_range(start, self.pos);
        if s.is_empty() {
            return Err(RoutineParseError::syntax(format!(
                "Empty statement near `{}`",
                self.near_text()
            )));
        }
        Ok(s)
    }

    fn parse_block(&mut self, label: Option<String>) -> RoutineParseResult<RoutineBlock> {
        self.expect_kw("BEGIN")?;
        let mut vars = Vec::new();
        let mut conditions = Vec::new();
        let mut cursors = Vec::new();
        let mut handlers = Vec::new();
        let mut stmts = Vec::new();

        while !self.is_eof() {
            while self.eat_tok(|t| matches!(t, Token::SemiColon)) {}
            if self.is_kw("END") {
                break;
            }
            if self.is_kw("DECLARE") {
                self.parse_declare(&mut vars, &mut conditions, &mut cursors, &mut handlers)?;
                self.eat_tok(|t| matches!(t, Token::SemiColon));
                continue;
            }
            let stmt = self.parse_stmt()?;
            stmts.push(stmt);
            self.eat_tok(|t| matches!(t, Token::SemiColon));
        }

        self.expect_kw("END")?;
        // Optional matching end label: `END label`
        if matches!(
            self.peek(),
            Some(Tok {
                token: Token::Word(_),
                ..
            })
        ) && !self.is_tok(|t| matches!(t, Token::SemiColon))
        {
            let end_lbl = self.parse_ident()?.to_ascii_lowercase();
            match &label {
                Some(start_lbl) if *start_lbl == end_lbl => {}
                _ => {
                    return Err(RoutineParseError::mysql(
                        1310,
                        "42000",
                        format!("End-label {end_lbl} without match"),
                    ));
                }
            }
        }

        Ok(RoutineBlock {
            label,
            vars,
            conditions,
            cursors,
            handlers,
            stmts,
        })
    }

    fn parse_declare(
        &mut self,
        vars: &mut Vec<VarDecl>,
        conditions: &mut Vec<ConditionDecl>,
        cursors: &mut Vec<CursorDecl>,
        handlers: &mut Vec<HandlerDecl>,
    ) -> RoutineParseResult<()> {
        self.expect_kw("DECLARE")?;

        // 1. DECLARE {CONTINUE | EXIT} HANDLER FOR ...
        if self.is_kw("CONTINUE") || self.is_kw("EXIT") {
            let action = if self.eat_kw("CONTINUE") {
                HandlerAction::Continue
            } else {
                self.pos += 1;
                HandlerAction::Exit
            };
            self.expect_kw("HANDLER")?;
            self.expect_kw("FOR")?;

            let mut conds = Vec::new();
            loop {
                conds.push(self.parse_handler_condition()?);
                if !self.eat_tok(|t| matches!(t, Token::Comma)) {
                    break;
                }
            }
            let body = self.parse_stmt()?;
            handlers.push(HandlerDecl {
                action,
                conditions: conds,
                body: Box::new(body),
            });
            return Ok(());
        }

        // Look ahead: DECLARE <name> CONDITION FOR ... | DECLARE <name> CURSOR FOR ...
        if self.is_kw_at(1, "CONDITION") {
            let name = self.parse_ident()?.to_ascii_lowercase();
            self.expect_kw("CONDITION")?;
            self.expect_kw("FOR")?;
            let value = self.parse_condition_value()?;
            conditions.push(ConditionDecl { name, value });
            return Ok(());
        }
        if self.is_kw_at(1, "CURSOR") {
            let name = self.parse_ident()?.to_ascii_lowercase();
            self.expect_kw("CURSOR")?;
            self.expect_kw("FOR")?;
            let query_sql = self.collect_leaf_sql()?;
            cursors.push(CursorDecl { name, query_sql });
            return Ok(());
        }

        // Otherwise: DECLARE v1 [, v2 ...] <data_type> [DEFAULT <expr>]
        let mut names = vec![self.parse_ident()?.to_ascii_lowercase()];
        while self.eat_tok(|t| matches!(t, Token::Comma)) {
            names.push(self.parse_ident()?.to_ascii_lowercase());
        }
        let type_start = self.pos;
        let mut paren_depth = 0usize;
        while !self.is_eof() {
            if paren_depth == 0
                && (self.is_kw("DEFAULT") || self.is_tok(|t| matches!(t, Token::SemiColon)))
            {
                break;
            }
            match &self.toks[self.pos].token {
                Token::LParen => paren_depth += 1,
                Token::RParen => paren_depth = paren_depth.saturating_sub(1),
                _ => {}
            }
            self.pos += 1;
        }
        let data_type = self.slice_range(type_start, self.pos);
        if data_type.is_empty() {
            return Err(RoutineParseError::syntax(format!(
                "Missing data type in DECLARE near `{}`",
                self.near_text()
            )));
        }
        let default_sql = if self.eat_kw("DEFAULT") {
            Some(self.collect_expr_until(|c| c.is_tok(|t| matches!(t, Token::SemiColon)))?)
        } else {
            None
        };
        vars.push(VarDecl {
            names,
            data_type,
            default_sql,
        });
        Ok(())
    }

    fn parse_condition_value(&mut self) -> RoutineParseResult<ConditionValue> {
        if self.eat_kw("SQLSTATE") {
            self.eat_kw("VALUE");
            let state = self.parse_string_literal()?;
            if state.len() != 5 {
                return Err(RoutineParseError::mysql(
                    1407,
                    "42000",
                    format!("Bad SQLSTATE: '{state}'"),
                ));
            }
            return Ok(ConditionValue::SqlState(state.to_ascii_uppercase()));
        }
        match self.next_tok() {
            Some(Tok {
                token: Token::Number(n, _),
                ..
            }) => {
                let code: u16 = n.parse().map_err(|_| {
                    RoutineParseError::syntax(format!("Invalid MySQL error code `{n}`"))
                })?;
                Ok(ConditionValue::MysqlError(code))
            }
            _ => Err(RoutineParseError::syntax(format!(
                "Expected SQLSTATE or MySQL error number near `{}`",
                self.near_text()
            ))),
        }
    }

    fn parse_handler_condition(&mut self) -> RoutineParseResult<HandlerCondition> {
        if self.eat_kw("SQLWARNING") {
            return Ok(HandlerCondition::SqlWarning);
        }
        if self.eat_kw("SQLEXCEPTION") {
            return Ok(HandlerCondition::SqlException);
        }
        if self.is_kw("NOT") && self.is_kw_at(1, "FOUND") {
            self.pos += 2;
            return Ok(HandlerCondition::NotFound);
        }
        if self.eat_kw("SQLSTATE") {
            self.eat_kw("VALUE");
            let state = self.parse_string_literal()?;
            if state.len() != 5 {
                return Err(RoutineParseError::mysql(
                    1407,
                    "42000",
                    format!("Bad SQLSTATE: '{state}'"),
                ));
            }
            return Ok(HandlerCondition::SqlState(state.to_ascii_uppercase()));
        }
        if let Some(Tok {
            token: Token::Number(n, _),
            ..
        }) = self.peek().cloned()
        {
            self.pos += 1;
            let code: u16 = n.parse().map_err(|_| {
                RoutineParseError::syntax(format!("Invalid MySQL error code `{n}`"))
            })?;
            return Ok(HandlerCondition::MysqlError(code));
        }
        let name = self.parse_ident()?.to_ascii_lowercase();
        Ok(HandlerCondition::Named(name))
    }

    fn parse_stmt_list_until(
        &mut self,
        stop: impl Fn(&Cursor<'a>) -> bool,
    ) -> RoutineParseResult<Vec<RoutineStmt>> {
        let mut stmts = Vec::new();
        while !self.is_eof() {
            while self.eat_tok(|t| matches!(t, Token::SemiColon)) {}
            if self.is_eof() || stop(self) {
                break;
            }
            stmts.push(self.parse_stmt()?);
            self.eat_tok(|t| matches!(t, Token::SemiColon));
        }
        Ok(stmts)
    }

    fn parse_if(&mut self) -> RoutineParseResult<RoutineStmt> {
        self.expect_kw("IF")?;
        let mut branches = Vec::new();
        let cond = self.collect_expr_until(|c| c.is_kw("THEN"))?;
        self.expect_kw("THEN")?;
        let body = self.parse_stmt_list_until(|c| {
            c.is_kw("ELSEIF") || c.is_kw("ELSE") || (c.is_kw("END") && c.is_kw_at(1, "IF"))
        })?;
        branches.push((cond, body));

        while self.eat_kw("ELSEIF") {
            let cond = self.collect_expr_until(|c| c.is_kw("THEN"))?;
            self.expect_kw("THEN")?;
            let body = self.parse_stmt_list_until(|c| {
                c.is_kw("ELSEIF") || c.is_kw("ELSE") || (c.is_kw("END") && c.is_kw_at(1, "IF"))
            })?;
            branches.push((cond, body));
        }

        let else_stmts = if self.eat_kw("ELSE") {
            self.parse_stmt_list_until(|c| c.is_kw("END") && c.is_kw_at(1, "IF"))?
        } else {
            Vec::new()
        };

        self.expect_kw("END")?;
        self.expect_kw("IF")?;
        Ok(RoutineStmt::If {
            branches,
            else_stmts,
        })
    }

    fn parse_case(&mut self) -> RoutineParseResult<RoutineStmt> {
        self.expect_kw("CASE")?;
        let operand_sql = if self.is_kw("WHEN") {
            None
        } else {
            Some(self.collect_expr_until(|c| c.is_kw("WHEN"))?)
        };

        let mut whens = Vec::new();
        while self.eat_kw("WHEN") {
            let cond = self.collect_expr_until(|c| c.is_kw("THEN"))?;
            self.expect_kw("THEN")?;
            let body = self.parse_stmt_list_until(|c| {
                c.is_kw("WHEN") || c.is_kw("ELSE") || (c.is_kw("END") && c.is_kw_at(1, "CASE"))
            })?;
            whens.push((cond, body));
        }

        let else_stmts = if self.eat_kw("ELSE") {
            self.parse_stmt_list_until(|c| c.is_kw("END") && c.is_kw_at(1, "CASE"))?
        } else {
            Vec::new()
        };

        self.expect_kw("END")?;
        self.expect_kw("CASE")?;
        Ok(RoutineStmt::Case {
            operand_sql,
            whens,
            else_stmts,
        })
    }

    fn parse_end_label(&mut self, expected: &Option<String>) -> RoutineParseResult<()> {
        if matches!(
            self.peek(),
            Some(Tok {
                token: Token::Word(_),
                ..
            })
        ) && !self.is_tok(|t| matches!(t, Token::SemiColon))
        {
            let end_lbl = self.parse_ident()?.to_ascii_lowercase();
            match expected {
                Some(start_lbl) if *start_lbl == end_lbl => {}
                _ => {
                    return Err(RoutineParseError::mysql(
                        1310,
                        "42000",
                        format!("End-label {end_lbl} without match"),
                    ));
                }
            }
        }
        Ok(())
    }

    fn parse_while(&mut self, label: Option<String>) -> RoutineParseResult<RoutineStmt> {
        self.expect_kw("WHILE")?;
        let cond_sql = self.collect_expr_until(|c| c.is_kw("DO"))?;
        self.expect_kw("DO")?;
        let stmts = self.parse_stmt_list_until(|c| c.is_kw("END") && c.is_kw_at(1, "WHILE"))?;
        self.expect_kw("END")?;
        self.expect_kw("WHILE")?;
        self.parse_end_label(&label)?;
        Ok(RoutineStmt::While {
            label,
            cond_sql,
            stmts,
        })
    }

    fn parse_loop(&mut self, label: Option<String>) -> RoutineParseResult<RoutineStmt> {
        self.expect_kw("LOOP")?;
        let stmts = self.parse_stmt_list_until(|c| c.is_kw("END") && c.is_kw_at(1, "LOOP"))?;
        self.expect_kw("END")?;
        self.expect_kw("LOOP")?;
        self.parse_end_label(&label)?;
        Ok(RoutineStmt::Loop { label, stmts })
    }

    fn parse_repeat(&mut self, label: Option<String>) -> RoutineParseResult<RoutineStmt> {
        self.expect_kw("REPEAT")?;
        let stmts = self.parse_stmt_list_until(|c| c.is_kw("UNTIL"))?;
        self.expect_kw("UNTIL")?;
        let until_sql = self.collect_expr_until(|c| c.is_kw("END") && c.is_kw_at(1, "REPEAT"))?;
        self.expect_kw("END")?;
        self.expect_kw("REPEAT")?;
        self.parse_end_label(&label)?;
        Ok(RoutineStmt::Repeat {
            label,
            stmts,
            until_sql,
        })
    }

    fn parse_signal_target(&mut self) -> RoutineParseResult<SignalTarget> {
        if self.eat_kw("SQLSTATE") {
            self.eat_kw("VALUE");
            let state = self.parse_string_literal()?;
            if state.len() != 5 {
                return Err(RoutineParseError::mysql(
                    1407,
                    "42000",
                    format!("Bad SQLSTATE: '{state}'"),
                ));
            }
            return Ok(SignalTarget::SqlState(state.to_ascii_uppercase()));
        }
        let name = self.parse_ident()?.to_ascii_lowercase();
        Ok(SignalTarget::ConditionName(name))
    }

    fn parse_signal_items(&mut self) -> RoutineParseResult<Vec<(SignalItem, String)>> {
        let mut items = Vec::new();
        if !self.eat_kw("SET") {
            return Ok(items);
        }
        loop {
            let item_name = self.parse_ident()?.to_ascii_uppercase();
            let item = match item_name.as_str() {
                "CLASS_ORIGIN" => SignalItem::ClassOrigin,
                "SUBCLASS_ORIGIN" => SignalItem::SubclassOrigin,
                "MESSAGE_TEXT" => SignalItem::MessageText,
                "MYSQL_ERRNO" => SignalItem::MysqlErrno,
                "CONSTRAINT_CATALOG" => SignalItem::ConstraintCatalog,
                "CONSTRAINT_SCHEMA" => SignalItem::ConstraintSchema,
                "CONSTRAINT_NAME" => SignalItem::ConstraintName,
                "CATALOG_NAME" => SignalItem::CatalogName,
                "SCHEMA_NAME" => SignalItem::SchemaName,
                "TABLE_NAME" => SignalItem::TableName,
                "COLUMN_NAME" => SignalItem::ColumnName,
                "CURSOR_NAME" => SignalItem::CursorName,
                _ => {
                    return Err(RoutineParseError::syntax(format!(
                        "Unknown SIGNAL/RESIGNAL condition item `{item_name}`"
                    )));
                }
            };
            if !self.eat_tok(|t| matches!(t, Token::Eq)) {
                return Err(RoutineParseError::syntax(format!(
                    "Expected `=` after `{item_name}` near `{}`",
                    self.near_text()
                )));
            }
            let expr_sql = self.collect_expr_until(|c| {
                c.is_tok(|t| matches!(t, Token::Comma | Token::SemiColon))
            })?;
            items.push((item, expr_sql));
            if !self.eat_tok(|t| matches!(t, Token::Comma)) {
                break;
            }
        }
        Ok(items)
    }

    fn parse_signal(&mut self) -> RoutineParseResult<RoutineStmt> {
        self.expect_kw("SIGNAL")?;
        let target = self.parse_signal_target()?;
        let items = self.parse_signal_items()?;
        Ok(RoutineStmt::Signal { target, items })
    }

    fn parse_resignal(&mut self) -> RoutineParseResult<RoutineStmt> {
        self.expect_kw("RESIGNAL")?;
        let target =
            if self.is_eof() || self.is_tok(|t| matches!(t, Token::SemiColon)) || self.is_kw("SET")
            {
                None
            } else {
                Some(self.parse_signal_target()?)
            };
        let items = self.parse_signal_items()?;
        Ok(RoutineStmt::Resignal { target, items })
    }

    fn parse_fetch(&mut self) -> RoutineParseResult<RoutineStmt> {
        self.expect_kw("FETCH")?;
        self.eat_kw("NEXT");
        self.eat_kw("FROM");
        let cursor = self.parse_ident()?.to_ascii_lowercase();
        self.expect_kw("INTO")?;
        let mut targets = Vec::new();
        loop {
            targets.push(self.parse_into_target()?);
            if !self.eat_tok(|t| matches!(t, Token::Comma)) {
                break;
            }
        }
        Ok(RoutineStmt::Fetch { cursor, targets })
    }
}

/// Parse a stored routine or trigger body (either a `BEGIN ... END` block or a
/// single statement, including single-statement DDL like `CREATE INDEX ...`).
pub fn parse_routine_body(body_sql: &str) -> RoutineParseResult<RoutineStmt> {
    let mut cur = Cursor::new(body_sql)?;
    let stmt = cur.parse_stmt()?;
    while cur.eat_tok(|t| matches!(t, Token::SemiColon)) {}
    if !cur.is_eof() {
        return Err(RoutineParseError::syntax(format!(
            "Unexpected trailing tokens in routine body near `{}`",
            cur.near_text()
        )));
    }
    validate_routine_labels(&stmt, &mut Vec::new())?;
    Ok(stmt)
}

/// Validate that every `LEAVE label` / `ITERATE label` references an enclosing
/// block/loop (and `ITERATE` only targets loops, never plain `BEGIN...END`).
fn validate_routine_labels(
    stmt: &RoutineStmt,
    active: &mut Vec<(String, bool /* is_loop */)>,
) -> RoutineParseResult<()> {
    match stmt {
        RoutineStmt::Block(b) => {
            if let Some(ref lbl) = b.label {
                if active.iter().any(|(l, _)| l == lbl) {
                    return Err(RoutineParseError::mysql(
                        1309,
                        "42000",
                        format!("Redefining label {lbl}"),
                    ));
                }
                active.push((lbl.clone(), false));
            }
            for h in &b.handlers {
                validate_routine_labels(&h.body, &mut Vec::new())?;
            }
            for s in &b.stmts {
                validate_routine_labels(s, active)?;
            }
            if b.label.is_some() {
                active.pop();
            }
        }
        RoutineStmt::While { label, stmts, .. }
        | RoutineStmt::Loop { label, stmts }
        | RoutineStmt::Repeat { label, stmts, .. } => {
            if let Some(ref lbl) = label {
                if active.iter().any(|(l, _)| l == lbl) {
                    return Err(RoutineParseError::mysql(
                        1309,
                        "42000",
                        format!("Redefining label {lbl}"),
                    ));
                }
                active.push((lbl.clone(), true));
            }
            for s in stmts {
                validate_routine_labels(s, active)?;
            }
            if label.is_some() {
                active.pop();
            }
        }
        RoutineStmt::If {
            branches,
            else_stmts,
        } => {
            for (_, stmts) in branches {
                for s in stmts {
                    validate_routine_labels(s, active)?;
                }
            }
            for s in else_stmts {
                validate_routine_labels(s, active)?;
            }
        }
        RoutineStmt::Case {
            whens, else_stmts, ..
        } => {
            for (_, stmts) in whens {
                for s in stmts {
                    validate_routine_labels(s, active)?;
                }
            }
            for s in else_stmts {
                validate_routine_labels(s, active)?;
            }
        }
        RoutineStmt::Leave { label } => {
            if !active.iter().any(|(l, _)| l == label) {
                return Err(RoutineParseError::mysql(
                    1308,
                    "42000",
                    format!("LEAVE with no matching label: {label}"),
                ));
            }
        }
        RoutineStmt::Iterate { label }
            if !active.iter().any(|(l, is_loop)| l == label && *is_loop) =>
        {
            return Err(RoutineParseError::mysql(
                1308,
                "42000",
                format!("ITERATE with no matching label: {label}"),
            ));
        }
        _ => {}
    }
    Ok(())
}

/// Detect and extract a top-level `SELECT ... INTO var1, var2 ...` clause from `sql`,
/// returning `Ok(None)` if `sql` is not a `SELECT ... INTO <vars>` statement.
///
/// Correctly ignores `INTO OUTFILE` / `INTO DUMPFILE`, `INSERT INTO`, and `INTO`
/// inside subqueries or string literals. Handles both pre-FROM (`SELECT a, b INTO @x, @y FROM t`)
/// and trailing (`SELECT a, b FROM t WHERE ... INTO @x, @y [FOR UPDATE]`) MySQL positions.
pub fn extract_select_into(sql: &str) -> RoutineParseResult<Option<SelectIntoParts>> {
    let toks = tokenize_spans(sql)?;
    if toks.is_empty() {
        return Ok(None);
    }
    // Must start with SELECT (or WITH ... SELECT).
    let starts_select = matches!(
        &toks[0].token,
        Token::Word(w) if w.quote_style.is_none()
            && (w.value.eq_ignore_ascii_case("SELECT") || w.value.eq_ignore_ascii_case("WITH"))
    );
    if !starts_select {
        return Ok(None);
    }

    // Find a top-level (paren_depth == 0) `INTO` keyword.
    let mut depth = 0usize;
    let mut into_idx = None;
    for (i, t) in toks.iter().enumerate() {
        match &t.token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::Word(w)
                if depth == 0
                    && w.quote_style.is_none()
                    && w.value.eq_ignore_ascii_case("INTO") =>
            {
                // Ignore `INTO OUTFILE` / `INTO DUMPFILE`
                if matches!(
                    toks.get(i + 1),
                    Some(Tok {
                        token: Token::Word(next_w),
                        ..
                    }) if next_w.quote_style.is_none()
                        && (next_w.value.eq_ignore_ascii_case("OUTFILE")
                            || next_w.value.eq_ignore_ascii_case("DUMPFILE"))
                ) {
                    return Ok(None);
                }
                into_idx = Some(i);
                break;
            }
            _ => {}
        }
    }

    let Some(into_pos) = into_idx else {
        return Ok(None);
    };

    // Parse comma-separated variable targets starting right after `INTO`.
    let mut cur = Cursor {
        src: sql,
        toks,
        pos: into_pos + 1,
        depth: 0,
    };
    let mut targets = Vec::new();
    loop {
        targets.push(cur.parse_into_target()?);
        if !cur.eat_tok(|t| matches!(t, Token::Comma)) {
            break;
        }
    }
    let after_targets_pos = cur.pos;

    // Reassemble SELECT without the `INTO target1, target2` span.
    let before = sql[..cur.toks[into_pos].start].trim_end();
    let after = if after_targets_pos < cur.toks.len() {
        sql[cur.toks[after_targets_pos].start..].trim()
    } else {
        ""
    };
    let select_sql = if after.is_empty() {
        before.to_string()
    } else {
        format!("{before} {after}")
    };

    Ok(Some(SelectIntoParts {
        select_sql,
        targets,
    }))
}

/// Extract the trimmed raw SQL text of each top-level `SELECT` projection item
/// so unaliased expressions preserve their exact MySQL source text and casing
/// (e.g. `GET_LOCK('t', 0)`, `f1()`, `COUNT(*)`).
///
/// Handles leading parentheses (`(SELECT ...) UNION ...`), `WITH ... AS (...)`
/// CTEs, and `CREATE [TEMPORARY] TABLE ... [AS] SELECT ...`.
pub fn extract_select_item_raw_texts(sql: &str) -> Option<Vec<String>> {
    let normalized = crate::sql::Parser::normalize_conditional_comments(sql);
    let sql = normalized.as_ref();
    let toks = tokenize_with_byte_spans(sql).ok()?;
    if toks.is_empty() {
        return None;
    }

    // Locate the starting token of the outermost SELECT list.
    let mut pos = 0usize;
    while matches!(toks.get(pos), Some((Token::LParen, _, _))) {
        pos += 1;
    }
    let is_kw = |idx: usize, kw: &str| -> bool {
        matches!(
            toks.get(idx),
            Some((Token::Word(w), _, _)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw)
        )
    };

    if is_kw(pos, "WITH") {
        // Skip CTE definitions at paren-depth 0 until the main SELECT.
        pos += 1;
        let mut depth = 0usize;
        while pos < toks.len() {
            match &toks[pos].0 {
                Token::LParen => depth += 1,
                Token::RParen => depth = depth.saturating_sub(1),
                Token::Word(w)
                    if depth == 0
                        && w.quote_style.is_none()
                        && w.value.eq_ignore_ascii_case("SELECT") =>
                {
                    break;
                }
                _ => {}
            }
            pos += 1;
        }
    } else if is_kw(pos, "CREATE") {
        // CREATE [TEMPORARY] TABLE ... [AS] SELECT ...
        let mut depth = 0usize;
        while pos < toks.len() {
            match &toks[pos].0 {
                Token::LParen => depth += 1,
                Token::RParen => depth = depth.saturating_sub(1),
                Token::Word(w)
                    if depth == 0
                        && w.quote_style.is_none()
                        && w.value.eq_ignore_ascii_case("SELECT") =>
                {
                    break;
                }
                _ => {}
            }
            pos += 1;
        }
    }

    if !is_kw(pos, "SELECT") {
        return None;
    }
    pos += 1;

    // Skip SELECT modifiers (DISTINCT, ALL, SQL_CALC_FOUND_ROWS, etc.).
    while pos < toks.len() {
        let is_mod = matches!(
            &toks[pos].0,
            Token::Word(w)
                if w.quote_style.is_none()
                    && (w.value.eq_ignore_ascii_case("DISTINCT")
                        || w.value.eq_ignore_ascii_case("DISTINCTROW")
                        || w.value.eq_ignore_ascii_case("ALL")
                        || w.value.eq_ignore_ascii_case("HIGH_PRIORITY")
                        || w.value.eq_ignore_ascii_case("STRAIGHT_JOIN")
                        || w.value.eq_ignore_ascii_case("SQL_SMALL_RESULT")
                        || w.value.eq_ignore_ascii_case("SQL_BIG_RESULT")
                        || w.value.eq_ignore_ascii_case("SQL_BUFFER_RESULT")
                        || w.value.eq_ignore_ascii_case("SQL_NO_CACHE")
                        || w.value.eq_ignore_ascii_case("SQL_CACHE")
                        || w.value.eq_ignore_ascii_case("SQL_CALC_FOUND_ROWS"))
        );
        if is_mod {
            pos += 1;
        } else {
            break;
        }
    }

    let is_clause_end = |tok: &Token| -> bool {
        match tok {
            Token::SemiColon | Token::RParen => true,
            Token::Word(w) if w.quote_style.is_none() => {
                w.value.eq_ignore_ascii_case("FROM")
                    || w.value.eq_ignore_ascii_case("WHERE")
                    || w.value.eq_ignore_ascii_case("GROUP")
                    || w.value.eq_ignore_ascii_case("HAVING")
                    || w.value.eq_ignore_ascii_case("WINDOW")
                    || w.value.eq_ignore_ascii_case("ORDER")
                    || w.value.eq_ignore_ascii_case("LIMIT")
                    || w.value.eq_ignore_ascii_case("INTO")
                    || w.value.eq_ignore_ascii_case("UNION")
                    || w.value.eq_ignore_ascii_case("INTERSECT")
                    || w.value.eq_ignore_ascii_case("EXCEPT")
                    || w.value.eq_ignore_ascii_case("FOR")
                    || w.value.eq_ignore_ascii_case("LOCK")
            }
            _ => false,
        }
    };

    let mut items = Vec::new();
    let mut item_start = pos;
    let mut depth = 0usize;
    let mut case_depth = 0usize;
    while pos < toks.len() {
        if depth == 0 && case_depth == 0 {
            if matches!(toks[pos].0, Token::Comma) {
                if pos > item_start {
                    let s = toks[item_start].1;
                    let e = toks[pos - 1].2;
                    items.push(sql[s..e].trim().to_string());
                }
                pos += 1;
                item_start = pos;
                continue;
            }
            if is_clause_end(&toks[pos].0) {
                break;
            }
        }
        match &toks[pos].0 {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("CASE") => {
                case_depth += 1;
            }
            Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("END") => {
                case_depth = case_depth.saturating_sub(1);
            }
            _ => {}
        }
        pos += 1;
    }
    if pos > item_start {
        let s = toks[item_start].1;
        let e = toks[pos - 1].2;
        items.push(sql[s..e].trim().to_string());
    }
    if items.is_empty() {
        None
    } else {
        Some(items)
    }
}

/// Parse `CREATE [DEFINER = ...] {PROCEDURE | FUNCTION} name (params) [RETURNS type] [chars...] body`.
///
/// Returns `Ok(None)` if `sql` is not a `CREATE PROCEDURE` or `CREATE FUNCTION` statement.
pub fn parse_create_routine(sql: &str) -> RoutineParseResult<Option<ParsedCreateRoutine>> {
    let mut cur = Cursor::new(sql)?;
    if !cur.is_kw("CREATE") {
        return Ok(None);
    }

    // Quick lookahead: must be CREATE [DEFINER = ...] PROCEDURE | FUNCTION
    let mut look = 1;
    if cur.is_kw_at(look, "DEFINER") {
        look += 1;
        if matches!(
            cur.peek_at(look),
            Some(Tok {
                token: Token::Eq,
                ..
            })
        ) {
            look += 1;
            // Skip definer tokens until PROCEDURE or FUNCTION (max ~8 tokens),
            // stopping immediately if another CREATE object keyword appears so
            // `CREATE DEFINER = ... VIEW v AS SELECT function FROM t` is not misclassified.
            let limit = (look + 10).min(cur.toks.len());
            while look < limit
                && !cur.is_kw_at(look, "PROCEDURE")
                && !cur.is_kw_at(look, "FUNCTION")
            {
                if cur.is_kw_at(look, "VIEW")
                    || cur.is_kw_at(look, "TRIGGER")
                    || cur.is_kw_at(look, "EVENT")
                    || cur.is_kw_at(look, "TABLE")
                    || cur.is_kw_at(look, "INDEX")
                    || cur.is_kw_at(look, "ALGORITHM")
                    || cur.is_kw_at(look, "SQL")
                {
                    return Ok(None);
                }
                look += 1;
            }
        }
    }
    if !cur.is_kw_at(look, "PROCEDURE") && !cur.is_kw_at(look, "FUNCTION") {
        return Ok(None);
    }

    cur.pos += 1; // CREATE

    // Optional DEFINER = ...
    let definer = if cur.eat_kw("DEFINER") {
        if !cur.eat_tok(|t| matches!(t, Token::Eq)) {
            return Err(RoutineParseError::syntax("Expected `=` after DEFINER"));
        }
        let d_start = cur.pos;
        while !cur.is_eof() && !cur.is_kw("PROCEDURE") && !cur.is_kw("FUNCTION") {
            cur.pos += 1;
        }
        let d_text = cur.slice_range(d_start, cur.pos);
        Some(parse_definer_spec(&d_text)?)
    } else {
        None
    };

    let kind = if cur.eat_kw("PROCEDURE") {
        RoutineKind::Procedure
    } else if cur.eat_kw("FUNCTION") {
        RoutineKind::Function
    } else {
        return Ok(None);
    };

    // Routine name: `name` or `db.name` (backtick-safe)
    let first = cur.parse_ident()?;
    let name = if cur.eat_tok(|t| matches!(t, Token::Period)) {
        let second = cur.parse_ident()?;
        format!("{first}.{second}")
    } else {
        first
    };

    // Parameter list `(...)`
    if !cur.eat_tok(|t| matches!(t, Token::LParen)) {
        return Err(RoutineParseError::syntax(format!(
            "Expected `(` after routine name `{name}`"
        )));
    }
    let mut params = Vec::new();
    if !cur.eat_tok(|t| matches!(t, Token::RParen)) {
        loop {
            let mode = if kind == RoutineKind::Procedure {
                if cur.eat_kw("IN") {
                    ParamMode::In
                } else if cur.eat_kw("OUT") {
                    ParamMode::Out
                } else if cur.eat_kw("INOUT") {
                    ParamMode::InOut
                } else {
                    ParamMode::In
                }
            } else {
                ParamMode::In
            };
            let param_name = cur.parse_ident()?.to_ascii_lowercase();
            let type_start = cur.pos;
            let mut paren_depth = 0usize;
            while !cur.is_eof() {
                if paren_depth == 0 && cur.is_tok(|t| matches!(t, Token::Comma | Token::RParen)) {
                    break;
                }
                match &cur.toks[cur.pos].token {
                    Token::LParen => paren_depth += 1,
                    Token::RParen => paren_depth = paren_depth.saturating_sub(1),
                    _ => {}
                }
                cur.pos += 1;
            }
            let data_type = normalize_type_spacing(&cur.slice_range(type_start, cur.pos));
            if data_type.is_empty() {
                return Err(RoutineParseError::syntax(format!(
                    "Missing parameter data type for `{param_name}`"
                )));
            }
            params.push(ProcedureParam {
                name: param_name,
                data_type,
                mode,
            });
            if cur.eat_tok(|t| matches!(t, Token::RParen)) {
                break;
            }
            if !cur.eat_tok(|t| matches!(t, Token::Comma)) {
                return Err(RoutineParseError::syntax(format!(
                    "Expected `,` or `)` in parameter list near `{}`",
                    cur.near_text()
                )));
            }
        }
    }

    // Optional `RETURNS <type>` for functions
    let returns_type = if kind == RoutineKind::Function {
        cur.expect_kw("RETURNS")?;
        let r_start = cur.pos;
        let mut kept_parts: Vec<String> = Vec::new();
        let mut seg_start = cur.pos;
        let mut paren_depth = 0usize;
        while !cur.is_eof() {
            if paren_depth == 0 {
                // Allow `RETURNS SET('a','b')` (where `SET` is the return type, not a SET statement).
                let is_set_type = cur.pos == r_start
                    && cur.is_kw("SET")
                    && matches!(
                        cur.peek_at(1),
                        Some(Tok {
                            token: Token::LParen,
                            ..
                        })
                    );
                if !is_set_type && is_routine_characteristic_or_body_start(&cur) {
                    break;
                }
                // Consume trailing CHARSET / CHARACTER SET / COLLATE modifiers on the
                // return type without including them in `returns_type` (MySQL
                // `information_schema.ROUTINES.DTD_IDENTIFIER` excludes them).
                if cur.eat_kw("CHARSET") || cur.eat_kw("COLLATE") {
                    if cur.pos > seg_start + 1 {
                        kept_parts.push(cur.slice_range(seg_start, cur.pos - 1));
                    }
                    let _ = cur.parse_ident()?;
                    seg_start = cur.pos;
                    continue;
                }
                if cur.is_kw("CHARACTER") && cur.is_kw_at(1, "SET") {
                    if cur.pos > seg_start {
                        kept_parts.push(cur.slice_range(seg_start, cur.pos));
                    }
                    cur.pos += 2;
                    let _ = cur.parse_ident()?;
                    seg_start = cur.pos;
                    continue;
                }
            }
            match &cur.toks[cur.pos].token {
                Token::LParen => paren_depth += 1,
                Token::RParen => paren_depth = paren_depth.saturating_sub(1),
                _ => {}
            }
            cur.pos += 1;
        }
        if cur.pos > seg_start {
            kept_parts.push(cur.slice_range(seg_start, cur.pos));
        }
        let rt = normalize_type_spacing(&kept_parts.join(" "));
        if rt.is_empty() {
            return Err(RoutineParseError::syntax(
                "Missing return data type after RETURNS",
            ));
        }
        Some(rt)
    } else {
        None
    };

    // Routine characteristics (COMMENT, LANGUAGE SQL, [NOT] DETERMINISTIC,
    // CONTAINS SQL, NO SQL, READS SQL DATA, MODIFIES SQL DATA, SQL SECURITY {DEFINER|INVOKER})
    let mut sql_security = None;
    loop {
        if cur.eat_kw("COMMENT") {
            let _ = cur.parse_string_literal()?;
        } else if (cur.is_kw("LANGUAGE") && cur.is_kw_at(1, "SQL"))
            || (cur.is_kw("NOT") && cur.is_kw_at(1, "DETERMINISTIC"))
            || (cur.is_kw("CONTAINS") && cur.is_kw_at(1, "SQL"))
            || (cur.is_kw("NO") && cur.is_kw_at(1, "SQL"))
        {
            cur.pos += 2;
        } else if cur.eat_kw("DETERMINISTIC") {
            // accepted
        } else if (cur.is_kw("READS") || cur.is_kw("MODIFIES"))
            && cur.is_kw_at(1, "SQL")
            && cur.is_kw_at(2, "DATA")
        {
            cur.pos += 3;
        } else if cur.is_kw("SQL") && cur.is_kw_at(1, "SECURITY") {
            cur.pos += 2;
            if cur.eat_kw("DEFINER") {
                sql_security = Some(SqlSecurity::Definer);
            } else if cur.eat_kw("INVOKER") {
                sql_security = Some(SqlSecurity::Invoker);
            } else {
                return Err(RoutineParseError::syntax(format!(
                    "Expected DEFINER or INVOKER after SQL SECURITY near `{}`",
                    cur.near_text()
                )));
            }
        } else {
            break;
        }
    }

    if cur.is_eof() {
        return Err(RoutineParseError::syntax("Missing routine body"));
    }

    let body_start_byte = cur.toks[cur.pos].start;
    let body_sql = sql[body_start_byte..]
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_string();
    let body = parse_routine_body(&body_sql)?;

    Ok(Some(ParsedCreateRoutine {
        kind,
        name,
        params,
        returns_type,
        body_sql,
        body,
        definer,
        sql_security,
    }))
}

fn is_routine_characteristic_or_body_start(cur: &Cursor<'_>) -> bool {
    // Routine characteristics
    if cur.is_kw("COMMENT")
        || cur.is_kw("DETERMINISTIC")
        || (cur.is_kw("NOT") && cur.is_kw_at(1, "DETERMINISTIC"))
        || (cur.is_kw("LANGUAGE") && cur.is_kw_at(1, "SQL"))
        || (cur.is_kw("CONTAINS") && cur.is_kw_at(1, "SQL"))
        || (cur.is_kw("NO") && cur.is_kw_at(1, "SQL"))
        || (cur.is_kw("READS") && cur.is_kw_at(1, "SQL") && cur.is_kw_at(2, "DATA"))
        || (cur.is_kw("MODIFIES") && cur.is_kw_at(1, "SQL") && cur.is_kw_at(2, "DATA"))
        || (cur.is_kw("SQL") && cur.is_kw_at(1, "SECURITY"))
    {
        return true;
    }
    // Labelled body: `lbl: BEGIN | LOOP | REPEAT | WHILE`
    if matches!(
        cur.peek(),
        Some(Tok {
            token: Token::Word(_),
            ..
        })
    ) && matches!(
        cur.peek_at(1),
        Some(Tok {
            token: Token::Colon,
            ..
        })
    ) {
        return true;
    }
    // Unlabelled body start keywords
    matches!(
        cur.peek(),
        Some(Tok {
            token: Token::Word(w),
            ..
        }) if w.quote_style.is_none()
            && matches!(
                w.value.to_ascii_uppercase().as_str(),
                "BEGIN"
                    | "RETURN"
                    | "IF"
                    | "CASE"
                    | "WHILE"
                    | "LOOP"
                    | "REPEAT"
                    | "SET"
                    | "SELECT"
                    | "INSERT"
                    | "UPDATE"
                    | "DELETE"
                    | "REPLACE"
                    | "SIGNAL"
                    | "RESIGNAL"
                    | "DO"
                    | "CALL"
                    | "LOCK"
                    | "UNLOCK"
            )
    )
}

fn normalize_type_spacing(raw: &str) -> String {
    raw.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace(" (", "(")
}

fn parse_definer_spec(text: &str) -> RoutineParseResult<AccountRef> {
    let trimmed = text.trim();
    let synthetic = format!("CREATE DEFINER = {trimmed} VIEW __v AS SELECT 1");
    let (definer, _, _) =
        extract_definer_and_security(&synthetic).map_err(RoutineParseError::syntax)?;
    definer.ok_or_else(|| RoutineParseError::syntax(format!("Invalid DEFINER `{trimmed}`")))
}

/// Check recursively whether a routine body contains `LOCK TABLES` or `UNLOCK TABLES`
/// (which MySQL forbids inside stored routines with error 1314).
pub fn contains_lock_tables(stmt: &RoutineStmt) -> Option<&'static str> {
    match stmt {
        RoutineStmt::Block(b) => {
            for h in &b.handlers {
                if let Some(w) = contains_lock_tables(&h.body) {
                    return Some(w);
                }
            }
            for s in &b.stmts {
                if let Some(w) = contains_lock_tables(s) {
                    return Some(w);
                }
            }
            None
        }
        RoutineStmt::If {
            branches,
            else_stmts,
        } => branches
            .iter()
            .flat_map(|(_, stmts)| stmts)
            .chain(else_stmts)
            .find_map(contains_lock_tables),
        RoutineStmt::Case {
            whens, else_stmts, ..
        } => whens
            .iter()
            .flat_map(|(_, stmts)| stmts)
            .chain(else_stmts)
            .find_map(contains_lock_tables),
        RoutineStmt::While { stmts, .. }
        | RoutineStmt::Loop { stmts, .. }
        | RoutineStmt::Repeat { stmts, .. } => stmts.iter().find_map(contains_lock_tables),
        RoutineStmt::Sql(sql) => {
            let toks = tokenize_spans(sql).ok()?;
            let first = toks.first()?;
            if let Token::Word(w) = &first.token {
                if w.quote_style.is_none() {
                    if w.value.eq_ignore_ascii_case("LOCK")
                        && matches!(
                            toks.get(1),
                            Some(Tok { token: Token::Word(w2), .. })
                                if w2.quote_style.is_none()
                                    && (w2.value.eq_ignore_ascii_case("TABLE")
                                        || w2.value.eq_ignore_ascii_case("TABLES"))
                        )
                    {
                        return Some("LOCK");
                    }
                    if w.value.eq_ignore_ascii_case("UNLOCK")
                        && matches!(
                            toks.get(1),
                            Some(Tok { token: Token::Word(w2), .. })
                                if w2.quote_style.is_none()
                                    && (w2.value.eq_ignore_ascii_case("TABLE")
                                        || w2.value.eq_ignore_ascii_case("TABLES"))
                        )
                    {
                        return Some("UNLOCK");
                    }
                }
            }
            None
        }
        _ => None,
    }
}

/// Check recursively whether a routine body attempts to create another stored
/// routine/trigger/event (`CREATE PROCEDURE|FUNCTION|TRIGGER|EVENT`), which
/// MySQL forbids with error 1303 (`ER_SP_NO_RECURSIVE_CREATE`).
pub fn contains_nested_routine_create(stmt: &RoutineStmt) -> Option<&'static str> {
    match stmt {
        RoutineStmt::Block(b) => {
            for h in &b.handlers {
                if let Some(w) = contains_nested_routine_create(&h.body) {
                    return Some(w);
                }
            }
            for s in &b.stmts {
                if let Some(w) = contains_nested_routine_create(s) {
                    return Some(w);
                }
            }
            None
        }
        RoutineStmt::If {
            branches,
            else_stmts,
        } => branches
            .iter()
            .flat_map(|(_, stmts)| stmts)
            .chain(else_stmts)
            .find_map(contains_nested_routine_create),
        RoutineStmt::Case {
            whens, else_stmts, ..
        } => whens
            .iter()
            .flat_map(|(_, stmts)| stmts)
            .chain(else_stmts)
            .find_map(contains_nested_routine_create),
        RoutineStmt::While { stmts, .. }
        | RoutineStmt::Loop { stmts, .. }
        | RoutineStmt::Repeat { stmts, .. } => {
            stmts.iter().find_map(contains_nested_routine_create)
        }
        RoutineStmt::Sql(sql) => {
            let toks = tokenize_spans(sql).ok()?;
            let first = toks.first()?;
            if let Token::Word(w) = &first.token {
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("CREATE") {
                    for tok in toks.iter().skip(1).take(10) {
                        if let Token::Word(kw) = &tok.token {
                            if kw.quote_style.is_none() {
                                if kw.value.eq_ignore_ascii_case("PROCEDURE") {
                                    return Some("PROCEDURE");
                                }
                                if kw.value.eq_ignore_ascii_case("FUNCTION") {
                                    return Some("FUNCTION");
                                }
                                if kw.value.eq_ignore_ascii_case("TRIGGER") {
                                    return Some("TRIGGER");
                                }
                                if kw.value.eq_ignore_ascii_case("EVENT") {
                                    return Some("EVENT");
                                }
                                if matches!(
                                    kw.value.to_ascii_uppercase().as_str(),
                                    "TABLE"
                                        | "TEMPORARY"
                                        | "VIEW"
                                        | "DATABASE"
                                        | "SCHEMA"
                                        | "INDEX"
                                        | "UNIQUE"
                                        | "FULLTEXT"
                                        | "SPATIAL"
                                        | "USER"
                                        | "ROLE"
                                        | "TABLESPACE"
                                        | "SERVER"
                                ) {
                                    return None;
                                }
                            }
                        }
                    }
                }
            }
            None
        }
        _ => None,
    }
}

/// Return `true` if `stmt` contains any `RETURN` statement (MySQL 1313:
/// `RETURN is only allowed in a FUNCTION` — rejected in triggers and procedures).
pub fn contains_return(stmt: &RoutineStmt) -> bool {
    match stmt {
        RoutineStmt::Return { .. } => true,
        RoutineStmt::Block(b) => {
            b.handlers.iter().any(|h| contains_return(&h.body))
                || b.stmts.iter().any(contains_return)
        }
        RoutineStmt::If {
            branches,
            else_stmts,
        } => {
            branches.iter().any(|(_, s)| s.iter().any(contains_return))
                || else_stmts.iter().any(contains_return)
        }
        RoutineStmt::Case {
            whens, else_stmts, ..
        } => {
            whens.iter().any(|(_, s)| s.iter().any(contains_return))
                || else_stmts.iter().any(contains_return)
        }
        RoutineStmt::While { stmts, .. }
        | RoutineStmt::Loop { stmts, .. }
        | RoutineStmt::Repeat { stmts, .. } => stmts.iter().any(contains_return),
        _ => false,
    }
}

/// Collect every SQL statement / query / expression string inside a routine body
/// (used by `LOCK TABLES` prelocking to discover tables and nested stored functions).
pub fn collect_routine_sql_fragments<'a>(stmt: &'a RoutineStmt, out: &mut Vec<&'a str>) {
    match stmt {
        RoutineStmt::Block(b) => {
            for v in &b.vars {
                if let Some(ref d) = v.default_sql {
                    out.push(d);
                }
            }
            for c in &b.cursors {
                out.push(&c.query_sql);
            }
            for h in &b.handlers {
                collect_routine_sql_fragments(&h.body, out);
            }
            for s in &b.stmts {
                collect_routine_sql_fragments(s, out);
            }
        }
        RoutineStmt::If {
            branches,
            else_stmts,
        } => {
            for (cond, stmts) in branches {
                out.push(cond);
                for s in stmts {
                    collect_routine_sql_fragments(s, out);
                }
            }
            for s in else_stmts {
                collect_routine_sql_fragments(s, out);
            }
        }
        RoutineStmt::Case {
            operand_sql,
            whens,
            else_stmts,
        } => {
            if let Some(op) = operand_sql {
                out.push(op);
            }
            for (w, stmts) in whens {
                out.push(w);
                for s in stmts {
                    collect_routine_sql_fragments(s, out);
                }
            }
            for s in else_stmts {
                collect_routine_sql_fragments(s, out);
            }
        }
        RoutineStmt::While {
            cond_sql, stmts, ..
        } => {
            out.push(cond_sql);
            for s in stmts {
                collect_routine_sql_fragments(s, out);
            }
        }
        RoutineStmt::Loop { stmts, .. } => {
            for s in stmts {
                collect_routine_sql_fragments(s, out);
            }
        }
        RoutineStmt::Repeat {
            stmts, until_sql, ..
        } => {
            for s in stmts {
                collect_routine_sql_fragments(s, out);
            }
            out.push(until_sql);
        }
        RoutineStmt::Return { expr_sql: Some(e) } => out.push(e),
        RoutineStmt::Signal { items, .. } | RoutineStmt::Resignal { items, .. } => {
            for (_, expr) in items {
                out.push(expr);
            }
        }
        RoutineStmt::SelectInto { select_sql, .. } => out.push(select_sql),
        RoutineStmt::Sql(s) => out.push(s),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_compound_handler_and_semicolon_in_string() {
        let body = r#"
            BEGIN
                DECLARE x INT DEFAULT 0;
                DECLARE msg VARCHAR(64) DEFAULT 'a; b; FETCH c INTO x; END';
                DECLARE dup CONDITION FOR 1062;
                DECLARE CONTINUE HANDLER FOR SQLEXCEPTION, dup BEGIN
                    SET x = x + 1;
                    SET @handled = 'yes; ok';
                END;
                INSERT INTO t VALUES (1, msg);
            END
        "#;
        let parsed = parse_routine_body(body).unwrap();
        let RoutineStmt::Block(b) = parsed else {
            panic!("expected Block");
        };
        assert_eq!(b.vars.len(), 2);
        assert_eq!(
            b.vars[1].default_sql.as_deref(),
            Some("'a; b; FETCH c INTO x; END'")
        );
        assert_eq!(b.conditions.len(), 1);
        assert_eq!(b.conditions[0].name, "dup");
        assert_eq!(b.conditions[0].value, ConditionValue::MysqlError(1062));
        assert_eq!(b.handlers.len(), 1);
        assert_eq!(b.handlers[0].action, HandlerAction::Continue);
        assert_eq!(
            b.handlers[0].conditions,
            vec![
                HandlerCondition::SqlException,
                HandlerCondition::Named("dup".to_string())
            ]
        );
        assert!(matches!(&*b.handlers[0].body, RoutineStmt::Block(hb) if hb.stmts.len() == 2));
        assert_eq!(b.stmts.len(), 1);
    }

    #[test]
    fn test_parse_loops_labels_signal_resignal() {
        let body = r#"
            outer_lbl: BEGIN
                DECLARE i INT DEFAULT 0;
                lp: LOOP
                    SET i = i + 1;
                    IF i = 2 THEN ITERATE lp; END IF;
                    IF i >= 5 THEN LEAVE lp; END IF;
                END LOOP lp;
                rep: REPEAT
                    SET i = i - 1;
                UNTIL i <= 0 END REPEAT rep;
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'boom; bang', MYSQL_ERRNO = 9999;
                RESIGNAL SET MESSAGE_TEXT = 're-boom';
            END outer_lbl
        "#;
        let parsed = parse_routine_body(body).unwrap();
        let RoutineStmt::Block(b) = parsed else {
            panic!("expected Block");
        };
        assert_eq!(b.label.as_deref(), Some("outer_lbl"));
        assert_eq!(b.stmts.len(), 4);
        assert!(matches!(&b.stmts[0], RoutineStmt::Loop { label: Some(l), .. } if l == "lp"));
        assert!(matches!(&b.stmts[1], RoutineStmt::Repeat { label: Some(l), .. } if l == "rep"));
        assert!(matches!(
            &b.stmts[2],
            RoutineStmt::Signal {
                target: SignalTarget::SqlState(s),
                items
            } if s == "45000" && items.len() == 2
        ));
        assert!(matches!(
            &b.stmts[3],
            RoutineStmt::Resignal { target: None, items } if items.len() == 1
        ));
    }

    #[test]
    fn test_invalid_label_errors() {
        let err = parse_routine_body("BEGIN LEAVE missing; END").unwrap_err();
        assert_eq!(err.code, 1308);
        let err = parse_routine_body("b: BEGIN ITERATE b; END b").unwrap_err();
        assert_eq!(err.code, 1308);
        let err = parse_routine_body("b: BEGIN END wrong").unwrap_err();
        assert_eq!(err.code, 1310);
    }

    #[test]
    fn test_extract_select_into_multi_and_quoted_vars() {
        let p1 = extract_select_into("SELECT a, COUNT(*) INTO @g, @c FROM t GROUP BY a")
            .unwrap()
            .unwrap();
        assert_eq!(p1.select_sql, "SELECT a, COUNT(*) FROM t GROUP BY a");
        assert_eq!(
            p1.targets,
            vec![
                IntoTarget::UserVar("g".to_string()),
                IntoTarget::UserVar("c".to_string()),
            ]
        );

        let p2 = extract_select_into("SELECT 6, 7 INTO @'j 1', @`j 2`")
            .unwrap()
            .unwrap();
        assert_eq!(p2.select_sql, "SELECT 6, 7");
        assert_eq!(
            p2.targets,
            vec![
                IntoTarget::UserVar("j 1".to_string()),
                IntoTarget::UserVar("j 2".to_string()),
            ]
        );

        let p3 = extract_select_into("SELECT f2 FROM t WHERE id = 1 INTO v1, @u1 FOR UPDATE")
            .unwrap()
            .unwrap();
        assert_eq!(p3.select_sql, "SELECT f2 FROM t WHERE id = 1 FOR UPDATE");
        assert_eq!(
            p3.targets,
            vec![
                IntoTarget::Local("v1".to_string()),
                IntoTarget::UserVar("u1".to_string()),
            ]
        );

        // Must ignore INSERT INTO and INTO inside subqueries
        assert!(extract_select_into("INSERT INTO t VALUES (1)")
            .unwrap()
            .is_none());
        assert!(extract_select_into("SELECT 1 INTO OUTFILE '/tmp/x'")
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_parse_create_procedure_single_ddl_and_function() {
        let p = parse_create_routine("CREATE PROCEDURE p() CREATE INDEX i ON t (a)")
            .unwrap()
            .unwrap();
        assert_eq!(p.kind, RoutineKind::Procedure);
        assert_eq!(p.name, "p");
        assert_eq!(
            p.body,
            RoutineStmt::Sql("CREATE INDEX i ON t (a)".to_string())
        );

        let f = parse_create_routine(
            "CREATE DEFINER = 'u'@'localhost' FUNCTION db1.f1(a INT, b DECIMAL(5, 2)) \
             RETURNS VARCHAR(20) CHARSET utf8mb4 DETERMINISTIC SQL SECURITY INVOKER \
             BEGIN IF a > 0 THEN RETURN 'pos'; ELSE RETURN 'neg'; END IF; END",
        )
        .unwrap()
        .unwrap();
        assert_eq!(f.kind, RoutineKind::Function);
        assert_eq!(f.name, "db1.f1");
        assert_eq!(f.params.len(), 2);
        assert_eq!(f.params[1].data_type, "DECIMAL(5, 2)");
        assert_eq!(f.returns_type.as_deref(), Some("VARCHAR(20)"));
        assert_eq!(f.sql_security, Some(SqlSecurity::Invoker));
        assert!(matches!(f.body, RoutineStmt::Block(_)));

        // DEFINER lookahead must not misclassify CREATE VIEW containing the word `function`
        assert!(parse_create_routine(
            "CREATE DEFINER = root@localhost VIEW v AS SELECT function FROM t"
        )
        .unwrap()
        .is_none());
        // RETURNS SET('a','b') must not treat SET as a body-start statement
        let f_set = parse_create_routine("CREATE FUNCTION f_set() RETURNS SET('a','b') RETURN 'a'")
            .unwrap()
            .unwrap();
        assert_eq!(f_set.returns_type.as_deref(), Some("SET('a','b')"));
    }

    #[test]
    fn test_extract_select_item_raw_texts() {
        assert_eq!(
            extract_select_item_raw_texts("SELECT COUNT(*), f1(), GET_LOCK('t', 0) FROM t"),
            Some(vec![
                "COUNT(*)".to_string(),
                "f1()".to_string(),
                "GET_LOCK('t', 0)".to_string(),
            ])
        );
        assert_eq!(
            extract_select_item_raw_texts(
                "WITH c AS (SELECT 1, 2) SELECT a + 1, CONCAT(a, ' ', b) FROM c"
            ),
            Some(vec!["a + 1".to_string(), "CONCAT(a, ' ', b)".to_string(),])
        );
        assert_eq!(
            extract_select_item_raw_texts("select 1 /*!32301 +1 */, 1 /*!999999 +1 */;"),
            Some(vec!["1   +1".to_string(), "1".to_string()])
        );
        assert_eq!(
            extract_select_item_raw_texts("(SELECT f1(1, 2)) UNION (SELECT f2(3, 4))"),
            Some(vec!["f1(1, 2)".to_string()])
        );
    }
}
