//! Transaction statements, parsed by one small grammar for every path a
//! statement comes by (a client's text, a prepared statement, a routine's
//! body): MySQL 8.0's forms, which the general SQL parser does not keep
//! (`AND NO CHAIN`, `RELEASE`, `WITH CONSISTENT SNAPSHOT`, the scope of
//! `SET TRANSACTION`).
//!
//! ```text
//! BEGIN [WORK]
//! START TRANSACTION [mode [, mode] ...]
//!     mode: WITH CONSISTENT SNAPSHOT | READ WRITE | READ ONLY
//! COMMIT [WORK] [AND [NO] CHAIN] [[NO] RELEASE]
//! ROLLBACK [WORK] [AND [NO] CHAIN] [[NO] RELEASE]
//! SAVEPOINT name
//! ROLLBACK [WORK] TO [SAVEPOINT] name
//! RELEASE SAVEPOINT name
//! SET [GLOBAL | SESSION | LOCAL] TRANSACTION characteristic [, characteristic]
//!     characteristic: ISOLATION LEVEL level | READ WRITE | READ ONLY
//!     level: REPEATABLE READ | READ COMMITTED | READ UNCOMMITTED | SERIALIZABLE
//! ```
//!
//! As in MySQL: `AND CHAIN` cannot be followed by `RELEASE`; `START
//! TRANSACTION` may repeat a mode but not name both access modes; `SET
//! TRANSACTION` names each characteristic at most once.

use crate::txn::IsolationLevel;

/// Whether a transaction may change data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    ReadWrite,
    ReadOnly,
}

/// What `SET TRANSACTION` changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnScope {
    /// `GLOBAL`: sessions that start from now on.
    Global,
    /// `SESSION` (or `LOCAL`): this session's transactions from the next on.
    Session,
    /// No keyword: the session's next transaction only.
    Next,
}

/// The characteristics a `SET TRANSACTION` names.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Characteristics {
    pub isolation: Option<IsolationLevel>,
    pub access: Option<Access>,
}

/// How a `COMMIT` or `ROLLBACK` asks to end: `Some` where it says so,
/// `None` where `completion_type` decides.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Completion {
    /// `AND CHAIN` / `AND NO CHAIN`: start a new transaction like it.
    pub chain: Option<bool>,
    /// `RELEASE` / `NO RELEASE`: close the connection afterwards.
    pub release: Option<bool>,
}

/// A transaction statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnStmt {
    /// `BEGIN [WORK]`, `START TRANSACTION [modes]`.
    Start {
        consistent_snapshot: bool,
        access: Option<Access>,
    },
    Commit(Completion),
    Rollback(Completion),
    Savepoint(String),
    RollbackToSavepoint(String),
    ReleaseSavepoint(String),
    SetTransaction {
        scope: TxnScope,
        characteristics: Characteristics,
    },
    /// `LOCK TABLE[S] table [[AS] alias] lock_type [, ...]`.
    LockTables(Vec<TableLockSpec>),
    /// `UNLOCK TABLE[S]`.
    UnlockTables,
}

/// One table of `LOCK TABLES`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableLockSpec {
    /// `database.` if given.
    pub database: Option<String>,
    pub table: String,
    pub alias: Option<String>,
    /// `WRITE` (or `LOW_PRIORITY WRITE`), else `READ [LOCAL]`.
    pub write: bool,
    /// `LOW_PRIORITY WRITE`, deprecated: a warning, otherwise `WRITE`.
    pub low_priority: bool,
}

/// A transaction statement that is not well formed (MySQL's error 1064):
/// where the parse stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyntaxError {
    /// The text from the first token not understood to the end.
    pub near: String,
}

impl SyntaxError {
    /// MySQL's message for it.
    pub fn message(&self) -> String {
        format!(
            "You have an error in your SQL syntax; check the manual that corresponds to your \
             MySQL server version for the right syntax to use near '{}' at line 1",
            self.near
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    /// A keyword or plain name, as written.
    Word(String),
    /// A backquoted name, without its quotes.
    Quoted(String),
    /// A quoted string, without its quotes, escapes undone.
    Str(String),
    Comma,
    Semicolon,
    /// Any other character (`@`, `.`, `=`, `:`, `-`, ...).
    Punct(char),
}

/// The tokens of `sql` with the byte offset each starts at; spaces and
/// comments skipped.
fn tokens(sql: &str) -> Vec<(Tok, usize)> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        let start = i;
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'#' || (c == b'-' && sql[i..].starts_with("-- ")) {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if sql[i..].starts_with("/*") {
            i = sql[i + 2..]
                .find("*/")
                .map_or(bytes.len(), |end| i + 2 + end + 2);
        } else if c == b'`' {
            let mut name = String::new();
            i += 1;
            loop {
                match bytes.get(i) {
                    None => break,
                    Some(b'`') if bytes.get(i + 1) == Some(&b'`') => {
                        name.push('`');
                        i += 2;
                    }
                    Some(b'`') => {
                        i += 1;
                        break;
                    }
                    Some(_) => {
                        let ch = sql[i..].chars().next().unwrap_or('\0');
                        name.push(ch);
                        i += ch.len_utf8();
                    }
                }
            }
            out.push((Tok::Quoted(name), start));
        } else if c == b'\'' || c == b'"' {
            let mut text = String::new();
            i += 1;
            loop {
                match bytes.get(i) {
                    None => break,
                    Some(&b) if b == c && bytes.get(i + 1) == Some(&c) => {
                        text.push(c as char);
                        i += 2;
                    }
                    Some(&b) if b == c => {
                        i += 1;
                        break;
                    }
                    Some(b'\\') if i + 1 < bytes.len() => {
                        let ch = sql[i + 1..].chars().next().unwrap_or('\0');
                        text.push(ch);
                        i += 1 + ch.len_utf8();
                    }
                    Some(_) => {
                        let ch = sql[i..].chars().next().unwrap_or('\0');
                        text.push(ch);
                        i += ch.len_utf8();
                    }
                }
            }
            out.push((Tok::Str(text), start));
        } else if c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80 {
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric()
                    || bytes[i] == b'_'
                    || bytes[i] == b'$'
                    || bytes[i] >= 0x80)
            {
                i += 1;
            }
            out.push((Tok::Word(sql[start..i].to_string()), start));
        } else {
            i += 1;
            out.push((
                match c {
                    b',' => Tok::Comma,
                    b';' => Tok::Semicolon,
                    _ => Tok::Punct(c as char),
                },
                start,
            ));
        }
    }
    out
}

struct Parser<'a> {
    sql: &'a str,
    toks: Vec<(Tok, usize)>,
    at: usize,
}

impl Parser<'_> {
    fn peek_is(&self, keyword: &str) -> bool {
        matches!(self.toks.get(self.at), Some((Tok::Word(w), _)) if w.eq_ignore_ascii_case(keyword))
    }

    /// Take `keyword` if it is next.
    fn eat(&mut self, keyword: &str) -> bool {
        let next = self.peek_is(keyword);
        if next {
            self.at += 1;
        }
        next
    }

    fn eat_comma(&mut self) -> bool {
        let next = matches!(self.toks.get(self.at), Some((Tok::Comma, _)));
        if next {
            self.at += 1;
        }
        next
    }

    fn error(&self) -> SyntaxError {
        let near = match self.toks.get(self.at) {
            Some((_, offset)) => self.sql[*offset..].trim_end().to_string(),
            None => String::new(),
        };
        SyntaxError { near }
    }

    fn expect(&mut self, keyword: &str) -> Result<(), SyntaxError> {
        if self.eat(keyword) {
            Ok(())
        } else {
            Err(self.error())
        }
    }

    /// A name: a plain word or a backquoted one.
    fn name(&mut self) -> Result<String, SyntaxError> {
        match self.toks.get(self.at) {
            Some((Tok::Word(w), _)) | Some((Tok::Quoted(w), _)) => {
                let name = w.clone();
                self.at += 1;
                Ok(name)
            }
            _ => Err(self.error()),
        }
    }

    /// The statement must end here (a `;` may close it).
    fn end(&mut self) -> Result<(), SyntaxError> {
        while matches!(self.toks.get(self.at), Some((Tok::Semicolon, _))) {
            self.at += 1;
        }
        if self.at == self.toks.len() {
            Ok(())
        } else {
            Err(self.error())
        }
    }

    /// `[AND [NO] CHAIN] [[NO] RELEASE]`
    fn completion(&mut self) -> Result<Completion, SyntaxError> {
        let mut completion = Completion::default();
        if self.eat("AND") {
            let no = self.eat("NO");
            self.expect("CHAIN")?;
            completion.chain = Some(!no);
        }
        if self.peek_is("NO")
            && matches!(self.toks.get(self.at + 1), Some((Tok::Word(w), _)) if w.eq_ignore_ascii_case("RELEASE"))
        {
            self.at += 2;
            completion.release = Some(false);
        } else if self.peek_is("RELEASE") {
            // A chained transaction cannot also close the connection.
            if completion.chain == Some(true) {
                return Err(self.error());
            }
            self.at += 1;
            completion.release = Some(true);
        }
        Ok(completion)
    }

    /// `READ WRITE` or `READ ONLY`, after `READ`.
    fn access(&mut self) -> Result<Access, SyntaxError> {
        if self.eat("WRITE") {
            Ok(Access::ReadWrite)
        } else if self.eat("ONLY") {
            Ok(Access::ReadOnly)
        } else {
            Err(self.error())
        }
    }

    fn isolation(&mut self) -> Result<IsolationLevel, SyntaxError> {
        if self.eat("REPEATABLE") {
            self.expect("READ")?;
            Ok(IsolationLevel::RepeatableRead)
        } else if self.eat("SERIALIZABLE") {
            Ok(IsolationLevel::Serializable)
        } else if self.eat("READ") {
            if self.eat("COMMITTED") {
                Ok(IsolationLevel::ReadCommitted)
            } else if self.eat("UNCOMMITTED") {
                Ok(IsolationLevel::ReadUncommitted)
            } else {
                Err(self.error())
            }
        } else {
            Err(self.error())
        }
    }

    fn start_modes(&mut self) -> Result<TxnStmt, SyntaxError> {
        let mut consistent_snapshot = false;
        let mut access = None;
        // READ ONLY and READ WRITE together: found, as in MySQL, once the
        // whole statement is read, so the error is at its end.
        let mut conflict = false;
        if self.at == self.toks.len() || matches!(self.toks[self.at].0, Tok::Semicolon) {
            return Ok(TxnStmt::Start {
                consistent_snapshot,
                access,
            });
        }
        loop {
            if self.eat("WITH") {
                self.expect("CONSISTENT")?;
                self.expect("SNAPSHOT")?;
                consistent_snapshot = true;
            } else if self.peek_is("READ") {
                self.at += 1;
                let mode = self.access()?;
                conflict |= access.is_some_and(|a| a != mode);
                access = Some(mode);
            } else {
                return Err(self.error());
            }
            if !self.eat_comma() {
                if conflict {
                    self.end()?;
                    return Err(SyntaxError {
                        near: String::new(),
                    });
                }
                return Ok(TxnStmt::Start {
                    consistent_snapshot,
                    access,
                });
            }
        }
    }

    /// What follows `LOCK TABLE[S]`.
    fn lock_tables(&mut self) -> Result<TxnStmt, SyntaxError> {
        let mut specs = Vec::new();
        loop {
            let first = self.name()?;
            let (database, table) = if matches!(self.toks.get(self.at), Some((Tok::Punct('.'), _)))
            {
                self.at += 1;
                (Some(first), self.name()?)
            } else {
                (None, first)
            };
            // An alias, unless the lock type comes next (those words are
            // reserved: they cannot be aliases without AS and quotes).
            let alias = if self.eat("AS") {
                Some(self.name()?)
            } else if self.peek_is("READ") || self.peek_is("WRITE") || self.peek_is("LOW_PRIORITY")
            {
                None
            } else {
                Some(self.name()?)
            };
            let (write, low_priority) = if self.eat("READ") {
                self.eat("LOCAL");
                (false, false)
            } else if self.eat("LOW_PRIORITY") {
                self.expect("WRITE")?;
                (true, true)
            } else {
                self.expect("WRITE")?;
                (true, false)
            };
            specs.push(TableLockSpec {
                database,
                table,
                alias,
                write,
                low_priority,
            });
            if !self.eat_comma() {
                return Ok(TxnStmt::LockTables(specs));
            }
        }
    }

    fn set_transaction(&mut self, scope: TxnScope) -> Result<TxnStmt, SyntaxError> {
        let mut characteristics = Characteristics::default();
        loop {
            let before = self.at;
            if self.eat("ISOLATION") {
                self.expect("LEVEL")?;
                let level = self.isolation()?;
                if characteristics.isolation.is_some() {
                    self.at = before;
                    return Err(self.error());
                }
                characteristics.isolation = Some(level);
            } else if self.eat("READ") {
                let mode = self.access()?;
                if characteristics.access.is_some() {
                    self.at = before;
                    return Err(self.error());
                }
                characteristics.access = Some(mode);
            } else {
                return Err(self.error());
            }
            if !self.eat_comma() {
                return Ok(TxnStmt::SetTransaction {
                    scope,
                    characteristics,
                });
            }
        }
    }
}

/// `sql` as a transaction statement: `None` if it is none (it is then some
/// other statement), `Some(Err)` if it is one but not well formed.
pub fn parse(sql: &str) -> Option<Result<TxnStmt, SyntaxError>> {
    let toks = tokens(sql);
    let first = match toks.first() {
        Some((Tok::Word(w), _)) => w.to_ascii_uppercase(),
        _ => return None,
    };
    let mut p = Parser { sql, toks, at: 1 };
    let stmt = match first.as_str() {
        "BEGIN" => {
            p.eat("WORK");
            Ok(TxnStmt::Start {
                consistent_snapshot: false,
                access: None,
            })
        }
        "START" => {
            if !p.eat("TRANSACTION") {
                return None;
            }
            p.start_modes()
        }
        "COMMIT" => {
            p.eat("WORK");
            p.completion().map(TxnStmt::Commit)
        }
        "ROLLBACK" => {
            p.eat("WORK");
            if p.eat("TO") {
                p.eat("SAVEPOINT");
                p.name().map(TxnStmt::RollbackToSavepoint)
            } else {
                p.completion().map(TxnStmt::Rollback)
            }
        }
        "SAVEPOINT" => p.name().map(TxnStmt::Savepoint),
        // `LOCK INSTANCE FOR BACKUP` and the like are not ours.
        "LOCK" => {
            if !(p.eat("TABLES") || p.eat("TABLE")) {
                return None;
            }
            p.lock_tables()
        }
        "UNLOCK" => {
            if !(p.eat("TABLES") || p.eat("TABLE")) {
                return None;
            }
            Ok(TxnStmt::UnlockTables)
        }
        "RELEASE" => {
            if !p.eat("SAVEPOINT") {
                return None;
            }
            p.name().map(TxnStmt::ReleaseSavepoint)
        }
        "SET" => {
            let scope = if p.eat("GLOBAL") {
                TxnScope::Global
            } else if p.eat("SESSION") || p.eat("LOCAL") {
                TxnScope::Session
            } else {
                TxnScope::Next
            };
            // `SET [scope] TRANSACTION ...`; any other SET is not ours.
            if !p.eat("TRANSACTION") {
                return None;
            }
            p.set_transaction(scope)
        }
        _ => return None,
    };
    Some(stmt.and_then(|stmt| p.end().map(|()| stmt)))
}

/// A transaction or constraint-check variable `SET` can assign.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnVar {
    Autocommit,
    TransactionIsolation,
    TransactionReadOnly,
    CompletionType,
    ForeignKeyChecks,
}

impl TxnVar {
    fn named(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "autocommit" => Self::Autocommit,
            "transaction_isolation" => Self::TransactionIsolation,
            "transaction_read_only" => Self::TransactionReadOnly,
            "completion_type" => Self::CompletionType,
            "foreign_key_checks" => Self::ForeignKeyChecks,
            _ => return None,
        })
    }

    /// The variable's name, as MySQL reports it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Autocommit => "autocommit",
            Self::TransactionIsolation => "transaction_isolation",
            Self::TransactionReadOnly => "transaction_read_only",
            Self::CompletionType => "completion_type",
            Self::ForeignKeyChecks => "foreign_key_checks",
        }
    }
}

/// The value assigned to a variable, as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VarValue {
    /// `DEFAULT`.
    Default,
    /// A name (`ON`, `CHAIN`, ...) or a quoted string.
    Text(String),
    /// A whole number.
    Int(i64),
    /// Anything else (a fraction, an expression): no transaction variable
    /// takes it.
    Other(String),
}

impl VarValue {
    /// The value as MySQL quotes it in error 1231.
    pub fn shown(&self) -> String {
        match self {
            Self::Default => "DEFAULT".to_string(),
            Self::Text(text) | Self::Other(text) => text.clone(),
            Self::Int(n) => n.to_string(),
        }
    }
}

/// One assignment of a `SET` statement to a transaction variable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VarAssignment {
    /// `GLOBAL`, `SESSION` (also `LOCAL` and no scope), or, for `SET
    /// @@transaction_isolation` and `@@transaction_read_only`, the next
    /// transaction only, as MySQL takes them.
    pub scope: TxnScope,
    pub var: TxnVar,
    pub value: VarValue,
}

impl Parser<'_> {
    /// Where the list item starting at token `from` ends: the next comma
    /// outside parentheses, a semicolon, or the end.
    fn item_end(&self, from: usize) -> usize {
        let mut depth = 0usize;
        let mut at = from;
        while let Some((tok, _)) = self.toks.get(at) {
            match tok {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') => depth = depth.saturating_sub(1),
                Tok::Comma if depth == 0 => break,
                Tok::Semicolon => break,
                _ => {}
            }
            at += 1;
        }
        at
    }

    /// The text of tokens `from..to`.
    fn text(&self, from: usize, to: usize) -> String {
        let start = self.toks.get(from).map_or(self.sql.len(), |t| t.1);
        let end = self.toks.get(to).map_or(self.sql.len(), |t| t.1);
        self.sql[start..end].trim().to_string()
    }

    fn peek_punct(&self, c: char) -> bool {
        matches!(self.toks.get(self.at), Some((Tok::Punct(p), _)) if *p == c)
    }

    /// `@@[GLOBAL. | SESSION. | LOCAL.]name` or `[GLOBAL | SESSION | LOCAL]
    /// name`, `= value`; `scope` is the keyword scope in force. `None` if it
    /// does not assign a transaction variable.
    fn assignment(&mut self, scope: &mut TxnScope) -> Option<VarAssignment> {
        let mut this_scope = *scope;
        let mut at_at = false;
        if self.peek_punct('@') {
            self.at += 1;
            if !self.peek_punct('@') {
                return None;
            }
            self.at += 1;
            at_at = true;
            if matches!(self.toks.get(self.at + 1), Some((Tok::Punct('.'), _))) {
                this_scope = if self.eat("GLOBAL") {
                    TxnScope::Global
                } else if self.eat("SESSION") || self.eat("LOCAL") {
                    TxnScope::Session
                } else {
                    return None;
                };
                self.at += 1;
                at_at = false;
            } else {
                this_scope = TxnScope::Session;
            }
        } else if self.eat("GLOBAL") {
            *scope = TxnScope::Global;
            this_scope = TxnScope::Global;
        } else if self.eat("SESSION") || self.eat("LOCAL") {
            *scope = TxnScope::Session;
            this_scope = TxnScope::Session;
        }
        let var = match self.toks.get(self.at) {
            Some((Tok::Word(w), _)) => TxnVar::named(w)?,
            _ => return None,
        };
        self.at += 1;
        // `SET @@transaction_isolation` (no scope) is for the next
        // transaction only, as `SET TRANSACTION` is.
        if at_at
            && matches!(
                var,
                TxnVar::TransactionIsolation | TxnVar::TransactionReadOnly
            )
        {
            this_scope = TxnScope::Next;
        }
        if self.peek_punct(':') {
            self.at += 1;
        }
        if !self.peek_punct('=') {
            return None;
        }
        self.at += 1;
        let value = self.value()?;
        Some(VarAssignment {
            scope: this_scope,
            var,
            value,
        })
    }

    fn value(&mut self) -> Option<VarValue> {
        let start = self.at;
        let negative = self.peek_punct('-');
        if negative {
            self.at += 1;
        }
        let value = match self.toks.get(self.at)? {
            (Tok::Str(text), _) => VarValue::Text(text.clone()),
            (Tok::Word(w), _) if w.eq_ignore_ascii_case("DEFAULT") && !negative => {
                VarValue::Default
            }
            // TRUE and FALSE are the numbers 1 and 0.
            (Tok::Word(w), _) if w.eq_ignore_ascii_case("TRUE") && !negative => VarValue::Int(1),
            (Tok::Word(w), _) if w.eq_ignore_ascii_case("FALSE") && !negative => VarValue::Int(0),
            (Tok::Word(w), _) => match w.parse::<i64>() {
                Ok(n) => VarValue::Int(if negative { -n } else { n }),
                Err(_) if !negative && !w.starts_with(|c: char| c.is_ascii_digit()) => {
                    VarValue::Text(w.clone())
                }
                Err(_) => VarValue::Other(w.clone()),
            },
            // `@x`, `(1)`, ...: an expression, gathered below.
            (Tok::Comma | Tok::Semicolon, _) => return None,
            _ => VarValue::Other(String::new()),
        };
        self.at += 1;
        // A value is one token (and its sign); more before the next comma
        // makes it something else (`1.5`, `1 + 1`).
        if matches!(&value, VarValue::Other(text) if text.is_empty())
            || !matches!(
                self.toks.get(self.at),
                None | Some((Tok::Comma, _)) | Some((Tok::Semicolon, _))
            )
        {
            let to = self.item_end(start);
            let text = self.text(start, to);
            self.at = to;
            return Some(VarValue::Other(text));
        }
        Some(value)
    }
}

/// A `SET` that assigns transaction variables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetVariables {
    /// Its assignments to `autocommit`, `transaction_isolation`,
    /// `transaction_read_only`, `completion_type`, in order.
    pub assignments: Vec<VarAssignment>,
    /// Its other assignments, as a `SET` of their own (a scope keyword in
    /// force carried over), if it has any.
    pub rest: Option<String>,
}

/// `sql` as a `SET` that assigns transaction variables (`autocommit`,
/// `transaction_isolation`, `transaction_read_only`, `completion_type`),
/// each `[GLOBAL | SESSION | LOCAL] name = value` or `@@[scope.]name =
/// value`; a scope keyword holds for the assignments after it. `None` if
/// it is not a `SET`, or assigns none of them.
pub fn parse_set_variables(sql: &str) -> Option<SetVariables> {
    let toks = tokens(sql);
    match toks.first() {
        Some((Tok::Word(w), _)) if w.eq_ignore_ascii_case("SET") => {}
        _ => return None,
    }
    // `SET TRANSACTION`, `SET NAMES`, `SET PASSWORD`, ...: not a list of
    // assignments this splits.
    if let Some((Tok::Word(w), _)) = toks.get(1) {
        if [
            "TRANSACTION",
            "NAMES",
            "PASSWORD",
            "CHARACTER",
            "CHARSET",
            "ROLE",
            "DEFAULT",
        ]
        .iter()
        .any(|k| w.eq_ignore_ascii_case(k))
        {
            return None;
        }
    }
    let mut p = Parser { sql, toks, at: 1 };
    let mut scope = TxnScope::Session;
    let mut assignments = Vec::new();
    let mut others = Vec::new();
    loop {
        let (at, kept_scope) = (p.at, scope);
        match p.assignment(&mut scope) {
            Some(assignment)
                if matches!(
                    p.toks.get(p.at),
                    None | Some((Tok::Comma, _)) | Some((Tok::Semicolon, _))
                ) =>
            {
                assignments.push(assignment)
            }
            _ => {
                // Some other variable's: kept as written.
                p.at = at;
                scope = kept_scope;
                let end = p.item_end(at);
                let text = p.text(at, end);
                let keyword = match p.toks.get(at) {
                    Some((Tok::Word(w), _)) => w.to_ascii_uppercase(),
                    _ => String::new(),
                };
                let own_scope = matches!(p.toks.get(at), Some((Tok::Punct('@'), _)))
                    || ["GLOBAL", "SESSION", "LOCAL", "PERSIST", "PERSIST_ONLY"]
                        .contains(&keyword.as_str());
                others.push(if scope == TxnScope::Global && !own_scope {
                    format!("GLOBAL {text}")
                } else {
                    text
                });
                // A keyword scope it names holds for what follows.
                match keyword.as_str() {
                    "GLOBAL" => scope = TxnScope::Global,
                    "SESSION" | "LOCAL" => scope = TxnScope::Session,
                    _ => {}
                }
                p.at = end;
            }
        }
        if !p.eat_comma() {
            break;
        }
    }
    p.end().ok()?;
    if assignments.is_empty() {
        return None;
    }
    Some(SetVariables {
        assignments,
        rest: (!others.is_empty()).then(|| format!("SET {}", others.join(", "))),
    })
}

/// The byte offsets of the `?` placeholders in `sql`: not those in a
/// string, a quoted name or a comment.
pub fn placeholders(sql: &str) -> Vec<usize> {
    tokens(sql)
        .into_iter()
        .filter(|(tok, _)| *tok == Tok::Punct('?'))
        .map(|(_, at)| at)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(sql: &str) -> TxnStmt {
        parse(sql)
            .unwrap_or_else(|| panic!("{sql}: not a transaction statement"))
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    }

    fn near(sql: &str) -> String {
        parse(sql).unwrap().unwrap_err().near
    }

    const PLAIN: TxnStmt = TxnStmt::Start {
        consistent_snapshot: false,
        access: None,
    };

    #[test]
    fn begin_and_start() {
        for sql in [
            "BEGIN",
            "begin work;",
            "START TRANSACTION",
            "start  transaction ;",
        ] {
            assert_eq!(ok(sql), PLAIN, "{sql}");
        }
        assert_eq!(
            ok("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"),
            TxnStmt::Start {
                consistent_snapshot: true,
                access: Some(Access::ReadOnly)
            }
        );
        assert_eq!(
            ok("START TRANSACTION READ ONLY, READ ONLY"),
            TxnStmt::Start {
                consistent_snapshot: false,
                access: Some(Access::ReadOnly)
            }
        );
        // Conflicting modes are found once the statement is read, as in
        // MySQL: the error is at its end.
        assert_eq!(near("START TRANSACTION READ ONLY, READ WRITE"), "");
        assert_eq!(
            near("START TRANSACTION READ ONLY, READ WRITE, WITH CONSISTENT SNAPSHOT"),
            ""
        );
        // A syntax error after them is reported where it is.
        assert_eq!(near("START TRANSACTION READ ONLY, READ WRITE, x"), "x");
        assert_eq!(near("START TRANSACTION READ"), "");
        assert_eq!(near("BEGIN WORK x"), "x");
        // T-SQL's BEGIN TRAN reaches here translated; anything else after
        // BEGIN is not a transaction statement of MySQL's.
        assert_eq!(near("BEGIN TRAN"), "TRAN");
        assert!(parse("START SLAVE").is_none());
    }

    #[test]
    fn commit_and_rollback() {
        let c = |chain, release| Completion { chain, release };
        assert_eq!(ok("COMMIT"), TxnStmt::Commit(c(None, None)));
        assert_eq!(ok("commit work"), TxnStmt::Commit(c(None, None)));
        assert_eq!(ok("COMMIT AND CHAIN"), TxnStmt::Commit(c(Some(true), None)));
        assert_eq!(
            ok("COMMIT WORK AND NO CHAIN NO RELEASE"),
            TxnStmt::Commit(c(Some(false), Some(false)))
        );
        assert_eq!(
            ok("ROLLBACK AND NO CHAIN RELEASE"),
            TxnStmt::Rollback(c(Some(false), Some(true)))
        );
        assert_eq!(
            ok("ROLLBACK RELEASE"),
            TxnStmt::Rollback(c(None, Some(true)))
        );
        assert_eq!(near("COMMIT AND CHAIN RELEASE"), "RELEASE");
        assert_eq!(near("COMMIT AND"), "");
    }

    #[test]
    fn savepoints() {
        assert_eq!(ok("SAVEPOINT a"), TxnStmt::Savepoint("a".into()));
        assert_eq!(ok("SAVEPOINT `my sp`"), TxnStmt::Savepoint("my sp".into()));
        for sql in [
            "ROLLBACK TO a",
            "ROLLBACK WORK TO SAVEPOINT a",
            "rollback to savepoint a;",
        ] {
            assert_eq!(ok(sql), TxnStmt::RollbackToSavepoint("a".into()), "{sql}");
        }
        assert_eq!(
            ok("RELEASE SAVEPOINT a"),
            TxnStmt::ReleaseSavepoint("a".into())
        );
        assert!(parse("RELEASE_LOCK('x')").is_none());
        assert_eq!(near("SAVEPOINT"), "");
    }

    #[test]
    fn set_transaction() {
        assert_eq!(
            ok("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"),
            TxnStmt::SetTransaction {
                scope: TxnScope::Next,
                characteristics: Characteristics {
                    isolation: Some(IsolationLevel::ReadCommitted),
                    access: None
                }
            }
        );
        assert_eq!(
            ok("set local transaction read only, isolation level serializable"),
            TxnStmt::SetTransaction {
                scope: TxnScope::Session,
                characteristics: Characteristics {
                    isolation: Some(IsolationLevel::Serializable),
                    access: Some(Access::ReadOnly)
                }
            }
        );
        assert_eq!(
            ok("SET GLOBAL TRANSACTION READ WRITE"),
            TxnStmt::SetTransaction {
                scope: TxnScope::Global,
                characteristics: Characteristics {
                    isolation: None,
                    access: Some(Access::ReadWrite)
                }
            }
        );
        assert_eq!(near("SET TRANSACTION READ ONLY, READ WRITE"), "READ WRITE");
        assert_eq!(
            near("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, ISOLATION LEVEL SERIALIZABLE"),
            "ISOLATION LEVEL SERIALIZABLE"
        );
        assert_eq!(near("SET TRANSACTION ISOLATION LEVEL SNAPSHOT"), "SNAPSHOT");
        for sql in [
            "SET autocommit = 0",
            "SET @x = 1",
            "SET SESSION sql_mode = ''",
        ] {
            assert!(parse(sql).is_none(), "{sql}");
        }
    }

    #[test]
    fn comments_are_skipped() {
        assert_eq!(ok("/* c */ BEGIN -- x\n"), PLAIN);
        assert_eq!(ok("COMMIT # done"), TxnStmt::Commit(Completion::default()));
    }

    #[test]
    fn variable_assignments() {
        let a = |scope, var, value| VarAssignment { scope, var, value };
        assert_eq!(
            parse_set_variables("SET autocommit = 0")
                .unwrap()
                .assignments,
            [a(TxnScope::Session, TxnVar::Autocommit, VarValue::Int(0))]
        );
        assert_eq!(
            parse_set_variables(
                "SET @@transaction_isolation = 'READ-COMMITTED', @@SESSION.transaction_read_only := ON"
            )
            .unwrap().assignments,
            [
                a(
                    TxnScope::Next,
                    TxnVar::TransactionIsolation,
                    VarValue::Text("READ-COMMITTED".into())
                ),
                a(
                    TxnScope::Session,
                    TxnVar::TransactionReadOnly,
                    VarValue::Text("ON".into())
                )
            ]
        );
        // A scope keyword holds for what follows it.
        assert_eq!(
            parse_set_variables("SET GLOBAL completion_type = DEFAULT, autocommit = -1")
                .unwrap()
                .assignments,
            [
                a(TxnScope::Global, TxnVar::CompletionType, VarValue::Default),
                a(TxnScope::Global, TxnVar::Autocommit, VarValue::Int(-1))
            ]
        );
        assert_eq!(
            parse_set_variables("SET @@global.autocommit = 1.5")
                .unwrap()
                .assignments,
            [a(
                TxnScope::Global,
                TxnVar::Autocommit,
                VarValue::Other("1.5".into())
            )]
        );
        assert_eq!(
            parse_set_variables("SET autocommit = @on, completion_type = TRUE")
                .unwrap()
                .assignments,
            [
                a(
                    TxnScope::Session,
                    TxnVar::Autocommit,
                    VarValue::Other("@on".into())
                ),
                a(TxnScope::Session, TxnVar::CompletionType, VarValue::Int(1))
            ]
        );
        assert_eq!(
            parse_set_variables("set @@autocommit=1;")
                .unwrap()
                .assignments,
            [a(TxnScope::Session, TxnVar::Autocommit, VarValue::Int(1))]
        );
        // Mixed with other variables: those go on as a SET of their own.
        let mixed = parse_set_variables(
            "SET GLOBAL autocommit = IF(1, 0, 1), sql_mode = 'A,B', @x = (1, 2), SESSION completion_type = 0",
        )
        .unwrap();
        assert_eq!(
            mixed.assignments,
            [
                a(
                    TxnScope::Global,
                    TxnVar::Autocommit,
                    VarValue::Other("IF(1, 0, 1)".into())
                ),
                a(TxnScope::Session, TxnVar::CompletionType, VarValue::Int(0))
            ]
        );
        assert_eq!(
            mixed.rest.as_deref(),
            Some("SET GLOBAL sql_mode = 'A,B', @x = (1, 2)")
        );
        assert!(
            parse_set_variables("SET foreign_key_checks = 0").is_some_and(|s| s.assignments
                == vec![a(
                    TxnScope::Session,
                    TxnVar::ForeignKeyChecks,
                    VarValue::Int(0)
                )]
                && s.rest.is_none())
        );
        assert!(parse_set_variables(
            "SET GLOBAL foreign_key_checks = OFF, @@foreign_key_checks = ON"
        )
        .is_some_and(|s| s.assignments
            == vec![
                a(
                    TxnScope::Global,
                    TxnVar::ForeignKeyChecks,
                    VarValue::Text("OFF".into())
                ),
                a(
                    TxnScope::Session,
                    TxnVar::ForeignKeyChecks,
                    VarValue::Text("ON".into())
                ),
            ]
            && s.rest.is_none()));
        for sql in [
            "SET sql_mode = ''",
            "SET @x = 1",
            "SET TRANSACTION READ ONLY",
            "SET NAMES utf8mb4",
            "SET PERSIST autocommit = 1",
            "SELECT 1",
        ] {
            assert!(parse_set_variables(sql).is_none(), "{sql}");
        }
    }

    #[test]
    fn placeholder_offsets() {
        let sql = "SET @a = ?, @b = '?' /* ? */, `?` = \"\\'?\", c = ? # ?";
        let at = placeholders(sql);
        assert_eq!(at.len(), 2);
        assert!(at.iter().all(|&i| &sql[i..i + 1] == "?"));
        assert_eq!(at[0], sql.find("= ?").unwrap() + 2);
        assert_eq!(at[1], sql.rfind("c = ?").unwrap() + 4);
    }

    #[test]
    fn lock_tables() {
        let spec =
            |database: Option<&str>, table: &str, alias: Option<&str>, write, low_priority| {
                TableLockSpec {
                    database: database.map(str::to_string),
                    table: table.to_string(),
                    alias: alias.map(str::to_string),
                    write,
                    low_priority,
                }
            };
        assert_eq!(
            parse(
                "LOCK TABLES t1 READ, db.t2 AS a WRITE, t3 b READ LOCAL, `t 4` LOW_PRIORITY WRITE;"
            ),
            Some(Ok(TxnStmt::LockTables(vec![
                spec(None, "t1", None, false, false),
                spec(Some("db"), "t2", Some("a"), true, false),
                spec(None, "t3", Some("b"), false, false),
                spec(None, "t 4", None, true, true),
            ])))
        );
        assert_eq!(
            parse("lock table t write"),
            Some(Ok(TxnStmt::LockTables(vec![spec(
                None, "t", None, true, false
            )])))
        );
        assert_eq!(parse("UNLOCK TABLES"), Some(Ok(TxnStmt::UnlockTables)));
        assert_eq!(parse("unlock table;"), Some(Ok(TxnStmt::UnlockTables)));
        assert_eq!(near("LOCK TABLES t"), "");
        assert_eq!(near("LOCK TABLES t READ WRITE"), "WRITE");
        assert_eq!(near("LOCK TABLES t LOW_PRIORITY READ"), "READ");
        assert_eq!(near("LOCK TABLES t READ,"), "");
        assert_eq!(near("UNLOCK TABLES t"), "t");
        assert_eq!(parse("LOCK INSTANCE FOR BACKUP"), None);
        assert_eq!(parse("UNLOCK INSTANCE"), None);
    }
}
