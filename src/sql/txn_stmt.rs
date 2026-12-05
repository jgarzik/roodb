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
    Comma,
    Semicolon,
    /// Anything else, which no transaction statement has.
    Other,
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
                    _ => Tok::Other,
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
                let before = self.at;
                self.at += 1;
                let mode = self.access()?;
                if access.is_some_and(|a| a != mode) {
                    self.at = before;
                    return Err(self.error());
                }
                access = Some(mode);
            } else {
                return Err(self.error());
            }
            if !self.eat_comma() {
                return Ok(TxnStmt::Start {
                    consistent_snapshot,
                    access,
                });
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
        assert_eq!(
            near("START TRANSACTION READ ONLY, READ WRITE"),
            "READ WRITE"
        );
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
}
