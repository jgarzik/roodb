//! SQL parser wrapper around sqlparser crate

use std::borrow::Cow;
use std::sync::LazyLock;

use sqlparser::ast::Statement;
use sqlparser::dialect::MySqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser as SqlParser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer, Word};

use crate::sql::error::{SqlError, SqlResult};

/// Zero-allocation ASCII case-insensitive substring check (`needle_upper` must be ASCII uppercase).
fn contains_ascii_ci(haystack: &str, needle_upper: &str) -> bool {
    let h = haystack.as_bytes();
    let n = needle_upper.as_bytes();
    if n.is_empty() {
        return true;
    }
    if n.len() > h.len() {
        return false;
    }
    h.windows(n.len())
        .any(|w| w.iter().zip(n).all(|(&a, &b)| a.to_ascii_uppercase() == b))
}

/// Replace standalone `ZEROFILL` keywords outside string/backtick literals with
/// `COMMENT '__roodb_zerofill__'` so `sqlparser` preserves the column attribute.
fn replace_zerofill_outside_quotes(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let mut out: Option<String> = None;
    let mut last = 0usize;
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            i += 1;
            continue;
        }
        if i + 8 <= bytes.len()
            && bytes[i..i + 8].eq_ignore_ascii_case(b"ZEROFILL")
            && (i > 0 && bytes[i - 1].is_ascii_whitespace())
            && (i + 8 == bytes.len()
                || !(bytes[i + 8].is_ascii_alphanumeric() || bytes[i + 8] == b'_'))
        {
            let buf = out.get_or_insert_with(|| String::with_capacity(sql.len() + 32));
            buf.push_str(&sql[last..i]);
            buf.push_str("COMMENT '");
            buf.push_str(ZEROFILL_SENTINEL);
            buf.push('\'');
            i += 8;
            last = i;
            continue;
        }
        i += 1;
    }
    match out {
        Some(mut buf) => {
            buf.push_str(&sql[last..]);
            Cow::Owned(buf)
        }
        None => Cow::Borrowed(sql),
    }
}

/// Sentinel comment payload emitted by the SQL preprocessor to preserve
/// MySQL's `ZEROFILL` column attribute through `sqlparser`.
pub const ZEROFILL_SENTINEL: &str = "__roodb_zerofill__";
/// Sentinel comment payloads emitted by `normalize_index_syntax` for
/// `VISIBLE` / `INVISIBLE` index options (which `sqlparser` 0.61 does not
/// parse directly inside `parse_index_options`).
pub const INDEX_VISIBLE_SENTINEL: &str = "__ROODB_VISIBLE__";
pub const INDEX_INVISIBLE_SENTINEL: &str = "__ROODB_INVISIBLE__";
/// Sentinel column-name prefix used to carry `ALTER TABLE ... RENAME INDEX`
/// through `sqlparser` 0.61's `RenameColumn` AST node.
pub const ALTER_RENAME_INDEX_PREFIX: &str = "__roodb_idx__";
/// Sentinel column-name prefix used to carry `ALTER TABLE ... ALTER INDEX ...
/// VISIBLE|INVISIBLE` through `sqlparser` 0.61's `AlterColumn` AST node.
pub const ALTER_INDEX_VIS_PREFIX: &str = "__roodb_idx_vis__";
/// Sentinel column-name prefix used to carry `ALTER TABLE ... ALTER CHECK|CONSTRAINT
/// <name> [NOT] ENFORCED` through `sqlparser` 0.61's `AlterColumn` AST node.
pub const ALTER_CHECK_ENF_PREFIX: &str = "__roodb_chk_enf__";
/// Sentinel constraint-name prefix used to carry `ALTER TABLE ... DROP CHECK <name>`
/// through `sqlparser` 0.61's `DropConstraint` AST node.
pub const ALTER_DROP_CHECK_PREFIX: &str = "__roodb_drop_chk__";
/// Sentinel prefixes used to carry `ALGORITHM` / `LOCK` options on
/// `DROP INDEX name ON table` through `sqlparser` 0.61's `Statement::Drop`.
pub const DROP_INDEX_ALG_PREFIX: &str = "__roodb_alg__";
pub const DROP_INDEX_LOCK_PREFIX: &str = "__roodb_lock__";
/// Sentinel first identifier used to carry `SHOW {INDEX|INDEXES|KEYS}` through
/// `sqlparser` 0.61's `Statement::ShowCreate { obj_type: Event, .. }`.
pub const SHOW_INDEX_SENTINEL: &str = "__roodb_show_index__";
/// Sentinel first table name used to carry `CHECK TABLE t1 [, t2 ...]` through
/// `sqlparser` 0.61's `Statement::Drop { object_type: Table, names, .. }`.
pub const CHECK_TABLE_SENTINEL: &str = "__roodb_check_table__";
/// Sentinel aliases used to carry `UPDATE ... ORDER BY ...` through
/// `sqlparser` 0.61's `Statement::Update { returning, .. }`.
pub const UPDATE_ORDER_ASC_SENTINEL: &str = "__roodb_upd_ord_asc__";
pub const UPDATE_ORDER_DESC_SENTINEL: &str = "__roodb_upd_ord_desc__";
/// Sentinel alias used to carry `UPDATE IGNORE` / `DELETE IGNORE` through
/// `sqlparser` 0.61's `returning` clause.
pub const DML_IGNORE_SENTINEL: &str = "__roodb_dml_ignore__";
/// Sentinel database name prefix used to carry `ALTER DATABASE [db] ...`
/// through `sqlparser` 0.61's `Statement::CreateDatabase`.
pub const ALTER_DB_SENTINEL: &str = "__roodb_alter_db__";
/// Sentinel column names used to carry `ALTER TABLE ... [DEFAULT] CHARACTER SET / COLLATE`
/// and `ALTER TABLE ... CONVERT TO CHARACTER SET` through `AlterColumn`.
pub const ALTER_TBL_CHARSET_SENTINEL: &str = "__roodb_tbl_charset__";
pub const ALTER_TBL_CONVERT_SENTINEL: &str = "__roodb_tbl_convert__";
/// Sentinel collation name emitted for MySQL's column-level `BINARY` attribute
/// (e.g. `VARCHAR(10) BINARY`), resolved to the column charset's binary collation.
pub const BINARY_COLLATE_SENTINEL: &str = "__roodb_binary__";

/// `sql`'s statements, read by sqlparser's MySQL dialect with a user
/// variable named by a quoted name read as MySQL reads it (see
/// [`join_quoted_user_variables`]).
pub fn parse_statements(sql: &str) -> Result<Vec<Statement>, ParserError> {
    let dialect = MySqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .with_unescape(true)
        .tokenize_with_location()?;
    join_quoted_user_variables(&mut tokens);
    SqlParser::new(&dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()
}

/// Make each user variable named by a quoted name, `@` right before a
/// backquoted name or a string (`@`c d``, `@'c d'`, `@"c d"`), one word
/// as a plain `@name` is: `@` and the name backquoted (`@`c d``), so it
/// parses wherever a plain `@name` does and prints back as it reads.
/// [`user_variable_key`] reads the name. Not `@` after an account's
/// user name (`'u'@'h'`, `u @'h'`): a string, a quoted name or a word
/// that is not a keyword, which no user variable follows.
pub fn join_quoted_user_variables(tokens: &mut Vec<TokenWithSpan>) {
    fn names_account_user(token: &Token) -> bool {
        match token {
            Token::SingleQuotedString(_) | Token::DoubleQuotedString(_) => true,
            Token::Word(w) => w.quote_style.is_some() || w.keyword == Keyword::NoKeyword,
            _ => false,
        }
    }
    let mut prev: Option<usize> = None;
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i].token == Token::AtSign
            && !prev.is_some_and(|p| names_account_user(&tokens[p].token))
        {
            let name = match tokens.get(i + 1).map(|t| &t.token) {
                Some(Token::Word(w)) if w.quote_style == Some('`') => Some(w.value.clone()),
                Some(Token::SingleQuotedString(s)) | Some(Token::DoubleQuotedString(s)) => {
                    Some(s.clone())
                }
                _ => None,
            };
            if let Some(name) = name {
                let span = tokens[i].span.union(&tokens[i + 1].span);
                tokens[i] = TokenWithSpan {
                    token: Token::Word(Word {
                        value: format!("@`{}`", name.replace('`', "``")),
                        quote_style: None,
                        keyword: Keyword::NoKeyword,
                    }),
                    span,
                };
                tokens.remove(i + 1);
            }
        }
        if !matches!(tokens[i].token, Token::Whitespace(_)) {
            prev = Some(i);
        }
        i += 1;
    }
}

/// A user variable's name as RooDB keys it, from the text after its `@`
/// as [`parse_statements`] leaves it: a plain name, or a backquoted one
/// with its quotes taken off and a doubled backquote read as one.
/// Lower-cased: MySQL's user variable names ignore letter case.
pub fn user_variable_key(text: &str) -> String {
    match text.strip_prefix('`').and_then(|t| t.strip_suffix('`')) {
        Some(inner) => inner.replace("``", "`").to_lowercase(),
        None => text.to_lowercase(),
    }
}

/// `text`, one user variable as written in SQL (`@a`, `@`c d``, `@'c d'`,
/// `@"c d"`), as [`user_variable_key`] keys it; `None` if `text` is not
/// one user variable.
pub fn user_variable_ref(text: &str) -> Option<String> {
    let dialect = MySqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, text)
        .with_unescape(true)
        .tokenize_with_location()
        .ok()?;
    join_quoted_user_variables(&mut tokens);
    let mut significant = tokens
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)));
    let first = significant.next()?;
    if significant.next().is_some() {
        return None;
    }
    match first.token {
        Token::Word(w) if w.quote_style.is_none() => {
            let name = w.value.strip_prefix('@')?;
            (!name.is_empty() && !name.starts_with('@')).then(|| user_variable_key(name))
        }
        _ => None,
    }
}

/// SQL parser
pub struct Parser;

impl Parser {
    /// Parse a single SQL statement
    pub fn parse_one(sql: &str) -> SqlResult<Statement> {
        // Normalize MySQL-specific syntax that sqlparser doesn't handle
        let normalized = Self::normalize_mysql_syntax(sql);
        // Reject CREATE FULLTEXT/SPATIAL INDEX explicitly with MySQL error 1235.
        {
            let mut words = normalized.split_whitespace();
            if words
                .next()
                .is_some_and(|w| w.eq_ignore_ascii_case("CREATE"))
                && words.next().is_some_and(|w| {
                    w.eq_ignore_ascii_case("FULLTEXT") || w.eq_ignore_ascii_case("SPATIAL")
                })
                && words
                    .next()
                    .is_some_and(|w| w.eq_ignore_ascii_case("INDEX"))
            {
                return Err(SqlError::NotSupportedYet(
                    "FULLTEXT and SPATIAL indexes".to_string(),
                ));
            }
        }
        let mut ast = parse_statements(&normalized)?;

        // Fix DIV associativity: sqlparser's MySQL dialect makes DIV right-associative
        // (parses `A DIV B / C` as `A DIV (B / C)` instead of `(A DIV B) / C`).
        // Walk the AST and rotate DIV chains to be left-associative.
        for stmt in &mut ast {
            Self::fix_div_associativity_stmt(stmt);
        }

        if ast.is_empty() {
            // Distinguish empty query from comment-only query.
            // sqlparser strips comments, so if the original had content but
            // no statements, it was comment-only.
            let stripped = normalized.trim().trim_end_matches(';').trim();
            if !stripped.is_empty() {
                return Err(SqlError::CommentOnly);
            }
            return Err(SqlError::EmptyQuery);
        }
        if ast.len() > 1 {
            return Err(SqlError::Parse(
                "Multiple statements not supported".to_string(),
            ));
        }

        Ok(ast.into_iter().next().unwrap())
    }
    /// Normalize MySQL-specific syntax that sqlparser doesn't handle:
    /// - `) charset xxx` → `) DEFAULT CHARSET=xxx`
    /// - CREATE PROCEDURE name() BEGIN → CREATE PROCEDURE name() AS BEGIN
    ///   (sqlparser expects AS before BEGIN for procedure bodies)
    /// - DECLARE var TYPE [DEFAULT expr]; → SET var = expr; (inside procedure bodies)
    ///   (sqlparser's MySQL dialect only supports DECLARE ... CURSOR FOR ...)
    // MySQL-compatible version for /*!NNNNN*/ comments (80045 = 8.0.45)
    const MYSQL_VERSION_ID: u64 = 80045;

    /// Process MySQL conditional comments (`/*!...*/`).
    ///
    /// MySQL rules:
    /// - `/*!NNNNN code */` where NNNNN is exactly 5 digits: if server version >= NNNNN,
    ///   execute `code`; otherwise treat as comment (strip).
    /// - `/*!code */` (no 5-digit prefix): execute `code` unconditionally.
    ///
    /// sqlparser's `tokenize_comment_hints` incorrectly strips ALL leading digits
    /// (not just exactly 5), so we must handle this before sqlparser sees the SQL.
    fn normalize_conditional_comments(sql: &str) -> Cow<'_, str> {
        if !sql.contains("/*!") {
            return Cow::Borrowed(sql);
        }
        let mut result = String::with_capacity(sql.len());
        let bytes = sql.as_bytes();
        let len = bytes.len();
        let mut i = 0;

        while i < len {
            // Look for /*! pattern
            if i + 2 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' && bytes[i + 2] == b'!' {
                // Find the matching */
                let content_start = i + 3; // after "/*!"
                let mut end = content_start;
                while end + 1 < len {
                    if bytes[end] == b'*' && bytes[end + 1] == b'/' {
                        break;
                    }
                    end += 1;
                }
                if end + 1 >= len {
                    // Unclosed comment — leave as-is for parser to report error
                    result.push_str(&sql[i..]);
                    break;
                }

                let inner = &sql[content_start..end]; // content between /*! and */
                let closing = end + 2; // position after */
                                       // Check if inner starts with exactly 5 digits
                let digit_count = inner.bytes().take_while(|b| b.is_ascii_digit()).count();
                if digit_count >= 5 {
                    // Has a version number (first 5 digits)
                    let version_str = &inner[..5];
                    let version: u64 = version_str.parse().unwrap_or(0);
                    let code = &inner[5..];
                    if Self::MYSQL_VERSION_ID >= version {
                        // Our version >= required: include the code
                        result.push(' ');
                        result.push_str(code);
                        result.push(' ');
                    }
                    // else: strip entirely (our version is too old)
                } else {
                    // No 5-digit version prefix: include content unconditionally
                    result.push(' ');
                    result.push_str(inner);
                    result.push(' ');
                }

                i = closing;
            } else {
                result.push(sql[i..].chars().next().unwrap());
                i += sql[i..].chars().next().unwrap().len_utf8();
            }
        }

        Cow::Owned(result)
    }

    fn normalize_mysql_syntax(sql: &str) -> Cow<'_, str> {
        use regex::Regex;

        static RE_SHARE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bLOCK\s+IN\s+SHARE\s+MODE\s*;?\s*$").unwrap());
        static RE_OF: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(
                r"(?i)\bFOR\s+(UPDATE|SHARE)\s+OF\s+([`\w.]+(?:\s*,\s*[`\w.]+)+)((?:\s+NOWAIT|\s+SKIP\s+LOCKED)?)\s*;?\s*$",
            )
            .unwrap()
        });
        static RE_DO: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^\s*DO\s+").unwrap());
        static RE_SCHEMA: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bSCHEMA\s*\(\s*\)").unwrap());
        static RE_MOD_FN: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bMOD\s*\(").unwrap());
        static RE_MOD_INFIX: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bMOD\b").unwrap());
        static RE_INSERT_FN: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bINSERT\s*\(").unwrap());
        // MySQL's `DROP [TEMPORARY] TABLES` is `DROP [TEMPORARY] TABLE`.
        static RE_DROP_TABLES: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)^(\s*DROP\s+(?:TEMPORARY\s+)?TABLE)S\b").unwrap());
        // MySQL's `FLUSH TABLE` is `FLUSH TABLES`.
        static RE_FLUSH_TABLE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)^(\s*FLUSH\s+(?:LOCAL\s+|NO_WRITE_TO_BINLOG\s+)?TABLE)\b").unwrap()
        });
        static RE_BLOB_SIZE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\b(BLOB|TEXT)\s*\(\s*\d+\s*\)").unwrap());
        static RE_LONG_BYTE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bLONG\s+BYTE\b").unwrap());
        static RE_LONG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bLONG\b").unwrap());
        static RE_CHARSET: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\)\s+charset\s+(\w+)").unwrap());
        static RE_EXPLAIN_TRADITIONAL: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)^(\s*(?:EXPLAIN|DESC|DESCRIBE)\s+)FORMAT\s*(?:=\s*|\s+)TRADITIONAL\b")
                .unwrap()
        });

        #[inline]
        fn apply_owned(cur: &mut Cow<'_, str>, next: Cow<'_, str>) {
            if let Cow::Owned(s) = next {
                *cur = Cow::Owned(s);
            }
        }

        // Process conditional comments first, before any other normalization
        let mut cur = Self::normalize_conditional_comments(sql);

        // sqlparser 0.61 parses FORMAT=TREE / FORMAT=JSON but rejects FORMAT=TRADITIONAL.
        if contains_ascii_ci(&cur, "TRADITIONAL") {
            let next = RE_EXPLAIN_TRADITIONAL.replace(&cur, "$1").into_owned();
            if next != *cur {
                cur = Cow::Owned(next);
            }
        }

        // LOCK IN SHARE MODE is the older spelling of FOR SHARE.
        if contains_ascii_ci(&cur, "LOCK") {
            let next = RE_SHARE.replace(&cur, "FOR SHARE").into_owned();
            if next != *cur {
                cur = Cow::Owned(next);
            }
        }

        // `FOR UPDATE OF a, b` names several tables in one locking clause.
        if contains_ascii_ci(&cur, "FOR") && RE_OF.is_match(&cur) {
            let replaced = RE_OF
                .replace(&cur, |caps: &regex::Captures| {
                    caps[2]
                        .split(',')
                        .map(|name| format!("FOR {} OF {}{}", &caps[1], name.trim(), &caps[3]))
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .into_owned();
            cur = Cow::Owned(replaced);
        }

        // DO expr → SELECT expr (evaluate and discard result)
        let trimmed_start = cur.trim_start();
        if trimmed_start.len() >= 3
            && trimmed_start.as_bytes()[0..2].eq_ignore_ascii_case(b"DO")
            && trimmed_start.as_bytes()[2].is_ascii_whitespace()
        {
            let next = RE_DO.replace(&cur, "SELECT ");
            if let Cow::Owned(s) = next {
                cur = Cow::Owned(s);
            }
        }

        // SCHEMA() is a synonym for DATABASE()
        if contains_ascii_ci(&cur, "SCHEMA") {
            let next = match RE_SCHEMA.replace_all(&cur, "DATABASE()") {
                Cow::Borrowed(_) => None,
                Cow::Owned(s) => Some(s),
            };
            if let Some(s) = next {
                cur = Cow::Owned(s);
            }
        }

        // MOD is a keyword in sqlparser. Handle both MOD(x,y) function and x MOD y infix.
        if contains_ascii_ci(&cur, "MOD") {
            if let Cow::Owned(s) = RE_MOD_FN.replace_all(&cur, "_ROODB_MOD(") {
                cur = Cow::Owned(s);
            }
            if let Cow::Owned(s) = RE_MOD_INFIX.replace_all(&cur, "%") {
                cur = Cow::Owned(s);
            }
        }
        if contains_ascii_ci(&cur, "INSERT") {
            if let Cow::Owned(s) = RE_INSERT_FN.replace_all(&cur, "_ROODB_INSERT(") {
                cur = Cow::Owned(s);
            }
        }

        // MySQL `!expr` is NOT — sqlparser doesn't parse `!` as unary NOT in MySQL dialect.
        if cur.as_bytes().contains(&b'!') {
            let replaced = Self::replace_bang_outside_strings(&cur);
            cur = Cow::Owned(replaced);
        }

        // MySQL `DEFAULT` keyword in VALUES context → special marker for resolver
        if contains_ascii_ci(&cur, "VALUES") && contains_ascii_ci(&cur, "DEFAULT") {
            if let Cow::Owned(s) = Self::replace_default_in_values(&cur) {
                cur = Cow::Owned(s);
            }
        }

        if contains_ascii_ci(&cur, "FLUSH") {
            if let Cow::Owned(s) = RE_FLUSH_TABLE.replace(&cur, "${1}S") {
                cur = Cow::Owned(s);
            }
        }
        if cur.contains(":=") {
            if let Cow::Owned(s) = Self::replace_set_colon_equals(&cur) {
                cur = Cow::Owned(s);
            }
        }
        if contains_ascii_ci(&cur, "TABLES") {
            if let Cow::Owned(s) = RE_DROP_TABLES.replace(&cur, "$1") {
                cur = Cow::Owned(s);
            }
        }

        // MySQL ZEROFILL display attribute — preserve via sentinel COMMENT so the
        // resolver sets `ColumnTypeMeta { zerofill: true, unsigned: true }` and emits 1681.
        if contains_ascii_ci(&cur, "ZEROFILL") {
            if let Cow::Owned(s) = replace_zerofill_outside_quotes(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL BLOB(N) and TEXT(N) size hints
        if contains_ascii_ci(&cur, "BLOB") || contains_ascii_ci(&cur, "TEXT") {
            if let Cow::Owned(s) = RE_BLOB_SIZE.replace_all(&cur, "$1") {
                cur = Cow::Owned(s);
            }
        }

        // MySQL `LONG` type = MEDIUMTEXT, `LONG BYTE` = MEDIUMBLOB
        if contains_ascii_ci(&cur, "LONG") {
            if let Cow::Owned(s) = RE_LONG_BYTE.replace_all(&cur, "MEDIUMBLOB") {
                cur = Cow::Owned(s);
            }
            if RE_LONG.is_match(&cur) {
                let mut out = String::with_capacity(cur.len());
                let mut last = 0;
                for m in RE_LONG.find_iter(&cur) {
                    out.push_str(&cur[last..m.start()]);
                    let after = cur[m.end()..].trim_start();
                    let next_word = after.split_whitespace().next().unwrap_or("").to_uppercase();
                    if matches!(next_word.as_str(), "VARCHAR" | "BLOB" | "TEXT" | "BYTE") {
                        out.push_str(m.as_str());
                    } else {
                        out.push_str("MEDIUMTEXT");
                    }
                    last = m.end();
                }
                out.push_str(&cur[last..]);
                cur = Cow::Owned(out);
            }
        }

        // Replace bare `) charset <name>`
        if contains_ascii_ci(&cur, "CHARSET") {
            if let Cow::Owned(s) = RE_CHARSET.replace_all(&cur, ") DEFAULT CHARSET=$1") {
                cur = Cow::Owned(s);
            }
        }

        // Normalize CREATE PROCEDURE syntax before index/DML normalization so
        // single-statement procedures (`CREATE PROCEDURE p() UPDATE t1, t2 ...`)
        // already have `BEGIN ... END` when DML normalization scans them.
        if contains_ascii_ci(&cur, "PROCEDURE") {
            let s = Self::insert_procedure_as_keyword(&cur);
            if s != *cur {
                cur = Cow::Owned(s);
            }
            let s = Self::normalize_single_stmt_procedure(&cur);
            if s != *cur {
                cur = Cow::Owned(s);
            }
        }

        // Normalize MySQL index clauses (VISIBLE/INVISIBLE index options,
        // column-level `UNIQUE KEY` and `KEY`, `ALTER TABLE` index ops, and
        // `DROP INDEX name ON table`), plus UPDATE/DELETE syntax.
        if ((contains_ascii_ci(&cur, "CREATE") || contains_ascii_ci(&cur, "ALTER"))
            && (contains_ascii_ci(&cur, "VISIBLE")
                || contains_ascii_ci(&cur, "KEY")
                || contains_ascii_ci(&cur, "INDEX")
                || contains_ascii_ci(&cur, "DATABASE")
                || contains_ascii_ci(&cur, "SCHEMA")
                || contains_ascii_ci(&cur, "CHARACTER")
                || contains_ascii_ci(&cur, "CHARSET")
                || contains_ascii_ci(&cur, "COLLATE")
                || contains_ascii_ci(&cur, "CONVERT")
                || contains_ascii_ci(&cur, "BINARY")))
            || (contains_ascii_ci(&cur, "DROP") && contains_ascii_ci(&cur, "INDEX"))
            || (contains_ascii_ci(&cur, "SHOW")
                && (contains_ascii_ci(&cur, "INDEX") || contains_ascii_ci(&cur, "KEYS")))
            || (contains_ascii_ci(&cur, "CHECK") && contains_ascii_ci(&cur, "TABLE"))
            || contains_ascii_ci(&cur, "UPDATE")
            || contains_ascii_ci(&cur, "DELETE")
        {
            if let Cow::Owned(s) = Self::normalize_index_syntax(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // Normalize DECLARE / WHILE / FETCH inside procedure bodies only when BEGIN is present
        if contains_ascii_ci(&cur, "BEGIN") {
            let s = Self::normalize_declare_in_body(&cur);
            apply_owned(&mut cur, Cow::Owned(s));
        }

        // After DECLARE normalization, which writes `SET name = ...`.
        if contains_ascii_ci(&cur, "TRANSACTION") {
            if let Cow::Owned(s) = Self::quote_set_transaction_name(&cur) {
                cur = Cow::Owned(s);
            }
        }

        cur
    }

    /// Quote-aware normalizer for MySQL index clauses that `sqlparser` 0.61
    /// does not parse natively:
    /// - `VISIBLE` / `INVISIBLE` in index option positions (after `)`,
    ///   `COMMENT '...'`, `USING BTREE|HASH`, or another visibility keyword)
    ///   are rewritten to sentinel `COMMENT` options decoded by the resolver.
    /// - Inside `CREATE [TEMPORARY] TABLE (...)` column definitions (depth 1,
    ///   non-constraint clauses), `UNIQUE KEY` → `UNIQUE` and bare `KEY` →
    ///   `PRIMARY KEY`.
    fn normalize_index_syntax(sql: &str) -> Cow<'_, str> {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum TokKind {
            Word,
            LParen,
            RParen,
            Comma,
            SingleQuote,
            Other,
        }
        struct Tok {
            start: usize,
            end: usize,
            kind: TokKind,
        }

        // Lightweight quote-aware scan of tokens (byte offsets).
        let bytes = sql.as_bytes();
        let len = bytes.len();
        let mut toks: Vec<Tok> = Vec::new();
        let mut i = 0;
        while i < len {
            let b = bytes[i];
            if b.is_ascii_whitespace() {
                i += 1;
                continue;
            }
            if b == b'\'' || b == b'"' || b == b'`' {
                let q = b;
                let start = i;
                i += 1;
                while i < len {
                    if bytes[i] == b'\\' && q != b'`' && i + 1 < len {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == q {
                        if i + 1 < len && bytes[i + 1] == q {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                toks.push(Tok {
                    start,
                    end: i,
                    kind: if q == b'\'' {
                        TokKind::SingleQuote
                    } else {
                        TokKind::Other
                    },
                });
            } else if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
                let start = i;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
                let _ = start;
            } else if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
                i += 2;
                while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(len);
            } else if b == b'(' {
                toks.push(Tok {
                    start: i,
                    end: i + 1,
                    kind: TokKind::LParen,
                });
                i += 1;
            } else if b == b')' {
                toks.push(Tok {
                    start: i,
                    end: i + 1,
                    kind: TokKind::RParen,
                });
                i += 1;
            } else if b == b',' {
                toks.push(Tok {
                    start: i,
                    end: i + 1,
                    kind: TokKind::Comma,
                });
                i += 1;
            } else if b.is_ascii_alphabetic() || b == b'_' {
                let start = i;
                i += 1;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                toks.push(Tok {
                    start,
                    end: i,
                    kind: TokKind::Word,
                });
            } else {
                let start = i;
                i += 1;
                toks.push(Tok {
                    start,
                    end: i,
                    kind: TokKind::Other,
                });
            }
        }

        let word_eq = |idx: usize, upper: &str| -> bool {
            toks.get(idx).is_some_and(|t| {
                t.kind == TokKind::Word && sql[t.start..t.end].eq_ignore_ascii_case(upper)
            })
        };
        let is_ident_tok = |idx: usize| -> bool {
            toks.get(idx).is_some_and(|t| {
                t.kind == TokKind::Word
                    || (t.kind == TokKind::Other && sql.as_bytes()[t.start] == b'`')
            })
        };
        let unquote_ident = |t: &Tok| -> String {
            let raw = &sql[t.start..t.end];
            if raw.starts_with('`') && raw.ends_with('`') && raw.len() >= 2 {
                raw[1..raw.len() - 1].replace("``", "`")
            } else {
                raw.to_string()
            }
        };
        let quote_backtick = |s: &str| -> String { format!("`{}`", s.replace('`', "``")) };

        // Detect `CREATE [TEMPORARY] TABLE ... (` opening paren token index.
        let create_table_lparen: Option<usize> = if word_eq(0, "CREATE") {
            let mut k = 1;
            if word_eq(k, "TEMPORARY") {
                k += 1;
            }
            if word_eq(k, "TABLE") {
                toks.iter()
                    .enumerate()
                    .skip(k + 1)
                    .find(|(_, t)| t.kind == TokKind::LParen)
                    .map(|(idx, _)| idx)
            } else {
                None
            }
        } else {
            None
        };
        let is_alter_table = word_eq(0, "ALTER") && word_eq(1, "TABLE");
        let is_drop_index = word_eq(0, "DROP") && word_eq(1, "INDEX");

        // Collect `(byte_start, byte_end, replacement)` edits.
        let mut edits: Vec<(usize, usize, String)> = Vec::new();
        let mut depth: i32 = 0;
        let mut in_create_body = false;
        let mut clause_start_idx: Option<usize> = None;

        // Top-level `[EXPLAIN [FORMAT [=] ...]] UPDATE|DELETE ...` as well as
        // `UPDATE|DELETE` statements inside `BEGIN ... END` compound bodies
        // (stored procedures / triggers). Normalizes MySQL syntax `sqlparser`
        // 0.61 omits:
        // - `UPDATE [LOW_PRIORITY] [IGNORE] t1, t2 SET ... [ORDER BY ...] [LIMIT ...]`
        // - `DELETE [LOW_PRIORITY] [QUICK] [IGNORE] [t1.*, ...] FROM ... [USING ...]`
        {
            let mut stmt_starts: Vec<usize> = Vec::new();
            let mut top_k = 0;
            if word_eq(top_k, "EXPLAIN") || word_eq(top_k, "DESC") || word_eq(top_k, "DESCRIBE") {
                top_k += 1;
                if word_eq(top_k, "FORMAT") {
                    top_k += 1;
                    if toks
                        .get(top_k)
                        .is_some_and(|t| t.kind == TokKind::Other && &sql[t.start..t.end] == "=")
                    {
                        top_k += 1;
                    }
                    if top_k < toks.len() {
                        top_k += 1;
                    }
                }
            }
            if word_eq(top_k, "UPDATE") || word_eq(top_k, "DELETE") {
                stmt_starts.push(top_k);
            } else {
                let mut pd = 0i32;
                for (i, tok) in toks.iter().enumerate() {
                    match tok.kind {
                        TokKind::LParen => pd += 1,
                        TokKind::RParen => pd -= 1,
                        _ if pd == 0 && i > 0 && (word_eq(i, "UPDATE") || word_eq(i, "DELETE")) => {
                            let prev = &toks[i - 1];
                            let after_stmt_boundary = (prev.kind == TokKind::Other
                                && &sql[prev.start..prev.end] == ";")
                                || word_eq(i - 1, "BEGIN")
                                || word_eq(i - 1, "THEN")
                                || word_eq(i - 1, "ELSE")
                                || word_eq(i - 1, "DO")
                                || word_eq(i - 1, "REPEAT")
                                || word_eq(i - 1, "LOOP");
                            if after_stmt_boundary {
                                stmt_starts.push(i);
                            }
                        }
                        _ => {}
                    }
                }
            }

            let mut dml_edits: Vec<(usize, usize, String)> = Vec::new();
            for k in stmt_starts {
                let mut stmt_end_tok = toks.len();
                {
                    let mut sd = 0i32;
                    let mut case_depth = 0i32;
                    for (p, tok) in toks.iter().enumerate().skip(k + 1) {
                        match tok.kind {
                            TokKind::LParen => sd += 1,
                            TokKind::RParen => sd -= 1,
                            _ if sd == 0 => {
                                if word_eq(p, "CASE") {
                                    case_depth += 1;
                                } else if word_eq(p, "END") && case_depth > 0 {
                                    case_depth -= 1;
                                } else if (tok.kind == TokKind::Other
                                    && &sql[tok.start..tok.end] == ";")
                                    || (case_depth == 0
                                        && (word_eq(p, "END")
                                            || word_eq(p, "ELSE")
                                            || word_eq(p, "ELSEIF")
                                            || word_eq(p, "UNTIL")))
                                {
                                    stmt_end_tok = p;
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                }
                let stmt_end_byte = toks.get(stmt_end_tok).map(|t| t.start).unwrap_or(sql.len());

                if word_eq(k, "UPDATE") {
                    let mut mod_end = k + 1;
                    let mut saw_ignore = false;
                    while mod_end < stmt_end_tok {
                        if word_eq(mod_end, "LOW_PRIORITY") {
                            mod_end += 1;
                        } else if word_eq(mod_end, "IGNORE") {
                            saw_ignore = true;
                            mod_end += 1;
                        } else {
                            break;
                        }
                    }
                    let has_mods = mod_end > k + 1;

                    let mut d = 0i32;
                    let mut set_idx: Option<usize> = None;
                    let mut table_commas: Vec<usize> = Vec::new();
                    let mut ord_idx: Option<usize> = None;
                    let mut limit_tok: Option<usize> = None;
                    for (p, tok) in toks.iter().enumerate().take(stmt_end_tok).skip(mod_end) {
                        match tok.kind {
                            TokKind::LParen => d += 1,
                            TokKind::RParen => d -= 1,
                            TokKind::Comma if d == 0 && set_idx.is_none() => {
                                table_commas.push(p);
                            }
                            _ if d == 0 => {
                                if set_idx.is_none() && word_eq(p, "SET") {
                                    set_idx = Some(p);
                                } else if set_idx.is_some()
                                    && ord_idx.is_none()
                                    && word_eq(p, "ORDER")
                                    && p + 1 < stmt_end_tok
                                    && word_eq(p + 1, "BY")
                                {
                                    ord_idx = Some(p);
                                } else if set_idx.is_some()
                                    && limit_tok.is_none()
                                    && word_eq(p, "LIMIT")
                                {
                                    limit_tok = Some(p);
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }

                    if has_mods || !table_commas.is_empty() || ord_idx.is_some() {
                        let mut ret_items: Vec<String> = Vec::new();
                        let mut replace_span: Option<(usize, usize)> = None;

                        if let Some(op) = ord_idx {
                            let end_tok = limit_tok.unwrap_or(stmt_end_tok);
                            let mut item_ranges: Vec<(usize, usize)> = Vec::new();
                            let mut cur_start = op + 2;
                            let mut d3 = 0i32;
                            for (q, tok) in toks.iter().enumerate().take(end_tok).skip(op + 2) {
                                match tok.kind {
                                    TokKind::LParen => d3 += 1,
                                    TokKind::RParen => d3 -= 1,
                                    TokKind::Comma if d3 == 0 => {
                                        item_ranges.push((cur_start, q));
                                        cur_start = q + 1;
                                    }
                                    _ => {}
                                }
                            }
                            item_ranges.push((cur_start, end_tok));

                            let mut valid = !item_ranges.is_empty();
                            for (s_idx, e_idx) in item_ranges {
                                if s_idx >= e_idx {
                                    valid = false;
                                    break;
                                }
                                let (expr_end, sentinel) = if word_eq(e_idx - 1, "ASC") {
                                    (e_idx - 1, UPDATE_ORDER_ASC_SENTINEL)
                                } else if word_eq(e_idx - 1, "DESC") {
                                    (e_idx - 1, UPDATE_ORDER_DESC_SENTINEL)
                                } else {
                                    (e_idx, UPDATE_ORDER_ASC_SENTINEL)
                                };
                                if s_idx >= expr_end {
                                    valid = false;
                                    break;
                                }
                                let expr_sql = &sql[toks[s_idx].start..toks[expr_end - 1].end];
                                ret_items.push(format!("{expr_sql} AS {sentinel}"));
                            }
                            if valid {
                                replace_span = Some((toks[op].start, toks[end_tok - 1].end));
                            } else {
                                ret_items.clear();
                            }
                        }

                        if saw_ignore {
                            ret_items.push(format!("1 AS {DML_IGNORE_SENTINEL}"));
                            if replace_span.is_none() {
                                let pos = limit_tok
                                    .map(|idx| toks[idx].start)
                                    .unwrap_or(stmt_end_byte);
                                replace_span = Some((pos, pos));
                            }
                        }

                        if has_mods {
                            let del_end = if mod_end < stmt_end_tok {
                                toks[mod_end].start
                            } else {
                                stmt_end_byte
                            };
                            dml_edits.push((toks[k].end, del_end, " ".to_string()));
                        }
                        for comma_idx in table_commas {
                            let ctok = &toks[comma_idx];
                            dml_edits.push((ctok.start, ctok.end, " CROSS JOIN ".to_string()));
                        }
                        if let Some((r_start, r_end)) = replace_span {
                            let mut rep = String::new();
                            if r_start > 0
                                && !sql[..r_start].ends_with(|c: char| c.is_ascii_whitespace())
                            {
                                rep.push(' ');
                            }
                            rep.push_str("RETURNING ");
                            rep.push_str(&ret_items.join(", "));
                            if r_end < sql.len()
                                && !sql[r_end..]
                                    .starts_with(|c: char| c.is_ascii_whitespace() || c == ';')
                            {
                                rep.push(' ');
                            }
                            dml_edits.push((r_start, r_end, rep));
                        }
                    }
                } else if word_eq(k, "DELETE") {
                    let mut mod_end = k + 1;
                    let mut saw_ignore = false;
                    while mod_end < stmt_end_tok {
                        if word_eq(mod_end, "LOW_PRIORITY") || word_eq(mod_end, "QUICK") {
                            mod_end += 1;
                        } else if word_eq(mod_end, "IGNORE") {
                            saw_ignore = true;
                            mod_end += 1;
                        } else {
                            break;
                        }
                    }
                    let has_mods = mod_end > k + 1;

                    let mut drop_spans: Vec<(usize, usize)> = Vec::new();
                    let mut ret_insert_pos: Option<usize> = None;
                    let mut d = 0i32;
                    let mut from_idx: Option<usize> = None;
                    let mut using_idx: Option<usize> = None;
                    for (p, tok) in toks.iter().enumerate().take(stmt_end_tok).skip(mod_end) {
                        match tok.kind {
                            TokKind::LParen => d += 1,
                            TokKind::RParen => d -= 1,
                            _ if d == 0 => {
                                if from_idx.is_none() && word_eq(p, "FROM") {
                                    from_idx = Some(p);
                                } else if from_idx.is_some()
                                    && using_idx.is_none()
                                    && word_eq(p, "USING")
                                    && !word_eq(p.saturating_sub(1), "JOIN")
                                {
                                    if toks.get(p + 1).is_none_or(|t| t.kind != TokKind::LParen) {
                                        using_idx = Some(p);
                                    }
                                } else if ret_insert_pos.is_none()
                                    && ((word_eq(p, "ORDER")
                                        && p + 1 < stmt_end_tok
                                        && word_eq(p + 1, "BY"))
                                        || word_eq(p, "LIMIT"))
                                {
                                    ret_insert_pos = Some(tok.start);
                                }
                            }
                            _ => {}
                        }
                    }

                    let target_range = if let Some(fi) = from_idx {
                        if fi > mod_end {
                            Some((mod_end, fi))
                        } else {
                            using_idx.map(|ui| (fi + 1, ui))
                        }
                    } else {
                        None
                    };
                    if let Some((t_start, t_end)) = target_range {
                        let mut p = t_start;
                        while p + 1 < t_end {
                            if toks[p].kind == TokKind::Other
                                && &sql[toks[p].start..toks[p].end] == "."
                                && toks[p + 1].kind == TokKind::Other
                                && &sql[toks[p + 1].start..toks[p + 1].end] == "*"
                            {
                                drop_spans.push((toks[p].start, toks[p + 1].end));
                                p += 2;
                            } else {
                                p += 1;
                            }
                        }
                    }

                    if has_mods || !drop_spans.is_empty() {
                        if has_mods {
                            let del_end = if mod_end < stmt_end_tok {
                                toks[mod_end].start
                            } else {
                                stmt_end_byte
                            };
                            dml_edits.push((toks[k].end, del_end, " ".to_string()));
                        }
                        for (ds, de) in drop_spans {
                            dml_edits.push((ds, de, String::new()));
                        }
                        if saw_ignore {
                            let ins = ret_insert_pos.unwrap_or(stmt_end_byte);
                            let mut rep = String::new();
                            if ins > 0 && !sql[..ins].ends_with(|c: char| c.is_ascii_whitespace()) {
                                rep.push(' ');
                            }
                            rep.push_str(&format!("RETURNING 1 AS {DML_IGNORE_SENTINEL}"));
                            if ins < sql.len()
                                && !sql[ins..]
                                    .starts_with(|c: char| c.is_ascii_whitespace() || c == ';')
                            {
                                rep.push(' ');
                            }
                            dml_edits.push((ins, ins, rep));
                        }
                    }
                }
            }

            if !dml_edits.is_empty() {
                dml_edits.sort_by_key(|(s, e, _)| (*s, *e));
                let mut out = String::with_capacity(sql.len() + 48);
                let mut cursor = 0usize;
                for (s, e, rep) in dml_edits {
                    if s >= cursor {
                        out.push_str(&sql[cursor..s]);
                        out.push_str(&rep);
                        cursor = e;
                    }
                }
                out.push_str(&sql[cursor..]);
                if word_eq(0, "CREATE") {
                    return Cow::Owned(Self::normalize_index_syntax(&out).into_owned());
                }
                return Cow::Owned(out);
            }
        }

        // Top-level `CHECK TABLE [db.]t1 [, [db.]t2 ...] [FOR UPGRADE | QUICK | FAST | MEDIUM | EXTENDED | CHANGED]`
        if word_eq(0, "CHECK") && word_eq(1, "TABLE") && is_ident_tok(2) {
            let mut p = 2;
            let mut tables: Vec<String> = Vec::new();
            loop {
                if !is_ident_tok(p) {
                    break;
                }
                let first = quote_backtick(&unquote_ident(&toks[p]));
                p += 1;
                if toks
                    .get(p)
                    .is_some_and(|t| t.kind == TokKind::Other && &sql[t.start..t.end] == ".")
                    && is_ident_tok(p + 1)
                {
                    let second = quote_backtick(&unquote_ident(&toks[p + 1]));
                    p += 2;
                    tables.push(format!("{first}.{second}"));
                } else {
                    tables.push(first);
                }
                if toks.get(p).is_some_and(|t| t.kind == TokKind::Comma) {
                    p += 1;
                    continue;
                }
                break;
            }
            // Consume optional MySQL check options (`FOR UPGRADE`, `QUICK`, `FAST`, `MEDIUM`, `EXTENDED`, `CHANGED`).
            while p < toks.len() {
                if word_eq(p, "FOR") && word_eq(p + 1, "UPGRADE") {
                    p += 2;
                } else if word_eq(p, "QUICK")
                    || word_eq(p, "FAST")
                    || word_eq(p, "MEDIUM")
                    || word_eq(p, "EXTENDED")
                    || word_eq(p, "CHANGED")
                {
                    p += 1;
                } else {
                    break;
                }
            }
            let at_end =
                p == toks.len() || (p + 1 == toks.len() && &sql[toks[p].start..toks[p].end] == ";");
            if at_end && !tables.is_empty() {
                return Cow::Owned(format!(
                    "DROP TABLE {}, {}",
                    CHECK_TABLE_SENTINEL,
                    tables.join(", ")
                ));
            }
        }

        // Top-level `SHOW [EXTENDED] {INDEX | INDEXES | KEYS} {FROM | IN} [db.]tbl [{FROM | IN} db]`
        if word_eq(0, "SHOW") {
            let mut k = 1;
            if word_eq(k, "EXTENDED") {
                k += 1;
            }
            if (word_eq(k, "INDEX") || word_eq(k, "INDEXES") || word_eq(k, "KEYS"))
                && (word_eq(k + 1, "FROM") || word_eq(k + 1, "IN"))
                && is_ident_tok(k + 2)
            {
                let mut p = k + 2;
                let first_ident = unquote_ident(&toks[p]);
                p += 1;
                let mut second_ident: Option<String> = None;
                if toks
                    .get(p)
                    .is_some_and(|t| t.kind == TokKind::Other && &sql[t.start..t.end] == ".")
                    && is_ident_tok(p + 1)
                {
                    second_ident = Some(unquote_ident(&toks[p + 1]));
                    p += 2;
                }
                let mut trailing_db: Option<String> = None;
                if (word_eq(p, "FROM") || word_eq(p, "IN")) && is_ident_tok(p + 1) {
                    trailing_db = Some(unquote_ident(&toks[p + 1]));
                    p += 2;
                }
                let at_end = p == toks.len()
                    || (p + 1 == toks.len() && &sql[toks[p].start..toks[p].end] == ";");
                if at_end {
                    let rewritten = match (trailing_db, second_ident) {
                        (Some(db), Some(tbl)) => format!(
                            "SHOW CREATE EVENT {}.{}.{}",
                            SHOW_INDEX_SENTINEL,
                            quote_backtick(&db),
                            quote_backtick(&tbl)
                        ),
                        (Some(db), None) => format!(
                            "SHOW CREATE EVENT {}.{}.{}",
                            SHOW_INDEX_SENTINEL,
                            quote_backtick(&db),
                            quote_backtick(&first_ident)
                        ),
                        (None, Some(tbl)) => format!(
                            "SHOW CREATE EVENT {}.{}.{}",
                            SHOW_INDEX_SENTINEL,
                            quote_backtick(&first_ident),
                            quote_backtick(&tbl)
                        ),
                        (None, None) => format!(
                            "SHOW CREATE EVENT {}.{}",
                            SHOW_INDEX_SENTINEL,
                            quote_backtick(&first_ident)
                        ),
                    };
                    return Cow::Owned(rewritten);
                }
            }
        }

        // Top-level `ALTER DATABASE|SCHEMA [db] [DEFAULT] CHARACTER SET|CHARSET [=] cs [[DEFAULT] COLLATE [=] col]`
        if word_eq(0, "ALTER") && (word_eq(1, "DATABASE") || word_eq(1, "SCHEMA")) {
            let mut k = 2usize;
            let db_name = if is_ident_tok(k)
                && !word_eq(k, "DEFAULT")
                && !word_eq(k, "CHARACTER")
                && !word_eq(k, "CHARSET")
                && !word_eq(k, "COLLATE")
            {
                let name = unquote_ident(&toks[k]);
                k += 1;
                name
            } else {
                String::new()
            };
            let rest = if k < toks.len() {
                sql[toks[k].start..].trim()
            } else {
                ""
            };
            let sentinel = quote_backtick(&format!("{ALTER_DB_SENTINEL}{db_name}"));
            return Cow::Owned(format!("CREATE DATABASE {sentinel} {rest}"));
        }

        // Top-level `DROP INDEX name ON table [ALGORITHM [=] a] [LOCK [=] l]`
        if is_drop_index && toks.len() >= 5 && is_ident_tok(2) && word_eq(3, "ON") {
            // Replace `ON` with `,` so sqlparser parses `[index_name, table_name]`.
            edits.push((toks[3].start, toks[3].end, ",".to_string()));
            // Advance past table name (`tbl` or `db.tbl`).
            let mut k = 4;
            if is_ident_tok(k) {
                k += 1;
                if toks
                    .get(k)
                    .is_some_and(|t| t.kind == TokKind::Other && &sql[t.start..t.end] == ".")
                    && is_ident_tok(k + 1)
                {
                    k += 2;
                }
            }
            // Encode optional trailing `ALGORITHM [=] val` and `LOCK [=] val`.
            while k < toks.len() {
                if word_eq(k, "ALGORITHM") || word_eq(k, "LOCK") {
                    let prefix = if word_eq(k, "ALGORITHM") {
                        DROP_INDEX_ALG_PREFIX
                    } else {
                        DROP_INDEX_LOCK_PREFIX
                    };
                    let start = toks[k].start;
                    k += 1;
                    if toks
                        .get(k)
                        .is_some_and(|t| t.kind == TokKind::Other && &sql[t.start..t.end] == "=")
                    {
                        k += 1;
                    }
                    if let Some(val_tok) = toks.get(k) {
                        let val = unquote_ident(val_tok).to_ascii_uppercase();
                        edits.push((start, val_tok.end, format!(", {prefix}{val}")));
                        k += 1;
                        continue;
                    }
                }
                k += 1;
            }
        }

        let mut idx = 0usize;
        while idx < toks.len() {
            let tok = &toks[idx];
            if Some(idx) == create_table_lparen {
                in_create_body = true;
                depth = 1;
                clause_start_idx = Some(idx + 1);
                idx += 1;
                continue;
            }
            if in_create_body {
                match tok.kind {
                    TokKind::LParen => depth += 1,
                    TokKind::RParen => {
                        depth -= 1;
                        if depth == 0 {
                            in_create_body = false;
                            clause_start_idx = None;
                        }
                    }
                    TokKind::Comma if depth == 1 => {
                        clause_start_idx = Some(idx + 1);
                    }
                    _ => {}
                }
            } else if is_alter_table {
                match tok.kind {
                    TokKind::LParen => depth += 1,
                    TokKind::RParen => depth -= 1,
                    _ => {}
                }
            }

            if tok.kind != TokKind::Word {
                idx += 1;
                continue;
            }
            let text = &sql[tok.start..tok.end];

            // Anonymous `CONSTRAINT CHECK|FOREIGN|PRIMARY|UNIQUE` (MySQL allows omitting
            // the constraint symbol after CONSTRAINT; sqlparser requires an identifier).
            if ((in_create_body && depth == 1) || (is_alter_table && depth == 0))
                && text.eq_ignore_ascii_case("CONSTRAINT")
                && (word_eq(idx + 1, "CHECK")
                    || word_eq(idx + 1, "FOREIGN")
                    || word_eq(idx + 1, "PRIMARY")
                    || word_eq(idx + 1, "UNIQUE"))
            {
                edits.push((tok.start, tok.end, String::new()));
                idx += 1;
                continue;
            }

            // 0. ALTER TABLE index operations not natively parsed by sqlparser 0.61
            if is_alter_table && depth == 0 && idx >= 2 {
                // `DROP KEY <name>` -> `DROP INDEX <name>` (not `DROP PRIMARY KEY` or `DROP FOREIGN KEY`)
                if text.eq_ignore_ascii_case("DROP")
                    && word_eq(idx + 1, "KEY")
                    && is_ident_tok(idx + 2)
                {
                    edits.push((toks[idx + 1].start, toks[idx + 1].end, "INDEX".to_string()));
                    idx += 3;
                    continue;
                }
                // `RENAME INDEX|KEY <old> TO <new>` -> `RENAME COLUMN `__roodb_idx__<old>` TO <new>`
                if text.eq_ignore_ascii_case("RENAME")
                    && (word_eq(idx + 1, "INDEX") || word_eq(idx + 1, "KEY"))
                    && is_ident_tok(idx + 2)
                    && word_eq(idx + 3, "TO")
                    && is_ident_tok(idx + 4)
                {
                    let old_unquoted = unquote_ident(&toks[idx + 2]);
                    let sentinel =
                        quote_backtick(&format!("{ALTER_RENAME_INDEX_PREFIX}{old_unquoted}"));
                    edits.push((
                        toks[idx + 1].start,
                        toks[idx + 2].end,
                        format!("COLUMN {sentinel}"),
                    ));
                    idx += 5;
                    continue;
                }
                // `ALTER INDEX <name> VISIBLE|INVISIBLE` -> `ALTER COLUMN `__roodb_idx_vis__<name>` SET DEFAULT 'VISIBLE'|'INVISIBLE'`
                if text.eq_ignore_ascii_case("ALTER")
                    && word_eq(idx + 1, "INDEX")
                    && is_ident_tok(idx + 2)
                    && (word_eq(idx + 3, "VISIBLE") || word_eq(idx + 3, "INVISIBLE"))
                {
                    let name_unquoted = unquote_ident(&toks[idx + 2]);
                    let sentinel =
                        quote_backtick(&format!("{ALTER_INDEX_VIS_PREFIX}{name_unquoted}"));
                    let vis_lit = if word_eq(idx + 3, "INVISIBLE") {
                        "'INVISIBLE'"
                    } else {
                        "'VISIBLE'"
                    };
                    edits.push((
                        toks[idx + 1].start,
                        toks[idx + 3].end,
                        format!("COLUMN {sentinel} SET DEFAULT {vis_lit}"),
                    ));
                    idx += 4;
                    continue;
                }
                // `ALTER CHECK|CONSTRAINT <name> [NOT] ENFORCED` -> `ALTER COLUMN `__roodb_chk_enf__<name>` SET DEFAULT 'ENFORCED'|'NOT_ENFORCED'`
                if text.eq_ignore_ascii_case("ALTER")
                    && (word_eq(idx + 1, "CHECK") || word_eq(idx + 1, "CONSTRAINT"))
                    && is_ident_tok(idx + 2)
                {
                    if word_eq(idx + 3, "ENFORCED") {
                        let name_unquoted = unquote_ident(&toks[idx + 2]);
                        let sentinel =
                            quote_backtick(&format!("{ALTER_CHECK_ENF_PREFIX}{name_unquoted}"));
                        edits.push((
                            toks[idx + 1].start,
                            toks[idx + 3].end,
                            format!("COLUMN {sentinel} SET DEFAULT 'ENFORCED'"),
                        ));
                        idx += 4;
                        continue;
                    } else if word_eq(idx + 3, "NOT") && word_eq(idx + 4, "ENFORCED") {
                        let name_unquoted = unquote_ident(&toks[idx + 2]);
                        let sentinel =
                            quote_backtick(&format!("{ALTER_CHECK_ENF_PREFIX}{name_unquoted}"));
                        edits.push((
                            toks[idx + 1].start,
                            toks[idx + 4].end,
                            format!("COLUMN {sentinel} SET DEFAULT 'NOT_ENFORCED'"),
                        ));
                        idx += 5;
                        continue;
                    }
                }
                // `DROP CHECK <name>` -> `DROP CONSTRAINT `__roodb_drop_chk__<name>``
                if text.eq_ignore_ascii_case("DROP")
                    && word_eq(idx + 1, "CHECK")
                    && is_ident_tok(idx + 2)
                {
                    let name_unquoted = unquote_ident(&toks[idx + 2]);
                    let sentinel =
                        quote_backtick(&format!("{ALTER_DROP_CHECK_PREFIX}{name_unquoted}"));
                    edits.push((
                        toks[idx + 1].start,
                        toks[idx + 2].end,
                        format!("CONSTRAINT {sentinel}"),
                    ));
                    idx += 3;
                    continue;
                }
                // `CONVERT TO CHARACTER SET|CHARSET [=] cs [COLLATE [=] col]`
                if text.eq_ignore_ascii_case("CONVERT") && word_eq(idx + 1, "TO") {
                    let mut k = idx + 2;
                    let is_cs = if word_eq(k, "CHARACTER") && word_eq(k + 1, "SET") {
                        k += 2;
                        true
                    } else if word_eq(k, "CHARSET") {
                        k += 1;
                        true
                    } else {
                        false
                    };
                    if is_cs {
                        if toks.get(k).is_some_and(|t| {
                            t.kind == TokKind::Other && &sql[t.start..t.end] == "="
                        }) {
                            k += 1;
                        }
                        if is_ident_tok(k) {
                            let cs_name = unquote_ident(&toks[k]);
                            let mut end_tok = k;
                            k += 1;
                            let mut col_name = String::new();
                            if word_eq(k, "COLLATE") {
                                k += 1;
                                if toks.get(k).is_some_and(|t| {
                                    t.kind == TokKind::Other && &sql[t.start..t.end] == "="
                                }) {
                                    k += 1;
                                }
                                if is_ident_tok(k) {
                                    col_name = unquote_ident(&toks[k]);
                                    end_tok = k;
                                    k += 1;
                                }
                            }
                            let sentinel = quote_backtick(ALTER_TBL_CONVERT_SENTINEL);
                            let payload = format!("{cs_name}|{col_name}").replace('\'', "''");
                            edits.push((
                                toks[idx].start,
                                toks[end_tok].end,
                                format!("ALTER COLUMN {sentinel} SET DEFAULT '{payload}'"),
                            ));
                            idx = k;
                            continue;
                        }
                    }
                }
                // Top-level table option in ALTER TABLE (immediately after table name or `,`):
                // `[DEFAULT] CHARACTER SET|CHARSET [=] cs [[DEFAULT] COLLATE [=] col]`
                // or `[DEFAULT] COLLATE [=] col`
                let at_alter_clause_start = idx == 3
                    || (idx >= 5
                        && toks[3].kind == TokKind::Other
                        && &sql[toks[3].start..toks[3].end] == "."
                        && idx == 5)
                    || toks.get(idx - 1).is_some_and(|t| t.kind == TokKind::Comma);
                if at_alter_clause_start
                    && (text.eq_ignore_ascii_case("DEFAULT")
                        || text.eq_ignore_ascii_case("CHARACTER")
                        || text.eq_ignore_ascii_case("CHARSET")
                        || text.eq_ignore_ascii_case("COLLATE"))
                {
                    let mut k = idx;
                    let mut cs_name = String::new();
                    let mut col_name = String::new();
                    let mut end_tok = None;
                    let mut matched_any = false;
                    loop {
                        let start_k = k;
                        if word_eq(k, "DEFAULT") {
                            k += 1;
                        }
                        if word_eq(k, "CHARACTER") && word_eq(k + 1, "SET") {
                            k += 2;
                            if toks.get(k).is_some_and(|t| {
                                t.kind == TokKind::Other && &sql[t.start..t.end] == "="
                            }) {
                                k += 1;
                            }
                            if is_ident_tok(k) {
                                cs_name = unquote_ident(&toks[k]);
                                end_tok = Some(k);
                                k += 1;
                                matched_any = true;
                                continue;
                            }
                        } else if word_eq(k, "CHARSET") {
                            k += 1;
                            if toks.get(k).is_some_and(|t| {
                                t.kind == TokKind::Other && &sql[t.start..t.end] == "="
                            }) {
                                k += 1;
                            }
                            if is_ident_tok(k) {
                                cs_name = unquote_ident(&toks[k]);
                                end_tok = Some(k);
                                k += 1;
                                matched_any = true;
                                continue;
                            }
                        } else if word_eq(k, "COLLATE") {
                            k += 1;
                            if toks.get(k).is_some_and(|t| {
                                t.kind == TokKind::Other && &sql[t.start..t.end] == "="
                            }) {
                                k += 1;
                            }
                            if is_ident_tok(k) {
                                col_name = unquote_ident(&toks[k]);
                                end_tok = Some(k);
                                k += 1;
                                matched_any = true;
                                continue;
                            }
                        }
                        k = start_k;
                        break;
                    }
                    if matched_any {
                        if let Some(et) = end_tok {
                            let sentinel = quote_backtick(ALTER_TBL_CHARSET_SENTINEL);
                            let payload = format!("{cs_name}|{col_name}").replace('\'', "''");
                            edits.push((
                                toks[idx].start,
                                toks[et].end,
                                format!("ALTER COLUMN {sentinel} SET DEFAULT '{payload}'"),
                            ));
                            idx = k;
                            continue;
                        }
                    }
                }
            }

            // 0b. Column-level `CHARSET <cs>` -> `CHARACTER SET <cs>` and
            //     MySQL `VARCHAR(n) BINARY` / `CHAR(n) BINARY` / `TEXT BINARY` /
            //     `CHARACTER SET cs BINARY` -> `COLLATE __roodb_binary__`.
            if (in_create_body && depth == 1) || (is_alter_table && depth == 0) {
                if text.eq_ignore_ascii_case("CHARSET") && is_ident_tok(idx + 1) {
                    edits.push((tok.start, tok.end, "CHARACTER SET".to_string()));
                    idx += 2;
                    continue;
                }
                if text.eq_ignore_ascii_case("BINARY")
                    && idx > 0
                    && toks.get(idx + 1).is_none_or(|t| t.kind != TokKind::LParen)
                {
                    let prev_is_str_type_or_cs = match toks[idx - 1].kind {
                        TokKind::RParen => true,
                        TokKind::Word => {
                            let prev = &sql[toks[idx - 1].start..toks[idx - 1].end];
                            prev.eq_ignore_ascii_case("CHAR")
                                || prev.eq_ignore_ascii_case("VARCHAR")
                                || prev.eq_ignore_ascii_case("TEXT")
                                || prev.eq_ignore_ascii_case("TINYTEXT")
                                || prev.eq_ignore_ascii_case("MEDIUMTEXT")
                                || prev.eq_ignore_ascii_case("LONGTEXT")
                                || (idx >= 3
                                    && word_eq(idx - 3, "CHARACTER")
                                    && word_eq(idx - 2, "SET"))
                                || (idx >= 2 && word_eq(idx - 2, "CHARSET"))
                        }
                        _ => false,
                    };
                    if prev_is_str_type_or_cs {
                        edits.push((
                            tok.start,
                            tok.end,
                            format!("COLLATE {BINARY_COLLATE_SENTINEL}"),
                        ));
                        idx += 1;
                        continue;
                    }
                }
            }

            // 1. Index option VISIBLE / INVISIBLE (never inside a column definition)
            if text.eq_ignore_ascii_case("INVISIBLE") || text.eq_ignore_ascii_case("VISIBLE") {
                let in_column_def = in_create_body
                    && depth == 1
                    && clause_start_idx.is_some_and(|cstart| {
                        !(word_eq(cstart, "PRIMARY")
                            || word_eq(cstart, "UNIQUE")
                            || word_eq(cstart, "KEY")
                            || word_eq(cstart, "INDEX")
                            || word_eq(cstart, "CONSTRAINT")
                            || word_eq(cstart, "FOREIGN")
                            || word_eq(cstart, "CHECK")
                            || word_eq(cstart, "FULLTEXT")
                            || word_eq(cstart, "SPATIAL"))
                    });
                let is_index_opt_pos = !in_column_def
                    && idx > 0
                    && match toks[idx - 1].kind {
                        TokKind::RParen | TokKind::SingleQuote => true,
                        TokKind::Word => {
                            let prev = &sql[toks[idx - 1].start..toks[idx - 1].end];
                            prev.eq_ignore_ascii_case("BTREE")
                                || prev.eq_ignore_ascii_case("HASH")
                                || prev.eq_ignore_ascii_case("VISIBLE")
                                || prev.eq_ignore_ascii_case("INVISIBLE")
                        }
                        _ => false,
                    };
                if is_index_opt_pos {
                    let repl = if text.eq_ignore_ascii_case("INVISIBLE") {
                        "COMMENT '__ROODB_INVISIBLE__'"
                    } else {
                        "COMMENT '__ROODB_VISIBLE__'"
                    };
                    edits.push((tok.start, tok.end, repl.to_string()));
                    idx += 1;
                    continue;
                }
            }

            // 2. Column-level `UNIQUE KEY` and bare `KEY` inside CREATE TABLE body (depth 1).
            if in_create_body && depth == 1 && text.eq_ignore_ascii_case("KEY") {
                if let Some(cstart) = clause_start_idx {
                    if idx >= cstart + 2 {
                        let first_is_constraint = word_eq(cstart, "PRIMARY")
                            || word_eq(cstart, "UNIQUE")
                            || word_eq(cstart, "KEY")
                            || word_eq(cstart, "INDEX")
                            || word_eq(cstart, "CONSTRAINT")
                            || word_eq(cstart, "FOREIGN")
                            || word_eq(cstart, "CHECK")
                            || word_eq(cstart, "FULLTEXT")
                            || word_eq(cstart, "SPATIAL");
                        if !first_is_constraint {
                            if word_eq(idx - 1, "UNIQUE") {
                                // `col TYPE UNIQUE KEY` → drop redundant `KEY`
                                edits.push((tok.start, tok.end, String::new()));
                            } else if !word_eq(idx - 1, "PRIMARY")
                                && !word_eq(idx - 1, "FOREIGN")
                                && !word_eq(idx - 1, "FULLTEXT")
                                && !word_eq(idx - 1, "SPATIAL")
                            {
                                // `col TYPE KEY` → `col TYPE PRIMARY KEY`
                                edits.push((tok.start, tok.end, "PRIMARY KEY".to_string()));
                            }
                        }
                    }
                }
            }

            idx += 1;
        }

        if edits.is_empty() {
            return Cow::Borrowed(sql);
        }
        let mut out = String::with_capacity(sql.len() + 32);
        let mut last = 0;
        for (start, end, repl) in edits {
            out.push_str(&sql[last..start]);
            out.push_str(&repl);
            last = end;
        }
        out.push_str(&sql[last..]);
        Cow::Owned(out)
    }

    /// `SET transaction = ...` (or `:=`) at a statement's start (or right
    /// after the keyword that opens a block: `BEGIN`, `THEN`, `ELSE`, `DO`,
    /// `LOOP`, `REPEAT`) assigns a variable named `transaction`, as MySQL
    /// reads it (a routine's local, else an unknown system variable), not
    /// `SET TRANSACTION`: the name is quoted so sqlparser reads it so.
    /// Strings and comments are only text.
    fn quote_set_transaction_name(sql: &str) -> Cow<'_, str> {
        use sqlparser::tokenizer::{Token, Tokenizer};
        let dialect = sqlparser::dialect::MySqlDialect {};
        let Ok(tokens) = Tokenizer::new(&dialect, sql).tokenize_with_location() else {
            return Cow::Borrowed(sql);
        };
        let significant: Vec<_> = tokens
            .iter()
            .filter(|t| !matches!(t.token, Token::Whitespace(_)))
            .collect();
        let word = |i: usize| match significant.get(i).map(|t| &t.token) {
            Some(Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_ascii_uppercase()),
            _ => None,
        };
        let offset = crate::executor::procedure::byte_offsets(sql);
        let mut out = String::new();
        let mut copied = 0;
        for k in 0..significant.len() {
            let at_start = k == 0
                || matches!(significant[k - 1].token, Token::SemiColon)
                || matches!(
                    word(k - 1).as_deref(),
                    Some("BEGIN" | "THEN" | "ELSE" | "DO" | "LOOP" | "REPEAT")
                );
            if !at_start
                || word(k).as_deref() != Some("SET")
                || word(k + 1).as_deref() != Some("TRANSACTION")
                || !matches!(
                    significant.get(k + 2).map(|t| &t.token),
                    Some(Token::Eq | Token::Assignment)
                )
            {
                continue;
            }
            let span = significant[k + 1].span;
            let (Some(start), Some(end)) = (
                offset(span.start.line, span.start.column),
                offset(span.end.line, span.end.column),
            ) else {
                return Cow::Borrowed(sql);
            };
            if start < copied || end < start {
                return Cow::Borrowed(sql);
            }
            out.push_str(&sql[copied..start]);
            out.push('`');
            out.push_str(&sql[start..end]);
            out.push('`');
            copied = end;
        }
        if copied == 0 {
            return Cow::Borrowed(sql);
        }
        out.push_str(&sql[copied..]);
        Cow::Owned(out)
    }

    /// Replace `:=` with `=` where it assigns in a `SET` list: right after
    /// `SET name` or `, name` of the list (outside parentheses), as MySQL
    /// reads `SET @a := 1` and `UPDATE t SET a := 1`. Elsewhere `:=` is the
    /// assignment operator and stays; quoted text is left alone.
    fn replace_set_colon_equals(sql: &str) -> Cow<'_, str> {
        #[derive(Clone, Copy, PartialEq)]
        enum Tok {
            Set,
            Comma,
            Word,
            Other,
        }
        fn is_word_byte(b: u8) -> bool {
            b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'@' | b'.') || b >= 0x80
        }
        let bytes = sql.as_bytes();
        let mut edits = Vec::new();
        let (mut last, mut before) = (Tok::Other, Tok::Other);
        let mut set_depth: Option<usize> = None;
        let mut depth = 0usize;
        let mut i = 0;
        let push = |tok: Tok, last: &mut Tok, before: &mut Tok| {
            *before = *last;
            *last = tok;
        };
        while i < bytes.len() {
            let b = bytes[i];
            match b {
                b'\'' | b'"' | b'`' => {
                    // `@` right before a quoted name: one user variable,
                    // the word `@` already is.
                    let user_variable = i > 0 && bytes[i - 1] == b'@' && last == Tok::Word;
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'\\' && b != b'`' {
                            i += 2;
                            continue;
                        }
                        if bytes[i] == b {
                            if bytes.get(i + 1) == Some(&b) {
                                i += 2;
                                continue;
                            }
                            break;
                        }
                        i += 1;
                    }
                    i += 1;
                    if user_variable {
                        continue;
                    }
                    // A quoted name is a name.
                    let tok = if b == b'`' { Tok::Word } else { Tok::Other };
                    push(tok, &mut last, &mut before);
                }
                b'/' if bytes.get(i + 1) == Some(&b'*') => {
                    i += 2;
                    while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                        i += 1;
                    }
                    i += 2;
                }
                b'-' if bytes.get(i + 1) == Some(&b'-') => {
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                }
                _ if b.is_ascii_whitespace() => i += 1,
                b'(' => {
                    depth += 1;
                    i += 1;
                    push(Tok::Other, &mut last, &mut before);
                }
                b')' => {
                    depth = depth.saturating_sub(1);
                    i += 1;
                    push(Tok::Other, &mut last, &mut before);
                }
                b';' => {
                    set_depth = None;
                    i += 1;
                    push(Tok::Other, &mut last, &mut before);
                }
                b',' => {
                    i += 1;
                    push(Tok::Comma, &mut last, &mut before);
                }
                b':' if bytes.get(i + 1) == Some(&b'=') => {
                    if set_depth == Some(depth)
                        && last == Tok::Word
                        && matches!(before, Tok::Set | Tok::Comma)
                    {
                        edits.push(i);
                    }
                    i += 2;
                    push(Tok::Other, &mut last, &mut before);
                }
                _ if is_word_byte(b) => {
                    let start = i;
                    while i < bytes.len() && is_word_byte(bytes[i]) {
                        i += 1;
                    }
                    let tok = if bytes[start..i].eq_ignore_ascii_case(b"SET") {
                        set_depth = Some(depth);
                        Tok::Set
                    } else {
                        Tok::Word
                    };
                    push(tok, &mut last, &mut before);
                }
                _ => {
                    i += 1;
                    push(Tok::Other, &mut last, &mut before);
                }
            }
        }
        if edits.is_empty() {
            return Cow::Borrowed(sql);
        }
        // Each edit is at an ASCII ':' : a char boundary.
        let mut out = String::with_capacity(sql.len());
        let mut at = 0;
        for start in edits {
            out.push_str(&sql[at..start]);
            out.push('=');
            at = start + 2;
        }
        out.push_str(&sql[at..]);
        Cow::Owned(out)
    }

    /// Replace the keyword `DEFAULT` after `VALUES` (up to the end of the
    /// statement) with the marker the resolver takes for a column's
    /// default. Only the keyword: the word inside a string or a quoted name
    /// is text and is left as it is.
    fn replace_default_in_values(sql: &str) -> Cow<'_, str> {
        let bytes = sql.as_bytes();
        let word_at = |i: usize, word: &str| {
            let end = i + word.len();
            // Bytes, not str: `i` may fall inside a character that is not
            // ASCII, and an ASCII word never matches there.
            bytes
                .get(i..end)
                .is_some_and(|b| b.eq_ignore_ascii_case(word.as_bytes()))
                && (i == 0 || !is_word_byte(bytes[i - 1]))
                && (end == bytes.len() || !is_word_byte(bytes[end]))
        };
        fn is_word_byte(b: u8) -> bool {
            b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
        }
        let mut edits = Vec::new();
        let mut in_values = false;
        let mut quote: Option<u8> = None;
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            if let Some(q) = quote {
                if b == b'\\' && q != b'`' {
                    i += 2;
                    continue;
                }
                if b == q {
                    if bytes.get(i + 1) == Some(&q) {
                        i += 2;
                        continue;
                    }
                    quote = None;
                }
                i += 1;
                continue;
            }
            match b {
                b'\'' | b'"' | b'`' => quote = Some(b),
                b';' => in_values = false,
                _ if word_at(i, "VALUES") => {
                    in_values = true;
                    i += "VALUES".len();
                    continue;
                }
                _ if in_values && word_at(i, "DEFAULT") => {
                    edits.push(i);
                    i += "DEFAULT".len();
                    continue;
                }
                _ => {}
            }
            i += 1;
        }
        if edits.is_empty() {
            return Cow::Borrowed(sql);
        }
        let mut out = String::with_capacity(sql.len() + edits.len() * 10);
        let mut last = 0;
        for start in edits {
            out.push_str(&sql[last..start]);
            out.push_str("__ROODB_DEFAULT__");
            last = start + "DEFAULT".len();
        }
        out.push_str(&sql[last..]);
        Cow::Owned(out)
    }

    /// Replace `!` with `NOT` outside quoted text: single- and
    /// double-quoted strings and backtick-quoted identifiers.
    fn replace_bang_outside_strings(sql: &str) -> String {
        let mut result = String::with_capacity(sql.len() + 16);
        // The quote character of the literal being scanned, if any
        let mut quote: Option<char> = None;
        let mut chars = sql.chars().peekable();
        while let Some(c) = chars.next() {
            if let Some(q) = quote {
                result.push(c);
                if c == '\\' && q != '`' {
                    // Backslash escapes the next character in a string
                    if let Some(escaped) = chars.next() {
                        result.push(escaped);
                    }
                } else if c == q {
                    // A doubled quote is an escaped quote, not the end.
                    if chars.peek() == Some(&q) {
                        result.push(q);
                        chars.next();
                    } else {
                        quote = None;
                    }
                }
            } else if matches!(c, '\'' | '"' | '`') {
                quote = Some(c);
                result.push(c);
            } else if c == '!' {
                // Replace ! with NOT, but not != (keep as-is)
                if chars.peek() == Some(&'=') {
                    result.push_str("!=");
                    chars.next();
                } else {
                    result.push_str("NOT ");
                }
            } else {
                result.push(c);
            }
        }
        result
    }

    /// Normalize single-statement procedure bodies (no BEGIN/END) to AS BEGIN...END.
    fn normalize_single_stmt_procedure(sql: &str) -> String {
        let upper = sql.to_uppercase();
        if !upper.contains("CREATE PROCEDURE") || upper.contains(" AS BEGIN") {
            return sql.to_string();
        }
        // Find CREATE PROCEDURE, then its param list
        let Some(cp) = upper.find("CREATE PROCEDURE") else {
            return sql.to_string();
        };
        let Some(rel_paren) = sql[cp..].find('(') else {
            return sql.to_string();
        };
        let paren_start = cp + rel_paren;
        let Some(paren_end) = Self::find_matching_close_paren(sql, paren_start) else {
            return sql.to_string();
        };
        // Check what follows the closing paren
        let after = sql[paren_end + 1..].trim_start();
        let after_upper = after.to_uppercase();
        // If it starts with BEGIN, the multi-statement handler handles it
        if after_upper.starts_with("BEGIN") || after_upper.starts_with("AS ") {
            return sql.to_string();
        }
        // Check if it starts with a DML/SET keyword (single-statement body)
        let is_single_stmt = after_upper.starts_with("SELECT ")
            || after_upper.starts_with("INSERT ")
            || after_upper.starts_with("UPDATE ")
            || after_upper.starts_with("DELETE ")
            || after_upper.starts_with("SET ");
        if is_single_stmt {
            let prefix = &sql[..paren_end + 1];
            let body = after.trim_end_matches(';').trim();
            format!("{} AS BEGIN {}; END", prefix, body)
        } else {
            sql.to_string()
        }
    }

    /// Find the matching closing paren for an opening paren at `start`,
    /// skipping parens inside single-quoted string literals.
    fn find_matching_close_paren(sql: &str, start: usize) -> Option<usize> {
        let bytes = sql.as_bytes();
        let mut depth = 0;
        let mut in_string = false;
        let mut i = start;
        while i < bytes.len() {
            let ch = bytes[i];
            if in_string {
                if ch == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    in_string = false;
                }
            } else {
                match ch {
                    b'\'' => in_string = true,
                    b'(' => depth += 1,
                    b')' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(i);
                        }
                    }
                    _ => {}
                }
            }
            i += 1;
        }
        None
    }

    /// Insert AS keyword before BEGIN in CREATE PROCEDURE if missing.
    /// Handles nested parens in parameter types like VARCHAR(50).
    fn insert_procedure_as_keyword(sql: &str) -> String {
        let upper = sql.to_uppercase();
        if !upper.contains("CREATE PROCEDURE") {
            return sql.to_string();
        }
        let mut result = sql.to_string();
        let mut search_start = 0;
        loop {
            let upper_remaining = result[search_start..].to_uppercase();
            let Some(cp_pos) = upper_remaining.find("CREATE PROCEDURE") else {
                break;
            };
            let abs_pos = search_start + cp_pos;
            // Find the opening paren of the param list
            let Some(rel_paren) = result[abs_pos..].find('(') else {
                break;
            };
            let paren_start = abs_pos + rel_paren;
            let Some(paren_end) = Self::find_matching_close_paren(&result, paren_start) else {
                break;
            };
            // Get text after closing paren, trimmed of whitespace
            let after = result[paren_end + 1..].trim_start();
            let after_upper = after.to_uppercase();
            // Check: starts with BEGIN as a keyword (not part of longer word), not already AS
            let starts_with_begin = after_upper.starts_with("BEGIN")
                && after_upper
                    .as_bytes()
                    .get(5)
                    .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_');
            if starts_with_begin {
                // Find exact position of BEGIN in the original string
                let ws_len = result[paren_end + 1..].len() - after.len();
                let insert_pos = paren_end + 1 + ws_len;
                result.insert_str(insert_pos, "AS ");
                search_start = insert_pos + 3 + 5; // past "AS BEGIN"
            } else {
                search_start = paren_end + 1;
            }
        }
        result
    }

    /// Normalize MySQL procedure body syntax that sqlparser doesn't support:
    /// - DECLARE var TYPE [DEFAULT expr]; → SET var = [expr|NULL];
    /// - WHILE cond DO ... END WHILE → WHILE cond BEGIN ... END
    fn normalize_declare_in_body(sql: &str) -> String {
        use regex::Regex;
        let upper = sql.to_uppercase();
        if !upper.contains("BEGIN") {
            return sql.to_string();
        }

        // Normalize WHILE blocks structurally (not with regex)
        let mut sql = sql.to_string();
        if upper.contains("WHILE") {
            sql = Self::normalize_while_blocks(&sql);
        }

        // Normalize FETCH: MySQL uses FETCH cursor INTO var1, var2, ...
        // sqlparser's FETCH only supports single INTO target (sqlparser 0.61).
        // Convert to sentinel SET that execute_procedure_stmt detects at runtime.
        // Uses @__roodb_fetch__ (reserved internal name) as the carrier.
        let sql_upper = sql.to_uppercase();
        if sql_upper.contains("FETCH ") {
            use std::sync::LazyLock;
            static RE_FETCH: LazyLock<Regex> =
                LazyLock::new(|| Regex::new(r"(?i)\bFETCH\s+(\w+)\s+INTO\s+([^;]+)").unwrap());
            sql = RE_FETCH
                .replace_all(&sql, "SET @__roodb_fetch__ = '$1 INTO $2'")
                .to_string();
        }

        // Remove semicolons after inner END blocks inside IF/CASE.
        // MySQL: END; ELSE → sqlparser expects: END ELSE
        // Only targets ELSE/ELSEIF/END IF/END CASE — NOT bare END (which needs its semicolon).
        {
            use std::sync::LazyLock;
            static RE_END_SEMI: LazyLock<Regex> = LazyLock::new(|| {
                Regex::new(r"(?i)\bEND\s*;\s*(ELSE\b|ELSEIF\b|END\s+IF\b|END\s+CASE\b)").unwrap()
            });
            while RE_END_SEMI.is_match(&sql) {
                sql = RE_END_SEMI.replace_all(&sql, "END $1").to_string();
            }
        }

        // Only process DECLARE if it exists
        if !sql_upper.contains("DECLARE ") {
            return sql;
        }

        // Pre-process: split multi-variable DECLARE into individual ones.
        // DECLARE x, y, z INT DEFAULT 0 → DECLARE x INT DEFAULT 0; DECLARE y INT DEFAULT 0; DECLARE z INT DEFAULT 0
        sql = Self::split_multi_var_declare(&sql);

        // Process each semicolon-delimited segment
        static RE_DECLARE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bDECLARE\s+(\w+)\s+").unwrap());
        let mut result = String::with_capacity(sql.len());
        let mut last_end = 0;

        // Find each DECLARE statement by scanning for the pattern
        for m in RE_DECLARE.find_iter(&sql) {
            let start = m.start();
            // Find the rest of this statement (up to the next semicolon)
            let rest_start = m.end();
            let semi_pos = sql[rest_start..].find(';').map(|p| rest_start + p);
            let stmt_end = semi_pos.unwrap_or(sql.len());

            // Extract the full DECLARE statement
            let full_stmt = &sql[start..stmt_end];
            let words: Vec<&str> = full_stmt.split_whitespace().collect();

            // Skip cursor declarations: DECLARE name CURSOR ...
            if words.len() >= 3 && words[2].eq_ignore_ascii_case("CURSOR") {
                continue;
            }
            // Remove handler declarations: DECLARE CONTINUE/EXIT HANDLER ...
            // (These are processed separately by extract_handlers)
            if words.len() >= 3
                && (words[1].eq_ignore_ascii_case("CONTINUE")
                    || words[1].eq_ignore_ascii_case("EXIT"))
                && words[2].eq_ignore_ascii_case("HANDLER")
            {
                // Replace the entire DECLARE HANDLER statement + semicolon with empty
                result.push_str(&sql[last_end..start]);
                // Skip past the semicolon
                last_end = if stmt_end < sql.len() && sql.as_bytes()[stmt_end] == b';' {
                    stmt_end + 1
                } else {
                    stmt_end
                };
                continue;
            }

            // This is a variable declaration - replace it
            let var_name = words.get(1).unwrap_or(&"_");
            let stmt_upper = full_stmt.to_uppercase();

            let replacement = if let Some(default_pos) = stmt_upper.find(" DEFAULT ") {
                let default_val = &full_stmt[default_pos + 9..];
                format!("SET {} = {}", var_name, default_val.trim())
            } else {
                format!("SET {} = NULL", var_name)
            };

            // Copy everything up to this DECLARE, then the replacement
            result.push_str(&sql[last_end..start]);
            result.push_str(&replacement);
            last_end = stmt_end;
        }

        // Copy remaining text
        result.push_str(&sql[last_end..]);
        result
    }
    /// Structurally transform `WHILE cond DO body END WHILE` blocks
    /// into `WHILE cond BEGIN body END;` for sqlparser.
    ///
    /// sqlparser 0.61 doesn't support MySQL's DO/END WHILE keywords.
    /// If the body starts with a nested BEGIN...END block followed by more
    /// statements, the inner block is flattened into the WHILE body.
    fn normalize_while_blocks(sql: &str) -> String {
        let bytes = sql.as_bytes();
        let len = bytes.len();
        let mut result = String::with_capacity(len);
        let mut pos = 0;

        while pos < len {
            // Find next WHILE keyword (word boundary aware)
            let while_pos = match Self::find_keyword(sql, pos, "WHILE") {
                Some(p) => p,
                None => break,
            };
            // Copy text before WHILE
            result.push_str(&sql[pos..while_pos]);

            // Find DO keyword after the WHILE condition
            let do_pos = match Self::find_keyword(sql, while_pos + 5, "DO") {
                Some(p) => p,
                None => {
                    // No DO found — not a WHILE...DO block, copy as-is
                    result.push_str(&sql[while_pos..while_pos + 5]);
                    pos = while_pos + 5;
                    continue;
                }
            };

            // Check: is there an END WHILE between while_pos and do_pos?
            // If so, the DO we found belongs to a deeper context — skip
            if Self::find_keyword_before(sql, while_pos + 5, do_pos, "END").is_some() {
                result.push_str(&sql[while_pos..while_pos + 5]);
                pos = while_pos + 5;
                continue;
            }

            // Extract condition
            let condition = sql[while_pos + 5..do_pos].trim();

            // Find matching END WHILE — track WHILE nesting
            let body_start = do_pos + 2; // skip "DO"
            let end_while_pos = match Self::find_matching_end_while(sql, body_start) {
                Some(p) => p,
                None => {
                    // Malformed — copy as-is
                    result.push_str(&sql[while_pos..while_pos + 5]);
                    pos = while_pos + 5;
                    continue;
                }
            };

            // Extract body between DO and END WHILE
            let body = sql[body_start..end_while_pos].trim();

            // Flatten: if body starts with BEGIN, merge inner block with trailing stmts
            let flat_body = Self::flatten_while_body(body);

            // Emit: WHILE condition BEGIN flat_body END;
            result.push_str("WHILE ");
            result.push_str(condition);
            result.push_str(" BEGIN ");
            result.push_str(&flat_body);
            result.push_str(" END;");

            // Advance past END WHILE + optional semicolon
            let mut skip = end_while_pos;
            // Skip "END" + whitespace + "WHILE"
            let after_end = sql[skip..].trim_start();
            if after_end.to_uppercase().starts_with("END") {
                skip += sql[skip..].len() - after_end.len() + 3; // past "END"
                let after_end2 = sql[skip..].trim_start();
                if after_end2.to_uppercase().starts_with("WHILE") {
                    skip += sql[skip..].len() - after_end2.len() + 5; // past "WHILE"
                }
            }
            // Skip optional semicolon
            let after = sql[skip..].trim_start();
            if after.starts_with(';') {
                skip += sql[skip..].len() - after.len() + 1;
            }
            pos = skip;
        }

        result.push_str(&sql[pos..]);
        result
    }

    /// Find a keyword (case-insensitive, word-boundary aware) starting at `from`.
    fn find_keyword(sql: &str, from: usize, keyword: &str) -> Option<usize> {
        let upper = sql[from..].to_uppercase();
        let kw = keyword.to_uppercase();
        let kw_len = kw.len();
        let mut search_from = 0;
        loop {
            let rel = upper[search_from..].find(&kw)?;
            let abs = from + search_from + rel;
            // Check word boundaries
            let before_ok = abs == 0
                || !sql.as_bytes()[abs - 1].is_ascii_alphanumeric()
                    && sql.as_bytes()[abs - 1] != b'_';
            let after_ok = abs + kw_len >= sql.len()
                || !sql.as_bytes()[abs + kw_len].is_ascii_alphanumeric()
                    && sql.as_bytes()[abs + kw_len] != b'_';
            if before_ok && after_ok {
                // Make sure we're not inside a string literal
                if !Self::is_inside_string(sql, abs) {
                    return Some(abs);
                }
            }
            search_from += rel + kw_len;
        }
    }

    /// Check if position `pos` is inside a single-quoted string literal.
    fn is_inside_string(sql: &str, pos: usize) -> bool {
        let mut in_str = false;
        let bytes = sql.as_bytes();
        let mut i = 0;
        while i < pos && i < bytes.len() {
            if bytes[i] == b'\'' {
                if in_str {
                    // Check escaped quote
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    in_str = false;
                } else {
                    in_str = true;
                }
            }
            i += 1;
        }
        in_str
    }

    /// Find keyword between `from` and `before` positions.
    fn find_keyword_before(sql: &str, from: usize, before: usize, keyword: &str) -> Option<usize> {
        let result = Self::find_keyword(sql, from, keyword)?;
        if result < before {
            Some(result)
        } else {
            None
        }
    }

    /// Find matching END WHILE for a WHILE body starting at `body_start`.
    /// Tracks WHILE nesting depth to handle nested WHILEs.
    fn find_matching_end_while(sql: &str, body_start: usize) -> Option<usize> {
        use regex::Regex;
        use std::sync::LazyLock;
        // Find all WHILE and END WHILE tokens, process in order
        static RE_END_WHILE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bEND\s+WHILE\b").unwrap());
        static RE_WHILE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\bWHILE\b").unwrap());

        let mut depth: i32 = 1; // we're inside one WHILE
        let mut pos = body_start;

        loop {
            // Find next END WHILE
            let ew = RE_END_WHILE
                .find(&sql[pos..])
                .filter(|m| !Self::is_inside_string(sql, pos + m.start()))
                .map(|m| pos + m.start());
            // Find next bare WHILE (not part of END WHILE)
            let w = {
                let mut search = pos;
                loop {
                    match RE_WHILE.find(&sql[search..]) {
                        Some(m) => {
                            let abs = search + m.start();
                            if Self::is_inside_string(sql, abs) {
                                search = abs + 5;
                                continue;
                            }
                            // Check it's not preceded by END (which makes it END WHILE)
                            let before = sql[..abs].trim_end();
                            if before.to_uppercase().ends_with("END") {
                                search = abs + 5;
                                continue;
                            }
                            break Some(abs);
                        }
                        None => break None,
                    }
                }
            };

            // Process whichever comes first
            match (w, ew) {
                (Some(w_pos), Some(ew_pos)) if w_pos < ew_pos => {
                    depth += 1;
                    pos = w_pos + 5;
                }
                (_, Some(ew_pos)) => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(ew_pos);
                    }
                    // Skip past "END WHILE"
                    let m = RE_END_WHILE.find(&sql[ew_pos..]).unwrap();
                    pos = ew_pos + m.end();
                }
                (Some(w_pos), None) => {
                    depth += 1;
                    pos = w_pos + 5;
                }
                (None, None) => return None,
            }
        }
    }

    /// Flatten a WHILE body: if it starts with BEGIN...END; followed by more
    /// statements, remove the inner BEGIN/END to produce a flat statement list.
    fn flatten_while_body(body: &str) -> String {
        let trimmed = body.trim();
        let upper = trimmed.to_uppercase();
        if !upper.starts_with("BEGIN") {
            return trimmed.to_string();
        }
        // Check it's BEGIN as keyword
        if upper
            .as_bytes()
            .get(5)
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
        {
            return trimmed.to_string();
        }

        // Find matching END for this inner BEGIN (track nesting)
        let mut depth = 0;
        let mut end_pos = None;
        let mut i = 0;
        let bytes = trimmed.as_bytes();
        let mut in_str = false;
        while i < bytes.len() {
            if in_str {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    in_str = false;
                }
                i += 1;
                continue;
            }
            if bytes[i] == b'\'' {
                in_str = true;
                i += 1;
                continue;
            }
            // Check for BEGIN keyword
            if i + 5 <= bytes.len() && trimmed[i..].to_uppercase().starts_with("BEGIN") {
                let before_ok =
                    i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
                let after_ok = i + 5 >= bytes.len()
                    || !bytes[i + 5].is_ascii_alphanumeric() && bytes[i + 5] != b'_';
                if before_ok && after_ok {
                    depth += 1;
                    i += 5;
                    continue;
                }
            }
            // Check for END keyword (but not END IF, END CASE, END WHILE)
            if i + 3 <= bytes.len() && trimmed[i..].to_uppercase().starts_with("END") {
                let before_ok =
                    i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
                let after_ok = i + 3 >= bytes.len()
                    || !bytes[i + 3].is_ascii_alphanumeric() && bytes[i + 3] != b'_';
                if before_ok && after_ok {
                    // Check it's not END IF / END CASE / END WHILE
                    let after_end = trimmed[i + 3..].trim_start().to_uppercase();
                    if !after_end.starts_with("IF")
                        && !after_end.starts_with("CASE")
                        && !after_end.starts_with("WHILE")
                    {
                        depth -= 1;
                        if depth == 0 {
                            end_pos = Some(i);
                            break;
                        }
                    }
                    i += 3;
                    continue;
                }
            }
            i += 1;
        }

        let Some(end_pos) = end_pos else {
            return trimmed.to_string();
        };

        // Check if there are more statements after the inner END
        let after_inner_end = trimmed[end_pos + 3..].trim_start();
        let after_semi = after_inner_end.strip_prefix(';').unwrap_or(after_inner_end);
        let trailing = after_semi.trim();

        if trailing.is_empty() {
            // Body is just BEGIN...END with nothing after — use contents directly
            let inner = trimmed[5..end_pos].trim();
            inner.to_string()
        } else {
            // Body is BEGIN...END; more_stmts — flatten into contents + trailing
            let inner = trimmed[5..end_pos].trim();
            let mut flat = inner.to_string();
            if !flat.ends_with(';') {
                flat.push(';');
            }
            flat.push(' ');
            flat.push_str(trailing);
            flat
        }
    }

    /// Split multi-variable DECLARE into individual statements.
    /// Public for use by protocol/roodb normalize_declare_stmts.
    /// `DECLARE x, y, z INT DEFAULT 0` → `DECLARE x INT DEFAULT 0; DECLARE y INT DEFAULT 0; DECLARE z INT DEFAULT 0`
    /// Skips DECLARE CURSOR and DECLARE HANDLER which have different syntax.
    pub fn split_multi_var_declare(sql: &str) -> String {
        use regex::Regex;
        use std::sync::LazyLock;
        // Match DECLARE followed by comma-separated names then a type keyword
        static RE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)\bDECLARE\s+((\w+\s*,\s*)+\w+)\s+(INT|INTEGER|BIGINT|SMALLINT|TINYINT|MEDIUMINT|FLOAT|DOUBLE|DECIMAL|NUMERIC|CHAR|VARCHAR|TEXT|BLOB|DATE|TIME|DATETIME|TIMESTAMP|BOOLEAN|BOOL)\b").unwrap()
        });

        if !RE.is_match(sql) {
            return sql.to_string();
        }

        let mut result = sql.to_string();
        // Keep replacing until no more multi-var DECLAREs exist
        while let Some(caps) = RE.captures(&result) {
            let full_match = caps.get(0).unwrap();
            let names_str = &caps[1];
            let type_keyword = &caps[3];

            // Get the rest of the statement after the type keyword (e.g., " DEFAULT 0" or " UNSIGNED")
            let after_type_start = full_match.end();
            // Find the semicolon that ends this statement
            let rest = &result[after_type_start..];
            let semi_pos = rest.find(';').unwrap_or(rest.len());
            let suffix = rest[..semi_pos].to_string();

            let names: Vec<&str> = names_str.split(',').map(|n| n.trim()).collect();
            let replacements: Vec<String> = names
                .iter()
                .map(|name| format!("DECLARE {} {}{}", name, type_keyword, suffix))
                .collect();
            let replacement = replacements.join("; ");

            let start = full_match.start();
            let end = after_type_start + semi_pos;
            result = format!("{}{}{}", &result[..start], replacement, &result[end..]);
        }
        result
    }

    /// Fix DIV associativity in a statement by walking expressions.
    /// sqlparser's MySQL dialect parses `A DIV B / C` as `A DIV (B / C)`.
    /// We need `(A DIV B) / C` (left-associative, same as MySQL).
    fn fix_div_associativity_stmt(stmt: &mut Statement) {
        let _ = sqlparser::ast::visit_expressions_mut(stmt, |expr| {
            Self::fix_div_expr(expr);
            std::ops::ControlFlow::<()>::Continue(())
        });
    }

    /// Fix a single expression: if it's `X DIV (Y op Z)` where op is *, /, %, DIV,
    /// rotate to `(X DIV Y) op Z` (left-associative).
    fn fix_div_expr(expr: &mut sqlparser::ast::Expr) {
        use sqlparser::ast::BinaryOperator as BO;
        use sqlparser::ast::Expr;

        let needs_rotation = matches!(
            expr,
            Expr::BinaryOp {
                op: BO::MyIntegerDivide,
                right,
                ..
            } if matches!(
                right.as_ref(),
                Expr::BinaryOp {
                    op: BO::Multiply | BO::Divide | BO::Modulo | BO::MyIntegerDivide,
                    ..
                }
            )
        );

        if needs_rotation {
            let old = std::mem::replace(expr, Expr::Value(sqlparser::ast::Value::Null.into()));
            if let Expr::BinaryOp {
                left: a,
                op: BO::MyIntegerDivide,
                right: bc_box,
            } = old
            {
                if let Expr::BinaryOp {
                    left: b,
                    op: outer_op,
                    right: c,
                } = *bc_box
                {
                    *expr = Expr::BinaryOp {
                        left: Box::new(Expr::BinaryOp {
                            left: a,
                            op: BO::MyIntegerDivide,
                            right: b,
                        }),
                        op: outer_op,
                        right: c,
                    };
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_transaction_name_is_quoted_only_when_assigned() {
        let q = |sql| Parser::quote_set_transaction_name(sql).into_owned();
        assert_eq!(q("SET transaction = 1"), "SET `transaction` = 1");
        assert_eq!(
            q("BEGIN SET x = 0; SET Transaction := 2; IF 1 THEN SET transaction = 3; END IF; END"),
            "BEGIN SET x = 0; SET `Transaction` := 2; IF 1 THEN SET `transaction` = 3; END IF; END"
        );
        // SET TRANSACTION itself, strings and comments stay.
        for sql in [
            "SET TRANSACTION READ ONLY",
            "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET SESSION transaction = 1",
            "SELECT 'SET transaction = 1'",
            "SELECT 1 /* ; SET transaction = 1 */",
            "SET @a = 1, transaction = 2",
        ] {
            assert_eq!(q(sql), sql);
        }
    }

    #[test]
    fn colon_equals_in_a_set_list_is_equals() {
        let r = |sql| Parser::replace_set_colon_equals(sql).into_owned();
        assert_eq!(r("SET @a := 1"), "SET @a = 1");
        assert_eq!(
            r("set @a:=1, x := (1), @c = 3"),
            "set @a=1, x = (1), @c = 3"
        );
        assert_eq!(
            r("CREATE TRIGGER t BEFORE INSERT ON t1 FOR EACH ROW SET @a := NEW.x"),
            "CREATE TRIGGER t BEFORE INSERT ON t1 FOR EACH ROW SET @a = NEW.x"
        );
        assert_eq!(
            r("UPDATE t SET a := 1, b := 2"),
            "UPDATE t SET a = 1, b = 2"
        );
        // The assignment operator elsewhere stays.
        assert_eq!(r("SET @a = @b := 2"), "SET @a = @b := 2");
        assert_eq!(r("SELECT @a := 1, @b := 2"), "SELECT @a := 1, @b := 2");
        assert_eq!(r("SET @a = f(1, @b := 2)"), "SET @a = f(1, @b := 2)");
        assert_eq!(
            r("SET @s = ':=', @t := 'x := y'"),
            "SET @s = ':=', @t = 'x := y'"
        );
        assert_eq!(
            r("SET @a := 1; SELECT 1, @b := 2"),
            "SET @a = 1; SELECT 1, @b := 2"
        );
        assert_eq!(r("SET @é := 1"), "SET @é = 1");
        assert_eq!(
            r("SET @`c d` := 1, @'e f' := 2, @\"g\" := 3"),
            "SET @`c d` = 1, @'e f' = 2, @\"g\" = 3"
        );
        assert_eq!(r("SET @a = 'x' := 1"), "SET @a = 'x' := 1");
    }

    #[test]
    fn quoted_user_variables_are_one_word() {
        use super::{parse_statements, user_variable_key, user_variable_ref};
        let sql = |s: &str| parse_statements(s).unwrap()[0].to_string();
        assert_eq!(sql("SELECT @`c d`"), "SELECT @`c d`");
        assert_eq!(sql("SELECT @'c d', @\"e\""), "SELECT @`c d`, @`e`");
        assert_eq!(sql("SELECT @'a`b' := 1"), "SELECT @`a``b` := 1");
        assert_eq!(
            sql("SELECT x FROM t WHERE y = @'it''s'"),
            "SELECT x FROM t WHERE y = @`it's`"
        );
        // An account's `@` stays a separate token.
        let joined = |s: &str| {
            let dialect = MySqlDialect {};
            let mut tokens = Tokenizer::new(&dialect, s)
                .tokenize_with_location()
                .unwrap();
            super::join_quoted_user_variables(&mut tokens);
            tokens
                .into_iter()
                .filter(|t| !matches!(t.token, Token::Whitespace(_)))
                .map(|t| t.token.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(joined("TO 'u'@'h'"), ["TO", "'u'", "@", "'h'"]);
        assert_eq!(joined("TO u @'h'"), ["TO", "u", "@", "'h'"]);
        assert_eq!(joined("TO `u`@`h`"), ["TO", "`u`", "@", "`h`"]);
        assert_eq!(joined("SET @'u' = 1"), ["SET", "@`u`", "=", "1"]);

        assert_eq!(user_variable_key("A"), "a");
        assert_eq!(user_variable_key("`C``D`"), "c`d");
        assert_eq!(user_variable_ref("@Ab").as_deref(), Some("ab"));
        assert_eq!(user_variable_ref(" @`C D` ").as_deref(), Some("c d"));
        assert_eq!(user_variable_ref("@'x''y'").as_deref(), Some("x'y"));
        assert_eq!(user_variable_ref("@\"Q\"").as_deref(), Some("q"));
        assert_eq!(user_variable_ref("@@x"), None);
        assert_eq!(user_variable_ref("@a b"), None);
        assert_eq!(user_variable_ref("x"), None);
    }

    #[test]
    fn default_in_values_is_the_keyword_only() {
        let r = |sql| Parser::replace_default_in_values(sql).into_owned();
        assert_eq!(
            r("INSERT INTO t VALUES (DEFAULT, 'default', `default`, \"DEFAULT\")"),
            "INSERT INTO t VALUES (__ROODB_DEFAULT__, 'default', `default`, \"DEFAULT\")"
        );
        assert_eq!(
            r("INSERT INTO t VALUES ('a;b', default)"),
            "INSERT INTO t VALUES ('a;b', __ROODB_DEFAULT__)"
        );
        assert_eq!(r("SELECT 1; SELECT DEFAULT"), "SELECT 1; SELECT DEFAULT");
        // Text that is not ASCII, outside quotes as well as in them.
        assert_eq!(
            r("INSERT INTO té (ç) VALUES (DEFAULT, 'é') -- ü"),
            "INSERT INTO té (ç) VALUES (__ROODB_DEFAULT__, 'é') -- ü"
        );
        assert_eq!(
            r("INSERT INTO t VALUES (éDEFAULT, DEFAULTé)"),
            "INSERT INTO t VALUES (éDEFAULT, DEFAULTé)"
        );
    }

    #[test]
    fn bang_replacement_keeps_text_intact() {
        let f = Parser::replace_bang_outside_strings;
        assert_eq!(f("SELECT !a"), "SELECT NOT a");
        assert_eq!(f("a != b"), "a != b");
        // Inside a string literal nothing is rewritten
        assert_eq!(f("SELECT 'hi!'"), "SELECT 'hi!'");
        assert_eq!(f("SELECT 'it''s !' , !x"), "SELECT 'it''s !' , NOT x");
        // Double-quoted strings and backtick identifiers are quoted text too
        assert_eq!(f("SELECT \"wow!\", !x"), "SELECT \"wow!\", NOT x");
        assert_eq!(f("SELECT `odd!name`, !x"), "SELECT `odd!name`, NOT x");
        // A backslash-escaped quote does not end the string
        assert_eq!(
            f(r"SELECT 'it\'s great!', !x"),
            r"SELECT 'it\'s great!', NOT x"
        );
        assert_eq!(f(r"SELECT 'a\\', !x"), r"SELECT 'a\\', NOT x");
        // The other quote character inside a string is ordinary text
        assert_eq!(f("SELECT 'say \"hi!\"', !x"), "SELECT 'say \"hi!\"', NOT x");
        // Non-ASCII text survives, inside and outside literals
        assert_eq!(
            f("SELECT 'b\u{f6}b \u{65e5}\u{672c} \u{1F600}' AS \u{e9}"),
            "SELECT 'b\u{f6}b \u{65e5}\u{672c} \u{1F600}' AS \u{e9}"
        );
    }
    use sqlparser::ast as sp;

    #[test]
    fn test_parse_drop_view() {
        let stmt = Parser::parse_one("drop view if exists v1").unwrap();
        match &stmt {
            sp::Statement::Drop {
                object_type,
                if_exists,
                names,
                ..
            } => {
                assert_eq!(*object_type, sp::ObjectType::View);
                assert!(*if_exists);
                assert_eq!(names.len(), 1);
                assert_eq!(names[0].to_string(), "v1");
            }
            other => panic!("Expected Drop, got: {:#?}", other),
        }
    }

    #[test]
    fn test_parse_select() {
        let stmt = Parser::parse_one("SELECT id, name FROM users WHERE id = 1").unwrap();
        assert!(matches!(stmt, sp::Statement::Query(_)));
    }

    #[test]
    fn test_parse_while_with_handler() {
        // WHILE with DO BEGIN compound block + DECLARE HANDLER + extra statement
        let sql = "CREATE PROCEDURE test_round(in arg bigint)\nBEGIN\n  DECLARE i int;\n  SET i = 0;\n  WHILE (i >= -2) DO\n    BEGIN\n      DECLARE CONTINUE HANDLER FOR SQLSTATE '22003' SHOW ERRORS;\n      SELECT arg, i, round(arg, i);\n    END;\n    SET i = i - 1;\n  END WHILE;\nEND";
        Parser::parse_one(sql).expect("Should parse WHILE with handler");
    }

    #[test]
    fn test_parse_insert() {
        let stmt = Parser::parse_one("INSERT INTO users (id, name) VALUES (1, 'Alice')").unwrap();
        assert!(matches!(stmt, sp::Statement::Insert(_)));
    }

    #[test]
    fn test_parse_create_table() {
        let stmt = Parser::parse_one(
            "CREATE TABLE users (id INT NOT NULL, name VARCHAR(100), PRIMARY KEY (id))",
        )
        .unwrap();
        assert!(matches!(stmt, sp::Statement::CreateTable(_)));
    }

    #[test]
    fn test_parse_update() {
        let stmt = Parser::parse_one("UPDATE users SET name = 'Bob' WHERE id = 1").unwrap();
        assert!(matches!(stmt, sp::Statement::Update(_)));
    }

    #[test]
    fn test_parse_delete() {
        let stmt = Parser::parse_one("DELETE FROM users WHERE id = 1").unwrap();
        assert!(matches!(stmt, sp::Statement::Delete(_)));
    }

    #[test]
    fn test_conditional_comment_no_version() {
        // /*!2*/ has no 5-digit version: content "2" included unconditionally
        let result = Parser::normalize_conditional_comments("select 1/*!2*/");
        assert!(
            result.contains("2"),
            "content should be included: {}",
            result
        );
    }

    #[test]
    fn test_conditional_comment_version_low() {
        // /*!00000 2 */ version 0 <= our version: include content
        let result = Parser::normalize_conditional_comments("select 1 + /*!00000 2 */ + 3");
        assert!(result.contains("2"), "code should be included: {}", result);
    }

    #[test]
    fn test_conditional_comment_version_high() {
        // /*!99999 noise */ version 99999 > our version: strip
        let result = Parser::normalize_conditional_comments("select 1/*!99999 noise*/");
        assert!(
            !result.contains("noise"),
            "code should be stripped: {}",
            result
        );
    }

    #[test]
    fn test_conditional_comment_mixed() {
        let result = Parser::normalize_conditional_comments(
            "select 1 + /*!00000 2 */ + 3 /*!99999 noise*/ + 4",
        );
        assert!(result.contains("2"), "low version should be included");
        assert!(!result.contains("noise"), "high version should be stripped");
        assert!(result.contains("4"), "trailing content preserved");
    }

    #[test]
    fn test_parse_join() {
        let stmt = Parser::parse_one(
            "SELECT u.name, o.total FROM users u JOIN orders o ON u.id = o.user_id",
        )
        .unwrap();
        assert!(matches!(stmt, sp::Statement::Query(_)));
    }

    #[test]
    fn test_parse_scientific_notation() {
        // 0e0, 1e199, etc. should parse as valid SQL
        let result = Parser::parse_one("SELECT 0e0, 1e10, 1.5e2");
        assert!(result.is_ok(), "Parse error: {:?}", result.err());
        let result = Parser::parse_one("SELECT 1e199 + 0e0");
        assert!(result.is_ok(), "Parse error: {:?}", result.err());
    }
}
