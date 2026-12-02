//! Hand-written parser, streaming record reader, and `--secure-file-priv`
//! path validator for MySQL-compatible `LOAD DATA INFILE`.

use std::io::BufRead;
use std::path::{Component, Path, PathBuf};

/// Duplicate-key conflict policy for `LOAD DATA INFILE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadDataDuplicate {
    /// Default for server-side `LOAD DATA INFILE`: duplicate keys abort.
    Error,
    /// `REPLACE`: delete conflicting PK/UNIQUE rows before inserting.
    Replace,
    /// `IGNORE`: skip conflicting or invalid rows with warnings.
    Ignore,
}

/// One entry in the optional `(col_or_@var, ...)` column list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoadDataTarget {
    Column(String),
    /// User variable name without the leading `@`.
    UserVar(String),
}

/// Parsed `LOAD DATA` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadDataStmt {
    pub local: bool,
    pub file_path: String,
    pub duplicate: LoadDataDuplicate,
    pub table_db: Option<String>,
    pub table_name: String,
    pub charset: Option<String>,
    pub field_terminated_by: Vec<u8>,
    pub field_enclosed_by: Option<u8>,
    pub field_optionally_enclosed: bool,
    pub field_escaped_by: Option<u8>,
    pub line_starting_by: Vec<u8>,
    pub line_terminated_by: Vec<u8>,
    pub ignore_lines: u64,
    pub targets: Vec<LoadDataTarget>,
    /// `(target_column_name, raw_expr_sql)` pairs from the optional `SET` clause.
    pub set_clauses: Vec<(String, String)>,
}

/// Parse error from `parse_load_data`, carrying MySQL error code & SQLSTATE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadDataParseError {
    pub code: u16,
    pub sqlstate: &'static str,
    pub message: String,
}

impl LoadDataParseError {
    fn syntax(msg: impl Into<String>) -> Self {
        Self {
            code: 1064,
            sqlstate: "42000",
            message: msg.into(),
        }
    }

    fn bad_separator(msg: impl Into<String>) -> Self {
        Self {
            code: 1083,
            sqlstate: "42000",
            message: msg.into(),
        }
    }
}

/// Result of resolving a `LOAD DATA INFILE` path against `--secure-file-priv`.
#[derive(Debug)]
pub enum SecureFileError {
    /// `--secure-file-priv` is unset (`NULL`), or the target path lies outside
    /// the configured directory (MySQL error 1290).
    PreventedByOption,
    /// The path is permitted, but opening/statting it failed (MySQL error 29).
    Io(std::io::Error),
}

/// Validate and resolve `file_path` under `secure_file_priv`.
///
/// - `None` (`NULL`, the default): refuses every `LOAD DATA INFILE` (1290).
/// - `Some("")`: unrestricted — allows any existing file path.
/// - `Some(dir)`: allows only files whose canonical path lies inside the
///   canonical `dir`. Relative `file_path` values are resolved against `dir`.
///   Lexical traversal (`..`) and symlinks escaping `dir` both fail with 1290.
pub fn resolve_secure_file_path(
    secure_file_priv: Option<&str>,
    file_path: &str,
) -> Result<PathBuf, SecureFileError> {
    let Some(priv_dir) = secure_file_priv else {
        return Err(SecureFileError::PreventedByOption);
    };
    if priv_dir.is_empty() {
        let canon = std::fs::canonicalize(file_path).map_err(SecureFileError::Io)?;
        if !canon.is_file() {
            return Err(SecureFileError::Io(std::io::Error::other(
                "Not a regular file",
            )));
        }
        return Ok(canon);
    }

    let canon_base =
        std::fs::canonicalize(priv_dir).map_err(|_| SecureFileError::PreventedByOption)?;
    if !canon_base.is_dir() {
        return Err(SecureFileError::PreventedByOption);
    }

    let requested = Path::new(file_path);
    let candidate = if requested.is_absolute() {
        requested.to_path_buf()
    } else {
        canon_base.join(requested)
    };

    // Normalize lexically and canonicalize the deepest existing ancestor so
    // macOS `/var` -> `/private/var`, Windows `C:\...` -> `\\?\C:\...`, and
    // symlinked `secure_file_priv` ancestors match `canon_base` while paths
    // outside `canon_base` always report 1290 without leaking file existence.
    let normalized = normalize_lexical(&candidate);
    let resolved_lexical =
        canonicalize_existing_ancestor(&normalized).ok_or(SecureFileError::PreventedByOption)?;
    if !resolved_lexical.starts_with(&canon_base) {
        return Err(SecureFileError::PreventedByOption);
    }

    // Canonicalize the full candidate to resolve any final symlinks and re-verify containment.
    let canon_file = match std::fs::canonicalize(&candidate) {
        Ok(p) => p,
        Err(e) => {
            // If `candidate` itself is a dangling symlink pointing outside `canon_base`,
            // refuse with 1290 instead of leaking ENOENT.
            if let Ok(target) = std::fs::read_link(&candidate) {
                let target_path = if target.is_absolute() {
                    target
                } else {
                    candidate.parent().unwrap_or(&canon_base).join(target)
                };
                let target_norm = normalize_lexical(&target_path);
                let target_ok = canonicalize_existing_ancestor(&target_norm)
                    .is_some_and(|p| p.starts_with(&canon_base));
                if !target_ok {
                    return Err(SecureFileError::PreventedByOption);
                }
            }
            return Err(SecureFileError::Io(e));
        }
    };

    if !canon_file.starts_with(&canon_base) {
        return Err(SecureFileError::PreventedByOption);
    }

    if !canon_file.is_file() {
        return Err(SecureFileError::Io(std::io::Error::other(
            "Not a regular file",
        )));
    }

    Ok(canon_file)
}

/// Canonicalize the deepest existing ancestor of `path` and re-attach any
/// remaining non-existent trailing components.
fn canonicalize_existing_ancestor(path: &Path) -> Option<PathBuf> {
    let mut cur = path;
    let mut tail: Vec<&std::ffi::OsStr> = Vec::new();
    loop {
        if let Ok(mut canon) = std::fs::canonicalize(cur) {
            for comp in tail.into_iter().rev() {
                canon.push(comp);
            }
            return Some(canon);
        }
        let name = cur.file_name()?;
        tail.push(name);
        cur = cur.parent()?;
    }
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Hand-written parser cursor over SQL text.
struct Cursor<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
        }
    }

    fn skip_ws_and_comments(&mut self) {
        loop {
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_whitespace() {
                self.pos += 1;
            }
            // Block comments /* ... */
            if self.pos + 1 < self.bytes.len()
                && self.bytes[self.pos] == b'/'
                && self.bytes[self.pos + 1] == b'*'
            {
                self.pos += 2;
                while self.pos + 1 < self.bytes.len() {
                    if self.bytes[self.pos] == b'*' && self.bytes[self.pos + 1] == b'/' {
                        self.pos += 2;
                        break;
                    }
                    self.pos += 1;
                }
                continue;
            }
            // Line comments -- ... or # ...
            if self.pos < self.bytes.len() && self.bytes[self.pos] == b'#' {
                while self.pos < self.bytes.len() && self.bytes[self.pos] != b'\n' {
                    self.pos += 1;
                }
                continue;
            }
            if self.pos + 2 < self.bytes.len()
                && self.bytes[self.pos] == b'-'
                && self.bytes[self.pos + 1] == b'-'
                && self.bytes[self.pos + 2].is_ascii_whitespace()
            {
                while self.pos < self.bytes.len() && self.bytes[self.pos] != b'\n' {
                    self.pos += 1;
                }
                continue;
            }
            break;
        }
    }

    fn is_eof(&mut self) -> bool {
        self.skip_ws_and_comments();
        self.pos >= self.bytes.len()
    }

    fn eat_byte(&mut self, expected: u8) -> bool {
        self.skip_ws_and_comments();
        if self.bytes.get(self.pos) == Some(&expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn peek_word(&mut self) -> Option<&'a str> {
        self.skip_ws_and_comments();
        let start = self.pos;
        if start >= self.bytes.len() || !is_ident_start(self.bytes[start]) {
            return None;
        }
        let mut end = start + 1;
        while end < self.bytes.len() && is_ident_cont(self.bytes[end]) {
            end += 1;
        }
        Some(&self.src[start..end])
    }

    fn eat_keyword(&mut self, kw: &str) -> bool {
        if let Some(word) = self.peek_word() {
            if word.eq_ignore_ascii_case(kw) {
                self.pos += word.len();
                return true;
            }
        }
        false
    }

    fn expect_keyword(&mut self, kw: &str) -> Result<(), LoadDataParseError> {
        if self.eat_keyword(kw) {
            Ok(())
        } else {
            Err(LoadDataParseError::syntax(format!(
                "You have an error in your SQL syntax; expected '{kw}' near '{}'",
                self.remaining_preview()
            )))
        }
    }

    fn remaining_preview(&mut self) -> &str {
        self.skip_ws_and_comments();
        let rem = &self.src[self.pos..];
        if rem.len() > 40 {
            let mut end = 40;
            while !rem.is_char_boundary(end) {
                end -= 1;
            }
            &rem[..end]
        } else {
            rem
        }
    }

    fn parse_ident(&mut self) -> Result<String, LoadDataParseError> {
        self.skip_ws_and_comments();
        if self.pos >= self.bytes.len() {
            return Err(LoadDataParseError::syntax(
                "Unexpected end of LOAD DATA statement; expected identifier",
            ));
        }
        if self.bytes[self.pos] == b'`' {
            self.pos += 1;
            let mut out = String::new();
            while self.pos < self.bytes.len() {
                if self.bytes[self.pos] == b'`' {
                    self.pos += 1;
                    if self.bytes.get(self.pos) == Some(&b'`') {
                        out.push('`');
                        self.pos += 1;
                    } else {
                        return Ok(out);
                    }
                } else {
                    let ch = self.src[self.pos..].chars().next().unwrap();
                    out.push(ch);
                    self.pos += ch.len_utf8();
                }
            }
            return Err(LoadDataParseError::syntax("Unterminated quoted identifier"));
        }
        let start = self.pos;
        if !is_ident_start(self.bytes[start]) {
            return Err(LoadDataParseError::syntax(format!(
                "Expected identifier near '{}'",
                self.remaining_preview()
            )));
        }
        self.pos += 1;
        while self.pos < self.bytes.len() && is_ident_cont(self.bytes[self.pos]) {
            self.pos += 1;
        }
        Ok(self.src[start..self.pos].to_string())
    }

    fn parse_u64(&mut self) -> Result<u64, LoadDataParseError> {
        self.skip_ws_and_comments();
        let start = self.pos;
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        if self.pos == start {
            return Err(LoadDataParseError::syntax(format!(
                "Expected integer near '{}'",
                self.remaining_preview()
            )));
        }
        self.src[start..self.pos]
            .parse::<u64>()
            .map_err(|_| LoadDataParseError::syntax("Invalid integer in LOAD DATA"))
    }

    /// Parse a SQL string literal (`'...'` or `"..."`) or hex literal (`0x..` / `X'..'`)
    /// into raw bytes, decoding standard MySQL escape sequences.
    fn parse_byte_string(&mut self) -> Result<Vec<u8>, LoadDataParseError> {
        self.skip_ws_and_comments();
        if self.pos >= self.bytes.len() {
            return Err(LoadDataParseError::syntax(
                "Unexpected end of LOAD DATA statement; expected string literal",
            ));
        }

        // Hex literal: 0xHHHH
        if self.pos + 2 <= self.bytes.len()
            && self.bytes[self.pos] == b'0'
            && self.bytes[self.pos + 1] == b'x'
        {
            self.pos += 2;
            let start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_hexdigit() {
                self.pos += 1;
            }
            return decode_hex(&self.src[start..self.pos]);
        }

        // Hex literal: X'HHHH' or x'HHHH'
        if self.pos + 2 <= self.bytes.len()
            && matches!(self.bytes[self.pos], b'x' | b'X')
            && self.bytes[self.pos + 1] == b'\''
        {
            self.pos += 2;
            let start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos] != b'\'' {
                self.pos += 1;
            }
            if self.pos >= self.bytes.len() {
                return Err(LoadDataParseError::syntax("Unterminated hex literal"));
            }
            let hex_str = &self.src[start..self.pos];
            self.pos += 1;
            return decode_hex(hex_str);
        }

        let quote = self.bytes[self.pos];
        if quote != b'\'' && quote != b'"' {
            return Err(LoadDataParseError::syntax(format!(
                "Expected string literal near '{}'",
                self.remaining_preview()
            )));
        }
        self.pos += 1;
        let mut out = Vec::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == quote {
                self.pos += 1;
                if self.bytes.get(self.pos) == Some(&quote) {
                    out.push(quote);
                    self.pos += 1;
                } else {
                    return Ok(out);
                }
            } else if b == b'\\' {
                self.pos += 1;
                if self.pos >= self.bytes.len() {
                    return Err(LoadDataParseError::syntax("Unterminated string escape"));
                }
                let esc = self.bytes[self.pos];
                self.pos += 1;
                match esc {
                    b'0' => out.push(0x00),
                    b'b' => out.push(0x08),
                    b'n' => out.push(b'\n'),
                    b'r' => out.push(b'\r'),
                    b't' => out.push(b'\t'),
                    b'Z' => out.push(0x1A),
                    b'\\' => out.push(b'\\'),
                    b'\'' => out.push(b'\''),
                    b'"' => out.push(b'"'),
                    other => out.push(other),
                }
            } else {
                out.push(b);
                self.pos += 1;
            }
        }
        Err(LoadDataParseError::syntax("Unterminated string literal"))
    }

    fn parse_utf8_string(&mut self) -> Result<String, LoadDataParseError> {
        let bytes = self.parse_byte_string()?;
        String::from_utf8(bytes)
            .map_err(|_| LoadDataParseError::syntax("Invalid UTF-8 in string literal"))
    }

    /// Consume a single `SET` expression up to the next top-level `,` or `;` or EOF,
    /// respecting nested parentheses and quoted strings.
    fn parse_raw_set_expr(&mut self) -> Result<String, LoadDataParseError> {
        self.skip_ws_and_comments();
        let start = self.pos;
        let mut depth = 0usize;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            match b {
                b'\'' | b'"' | b'`' => {
                    let q = b;
                    self.pos += 1;
                    while self.pos < self.bytes.len() {
                        let c = self.bytes[self.pos];
                        if c == b'\\' && q != b'`' && self.pos + 1 < self.bytes.len() {
                            self.pos += 2;
                        } else if c == q {
                            self.pos += 1;
                            if self.bytes.get(self.pos) == Some(&q) {
                                self.pos += 1;
                            } else {
                                break;
                            }
                        } else {
                            self.pos += 1;
                        }
                    }
                }
                b'(' => {
                    depth += 1;
                    self.pos += 1;
                }
                b')' => {
                    if depth == 0 {
                        return Err(LoadDataParseError::syntax(
                            "Unexpected ')' in LOAD DATA SET clause",
                        ));
                    }
                    depth -= 1;
                    self.pos += 1;
                }
                b',' | b';' if depth == 0 => break,
                _ => self.pos += 1,
            }
        }
        let expr = self.src[start..self.pos].trim();
        if expr.is_empty() {
            return Err(LoadDataParseError::syntax(
                "Expected expression in LOAD DATA SET clause",
            ));
        }
        Ok(expr.to_string())
    }
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b == b'$'
}

fn is_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

fn decode_hex(hex: &str) -> Result<Vec<u8>, LoadDataParseError> {
    if hex.is_empty() {
        return Ok(Vec::new());
    }
    let padded = if hex.len() % 2 == 1 {
        format!("0{hex}")
    } else {
        hex.to_string()
    };
    let mut out = Vec::with_capacity(padded.len() / 2);
    for pair in padded.as_bytes().as_chunks::<2>().0 {
        let s = std::str::from_utf8(pair)
            .map_err(|_| LoadDataParseError::syntax("Invalid hex literal"))?;
        let byte = u8::from_str_radix(s, 16)
            .map_err(|_| LoadDataParseError::syntax("Invalid hex literal"))?;
        out.push(byte);
    }
    Ok(out)
}

/// Parse a `LOAD DATA [LOW_PRIORITY|CONCURRENT] [LOCAL] INFILE ...` statement.
pub fn parse_load_data(sql: &str) -> Result<LoadDataStmt, LoadDataParseError> {
    let mut cur = Cursor::new(sql);
    cur.expect_keyword("LOAD")?;
    cur.expect_keyword("DATA")?;

    // Optional LOW_PRIORITY | CONCURRENT
    let _ = cur.eat_keyword("LOW_PRIORITY") || cur.eat_keyword("CONCURRENT");
    let local = cur.eat_keyword("LOCAL");

    cur.expect_keyword("INFILE")?;
    let file_path = cur.parse_utf8_string()?;

    let duplicate = if cur.eat_keyword("REPLACE") {
        LoadDataDuplicate::Replace
    } else if cur.eat_keyword("IGNORE") {
        LoadDataDuplicate::Ignore
    } else {
        LoadDataDuplicate::Error
    };

    cur.expect_keyword("INTO")?;
    cur.expect_keyword("TABLE")?;
    let first_ident = cur.parse_ident()?;
    let (table_db, table_name) = if cur.eat_byte(b'.') {
        let tbl = cur.parse_ident()?;
        (Some(first_ident), tbl)
    } else {
        (None, first_ident)
    };

    // Optional PARTITION (...) is not supported
    if cur.eat_keyword("PARTITION") {
        return Err(LoadDataParseError::syntax(
            "PARTITION clause is not supported in LOAD DATA",
        ));
    }

    // Optional CHARACTER SET charset_name
    let charset = if cur.eat_keyword("CHARACTER") {
        cur.expect_keyword("SET")?;
        Some(cur.parse_ident()?)
    } else if cur.eat_keyword("CHARSET") {
        Some(cur.parse_ident()?)
    } else {
        None
    };

    // Defaults per MySQL 8.0 specification
    let mut field_terminated_by = b"\t".to_vec();
    let mut field_enclosed_by: Option<u8> = None;
    let mut field_optionally_enclosed = false;
    let mut field_escaped_by: Option<u8> = Some(b'\\');
    let mut line_starting_by = Vec::new();
    let mut line_terminated_by = b"\n".to_vec();
    let mut ignore_lines = 0u64;

    // Optional {FIELDS | COLUMNS} [...]
    if cur.eat_keyword("FIELDS") || cur.eat_keyword("COLUMNS") {
        let mut saw_any = false;
        loop {
            if cur.eat_keyword("TERMINATED") {
                cur.expect_keyword("BY")?;
                field_terminated_by = cur.parse_byte_string()?;
                saw_any = true;
            } else if cur.eat_keyword("OPTIONALLY") {
                cur.expect_keyword("ENCLOSED")?;
                cur.expect_keyword("BY")?;
                let bytes = cur.parse_byte_string()?;
                field_enclosed_by = single_or_empty_byte(&bytes, "ENCLOSED BY")?;
                field_optionally_enclosed = true;
                saw_any = true;
            } else if cur.eat_keyword("ENCLOSED") {
                cur.expect_keyword("BY")?;
                let bytes = cur.parse_byte_string()?;
                field_enclosed_by = single_or_empty_byte(&bytes, "ENCLOSED BY")?;
                field_optionally_enclosed = false;
                saw_any = true;
            } else if cur.eat_keyword("ESCAPED") {
                cur.expect_keyword("BY")?;
                let bytes = cur.parse_byte_string()?;
                field_escaped_by = single_or_empty_byte(&bytes, "ESCAPED BY")?;
                saw_any = true;
            } else {
                break;
            }
        }
        if !saw_any {
            return Err(LoadDataParseError::syntax(
                "FIELDS/COLUMNS clause requires TERMINATED BY, ENCLOSED BY, or ESCAPED BY",
            ));
        }
    }

    // Optional LINES [STARTING BY '...'] [TERMINATED BY '...']
    if cur.eat_keyword("LINES") {
        let mut saw_any = false;
        loop {
            if cur.eat_keyword("STARTING") {
                cur.expect_keyword("BY")?;
                line_starting_by = cur.parse_byte_string()?;
                saw_any = true;
            } else if cur.eat_keyword("TERMINATED") {
                cur.expect_keyword("BY")?;
                line_terminated_by = cur.parse_byte_string()?;
                saw_any = true;
            } else {
                break;
            }
        }
        if !saw_any {
            return Err(LoadDataParseError::syntax(
                "LINES clause requires STARTING BY or TERMINATED BY",
            ));
        }
    }

    // Optional IGNORE n {LINES | ROWS}
    if cur.eat_keyword("IGNORE") {
        ignore_lines = cur.parse_u64()?;
        if !(cur.eat_keyword("LINES") || cur.eat_keyword("ROWS")) {
            return Err(LoadDataParseError::syntax(
                "Expected LINES or ROWS after IGNORE count",
            ));
        }
    }

    // Optional (col_or_@var, ...)
    let mut targets = Vec::new();
    if cur.eat_byte(b'(') && !cur.eat_byte(b')') {
        loop {
            if cur.eat_byte(b'@') {
                let var = cur.parse_ident()?;
                targets.push(LoadDataTarget::UserVar(var));
            } else {
                let col = cur.parse_ident()?;
                targets.push(LoadDataTarget::Column(col));
            }
            if cur.eat_byte(b',') {
                continue;
            }
            if cur.eat_byte(b')') {
                break;
            }
            return Err(LoadDataParseError::syntax(format!(
                "Expected ',' or ')' in LOAD DATA column list near '{}'",
                cur.remaining_preview()
            )));
        }
    }

    // Optional SET col = expr [, ...]
    let mut set_clauses = Vec::new();
    if cur.eat_keyword("SET") {
        loop {
            let col = cur.parse_ident()?;
            if !cur.eat_byte(b'=') {
                return Err(LoadDataParseError::syntax(format!(
                    "Expected '=' after '{}' in LOAD DATA SET clause",
                    col
                )));
            }
            let expr = cur.parse_raw_set_expr()?;
            set_clauses.push((col, expr));
            if !cur.eat_byte(b',') {
                break;
            }
        }
    }

    // Optional trailing semicolon(s)
    while cur.eat_byte(b';') {}
    if !cur.is_eof() {
        return Err(LoadDataParseError::syntax(format!(
            "Unexpected trailing syntax in LOAD DATA near '{}'",
            cur.remaining_preview()
        )));
    }

    Ok(LoadDataStmt {
        local,
        file_path,
        duplicate,
        table_db,
        table_name,
        charset,
        field_terminated_by,
        field_enclosed_by,
        field_optionally_enclosed,
        field_escaped_by,
        line_starting_by,
        line_terminated_by,
        ignore_lines,
        targets,
        set_clauses,
    })
}

fn single_or_empty_byte(bytes: &[u8], clause: &str) -> Result<Option<u8>, LoadDataParseError> {
    match bytes.len() {
        0 => Ok(None),
        1 => Ok(Some(bytes[0])),
        _ => Err(LoadDataParseError::bad_separator(format!(
            "Field separator argument is not what is expected ({clause} must be a single character)"
        ))),
    }
}

/// One parsed field from a `LOAD DATA` input row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoadField {
    Null,
    Value(Vec<u8>),
}

/// Streaming byte-level parser for `LOAD DATA INFILE` records.
pub struct LoadDataReader<R: BufRead> {
    reader: R,
    buf: Vec<u8>,
    pos: usize,
    eof: bool,
    field_term: Vec<u8>,
    enclosed_by: Option<u8>,
    escaped_by: Option<u8>,
    line_start: Vec<u8>,
    line_term: Vec<u8>,
    ignored_remaining: u64,
}

impl<R: BufRead> LoadDataReader<R> {
    pub fn new(reader: R, stmt: &LoadDataStmt) -> Self {
        Self {
            reader,
            buf: Vec::with_capacity(64 * 1024),
            pos: 0,
            eof: false,
            field_term: stmt.field_terminated_by.clone(),
            enclosed_by: stmt.field_enclosed_by,
            escaped_by: stmt.field_escaped_by,
            line_start: stmt.line_starting_by.clone(),
            line_term: stmt.line_terminated_by.clone(),
            ignored_remaining: stmt.ignore_lines,
        }
    }

    /// Ensure at least `min_bytes` are buffered ahead of `self.pos` (unless EOF).
    fn ensure_bytes(&mut self, min_bytes: usize) -> std::io::Result<()> {
        if self.buf.len() - self.pos >= min_bytes || self.eof {
            return Ok(());
        }
        // Compact consumed prefix before refilling so memory stays bounded.
        if self.pos > 0 {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
        while self.buf.len() < min_bytes && !self.eof {
            let chunk = self.reader.fill_buf()?;
            if chunk.is_empty() {
                self.eof = true;
                break;
            }
            let n = chunk.len();
            self.buf.extend_from_slice(chunk);
            self.reader.consume(n);
        }
        Ok(())
    }

    fn available(&self) -> &[u8] {
        &self.buf[self.pos..]
    }

    fn starts_with(&mut self, needle: &[u8]) -> std::io::Result<bool> {
        if needle.is_empty() {
            return Ok(false);
        }
        self.ensure_bytes(needle.len())?;
        Ok(self.available().starts_with(needle))
    }

    /// Read up to `max_rows` logical records from the stream.
    /// Returns an empty `Vec` at EOF.
    pub fn next_chunk(&mut self, max_rows: usize) -> std::io::Result<Vec<Vec<LoadField>>> {
        let mut rows = Vec::with_capacity(max_rows.min(512));
        while rows.len() < max_rows {
            match self.read_record()? {
                Some(fields) => {
                    if self.ignored_remaining > 0 {
                        self.ignored_remaining -= 1;
                        continue;
                    }
                    rows.push(fields);
                }
                None => break,
            }
        }
        Ok(rows)
    }

    fn read_record(&mut self) -> std::io::Result<Option<Vec<LoadField>>> {
        // Skip up to and including `line_start` if configured.
        if !self.line_start.is_empty() {
            let start_pat = self.line_start.clone();
            loop {
                self.ensure_bytes(start_pat.len())?;
                if self.available().len() < start_pat.len() {
                    // Reached EOF without finding another line prefix.
                    self.pos = self.buf.len();
                    return Ok(None);
                }
                if self.available().starts_with(&start_pat) {
                    self.pos += start_pat.len();
                    break;
                }
                self.pos += 1;
            }
        } else {
            self.ensure_bytes(1)?;
            if self.available().is_empty() {
                return Ok(None);
            }
        }

        let mut fields = Vec::new();
        let line_term = self.line_term.clone();
        let field_term = self.field_term.clone();

        loop {
            let field = self.read_field(&field_term, &line_term)?;
            fields.push(field);

            if !field_term.is_empty() && self.starts_with(&field_term)? {
                self.pos += field_term.len();
                // Another field follows (even if immediately followed by line_term/EOF,
                // in which case the next field is empty).
                continue;
            }
            if !line_term.is_empty() && self.starts_with(&line_term)? {
                self.pos += line_term.len();
                break;
            }
            self.ensure_bytes(1)?;
            if self.available().is_empty() {
                break;
            }
            // If field_term is empty and we didn't hit line_term/EOF, stop to avoid
            // an infinite loop on fixed-width/degenerate delimiters.
            if field_term.is_empty() {
                break;
            }
        }

        Ok(Some(fields))
    }

    fn read_field(&mut self, field_term: &[u8], line_term: &[u8]) -> std::io::Result<LoadField> {
        self.ensure_bytes(1)?;
        if let Some(quote) = self.enclosed_by {
            if self.available().first() == Some(&quote) {
                self.pos += 1; // consume opening enclosure
                let mut out = Vec::new();
                let mut is_escaped_null = false;
                let mut first_token = true;
                loop {
                    self.ensure_bytes(2)?;
                    if self.available().is_empty() {
                        break;
                    }
                    let b = self.available()[0];
                    if b == quote {
                        self.pos += 1;
                        // Doubled enclosure inside quoted field -> literal quote
                        self.ensure_bytes(1)?;
                        if self.available().first() == Some(&quote) {
                            out.push(quote);
                            self.pos += 1;
                            first_token = false;
                            continue;
                        }
                        break;
                    }
                    if self.escaped_by == Some(b) {
                        self.pos += 1;
                        self.ensure_bytes(1)?;
                        if let Some(&next) = self.available().first() {
                            self.pos += 1;
                            if first_token && out.is_empty() && next == b'N' {
                                self.ensure_bytes(1)?;
                                if self.available().first() == Some(&quote) {
                                    // "<esc>N" -> SQL NULL
                                    is_escaped_null = true;
                                } else {
                                    out.push(decode_data_escape(next));
                                }
                            } else {
                                out.push(decode_data_escape(next));
                            }
                            first_token = false;
                            continue;
                        }
                        break;
                    }
                    out.push(b);
                    self.pos += 1;
                    first_token = false;
                }
                // Consume any trailing characters until field_term / line_term / EOF
                // (standard MySQL tolerance for trailing spaces after closing quote).
                while !self.starts_with(field_term)? && !self.starts_with(line_term)? {
                    self.ensure_bytes(1)?;
                    if self.available().is_empty() {
                        break;
                    }
                    self.pos += 1;
                }
                if is_escaped_null && out.is_empty() {
                    return Ok(LoadField::Null);
                }
                return Ok(LoadField::Value(out));
            }
        }

        // Unenclosed field
        let mut out = Vec::new();
        let mut saw_escape_n_only = false;
        let mut has_any_escape = false;
        loop {
            if !field_term.is_empty() && self.starts_with(field_term)? {
                break;
            }
            if !line_term.is_empty() && self.starts_with(line_term)? {
                break;
            }
            self.ensure_bytes(1)?;
            if self.available().is_empty() {
                break;
            }
            let b = self.available()[0];
            if self.escaped_by == Some(b) {
                self.pos += 1;
                self.ensure_bytes(1)?;
                if let Some(&next) = self.available().first() {
                    self.pos += 1;
                    if out.is_empty() && !has_any_escape && b == b'\\' && next == b'N' {
                        saw_escape_n_only = true;
                        has_any_escape = true;
                    } else {
                        if saw_escape_n_only {
                            out.push(b'N');
                            saw_escape_n_only = false;
                        }
                        out.push(decode_data_escape(next));
                        has_any_escape = true;
                    }
                }
                continue;
            }
            if saw_escape_n_only {
                out.push(b'N');
                saw_escape_n_only = false;
            }
            out.push(b);
            self.pos += 1;
        }

        if saw_escape_n_only && out.is_empty() {
            return Ok(LoadField::Null);
        }
        if self.escaped_by.is_none() && out == b"NULL" {
            return Ok(LoadField::Null);
        }
        Ok(LoadField::Value(out))
    }
}

fn decode_data_escape(b: u8) -> u8 {
    match b {
        b'0' => 0x00,
        b'b' => 0x08,
        b'n' => b'\n',
        b'r' => b'\r',
        b't' => b'\t',
        b'Z' => 0x1A,
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor as IoCursor;

    #[test]
    fn parse_basic_and_full_clauses() {
        let stmt = parse_load_data(
            "LOAD DATA INFILE '/tmp/a.csv' REPLACE INTO TABLE mydb.`t_load` \
             CHARACTER SET utf8mb4 \
             FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' ESCAPED BY '\\\\' \
             LINES STARTING BY '>>' TERMINATED BY '\\r\\n' \
             IGNORE 1 LINES \
             (id, @raw_name, val) \
             SET name = UPPER(@raw_name), tag = CONCAT('v:', val);",
        )
        .unwrap();
        assert!(!stmt.local);
        assert_eq!(stmt.file_path, "/tmp/a.csv");
        assert_eq!(stmt.duplicate, LoadDataDuplicate::Replace);
        assert_eq!(stmt.table_db.as_deref(), Some("mydb"));
        assert_eq!(stmt.table_name, "t_load");
        assert_eq!(stmt.charset.as_deref(), Some("utf8mb4"));
        assert_eq!(stmt.field_terminated_by, b",");
        assert_eq!(stmt.field_enclosed_by, Some(b'"'));
        assert!(stmt.field_optionally_enclosed);
        assert_eq!(stmt.field_escaped_by, Some(b'\\'));
        assert_eq!(stmt.line_starting_by, b">>");
        assert_eq!(stmt.line_terminated_by, b"\r\n");
        assert_eq!(stmt.ignore_lines, 1);
        assert_eq!(
            stmt.targets,
            vec![
                LoadDataTarget::Column("id".to_string()),
                LoadDataTarget::UserVar("raw_name".to_string()),
                LoadDataTarget::Column("val".to_string()),
            ]
        );
        assert_eq!(
            stmt.set_clauses,
            vec![
                ("name".to_string(), "UPPER(@raw_name)".to_string()),
                ("tag".to_string(), "CONCAT('v:', val)".to_string()),
            ]
        );
    }

    #[test]
    fn parse_rejects_multi_byte_enclosure_and_escape() {
        let err = parse_load_data("LOAD DATA INFILE 'a.csv' INTO TABLE t FIELDS ENCLOSED BY 'ab'")
            .unwrap_err();
        assert_eq!(err.code, 1083);
        let err = parse_load_data("LOAD DATA INFILE 'a.csv' INTO TABLE t FIELDS ESCAPED BY 'ab'")
            .unwrap_err();
        assert_eq!(err.code, 1083);
    }

    #[test]
    fn reader_handles_csv_quotes_embedded_newlines_nulls_and_ignore_lines() {
        let stmt = parse_load_data(
            "LOAD DATA INFILE 'x.csv' INTO TABLE t \
             FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' ESCAPED BY '\\\\' \
             LINES TERMINATED BY '\\n' IGNORE 1 LINES",
        )
        .unwrap();
        let data = b"id,name,note\n1,\"Alice \"\"A\"\"\",\\N\n2,\"Line1\nLine2\",plain\\,comma\n";
        let mut reader = LoadDataReader::new(IoCursor::new(&data[..]), &stmt);
        let chunk = reader.next_chunk(10).unwrap();
        assert_eq!(chunk.len(), 2);
        assert_eq!(
            chunk[0],
            vec![
                LoadField::Value(b"1".to_vec()),
                LoadField::Value(b"Alice \"A\"".to_vec()),
                LoadField::Null,
            ]
        );
        assert_eq!(
            chunk[1],
            vec![
                LoadField::Value(b"2".to_vec()),
                LoadField::Value(b"Line1\nLine2".to_vec()),
                LoadField::Value(b"plain,comma".to_vec()),
            ]
        );
        assert!(reader.next_chunk(10).unwrap().is_empty());
    }

    #[test]
    fn secure_file_priv_enforces_null_empty_and_dir_containment() {
        let dir = tempfile::tempdir().unwrap();
        let allowed = dir.path().join("allowed");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&allowed).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let ok_file = allowed.join("good.csv");
        let bad_file = outside.join("secret.csv");
        std::fs::write(&ok_file, "1,a\n").unwrap();
        std::fs::write(&bad_file, "2,b\n").unwrap();

        // Default None -> 1290
        assert!(matches!(
            resolve_secure_file_path(None, ok_file.to_str().unwrap()),
            Err(SecureFileError::PreventedByOption)
        ));

        // Empty string -> unrestricted
        assert!(resolve_secure_file_path(Some(""), bad_file.to_str().unwrap()).is_ok());

        // Configured directory: relative & absolute inside allowed succeed
        let allow_str = allowed.to_str().unwrap();
        assert_eq!(
            resolve_secure_file_path(Some(allow_str), "good.csv").unwrap(),
            std::fs::canonicalize(&ok_file).unwrap()
        );
        assert_eq!(
            resolve_secure_file_path(Some(allow_str), ok_file.to_str().unwrap()).unwrap(),
            std::fs::canonicalize(&ok_file).unwrap()
        );

        // Traversal or outside absolute path -> 1290
        assert!(matches!(
            resolve_secure_file_path(Some(allow_str), "../outside/secret.csv"),
            Err(SecureFileError::PreventedByOption)
        ));
        assert!(matches!(
            resolve_secure_file_path(Some(allow_str), bad_file.to_str().unwrap()),
            Err(SecureFileError::PreventedByOption)
        ));

        // Missing file INSIDE allowed dir -> Io (error 29, not 1290)
        assert!(matches!(
            resolve_secure_file_path(Some(allow_str), "missing.csv"),
            Err(SecureFileError::Io(_))
        ));

        // Missing file OUTSIDE allowed dir -> 1290 (no existence leak)
        assert!(matches!(
            resolve_secure_file_path(Some(allow_str), "../outside/nonexistent.csv"),
            Err(SecureFileError::PreventedByOption)
        ));

        // Directory inside allowed dir -> Io (error 29)
        assert!(matches!(
            resolve_secure_file_path(Some(allow_str), "."),
            Err(SecureFileError::Io(_))
        ));

        // Symlink inside allowed dir pointing outside -> 1290
        #[cfg(unix)]
        {
            let link = allowed.join("escape.csv");
            std::os::unix::fs::symlink(&bad_file, &link).unwrap();
            assert!(matches!(
                resolve_secure_file_path(Some(allow_str), "escape.csv"),
                Err(SecureFileError::PreventedByOption)
            ));

            // Symlinked ancestor directory (mirrors macOS /var -> /private/var
            // and Windows non-verbatim C:\... vs canonical \\?\C:\...):
            // an absolute file path through the uncanonicalized alias of
            // `secure_file_priv` must succeed, and missing files inside it must
            // return Io (29) rather than 1290.
            let dir_alias = dir.path().join("allowed_alias");
            std::os::unix::fs::symlink(&allowed, &dir_alias).unwrap();
            let alias_file = dir_alias.join("good.csv");
            assert_eq!(
                resolve_secure_file_path(
                    Some(dir_alias.to_str().unwrap()),
                    alias_file.to_str().unwrap()
                )
                .unwrap(),
                std::fs::canonicalize(&ok_file).unwrap()
            );
            assert!(matches!(
                resolve_secure_file_path(
                    Some(dir_alias.to_str().unwrap()),
                    dir_alias.join("missing.csv").to_str().unwrap()
                ),
                Err(SecureFileError::Io(_))
            ));
        }
    }

    #[test]
    fn enclosed_escaped_null_across_buffer_boundary_and_custom_escape() {
        // Force a 3-byte BufReader so the closing quote of "\N" straddles a refill boundary.
        let stmt = parse_load_data(
            "LOAD DATA INFILE 'x.csv' INTO TABLE t FIELDS TERMINATED BY ',' ENCLOSED BY '\"'",
        )
        .unwrap();
        let data = b"\"\\N\",\"ok\"\n";
        let mut reader =
            LoadDataReader::new(std::io::BufReader::with_capacity(3, &data[..]), &stmt);
        let rows = reader.next_chunk(10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0],
            vec![LoadField::Null, LoadField::Value(b"ok".to_vec())]
        );

        // Custom ESCAPED BY '!' recognizes "!N" inside enclosed field as SQL NULL.
        let stmt2 = parse_load_data(
            "LOAD DATA INFILE 'x.csv' INTO TABLE t FIELDS TERMINATED BY ',' ENCLOSED BY '\"' ESCAPED BY '!'",
        )
        .unwrap();
        let data2 = b"\"!N\",\"v\"\n";
        let mut reader2 =
            LoadDataReader::new(std::io::BufReader::with_capacity(3, &data2[..]), &stmt2);
        let rows2 = reader2.next_chunk(10).unwrap();
        assert_eq!(rows2.len(), 1);
        assert_eq!(
            rows2[0],
            vec![LoadField::Null, LoadField::Value(b"v".to_vec())]
        );
    }
}
