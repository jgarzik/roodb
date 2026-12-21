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

/// Result of resolving a `SELECT ... INTO OUTFILE` path against `--secure-file-priv`.
#[derive(Debug)]
pub enum SecureOutfileError {
    /// `--secure-file-priv` is unset (`NULL`), or the target path lies outside
    /// the configured directory (MySQL error 1290).
    PreventedByOption,
    /// Target output file already exists (MySQL error 1086).
    AlreadyExists,
    /// Parent directory does not exist or cannot be written (MySQL error 1).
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
    resolve_secure_file_path_with_datadir(secure_file_priv, None, file_path)
}

fn candidate_path(base_priv: &Path, data_dir: Option<&str>, file_path: &str) -> PathBuf {
    let requested = Path::new(file_path);
    if requested.is_absolute() {
        requested.to_path_buf()
    } else if file_path.contains('/') {
        if let Some(dd) = data_dir.filter(|s| !s.is_empty()) {
            Path::new(dd).join(requested)
        } else {
            base_priv.join(requested)
        }
    } else {
        base_priv.join(requested)
    }
}

/// Validate and resolve a `LOAD DATA INFILE` path under `secure_file_priv`,
/// resolving relative paths containing `/` against `data_dir` (matching MySQL's
/// `datadir`-relative resolution for paths like `'../../tmp/t1.dat'`).
pub fn resolve_secure_file_path_with_datadir(
    secure_file_priv: Option<&str>,
    data_dir: Option<&str>,
    file_path: &str,
) -> Result<PathBuf, SecureFileError> {
    let Some(priv_dir) = secure_file_priv else {
        return Err(SecureFileError::PreventedByOption);
    };
    if priv_dir.is_empty() {
        let candidate = if Path::new(file_path).is_absolute() {
            PathBuf::from(file_path)
        } else if let Some(dd) = data_dir.filter(|s| !s.is_empty()) {
            Path::new(dd).join(file_path)
        } else {
            PathBuf::from(file_path)
        };
        let canon = std::fs::canonicalize(candidate).map_err(SecureFileError::Io)?;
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

    let candidate = candidate_path(&canon_base, data_dir, file_path);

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

/// Validate and resolve a `SELECT ... INTO OUTFILE` destination path against
/// `--secure-file-priv` and `data_dir`. Fails with `AlreadyExists` (1086) if
/// the destination already exists, or `PreventedByOption` (1290) if outside
/// `secure_file_priv`.
pub fn resolve_secure_outfile_path(
    secure_file_priv: Option<&str>,
    data_dir: Option<&str>,
    file_path: &str,
) -> Result<PathBuf, SecureOutfileError> {
    let Some(priv_dir) = secure_file_priv else {
        return Err(SecureOutfileError::PreventedByOption);
    };
    if priv_dir.is_empty() {
        let candidate = if Path::new(file_path).is_absolute() {
            PathBuf::from(file_path)
        } else if let Some(dd) = data_dir.filter(|s| !s.is_empty()) {
            Path::new(dd).join(file_path)
        } else {
            PathBuf::from(file_path)
        };
        if std::fs::symlink_metadata(&candidate).is_ok() {
            return Err(SecureOutfileError::AlreadyExists);
        }
        return Ok(candidate);
    }

    let canon_base =
        std::fs::canonicalize(priv_dir).map_err(|_| SecureOutfileError::PreventedByOption)?;
    if !canon_base.is_dir() {
        return Err(SecureOutfileError::PreventedByOption);
    }

    let candidate = candidate_path(&canon_base, data_dir, file_path);
    let normalized = normalize_lexical(&candidate);
    let resolved =
        canonicalize_existing_ancestor(&normalized).ok_or(SecureOutfileError::PreventedByOption)?;
    if !resolved.starts_with(&canon_base) {
        return Err(SecureOutfileError::PreventedByOption);
    }
    if std::fs::symlink_metadata(&resolved).is_ok() {
        return Err(SecureOutfileError::AlreadyExists);
    }
    let parent = resolved
        .parent()
        .ok_or_else(|| SecureOutfileError::Io(std::io::Error::other("Invalid output path")))?;
    let canon_parent = std::fs::canonicalize(parent).map_err(SecureOutfileError::Io)?;
    if !canon_parent.starts_with(&canon_base) {
        return Err(SecureOutfileError::PreventedByOption);
    }
    let file_name = resolved
        .file_name()
        .ok_or_else(|| SecureOutfileError::Io(std::io::Error::other("Invalid file name")))?;
    Ok(canon_parent.join(file_name))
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
    } else if local {
        // MySQL 8.0: LOAD DATA LOCAL INFILE defaults to IGNORE when neither
        // REPLACE nor IGNORE is specified.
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

    let mut opts = FieldsLinesOptions::default();
    parse_fields_and_lines_options(&mut cur, &mut opts)?;
    let field_terminated_by = opts.field_terminated_by;
    let field_enclosed_by = opts.field_enclosed_by;
    let field_optionally_enclosed = opts.field_optionally_enclosed;
    let field_escaped_by = opts.field_escaped_by;
    let line_starting_by = opts.line_starting_by;
    let line_terminated_by = opts.line_terminated_by;
    let mut ignore_lines = 0u64;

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

struct FieldsLinesOptions {
    field_terminated_by: Vec<u8>,
    field_enclosed_by: Option<u8>,
    field_optionally_enclosed: bool,
    field_escaped_by: Option<u8>,
    line_starting_by: Vec<u8>,
    line_terminated_by: Vec<u8>,
}

impl Default for FieldsLinesOptions {
    fn default() -> Self {
        Self {
            field_terminated_by: b"\t".to_vec(),
            field_enclosed_by: None,
            field_optionally_enclosed: false,
            field_escaped_by: Some(b'\\'),
            line_starting_by: Vec::new(),
            line_terminated_by: b"\n".to_vec(),
        }
    }
}

fn parse_fields_and_lines_options(
    cur: &mut Cursor<'_>,
    opts: &mut FieldsLinesOptions,
) -> Result<(), LoadDataParseError> {
    if cur.eat_keyword("FIELDS") || cur.eat_keyword("COLUMNS") {
        let mut saw_any = false;
        loop {
            if cur.eat_keyword("TERMINATED") {
                cur.expect_keyword("BY")?;
                opts.field_terminated_by = cur.parse_byte_string()?;
                saw_any = true;
            } else if cur.eat_keyword("OPTIONALLY") {
                cur.expect_keyword("ENCLOSED")?;
                cur.expect_keyword("BY")?;
                let bytes = cur.parse_byte_string()?;
                opts.field_enclosed_by = single_or_empty_byte(&bytes, "ENCLOSED BY")?;
                opts.field_optionally_enclosed = true;
                saw_any = true;
            } else if cur.eat_keyword("ENCLOSED") {
                cur.expect_keyword("BY")?;
                let bytes = cur.parse_byte_string()?;
                opts.field_enclosed_by = single_or_empty_byte(&bytes, "ENCLOSED BY")?;
                opts.field_optionally_enclosed = false;
                saw_any = true;
            } else if cur.eat_keyword("ESCAPED") {
                cur.expect_keyword("BY")?;
                let bytes = cur.parse_byte_string()?;
                opts.field_escaped_by = single_or_empty_byte(&bytes, "ESCAPED BY")?;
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

    if cur.eat_keyword("LINES") {
        let mut saw_any = false;
        loop {
            if cur.eat_keyword("STARTING") {
                cur.expect_keyword("BY")?;
                opts.line_starting_by = cur.parse_byte_string()?;
                saw_any = true;
            } else if cur.eat_keyword("TERMINATED") {
                cur.expect_keyword("BY")?;
                opts.line_terminated_by = cur.parse_byte_string()?;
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

    Ok(())
}

/// Parsed options for `SELECT ... INTO OUTFILE '...'`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutfileSpec {
    pub file_path: String,
    pub charset: Option<String>,
    pub field_terminated_by: Vec<u8>,
    pub field_enclosed_by: Option<u8>,
    pub field_optionally_enclosed: bool,
    pub field_escaped_by: Option<u8>,
    pub line_starting_by: Vec<u8>,
    pub line_terminated_by: Vec<u8>,
}

/// If `sql` is a `SELECT` containing a top-level `INTO OUTFILE '...'` clause
/// (either before `FROM` or near the end of the query), extract the `OutfileSpec`
/// and return `(select_sql_without_into_outfile, spec)`.
pub fn extract_select_into_outfile(
    sql: &str,
) -> Result<Option<(String, OutfileSpec)>, LoadDataParseError> {
    let mut head = Cursor::new(sql);
    let starts_select = head.eat_keyword("SELECT") || head.eat_byte(b'(');
    if !starts_select {
        return Ok(None);
    }

    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut depth = 0i32;
    while i < bytes.len() {
        let b = bytes[i];
        // Skip string/identifier literals.
        if b == b'\'' || b == b'"' || b == b'`' {
            let quote = b;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' && quote != b'`' && i + 1 < bytes.len() {
                    i += 2;
                    continue;
                }
                if bytes[i] == quote {
                    i += 1;
                    if i < bytes.len() && bytes[i] == quote {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        // Skip comments.
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'#' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'-'
            && i + 2 < bytes.len()
            && bytes[i + 1] == b'-'
            && bytes[i + 2].is_ascii_whitespace()
        {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'(' {
            depth += 1;
            i += 1;
            continue;
        }
        if b == b')' {
            depth = (depth - 1).max(0);
            i += 1;
            continue;
        }
        if depth == 0 && is_ident_start(b) {
            let word_start = i;
            i += 1;
            while i < bytes.len() && is_ident_cont(bytes[i]) {
                i += 1;
            }
            if sql[word_start..i].eq_ignore_ascii_case("INTO") {
                let mut cur = Cursor::new(&sql[i..]);
                if cur.eat_keyword("OUTFILE") {
                    let file_path = cur.parse_utf8_string()?;
                    let charset = if cur.eat_keyword("CHARACTER") {
                        cur.expect_keyword("SET")?;
                        Some(cur.parse_ident()?)
                    } else if cur.eat_keyword("CHARSET") {
                        Some(cur.parse_ident()?)
                    } else {
                        None
                    };
                    let mut opts = FieldsLinesOptions::default();
                    parse_fields_and_lines_options(&mut cur, &mut opts)?;
                    let clause_end = i + cur.pos;
                    let clean_sql = format!("{} {}", &sql[..word_start], &sql[clause_end..]);
                    return Ok(Some((
                        clean_sql,
                        OutfileSpec {
                            file_path,
                            charset,
                            field_terminated_by: opts.field_terminated_by,
                            field_enclosed_by: opts.field_enclosed_by,
                            field_optionally_enclosed: opts.field_optionally_enclosed,
                            field_escaped_by: opts.field_escaped_by,
                            line_starting_by: opts.line_starting_by,
                            line_terminated_by: opts.line_terminated_by,
                        },
                    )));
                }
            }
            continue;
        }
        i += 1;
    }

    Ok(None)
}

fn should_enclose_column(
    spec: &OutfileSpec,
    col: Option<&crate::planner::logical::OutputColumn>,
    datum: &crate::executor::datum::Datum,
) -> bool {
    if spec.field_enclosed_by.is_none() {
        return false;
    }
    if !spec.field_optionally_enclosed {
        return true;
    }
    use crate::catalog::DataType;
    if let Some(c) = col {
        if c.type_meta.is_year {
            return false;
        }
        return !matches!(
            c.data_type,
            DataType::Boolean
                | DataType::TinyInt
                | DataType::SmallInt
                | DataType::Int
                | DataType::BigInt
                | DataType::BigIntUnsigned
                | DataType::Float
                | DataType::Double
                | DataType::Decimal { .. }
                | DataType::Bit(_)
        );
    }
    !matches!(
        datum,
        crate::executor::datum::Datum::Bool(_)
            | crate::executor::datum::Datum::Int(_)
            | crate::executor::datum::Datum::UnsignedInt(_)
            | crate::executor::datum::Datum::Float(_)
            | crate::executor::datum::Datum::Decimal { .. }
            | crate::executor::datum::Datum::Bit { .. }
    )
}

const CP1251_HIGH: [u16; 128] = [
    0x0402, 0x0403, 0x201A, 0x0453, 0x201E, 0x2026, 0x2020, 0x2021, 0x20AC, 0x2030, 0x0409, 0x2039,
    0x040A, 0x040C, 0x040B, 0x040F, 0x0452, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
    0x0000, 0x2122, 0x0459, 0x203A, 0x045A, 0x045C, 0x045B, 0x045F, 0x00A0, 0x040E, 0x045E, 0x0408,
    0x00A4, 0x0490, 0x00A6, 0x00A7, 0x0401, 0x00A9, 0x0404, 0x00AB, 0x00AC, 0x00AD, 0x00AE, 0x0407,
    0x00B0, 0x00B1, 0x0406, 0x0456, 0x0491, 0x00B5, 0x00B6, 0x00B7, 0x0451, 0x2116, 0x0454, 0x00BB,
    0x0458, 0x0405, 0x0455, 0x0457, 0x0410, 0x0411, 0x0412, 0x0413, 0x0414, 0x0415, 0x0416, 0x0417,
    0x0418, 0x0419, 0x041A, 0x041B, 0x041C, 0x041D, 0x041E, 0x041F, 0x0420, 0x0421, 0x0422, 0x0423,
    0x0424, 0x0425, 0x0426, 0x0427, 0x0428, 0x0429, 0x042A, 0x042B, 0x042C, 0x042D, 0x042E, 0x042F,
    0x0430, 0x0431, 0x0432, 0x0433, 0x0434, 0x0435, 0x0436, 0x0437, 0x0438, 0x0439, 0x043A, 0x043B,
    0x043C, 0x043D, 0x043E, 0x043F, 0x0440, 0x0441, 0x0442, 0x0443, 0x0444, 0x0445, 0x0446, 0x0447,
    0x0448, 0x0449, 0x044A, 0x044B, 0x044C, 0x044D, 0x044E, 0x044F,
];

const KOI8R_HIGH: [u16; 128] = [
    0x2500, 0x2502, 0x250C, 0x2510, 0x2514, 0x2518, 0x251C, 0x2524, 0x252C, 0x2534, 0x253C, 0x2580,
    0x2584, 0x2588, 0x258C, 0x2590, 0x2591, 0x2592, 0x2593, 0x2320, 0x25A0, 0x2219, 0x221A, 0x2248,
    0x2264, 0x2265, 0x00A0, 0x2321, 0x00B0, 0x00B2, 0x00B7, 0x00F7, 0x2550, 0x2551, 0x2552, 0x0451,
    0x2553, 0x2554, 0x2555, 0x2556, 0x2557, 0x2558, 0x2559, 0x255A, 0x255B, 0x255C, 0x255D, 0x255E,
    0x255F, 0x2560, 0x2561, 0x0401, 0x2562, 0x2563, 0x2564, 0x2565, 0x2566, 0x2567, 0x2568, 0x2569,
    0x256A, 0x256B, 0x256C, 0x00A9, 0x044E, 0x0430, 0x0431, 0x0446, 0x0434, 0x0435, 0x0444, 0x0433,
    0x0445, 0x0438, 0x0439, 0x043A, 0x043B, 0x043C, 0x043D, 0x043E, 0x043F, 0x044F, 0x0440, 0x0441,
    0x0442, 0x0443, 0x0436, 0x0432, 0x044C, 0x044B, 0x0437, 0x0448, 0x044D, 0x0449, 0x0447, 0x044A,
    0x042E, 0x0410, 0x0411, 0x0426, 0x0414, 0x0415, 0x0424, 0x0413, 0x0425, 0x0418, 0x0419, 0x041A,
    0x041B, 0x041C, 0x041D, 0x041E, 0x041F, 0x042F, 0x0420, 0x0421, 0x0422, 0x0423, 0x0416, 0x0412,
    0x042C, 0x042B, 0x0417, 0x0428, 0x042D, 0x0429, 0x0427, 0x042A,
];

const CP866_HIGH: [u16; 128] = [
    0x0410, 0x0411, 0x0412, 0x0413, 0x0414, 0x0415, 0x0416, 0x0417, 0x0418, 0x0419, 0x041A, 0x041B,
    0x041C, 0x041D, 0x041E, 0x041F, 0x0420, 0x0421, 0x0422, 0x0423, 0x0424, 0x0425, 0x0426, 0x0427,
    0x0428, 0x0429, 0x042A, 0x042B, 0x042C, 0x042D, 0x042E, 0x042F, 0x0430, 0x0431, 0x0432, 0x0433,
    0x0434, 0x0435, 0x0436, 0x0437, 0x0438, 0x0439, 0x043A, 0x043B, 0x043C, 0x043D, 0x043E, 0x043F,
    0x2591, 0x2592, 0x2593, 0x2502, 0x2524, 0x2561, 0x2562, 0x2556, 0x2555, 0x2563, 0x2551, 0x2557,
    0x255D, 0x255C, 0x255B, 0x2510, 0x2514, 0x2534, 0x252C, 0x251C, 0x2500, 0x253C, 0x255E, 0x255F,
    0x255A, 0x2554, 0x2569, 0x2566, 0x2560, 0x2550, 0x256C, 0x2567, 0x2568, 0x2564, 0x2565, 0x2559,
    0x2558, 0x2552, 0x2553, 0x256B, 0x256A, 0x2518, 0x250C, 0x2588, 0x2584, 0x258C, 0x2590, 0x2580,
    0x0440, 0x0441, 0x0442, 0x0443, 0x0444, 0x0445, 0x0446, 0x0447, 0x0448, 0x0449, 0x044A, 0x044B,
    0x044C, 0x044D, 0x044E, 0x044F, 0x0401, 0x0451, 0x0404, 0x0454, 0x0407, 0x0457, 0x040E, 0x045E,
    0x00B0, 0x2219, 0x00B7, 0x221A, 0x2116, 0x00A4, 0x25A0, 0x00A0,
];

const LATIN2_HIGH: [u16; 128] = [
    0x0080, 0x0081, 0x0082, 0x0083, 0x0084, 0x0085, 0x0086, 0x0087, 0x0088, 0x0089, 0x008A, 0x008B,
    0x008C, 0x008D, 0x008E, 0x008F, 0x0090, 0x0091, 0x0092, 0x0093, 0x0094, 0x0095, 0x0096, 0x0097,
    0x0098, 0x0099, 0x009A, 0x009B, 0x009C, 0x009D, 0x009E, 0x009F, 0x00A0, 0x0104, 0x02D8, 0x0141,
    0x00A4, 0x013D, 0x015A, 0x00A7, 0x00A8, 0x0160, 0x015E, 0x0164, 0x0179, 0x00AD, 0x017D, 0x017B,
    0x00B0, 0x0105, 0x02DB, 0x0142, 0x00B4, 0x013E, 0x015B, 0x02C7, 0x00B8, 0x0161, 0x015F, 0x0165,
    0x017A, 0x02DD, 0x017E, 0x017C, 0x0154, 0x00C1, 0x00C2, 0x0102, 0x00C4, 0x0139, 0x0106, 0x00C7,
    0x010C, 0x00C9, 0x0118, 0x00CB, 0x011A, 0x00CD, 0x00CE, 0x010E, 0x0110, 0x0143, 0x0147, 0x00D3,
    0x00D4, 0x0150, 0x00D6, 0x00D7, 0x0158, 0x016E, 0x00DA, 0x0170, 0x00DC, 0x00DD, 0x0162, 0x00DF,
    0x0155, 0x00E1, 0x00E2, 0x0103, 0x00E4, 0x013A, 0x0107, 0x00E7, 0x010D, 0x00E9, 0x0119, 0x00EB,
    0x011B, 0x00ED, 0x00EE, 0x010F, 0x0111, 0x0144, 0x0148, 0x00F3, 0x00F4, 0x0151, 0x00F6, 0x00F7,
    0x0159, 0x016F, 0x00FA, 0x0171, 0x00FC, 0x00FD, 0x0163, 0x02D9,
];

const LATIN5_HIGH: [u16; 128] = [
    0x0080, 0x0081, 0x0082, 0x0083, 0x0084, 0x0085, 0x0086, 0x0087, 0x0088, 0x0089, 0x008A, 0x008B,
    0x008C, 0x008D, 0x008E, 0x008F, 0x0090, 0x0091, 0x0092, 0x0093, 0x0094, 0x0095, 0x0096, 0x0097,
    0x0098, 0x0099, 0x009A, 0x009B, 0x009C, 0x009D, 0x009E, 0x009F, 0x00A0, 0x00A1, 0x00A2, 0x00A3,
    0x00A4, 0x00A5, 0x00A6, 0x00A7, 0x00A8, 0x00A9, 0x00AA, 0x00AB, 0x00AC, 0x00AD, 0x00AE, 0x00AF,
    0x00B0, 0x00B1, 0x00B2, 0x00B3, 0x00B4, 0x00B5, 0x00B6, 0x00B7, 0x00B8, 0x00B9, 0x00BA, 0x00BB,
    0x00BC, 0x00BD, 0x00BE, 0x00BF, 0x00C0, 0x00C1, 0x00C2, 0x00C3, 0x00C4, 0x00C5, 0x00C6, 0x00C7,
    0x00C8, 0x00C9, 0x00CA, 0x00CB, 0x00CC, 0x00CD, 0x00CE, 0x00CF, 0x011E, 0x00D1, 0x00D2, 0x00D3,
    0x00D4, 0x00D5, 0x00D6, 0x00D7, 0x00D8, 0x00D9, 0x00DA, 0x00DB, 0x00DC, 0x0130, 0x015E, 0x00DF,
    0x00E0, 0x00E1, 0x00E2, 0x00E3, 0x00E4, 0x00E5, 0x00E6, 0x00E7, 0x00E8, 0x00E9, 0x00EA, 0x00EB,
    0x00EC, 0x00ED, 0x00EE, 0x00EF, 0x011F, 0x00F1, 0x00F2, 0x00F3, 0x00F4, 0x00F5, 0x00F6, 0x00F7,
    0x00F8, 0x00F9, 0x00FA, 0x00FB, 0x00FC, 0x0131, 0x015F, 0x00FF,
];

const CP1250_HIGH: [u16; 128] = [
    0x20AC, 0x0000, 0x201A, 0x0000, 0x201E, 0x2026, 0x2020, 0x2021, 0x0000, 0x2030, 0x0160, 0x2039,
    0x015A, 0x0164, 0x017D, 0x0179, 0x0000, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
    0x0000, 0x2122, 0x0161, 0x203A, 0x015B, 0x0165, 0x017E, 0x017A, 0x00A0, 0x02C7, 0x02D8, 0x0141,
    0x00A4, 0x0104, 0x00A6, 0x00A7, 0x00A8, 0x00A9, 0x015E, 0x00AB, 0x00AC, 0x00AD, 0x00AE, 0x017B,
    0x00B0, 0x00B1, 0x02DB, 0x0142, 0x00B4, 0x00B5, 0x00B6, 0x00B7, 0x00B8, 0x0105, 0x015F, 0x00BB,
    0x013D, 0x02DD, 0x013E, 0x017C, 0x0154, 0x00C1, 0x00C2, 0x0102, 0x00C4, 0x0139, 0x0106, 0x00C7,
    0x010C, 0x00C9, 0x0118, 0x00CB, 0x011A, 0x00CD, 0x00CE, 0x010E, 0x0110, 0x0143, 0x0147, 0x00D3,
    0x00D4, 0x0150, 0x00D6, 0x00D7, 0x0158, 0x016E, 0x00DA, 0x0170, 0x00DC, 0x00DD, 0x0162, 0x00DF,
    0x0155, 0x00E1, 0x00E2, 0x0103, 0x00E4, 0x013A, 0x0107, 0x00E7, 0x010D, 0x00E9, 0x0119, 0x00EB,
    0x011B, 0x00ED, 0x00EE, 0x010F, 0x0111, 0x0144, 0x0148, 0x00F3, 0x00F4, 0x0151, 0x00F6, 0x00F7,
    0x0159, 0x016F, 0x00FA, 0x0171, 0x00FC, 0x00FD, 0x0163, 0x02D9,
];

fn encode_single_byte_table(s: &str, high_table: &[u16; 128]) -> Vec<u8> {
    s.chars()
        .map(|c| {
            let cp = c as u32;
            if cp < 0x80 {
                cp as u8
            } else if cp <= 0xFFFF {
                let cp16 = cp as u16;
                high_table
                    .iter()
                    .position(|&entry| entry != 0 && entry == cp16)
                    .map(|idx| 0x80 + idx as u8)
                    .unwrap_or(b'?')
            } else {
                b'?'
            }
        })
        .collect()
}

/// Encode a UTF-8 string into the target `SELECT ... INTO OUTFILE` character set.
pub fn encode_outfile_string_for_charset(s: &str, cs: crate::collation::CharsetId) -> Vec<u8> {
    use crate::collation::CharsetId as Charset;
    match cs {
        Charset::Utf8mb4 | Charset::Utf8mb3 | Charset::Binary | Charset::Filename => {
            s.as_bytes().to_vec()
        }
        Charset::Ascii => s
            .chars()
            .map(|c| if c.is_ascii() { c as u8 } else { b'?' })
            .collect(),
        Charset::Latin1 => s
            .chars()
            .map(|c| match c {
                '\u{0000}'..='\u{007F}' | '\u{00A0}'..='\u{00FF}' => c as u8,
                '\u{20AC}' => 0x80,
                '\u{201A}' => 0x82,
                '\u{0192}' => 0x83,
                '\u{201E}' => 0x84,
                '\u{2026}' => 0x85,
                '\u{2020}' => 0x86,
                '\u{2021}' => 0x87,
                '\u{02C6}' => 0x88,
                '\u{2030}' => 0x89,
                '\u{0160}' => 0x8A,
                '\u{2039}' => 0x8B,
                '\u{0152}' => 0x8C,
                '\u{017D}' => 0x8E,
                '\u{2018}' => 0x91,
                '\u{2019}' => 0x92,
                '\u{201C}' => 0x93,
                '\u{201D}' => 0x94,
                '\u{2022}' => 0x95,
                '\u{2013}' => 0x96,
                '\u{2014}' => 0x97,
                '\u{02DC}' => 0x98,
                '\u{2122}' => 0x99,
                '\u{0161}' => 0x9A,
                '\u{203A}' => 0x9B,
                '\u{0153}' => 0x9C,
                '\u{017E}' => 0x9E,
                '\u{0178}' => 0x9F,
                _ => b'?',
            })
            .collect(),
        Charset::Cp1251 => encode_single_byte_table(s, &CP1251_HIGH),
        Charset::Koi8r => encode_single_byte_table(s, &KOI8R_HIGH),
        Charset::Cp866 => encode_single_byte_table(s, &CP866_HIGH),
        Charset::Latin2 => encode_single_byte_table(s, &LATIN2_HIGH),
        Charset::Latin5 => encode_single_byte_table(s, &LATIN5_HIGH),
        Charset::Cp1250 => encode_single_byte_table(s, &CP1250_HIGH),
        Charset::Cp932 => crate::collation::CharsetId::Cp932
            .encode_wire_str(s)
            .into_owned(),
        Charset::Swe7 => s
            .chars()
            .map(|c| match c {
                'É' => b'@',
                'Ä' => b'[',
                'Ö' => b'\\',
                'Å' => b']',
                'Ü' => b'^',
                'é' => b'`',
                'ä' => b'{',
                'ö' => b'|',
                'å' => b'}',
                'ü' => b'~',
                c if c.is_ascii() => c as u8,
                _ => b'?',
            })
            .collect(),
        Charset::Utf16 | Charset::Ucs2 => {
            let mut out = Vec::with_capacity(s.len() * 2);
            for u in s.encode_utf16() {
                out.extend_from_slice(&u.to_be_bytes());
            }
            out
        }
        Charset::Utf16le => {
            let mut out = Vec::with_capacity(s.len() * 2);
            for u in s.encode_utf16() {
                out.extend_from_slice(&u.to_le_bytes());
            }
            out
        }
        Charset::Utf32 => {
            let mut out = Vec::with_capacity(s.len() * 4);
            for c in s.chars() {
                out.extend_from_slice(&(c as u32).to_be_bytes());
            }
            out
        }
    }
}

/// Format one query result row into `out` according to `OutfileSpec`.
pub fn format_outfile_row(
    row: &crate::executor::row::Row,
    cols: &[crate::planner::logical::OutputColumn],
    spec: &OutfileSpec,
    out: &mut Vec<u8>,
) {
    let target_cs = spec
        .charset
        .as_deref()
        .and_then(crate::collation::CharsetId::from_name);
    out.extend_from_slice(&spec.line_starting_by);
    for (idx, datum) in row.iter().enumerate() {
        if idx > 0 {
            out.extend_from_slice(&spec.field_terminated_by);
        }
        let col = cols.get(idx);
        let Some(raw) = crate::protocol::roodb::resultset::format_datum_raw_bytes(datum, col)
        else {
            if let Some(esc) = spec.field_escaped_by {
                out.push(esc);
                out.push(b'N');
            } else {
                out.extend_from_slice(b"NULL");
            }
            continue;
        };
        let raw = match (target_cs, datum) {
            (Some(cs), crate::executor::datum::Datum::String(s)) => {
                encode_outfile_string_for_charset(s, cs)
            }
            _ => raw,
        };

        let enclose = should_enclose_column(spec, col, datum);
        if enclose {
            out.push(spec.field_enclosed_by.unwrap());
        }
        if let Some(esc) = spec.field_escaped_by {
            for &b in &raw {
                if b == 0 {
                    out.push(esc);
                    out.push(b'0');
                } else if b == esc
                    || spec.field_enclosed_by == Some(b)
                    || (!enclose && spec.field_terminated_by.first() == Some(&b))
                    || spec.line_terminated_by.first() == Some(&b)
                {
                    out.push(esc);
                    out.push(b);
                } else {
                    out.push(b);
                }
            }
        } else if enclose {
            let quote = spec.field_enclosed_by.unwrap();
            for &b in &raw {
                if b == quote {
                    out.push(quote);
                }
                out.push(b);
            }
        } else {
            out.extend_from_slice(&raw);
        }
        if enclose {
            out.push(spec.field_enclosed_by.unwrap());
        }
    }
    out.extend_from_slice(&spec.line_terminated_by);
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
                    if out.is_empty() && !has_any_escape && next == b'N' {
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

        // Unenclosed custom ESCAPED BY '\'' recognizes "'N" as SQL NULL.
        let stmt3 = parse_load_data(
            "LOAD DATA INFILE 'x.csv' INTO TABLE t FIELDS TERMINATED BY ',' ESCAPED BY '\\''",
        )
        .unwrap();
        let data3 = b"1,'N,'N\n";
        let mut reader3 = LoadDataReader::new(IoCursor::new(&data3[..]), &stmt3);
        let rows3 = reader3.next_chunk(10).unwrap();
        assert_eq!(
            rows3[0],
            vec![
                LoadField::Value(b"1".to_vec()),
                LoadField::Null,
                LoadField::Null,
            ]
        );
    }

    #[test]
    fn load_data_local_defaults_to_ignore() {
        let local_stmt = parse_load_data("LOAD DATA LOCAL INFILE 'a.csv' INTO TABLE t").unwrap();
        assert!(local_stmt.local);
        assert_eq!(local_stmt.duplicate, LoadDataDuplicate::Ignore);

        let local_replace =
            parse_load_data("LOAD DATA LOCAL INFILE 'a.csv' REPLACE INTO TABLE t").unwrap();
        assert_eq!(local_replace.duplicate, LoadDataDuplicate::Replace);

        let server_stmt = parse_load_data("LOAD DATA INFILE 'a.csv' INTO TABLE t").unwrap();
        assert!(!server_stmt.local);
        assert_eq!(server_stmt.duplicate, LoadDataDuplicate::Error);
    }

    #[test]
    fn extract_outfile_and_roundtrip_format() {
        assert!(extract_select_into_outfile("SELECT 1 INTO @x")
            .unwrap()
            .is_none());
        assert!(
            extract_select_into_outfile("SELECT 'INTO OUTFILE foo' FROM t")
                .unwrap()
                .is_none()
        );

        let (clean, spec) = extract_select_into_outfile(
            "SELECT * INTO OUTFILE '../../tmp/t1.dat' \
             FIELDS ENCLOSED BY '\"' OPTIONALLY ENCLOSED BY ':' \
             LINES TERMINATED BY '\\r\\n' FROM t1",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            clean.split_whitespace().collect::<Vec<_>>(),
            vec!["SELECT", "*", "FROM", "t1"]
        );
        assert_eq!(spec.file_path, "../../tmp/t1.dat");
        assert_eq!(spec.field_enclosed_by, Some(b':'));
        assert!(spec.field_optionally_enclosed);
        assert_eq!(spec.line_terminated_by, b"\r\n");

        let make_col =
            |id, name: &str, data_type, nullable| crate::planner::logical::OutputColumn {
                id,
                name: name.to_string(),
                data_type,
                nullable,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: crate::catalog::ColumnTypeMeta::default(),
            };
        let cols = vec![
            make_col(0, "c1", crate::catalog::DataType::Int, false),
            make_col(1, "c2", crate::catalog::DataType::Blob, true),
            make_col(2, "c3", crate::catalog::DataType::Varchar(20), true),
        ];
        let row = crate::executor::row::Row::new(vec![
            crate::executor::datum::Datum::Int(7),
            crate::executor::datum::Datum::Bytes(b"ab\0c".to_vec()),
            crate::executor::datum::Datum::String("14:38:37".to_string()),
        ]);
        let mut buf = Vec::new();
        format_outfile_row(&row, &cols, &spec, &mut buf);
        assert_eq!(buf, b"7\t:ab\\0c:\t:14\\:38\\:37:\r\n");

        let load_stmt = parse_load_data(
            "LOAD DATA INFILE 'x' INTO TABLE t \
             FIELDS ENCLOSED BY '\"' OPTIONALLY ENCLOSED BY ':' LINES TERMINATED BY '\\r\\n'",
        )
        .unwrap();
        let mut reader = LoadDataReader::new(IoCursor::new(&buf[..]), &load_stmt);
        let parsed = reader.next_chunk(10).unwrap();
        assert_eq!(
            parsed[0],
            vec![
                LoadField::Value(b"7".to_vec()),
                LoadField::Value(b"ab\0c".to_vec()),
                LoadField::Value(b"14:38:37".to_vec()),
            ]
        );
    }

    #[test]
    fn datadir_relative_infile_and_outfile_security() {
        let dir = tempfile::tempdir().unwrap();
        let vardir = dir.path().join("var");
        let datadir = vardir.join("mysqld.1").join("data_1");
        let tmpdir = vardir.join("tmp");
        std::fs::create_dir_all(&datadir).unwrap();
        std::fs::create_dir_all(&tmpdir).unwrap();

        let priv_str = vardir.to_str().unwrap();
        let dd_str = datadir.to_str().unwrap();

        let out_path =
            resolve_secure_outfile_path(Some(priv_str), Some(dd_str), "../../tmp/t1.dat").unwrap();
        assert_eq!(
            out_path,
            std::fs::canonicalize(&tmpdir).unwrap().join("t1.dat")
        );

        // Creating the file then calling outfile again -> AlreadyExists (1086).
        std::fs::write(&out_path, "1\tabc\n").unwrap();
        assert!(matches!(
            resolve_secure_outfile_path(Some(priv_str), Some(dd_str), "../../tmp/t1.dat"),
            Err(SecureOutfileError::AlreadyExists)
        ));

        // Reading it back via datadir-relative LOAD DATA INFILE succeeds.
        let in_path =
            resolve_secure_file_path_with_datadir(Some(priv_str), Some(dd_str), "../../tmp/t1.dat")
                .unwrap();
        assert_eq!(in_path, std::fs::canonicalize(&out_path).unwrap());

        // Escaping secure_file_priv via extra ../ -> PreventedByOption (1290).
        assert!(matches!(
            resolve_secure_outfile_path(Some(priv_str), Some(dd_str), "../../../escape.dat"),
            Err(SecureOutfileError::PreventedByOption)
        ));
    }
}
