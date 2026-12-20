//! Unified MySQL-compatible Diagnostics Area.
//!
//! Tracks Notes, Warnings, and Errors produced by the most recent non-diagnostic
//! statement (including failed statements and refused `COM_STMT_PREPARE`),
//! enforces `max_error_count`, and backs `SHOW WARNINGS`, `SHOW ERRORS`,
//! `SHOW COUNT(*) WARNINGS`, `SHOW COUNT(*) ERRORS`, `@@warning_count`,
//! `@@error_count`, and protocol packet warning counts.

/// Severity level of a diagnostic condition, matching MySQL's `Level` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticLevel {
    Note,
    Warning,
    Error,
}

impl DiagnosticLevel {
    /// Canonical MySQL string for the `Level` column of `SHOW WARNINGS`/`SHOW ERRORS`.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Note => "Note",
            Self::Warning => "Warning",
            Self::Error => "Error",
        }
    }

    /// Parse a level string (case-insensitive), defaulting to `Warning`.
    pub fn from_str_lossy(s: &str) -> Self {
        if s.eq_ignore_ascii_case("Error") {
            Self::Error
        } else if s.eq_ignore_ascii_case("Note") {
            Self::Note
        } else {
            Self::Warning
        }
    }
}

/// A single condition stored in the session's diagnostics area.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnosticCondition {
    pub level: DiagnosticLevel,
    pub code: u16,
    pub sqlstate: String,
    pub message: String,
}

/// Default MySQL 8.0 `max_error_count`.
pub const DEFAULT_MAX_ERROR_COUNT: usize = 1024;
/// Maximum allowed `max_error_count` (MySQL 8.0).
pub const MAX_ERROR_COUNT_UPPER: usize = 65535;

/// Per-session diagnostics area for the current/last statement.
#[derive(Debug, Clone)]
pub struct DiagnosticsArea {
    conditions: Vec<DiagnosticCondition>,
    /// Total diagnostic conditions pushed (Notes + Warnings + Errors), even if
    /// truncated by `max_error_count`. Matches MySQL `SHOW COUNT(*) WARNINGS`.
    total_count: u64,
    /// Total `Error`-level conditions pushed. Matches MySQL `SHOW COUNT(*) ERRORS`.
    error_count: u64,
    /// Counts snapshot from the previous statement (saved by `begin_statement`),
    /// returned by `@@warning_count` / `@@error_count` during a non-diagnostic statement.
    prev_warning_count: u64,
    prev_error_count: u64,
    /// Maximum number of conditions retained in `conditions`.
    max_error_count: usize,
}

impl Default for DiagnosticsArea {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_ERROR_COUNT)
    }
}

impl DiagnosticsArea {
    /// Create an empty diagnostics area with the given retention limit.
    pub fn new(max_error_count: usize) -> Self {
        Self {
            conditions: Vec::new(),
            total_count: 0,
            error_count: 0,
            prev_warning_count: 0,
            prev_error_count: 0,
            max_error_count: max_error_count.min(MAX_ERROR_COUNT_UPPER),
        }
    }

    /// Start a new non-diagnostic statement: snapshot the previous statement's
    /// counts for `@@warning_count`/`@@error_count` and clear current conditions.
    pub fn begin_statement(&mut self) {
        self.prev_warning_count = self.total_count;
        self.prev_error_count = self.error_count;
        self.conditions.clear();
        self.total_count = 0;
        self.error_count = 0;
    }

    /// Reset all conditions and previous-statement snapshots (e.g. session reset).
    pub fn clear(&mut self) {
        self.conditions.clear();
        self.total_count = 0;
        self.error_count = 0;
        self.prev_warning_count = 0;
        self.prev_error_count = 0;
    }

    /// Capture a snapshot of the current diagnostics counts so a routine
    /// handler can roll back handled warnings cleanly even when
    /// `max_error_count == 0` or the buffer is full.
    pub fn snapshot(&self) -> (usize, u64, u64) {
        (self.conditions.len(), self.total_count, self.error_count)
    }

    /// Restore buffered conditions and counters to a prior [`Self::snapshot`].
    pub fn restore_snapshot(&mut self, snap: (usize, u64, u64)) {
        self.conditions.truncate(snap.0);
        self.total_count = snap.1;
        self.error_count = snap.2;
    }

    /// Previous statement's total condition count (for `@@session.warning_count`).
    #[inline]
    pub fn prev_warning_count(&self) -> u64 {
        self.prev_warning_count
    }

    /// Previous statement's error count (for `@@session.error_count`).
    #[inline]
    pub fn prev_error_count(&self) -> u64 {
        self.prev_error_count
    }

    /// Current `max_error_count` limit.
    #[inline]
    pub fn max_error_count(&self) -> usize {
        self.max_error_count
    }

    /// Update `max_error_count` (clamped to MySQL's `0..=65535`).
    pub fn set_max_error_count(&mut self, limit: usize) {
        self.max_error_count = limit.min(MAX_ERROR_COUNT_UPPER);
        if self.conditions.len() > self.max_error_count {
            self.conditions.truncate(self.max_error_count);
        }
    }

    /// Push a condition of arbitrary severity.
    pub fn push(
        &mut self,
        level: DiagnosticLevel,
        code: u16,
        sqlstate: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.total_count = self.total_count.saturating_add(1);
        if level == DiagnosticLevel::Error {
            self.error_count = self.error_count.saturating_add(1);
        }
        if self.conditions.len() < self.max_error_count {
            self.conditions.push(DiagnosticCondition {
                level,
                code,
                sqlstate: sqlstate.into(),
                message: message.into(),
            });
        }
    }

    /// Push a `Note` condition.
    pub fn push_note(&mut self, code: u16, message: impl Into<String>) {
        self.push(DiagnosticLevel::Note, code, "01000", message);
    }

    /// Push a `Warning` condition.
    pub fn push_warning(&mut self, code: u16, message: impl Into<String>) {
        self.push(DiagnosticLevel::Warning, code, "01000", message);
    }

    /// Push an `Error` condition.
    pub fn push_error(
        &mut self,
        code: u16,
        sqlstate: impl Into<String>,
        message: impl Into<String>,
    ) {
        self.push(DiagnosticLevel::Error, code, sqlstate, message);
    }

    /// Total conditions (Notes + Warnings + Errors) — MySQL `@@session.warning_count`.
    #[inline]
    pub fn warning_count(&self) -> u64 {
        self.total_count
    }

    /// Total conditions saturated to `u16` for MySQL wire protocol packets.
    #[inline]
    pub fn warning_count_u16(&self) -> u16 {
        u16::try_from(self.total_count).unwrap_or(u16::MAX)
    }

    /// Total error-level conditions — MySQL `@@session.error_count`.
    #[inline]
    pub fn error_count(&self) -> u64 {
        self.error_count
    }

    /// All retained conditions (for `SHOW WARNINGS`).
    #[inline]
    pub fn conditions(&self) -> &[DiagnosticCondition] {
        &self.conditions
    }

    /// Slice retained conditions using MySQL `LIMIT [offset,] count`.
    pub fn slice_conditions(&self, offset: usize, count: Option<usize>) -> &[DiagnosticCondition] {
        if offset >= self.conditions.len() {
            return &[];
        }
        let rest = &self.conditions[offset..];
        match count {
            Some(n) => &rest[..n.min(rest.len())],
            None => rest,
        }
    }

    /// Slice retained error-level conditions using MySQL `LIMIT [offset,] count`.
    pub fn slice_errors(&self, offset: usize, count: Option<usize>) -> Vec<&DiagnosticCondition> {
        let iter = self
            .conditions
            .iter()
            .filter(|c| c.level == DiagnosticLevel::Error)
            .skip(offset);
        match count {
            Some(n) => iter.take(n).collect(),
            None => iter.collect(),
        }
    }
}

/// Parse an optional trailing `LIMIT [offset,] count` clause from `SHOW WARNINGS`
/// or `SHOW ERRORS` (after the `WARNINGS` / `ERRORS` keyword).
///
/// Returns `Ok((offset, count))` or `Err(msg)` on malformed syntax.
pub fn parse_show_diagnostics_limit(tail: &str) -> Result<(usize, Option<usize>), String> {
    let trimmed = tail.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Ok((0, None));
    }
    let Some(after_limit) = trimmed
        .get(..5)
        .filter(|kw| kw.eq_ignore_ascii_case("LIMIT"))
        .map(|_| &trimmed[5..])
        .filter(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
    else {
        return Err(format!(
            "You have an error in your SQL syntax near '{trimmed}'"
        ));
    };
    let args = after_limit.trim();
    if args.is_empty() {
        return Err("You have an error in your SQL syntax near 'LIMIT'".to_string());
    }
    if let Some((a, b)) = args.split_once(',') {
        let offset = a
            .trim()
            .parse::<usize>()
            .map_err(|_| format!("Invalid LIMIT offset '{}'", a.trim()))?;
        let count = b
            .trim()
            .parse::<usize>()
            .map_err(|_| format!("Invalid LIMIT count '{}'", b.trim()))?;
        Ok((offset, Some(count)))
    } else {
        let count = args
            .parse::<usize>()
            .map_err(|_| format!("Invalid LIMIT count '{args}'"))?;
        Ok((0, Some(count)))
    }
}

/// Condition number expression in `GET DIAGNOSTICS CONDITION <n>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiagnosticsCondNumber {
    Literal(i64),
    UserVar(String),
}

/// Target of a `GET [CURRENT | STACKED] DIAGNOSTICS` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GetDiagnosticsKind {
    /// Statement-level items (`NUMBER`, `ROW_COUNT`).
    Statement(Vec<(String, String)>),
    /// Condition-level items (`MYSQL_ERRNO`, `MESSAGE_TEXT`, `RETURNED_SQLSTATE`, ...).
    Condition {
        number: DiagnosticsCondNumber,
        items: Vec<(String, String)>,
    },
}

/// Parsed `GET [CURRENT | STACKED] DIAGNOSTICS ...` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetDiagnosticsStmt {
    pub stacked: bool,
    pub kind: GetDiagnosticsKind,
}

/// Strip leading whitespace and SQL comments (`/* ... */`, `-- ...`, `# ...`)
/// so top-level keyword checks (`GET DIAGNOSTICS`, `SHOW WARNINGS`, etc.) work
/// even when queries carry comment headers.
pub(crate) fn strip_leading_sql_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        let b = s.as_bytes();
        if b.starts_with(b"/*") {
            if let Some(end) = s[2..].find("*/") {
                s = &s[2 + end + 2..];
                continue;
            }
            return "";
        }
        if b.starts_with(b"#")
            || (b.len() >= 2
                && b[0] == b'-'
                && b[1] == b'-'
                && (b.len() == 2 || b[2].is_ascii_whitespace()))
        {
            if let Some(nl) = s.find('\n') {
                s = &s[nl + 1..];
                continue;
            }
            return "";
        }
        return s;
    }
}

/// Strip a leading SQL keyword (case-insensitive, word-boundary terminated).
fn strip_kw<'a>(text: &'a str, kw: &str) -> Option<&'a str> {
    let head = text.get(..kw.len())?;
    let after = &text[kw.len()..];
    let boundary = !after.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_' || c == '$');
    (head.eq_ignore_ascii_case(kw) && boundary).then(|| after.trim_start())
}

/// Parse a user-variable reference (`@foo`, ``@`a b` ``, `@'a b'`, `@"a b"`)
/// from the start of `s`, returning `(normalized_var_name, remaining_slice)`.
fn parse_user_var_prefix(s: &str) -> Option<(String, &str)> {
    let after_at = s.strip_prefix('@')?;
    let bytes = after_at.as_bytes();
    let first = *bytes.first()?;
    if matches!(first, b'`' | b'\'' | b'"') {
        let q = first;
        let mut i = 1usize;
        let mut raw = String::new();
        while i < bytes.len() {
            if bytes[i] == q {
                if bytes.get(i + 1) == Some(&q) {
                    raw.push(q as char);
                    i += 2;
                    continue;
                }
                if raw.is_empty() {
                    return None;
                }
                return Some((raw.to_lowercase(), &after_at[i + 1..]));
            }
            let ch = after_at[i..].chars().next()?;
            raw.push(ch);
            i += ch.len_utf8();
        }
        None
    } else {
        let mut i = 0usize;
        while i < bytes.len()
            && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'$' | b'.'))
        {
            i += 1;
        }
        if i == 0 {
            return None;
        }
        Some((after_at[..i].to_ascii_lowercase(), &after_at[i..]))
    }
}

/// Split `s` on top-level commas outside quotes (`` ` ``, `'`, `"`).
fn split_top_level_commas(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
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
        if matches!(b, b'`' | b'\'' | b'"') {
            quote = Some(b);
            i += 1;
            continue;
        }
        if b == b',' {
            parts.push(&s[start..i]);
            start = i + 1;
        }
        i += 1;
    }
    parts.push(&s[start..]);
    parts
}

/// Parse a comma-separated list of `@var = ITEM_NAME` assignments and validate
/// every item name against `is_condition` so syntax errors never cause partial
/// variable mutations.
fn parse_diag_assignments(rest: &str, is_condition: bool) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for raw_part in split_top_level_commas(rest) {
        let part = raw_part.trim();
        if part.is_empty() {
            return Err("You have an error in your SQL syntax near 'DIAGNOSTICS'".to_string());
        }
        let Some((var_name, after_var)) = parse_user_var_prefix(part) else {
            return Err(format!(
                "You have an error in your SQL syntax near '{part}'"
            ));
        };
        let Some(rhs) = after_var.trim_start().strip_prefix('=') else {
            return Err(format!(
                "You have an error in your SQL syntax near '{part}'"
            ));
        };
        let item = rhs.trim().to_ascii_uppercase();
        if item.is_empty() {
            return Err(format!(
                "You have an error in your SQL syntax near '{part}'"
            ));
        }
        let valid = if is_condition {
            matches!(
                item.as_str(),
                "MYSQL_ERRNO"
                    | "MESSAGE_TEXT"
                    | "RETURNED_SQLSTATE"
                    | "CLASS_ORIGIN"
                    | "SUBCLASS_ORIGIN"
                    | "CONSTRAINT_CATALOG"
                    | "CONSTRAINT_SCHEMA"
                    | "CONSTRAINT_NAME"
                    | "CATALOG_NAME"
                    | "SCHEMA_NAME"
                    | "TABLE_NAME"
                    | "COLUMN_NAME"
                    | "CURSOR_NAME"
            )
        } else {
            matches!(item.as_str(), "NUMBER" | "ROW_COUNT")
        };
        if !valid {
            return Err(format!(
                "You have an error in your SQL syntax near '{item}'"
            ));
        }
        out.push((var_name, item));
    }
    if out.is_empty() {
        return Err("You have an error in your SQL syntax near 'DIAGNOSTICS'".to_string());
    }
    Ok(out)
}

/// Parse a top-level `GET [CURRENT | STACKED] DIAGNOSTICS ...` statement.
///
/// Returns `None` if `sql` does not begin with `GET [CURRENT|STACKED] DIAGNOSTICS`.
pub fn parse_get_diagnostics(sql: &str) -> Option<Result<GetDiagnosticsStmt, String>> {
    let trimmed = strip_leading_sql_comments(sql)
        .trim_end()
        .trim_end_matches(';')
        .trim();
    let rest = strip_kw(trimmed, "GET")?;
    let (stacked, rest) = if let Some(after) = strip_kw(rest, "CURRENT") {
        (false, after)
    } else if let Some(after) = strip_kw(rest, "STACKED") {
        (true, after)
    } else {
        (false, rest)
    };
    let rest = strip_kw(rest, "DIAGNOSTICS")?;
    if let Some(after_cond) = strip_kw(rest, "CONDITION") {
        let (number, assign_str) = if after_cond.starts_with('@') {
            let Some((name, tail)) = parse_user_var_prefix(after_cond) else {
                return Some(Err(format!(
                    "You have an error in your SQL syntax near '{after_cond}'"
                )));
            };
            if !tail.starts_with(char::is_whitespace) {
                return Some(Err(format!(
                    "You have an error in your SQL syntax near '{after_cond}'"
                )));
            }
            (DiagnosticsCondNumber::UserVar(name), tail.trim())
        } else {
            let mut split_idx = 0usize;
            for (i, ch) in after_cond.char_indices() {
                if ch.is_whitespace() {
                    split_idx = i;
                    break;
                }
            }
            if split_idx == 0 {
                return Some(Err(
                    "You have an error in your SQL syntax near 'CONDITION'".to_string()
                ));
            }
            let cond_tok = after_cond[..split_idx].trim();
            let assign = after_cond[split_idx..].trim();
            match cond_tok.parse::<i64>() {
                Ok(n) => (DiagnosticsCondNumber::Literal(n), assign),
                Err(_) => {
                    return Some(Err(format!(
                        "You have an error in your SQL syntax near '{cond_tok}'"
                    )));
                }
            }
        };
        let items = match parse_diag_assignments(assign_str, true) {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        Some(Ok(GetDiagnosticsStmt {
            stacked,
            kind: GetDiagnosticsKind::Condition { number, items },
        }))
    } else {
        let items = match parse_diag_assignments(rest, false) {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        Some(Ok(GetDiagnosticsStmt {
            stacked,
            kind: GetDiagnosticsKind::Statement(items),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_and_limit_slicing() {
        let mut da = DiagnosticsArea::new(3);
        da.push_note(1003, "note 1");
        da.push_warning(1265, "warn 1");
        da.push_error(1295, "HY000", "err 1");
        da.push_warning(1264, "warn 2 (over cap)");

        assert_eq!(da.warning_count(), 4);
        assert_eq!(da.error_count(), 1);
        assert_eq!(da.conditions().len(), 3);

        assert_eq!(da.slice_conditions(0, Some(2)).len(), 2);
        assert_eq!(da.slice_conditions(1, Some(1))[0].code, 1265);
        assert_eq!(da.slice_conditions(5, Some(2)).len(), 0);
        assert_eq!(da.slice_errors(0, None).len(), 1);
        assert_eq!(da.slice_errors(0, None)[0].code, 1295);
        assert_eq!(da.slice_errors(1, None).len(), 0);

        da.clear();
        assert_eq!(da.warning_count(), 0);
        assert_eq!(da.error_count(), 0);
        assert!(da.conditions().is_empty());
    }

    #[test]
    fn parse_limit_variants() {
        assert_eq!(parse_show_diagnostics_limit("").unwrap(), (0, None));
        assert_eq!(parse_show_diagnostics_limit(";").unwrap(), (0, None));
        assert_eq!(
            parse_show_diagnostics_limit("LIMIT 5").unwrap(),
            (0, Some(5))
        );
        assert_eq!(
            parse_show_diagnostics_limit("  limit 2, 10 ; ").unwrap(),
            (2, Some(10))
        );
        assert!(parse_show_diagnostics_limit("LIMIT").is_err());
        assert!(parse_show_diagnostics_limit("LIMIT -1").is_err());
        assert!(parse_show_diagnostics_limit("FOO 1").is_err());
    }

    #[test]
    fn parse_get_diagnostics_variants() {
        let stmt = parse_get_diagnostics(
            "GET DIAGNOSTICS CONDITION 1 @p1 = MYSQL_ERRNO, @p2 = MESSAGE_TEXT;",
        )
        .unwrap()
        .unwrap();
        assert!(!stmt.stacked);
        assert_eq!(
            stmt.kind,
            GetDiagnosticsKind::Condition {
                number: DiagnosticsCondNumber::Literal(1),
                items: vec![
                    ("p1".to_string(), "MYSQL_ERRNO".to_string()),
                    ("p2".to_string(), "MESSAGE_TEXT".to_string()),
                ],
            }
        );

        let stmt_cur = parse_get_diagnostics("GET CURRENT DIAGNOSTICS @n = NUMBER, @r = ROW_COUNT")
            .unwrap()
            .unwrap();
        assert!(!stmt_cur.stacked);
        assert_eq!(
            stmt_cur.kind,
            GetDiagnosticsKind::Statement(vec![
                ("n".to_string(), "NUMBER".to_string()),
                ("r".to_string(), "ROW_COUNT".to_string()),
            ])
        );

        let stmt_var =
            parse_get_diagnostics("GET STACKED DIAGNOSTICS CONDITION @idx @s = RETURNED_SQLSTATE")
                .unwrap()
                .unwrap();
        assert!(stmt_var.stacked);
        assert_eq!(
            stmt_var.kind,
            GetDiagnosticsKind::Condition {
                number: DiagnosticsCondNumber::UserVar("idx".to_string()),
                items: vec![("s".to_string(), "RETURNED_SQLSTATE".to_string())],
            }
        );

        // Leading SQL comments, quoted user variables with spaces/commas, and invalid items.
        let stmt_comment = parse_get_diagnostics(
            "/* hdr */ -- line\nGET DIAGNOSTICS CONDITION @`my idx` @`a,b` = MESSAGE_TEXT",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            stmt_comment.kind,
            GetDiagnosticsKind::Condition {
                number: DiagnosticsCondNumber::UserVar("my idx".to_string()),
                items: vec![("a,b".to_string(), "MESSAGE_TEXT".to_string())],
            }
        );
        assert!(
            parse_get_diagnostics("GET DIAGNOSTICS @a = NUMBER, @b = BOGUS")
                .unwrap()
                .is_err()
        );
        assert!(
            parse_get_diagnostics("GET DIAGNOSTICS CONDITION 1 @a = BOGUS")
                .unwrap()
                .is_err()
        );

        assert!(parse_get_diagnostics("SELECT 1").is_none());
    }
}
