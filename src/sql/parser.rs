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
/// Rewrite MySQL compound INTERVAL units (`DAY_SECOND`, `YEAR_MONTH`, etc.)
/// outside quotes into standard `DAY TO SECOND` / `YEAR TO MONTH` so
/// `sqlparser` 0.61 parses them into `Expr::Interval { leading_field, last_field }`.
fn normalize_mysql_compound_intervals(sql: &str) -> Cow<'_, str> {
    const COMPOUND_UNITS: [(&str, &str); 11] = [
        ("SECOND_MICROSECOND", "SECOND TO MICROSECOND"),
        ("MINUTE_MICROSECOND", "MINUTE TO MICROSECOND"),
        ("MINUTE_SECOND", "MINUTE TO SECOND"),
        ("HOUR_MICROSECOND", "HOUR TO MICROSECOND"),
        ("HOUR_SECOND", "HOUR TO SECOND"),
        ("HOUR_MINUTE", "HOUR TO MINUTE"),
        ("DAY_MICROSECOND", "DAY TO MICROSECOND"),
        ("DAY_SECOND", "DAY TO SECOND"),
        ("DAY_MINUTE", "DAY TO MINUTE"),
        ("DAY_HOUR", "DAY TO HOUR"),
        ("YEAR_MONTH", "YEAR TO MONTH"),
    ];
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut out: Option<String> = None;
    let mut last = 0;
    while i < len {
        let b = bytes[i];
        if b == b'\'' || b == b'"' || b == b'`' {
            let q = b;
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
            continue;
        }
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if let Some((_, replacement)) = COMPOUND_UNITS
                .iter()
                .find(|(u, _)| word.eq_ignore_ascii_case(u))
            {
                let buf = out.get_or_insert_with(|| String::with_capacity(sql.len() + 16));
                buf.push_str(&sql[last..start]);
                buf.push_str(replacement);
                last = i;
            }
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

fn is_numeric_column_type(name: &str) -> bool {
    [
        "TINYINT",
        "SMALLINT",
        "MEDIUMINT",
        "INT",
        "INTEGER",
        "BIGINT",
        "INT1",
        "INT2",
        "INT3",
        "INT4",
        "INT8",
        "DECIMAL",
        "DEC",
        "NUMERIC",
        "FIXED",
        "FLOAT",
        "DOUBLE",
        "REAL",
    ]
    .iter()
    .any(|ty| name.eq_ignore_ascii_case(ty))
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

/// Replace standalone MySQL `0b[01]+` binary literals (strictly lowercase `0b`,
/// matching MySQL's lexer) outside quotes and comments with `b'<bits>'`.
fn replace_0b_literals_outside_quotes(sql: &str) -> Cow<'_, str> {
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
        // Skip SQL line comments (`#...` and `-- ...`) and block comments (`/* ... */`)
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
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'0' && i + 2 < bytes.len() && bytes[i + 1] == b'b' {
            let prev_ok = i == 0
                || (bytes[i - 1] < 0x80
                    && !(bytes[i - 1].is_ascii_alphanumeric()
                        || bytes[i - 1] == b'_'
                        || bytes[i - 1] == b'$'
                        || bytes[i - 1] == b'.'));
            if prev_ok && matches!(bytes[i + 2], b'0' | b'1') {
                let mut j = i + 2;
                while j < bytes.len() && matches!(bytes[j], b'0' | b'1') {
                    j += 1;
                }
                let next_ok = j == bytes.len()
                    || (bytes[j] < 0x80
                        && !(bytes[j].is_ascii_alphanumeric()
                            || bytes[j] == b'_'
                            || bytes[j] == b'$'));
                if next_ok {
                    let buf = out.get_or_insert_with(|| String::with_capacity(sql.len() + 16));
                    buf.push_str(&sql[last..i]);
                    buf.push_str("b'");
                    buf.push_str(&sql[i + 2..j]);
                    buf.push('\'');
                    i = j;
                    last = j;
                    continue;
                }
            }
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

/// If `bytes[i..]` starts a SQL comment (`/* ... */`, `-- <ws>...`, `#...`),
/// return the index immediately after the comment.
fn skip_sql_comment(bytes: &[u8], i: usize) -> Option<usize> {
    let len = bytes.len();
    if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
        let mut p = i + 2;
        while p + 1 < len && !(bytes[p] == b'*' && bytes[p + 1] == b'/') {
            p += 1;
        }
        return Some((p + 2).min(len));
    }
    if bytes[i] == b'#'
        || (i + 1 < len
            && bytes[i] == b'-'
            && bytes[i + 1] == b'-'
            && (i + 2 == len || bytes[i + 2].is_ascii_whitespace()))
    {
        let mut p = i;
        while p < len && bytes[p] != b'\n' {
            p += 1;
        }
        return Some(p);
    }
    None
}

/// Scan top-level (depth 0, outside quotes and comments) keyword tokens
/// `(start, end, word)` inside `s`.
fn scan_top_level_words(s: &str) -> Vec<(usize, usize, &str)> {
    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut out = Vec::new();
    while i < len {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' {
                i = (i + 2).min(len);
                continue;
            }
            if b == q {
                if i + 1 < len && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        if let Some(next) = skip_sql_comment(bytes, i) {
            i = next;
            continue;
        }
        if b == b'\'' || b == b'"' || b == b'`' {
            quote = Some(b);
            i += 1;
            continue;
        }
        if b == b'(' {
            depth += 1;
            i += 1;
            continue;
        }
        if b == b')' {
            depth = depth.saturating_sub(1);
            i += 1;
            continue;
        }
        if depth == 0 && (b.is_ascii_alphabetic() || b == b'_') {
            let ws = i;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            out.push((ws, i, &s[ws..i]));
            continue;
        }
        i += 1;
    }
    out
}

/// Find the byte offset of the first top-level comma (depth 0, outside quotes).
fn find_first_top_level_comma(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    while i < len {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' {
                i = (i + 2).min(len);
                continue;
            }
            if b == q {
                if i + 1 < len && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        if let Some(next) = skip_sql_comment(bytes, i) {
            i = next;
            continue;
        }
        if b == b'\'' || b == b'"' || b == b'`' {
            quote = Some(b);
            i += 1;
            continue;
        }
        if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth = depth.saturating_sub(1);
        } else if b == b',' && depth == 0 {
            return Some(i);
        }
        i += 1;
    }
    None
}

struct ParsedJsonOnClauses<'a> {
    empty_mode: &'static str,
    empty_def: &'a str,
    error_mode: &'static str,
    error_def: &'a str,
}

/// Parse optional `[NULL | ERROR | DEFAULT <expr>] ON EMPTY` and
/// `[NULL | ERROR | DEFAULT <expr>] ON ERROR` clauses from `tail`.
///
/// Returns `None` if a malformed clause (e.g. `DEFAULT NULL ON EMPTY`) is seen
/// so the caller leaves the raw SQL intact for `sqlparser` to emit syntax error 1064.
fn parse_json_on_clauses<'a>(tail: &'a str) -> Option<ParsedJsonOnClauses<'a>> {
    let mut empty_mode = "NULL";
    let mut empty_def = "NULL";
    let mut error_mode = "NULL";
    let mut error_def = "NULL";
    let mut cur = tail.trim();
    while !cur.is_empty() {
        let words = scan_top_level_words(cur);
        if words.len() < 3 {
            return None;
        }
        let first = words[0].2;
        if first.eq_ignore_ascii_case("NULL") || first.eq_ignore_ascii_case("ERROR") {
            if !words[1].2.eq_ignore_ascii_case("ON") {
                return None;
            }
            let mode = if first.eq_ignore_ascii_case("ERROR") {
                "ERROR"
            } else {
                "NULL"
            };
            let target = words[2].2;
            if target.eq_ignore_ascii_case("EMPTY") {
                empty_mode = mode;
                empty_def = "NULL";
            } else if target.eq_ignore_ascii_case("ERROR") {
                error_mode = mode;
                error_def = "NULL";
            } else {
                return None;
            }
            cur = cur[words[2].1..].trim();
        } else if first.eq_ignore_ascii_case("DEFAULT") {
            // Find the next top-level `ON EMPTY` or `ON ERROR`
            let mut found = None;
            for idx in 1..words.len().saturating_sub(1) {
                if words[idx].2.eq_ignore_ascii_case("ON")
                    && (words[idx + 1].2.eq_ignore_ascii_case("EMPTY")
                        || words[idx + 1].2.eq_ignore_ascii_case("ERROR"))
                {
                    found = Some((words[idx].0, words[idx + 1].1, words[idx + 1].2));
                    break;
                }
            }
            let (on_start, clause_end, target) = found?;
            let expr_str = cur[words[0].1..on_start].trim();
            // MySQL 8.0 grammar forbids `DEFAULT NULL ON EMPTY/ERROR`.
            if expr_str.is_empty() || expr_str.eq_ignore_ascii_case("NULL") {
                return None;
            }
            if target.eq_ignore_ascii_case("EMPTY") {
                empty_mode = "DEFAULT";
                empty_def = expr_str;
            } else {
                error_mode = "DEFAULT";
                error_def = expr_str;
            }
            cur = cur[clause_end..].trim();
        } else {
            return None;
        }
    }
    Some(ParsedJsonOnClauses {
        empty_mode,
        empty_def,
        error_mode,
        error_def,
    })
}

/// Rewrite MySQL `JSON_VALUE(doc, path [RETURNING <type> [CHARSET cs]]
/// [NULL|ERROR|DEFAULT expr ON EMPTY] [NULL|ERROR|DEFAULT expr ON ERROR])`
/// into `_ROODB_JSON_VALUE(...)` so `sqlparser` 0.61 parses it cleanly while
/// preserving full MySQL 8.0 `RETURNING` / `ON EMPTY` / `ON ERROR` semantics.
fn rewrite_json_value_returning(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    let mut out: Option<String> = None;
    let mut last = 0usize;

    while i < len {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' {
                i = (i + 2).min(len);
                continue;
            }
            if b == q {
                if i + 1 < len && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        if let Some(next) = skip_sql_comment(bytes, i) {
            i = next;
            continue;
        }
        if b == b'\'' || b == b'"' || b == b'`' {
            quote = Some(b);
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if !word.eq_ignore_ascii_case("JSON_VALUE") {
                continue;
            }
            let mut p = i;
            while p < len && bytes[p].is_ascii_whitespace() {
                p += 1;
            }
            if p >= len || bytes[p] != b'(' {
                continue;
            }
            // Scan to matching ')'.
            let open_paren = p;
            p += 1;
            let mut depth = 1usize;
            let mut iq: Option<u8> = None;
            while p < len && depth > 0 {
                let c = bytes[p];
                if let Some(q) = iq {
                    if c == b'\\' && q != b'`' {
                        p = (p + 2).min(len);
                        continue;
                    }
                    if c == q {
                        if p + 1 < len && bytes[p + 1] == q {
                            p += 2;
                            continue;
                        }
                        iq = None;
                    }
                    p += 1;
                    continue;
                }
                if let Some(next) = skip_sql_comment(bytes, p) {
                    p = next;
                    continue;
                }
                if c == b'\'' || c == b'"' || c == b'`' {
                    iq = Some(c);
                    p += 1;
                    continue;
                }
                if c == b'(' {
                    depth += 1;
                } else if c == b')' {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                p += 1;
            }
            if depth != 0 {
                continue;
            }
            let close_paren = p;
            let inner = &sql[open_paren + 1..close_paren];
            let Some(comma_idx) = find_first_top_level_comma(inner) else {
                continue;
            };
            let doc_part = inner[..comma_idx].trim();
            let after_comma = &inner[comma_idx + 1..];
            let words = scan_top_level_words(after_comma);

            // Locate the earliest clause keyword (`RETURNING`, `NULL ON`, `ERROR ON`, `DEFAULT ... ON`).
            let mut clause_start: Option<usize> = None;
            let mut returning_word: Option<(usize, usize)> = None;
            for idx in 0..words.len() {
                let w = words[idx].2;
                if w.eq_ignore_ascii_case("RETURNING") {
                    clause_start = Some(words[idx].0);
                    returning_word = Some((words[idx].0, words[idx].1));
                    break;
                }
                if (w.eq_ignore_ascii_case("NULL") || w.eq_ignore_ascii_case("ERROR"))
                    && words
                        .get(idx + 1)
                        .is_some_and(|n| n.2.eq_ignore_ascii_case("ON"))
                {
                    clause_start = Some(words[idx].0);
                    break;
                }
                if w.eq_ignore_ascii_case("DEFAULT") {
                    clause_start = Some(words[idx].0);
                    break;
                }
            }
            let Some(c_start) = clause_start else {
                continue;
            };
            let path_part = after_comma[..c_start].trim();
            if path_part.is_empty() {
                continue;
            }
            let mut type_str = String::new();
            let mut charset_opt: Option<String> = None;
            let on_tail: &str;
            if let Some((_, ret_end)) = returning_word {
                let after_ret = &after_comma[ret_end..];
                let ret_words = scan_top_level_words(after_ret);
                let mut on_start = after_ret.len();
                for idx in 0..ret_words.len() {
                    let w = ret_words[idx].2;
                    if ((w.eq_ignore_ascii_case("NULL") || w.eq_ignore_ascii_case("ERROR"))
                        && ret_words
                            .get(idx + 1)
                            .is_some_and(|n| n.2.eq_ignore_ascii_case("ON")))
                        || w.eq_ignore_ascii_case("DEFAULT")
                    {
                        on_start = ret_words[idx].0;
                        break;
                    }
                }
                let raw_type = after_ret[..on_start]
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                let mut t_slice = raw_type.as_str();
                let upper_t = t_slice.to_ascii_uppercase();
                if let Some(idx) = upper_t.find(" CHARACTER SET ") {
                    charset_opt = Some(
                        t_slice[idx + " CHARACTER SET ".len()..]
                            .trim()
                            .trim_matches('\'')
                            .to_string(),
                    );
                    t_slice = t_slice[..idx].trim();
                } else if let Some(idx) = upper_t.find(" CHARSET ") {
                    charset_opt = Some(
                        t_slice[idx + " CHARSET ".len()..]
                            .trim()
                            .trim_matches('\'')
                            .to_string(),
                    );
                    t_slice = t_slice[..idx].trim();
                }
                if t_slice.is_empty() {
                    continue;
                }
                type_str = t_slice.to_string();
                on_tail = after_ret[on_start..].trim();
            } else {
                on_tail = after_comma[c_start..].trim();
            }

            let Some(ParsedJsonOnClauses {
                empty_mode,
                empty_def,
                error_mode,
                error_def,
            }) = parse_json_on_clauses(on_tail)
            else {
                continue;
            };

            let doc_rewritten = rewrite_json_value_returning(doc_part);
            let path_rewritten = rewrite_json_value_returning(path_part);
            let empty_def_rewritten = rewrite_json_value_returning(empty_def);
            let error_def_rewritten = rewrite_json_value_returning(error_def);

            let escaped_type = type_str.replace('\'', "''");
            let buf = out.get_or_insert_with(|| String::with_capacity(sql.len() + 64));
            buf.push_str(&sql[last..start]);
            if charset_opt.is_some() {
                buf.push_str("CONVERT(");
            }
            buf.push_str("_ROODB_JSON_VALUE(");
            buf.push_str(&doc_rewritten);
            buf.push_str(", ");
            buf.push_str(&path_rewritten);
            buf.push_str(", '");
            buf.push_str(&escaped_type);
            buf.push_str("', '");
            buf.push_str(empty_mode);
            buf.push_str("', ");
            buf.push_str(&empty_def_rewritten);
            buf.push_str(", '");
            buf.push_str(error_mode);
            buf.push_str("', ");
            buf.push_str(&error_def_rewritten);
            buf.push(')');
            if let Some(cs) = charset_opt {
                buf.push_str(" USING ");
                buf.push_str(&cs);
                buf.push(')');
            }
            last = close_paren + 1;
            i = close_paren + 1;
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

/// Apply regex replacements only where each match begins outside single/double/backtick quotes.
fn replace_regex_outside_quotes<'a>(
    sql: &'a str,
    re: &regex::Regex,
    replacement: &str,
) -> Cow<'a, str> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut scan = 0usize;
    let mut quote: Option<u8> = None;
    let mut out: Option<String> = None;
    let mut last = 0usize;

    for caps in re.captures_iter(sql) {
        let Some(m) = caps.get(0) else {
            continue;
        };
        let m_start = m.start();
        while scan < m_start {
            let b = bytes[scan];
            if let Some(q) = quote {
                if b == b'\\' && q != b'`' {
                    scan = (scan + 2).min(len);
                    continue;
                }
                if b == q {
                    if scan + 1 < len && bytes[scan + 1] == q {
                        scan += 2;
                        continue;
                    }
                    quote = None;
                }
            } else if b == b'\'' || b == b'"' || b == b'`' {
                quote = Some(b);
            }
            scan += 1;
        }
        if quote.is_some() {
            continue;
        }
        let buf = out.get_or_insert_with(|| String::with_capacity(sql.len()));
        buf.push_str(&sql[last..m_start]);
        caps.expand(replacement, buf);
        last = m.end();
    }

    match out {
        Some(mut buf) => {
            buf.push_str(&sql[last..]);
            Cow::Owned(buf)
        }
        None => Cow::Borrowed(sql),
    }
}

/// Unwrap redundant parentheses around a single table factor immediately after `JOIN`
/// (e.g. `LEFT JOIN (t3) ON ...` or `LEFT JOIN (t3 AS a) ON ...`), which MySQL allows
/// but `sqlparser` 0.61 rejects because no nested `JOIN` keyword appears inside.
fn unwrap_single_paren_join_tables(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    let mut out: Option<String> = None;
    let mut last = 0usize;

    while i < len {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' {
                i = (i + 2).min(len);
                continue;
            }
            if b == q {
                if i + 1 < len && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\'' || b == b'"' || b == b'`' {
            quote = Some(b);
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if !word.eq_ignore_ascii_case("JOIN") && !word.eq_ignore_ascii_case("STRAIGHT_JOIN") {
                continue;
            }
            // Do not unwrap index hint lists like `USE INDEX FOR JOIN (idx_b)`.
            if word.eq_ignore_ascii_case("JOIN") {
                let before = sql[..start].trim_end();
                let prev_word = before
                    .rsplit(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                    .next()
                    .unwrap_or("");
                if prev_word.eq_ignore_ascii_case("FOR") {
                    continue;
                }
            }
            let mut p = i;
            while p < len && bytes[p].is_ascii_whitespace() {
                p += 1;
            }
            if p >= len || bytes[p] != b'(' {
                continue;
            }
            let open_p = p;
            p += 1;
            let mut depth = 1usize;
            let mut iq: Option<u8> = None;
            let mut has_nested_or_comma = false;
            while p < len && depth > 0 {
                let c = bytes[p];
                if let Some(q) = iq {
                    if c == b'\\' && q != b'`' {
                        p = (p + 2).min(len);
                        continue;
                    }
                    if c == q {
                        if p + 1 < len && bytes[p + 1] == q {
                            p += 2;
                            continue;
                        }
                        iq = None;
                    }
                    p += 1;
                    continue;
                }
                if c == b'\'' || c == b'"' || c == b'`' {
                    iq = Some(c);
                    p += 1;
                    continue;
                }
                if c == b'(' {
                    has_nested_or_comma = true;
                    depth += 1;
                    p += 1;
                    continue;
                }
                if c == b')' {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                    p += 1;
                    continue;
                }
                if c == b',' {
                    has_nested_or_comma = true;
                }
                p += 1;
            }
            if depth != 0 || has_nested_or_comma {
                continue;
            }
            let close_p = p;
            let inner = sql[open_p + 1..close_p].trim();
            if inner.is_empty() {
                continue;
            }
            // Only unwrap a simple table ref (`[db.]tbl [[AS] alias]`): 1..=3 tokens,
            // none of which are SQL query/join keywords.
            let words: Vec<&str> = inner.split_whitespace().collect();
            if words.is_empty() || words.len() > 3 {
                continue;
            }
            let is_simple = !words.iter().any(|w| {
                w.eq_ignore_ascii_case("SELECT")
                    || w.eq_ignore_ascii_case("WITH")
                    || w.eq_ignore_ascii_case("VALUES")
                    || w.eq_ignore_ascii_case("TABLE")
                    || w.eq_ignore_ascii_case("JOIN")
                    || w.eq_ignore_ascii_case("UNION")
                    || w.eq_ignore_ascii_case("ON")
                    || w.eq_ignore_ascii_case("USING")
            });
            if !is_simple {
                continue;
            }
            let buf = out.get_or_insert_with(|| String::with_capacity(sql.len()));
            buf.push_str(&sql[last..open_p]);
            buf.push_str(inner);
            last = close_p + 1;
            i = close_p + 1;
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

/// Rewrite MySQL parenthesized comma-joins `(t2 a, t2 b)` in `FROM` / `JOIN`
/// table-factor positions into `(t2 a CROSS JOIN t2 b)` so `sqlparser` 0.61's
/// `NestedJoin` parser accepts them.
///
/// Only rewrites `,` at depth 0 inside a paren group immediately preceded by
/// `FROM` or `JOIN` (or recursively inside such a group after `,` / `JOIN`),
/// and never touches subqueries `(SELECT ...)`, `(WITH ...)`, `(VALUES ...)`,
/// function calls, `ON (...)`, `USING (...)`, or index hint lists.
fn rewrite_paren_comma_joins_outside_quotes(sql: &str) -> Cow<'_, str> {
    if !sql.contains('(') || !sql.contains(',') {
        return Cow::Borrowed(sql);
    }
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    // True ONLY immediately after `FROM`, `JOIN`, `STRAIGHT_JOIN`, or immediately
    // after `(` / `,` while directly inside a table-factor paren group.
    let mut allow_table_paren = false;
    let mut in_from_clause = false;
    // Stack of paren frames: `true` = table-factor paren group (`FROM (...)` / `JOIN (...)`)
    let mut paren_stack: Vec<bool> = Vec::new();
    let mut comma_positions: Vec<usize> = Vec::new();

    // Peek the first non-whitespace/non-comment/non-`(` ASCII word starting at `pos`
    // so both `(SELECT ...)` and `((SELECT ...))` are detected as subqueries.
    let peek_word = |mut p: usize| -> Option<&str> {
        while p < len {
            while p < len && (bytes[p].is_ascii_whitespace() || bytes[p] == b'(') {
                p += 1;
            }
            if p + 1 < len && bytes[p] == b'/' && bytes[p + 1] == b'*' {
                p += 2;
                while p + 1 < len && !(bytes[p] == b'*' && bytes[p + 1] == b'/') {
                    p += 1;
                }
                p = (p + 2).min(len);
                continue;
            }
            break;
        }
        let start = p;
        while p < len && (bytes[p].is_ascii_alphanumeric() || bytes[p] == b'_') {
            p += 1;
        }
        if p > start {
            std::str::from_utf8(&bytes[start..p]).ok()
        } else {
            None
        }
    };

    while i < len {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < len {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < len && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'\'' || b == b'"' || b == b'`' {
            quote = Some(b);
            allow_table_paren = false;
            i += 1;
            continue;
        }
        // Skip -- and # line comments
        if (b == b'-' && i + 1 < len && bytes[i + 1] == b'-') || b == b'#' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Skip /* ... */ block comments
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if paren_stack.is_empty() {
                if word.eq_ignore_ascii_case("FROM") {
                    in_from_clause = true;
                } else if word.eq_ignore_ascii_case("WHERE")
                    || word.eq_ignore_ascii_case("GROUP")
                    || word.eq_ignore_ascii_case("HAVING")
                    || word.eq_ignore_ascii_case("ORDER")
                    || word.eq_ignore_ascii_case("LIMIT")
                    || word.eq_ignore_ascii_case("WINDOW")
                    || word.eq_ignore_ascii_case("UNION")
                    || word.eq_ignore_ascii_case("INTERSECT")
                    || word.eq_ignore_ascii_case("EXCEPT")
                    || word.eq_ignore_ascii_case("INTO")
                    || word.eq_ignore_ascii_case("FOR")
                    || word.eq_ignore_ascii_case("LOCK")
                    || word.eq_ignore_ascii_case("SET")
                    || word.eq_ignore_ascii_case("SELECT")
                {
                    in_from_clause = false;
                }
            }
            allow_table_paren = word.eq_ignore_ascii_case("JOIN")
                || word.eq_ignore_ascii_case("STRAIGHT_JOIN")
                || word.eq_ignore_ascii_case("FROM");
            continue;
        }
        if b == b';' {
            in_from_clause = false;
            allow_table_paren = false;
            i += 1;
            continue;
        }
        if b == b'(' {
            let next_w = peek_word(i + 1);
            let is_subquery = next_w.is_some_and(|w| {
                w.eq_ignore_ascii_case("SELECT")
                    || w.eq_ignore_ascii_case("WITH")
                    || w.eq_ignore_ascii_case("VALUES")
            });
            let is_table_group = allow_table_paren && !is_subquery;
            paren_stack.push(is_table_group);
            // Nested parens directly inside a table-factor group (e.g. `FROM ((t1, t2), t3)`)
            // also open a table-factor group.
            allow_table_paren = is_table_group;
            i += 1;
            continue;
        }
        if b == b')' {
            paren_stack.pop();
            allow_table_paren = false;
            i += 1;
            continue;
        }
        if b == b',' {
            let in_table_group = paren_stack.last().copied().unwrap_or(false);
            if in_table_group {
                comma_positions.push(i);
            }
            allow_table_paren = in_table_group || (paren_stack.is_empty() && in_from_clause);
            i += 1;
            continue;
        }
        if !b.is_ascii_whitespace() {
            allow_table_paren = false;
        }
        i += 1;
    }

    if comma_positions.is_empty() {
        return Cow::Borrowed(sql);
    }
    let mut out = String::with_capacity(sql.len() + comma_positions.len() * 12);
    let mut prev = 0usize;
    for pos in comma_positions {
        out.push_str(&sql[prev..pos]);
        out.push_str(" CROSS JOIN ");
        prev = pos + 1;
    }
    out.push_str(&sql[prev..]);
    Cow::Owned(out)
}

/// Unwrap ODBC outer join escape syntax `{ oj <join_expr> }` -> `(<join_expr>)`
/// outside quotes and comments, supporting nested `{ oj ... }` escapes.
fn unwrap_odbc_oj_outside_quotes(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let mut out: Option<String> = None;
    let mut last = 0usize;
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    let mut brace_stack: Vec<bool> = Vec::new(); // true = opened by `{ oj`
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
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'{' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j + 2 <= bytes.len()
                && bytes[j..j + 2].eq_ignore_ascii_case(b"OJ")
                && (j + 2 == bytes.len()
                    || bytes[j + 2].is_ascii_whitespace()
                    || bytes[j + 2] == b'(')
            {
                let buf = out.get_or_insert_with(|| String::with_capacity(sql.len()));
                buf.push_str(&sql[last..i]);
                buf.push('(');
                brace_stack.push(true);
                i = j + 2;
                last = i;
                continue;
            }
            brace_stack.push(false);
        } else if b == b'}' {
            if let Some(is_oj) = brace_stack.pop() {
                if is_oj {
                    let buf = out.get_or_insert_with(|| String::with_capacity(sql.len()));
                    buf.push_str(&sql[last..i]);
                    buf.push(')');
                    i += 1;
                    last = i;
                    continue;
                }
            }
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
/// Sentinel first table name used to carry `ANALYZE [NO_WRITE_TO_BINLOG|LOCAL] TABLE t1 [, t2 ...]`
/// through `sqlparser` 0.61's `Statement::Drop { object_type: Table, names, .. }`.
pub const ANALYZE_TABLE_SENTINEL: &str = "__roodb_analyze_table__";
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
pub const ALTER_TBL_COMMENT_SENTINEL: &str = "__roodb_tbl_comment__";
/// Sentinel column name used to carry `ALTER TABLE t ORDER BY c1 [ASC|DESC], ...`
/// through `AlterColumn`.
pub const ALTER_TBL_ORDER_BY_SENTINEL: &str = "__roodb_tbl_order_by__";
/// Sentinel column name used to carry accepted no-op table options in `ALTER TABLE`
/// (e.g. `ALTER TABLE t COMMENT 'text'`, `ALTER TABLE t ORDER BY a, b`).
pub const ALTER_TBL_NOOP_SENTINEL: &str = "__roodb_tbl_noop__";
/// Sentinel collation name emitted for MySQL's column-level `BINARY` attribute
/// (e.g. `VARCHAR(10) BINARY`), resolved to the column charset's binary collation.
pub const BINARY_COLLATE_SENTINEL: &str = "__roodb_binary__";

/// Unescape a raw MySQL quoted string body (from `Tokenizer::with_unescape(false)`)
/// using MySQL 8.0's exact escape table: only `\0`, `\'`, `\"`, `\b`, `\n`, `\r`,
/// `\t`, `\Z`, `\\`, `\%`, `\_` are special; any other `\X` (such as `\a`, `\f`,
/// `\v`) drops the backslash and yields `X`.
fn mysql_unescape_string(raw: &str, quote: char) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        if c == quote && chars.peek() == Some(&quote) {
            chars.next();
            out.push(quote);
        } else if c == '\\' {
            match chars.next() {
                Some('0') => out.push('\0'),
                Some('\'') => out.push('\''),
                Some('"') => out.push('"'),
                Some('b') => out.push('\x08'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('Z') => out.push('\x1a'),
                Some('\\') => out.push('\\'),
                Some('%') => {
                    out.push('\\');
                    out.push('%');
                }
                Some('_') => {
                    out.push('\\');
                    out.push('_');
                }
                Some(other) => out.push(other),
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn mysql_unescape_string_tokens(tokens: &mut [TokenWithSpan]) {
    for tok in tokens.iter_mut() {
        match &mut tok.token {
            Token::SingleQuotedString(s) => *s = mysql_unescape_string(s, '\''),
            Token::DoubleQuotedString(s) => *s = mysql_unescape_string(s, '"'),
            Token::Word(w) if w.quote_style == Some('`') && w.value.contains("``") => {
                w.value = w.value.replace("``", "`");
            }
            _ => {}
        }
    }
}

/// `sql`'s statements, read by sqlparser's MySQL dialect with a user
/// variable named by a quoted name read as MySQL reads it (see
/// [`join_quoted_user_variables`]).
pub fn parse_statements(sql: &str) -> Result<Vec<Statement>, ParserError> {
    let dialect = MySqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .with_unescape(false)
        .tokenize_with_location()?;
    mysql_unescape_string_tokens(&mut tokens);
    join_quoted_user_variables(&mut tokens);
    parenthesize_json_arrow_ops(&mut tokens);
    SqlParser::new(&dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()
}

/// Format a `sqlparser` error in MySQL 8.0's standard 1064 syntax-error shape:
/// `You have an error in your SQL syntax; check the manual that corresponds to
/// your MySQL server version for the right syntax to use near '<excerpt>' at line <N>`.
pub(crate) fn format_mysql_syntax_error(sql: &str, err: &ParserError) -> String {
    let msg = err.to_string();
    if let Some(loc) = msg.rsplit_once(" at Line: ") {
        let rest = loc.1;
        if let Some((line_s, col_s)) = rest.split_once(", Column: ") {
            if let (Ok(line), Ok(col)) = (
                line_s.trim().parse::<usize>(),
                col_s.trim().parse::<usize>(),
            ) {
                let near = sql_excerpt_at(sql, line, col);
                return format!(
                    "You have an error in your SQL syntax; check the manual that corresponds to \
                     your MySQL server version for the right syntax to use near '{near}' at line {line}"
                );
            }
        }
    }
    let line = sql.lines().count().max(1);
    format!(
        "You have an error in your SQL syntax; check the manual that corresponds to \
         your MySQL server version for the right syntax to use near '' at line {line}"
    )
}

fn sql_excerpt_at(sql: &str, line: usize, col: usize) -> &str {
    let target_line = line.max(1);
    let mut cur_line = 1usize;
    let mut line_start = 0usize;
    for (idx, b) in sql.bytes().enumerate() {
        if cur_line == target_line {
            break;
        }
        if b == b'\n' {
            cur_line += 1;
            line_start = idx + 1;
        }
    }
    if cur_line != target_line {
        return "";
    }
    let line_slice = &sql[line_start..];
    let byte_off = line_slice
        .char_indices()
        .nth(col.saturating_sub(1))
        .map(|(i, _)| i)
        .unwrap_or(line_slice.len());
    // MySQL's yacc grammar rejects `GENERATED ... AS (SELECT ...)` right at `SELECT`,
    // whereas sqlparser consumes `SELECT` before failing on the following token.
    let prefix = line_slice[..byte_off].trim_end();
    let adjusted_off = if prefix.len() >= 6
        && prefix.as_bytes()[prefix.len() - 6..].eq_ignore_ascii_case(b"SELECT")
        && prefix[..prefix.len() - 6].trim_end().ends_with('(')
    {
        let before_sel = prefix[..prefix.len() - 6].trim_end();
        let before_paren = before_sel[..before_sel.len() - 1].trim_end();
        if before_paren.len() >= 2
            && before_paren.as_bytes()[before_paren.len() - 2..].eq_ignore_ascii_case(b"AS")
        {
            prefix.len() - 6
        } else {
            byte_off
        }
    } else {
        byte_off
    };
    let rest = &line_slice[adjusted_off..];
    if rest.len() <= 80 {
        rest
    } else {
        let mut end = 80;
        while end > 0 && !rest.is_char_boundary(end) {
            end -= 1;
        }
        &rest[..end]
    }
}

/// Rewrite table-level `) charset <name>` (only when `)` closes back to paren
/// depth 0) into `) DEFAULT CHARSET=<name>`, leaving column-level
/// `VARCHAR(20) charset latin1` untouched for `RE_COL_CHARSET`.
fn rewrite_table_charset_outside_parens(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut depth = 0i32;
    let mut out: Option<String> = None;
    let mut last = 0usize;
    while i < len {
        let b = bytes[i];
        if b == b'\'' || b == b'"' || b == b'`' {
            let q = b;
            i += 1;
            while i < len {
                if bytes[i] == b'\\' && q != b'`' && i + 1 < len {
                    i += 2;
                    continue;
                }
                if bytes[i] == q {
                    i += 1;
                    if i < len && bytes[i] == q {
                        i += 1;
                        continue;
                    }
                    break;
                }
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
            if depth == 0 {
                let mut p = i + 1;
                while p < len && bytes[p].is_ascii_whitespace() {
                    p += 1;
                }
                if p > i + 1
                    && p + 7 <= len
                    && bytes[p..p + 7].eq_ignore_ascii_case(b"CHARSET")
                    && (p + 7 == len || !bytes[p + 7].is_ascii_alphanumeric())
                {
                    let mut q = p + 7;
                    while q < len && bytes[q].is_ascii_whitespace() {
                        q += 1;
                    }
                    let name_start = q;
                    while q < len && (bytes[q].is_ascii_alphanumeric() || bytes[q] == b'_') {
                        q += 1;
                    }
                    if q > name_start {
                        let buf = out.get_or_insert_with(|| String::with_capacity(len + 16));
                        buf.push_str(&sql[last..i]);
                        buf.push_str(") DEFAULT CHARSET=");
                        buf.push_str(&sql[name_start..q]);
                        last = q;
                        i = q;
                        continue;
                    }
                }
            }
            i += 1;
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

/// Convert double-quoted member literals inside `ENUM("a","b")` and `SET("a","b")`
/// to single-quoted strings so `sqlparser` 0.61 parses them cleanly.
fn rewrite_enum_set_double_quotes(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut out: Option<String> = None;
    let mut last = 0usize;
    while i < len {
        let b = bytes[i];
        if b == b'\'' || b == b'"' || b == b'`' {
            let q = b;
            i += 1;
            while i < len {
                if bytes[i] == b'\\' && q != b'`' && i + 1 < len {
                    i += 2;
                    continue;
                }
                if bytes[i] == q {
                    i += 1;
                    if i < len && bytes[i] == q {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if !word.eq_ignore_ascii_case("ENUM") && !word.eq_ignore_ascii_case("SET") {
                continue;
            }
            let mut p = i;
            while p < len && bytes[p].is_ascii_whitespace() {
                p += 1;
            }
            if p >= len || bytes[p] != b'(' {
                continue;
            }
            // Scan inside `ENUM(...)` / `SET(...)` converting `"..."` -> `'...'`.
            let open = p;
            p += 1;
            let mut has_dq = false;
            let mut inner = String::new();
            let mut ok = true;
            while p < len && bytes[p] != b')' {
                if bytes[p] == b'"' {
                    has_dq = true;
                    p += 1;
                    inner.push('\'');
                    while p < len {
                        if bytes[p] == b'\\' && p + 1 < len {
                            let next_ch = sql[p + 1..].chars().next().unwrap();
                            if next_ch == '"' {
                                inner.push('"');
                            } else {
                                inner.push('\\');
                                inner.push(next_ch);
                            }
                            p += 1 + next_ch.len_utf8();
                            continue;
                        }
                        if bytes[p] == b'"' {
                            p += 1;
                            if p < len && bytes[p] == b'"' {
                                inner.push('"');
                                p += 1;
                                continue;
                            }
                            break;
                        }
                        if bytes[p] == b'\'' {
                            inner.push_str("''");
                            p += 1;
                            continue;
                        }
                        let ch = sql[p..].chars().next().unwrap();
                        inner.push(ch);
                        p += ch.len_utf8();
                    }
                    inner.push('\'');
                } else if bytes[p] == b'\'' {
                    let s = p;
                    p += 1;
                    while p < len {
                        if bytes[p] == b'\\' && p + 1 < len {
                            let next_ch = sql[p + 1..].chars().next().unwrap();
                            p += 1 + next_ch.len_utf8();
                            continue;
                        }
                        if bytes[p] == b'\'' {
                            p += 1;
                            if p < len && bytes[p] == b'\'' {
                                p += 1;
                                continue;
                            }
                            break;
                        }
                        p += 1;
                    }
                    inner.push_str(&sql[s..p]);
                } else if bytes[p] == b'(' {
                    ok = false;
                    break;
                } else {
                    let ch = sql[p..].chars().next().unwrap();
                    inner.push(ch);
                    p += ch.len_utf8();
                }
            }
            if ok && has_dq && p < len && bytes[p] == b')' {
                let buf = out.get_or_insert_with(|| String::with_capacity(len));
                buf.push_str(&sql[last..=open]);
                buf.push_str(&inner);
                buf.push(')');
                last = p + 1;
                i = p + 1;
                continue;
            }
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

/// Wrap MySQL JSON path shorthand `col -> 'path'` and `col ->> 'path'` in
/// parentheses at the token level. In `sqlparser` 0.61's default precedence
/// table, `Token::Arrow` and `Token::LongArrow` have `PgOther` precedence
/// (below `=`, `IS`, `LIKE`, `BETWEEN`, `+`, `*`), causing `j->'$.a' = 1` to
/// parse as `j -> ('$.a' = 1)`. Wrapping `[col (. col)* ->|->> rhs]` restores
/// MySQL's high-precedence binding without replacing `MySqlDialect`.
fn parenthesize_json_arrow_ops(tokens: &mut Vec<TokenWithSpan>) {
    let mut i = 0usize;
    while i < tokens.len() {
        if matches!(tokens[i].token, Token::Arrow | Token::LongArrow) {
            // Walk backward over whitespace to find the LHS column reference
            // (`ident`, `t.col`, `db.t.col`).
            let mut l = i;
            while l > 0 && matches!(tokens[l - 1].token, Token::Whitespace(_)) {
                l -= 1;
            }
            if l == 0 || !matches!(tokens[l - 1].token, Token::Word(_)) {
                i += 1;
                continue;
            }
            let mut lhs_start = l - 1;
            loop {
                let mut prev = lhs_start;
                while prev > 0 && matches!(tokens[prev - 1].token, Token::Whitespace(_)) {
                    prev -= 1;
                }
                if prev == 0 || tokens[prev - 1].token != Token::Period {
                    break;
                }
                let mut before_dot = prev - 1;
                while before_dot > 0 && matches!(tokens[before_dot - 1].token, Token::Whitespace(_))
                {
                    before_dot -= 1;
                }
                if before_dot == 0 || !matches!(tokens[before_dot - 1].token, Token::Word(_)) {
                    break;
                }
                lhs_start = before_dot - 1;
            }

            // Walk forward over whitespace to find the RHS path literal/placeholder.
            let mut r = i + 1;
            while r < tokens.len() && matches!(tokens[r].token, Token::Whitespace(_)) {
                r += 1;
            }
            if r >= tokens.len()
                || !matches!(
                    tokens[r].token,
                    Token::SingleQuotedString(_)
                        | Token::DoubleQuotedString(_)
                        | Token::Placeholder(_)
                )
            {
                i += 1;
                continue;
            }

            let lparen_span = tokens[lhs_start].span;
            let rparen_span = tokens[r].span;
            tokens.insert(r + 1, TokenWithSpan::new(Token::RParen, rparen_span));
            tokens.insert(lhs_start, TokenWithSpan::new(Token::LParen, lparen_span));
            i = r + 3;
            continue;
        }
        i += 1;
    }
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

/// Strip a trailing `[,] {WITH | WITHOUT} VALIDATION` clause from an
/// `ALTER [IGNORE] TABLE` statement using token-level scanning (multiline-,
/// comment-, and quote-safe).
///
/// MySQL 8.0 only permits `WITH/WITHOUT VALIDATION` alongside `ADD [COLUMN]`,
/// `CHANGE`, or `MODIFY` column operations; otherwise it returns error 1221
/// (`ER_WRONG_USAGE`).
fn strip_alter_table_validation(sql: &str) -> SqlResult<Option<String>> {
    let trimmed = sql.trim_end().trim_end_matches(';').trim_end();
    let words = scan_top_level_words(trimmed);
    let n = words.len();
    if n < 5 {
        return Ok(None);
    }
    // Check leading `ALTER [IGNORE] TABLE`.
    if !words[0].2.eq_ignore_ascii_case("ALTER") {
        return Ok(None);
    }
    let after_table_idx = if words[1].2.eq_ignore_ascii_case("TABLE") {
        2
    } else if words[1].2.eq_ignore_ascii_case("IGNORE") && words[2].2.eq_ignore_ascii_case("TABLE")
    {
        3
    } else {
        return Ok(None);
    };
    if n < after_table_idx + 3 {
        return Ok(None);
    }
    // Check trailing `{WITH | WITHOUT} VALIDATION` with only whitespace/comments after it.
    let last_w = words[n - 1];
    let prev_w = words[n - 2];
    if !last_w.2.eq_ignore_ascii_case("VALIDATION") {
        return Ok(None);
    }
    let clause_name = if prev_w.2.eq_ignore_ascii_case("WITHOUT") {
        "WITHOUT VALIDATION"
    } else if prev_w.2.eq_ignore_ascii_case("WITH") {
        "WITH VALIDATION"
    } else {
        return Ok(None);
    };
    // Ensure nothing non-comment follows `VALIDATION` and nothing non-comment sits between WITH(OUT) and VALIDATION.
    let is_ws_or_comment = |from: usize, to: usize| -> bool {
        let bytes = trimmed.as_bytes();
        let mut p = from;
        while p < to {
            if let Some(next) = skip_sql_comment(bytes, p) {
                p = next.min(to);
                continue;
            }
            if bytes[p].is_ascii_whitespace() {
                p += 1;
                continue;
            }
            return false;
        }
        true
    };
    if !is_ws_or_comment(last_w.1, trimmed.len()) || !is_ws_or_comment(prev_w.1, last_w.0) {
        return Ok(None);
    }
    let before_clean = trimmed[..prev_w.0]
        .trim_end()
        .trim_end_matches(',')
        .trim_end();

    // Scan top-level comma-separated clauses after the table name (`ALTER TABLE tbl <ops>`).
    // Find the start of operations after table name (skip `tbl` or `db.tbl`).
    let ops_words = scan_top_level_words(before_clean);
    let mut has_col_op = false;
    // Check each top-level comma-separated segment of `before_clean`.
    let bytes = before_clean.as_bytes();
    let mut seg_starts = vec![0usize];
    {
        let mut i = 0usize;
        let mut depth = 0usize;
        let mut quote: Option<u8> = None;
        while i < bytes.len() {
            let b = bytes[i];
            if let Some(q) = quote {
                if b == b'\\' && q != b'`' {
                    i = (i + 2).min(bytes.len());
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
            if let Some(next) = skip_sql_comment(bytes, i) {
                i = next;
                continue;
            }
            if matches!(b, b'\'' | b'"' | b'`') {
                quote = Some(b);
            } else if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth = depth.saturating_sub(1);
            } else if b == b',' && depth == 0 {
                seg_starts.push(i + 1);
            }
            i += 1;
        }
    }
    // Skip `ALTER [IGNORE] TABLE <name>` on the first segment by finding the first verb token.
    let first_op_byte = ops_words
        .iter()
        .skip(after_table_idx)
        .find(|(_, _, w)| {
            w.eq_ignore_ascii_case("ADD")
                || w.eq_ignore_ascii_case("CHANGE")
                || w.eq_ignore_ascii_case("MODIFY")
                || w.eq_ignore_ascii_case("DROP")
                || w.eq_ignore_ascii_case("ALTER")
                || w.eq_ignore_ascii_case("RENAME")
                || w.eq_ignore_ascii_case("FORCE")
                || w.eq_ignore_ascii_case("ENGINE")
                || w.eq_ignore_ascii_case("COMMENT")
                || w.eq_ignore_ascii_case("CONVERT")
                || w.eq_ignore_ascii_case("ALGORITHM")
                || w.eq_ignore_ascii_case("LOCK")
                || w.eq_ignore_ascii_case("ORDER")
                || w.eq_ignore_ascii_case("ENABLE")
                || w.eq_ignore_ascii_case("DISABLE")
        })
        .map(|(s, _, _)| *s)
        .unwrap_or(before_clean.len());

    for (seg_idx, &seg_start) in seg_starts.iter().enumerate() {
        let seg_end = seg_starts
            .get(seg_idx + 1)
            .map(|&s| s.saturating_sub(1))
            .unwrap_or(before_clean.len());
        let start = if seg_idx == 0 {
            first_op_byte.min(seg_end)
        } else {
            seg_start
        };
        let seg_words = scan_top_level_words(&before_clean[start..seg_end]);
        let Some(first) = seg_words.first() else {
            continue;
        };
        if first.2.eq_ignore_ascii_case("CHANGE") || first.2.eq_ignore_ascii_case("MODIFY") {
            has_col_op = true;
            break;
        }
        if first.2.eq_ignore_ascii_case("ADD") {
            let next_is_non_col = seg_words.get(1).is_some_and(|w| {
                w.2.eq_ignore_ascii_case("INDEX")
                    || w.2.eq_ignore_ascii_case("KEY")
                    || w.2.eq_ignore_ascii_case("UNIQUE")
                    || w.2.eq_ignore_ascii_case("PRIMARY")
                    || w.2.eq_ignore_ascii_case("CONSTRAINT")
                    || w.2.eq_ignore_ascii_case("FOREIGN")
                    || w.2.eq_ignore_ascii_case("CHECK")
                    || w.2.eq_ignore_ascii_case("FULLTEXT")
                    || w.2.eq_ignore_ascii_case("SPATIAL")
                    || w.2.eq_ignore_ascii_case("PARTITION")
            });
            if !next_is_non_col {
                has_col_op = true;
                break;
            }
        }
    }

    if !has_col_op {
        return Err(SqlError::mysql(
            1221,
            "HY000",
            format!("Incorrect usage of ALTER TABLE and {clause_name}"),
        ));
    }
    Ok(Some(before_clean.to_string()))
}

/// SQL parser
pub struct Parser;

impl Parser {
    /// Parse a single SQL statement
    pub fn parse_one(sql: &str) -> SqlResult<Statement> {
        // Normalize MySQL-specific syntax that sqlparser doesn't handle
        let mut normalized = Self::normalize_mysql_syntax(sql);
        // Handle MySQL `ALTER TABLE ... [,] {WITH | WITHOUT} VALIDATION`.
        // MySQL 8.0 only permits WITH/WITHOUT VALIDATION alongside ADD/CHANGE/MODIFY
        // column operations; otherwise it raises ER_WRONG_USAGE (1221).
        if contains_ascii_ci(&normalized, "ALTER") && contains_ascii_ci(&normalized, "VALIDATION") {
            if let Some(stripped) = strip_alter_table_validation(&normalized)? {
                normalized = Cow::Owned(stripped);
            }
        }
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
        let mut ast = parse_statements(&normalized)
            .map_err(|e| SqlError::Parse(format_mysql_syntax_error(&normalized, &e)))?;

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
    pub(crate) fn normalize_conditional_comments(sql: &str) -> Cow<'_, str> {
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
        static RE_SERIAL_DEFAULT_VALUE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bSERIAL\s+DEFAULT\s+VALUE\b").unwrap());
        static RE_DOUBLE_PRECISION_PARENS: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bDOUBLE\s+PRECISION\s*\(").unwrap());
        static RE_REAL_PARENS: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bREAL\s*\(").unwrap());
        static RE_COL_CHARSET: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\bCHARSET\s+([A-Za-z0-9_]+)\b").unwrap());
        static RE_QUOTED_CHARSET: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)\b(CHARACTER\s+SET|CHARSET)\s+'([A-Za-z0-9_]+)'").unwrap()
        });
        static RE_CAST_CHAR_CHARSET: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(
                r"(?i)\bCAST\s*\(([^()]+(?:\([^()]*\)[^()]*)*)\s+AS\s+(CHAR(?:\s*\(\s*\d+\s*\))?)\s+(?:CHARACTER\s+SET|CHARSET)\s+([A-Za-z0-9_]+)\s*\)",
            )
            .unwrap()
        });
        static RE_EXPLAIN_TRADITIONAL: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)^(\s*(?:EXPLAIN|DESC|DESCRIBE)\s+)FORMAT\s*(?:=\s*|\s+)TRADITIONAL\b")
                .unwrap()
        });
        static RE_SELECT_BUFFER_RESULT: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"(?i)\b(SELECT\s+)SQL_BUFFER_RESULT\s+").unwrap());
        static RE_SOUNDS_LIKE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)([A-Za-z0-9_`.]+|'[^']*')\s+SOUNDS\s+LIKE\s+([A-Za-z0-9_`.]+|'[^']*')")
                .unwrap()
        });
        static RE_WEIGHT_STRING_AS: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(
                r"(?i)\bWEIGHT_STRING\s*\(([^(),]+)\s+AS\s+(?:CHAR|BINARY)\s*\(\s*(\d+)\s*\)\s*\)",
            )
            .unwrap()
        });

        // Process conditional comments first, before any other normalization
        let mut cur = Self::normalize_conditional_comments(sql);

        // MySQL `WEIGHT_STRING(expr AS CHAR(n)|BINARY(n))` -> `WEIGHT_STRING(expr, n)`.
        if contains_ascii_ci(&cur, "WEIGHT_STRING") {
            if let Cow::Owned(s) =
                replace_regex_outside_quotes(&cur, &RE_WEIGHT_STRING_AS, "WEIGHT_STRING($1, $2)")
            {
                cur = Cow::Owned(s);
            }
        }

        // MySQL `a SOUNDS LIKE b` is equivalent to `SOUNDEX(a) = SOUNDEX(b)`.
        if contains_ascii_ci(&cur, "SOUNDS") && contains_ascii_ci(&cur, "LIKE") {
            if let Cow::Owned(s) =
                replace_regex_outside_quotes(&cur, &RE_SOUNDS_LIKE, "(SOUNDEX($1) = SOUNDEX($2))")
            {
                cur = Cow::Owned(s);
            }
        }

        // Strip MySQL SELECT SQL_BUFFER_RESULT optimizer hint
        if contains_ascii_ci(&cur, "SQL_BUFFER_RESULT") {
            if let Cow::Owned(s) =
                replace_regex_outside_quotes(&cur, &RE_SELECT_BUFFER_RESULT, "$1")
            {
                cur = Cow::Owned(s);
            }
        }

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

        // Unquote MySQL `CHARACTER SET 'utf8'` / `CHARSET 'binary'` syntax
        if (contains_ascii_ci(&cur, "CHARACTER") || contains_ascii_ci(&cur, "CHARSET"))
            && cur.contains('\'')
        {
            if let Cow::Owned(s) = replace_regex_outside_quotes(&cur, &RE_QUOTED_CHARSET, "$1 $2") {
                cur = Cow::Owned(s);
            }
        }

        // MySQL `CAST(expr AS CHAR[(n)] CHARACTER SET cs)` -> `CONVERT(CAST(expr AS CHAR[(n)]) USING cs)`
        if contains_ascii_ci(&cur, "CAST")
            && (contains_ascii_ci(&cur, "CHARACTER") || contains_ascii_ci(&cur, "CHARSET"))
        {
            if let Cow::Owned(s) = replace_regex_outside_quotes(
                &cur,
                &RE_CAST_CHAR_CHARSET,
                "CONVERT(CAST($1 AS $2) USING $3)",
            ) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL `JSON_VALUE(doc, path [RETURNING type [CHARSET cs]] [ON EMPTY] [ON ERROR])`
        if contains_ascii_ci(&cur, "JSON_VALUE")
            && (contains_ascii_ci(&cur, "RETURNING")
                || (contains_ascii_ci(&cur, "ON")
                    && (contains_ascii_ci(&cur, "EMPTY") || contains_ascii_ci(&cur, "ERROR"))))
        {
            if let Cow::Owned(s) = rewrite_json_value_returning(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL `SERIAL DEFAULT VALUE` column attribute = `NOT NULL AUTO_INCREMENT UNIQUE`
        if contains_ascii_ci(&cur, "SERIAL")
            && contains_ascii_ci(&cur, "DEFAULT")
            && (contains_ascii_ci(&cur, "CREATE") || contains_ascii_ci(&cur, "ALTER"))
        {
            if let Cow::Owned(s) = replace_regex_outside_quotes(
                &cur,
                &RE_SERIAL_DEFAULT_VALUE,
                "NOT NULL AUTO_INCREMENT UNIQUE",
            ) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL DDL numeric type aliases: `DOUBLE PRECISION(M,D)` -> `DOUBLE(M,D)`,
        // `REAL(M,D)` -> `DOUBLE(M,D)`, and `FIXED[(M[,D])]` -> `DECIMAL[(M[,D])]`.
        if contains_ascii_ci(&cur, "CREATE") || contains_ascii_ci(&cur, "ALTER") {
            if contains_ascii_ci(&cur, "DOUBLE") && contains_ascii_ci(&cur, "PRECISION") {
                if let Cow::Owned(s) =
                    replace_regex_outside_quotes(&cur, &RE_DOUBLE_PRECISION_PARENS, "DOUBLE(")
                {
                    cur = Cow::Owned(s);
                }
            }
            if contains_ascii_ci(&cur, "REAL") {
                if let Cow::Owned(s) =
                    replace_regex_outside_quotes(&cur, &RE_REAL_PARENS, "DOUBLE(")
                {
                    cur = Cow::Owned(s);
                }
            }
        }

        // Replace table-level `) charset <name>` (at paren depth 0) and
        // column-level `charset <name>` (inside column definitions).
        if contains_ascii_ci(&cur, "CHARSET") {
            if let Cow::Owned(s) = rewrite_table_charset_outside_parens(&cur) {
                cur = Cow::Owned(s);
            }
            if contains_ascii_ci(&cur, "CREATE") || contains_ascii_ci(&cur, "ALTER") {
                if let Cow::Owned(s) =
                    replace_regex_outside_quotes(&cur, &RE_COL_CHARSET, "CHARACTER SET $1")
                {
                    cur = Cow::Owned(s);
                }
            }
        }

        // MySQL allows double-quoted member strings inside `ENUM("a","b")` / `SET("a","b")`.
        if (contains_ascii_ci(&cur, "ENUM") || contains_ascii_ci(&cur, "SET"))
            && cur.contains('"')
            && (contains_ascii_ci(&cur, "CREATE") || contains_ascii_ci(&cur, "ALTER"))
        {
            if let Cow::Owned(s) = rewrite_enum_set_double_quotes(&cur) {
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
        if (contains_ascii_ci(&cur, "ALTER") && contains_ascii_ci(&cur, "TABLE"))
            || ((contains_ascii_ci(&cur, "CREATE") || contains_ascii_ci(&cur, "ALTER"))
                && (contains_ascii_ci(&cur, "VISIBLE")
                    || contains_ascii_ci(&cur, "KEY")
                    || contains_ascii_ci(&cur, "INDEX")
                    || contains_ascii_ci(&cur, "DATABASE")
                    || contains_ascii_ci(&cur, "SCHEMA")
                    || contains_ascii_ci(&cur, "CHARACTER")
                    || contains_ascii_ci(&cur, "CHARSET")
                    || contains_ascii_ci(&cur, "COLLATE")
                    || contains_ascii_ci(&cur, "CONVERT")
                    || contains_ascii_ci(&cur, "BINARY")
                    || contains_ascii_ci(&cur, "ADD")
                    || contains_ascii_ci(&cur, "COMMENT")
                    || contains_ascii_ci(&cur, "ORDER")
                    || contains_ascii_ci(&cur, "SIGNED")
                    || contains_ascii_ci(&cur, "FIXED")))
            || (contains_ascii_ci(&cur, "DROP") && contains_ascii_ci(&cur, "INDEX"))
            || (contains_ascii_ci(&cur, "SHOW")
                && (contains_ascii_ci(&cur, "INDEX") || contains_ascii_ci(&cur, "KEYS")))
            || (contains_ascii_ci(&cur, "CHECK") && contains_ascii_ci(&cur, "TABLE"))
            || (contains_ascii_ci(&cur, "ANALYZE") && contains_ascii_ci(&cur, "TABLE"))
            || contains_ascii_ci(&cur, "UPDATE")
            || contains_ascii_ci(&cur, "DELETE")
        {
            if let Cow::Owned(s) = Self::normalize_index_syntax(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL compound INTERVAL units (`DAY_SECOND`, `YEAR_MONTH`, etc.) -> SQL `DAY TO SECOND`.
        if contains_ascii_ci(&cur, "INTERVAL") {
            if let Cow::Owned(s) = normalize_mysql_compound_intervals(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL `0b...` binary literals (strictly lowercase `0b` followed by `[01]+`) -> `b'...'`
        if cur.contains("0b") {
            if let Cow::Owned(s) = replace_0b_literals_outside_quotes(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // ODBC outer join escape syntax `{ oj <join_expr> }` -> `(<join_expr>)`
        if cur.contains('{') && contains_ascii_ci(&cur, "OJ") {
            if let Cow::Owned(s) = unwrap_odbc_oj_outside_quotes(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL parenthesized comma-joins `JOIN (t2 a, t2 b)` / `FROM (t1, t2)`
        // -> `CROSS JOIN` inside the parens so sqlparser parses `NestedJoin`.
        if cur.contains('(')
            && cur.contains(',')
            && (contains_ascii_ci(&cur, "JOIN") || contains_ascii_ci(&cur, "FROM"))
        {
            if let Cow::Owned(s) = rewrite_paren_comma_joins_outside_quotes(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL allows a single parenthesized table factor `JOIN (t3) ON ...` which
        // sqlparser rejects (`Expected: joined table, found: )`); unwrap simple `(t3 [AS a])`.
        if cur.contains('(') && contains_ascii_ci(&cur, "JOIN") {
            if let Cow::Owned(s) = unwrap_single_paren_join_tables(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL unary `BINARY <expr>` operator -> `CAST(<expr> AS BINARY)`
        if contains_ascii_ci(&cur, "BINARY") {
            if let Cow::Owned(s) = Self::replace_binary_prefix_expr(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL `GROUP BY expr1, expr2 WITH ROLLUP` -> `GROUP BY ROLLUP(expr1, expr2)`
        // (`sqlparser` 0.61 MySqlDialect disables `WITH ROLLUP` modifier but parses `ROLLUP(...)`).
        if contains_ascii_ci(&cur, "ROLLUP") {
            if let Cow::Owned(s) = Self::rewrite_group_by_with_rollup(&cur) {
                cur = Cow::Owned(s);
            }
        }

        if contains_ascii_ci(&cur, "TRANSACTION") {
            if let Cow::Owned(s) = Self::quote_set_transaction_name(&cur) {
                cur = Cow::Owned(s);
            }
        }

        // MySQL `INSERT ... SELECT ... ON DUPLICATE KEY UPDATE`: wrap the
        // `SELECT ...` query in parentheses so `sqlparser` 0.61's
        // `parse_select_item` does not consume `ON` as a column alias on
        // FROM-less `SELECT 5 ON DUPLICATE KEY UPDATE ...`.
        if contains_ascii_ci(&cur, "DUPLICATE") && contains_ascii_ci(&cur, "SELECT") {
            if let Cow::Owned(s) = Self::parenthesize_insert_select_odku(&cur) {
                cur = Cow::Owned(s);
            }
        }

        cur
    }

    /// Wrap top-level `SELECT ...` before `ON DUPLICATE KEY UPDATE` in an
    /// `INSERT` statement with parentheses so `sqlparser` 0.61 does not parse
    /// `ON` as an implicit column alias on FROM-less `SELECT` queries.
    fn parenthesize_insert_select_odku(sql: &str) -> Cow<'_, str> {
        use sqlparser::tokenizer::{Token, Tokenizer};
        let dialect = sqlparser::dialect::MySqlDialect {};
        let Ok(tokens) = Tokenizer::new(&dialect, sql).tokenize_with_location() else {
            return Cow::Borrowed(sql);
        };
        let sig: Vec<_> = tokens
            .iter()
            .filter(|t| !matches!(t.token, Token::Whitespace(_)))
            .collect();
        let word_eq = |idx: usize, kw: &str| -> bool {
            matches!(
                sig.get(idx).map(|t| &t.token),
                Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw)
            )
        };
        let mut start_k = 0usize;
        if word_eq(start_k, "EXPLAIN") || word_eq(start_k, "DESC") || word_eq(start_k, "DESCRIBE") {
            start_k += 1;
            if word_eq(start_k, "FORMAT") {
                start_k += 1;
                if matches!(sig.get(start_k).map(|t| &t.token), Some(Token::Eq)) {
                    start_k += 1;
                }
                start_k += 1;
            }
        }
        if !word_eq(start_k, "INSERT") {
            return Cow::Borrowed(sql);
        }

        let mut depth: i32 = 0;
        let mut select_idx: Option<usize> = None;
        let mut on_idx: Option<usize> = None;
        for (i, tws) in sig.iter().enumerate().skip(start_k + 1) {
            match tws.token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                _ if depth == 0 => {
                    if select_idx.is_none() && word_eq(i, "SELECT") {
                        select_idx = Some(i);
                    } else if select_idx.is_some()
                        && word_eq(i, "ON")
                        && word_eq(i + 1, "DUPLICATE")
                        && word_eq(i + 2, "KEY")
                        && word_eq(i + 3, "UPDATE")
                    {
                        on_idx = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let (Some(sel_i), Some(on_i)) = (select_idx, on_idx) else {
            return Cow::Borrowed(sql);
        };
        let offset = crate::executor::procedure::byte_offsets(sql);
        let (Some(sel_start), Some(on_start)) = (
            offset(sig[sel_i].span.start.line, sig[sel_i].span.start.column),
            offset(sig[on_i].span.start.line, sig[on_i].span.start.column),
        ) else {
            return Cow::Borrowed(sql);
        };
        if sel_start >= on_start {
            return Cow::Borrowed(sql);
        }
        let query_slice = sql[sel_start..on_start].trim_end();
        let mut out = String::with_capacity(sql.len() + 3);
        out.push_str(&sql[..sel_start]);
        out.push('(');
        out.push_str(query_slice);
        out.push_str(") ");
        out.push_str(&sql[on_start..]);
        Cow::Owned(out)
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
            } else if b.is_ascii_alphabetic() || b == b'_' || b == b'$' {
                let start = i;
                i += 1;
                while i < len
                    && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
                {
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
        let mut alter_clause_start_idx: Option<usize> = if is_alter_table {
            // Clauses start after `ALTER TABLE [db.]tbl`.
            if toks.len() > 5
                && toks[3].kind == TokKind::Other
                && &sql[toks[3].start..toks[3].end] == "."
            {
                Some(5)
            } else if toks.len() > 3 {
                Some(3)
            } else {
                None
            }
        } else {
            None
        };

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

        // Top-level `ANALYZE [NO_WRITE_TO_BINLOG | LOCAL] TABLE [db.]t1 [, [db.]t2 ...]`
        // (excludes `UPDATE HISTOGRAM` / `DROP HISTOGRAM` which stay unhandled/rejected).
        if word_eq(0, "ANALYZE") {
            let mut p = 1;
            if word_eq(p, "NO_WRITE_TO_BINLOG") || word_eq(p, "LOCAL") {
                p += 1;
            }
            if word_eq(p, "TABLE") && is_ident_tok(p + 1) {
                p += 1;
                let mut tables: Vec<String> = Vec::new();
                let mut trailing_comma = false;
                loop {
                    if !is_ident_tok(p) {
                        break;
                    }
                    trailing_comma = false;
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
                        trailing_comma = true;
                        p += 1;
                        continue;
                    }
                    break;
                }
                let at_end = p == toks.len()
                    || (p + 1 == toks.len() && &sql[toks[p].start..toks[p].end] == ";");
                if at_end && !tables.is_empty() && !trailing_comma {
                    return Cow::Owned(format!(
                        "DROP TABLE {}, {}",
                        ANALYZE_TABLE_SENTINEL,
                        tables.join(", ")
                    ));
                }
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

        // MySQL `CREATE SCHEMA ...` is an exact synonym for `CREATE DATABASE ...`,
        // and sqlparser only accepts `CHARACTER SET`/`COLLATE` options on `CREATE DATABASE`.
        if word_eq(0, "CREATE") && word_eq(1, "SCHEMA") {
            return Cow::Owned(format!("CREATE DATABASE{}", &sql[toks[1].end..]));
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
                    TokKind::Comma if depth == 0 => {
                        alter_clause_start_idx = Some(idx + 1);
                    }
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
                // `RENAME <new_tbl>` (without optional `TO`/`AS`) -> `RENAME TO <new_tbl>`
                if alter_clause_start_idx == Some(idx)
                    && text.eq_ignore_ascii_case("RENAME")
                    && !word_eq(idx + 1, "TO")
                    && !word_eq(idx + 1, "AS")
                    && !word_eq(idx + 1, "COLUMN")
                    && !word_eq(idx + 1, "INDEX")
                    && !word_eq(idx + 1, "KEY")
                    && is_ident_tok(idx + 1)
                {
                    edits.push((tok.start, tok.end, "RENAME TO".to_string()));
                    idx += 2;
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
                if at_alter_clause_start && text.eq_ignore_ascii_case("ADD") {
                    // `ALTER TABLE t ADD [COLUMN] (col1 def1, col2 def2, ...)`
                    let mut k = idx + 1;
                    if word_eq(k, "COLUMN") {
                        k += 1;
                    }
                    if toks.get(k).is_some_and(|t| t.kind == TokKind::LParen) {
                        let open_idx = k;
                        let mut p = k + 1;
                        let mut d = 1usize;
                        let mut item_spans: Vec<(usize, usize)> = Vec::new();
                        let mut item_start = p;
                        while p < toks.len() && d > 0 {
                            match toks[p].kind {
                                TokKind::LParen => d += 1,
                                TokKind::RParen => {
                                    d -= 1;
                                    if d == 0 {
                                        if item_start < p {
                                            item_spans.push((item_start, p - 1));
                                        }
                                        break;
                                    }
                                }
                                TokKind::Comma if d == 1 => {
                                    if item_start < p {
                                        item_spans.push((item_start, p - 1));
                                    }
                                    item_start = p + 1;
                                }
                                _ => {}
                            }
                            p += 1;
                        }
                        if d == 0 && p < toks.len() && !item_spans.is_empty() && open_idx < p {
                            let mut parts: Vec<String> = Vec::with_capacity(item_spans.len());
                            for (s_i, e_i) in item_spans {
                                let is_constraint = word_eq(s_i, "CONSTRAINT")
                                    || word_eq(s_i, "PRIMARY")
                                    || word_eq(s_i, "UNIQUE")
                                    || word_eq(s_i, "INDEX")
                                    || word_eq(s_i, "KEY")
                                    || word_eq(s_i, "FOREIGN")
                                    || word_eq(s_i, "CHECK")
                                    || word_eq(s_i, "FULLTEXT")
                                    || word_eq(s_i, "SPATIAL");
                                let chunk = sql[toks[s_i].start..toks[e_i].end].trim();
                                if is_constraint {
                                    parts.push(format!("ADD {chunk}"));
                                } else {
                                    parts.push(format!("ADD COLUMN {chunk}"));
                                }
                            }
                            edits.push((toks[idx].start, toks[p].end, parts.join(", ")));
                            idx = p + 1;
                            continue;
                        }
                    }
                }
                if at_alter_clause_start
                    && (text.eq_ignore_ascii_case("DISABLE") || text.eq_ignore_ascii_case("ENABLE"))
                    && word_eq(idx + 1, "KEYS")
                {
                    let sentinel = quote_backtick(ALTER_TBL_NOOP_SENTINEL);
                    edits.push((
                        toks[idx].start,
                        toks[idx + 1].end,
                        format!("ALTER COLUMN {sentinel} SET DEFAULT ''"),
                    ));
                    idx += 2;
                    continue;
                }
                if at_alter_clause_start && text.eq_ignore_ascii_case("FORCE") {
                    let sentinel = quote_backtick(ALTER_TBL_NOOP_SENTINEL);
                    edits.push((
                        toks[idx].start,
                        toks[idx].end,
                        format!("ALTER COLUMN {sentinel} SET DEFAULT ''"),
                    ));
                    idx += 1;
                    continue;
                }
                if at_alter_clause_start
                    && matches!(
                        text.to_ascii_uppercase().as_str(),
                        "PACK_KEYS"
                            | "ROW_FORMAT"
                            | "STATS_PERSISTENT"
                            | "STATS_AUTO_RECALC"
                            | "STATS_SAMPLE_PAGES"
                            | "DELAY_KEY_WRITE"
                            | "CHECKSUM"
                            | "COMPRESSION"
                            | "KEY_BLOCK_SIZE"
                            | "AVG_ROW_LENGTH"
                            | "MAX_ROWS"
                            | "MIN_ROWS"
                            | "INSERT_METHOD"
                    )
                {
                    let mut k = idx + 1;
                    if toks
                        .get(k)
                        .is_some_and(|t| t.kind == TokKind::Other && &sql[t.start..t.end] == "=")
                    {
                        k += 1;
                    }
                    if let Some(val_tok) = toks.get(k) {
                        let mut end_byte = val_tok.end;
                        let mut next_idx = k + 1;
                        // Numeric literals are emitted as 1-byte `Other` tokens; consume
                        // contiguous ASCII digits (e.g., `MAX_ROWS = 100`, `KEY_BLOCK_SIZE = 16`).
                        if val_tok.kind == TokKind::Other
                            && sql.as_bytes()[val_tok.start].is_ascii_digit()
                        {
                            while let Some(nt) = toks.get(next_idx) {
                                if nt.kind == TokKind::Other
                                    && nt.start == end_byte
                                    && sql.as_bytes()[nt.start].is_ascii_digit()
                                {
                                    end_byte = nt.end;
                                    next_idx += 1;
                                } else {
                                    break;
                                }
                            }
                        }
                        let sentinel = quote_backtick(ALTER_TBL_NOOP_SENTINEL);
                        edits.push((
                            toks[idx].start,
                            end_byte,
                            format!("ALTER COLUMN {sentinel} SET DEFAULT ''"),
                        ));
                        idx = next_idx;
                        continue;
                    }
                }
                if at_alter_clause_start && text.eq_ignore_ascii_case("COMMENT") {
                    let mut k = idx + 1;
                    if toks
                        .get(k)
                        .is_some_and(|t| t.kind == TokKind::Other && &sql[t.start..t.end] == "=")
                    {
                        k += 1;
                    }
                    if toks.get(k).is_some_and(|t| {
                        t.kind == TokKind::SingleQuote
                            || (t.kind == TokKind::Other
                                && sql.as_bytes().get(t.start) == Some(&b'"'))
                    }) {
                        let sentinel = quote_backtick(ALTER_TBL_COMMENT_SENTINEL);
                        let raw_lit = &sql[toks[k].start..toks[k].end];
                        edits.push((
                            toks[idx].start,
                            toks[k].end,
                            format!("ALTER COLUMN {sentinel} SET DEFAULT {raw_lit}"),
                        ));
                        idx = k + 1;
                        continue;
                    }
                }
                if at_alter_clause_start
                    && text.eq_ignore_ascii_case("ORDER")
                    && word_eq(idx + 1, "BY")
                {
                    let mut k = idx + 2;
                    let mut end_tok = None;
                    let mut items: Vec<String> = Vec::new();
                    while k < toks.len() {
                        if is_ident_tok(k) {
                            let col = unquote_ident(&toks[k]);
                            let mut dir = "A";
                            end_tok = Some(k);
                            k += 1;
                            if word_eq(k, "ASC") {
                                end_tok = Some(k);
                                k += 1;
                            } else if word_eq(k, "DESC") {
                                dir = "D";
                                end_tok = Some(k);
                                k += 1;
                            }
                            items.push(format!("{col}\x1e{dir}"));
                            if toks.get(k).is_some_and(|t| t.kind == TokKind::Comma)
                                && is_ident_tok(k + 1)
                                && !(word_eq(k + 1, "ADD")
                                    || word_eq(k + 1, "DROP")
                                    || word_eq(k + 1, "MODIFY")
                                    || word_eq(k + 1, "CHANGE")
                                    || word_eq(k + 1, "ALTER")
                                    || word_eq(k + 1, "RENAME")
                                    || word_eq(k + 1, "COMMENT")
                                    || word_eq(k + 1, "CONVERT")
                                    || word_eq(k + 1, "DEFAULT")
                                    || word_eq(k + 1, "CHARACTER")
                                    || word_eq(k + 1, "CHARSET")
                                    || word_eq(k + 1, "COLLATE")
                                    || word_eq(k + 1, "ALGORITHM")
                                    || word_eq(k + 1, "LOCK")
                                    || word_eq(k + 1, "FORCE")
                                    || word_eq(k + 1, "ENGINE"))
                            {
                                k += 1;
                                continue;
                            }
                        }
                        break;
                    }
                    if let Some(et) = end_tok {
                        let sentinel = quote_backtick(ALTER_TBL_ORDER_BY_SENTINEL);
                        let spec = items.join("\x1f").replace('\'', "''");
                        edits.push((
                            toks[idx].start,
                            toks[et].end,
                            format!("ALTER COLUMN {sentinel} SET DEFAULT '{spec}'"),
                        ));
                        idx = k;
                        continue;
                    }
                }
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
                // SIGNED is the default numeric column attribute, and FIXED is
                // a MySQL synonym for DECIMAL. Limit these normalizations to
                // column type positions so CAST AS SIGNED and columns/indexes
                // named `fixed` survive untouched.
                let type_position = if in_create_body {
                    clause_start_idx.is_some_and(|start| {
                        idx == start + 1
                            && !(word_eq(start, "PRIMARY")
                                || word_eq(start, "UNIQUE")
                                || word_eq(start, "KEY")
                                || word_eq(start, "INDEX")
                                || word_eq(start, "CONSTRAINT")
                                || word_eq(start, "FOREIGN")
                                || word_eq(start, "CHECK")
                                || word_eq(start, "FULLTEXT")
                                || word_eq(start, "SPATIAL"))
                    })
                } else {
                    alter_clause_start_idx.is_some_and(|start| {
                        let change = word_eq(start, "CHANGE");
                        let column = word_eq(start + 1, "COLUMN");
                        let is_col_op = change
                            || word_eq(start, "MODIFY")
                            || (word_eq(start, "ADD")
                                && !(word_eq(start + 1, "PRIMARY")
                                    || word_eq(start + 1, "UNIQUE")
                                    || word_eq(start + 1, "KEY")
                                    || word_eq(start + 1, "INDEX")
                                    || word_eq(start + 1, "CONSTRAINT")
                                    || word_eq(start + 1, "FOREIGN")
                                    || word_eq(start + 1, "CHECK")
                                    || word_eq(start + 1, "FULLTEXT")
                                    || word_eq(start + 1, "SPATIAL")
                                    || word_eq(start + 1, "PARTITION")));
                        is_col_op && idx == start + 2 + usize::from(change) + usize::from(column)
                    })
                };
                if type_position && is_numeric_column_type(text) {
                    let mut after = idx + 1;
                    if word_eq(idx, "DOUBLE") && word_eq(after, "PRECISION") {
                        after += 1;
                    }
                    if toks.get(after).is_some_and(|t| t.kind == TokKind::LParen) {
                        while after < toks.len() && toks[after].kind != TokKind::RParen {
                            after += 1;
                        }
                        after += 1;
                    }
                    if word_eq(after, "SIGNED") {
                        edits.push((toks[after].start, toks[after].end, String::new()));
                    }
                    // sqlparser does not support MySQL's FIXED synonym, and only
                    // accepts UNSIGNED on the DECIMAL spelling.
                    if word_eq(idx, "FIXED")
                        || ((word_eq(idx, "NUMERIC") || word_eq(idx, "DEC"))
                            && word_eq(after, "UNSIGNED"))
                    {
                        edits.push((tok.start, tok.end, "DECIMAL".to_string()));
                    }
                }
                // MySQL column shorthand `CHAR ASCII` / `VARCHAR(n) ASCII` -> `CHARACTER SET latin1`
                // and `CHAR UNICODE` / `VARCHAR(n) UNICODE` -> `CHARACTER SET ucs2`.
                if (text.eq_ignore_ascii_case("ASCII") || text.eq_ignore_ascii_case("UNICODE"))
                    && idx > 0
                    && toks.get(idx + 1).is_none_or(|t| t.kind != TokKind::LParen)
                {
                    let prev_is_str_type = match toks[idx - 1].kind {
                        TokKind::RParen => true,
                        TokKind::Word => {
                            let prev = &sql[toks[idx - 1].start..toks[idx - 1].end];
                            prev.eq_ignore_ascii_case("CHAR")
                                || prev.eq_ignore_ascii_case("VARCHAR")
                                || prev.eq_ignore_ascii_case("TEXT")
                                || prev.eq_ignore_ascii_case("TINYTEXT")
                                || prev.eq_ignore_ascii_case("MEDIUMTEXT")
                                || prev.eq_ignore_ascii_case("LONGTEXT")
                        }
                        _ => false,
                    };
                    if prev_is_str_type {
                        let repl = if text.eq_ignore_ascii_case("ASCII") {
                            "CHARACTER SET latin1"
                        } else {
                            "CHARACTER SET ucs2"
                        };
                        edits.push((tok.start, tok.end, repl.to_string()));
                        idx += 1;
                        continue;
                    }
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
                                || prev.eq_ignore_ascii_case("ASCII")
                                || prev.eq_ignore_ascii_case("UNICODE")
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

            // 2. Column-level `UNIQUE KEY` and bare `KEY` inside CREATE TABLE body (depth 1)
            //    or `ALTER TABLE ADD/MODIFY/CHANGE [COLUMN] ...` (depth 0).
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
            } else if is_alter_table && depth == 0 && text.eq_ignore_ascii_case("KEY") {
                if let Some(astart) = alter_clause_start_idx {
                    let col_def_start = if word_eq(astart, "ADD") {
                        let next = astart + 1;
                        if word_eq(next, "COLUMN") {
                            Some(next + 1)
                        } else if !(word_eq(next, "PRIMARY")
                            || word_eq(next, "UNIQUE")
                            || word_eq(next, "KEY")
                            || word_eq(next, "INDEX")
                            || word_eq(next, "CONSTRAINT")
                            || word_eq(next, "FOREIGN")
                            || word_eq(next, "CHECK")
                            || word_eq(next, "FULLTEXT")
                            || word_eq(next, "SPATIAL"))
                        {
                            Some(next)
                        } else {
                            None
                        }
                    } else if word_eq(astart, "MODIFY") || word_eq(astart, "CHANGE") {
                        let next = astart + 1;
                        Some(if word_eq(next, "COLUMN") {
                            next + 1
                        } else {
                            next
                        })
                    } else {
                        None
                    };
                    if let Some(cstart) = col_def_start {
                        if idx >= cstart + 2 {
                            if word_eq(idx - 1, "UNIQUE") {
                                edits.push((tok.start, tok.end, String::new()));
                            } else if !word_eq(idx - 1, "PRIMARY")
                                && !word_eq(idx - 1, "FOREIGN")
                                && !word_eq(idx - 1, "FULLTEXT")
                                && !word_eq(idx - 1, "SPATIAL")
                            {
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

    /// Rewrite MySQL unary `BINARY <primary_expr>` operator (e.g.
    /// `POSITION(BINARY 'll' IN 'hello')`, `SELECT BINARY col = 'A'`,
    /// `SELECT BINARY ('a')`) to `CAST(<primary_expr> AS BINARY)` so
    /// `sqlparser` 0.61 parses it cleanly.
    fn replace_binary_prefix_expr(sql: &str) -> Cow<'_, str> {
        use sqlparser::tokenizer::{Token, Tokenizer};
        let dialect = sqlparser::dialect::MySqlDialect {};
        let Ok(tokens) = Tokenizer::new(&dialect, sql).tokenize_with_location() else {
            return Cow::Borrowed(sql);
        };
        let sig: Vec<_> = tokens
            .iter()
            .filter(|t| !matches!(t.token, Token::Whitespace(_)))
            .collect();
        if sig.len() < 2 {
            return Cow::Borrowed(sql);
        }
        let is_expr_prefix_prev = |tok: &Token| -> bool {
            match tok {
                Token::LParen
                | Token::Comma
                | Token::Eq
                | Token::Neq
                | Token::Lt
                | Token::LtEq
                | Token::Gt
                | Token::GtEq
                | Token::Spaceship
                | Token::Plus
                | Token::Minus
                | Token::Mul
                | Token::Div
                | Token::Mod
                | Token::Pipe
                | Token::Ampersand
                | Token::Caret
                | Token::Tilde
                | Token::ShiftLeft
                | Token::ShiftRight
                | Token::Assignment
                | Token::Overlap
                | Token::StringConcat => true,
                Token::Word(w) if w.quote_style.is_none() => matches!(
                    w.value.to_ascii_uppercase().as_str(),
                    "SELECT"
                        | "DISTINCT"
                        | "ALL"
                        | "WHERE"
                        | "AND"
                        | "OR"
                        | "XOR"
                        | "NOT"
                        | "HAVING"
                        | "ON"
                        | "WHEN"
                        | "THEN"
                        | "ELSE"
                        | "CASE"
                        | "SET"
                        | "VALUES"
                        | "IN"
                        | "LIKE"
                        | "REGEXP"
                        | "RLIKE"
                        | "BETWEEN"
                        | "IS"
                        | "DIV"
                        | "MOD"
                        | "RETURN"
                        | "DO"
                        | "BY"
                ),
                _ => false,
            }
        };
        let is_valid_operand_start = |tok: &Token| -> bool {
            match tok {
                Token::SingleQuotedString(_)
                | Token::DoubleQuotedString(_)
                | Token::SingleQuotedByteStringLiteral(_)
                | Token::HexStringLiteral(_)
                | Token::NationalStringLiteral(_)
                | Token::Number(_, _)
                | Token::LParen
                | Token::AtSign
                | Token::Placeholder(_) => true,
                Token::Word(w) => {
                    if w.quote_style.is_some() {
                        return true;
                    }
                    !matches!(
                        w.value.to_ascii_uppercase().as_str(),
                        "AS" | "FROM"
                            | "WHERE"
                            | "ORDER"
                            | "GROUP"
                            | "HAVING"
                            | "LIMIT"
                            | "UNION"
                            | "INTO"
                            | "SET"
                            | "VALUES"
                            | "DEFAULT"
                            | "NOT"
                            | "NULL"
                            | "PRIMARY"
                            | "UNIQUE"
                            | "KEY"
                            | "COMMENT"
                            | "COLLATE"
                            | "CHARACTER"
                            | "CHARSET"
                            | "BINARY"
                    )
                }
                _ => false,
            }
        };
        let is_unquoted_word = |idx: usize, kw: &str| -> bool {
            matches!(
                sig.get(idx).map(|t| &t.token),
                Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw)
            )
        };

        let offset = crate::executor::procedure::byte_offsets(sql);
        let mut edits: Vec<(usize, usize, String)> = Vec::new();
        let mut i = 0;
        while i + 1 < sig.len() {
            let is_binary_kw = is_unquoted_word(i, "BINARY");
            if !is_binary_kw {
                i += 1;
                continue;
            }
            if i == 0 || !is_expr_prefix_prev(&sig[i - 1].token) {
                i += 1;
                continue;
            }
            // Do not rewrite charset/collation clauses such as
            // `CHARACTER SET [=] binary`, `CHARSET = binary`, or `COLLATE = binary`.
            let is_charset_or_collate = (is_unquoted_word(i - 1, "SET")
                && i >= 2
                && (is_unquoted_word(i - 2, "CHARACTER") || is_unquoted_word(i - 2, "CHAR")))
                || (matches!(sig[i - 1].token, Token::Eq)
                    && i >= 2
                    && (is_unquoted_word(i - 2, "CHARSET")
                        || is_unquoted_word(i - 2, "COLLATE")
                        || (is_unquoted_word(i - 2, "SET")
                            && i >= 3
                            && (is_unquoted_word(i - 3, "CHARACTER")
                                || is_unquoted_word(i - 3, "CHAR")))));
            if is_charset_or_collate {
                i += 1;
                continue;
            }
            // Skip any chained `BINARY BINARY ...` prefixes, then consume optional
            // leading unary signs (`+`, `-`, `~`) before the primary operand.
            let mut op_start_idx = i + 1;
            while op_start_idx + 1 < sig.len() && is_unquoted_word(op_start_idx, "BINARY") {
                op_start_idx += 1;
            }
            let mut primary_idx = op_start_idx;
            while primary_idx + 1 < sig.len()
                && matches!(
                    sig[primary_idx].token,
                    Token::Plus | Token::Minus | Token::Tilde
                )
            {
                primary_idx += 1;
            }
            if !is_valid_operand_start(&sig[primary_idx].token) {
                i += 1;
                continue;
            }
            // Consume one primary operand:
            // - `( ... )` balanced parens
            // - `ident(.ident)*` optionally followed by `( ... )` function call
            // - literal / placeholder
            let mut end_idx = primary_idx;
            if matches!(sig[primary_idx].token, Token::LParen) {
                let mut depth = 1usize;
                let mut p = primary_idx + 1;
                while p < sig.len() && depth > 0 {
                    match sig[p].token {
                        Token::LParen => depth += 1,
                        Token::RParen => depth -= 1,
                        _ => {}
                    }
                    if depth == 0 {
                        end_idx = p;
                        break;
                    }
                    p += 1;
                }
                if depth != 0 {
                    i += 1;
                    continue;
                }
            } else {
                // Handle qualified names `a.b.c` or `@@var` or `@var`
                if matches!(sig[end_idx].token, Token::AtSign) && end_idx + 1 < sig.len() {
                    end_idx += 1;
                }
                while end_idx + 2 < sig.len() && matches!(sig[end_idx + 1].token, Token::Period) {
                    end_idx += 2;
                }
                // Optional function call `fn(...)`
                if end_idx + 1 < sig.len() && matches!(sig[end_idx + 1].token, Token::LParen) {
                    let mut depth = 1usize;
                    let mut p = end_idx + 2;
                    while p < sig.len() && depth > 0 {
                        match sig[p].token {
                            Token::LParen => depth += 1,
                            Token::RParen => depth -= 1,
                            _ => {}
                        }
                        if depth == 0 {
                            end_idx = p;
                            break;
                        }
                        p += 1;
                    }
                    if depth != 0 {
                        i += 1;
                        continue;
                    }
                }
            }
            let bin_start = offset(sig[i].span.start.line, sig[i].span.start.column);
            let op_start = offset(
                sig[op_start_idx].span.start.line,
                sig[op_start_idx].span.start.column,
            );
            let op_end = offset(sig[end_idx].span.end.line, sig[end_idx].span.end.column);
            if let (Some(bin_start), Some(op_start), Some(op_end)) = (bin_start, op_start, op_end) {
                if bin_start < op_start && op_start < op_end && op_end <= sql.len() {
                    let operand_sql = &sql[op_start..op_end];
                    edits.push((bin_start, op_end, format!("__BINARY_EXPR({operand_sql})")));
                    i = end_idx + 1;
                    continue;
                }
            }
            i += 1;
        }
        if edits.is_empty() {
            return Cow::Borrowed(sql);
        }
        let mut out = String::with_capacity(sql.len() + edits.len() * 12);
        let mut cursor = 0usize;
        for (s, e, rep) in edits {
            out.push_str(&sql[cursor..s]);
            out.push_str(&rep);
            cursor = e;
        }
        out.push_str(&sql[cursor..]);
        Cow::Owned(out)
    }

    /// Rewrite MySQL `GROUP BY e1, e2 WITH ROLLUP` (at any nesting depth,
    /// including subqueries, derived tables, and UNION branches) into
    /// `GROUP BY ROLLUP(e1, e2)` so `sqlparser` 0.61's `MySqlDialect` parses
    /// it into `sp::Expr::Rollup`.
    fn rewrite_group_by_with_rollup(sql: &str) -> Cow<'_, str> {
        use sqlparser::tokenizer::{Token, Tokenizer};
        let dialect = sqlparser::dialect::MySqlDialect {};
        let Ok(tokens) = Tokenizer::new(&dialect, sql).tokenize_with_location() else {
            return Cow::Borrowed(sql);
        };
        let sig: Vec<_> = tokens
            .iter()
            .filter(|t| !matches!(t.token, Token::Whitespace(_)))
            .collect();
        let word_eq = |i: usize, kw: &str| {
            matches!(
                sig.get(i).map(|t| &t.token),
                Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(kw)
            )
        };
        let offset = crate::executor::procedure::byte_offsets(sql);
        let mut edits: Vec<(usize, usize, String)> = Vec::new();
        let mut i = 0usize;
        while i + 3 < sig.len() {
            if word_eq(i, "GROUP") && word_eq(i + 1, "BY") {
                let exprs_start_idx = i + 2;
                let mut p = exprs_start_idx;
                let mut depth = 0usize;
                let mut found_with_rollup = None;
                while p < sig.len() {
                    match &sig[p].token {
                        Token::LParen => depth += 1,
                        Token::RParen => {
                            if depth == 0 {
                                break;
                            }
                            depth -= 1;
                        }
                        Token::SemiColon if depth == 0 => break,
                        _ if depth == 0 => {
                            if word_eq(p, "WITH") && word_eq(p + 1, "ROLLUP") {
                                found_with_rollup = Some(p);
                                break;
                            }
                            if word_eq(p, "HAVING")
                                || word_eq(p, "ORDER")
                                || word_eq(p, "LIMIT")
                                || word_eq(p, "UNION")
                                || word_eq(p, "INTO")
                                || word_eq(p, "FOR")
                                || word_eq(p, "LOCK")
                                || word_eq(p, "WINDOW")
                            {
                                break;
                            }
                        }
                        _ => {}
                    }
                    p += 1;
                }
                if let Some(with_idx) = found_with_rollup {
                    if with_idx > exprs_start_idx {
                        let start_off = offset(
                            sig[exprs_start_idx].span.start.line,
                            sig[exprs_start_idx].span.start.column,
                        );
                        let exprs_end_off = offset(
                            sig[with_idx - 1].span.end.line,
                            sig[with_idx - 1].span.end.column,
                        );
                        let rollup_end_off = offset(
                            sig[with_idx + 1].span.end.line,
                            sig[with_idx + 1].span.end.column,
                        );
                        if let (Some(s), Some(ee), Some(re)) =
                            (start_off, exprs_end_off, rollup_end_off)
                        {
                            if s < ee && ee < re && re <= sql.len() {
                                let inner = Self::rewrite_group_by_with_rollup(sql[s..ee].trim());
                                edits.push((s, re, format!("ROLLUP({inner})")));
                                i = with_idx + 2;
                                continue;
                            }
                        }
                    }
                }
            }
            i += 1;
        }
        if edits.is_empty() {
            return Cow::Borrowed(sql);
        }
        let mut out = String::with_capacity(sql.len() + edits.len() * 8);
        let mut cursor = 0usize;
        for (s, e, rep) in edits {
            out.push_str(&sql[cursor..s]);
            out.push_str(&rep);
            cursor = e;
        }
        out.push_str(&sql[cursor..]);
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
        let parsed = crate::sql::routine::parse_create_routine(sql)
            .expect("Should parse WHILE with handler")
            .expect("Should recognize CREATE PROCEDURE");
        assert_eq!(parsed.name, "test_round");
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

    #[test]
    fn phase3_mysql_syntax_normalizations() {
        // 0b binary literals (lowercase only, outside quotes)
        assert!(Parser::parse_one("SELECT 0b10101 + 0, '0b101'").is_ok());
        // Unary BINARY expr operator and POSITION(a IN b)
        assert!(Parser::parse_one("SELECT POSITION(BINARY 'll' IN 'hello')").is_ok());
        assert!(Parser::parse_one("SELECT BINARY 'a' = 'A'").is_ok());
        // ODBC { oj ... } outer join escape
        assert!(
            Parser::parse_one("SELECT * FROM { oj t1 LEFT OUTER JOIN t2 ON (t1.a = t2.a) }")
                .is_ok()
        );
        // Multi-table ANALYZE TABLE with optional NO_WRITE_TO_BINLOG
        assert!(Parser::parse_one("ANALYZE TABLE t1, t2, db1.t3").is_ok());
        assert!(Parser::parse_one("ANALYZE NO_WRITE_TO_BINLOG TABLE t1, t2").is_ok());
        // ALTER TABLE parenthesized ADD COLUMN, COMMENT, and ORDER BY
        assert!(Parser::parse_one("ALTER TABLE t1 ADD COLUMN (a INT, b VARCHAR(10))").is_ok());
        assert!(Parser::parse_one("ALTER TABLE t1 COMMENT 'hello'").is_ok());
        assert!(Parser::parse_one("ALTER TABLE t1 COMMENT \"hello\"").is_ok());
        assert!(Parser::parse_one("ALTER TABLE t1 ADD COLUMN c INT, ORDER BY a DESC, b").is_ok());
        // DDL CHARACTER SET binary must NOT be corrupted by unary BINARY rewrite
        assert!(
            Parser::parse_one("CREATE TABLE t (a INT) CHARACTER SET binary ENGINE=InnoDB").is_ok()
        );
        assert!(
            Parser::parse_one("CREATE TABLE t (a INT) CHARACTER SET = binary ENGINE=InnoDB")
                .is_ok()
        );
        assert!(Parser::parse_one(
            "CREATE TABLE t (a VARCHAR(10) CHARACTER SET binary CHECK (a <> ''))"
        )
        .is_ok());
        // Unary BINARY with byte string literal, negative number, and chained BINARY
        assert!(Parser::parse_one("SELECT BINARY b'101', BINARY -1, BINARY BINARY 'a'").is_ok());
        // ODBC { oj(...) } without space before paren
        assert!(
            Parser::parse_one("SELECT * FROM { oj(t1 LEFT OUTER JOIN t2 ON t1.a = t2.a) }").is_ok()
        );
        // Trailing comma in ANALYZE TABLE must fail cleanly
        assert!(Parser::parse_one("ANALYZE TABLE t1,").is_err());
        // Parenthesized comma-joins must NOT corrupt tuple comparisons in ON clauses
        // or double-parenthesized derived subqueries.
        assert!(Parser::parse_one(
            "SELECT * FROM (t1 JOIN t2 ON (t1.a, t1.b) = (1, 2), t3) WHERE t3.id = 1"
        )
        .is_ok());
        assert!(Parser::parse_one("SELECT * FROM (t1, ((SELECT 1 AS a, 2 AS b)) AS d)").is_ok());
        assert!(Parser::parse_one("SELECT * FROM ((t1, t2), (t3, t4))").is_ok());
        // ALTER TABLE RENAME without optional TO/AS
        assert!(Parser::parse_one("ALTER TABLE t1 RENAME t2").is_ok());
        assert!(Parser::parse_one(
            "ALTER TABLE information_schema.character_sets RENAME db_datadict.character_sets"
        )
        .is_ok());
        assert!(Parser::parse_one("ALTER TABLE rename ADD COLUMN x INT").is_ok());
        // Column-level CHAR ASCII / UNICODE shorthand attributes & NUMERIC UNSIGNED
        assert!(Parser::parse_one(
            "CREATE TABLE tb3 (f119 CHAR BINARY NOT NULL DEFAULT b'101', f120 CHAR ASCII NOT NULL DEFAULT b'101', f121 VARCHAR(10) UNICODE BINARY, f171 NUMERIC UNSIGNED, f172 NUMERIC(10, 2) UNSIGNED)"
        )
        .is_ok());
    }

    #[test]
    fn mysql_syntax_error_matches_standard_near_line_format() {
        let err = Parser::parse_one("UPDATE t4 SET c1=11:11:11 WHERE c2=NULL").unwrap_err();
        assert_eq!(
            err.to_string(),
            "You have an error in your SQL syntax; check the manual that corresponds to \
             your MySQL server version for the right syntax to use near ':11:11 WHERE c2=NULL' at line 1"
        );
    }

    #[test]
    fn mysql_string_backslash_escapes() {
        let stmts =
            parse_statements(r"SELECT '\a', '\f', '\v', '\n', '\t', '\%', '\_', '\\', ''''")
                .unwrap();
        let Statement::Query(q) = &stmts[0] else {
            panic!("expected query");
        };
        let sp::SetExpr::Select(sel) = q.body.as_ref() else {
            panic!("expected select");
        };
        let vals: Vec<String> = sel
            .projection
            .iter()
            .map(|p| match p {
                sp::SelectItem::UnnamedExpr(sp::Expr::Value(v)) => match &v.value {
                    sp::Value::SingleQuotedString(s) => s.clone(),
                    other => panic!("unexpected value: {other:?}"),
                },
                other => panic!("unexpected proj: {other:?}"),
            })
            .collect();
        assert_eq!(
            vals,
            vec!["a", "f", "v", "\n", "\t", r"\%", r"\_", r"\", "'"]
        );
    }

    #[test]
    fn mysql_backtick_escaped_user_variable() {
        let stmts = parse_statements("SELECT @`i``j`, @\"i`j\"").unwrap();
        let Statement::Query(q) = &stmts[0] else {
            panic!("expected query");
        };
        let sp::SetExpr::Select(sel) = q.body.as_ref() else {
            panic!("expected select");
        };
        let names: Vec<String> = sel
            .projection
            .iter()
            .map(|p| match p {
                sp::SelectItem::UnnamedExpr(sp::Expr::Identifier(id)) => {
                    user_variable_key(id.value.strip_prefix('@').unwrap())
                }
                other => panic!("unexpected proj: {other:?}"),
            })
            .collect();
        assert_eq!(names, vec!["i`j", "i`j"]);
    }

    #[test]
    fn sql_excerpt_after_non_ascii_does_not_panic() {
        let err = Parser::parse_one("INSERT INTO t VALUES ('日本' 5)").unwrap_err();
        assert!(err.to_string().contains("syntax"), "got: {err}");
    }

    #[test]
    fn enum_double_quote_backslash_before_non_ascii_does_not_panic() {
        assert!(Parser::parse_one(r#"CREATE TABLE t (a ENUM("\é"), b ENUM('\é'))"#).is_ok());
    }

    #[test]
    fn json_value_nested_and_multiline_on_clauses() {
        let sql =
            "SELECT JSON_VALUE(JSON_VALUE(doc, '$.a' RETURNING JSON), '$.b' DEFAULT 0 ON\nEMPTY)";
        assert!(Parser::parse_one(sql).is_ok());
    }

    #[test]
    fn alter_table_validation_clauses() {
        // Valid multiline & combined column + index ops succeed.
        assert!(Parser::parse_one(
            "ALTER TABLE t1\n  ADD COLUMN c INT,\n  ADD INDEX (c),\n  WITHOUT VALIDATION"
        )
        .is_ok());
        // Non-column ops (CHECK, COMMENT containing 'change', ADD INDEX) fail with 1221.
        for bad in [
            "ALTER TABLE t1 ADD INDEX (a) WITHOUT VALIDATION",
            "ALTER TABLE t1 ADD CHECK (a > 0) WITHOUT VALIDATION",
            "ALTER TABLE t1 COMMENT 'no change' WITH VALIDATION",
        ] {
            let err = Parser::parse_one(bad).unwrap_err();
            assert!(
                matches!(err, SqlError::Mysql { code: 1221, .. }),
                "expected 1221 for `{bad}`, got {err:?}"
            );
        }
    }
}
