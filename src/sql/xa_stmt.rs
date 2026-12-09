//! Parser for MySQL 8.0 XA transaction statements:
//!
//! ```text
//! XA {START | BEGIN} xid [JOIN | RESUME]
//! XA END xid [SUSPEND [FOR MIGRATE]]
//! XA PREPARE xid
//! XA COMMIT xid [ONE PHASE]
//! XA ROLLBACK xid
//! XA RECOVER [CONVERT XID]
//! ```
//!
//! Where `xid` is `gtrid [, bqual [, formatID]]` with string or hex literals
//! (`'...'`, `"..."`, `0x...`, `X'...'`) for `gtrid`/`bqual` and an integer
//! (decimal or `0x...` hex, default `1`) for `formatID`.

use crate::txn::xa::{XaError, XaXid, MAX_XID_PART_LEN};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum XaStmt {
    Start {
        xid: XaXid,
        join: bool,
        resume: bool,
    },
    End {
        xid: XaXid,
        suspend: bool,
    },
    Prepare {
        xid: XaXid,
    },
    Commit {
        xid: XaXid,
        one_phase: bool,
    },
    Rollback {
        xid: XaXid,
    },
    Recover {
        convert_xid: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum XaParseError {
    Syntax(String),
    Xa(XaError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    Word(String),
    Str(Vec<u8>),
    Hex(Vec<u8>),
    Comma,
    Semicolon,
}

fn decode_hex_bytes(hex: &str) -> Option<Vec<u8>> {
    if hex.is_empty() {
        return Some(Vec::new());
    }
    let padded = if !hex.len().is_multiple_of(2) {
        format!("0{hex}")
    } else {
        hex.to_string()
    };
    let mut out = Vec::with_capacity(padded.len() / 2);
    for pair in padded.as_bytes().as_chunks::<2>().0 {
        let s = std::str::from_utf8(pair).ok()?;
        out.push(u8::from_str_radix(s, 16).ok()?);
    }
    Some(out)
}

fn tokenize(sql: &str) -> Result<Vec<(Tok, usize)>, XaParseError> {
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
        } else if (c == b'x' || c == b'X') && bytes.get(i + 1) == Some(&b'\'') {
            i += 2;
            let hex_start = i;
            while i < bytes.len() && bytes[i] != b'\'' {
                i += 1;
            }
            if i >= bytes.len() {
                return Err(XaParseError::Syntax(sql[start..].to_string()));
            }
            let hex = &sql[hex_start..i];
            i += 1;
            if !hex.len().is_multiple_of(2) {
                return Err(XaParseError::Syntax(sql[start..].to_string()));
            }
            let decoded = decode_hex_bytes(hex)
                .ok_or_else(|| XaParseError::Syntax(sql[start..].to_string()))?;
            out.push((Tok::Hex(decoded), start));
        } else if c == b'0' && matches!(bytes.get(i + 1), Some(b'x' | b'X')) {
            i += 2;
            let hex_start = i;
            while i < bytes.len() && bytes[i].is_ascii_hexdigit() {
                i += 1;
            }
            let hex = &sql[hex_start..i];
            if hex.is_empty() {
                return Err(XaParseError::Syntax(sql[start..].to_string()));
            }
            let decoded = decode_hex_bytes(hex)
                .ok_or_else(|| XaParseError::Syntax(sql[start..].to_string()))?;
            out.push((Tok::Hex(decoded), start));
        } else if c == b'\'' || c == b'"' {
            let quote = c;
            i += 1;
            let mut buf = Vec::new();
            let mut closed = false;
            while i < bytes.len() {
                let b = bytes[i];
                if b == quote && bytes.get(i + 1) == Some(&quote) {
                    buf.push(quote);
                    i += 2;
                } else if b == quote {
                    i += 1;
                    closed = true;
                    break;
                } else if b == b'\\' && i + 1 < bytes.len() {
                    let esc = match bytes[i + 1] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'0' => 0,
                        other => other,
                    };
                    buf.push(esc);
                    i += 2;
                } else {
                    buf.push(b);
                    i += 1;
                }
            }
            if !closed {
                return Err(XaParseError::Syntax(sql[start..].to_string()));
            }
            out.push((Tok::Str(buf), start));
        } else if c == b',' {
            out.push((Tok::Comma, start));
            i += 1;
        } else if c == b';' {
            out.push((Tok::Semicolon, start));
            i += 1;
        } else if c.is_ascii_alphanumeric() || c == b'_' || c == b'-' {
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric()
                    || bytes[i] == b'_'
                    || (i == start && bytes[i] == b'-'))
            {
                i += 1;
            }
            out.push((Tok::Word(sql[start..i].to_string()), start));
        } else {
            return Err(XaParseError::Syntax(sql[start..].to_string()));
        }
    }
    Ok(out)
}

fn parse_xid(toks: &[(Tok, usize)], pos: &mut usize, sql: &str) -> Result<XaXid, XaParseError> {
    let near = |p: usize| -> XaParseError {
        let s = toks.get(p).map_or("", |(_, off)| &sql[*off..]);
        XaParseError::Syntax(s.to_string())
    };
    let gtrid = match toks.get(*pos) {
        Some((Tok::Str(b) | Tok::Hex(b), _)) => {
            *pos += 1;
            b.clone()
        }
        _ => return Err(near(*pos)),
    };
    if gtrid.len() > MAX_XID_PART_LEN {
        return Err(XaParseError::Xa(XaError::InvalidArgs));
    }
    let mut bqual = Vec::new();
    let mut format_id: i32 = 1;
    if matches!(toks.get(*pos), Some((Tok::Comma, _))) {
        *pos += 1;
        bqual = match toks.get(*pos) {
            Some((Tok::Str(b) | Tok::Hex(b), _)) => {
                *pos += 1;
                b.clone()
            }
            _ => return Err(near(*pos)),
        };
        if bqual.len() > MAX_XID_PART_LEN {
            return Err(XaParseError::Xa(XaError::InvalidArgs));
        }
        if matches!(toks.get(*pos), Some((Tok::Comma, _))) {
            *pos += 1;
            format_id = match toks.get(*pos) {
                Some((Tok::Word(w), _)) => {
                    *pos += 1;
                    let v: i64 = w.parse().map_err(|_| near(*pos - 1))?;
                    if v < 0 || v > i64::from(i32::MAX) {
                        return Err(XaParseError::Xa(XaError::InvalidArgs));
                    }
                    v as i32
                }
                Some((Tok::Hex(bytes), _)) => {
                    *pos += 1;
                    if bytes.len() > 8 {
                        return Err(XaParseError::Xa(XaError::InvalidArgs));
                    }
                    let mut v: u64 = 0;
                    for &b in bytes {
                        v = (v << 8) | u64::from(b);
                    }
                    if v > i32::MAX as u64 {
                        return Err(XaParseError::Xa(XaError::InvalidArgs));
                    }
                    v as i32
                }
                _ => return Err(near(*pos)),
            };
        }
    }
    Ok(XaXid {
        gtrid,
        bqual,
        format_id,
    })
}

/// Parse an `XA ...` statement. Returns `None` if `sql` does not start with `XA`.
pub fn parse_xa_stmt(sql: &str) -> Option<Result<XaStmt, XaParseError>> {
    // Fast check before full tokenization.
    let trimmed = sql.trim_start();
    if trimmed.len() < 2 || !trimmed.as_bytes()[..2].eq_ignore_ascii_case(b"XA") {
        return None;
    }
    if trimmed.len() > 2 && !trimmed.as_bytes()[2].is_ascii_whitespace() {
        return None;
    }
    Some(parse_xa_inner(sql))
}

fn parse_xa_inner(sql: &str) -> Result<XaStmt, XaParseError> {
    let mut toks = tokenize(sql)?;
    while matches!(toks.last(), Some((Tok::Semicolon, _))) {
        toks.pop();
    }
    let near = |p: usize| -> XaParseError {
        let s = toks.get(p).map_or("", |(_, off)| &sql[*off..]);
        XaParseError::Syntax(s.to_string())
    };
    let word_eq = |p: usize, kw: &str| -> bool {
        matches!(toks.get(p), Some((Tok::Word(w), _)) if w.eq_ignore_ascii_case(kw))
    };
    if !word_eq(0, "XA") {
        return Err(near(0));
    }
    let mut pos = 1;
    let stmt = if word_eq(pos, "START") || word_eq(pos, "BEGIN") {
        pos += 1;
        let xid = parse_xid(&toks, &mut pos, sql)?;
        let mut join = false;
        let mut resume = false;
        if word_eq(pos, "JOIN") {
            join = true;
            pos += 1;
        } else if word_eq(pos, "RESUME") {
            resume = true;
            pos += 1;
        }
        XaStmt::Start { xid, join, resume }
    } else if word_eq(pos, "END") {
        pos += 1;
        let xid = parse_xid(&toks, &mut pos, sql)?;
        let mut suspend = false;
        if word_eq(pos, "SUSPEND") {
            suspend = true;
            pos += 1;
            if word_eq(pos, "FOR") && word_eq(pos + 1, "MIGRATE") {
                pos += 2;
            }
        }
        XaStmt::End { xid, suspend }
    } else if word_eq(pos, "PREPARE") {
        pos += 1;
        let xid = parse_xid(&toks, &mut pos, sql)?;
        XaStmt::Prepare { xid }
    } else if word_eq(pos, "COMMIT") {
        pos += 1;
        let xid = parse_xid(&toks, &mut pos, sql)?;
        let mut one_phase = false;
        if word_eq(pos, "ONE") && word_eq(pos + 1, "PHASE") {
            one_phase = true;
            pos += 2;
        }
        XaStmt::Commit { xid, one_phase }
    } else if word_eq(pos, "ROLLBACK") {
        pos += 1;
        let xid = parse_xid(&toks, &mut pos, sql)?;
        XaStmt::Rollback { xid }
    } else if word_eq(pos, "RECOVER") {
        pos += 1;
        let mut convert_xid = false;
        if word_eq(pos, "CONVERT") && word_eq(pos + 1, "XID") {
            convert_xid = true;
            pos += 2;
        }
        XaStmt::Recover { convert_xid }
    } else {
        return Err(near(pos));
    };

    if pos != toks.len() {
        return Err(near(pos));
    }
    Ok(stmt)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_all_xa_variants() {
        assert_eq!(
            parse_xa_stmt("XA START 't1'").unwrap().unwrap(),
            XaStmt::Start {
                xid: XaXid {
                    gtrid: b"t1".to_vec(),
                    bqual: Vec::new(),
                    format_id: 1,
                },
                join: false,
                resume: false,
            }
        );
        assert_eq!(
            parse_xa_stmt("XA BEGIN 0x7465737462, 0x2030405060, 0xb")
                .unwrap()
                .unwrap(),
            XaStmt::Start {
                xid: XaXid {
                    gtrid: b"testb".to_vec(),
                    bqual: b" 0@P`".to_vec(),
                    format_id: 11,
                },
                join: false,
                resume: false,
            }
        );
        assert_eq!(
            parse_xa_stmt("XA COMMIT 'a', 'b', 7 ONE PHASE")
                .unwrap()
                .unwrap(),
            XaStmt::Commit {
                xid: XaXid {
                    gtrid: b"a".to_vec(),
                    bqual: b"b".to_vec(),
                    format_id: 7,
                },
                one_phase: true,
            }
        );
        assert_eq!(
            parse_xa_stmt("XA RECOVER CONVERT XID").unwrap().unwrap(),
            XaStmt::Recover { convert_xid: true }
        );
        assert!(parse_xa_stmt("SELECT 1").is_none());
    }
}
