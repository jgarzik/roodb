//! Unified MySQL 8.0 strict / non-strict column coercion and validation.
//!
//! Every DML and DDL-rebuild path flows column values through
//! [`coerce_for_column`] so range checks, length checks, `DECIMAL(p,s)`
//! rescaling and trailing-zero preservation, `YEAR` conversion, `BINARY(n)`
//! padding, `BIT(m)` bounds, and strict vs non-strict/`IGNORE` warnings are
//! enforced identically everywhere.

use crate::catalog::{ColumnDef, ColumnTypeMeta, DataType, EnumSetDef};
use crate::collation::CollationId;
use crate::planner::logical::ResolvedColumn;
use crate::server::session::UserVariables;
use crate::sql::{DiagnosticCondition, DiagnosticLevel, SqlMode};

use super::datum::Datum;
use super::error::{ExecutorError, ExecutorResult};

/// Read `(auto_increment_increment, auto_increment_offset)` from `UserVariables`.
pub fn auto_inc_params_from_vars(vars: &UserVariables) -> (u64, u64) {
    let r = vars.read();
    let inc = match r.get("__sys_auto_inc_increment") {
        Some(Datum::UnsignedInt(v)) => (*v).max(1),
        Some(Datum::Int(v)) if *v > 0 => *v as u64,
        _ => 1,
    };
    let off = match r.get("__sys_auto_inc_offset") {
        Some(Datum::UnsignedInt(v)) => (*v).max(1),
        Some(Datum::Int(v)) if *v > 0 => *v as u64,
        _ => 1,
    };
    (inc, off)
}

/// Read the active session [`SqlMode`] from `UserVariables`.
///
/// Live sessions always mirror the full bitmask under `"__sys_sql_mode_bits"`.
/// Low-level unit tests with an empty `UserVariables` fall back to
/// [`super::eval::StrictFlags`] so legacy unit tests remain unaffected.
pub fn sql_mode_from_vars(vars: &UserVariables) -> SqlMode {
    let r = vars.read();
    if let Some(Datum::Int(bits)) = r.get("__sys_sql_mode_bits") {
        return SqlMode::from_bits_truncate(*bits as u32);
    }
    drop(r);
    let flags = super::eval::StrictFlags::from_vars(vars);
    let mut mode = SqlMode::EMPTY;
    if flags.strict_trans_tables {
        mode.insert(SqlMode::STRICT_TRANS_TABLES);
    }
    if flags.no_unsigned_subtraction {
        mode.insert(SqlMode::NO_UNSIGNED_SUBTRACTION);
    }
    if flags.error_for_division_by_zero {
        mode.insert(SqlMode::ERROR_FOR_DIVISION_BY_ZERO);
    }
    mode
}

/// Context for coercing a value into a specific table column.
#[derive(Debug, Clone, Copy)]
pub struct CoerceContext<'a> {
    pub col_name: &'a str,
    pub table_name: Option<&'a str>,
    pub row_num: u64,
    pub sql_mode: SqlMode,
    pub ignore: bool,
}

impl<'a> CoerceContext<'a> {
    /// Whether conversion errors must abort the statement (MySQL 8.0 strict mode
    /// without `IGNORE`).
    #[inline]
    pub const fn is_strict(&self) -> bool {
        self.sql_mode.is_strict() && !self.ignore
    }

    /// Return `"{table}.{col}"` when `table_name` is set, otherwise `col_name`.
    pub fn qualified_col_name(&self) -> std::borrow::Cow<'a, str> {
        match self.table_name {
            Some(t) if !t.is_empty() => std::borrow::Cow::Owned(format!("{t}.{}", self.col_name)),
            _ => std::borrow::Cow::Borrowed(self.col_name),
        }
    }
}

/// Result of coercing a single datum for a target column.
#[derive(Debug, Clone)]
pub struct CoercionOutcome {
    pub value: Datum,
    pub diagnostics: Vec<DiagnosticCondition>,
}

impl CoercionOutcome {
    #[inline]
    fn clean(value: Datum) -> Self {
        Self {
            value,
            diagnostics: Vec::new(),
        }
    }

    #[inline]
    fn with_diag(value: Datum, level: DiagnosticLevel, code: u16, message: String) -> Self {
        Self {
            value,
            diagnostics: vec![DiagnosticCondition {
                level,
                code,
                sqlstate: "01000".to_string(),
                message,
            }],
        }
    }
}

/// Column descriptor providing type, metadata, collation, and optional
/// `ENUM(...)` / `SET(...)` member list for [`coerce_for_column_def`].
pub trait CoerceTarget {
    fn coerce_data_type(&self) -> &DataType;
    fn coerce_type_meta(&self) -> &ColumnTypeMeta;
    fn coerce_collation(&self) -> CollationId;
    fn coerce_enum_set(&self) -> Option<&EnumSetDef>;
}

impl CoerceTarget for ColumnDef {
    fn coerce_data_type(&self) -> &DataType {
        &self.data_type
    }
    fn coerce_type_meta(&self) -> &ColumnTypeMeta {
        &self.type_meta
    }
    fn coerce_collation(&self) -> CollationId {
        self.effective_collation()
    }
    fn coerce_enum_set(&self) -> Option<&EnumSetDef> {
        self.enum_set.as_ref()
    }
}

impl CoerceTarget for ResolvedColumn {
    fn coerce_data_type(&self) -> &DataType {
        &self.data_type
    }
    fn coerce_type_meta(&self) -> &ColumnTypeMeta {
        &self.type_meta
    }
    fn coerce_collation(&self) -> CollationId {
        self.collation
    }
    fn coerce_enum_set(&self) -> Option<&EnumSetDef> {
        self.enum_set.as_deref()
    }
}

/// Coerce and validate `datum` for storage in `col`, applying `ENUM(...)` /
/// `SET(...)` member index and bitmask coercion when present and otherwise
/// delegating to [`coerce_for_column`].
pub fn coerce_for_column_def(
    datum: Datum,
    col: &impl CoerceTarget,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    if datum.is_null() {
        return Ok(CoercionOutcome::clean(Datum::Null));
    }
    if let Some(enum_set) = col.coerce_enum_set() {
        return coerce_enum_set(datum, enum_set, col.coerce_collation(), ctx);
    }
    coerce_for_column_with_collation(
        datum,
        col.coerce_data_type(),
        col.coerce_type_meta(),
        col.coerce_collation(),
        ctx,
    )
}

fn enum_set_member_eq(candidate: &str, member: &str, collation: CollationId) -> bool {
    let a = candidate.trim_end_matches(' ');
    let b = member.trim_end_matches(' ');
    collation.cmp_str(a, b) == std::cmp::Ordering::Equal
}

fn enum_set_truncated(ctx: CoerceContext<'_>, fallback: String) -> ExecutorResult<CoercionOutcome> {
    let msg = format!(
        "Data truncated for column '{}' at row {}",
        ctx.col_name, ctx.row_num
    );
    if ctx.is_strict() {
        return Err(ExecutorError::mysql(1265, "01000", msg));
    }
    Ok(CoercionOutcome::with_diag(
        Datum::String(fallback),
        DiagnosticLevel::Warning,
        1265,
        msg,
    ))
}

fn datum_to_exact_i128_opt(datum: &Datum) -> Option<i128> {
    match datum {
        Datum::Int(v) => Some(i128::from(*v)),
        Datum::UnsignedInt(v) => Some(i128::from(*v)),
        Datum::Bool(b) => Some(i128::from(*b)),
        Datum::Decimal { value, scale } => {
            let Some(div) = 10_i128.checked_pow(u32::from(*scale)) else {
                return Some(0);
            };
            let q = *value / div;
            let r = *value % div;
            if r.abs().saturating_mul(2) >= div {
                Some(if *value >= 0 { q + 1 } else { q - 1 })
            } else {
                Some(q)
            }
        }
        Datum::Float(f) if f.is_finite() => Some(f.round() as i128),
        _ => None,
    }
}

fn coerce_enum_set(
    datum: Datum,
    def: &EnumSetDef,
    collation: CollationId,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    match def {
        EnumSetDef::Enum(members) => {
            if let Some(n) = datum_to_exact_i128_opt(&datum) {
                if let Ok(idx) = usize::try_from(n) {
                    if (1..=members.len()).contains(&idx) {
                        return Ok(CoercionOutcome::clean(Datum::String(
                            members[idx - 1].clone(),
                        )));
                    }
                }
                return enum_set_truncated(ctx, String::new());
            }
            let s = match &datum {
                Datum::String(s) => s.as_str(),
                Datum::Bytes(b) => match std::str::from_utf8(b) {
                    Ok(s) => s,
                    Err(_) => return enum_set_truncated(ctx, String::new()),
                },
                _ => return enum_set_truncated(ctx, String::new()),
            };
            if let Some(m) = members.iter().find(|m| enum_set_member_eq(s, m, collation)) {
                return Ok(CoercionOutcome::clean(Datum::String(m.clone())));
            }
            // MySQL also accepts a stringified 1-based index when no member matches literally.
            if let Ok(idx) = s.trim().parse::<usize>() {
                if idx >= 1 && idx <= members.len() {
                    return Ok(CoercionOutcome::clean(Datum::String(
                        members[idx - 1].clone(),
                    )));
                }
            }
            enum_set_truncated(ctx, String::new())
        }
        EnumSetDef::Set(members) => {
            let max_mask: u64 = if members.len() >= 64 {
                u64::MAX
            } else {
                (1u64 << members.len()) - 1
            };
            let format_mask = |bits: u64| -> String {
                let mut out = String::new();
                for (i, m) in members.iter().enumerate() {
                    if i < 64 && (bits & (1u64 << i)) != 0 {
                        if !out.is_empty() {
                            out.push(',');
                        }
                        out.push_str(m);
                    }
                }
                out
            };

            if let Some(n) = datum_to_exact_i128_opt(&datum) {
                if n < 0 || n > i128::from(max_mask) {
                    let masked = if n < 0 { 0 } else { (n as u64) & max_mask };
                    return enum_set_truncated(ctx, format_mask(masked));
                }
                return Ok(CoercionOutcome::clean(Datum::String(format_mask(n as u64))));
            }

            let s = match &datum {
                Datum::String(s) => s.as_str(),
                Datum::Bytes(b) => match std::str::from_utf8(b) {
                    Ok(s) => s,
                    Err(_) => return enum_set_truncated(ctx, String::new()),
                },
                _ => return enum_set_truncated(ctx, String::new()),
            };
            // MySQL strips trailing spaces from the whole SET string once, NOT
            // from individual comma-separated members before a comma (so 'd,A ,b'
            // rejects 'A ' with Warning 1265 and stores 'b,d').
            let s = s.trim_end_matches(' ');
            if s.is_empty() {
                return Ok(CoercionOutcome::clean(Datum::String(String::new())));
            }
            let mut bits: u64 = 0;
            let mut had_invalid = false;
            for part in s.split(',') {
                if let Some((idx, _)) = members.iter().enumerate().find(|(_, m)| {
                    collation.cmp_str(part, m.trim_end_matches(' ')) == std::cmp::Ordering::Equal
                }) {
                    if idx < 64 {
                        bits |= 1u64 << idx;
                    }
                } else {
                    had_invalid = true;
                }
            }
            let formatted = format_mask(bits);
            if had_invalid {
                enum_set_truncated(ctx, formatted)
            } else {
                Ok(CoercionOutcome::clean(Datum::String(formatted)))
            }
        }
    }
}

/// Coerce and validate `datum` for storage in a column of `(data_type, meta)`.
///
/// `Datum::Null` passes through unchanged (NOT NULL checks run after
/// `AUTO_INCREMENT` and `BEFORE` triggers).
pub fn coerce_for_column(
    datum: Datum,
    data_type: &DataType,
    meta: &ColumnTypeMeta,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    coerce_for_column_with_collation(datum, data_type, meta, CollationId::DEFAULT, ctx)
}

fn coerce_for_column_with_collation(
    datum: Datum,
    data_type: &DataType,
    meta: &ColumnTypeMeta,
    collation: CollationId,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    if datum.is_null() {
        return Ok(CoercionOutcome::clean(Datum::Null));
    }

    match data_type {
        DataType::SmallInt if meta.is_year => coerce_year(datum, ctx),
        DataType::TinyInt
        | DataType::SmallInt
        | DataType::Int
        | DataType::BigInt
        | DataType::BigIntUnsigned => coerce_integer(datum, data_type, meta, ctx),
        DataType::Decimal { precision, scale } => {
            coerce_decimal(datum, *precision, *scale, meta, ctx)
        }
        DataType::Float | DataType::Double => coerce_float(datum, data_type, meta, ctx),
        DataType::Varchar(max_chars) => {
            coerce_string(datum, Some(*max_chars), meta, collation, ctx)
        }
        DataType::Text if meta.text_kind == crate::catalog::TextKind::Time => {
            coerce_time(datum, meta, ctx)
        }
        DataType::Text => coerce_string(datum, None, meta, collation, ctx),
        DataType::Blob => coerce_blob(datum, meta, ctx),
        DataType::Bit(width) => coerce_bit(datum, *width, ctx),
        DataType::Boolean => coerce_boolean(datum, ctx),
        DataType::Timestamp => coerce_timestamp(datum, meta, ctx),
        DataType::Json => coerce_json(datum, ctx),
        DataType::Geometry => Ok(CoercionOutcome::clean(datum)),
    }
}

/// Round `value / 10^scale` half-away-from-zero in exact `i128` arithmetic.
/// Returns `(rounded, had_nonzero_fraction)`.
pub(crate) fn round_decimal_to_i128(value: i128, scale: u8) -> (i128, bool) {
    if scale == 0 {
        return (value, false);
    }
    if scale >= 39 {
        return (0, value != 0);
    }
    let divisor = 10i128.pow(u32::from(scale));
    let half = divisor / 2;
    let q = value / divisor;
    let r = value % divisor;
    let had_frac = r != 0;
    let rounded = if r.abs() >= half {
        if value >= 0 {
            q + 1
        } else {
            q - 1
        }
    } else {
        q
    };
    (rounded, had_frac)
}

/// Parse a string into an integer for column insertion, matching MySQL's
/// integer/decimal/float prefix parsing and distinguishing clean values,
/// trailing-garbage truncation (1265/1366), and invalid strings (1366).
enum ParsedNum {
    Exact(i128),
    /// Parsed leading prefix, but non-whitespace trailing characters remained.
    Truncated(i128),
    /// Exceeded `i128` magnitude; sign is `negative`.
    Overflow {
        negative: bool,
    },
    /// Not a valid numeric prefix at all.
    Invalid,
}

fn parse_string_to_i128(raw: &str) -> ParsedNum {
    let s = raw.trim();
    if s.is_empty() {
        return ParsedNum::Invalid;
    }

    // Fast path: pure signed integer
    if let Ok(v) = s.parse::<i128>() {
        return ParsedNum::Exact(v);
    }

    // Scan MySQL numeric prefix: optional sign, digits, optional `.digits`, optional `e/E[+-]digits`
    let bytes = s.as_bytes();
    let mut i = 0;
    let mut negative = false;
    if bytes[i] == b'-' {
        negative = true;
        i += 1;
    } else if bytes[i] == b'+' {
        i += 1;
    }
    let num_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    let int_end = i;
    let mut has_dot = false;
    if i < bytes.len() && bytes[i] == b'.' {
        has_dot = true;
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    }
    let digit_count = (int_end - num_start) + if has_dot { i - int_end - 1 } else { 0 };
    if digit_count == 0 {
        return ParsedNum::Invalid;
    }
    let mut has_exp = false;
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        let save = i;
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        let exp_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i > exp_start {
            has_exp = true;
        } else {
            i = save;
        }
    }
    let prefix = &s[..i];
    let has_trailing = !s[i..].trim().is_empty();

    // Parse exact decimal when there is no exponent
    if !has_exp {
        let val = if !has_dot {
            match prefix.parse::<i128>() {
                Ok(v) => v,
                Err(_) => return ParsedNum::Overflow { negative },
            }
        } else if let Some((unscaled, scale)) = parse_exact_decimal_prefix(prefix) {
            round_decimal_to_i128(unscaled, scale).0
        } else {
            // Too many digits for i128: fall back to f64
            match prefix.parse::<f64>() {
                Ok(f) if f.is_finite() => {
                    let r = f.round();
                    if r < i128::MIN as f64 || r > i128::MAX as f64 {
                        return ParsedNum::Overflow { negative: r < 0.0 };
                    }
                    r as i128
                }
                _ => return ParsedNum::Overflow { negative },
            }
        };
        return if has_trailing {
            ParsedNum::Truncated(val)
        } else {
            ParsedNum::Exact(val)
        };
    }

    // Scientific notation via f64
    match prefix.parse::<f64>() {
        Ok(f) if f.is_finite() => {
            let r = f.round();
            if r < i128::MIN as f64 || r > i128::MAX as f64 {
                ParsedNum::Overflow { negative: r < 0.0 }
            } else if has_trailing {
                ParsedNum::Truncated(r as i128)
            } else {
                ParsedNum::Exact(r as i128)
            }
        }
        _ => ParsedNum::Overflow { negative },
    }
}

/// Parse an optional-sign decimal string `[+-]digits[.digits]` into `(unscaled, scale)`
/// if it fits in `i128` without precision loss.
pub(crate) fn parse_exact_decimal_prefix(prefix: &str) -> Option<(i128, u8)> {
    let s = prefix.trim();
    let (negative, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((a, b)) => (a, b),
        None => (rest, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let scale = u8::try_from(frac_part.len()).ok()?;
    let int_trimmed = int_part.trim_start_matches('0');
    let mut digits = String::with_capacity(int_trimmed.len() + frac_part.len() + 1);
    if negative {
        digits.push('-');
    }
    digits.push_str(int_trimmed);
    digits.push_str(frac_part);
    let digit_body = digits.strip_prefix('-').unwrap_or(&digits);
    let trimmed_body = digit_body.trim_start_matches('0');
    if trimmed_body.is_empty() {
        return Some((0, scale));
    }
    let unscaled = digits.parse::<i128>().ok()?;
    Some((unscaled, scale))
}

/// Parse an arbitrarily long plain decimal string (`[+-]?(\d+(\.\d*)?|\.\d+)`)
/// directly to the target `scale`, rounding half-away-from-zero when extra
/// fractional digits are discarded.
///
/// Returns `None` if `trimmed` is not a plain decimal string (e.g., scientific
/// notation or trailing non-numeric text), `Some(Err(negative))` if the rounded
/// value overflows `i128` or is negative for an `UNSIGNED` column, and
/// `Some(Ok((unscaled, scale, had_nonzero_trunc)))` on success.
fn parse_long_plain_decimal_to_scale(
    trimmed: &str,
    scale: u8,
    unsigned: bool,
) -> Option<Result<(i128, u8, bool), bool>> {
    let (negative, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r)
    } else {
        (false, trimmed)
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((a, b)) => (a, b),
        None => (rest, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let int_trimmed = int_part.trim_start_matches('0');
    let any_nonzero = !int_trimmed.is_empty() || frac_part.bytes().any(|b| b != b'0');
    if !any_nonzero {
        return Some(Ok((0, scale, false)));
    }
    if unsigned && negative {
        return Some(Err(true));
    }

    let scale_usize = usize::from(scale);
    let kept_len = frac_part.len().min(scale_usize);
    let dropped = &frac_part[kept_len..];
    let had_nonzero_trunc = dropped.bytes().any(|b| b != b'0');
    let round_up = dropped.as_bytes().first().is_some_and(|&b| b >= b'5');

    let mut digits = Vec::with_capacity(int_trimmed.len() + scale_usize + 1);
    digits.extend_from_slice(int_trimmed.as_bytes());
    digits.extend_from_slice(&frac_part.as_bytes()[..kept_len]);
    digits.resize(int_trimmed.len() + scale_usize, b'0');

    if round_up {
        let mut carry = true;
        for d in digits.iter_mut().rev() {
            if *d < b'9' {
                *d += 1;
                carry = false;
                break;
            }
            *d = b'0';
        }
        if carry {
            digits.insert(0, b'1');
        }
    }

    let Some(start) = digits.iter().position(|&b| b != b'0') else {
        return Some(Ok((0, scale, had_nonzero_trunc)));
    };
    let sig = &digits[start..];
    let mut num_str = String::with_capacity(sig.len() + usize::from(negative));
    if negative {
        num_str.push('-');
    }
    for &b in sig {
        num_str.push(b as char);
    }
    match num_str.parse::<i128>() {
        Ok(v) => Some(Ok((v, scale, had_nonzero_trunc))),
        Err(_) => Some(Err(negative)),
    }
}

/// Extract the leading decimal prefix (`[+-]?(\d+(\.\d*)?|\.\d+)`) from a
/// string that has trailing non-numeric characters (e.g. `"12.34abc"` -> `"12.34"`).
fn extract_leading_decimal_prefix(s: &str) -> Option<(i128, u8)> {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
        i += 1;
    }
    let start_digits = i;
    let mut has_digits = false;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        has_digits = true;
        i += 1;
    }
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            has_digits = true;
            i += 1;
        }
    }
    if !has_digits || i <= start_digits {
        return None;
    }
    parse_exact_decimal_prefix(&s[..i])
}

/// True if `trimmed` is a finite decimal/scientific numeric string (rejecting
/// Rust's `f64::from_str` spellings `"nan"`, `"inf"`, `"-inf"`, `"infinity"`).
enum SciDecimalParse {
    Value(f64),
    Overflow { negative: bool },
    Underflow { negative: bool },
    Invalid,
}

/// Parse a scientific-notation decimal string (`[+-]mantissa[eE][+-]exp`),
/// matching MySQL's `string2decimal` exponent bounds (`u64` positive / `i64` negative).
fn parse_sci_decimal_str(trimmed: &str) -> Option<SciDecimalParse> {
    let e_pos = trimmed.find(['e', 'E'])?;
    let mant_str = &trimmed[..e_pos];
    let exp_str = &trimmed[e_pos + 1..];
    if mant_str.is_empty() || exp_str.is_empty() {
        return None;
    }
    let mant_f = parse_finite_f64_strict(mant_str)?;
    let (exp_neg, exp_digits) = if let Some(rest) = exp_str.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = exp_str.strip_prefix('+') {
        (false, rest)
    } else {
        (false, exp_str)
    };
    if exp_digits.is_empty() || !exp_digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // MySQL rejects positive exponents > u64::MAX and negative exponents < i64::MIN
    // (1366 Incorrect decimal value).
    if exp_neg {
        if exp_str.parse::<i64>().is_err() {
            return Some(SciDecimalParse::Invalid);
        }
    } else if exp_digits.parse::<u64>().is_err() {
        return Some(SciDecimalParse::Invalid);
    }
    if mant_f == 0.0 {
        return Some(SciDecimalParse::Value(0.0));
    }
    let neg = mant_f.is_sign_negative();
    let val = parse_finite_f64_strict(trimmed).unwrap_or(if exp_neg {
        0.0
    } else if neg {
        f64::NEG_INFINITY
    } else {
        f64::INFINITY
    });
    if !val.is_finite() {
        Some(SciDecimalParse::Overflow { negative: neg })
    } else if val == 0.0 {
        Some(SciDecimalParse::Underflow { negative: neg })
    } else {
        Some(SciDecimalParse::Value(val))
    }
}

fn parse_finite_f64_strict(trimmed: &str) -> Option<f64> {
    let first = trimmed.as_bytes().first().copied()?;
    if !matches!(first, b'0'..=b'9' | b'+' | b'-' | b'.') {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.contains("inf") || lower.contains("nan") {
        return None;
    }
    trimmed.parse::<f64>().ok()
}

fn make_int_datum(val: i128, data_type: &DataType, meta: &ColumnTypeMeta) -> Datum {
    match data_type {
        DataType::BigIntUnsigned => Datum::UnsignedInt(val as u64),
        DataType::BigInt if meta.unsigned => Datum::UnsignedInt(val as u64),
        _ => Datum::Int(val as i64),
    }
}

fn coerce_integer(
    datum: Datum,
    data_type: &DataType,
    meta: &ColumnTypeMeta,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    let (min, max) = meta
        .int_bounds(data_type)
        .unwrap_or((i64::MIN as i128, i64::MAX as i128));
    let mut diags: Vec<DiagnosticCondition> = Vec::new();

    let raw_val: i128 = match datum {
        Datum::Int(i) => i128::from(i),
        Datum::UnsignedInt(u) => i128::from(u),
        Datum::Bool(b) => i128::from(b),
        Datum::Decimal { value, scale } => round_decimal_to_i128(value, scale).0,
        Datum::Float(f) => {
            if !f.is_finite() {
                if ctx.is_strict() {
                    return Err(ExecutorError::mysql(
                        1264,
                        "22003",
                        format!(
                            "Out of range value for column '{}' at row {}",
                            ctx.col_name, ctx.row_num
                        ),
                    ));
                }
                let clamped = if f.is_nan() {
                    0
                } else if f.is_sign_negative() {
                    min
                } else {
                    max
                };
                return Ok(CoercionOutcome::with_diag(
                    make_int_datum(clamped, data_type, meta),
                    DiagnosticLevel::Warning,
                    1264,
                    format!(
                        "Out of range value for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                ));
            }
            let r = f.round();
            if r < min as f64 {
                i128::MIN
            } else if r > max as f64 {
                i128::MAX
            } else {
                r as i128
            }
        }
        Datum::Bit { value, .. } => i128::from(value),
        Datum::Bytes(b) => {
            if b.len() > 8 && b[..b.len() - 8].iter().any(|&x| x != 0) {
                i128::MAX
            } else {
                let mut v = 0u64;
                for &byte in b.iter().skip(b.len().saturating_sub(8)) {
                    v = (v << 8) | u64::from(byte);
                }
                i128::from(v)
            }
        }
        Datum::String(ref s) => match parse_string_to_i128(s) {
            ParsedNum::Exact(v) => v,
            ParsedNum::Truncated(v) => {
                let msg = format!(
                    "Incorrect integer value: '{}' for column '{}' at row {}",
                    s, ctx.col_name, ctx.row_num
                );
                if ctx.is_strict() {
                    return Err(ExecutorError::mysql(1366, "HY000", msg));
                }
                diags.push(DiagnosticCondition {
                    level: DiagnosticLevel::Warning,
                    code: 1265,
                    sqlstate: "01000".to_string(),
                    message: format!(
                        "Data truncated for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                });
                v
            }
            ParsedNum::Overflow { negative } => {
                if negative {
                    i128::MIN
                } else {
                    i128::MAX
                }
            }
            ParsedNum::Invalid => {
                let msg = format!(
                    "Incorrect integer value: '{}' for column '{}' at row {}",
                    s, ctx.col_name, ctx.row_num
                );
                if ctx.is_strict() {
                    return Err(ExecutorError::mysql(1366, "HY000", msg));
                }
                return Ok(CoercionOutcome::with_diag(
                    make_int_datum(0i128.clamp(min, max), data_type, meta),
                    DiagnosticLevel::Warning,
                    1366,
                    msg,
                ));
            }
        },
        Datum::Timestamp(ts) => i128::from(ts),
        Datum::Json(ref j) => {
            let invalid_json_cast = || -> ExecutorResult<CoercionOutcome> {
                let msg = format!(
                    "Invalid JSON value for CAST to INTEGER from column {} at row {}",
                    ctx.col_name, ctx.row_num
                );
                if ctx.is_strict() {
                    return Err(ExecutorError::mysql(3156, "22018", msg));
                }
                Ok(CoercionOutcome::with_diag(
                    make_int_datum(0i128.clamp(min, max), data_type, meta),
                    DiagnosticLevel::Warning,
                    3156,
                    msg,
                ))
            };
            match j {
                serde_json::Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        i128::from(i)
                    } else if let Some(u) = n.as_u64() {
                        i128::from(u)
                    } else if let Some(f) = n.as_f64() {
                        f.round() as i128
                    } else {
                        0
                    }
                }
                serde_json::Value::Bool(b) => i128::from(*b),
                serde_json::Value::String(s) => {
                    let trimmed = s.trim();
                    if let Ok(i) = trimmed.parse::<i128>() {
                        i
                    } else if let Ok(f) = trimmed.parse::<f64>() {
                        if f.is_finite() {
                            f.round() as i128
                        } else {
                            return invalid_json_cast();
                        }
                    } else {
                        return invalid_json_cast();
                    }
                }
                _ => return invalid_json_cast(),
            }
        }
        Datum::Geometry(_) | Datum::Null => 0,
    };

    if raw_val < min || raw_val > max {
        let msg = format!(
            "Out of range value for column '{}' at row {}",
            ctx.col_name, ctx.row_num
        );
        if ctx.is_strict() {
            return Err(ExecutorError::mysql(1264, "22003", msg));
        }
        let clamped = raw_val.clamp(min, max);
        diags.push(DiagnosticCondition {
            level: DiagnosticLevel::Warning,
            code: 1264,
            sqlstate: "01000".to_string(),
            message: msg,
        });
        return Ok(CoercionOutcome {
            value: make_int_datum(clamped, data_type, meta),
            diagnostics: diags,
        });
    }

    Ok(CoercionOutcome {
        value: make_int_datum(raw_val, data_type, meta),
        diagnostics: diags,
    })
}

fn coerce_year(datum: Datum, ctx: CoerceContext<'_>) -> ExecutorResult<CoercionOutcome> {
    let invalid = |ctx: CoerceContext<'_>| -> ExecutorResult<CoercionOutcome> {
        let msg = format!(
            "Out of range value for column '{}' at row {}",
            ctx.col_name, ctx.row_num
        );
        if ctx.is_strict() {
            Err(ExecutorError::mysql(1264, "22003", msg))
        } else {
            Ok(CoercionOutcome::with_diag(
                Datum::Int(0),
                DiagnosticLevel::Warning,
                1264,
                msg,
            ))
        }
    };

    let year_opt: Option<i64> = match datum {
        Datum::Int(i) => match i {
            0 => Some(0),
            1..=69 => Some(2000 + i),
            70..=99 => Some(1900 + i),
            1901..=2155 => Some(i),
            _ => None,
        },
        Datum::UnsignedInt(u) => match u {
            0 => Some(0),
            1..=69 => Some(2000 + u as i64),
            70..=99 => Some(1900 + u as i64),
            1901..=2155 => Some(u as i64),
            _ => None,
        },
        Datum::Decimal { value, scale } => {
            let v = round_decimal_to_i128(value, scale).0;
            match v {
                0 => Some(0),
                1..=69 => Some(2000 + v as i64),
                70..=99 => Some(1900 + v as i64),
                1901..=2155 => Some(v as i64),
                _ => None,
            }
        }
        Datum::Float(f) if f.is_finite() => {
            let v = f.round() as i64;
            match v {
                0 => Some(0),
                1..=69 => Some(2000 + v),
                70..=99 => Some(1900 + v),
                1901..=2155 => Some(v),
                _ => None,
            }
        }
        Datum::String(ref s) => {
            let trimmed = s.trim();
            if trimmed == "0000" {
                Some(0)
            } else if !trimmed.is_empty()
                && trimmed.len() <= 3
                && trimmed.bytes().all(|b| b == b'0')
            {
                // MySQL YEAR: string '0', '00', or '000' converts to 2000; numeric 0 stays 0.
                Some(2000)
            } else if let Ok(v) = trimmed.parse::<i64>() {
                match v {
                    1..=69 if trimmed.len() <= 2 => Some(2000 + v),
                    70..=99 if trimmed.len() <= 2 => Some(1900 + v),
                    1901..=2155 => Some(v),
                    _ => None,
                }
            } else if let Some(norm) = normalize_mysql_temporal(
                trimmed,
                SqlMode::from_bits_truncate(0),
                crate::catalog::TemporalKind::Date,
            ) {
                norm[0..4]
                    .parse::<i64>()
                    .ok()
                    .filter(|&y| y == 0 || (1901..=2155).contains(&y))
            } else {
                // Non-numeric strings like '' or 'abcd' emit Warning/Error 1366
                // (`Incorrect integer value`) rather than 1264 (`Out of range`).
                let msg = format!(
                    "Incorrect integer value: '{}' for column '{}' at row {}",
                    s, ctx.col_name, ctx.row_num
                );
                if ctx.is_strict() {
                    return Err(ExecutorError::mysql(1366, "HY000", msg));
                }
                return Ok(CoercionOutcome::with_diag(
                    Datum::Int(0),
                    DiagnosticLevel::Warning,
                    1366,
                    msg,
                ));
            }
        }
        Datum::Timestamp(ms) => {
            let secs = ms.div_euclid(1000);
            let days = secs.div_euclid(86400);
            let (y, _, _) = days_to_ymd_year(days);
            if y == 0 || (1901..=2155).contains(&y) {
                Some(y)
            } else {
                None
            }
        }
        Datum::Bool(b) => Some(if b { 2001 } else { 0 }),
        _ => None,
    };

    match year_opt {
        Some(y) => Ok(CoercionOutcome::clean(Datum::Int(y))),
        None => invalid(ctx),
    }
}

/// Rescale `(value, src_scale)` to `target_scale`, checking `precision` and `unsigned`.
fn coerce_decimal(
    datum: Datum,
    precision: u8,
    scale: u8,
    meta: &ColumnTypeMeta,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    let max_unscaled: i128 = if precision == 0 {
        0
    } else if precision <= 38 {
        10i128.pow(u32::from(precision)) - 1
    } else {
        i128::MAX
    };
    let min_unscaled: i128 = if meta.unsigned { 0 } else { -max_unscaled };
    let mut diags: Vec<DiagnosticCondition> = Vec::new();

    // Parse source into `(unscaled, src_scale)` or handle overflow directly.
    let parsed: Result<(i128, u8), bool> = match datum {
        Datum::Decimal { value, scale: s } => Ok((value, s)),
        Datum::Int(i) => Ok((i128::from(i), 0)),
        Datum::UnsignedInt(u) => Ok((i128::from(u), 0)),
        Datum::Bool(b) => Ok((i128::from(b), 0)),
        Datum::Bit { value, .. } => Ok((i128::from(value), 0)),
        Datum::Bytes(b) => {
            let mut v = 0u64;
            for &byte in b.iter().skip(b.len().saturating_sub(8)) {
                v = (v << 8) | u64::from(byte);
            }
            Ok((i128::from(v), 0))
        }
        Datum::Float(f) => {
            if f.is_nan() {
                if ctx.is_strict() {
                    return Err(ExecutorError::mysql(
                        1264,
                        "22003",
                        format!(
                            "Out of range value for column '{}' at row {}",
                            ctx.col_name, ctx.row_num
                        ),
                    ));
                }
                return Ok(CoercionOutcome::with_diag(
                    Datum::Decimal { value: 0, scale },
                    DiagnosticLevel::Warning,
                    1264,
                    format!(
                        "Out of range value for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                ));
            }
            if !f.is_finite() {
                Err(f.is_sign_negative())
            } else {
                let factor = 10f64.powi(i32::from(scale));
                let scaled = (f * factor).round();
                if !scaled.is_finite() || scaled < min_unscaled as f64 {
                    Err(true)
                } else if scaled >= (i128::MAX as f64) || scaled > max_unscaled as f64 {
                    Err(false)
                } else {
                    Ok((scaled as i128, scale))
                }
            }
        }
        Datum::String(ref s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                let msg = format!(
                    "Incorrect decimal value: '{}' for column '{}' at row {}",
                    s, ctx.col_name, ctx.row_num
                );
                if ctx.is_strict() {
                    return Err(ExecutorError::mysql(1366, "HY000", msg));
                }
                return Ok(CoercionOutcome::with_diag(
                    Datum::Decimal { value: 0, scale },
                    DiagnosticLevel::Warning,
                    1366,
                    msg,
                ));
            }
            if let Some((u, sc)) = parse_exact_decimal_prefix(trimmed) {
                Ok((u, sc))
            } else if let Some(long_res) =
                parse_long_plain_decimal_to_scale(trimmed, scale, meta.unsigned)
            {
                match long_res {
                    Ok((u, sc, had_trunc)) => {
                        if had_trunc && u >= min_unscaled && u <= max_unscaled {
                            diags.push(DiagnosticCondition {
                                level: DiagnosticLevel::Note,
                                code: 1265,
                                sqlstate: "01000".to_string(),
                                message: format!(
                                    "Data truncated for column '{}' at row {}",
                                    ctx.col_name, ctx.row_num
                                ),
                            });
                        }
                        Ok((u, sc))
                    }
                    Err(neg) => Err(neg),
                }
            } else if let Some(sci_res) = parse_sci_decimal_str(trimmed) {
                match sci_res {
                    SciDecimalParse::Invalid => {
                        let msg = format!(
                            "Incorrect decimal value: '{}' for column '{}' at row {}",
                            s, ctx.col_name, ctx.row_num
                        );
                        if ctx.is_strict() {
                            return Err(ExecutorError::mysql(1366, "HY000", msg));
                        }
                        return Ok(CoercionOutcome::with_diag(
                            Datum::Decimal { value: 0, scale },
                            DiagnosticLevel::Warning,
                            1366,
                            msg,
                        ));
                    }
                    SciDecimalParse::Overflow { negative } => Err(negative),
                    SciDecimalParse::Underflow { negative } => {
                        if meta.unsigned && negative {
                            Err(true)
                        } else {
                            diags.push(DiagnosticCondition {
                                level: DiagnosticLevel::Note,
                                code: 1265,
                                sqlstate: "01000".to_string(),
                                message: format!(
                                    "Data truncated for column '{}' at row {}",
                                    ctx.col_name, ctx.row_num
                                ),
                            });
                            Ok((0, scale))
                        }
                    }
                    SciDecimalParse::Value(f) => {
                        if !f.is_finite() {
                            Err(f.is_sign_negative())
                        } else if meta.unsigned && f < 0.0 {
                            Err(true)
                        } else {
                            let factor = 10f64.powi(i32::from(scale));
                            let scaled = (f * factor).round();
                            if !scaled.is_finite() || scaled < min_unscaled as f64 {
                                Err(true)
                            } else if scaled >= (i128::MAX as f64) || scaled > max_unscaled as f64 {
                                Err(false)
                            } else {
                                if f != 0.0 && scaled == 0.0 {
                                    diags.push(DiagnosticCondition {
                                        level: DiagnosticLevel::Note,
                                        code: 1265,
                                        sqlstate: "01000".to_string(),
                                        message: format!(
                                            "Data truncated for column '{}' at row {}",
                                            ctx.col_name, ctx.row_num
                                        ),
                                    });
                                }
                                Ok((scaled as i128, scale))
                            }
                        }
                    }
                }
            } else if let Some((u, sc)) = extract_leading_decimal_prefix(trimmed) {
                let msg = format!(
                    "Incorrect decimal value: '{}' for column '{}' at row {}",
                    s, ctx.col_name, ctx.row_num
                );
                if ctx.is_strict() {
                    return Err(ExecutorError::mysql(1366, "HY000", msg));
                }
                diags.push(DiagnosticCondition {
                    level: DiagnosticLevel::Note,
                    code: 1265,
                    sqlstate: "01000".to_string(),
                    message: format!(
                        "Data truncated for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                });
                Ok((u, sc))
            } else {
                // Check leading numeric prefix (handles integer overflow too)
                match parse_string_to_i128(trimmed) {
                    ParsedNum::Exact(v) => Ok((v, 0)),
                    ParsedNum::Truncated(v) => {
                        let msg = format!(
                            "Incorrect decimal value: '{}' for column '{}' at row {}",
                            s, ctx.col_name, ctx.row_num
                        );
                        if ctx.is_strict() {
                            return Err(ExecutorError::mysql(1366, "HY000", msg));
                        }
                        diags.push(DiagnosticCondition {
                            level: DiagnosticLevel::Note,
                            code: 1265,
                            sqlstate: "01000".to_string(),
                            message: format!(
                                "Data truncated for column '{}' at row {}",
                                ctx.col_name, ctx.row_num
                            ),
                        });
                        Ok((v, 0))
                    }
                    ParsedNum::Overflow { negative } => Err(negative),
                    ParsedNum::Invalid => {
                        let msg = format!(
                            "Incorrect decimal value: '{}' for column '{}' at row {}",
                            s, ctx.col_name, ctx.row_num
                        );
                        if ctx.is_strict() {
                            return Err(ExecutorError::mysql(1366, "HY000", msg));
                        }
                        return Ok(CoercionOutcome::with_diag(
                            Datum::Decimal { value: 0, scale },
                            DiagnosticLevel::Warning,
                            1366,
                            msg,
                        ));
                    }
                }
            }
        }
        _ => Ok((0, 0)),
    };

    let rescaled: Result<(i128, u8), bool> = match parsed {
        Err(neg) => Err(neg),
        Ok((val, src_scale)) => {
            if src_scale == scale {
                Ok((val, scale))
            } else if src_scale < scale {
                let diff = u32::from(scale - src_scale);
                match 10i128.checked_pow(diff).and_then(|f| val.checked_mul(f)) {
                    Some(v) => Ok((v, scale)),
                    None if precision > 38 => {
                        // High-precision DECIMAL(p, s) (p > 38, e.g. DECIMAL(60,30)):
                        // `val` may genuinely fit within `p - s` integer digits while
                        // padding all `scale - src_scale` trailing zeros overflows i128.
                        let int_digits = precision.saturating_sub(scale);
                        let int_part = if src_scale == 0 {
                            val
                        } else if let Some(div) = 10i128.checked_pow(u32::from(src_scale)) {
                            val / div
                        } else {
                            0
                        };
                        let fits_int = if meta.unsigned && val < 0 {
                            false
                        } else if int_digits >= 38 {
                            true
                        } else {
                            int_part.unsigned_abs() < 10u128.pow(u32::from(int_digits))
                        };
                        if !fits_int {
                            Err(val < 0)
                        } else {
                            // Scale up as far as fits in i128 without overflowing.
                            let mut cur_val = val;
                            let mut cur_scale = src_scale;
                            while cur_scale < scale {
                                if let Some(next) = cur_val.checked_mul(10) {
                                    cur_val = next;
                                    cur_scale += 1;
                                } else {
                                    break;
                                }
                            }
                            Ok((cur_val, cur_scale))
                        }
                    }
                    None => Err(val < 0),
                }
            } else {
                if meta.unsigned && val < 0 {
                    Err(true)
                } else {
                    let diff = src_scale - scale;
                    let (rounded, had_frac) = round_decimal_to_i128(val, diff);
                    if had_frac && rounded >= min_unscaled && rounded <= max_unscaled {
                        // MySQL 8.0: fractional truncation of DECIMAL produces Note 1265
                        // only when the rounded value is in range (out-of-range emits only 1264).
                        diags.push(DiagnosticCondition {
                            level: DiagnosticLevel::Note,
                            code: 1265,
                            sqlstate: "01000".to_string(),
                            message: format!(
                                "Data truncated for column '{}' at row {}",
                                ctx.col_name, ctx.row_num
                            ),
                        });
                    }
                    Ok((rounded, scale))
                }
            }
        }
    };

    match rescaled {
        Ok((v, eff_scale))
            if (eff_scale == scale && v >= min_unscaled && v <= max_unscaled)
                || (eff_scale < scale && (!meta.unsigned || v >= 0)) =>
        {
            Ok(CoercionOutcome {
                value: Datum::Decimal {
                    value: v,
                    scale: eff_scale,
                },
                diagnostics: diags,
            })
        }
        Ok((v, _)) => {
            let msg = format!(
                "Out of range value for column '{}' at row {}",
                ctx.col_name, ctx.row_num
            );
            if ctx.is_strict() {
                return Err(ExecutorError::mysql(1264, "22003", msg));
            }
            let clamped = v.clamp(min_unscaled, max_unscaled);
            diags.push(DiagnosticCondition {
                level: DiagnosticLevel::Warning,
                code: 1264,
                sqlstate: "01000".to_string(),
                message: msg,
            });
            Ok(CoercionOutcome {
                value: Datum::Decimal {
                    value: clamped,
                    scale,
                },
                diagnostics: diags,
            })
        }
        Err(negative) => {
            let msg = format!(
                "Out of range value for column '{}' at row {}",
                ctx.col_name, ctx.row_num
            );
            if ctx.is_strict() {
                return Err(ExecutorError::mysql(1264, "22003", msg));
            }
            let clamped = if negative { min_unscaled } else { max_unscaled };
            diags.push(DiagnosticCondition {
                level: DiagnosticLevel::Warning,
                code: 1264,
                sqlstate: "01000".to_string(),
                message: msg,
            });
            Ok(CoercionOutcome {
                value: Datum::Decimal {
                    value: clamped,
                    scale,
                },
                diagnostics: diags,
            })
        }
    }
}

fn coerce_float(
    datum: Datum,
    data_type: &DataType,
    meta: &ColumnTypeMeta,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    let mut diags = Vec::new();
    let val: f64 = match datum {
        Datum::Float(f) => f,
        Datum::Int(i) => i as f64,
        Datum::UnsignedInt(u) => u as f64,
        Datum::Bool(b) => {
            if b {
                1.0
            } else {
                0.0
            }
        }
        Datum::Decimal { value, scale } => value as f64 / 10f64.powi(i32::from(scale)),
        Datum::Bit { value, .. } => value as f64,
        Datum::String(ref s) => {
            let trimmed = s.trim();
            if let Some(f) = parse_finite_f64_strict(trimmed) {
                f
            } else if let Some((f, has_trailing)) = parse_leading_f64(trimmed) {
                if has_trailing {
                    let msg = format!(
                        "Data truncated for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    );
                    if ctx.is_strict() {
                        return Err(ExecutorError::mysql(1265, "01000", msg));
                    }
                    diags.push(DiagnosticCondition {
                        level: DiagnosticLevel::Warning,
                        code: 1265,
                        sqlstate: "01000".to_string(),
                        message: msg,
                    });
                }
                f
            } else {
                if ctx.is_strict() {
                    return Err(ExecutorError::mysql(
                        1366,
                        "HY000",
                        format!(
                            "Incorrect double value: '{}' for column '{}' at row {}",
                            s, ctx.col_name, ctx.row_num
                        ),
                    ));
                }
                diags.push(DiagnosticCondition {
                    level: DiagnosticLevel::Warning,
                    code: 1265,
                    sqlstate: "01000".to_string(),
                    message: format!(
                        "Data truncated for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                });
                0.0
            }
        }
        _ => 0.0,
    };

    let type_max = match data_type {
        DataType::Float => f32::MAX as f64,
        _ => f64::MAX,
    };
    let (limit, max_abs) = match (meta.display_width, meta.float_scale) {
        (Some(m), Some(d)) if m >= d => {
            let int_digits = i32::from(m - d);
            let lim = 10f64.powi(int_digits);
            let max_v = (lim - 10f64.powi(-i32::from(d))).min(type_max);
            (Some(lim), max_v)
        }
        _ => (None, type_max),
    };
    let effective_val = if let Some(d) = meta.float_scale {
        let scale = 10f64.powi(i32::from(d));
        (val * scale).round_ties_even() / scale
    } else {
        val
    };
    let out_of_range = !val.is_finite()
        || !effective_val.is_finite()
        || (meta.unsigned && val < 0.0)
        || match limit {
            Some(lim) => val.abs() >= lim || effective_val.abs() >= lim,
            None => val.abs() > max_abs,
        };
    if out_of_range {
        let msg = format!(
            "Out of range value for column '{}' at row {}",
            ctx.col_name, ctx.row_num
        );
        if ctx.is_strict() {
            return Err(ExecutorError::mysql(1264, "22003", msg));
        }
        let mut clamped = if val.is_nan() || (meta.unsigned && val < 0.0) {
            0.0
        } else if val.is_sign_negative() {
            -max_abs
        } else {
            max_abs
        };
        if matches!(data_type, DataType::Float) {
            clamped = (clamped as f32) as f64;
        }
        if clamped == 0.0 {
            clamped = 0.0;
        }
        diags.push(DiagnosticCondition {
            level: DiagnosticLevel::Warning,
            code: 1264,
            sqlstate: "01000".to_string(),
            message: msg,
        });
        return Ok(CoercionOutcome {
            value: Datum::Float(clamped),
            diagnostics: diags,
        });
    }

    let mut stored = if matches!(data_type, DataType::Float) {
        (effective_val as f32) as f64
    } else {
        effective_val
    };
    if stored == 0.0 {
        stored = 0.0;
    }

    Ok(CoercionOutcome {
        value: Datum::Float(stored),
        diagnostics: diags,
    })
}

/// Parse a leading floating-point prefix from a trimmed string (MySQL `strtod` semantics).
/// Returns `Some((value, has_trailing_non_whitespace))` when at least one digit was parsed.
fn parse_leading_f64(trimmed: &str) -> Option<(f64, bool)> {
    let bytes = trimmed.as_bytes();
    let mut i = 0;
    if i < bytes.len() && matches!(bytes[i], b'+' | b'-') {
        i += 1;
    }
    let mut saw_digit = false;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        saw_digit = true;
        i += 1;
    }
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            saw_digit = true;
            i += 1;
        }
    }
    if !saw_digit {
        return None;
    }
    if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
        let exp_start = i;
        i += 1;
        if i < bytes.len() && matches!(bytes[i], b'+' | b'-') {
            i += 1;
        }
        let digit_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == digit_start {
            i = exp_start;
        }
    }
    let prefix = &trimmed[..i];
    let val = prefix.parse::<f64>().ok()?;
    let has_trailing = !trimmed[i..].trim().is_empty();
    Some((val, has_trailing))
}

fn is_single_byte_charset(cs: crate::collation::CharsetId) -> bool {
    use crate::collation::CharsetId;
    matches!(
        cs,
        CharsetId::Latin1
            | CharsetId::Latin2
            | CharsetId::Latin5
            | CharsetId::Ascii
            | CharsetId::Koi8r
            | CharsetId::Cp1250
            | CharsetId::Cp1251
            | CharsetId::Cp866
    )
}

fn coerce_string(
    datum: Datum,
    max_chars: Option<u32>,
    meta: &ColumnTypeMeta,
    collation: CollationId,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    let mut s = match datum {
        Datum::String(s) => s,
        Datum::Bytes(b) if is_single_byte_charset(collation.charset()) => {
            b.into_iter().map(char::from).collect()
        }
        Datum::Bytes(b) if collation.charset() == crate::collation::CharsetId::Cp932 => {
            encoding_rs::SHIFT_JIS
                .decode_without_bom_handling(&b)
                .0
                .into_owned()
        }
        Datum::Bytes(b) => String::from_utf8_lossy(&b).into_owned(),
        Datum::Bool(b) => if b { "1" } else { "0" }.to_string(),
        other => other.to_display_string(),
    };

    if let Some(limit) = max_chars {
        let limit = limit as usize;
        let char_count = s.chars().count();
        if char_count > limit {
            let truncated: String = s.chars().take(limit).collect();
            let overflow_tail = &s[truncated.len()..];
            // MySQL 8.0: excess trailing spaces are truncated with Note/Warning 1265
            // even in strict mode; non-space overflow errors with 1406 in strict mode.
            let only_spaces = overflow_tail.chars().all(|c| c == ' ');
            if !only_spaces && ctx.is_strict() {
                return Err(ExecutorError::mysql(
                    1406,
                    "22001",
                    format!(
                        "Data too long for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                ));
            }
            let level = if only_spaces {
                DiagnosticLevel::Note
            } else {
                DiagnosticLevel::Warning
            };
            let final_val =
                if meta.fixed_char && !ctx.sql_mode.contains(SqlMode::PAD_CHAR_TO_FULL_LENGTH) {
                    truncated.trim_end_matches(' ').to_string()
                } else {
                    truncated
                };
            return Ok(CoercionOutcome::with_diag(
                Datum::String(final_val),
                level,
                1265,
                format!(
                    "Data truncated for column '{}' at row {}",
                    ctx.col_name, ctx.row_num
                ),
            ));
        }
    }

    if meta.fixed_char && !ctx.sql_mode.contains(SqlMode::PAD_CHAR_TO_FULL_LENGTH) {
        let trimmed_len = s.trim_end_matches(' ').len();
        s.truncate(trimmed_len);
    }

    Ok(CoercionOutcome::clean(Datum::String(s)))
}

fn coerce_blob(
    datum: Datum,
    meta: &ColumnTypeMeta,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    let mut bytes = match datum {
        Datum::Bytes(b) => b,
        Datum::String(s) => s.into_bytes(),
        other => other.to_display_string().into_bytes(),
    };

    if let Some(max_bytes) = meta.binary_len {
        let limit = max_bytes as usize;
        if bytes.len() > limit {
            if ctx.is_strict() {
                return Err(ExecutorError::mysql(
                    1406,
                    "22001",
                    format!(
                        "Data too long for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                ));
            }
            bytes.truncate(limit);
            return Ok(CoercionOutcome::with_diag(
                Datum::Bytes(bytes),
                DiagnosticLevel::Warning,
                1265,
                format!(
                    "Data truncated for column '{}' at row {}",
                    ctx.col_name, ctx.row_num
                ),
            ));
        }
        if meta.fixed_binary && bytes.len() < limit {
            bytes.resize(limit, 0u8);
        }
    }

    Ok(CoercionOutcome::clean(Datum::Bytes(bytes)))
}

fn coerce_bit(datum: Datum, width: u8, ctx: CoerceContext<'_>) -> ExecutorResult<CoercionOutcome> {
    let mask = if width >= 64 {
        u64::MAX
    } else {
        (1u64 << width) - 1
    };
    let val_opt: Option<u64> = match datum {
        Datum::Bit { value, .. } => (value <= mask).then_some(value),
        Datum::Int(i) => {
            if i < 0 || (i as u64) > mask {
                None
            } else {
                Some(i as u64)
            }
        }
        Datum::UnsignedInt(u) => (u <= mask).then_some(u),
        Datum::Bool(b) => Some(u64::from(b)),
        Datum::Bytes(ref b) => {
            if b.len() > 8 && b[..b.len() - 8].iter().any(|&x| x != 0) {
                None
            } else {
                let mut padded = [0u8; 8];
                let take = b.len().min(8);
                padded[8 - take..].copy_from_slice(&b[b.len() - take..]);
                let v = u64::from_be_bytes(padded);
                (v <= mask).then_some(v)
            }
        }
        Datum::String(ref s) => {
            let b = s.as_bytes();
            if b.len() > 8 && b[..b.len() - 8].iter().any(|&x| x != 0) {
                None
            } else {
                let mut padded = [0u8; 8];
                let take = b.len().min(8);
                padded[8 - take..].copy_from_slice(&b[b.len() - take..]);
                let v = u64::from_be_bytes(padded);
                (v <= mask).then_some(v)
            }
        }
        _ => Some(0),
    };

    match val_opt {
        Some(v) => Ok(CoercionOutcome::clean(Datum::Bit { value: v, width })),
        None => {
            if ctx.is_strict() {
                Err(ExecutorError::mysql(
                    1406,
                    "22001",
                    format!(
                        "Data too long for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                ))
            } else {
                Ok(CoercionOutcome::with_diag(
                    Datum::Bit { value: mask, width },
                    DiagnosticLevel::Warning,
                    1264,
                    format!(
                        "Out of range value for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                ))
            }
        }
    }
}

fn coerce_boolean(datum: Datum, ctx: CoerceContext<'_>) -> ExecutorResult<CoercionOutcome> {
    match datum {
        Datum::Bool(b) => Ok(CoercionOutcome::clean(Datum::Bool(b))),
        Datum::Int(i) => Ok(CoercionOutcome::clean(Datum::Bool(i != 0))),
        Datum::UnsignedInt(u) => Ok(CoercionOutcome::clean(Datum::Bool(u != 0))),
        Datum::Decimal { value, .. } => Ok(CoercionOutcome::clean(Datum::Bool(value != 0))),
        Datum::Float(f) => Ok(CoercionOutcome::clean(Datum::Bool(f != 0.0))),
        Datum::String(ref s) => match parse_string_to_i128(s) {
            ParsedNum::Exact(v) => Ok(CoercionOutcome::clean(Datum::Bool(v != 0))),
            ParsedNum::Truncated(v) => {
                if ctx.is_strict() {
                    Err(ExecutorError::mysql(
                        1366,
                        "HY000",
                        format!(
                            "Incorrect integer value: '{}' for column '{}' at row {}",
                            s, ctx.col_name, ctx.row_num
                        ),
                    ))
                } else {
                    Ok(CoercionOutcome::with_diag(
                        Datum::Bool(v != 0),
                        DiagnosticLevel::Warning,
                        1265,
                        format!(
                            "Data truncated for column '{}' at row {}",
                            ctx.col_name, ctx.row_num
                        ),
                    ))
                }
            }
            ParsedNum::Overflow { .. } => Ok(CoercionOutcome::clean(Datum::Bool(true))),
            ParsedNum::Invalid => {
                let msg = format!(
                    "Incorrect integer value: '{}' for column '{}' at row {}",
                    s, ctx.col_name, ctx.row_num
                );
                if ctx.is_strict() {
                    Err(ExecutorError::mysql(1366, "HY000", msg))
                } else {
                    Ok(CoercionOutcome::with_diag(
                        Datum::Bool(false),
                        DiagnosticLevel::Warning,
                        1366,
                        msg,
                    ))
                }
            }
        },
        other => Ok(CoercionOutcome::clean(Datum::Bool(
            other.as_bool().unwrap_or(false),
        ))),
    }
}

fn coerce_json(datum: Datum, ctx: CoerceContext<'_>) -> ExecutorResult<CoercionOutcome> {
    let col_display = ctx.qualified_col_name();
    match datum {
        Datum::Json(v) => {
            super::json::validate_json_key_lengths(&v)?;
            Ok(CoercionOutcome::clean(Datum::Json(v)))
        }
        Datum::String(s) => {
            let v = super::json::parse_json_for_column(&s, &col_display)?;
            Ok(CoercionOutcome::clean(Datum::Json(v)))
        }
        Datum::Bytes(_) | Datum::Geometry(_) => Err(ExecutorError::mysql(
            3144,
            "22032",
            "Cannot create a JSON value from a string with CHARACTER SET 'binary'.",
        )),
        _ => Err(ExecutorError::mysql(
            3140,
            "22032",
            format!(
                "Invalid JSON text: \"not a JSON text, may need CAST\" at position 0 in value for column '{col_display}'."
            ),
        )),
    }
}

fn days_to_ymd_year(days: i64) -> (i64, u32, u32) {
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}

/// MySQL TIME range: `-838:59:59` to `+838:59:59` (`3_020_399` seconds).
const MAX_TIME_SECS: i64 = 838 * 3600 + 59 * 60 + 59;

enum ParsedTime {
    Ok {
        neg: bool,
        total_secs: i64,
        frac_us: u32,
        truncated: bool,
    },
    /// Exceeded `±838:59:59` magnitude — MySQL emits Warning 1264 and clamps.
    OutOfRangeClamp {
        neg: bool,
    },
    /// Syntactically a time/HHMMSS value with `minutes >= 60` or `seconds >= 60`
    /// — MySQL emits Warning 1264 and stores `00:00:00`.
    OutOfRangeZero,
    Invalid,
}

/// Convert a TIME column or comparison literal into signed microseconds for
/// MySQL numeric TIME comparison and sorting.
pub(crate) fn parse_mysql_time_micros(raw: &str) -> Option<i64> {
    match parse_mysql_time_str(raw) {
        ParsedTime::Ok {
            neg,
            total_secs,
            frac_us,
            ..
        } => {
            let mag = total_secs.saturating_mul(1_000_000) + i64::from(frac_us);
            Some(if neg { -mag } else { mag })
        }
        ParsedTime::OutOfRangeClamp { neg } => {
            let mag = MAX_TIME_SECS * 1_000_000;
            Some(if neg { -mag } else { mag })
        }
        ParsedTime::OutOfRangeZero | ParsedTime::Invalid => None,
    }
}

/// Format a datum for `CAST(expr AS TIME[(fsp)])`. Returns `Ok(formatted)` on
/// valid TIME values or `Err(display_str)` when the value is invalid or out of
/// range (caller emits Warning 1292 and returns `NULL`).
pub(crate) fn cast_datum_to_time(datum: &Datum, fsp: u8) -> Result<String, String> {
    let raw_str = match datum {
        Datum::String(s) => s.clone(),
        Datum::Int(n) => n.to_string(),
        Datum::UnsignedInt(u) => u.to_string(),
        Datum::Decimal { value, scale } => crate::executor::datum::format_decimal(*value, *scale),
        Datum::Float(f) if f.is_finite() => {
            if f.abs() >= 1e15 || (*f != 0.0 && f.abs() < 1e-4) {
                format!("{f:e}")
            } else {
                format!("{f}")
            }
        }
        Datum::Timestamp(ms) => {
            let secs = ms.div_euclid(1000);
            let tod = secs.rem_euclid(86400);
            format!("{:02}:{:02}:{:02}", tod / 3600, (tod % 3600) / 60, tod % 60)
        }
        other => other.to_display_string(),
    };
    match parse_mysql_time_str(&raw_str) {
        ParsedTime::Ok {
            neg,
            total_secs,
            frac_us,
            truncated: false,
        } => Ok(format_mysql_time(neg, total_secs, frac_us, fsp.min(6))),
        _ => Err(raw_str),
    }
}

/// Convert a comparison operand against a `YEAR` column using MySQL's 2-digit
/// year expansion rules (`1..=69 -> 2000+v`, `70..=99 -> 1900+v`,
/// `'0'`/`'00' -> 2000`, numeric `0 -> 0`).
pub(crate) fn coerce_year_cmp_datum(d: &Datum) -> Datum {
    match d {
        Datum::Null => Datum::Null,
        Datum::Int(i) => match *i {
            1..=69 => Datum::Int(2000 + i),
            70..=99 => Datum::Int(1900 + i),
            _ => Datum::Int(*i),
        },
        Datum::UnsignedInt(u) => match *u {
            1..=69 => Datum::Int(2000 + *u as i64),
            70..=99 => Datum::Int(1900 + *u as i64),
            _ => Datum::UnsignedInt(*u),
        },
        Datum::Decimal { value, scale } => {
            let v = round_decimal_to_i128(*value, *scale).0;
            if *scale == 0 {
                match v {
                    1..=69 => Datum::Int(2000 + v as i64),
                    70..=99 => Datum::Int(1900 + v as i64),
                    _ => d.clone(),
                }
            } else {
                d.clone()
            }
        }
        Datum::String(s) => {
            let t = s.trim();
            if t == "0" || t == "00" {
                Datum::Int(2000)
            } else if t == "0000" {
                Datum::Int(0)
            } else if let Ok(v) = t.parse::<i64>() {
                match v {
                    1..=69 if t.len() <= 2 => Datum::Int(2000 + v),
                    70..=99 if t.len() <= 2 => Datum::Int(1900 + v),
                    _ => Datum::Int(v),
                }
            } else {
                d.clone()
            }
        }
        other => other.clone(),
    }
}

fn format_mysql_time(neg: bool, total_secs: i64, frac_us: u32, fsp: u8) -> String {
    let mut secs = total_secs;
    let mut rounded_frac = 0u32;
    if fsp == 0 {
        if frac_us >= 500_000 {
            secs += 1;
        }
    } else {
        let div = 10u32.pow(6 - u32::from(fsp));
        let q = (frac_us + div / 2) / div;
        let max_q = 10u32.pow(u32::from(fsp));
        if q >= max_q {
            secs += 1;
            rounded_frac = 0;
        } else {
            rounded_frac = q;
        }
    }
    let clamped = secs.min(MAX_TIME_SECS);
    let sign = if neg && (clamped > 0 || rounded_frac > 0) {
        "-"
    } else {
        ""
    };
    let h = clamped / 3600;
    let m = (clamped % 3600) / 60;
    let s = clamped % 60;
    if fsp == 0 {
        format!("{sign}{h:02}:{m:02}:{s:02}")
    } else {
        format!(
            "{sign}{h:02}:{m:02}:{s:02}.{:0width$}",
            rounded_frac,
            width = fsp as usize
        )
    }
}

fn parse_frac_micros(frac: &str) -> Option<u32> {
    if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut padded = String::with_capacity(6);
    for ch in frac.chars().take(6) {
        padded.push(ch);
    }
    while padded.len() < 6 {
        padded.push('0');
    }
    padded.parse::<u32>().ok()
}

fn parse_mysql_time_str(raw: &str) -> ParsedTime {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return ParsedTime::Invalid;
    }
    // Check full datetime string first (e.g. '2009-01-21 12:34:56' -> extract time part).
    if trimmed.len() >= 19
        && trimmed.as_bytes()[4] == b'-'
        && trimmed.as_bytes()[7] == b'-'
        && (trimmed.as_bytes()[10] == b' ' || trimmed.as_bytes()[10] == b'T')
    {
        return parse_mysql_time_str(&trimmed[11..]);
    }
    let (neg, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r.trim_start())
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r.trim_start())
    } else {
        (false, trimmed)
    };
    if rest.is_empty() {
        return ParsedTime::Invalid;
    }

    let (main, frac_us) = if let Some(dot) = rest.rfind('.') {
        let after = &rest[dot + 1..];
        if !after.is_empty() && after.bytes().all(|b| b.is_ascii_digit()) {
            match parse_frac_micros(after) {
                Some(us) => (&rest[..dot], us),
                None => return ParsedTime::Invalid,
            }
        } else {
            (rest, 0)
        }
    } else {
        (rest, 0)
    };

    let (days, hms_part) = if let Some((d_str, after_sp)) = main.split_once(char::is_whitespace) {
        let d_str = d_str.trim();
        let after_sp = after_sp.trim_start();
        if d_str.is_empty() || !d_str.bytes().all(|b| b.is_ascii_digit()) {
            return ParsedTime::Invalid;
        }
        let Ok(d) = d_str.parse::<i64>() else {
            return ParsedTime::OutOfRangeClamp { neg };
        };
        (Some(d), after_sp)
    } else {
        (None, main)
    };

    let (hours, minutes, seconds) = if hms_part.contains(':') {
        let parts: Vec<&str> = hms_part.split(':').collect();
        if parts.len() < 2 || parts.len() > 3 {
            return ParsedTime::Invalid;
        }
        if parts
            .iter()
            .any(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()))
        {
            return ParsedTime::Invalid;
        }
        let Ok(h) = parts[0].parse::<i64>() else {
            return ParsedTime::OutOfRangeClamp { neg };
        };
        let Ok(m) = parts[1].parse::<i64>() else {
            return ParsedTime::OutOfRangeZero;
        };
        let s = if parts.len() == 3 {
            let Ok(sv) = parts[2].parse::<i64>() else {
                return ParsedTime::OutOfRangeZero;
            };
            sv
        } else {
            0
        };
        (h, m, s)
    } else if days.is_some() {
        if hms_part.is_empty() || !hms_part.bytes().all(|b| b.is_ascii_digit()) {
            return ParsedTime::Invalid;
        }
        let Ok(h) = hms_part.parse::<i64>() else {
            return ParsedTime::OutOfRangeClamp { neg };
        };
        (h, 0, 0)
    } else {
        if !hms_part.bytes().all(|b| b.is_ascii_digit()) {
            // Check for leading numeric prefix followed by '.' separator and
            // trailing characters (e.g. '10.22.22', '12.45a') -> MySQL parses
            // the leading time with Warning 1265, whereas '12colon34' is invalid.
            let prefix_len = hms_part.bytes().take_while(|b| b.is_ascii_digit()).count();
            if prefix_len > 0 && hms_part.as_bytes().get(prefix_len) == Some(&b'.') {
                let prefix = &hms_part[..prefix_len];
                if let Ok(num) = prefix.parse::<i64>() {
                    let s = num % 100;
                    let m = (num / 100) % 100;
                    let h = num / 10000;
                    if m < 60 && s < 60 {
                        let total_secs = h.saturating_mul(3600) + m * 60 + s;
                        if total_secs <= MAX_TIME_SECS {
                            return ParsedTime::Ok {
                                neg,
                                total_secs,
                                frac_us: 0,
                                truncated: true,
                            };
                        }
                        return ParsedTime::OutOfRangeClamp { neg };
                    }
                    return ParsedTime::OutOfRangeZero;
                }
            }
            return ParsedTime::Invalid;
        }
        let Ok(num) = hms_part.parse::<i64>() else {
            return ParsedTime::OutOfRangeClamp { neg };
        };
        if num > 838_5959 {
            return ParsedTime::OutOfRangeClamp { neg };
        }
        let s = num % 100;
        let m = (num / 100) % 100;
        let h = num / 10000;
        if m >= 60 || s >= 60 {
            return ParsedTime::OutOfRangeZero;
        }
        (h, m, s)
    };

    if minutes >= 60 || seconds >= 60 {
        return ParsedTime::OutOfRangeZero;
    }
    let total_hours = match days {
        Some(d) => match d.checked_mul(24).and_then(|dh| dh.checked_add(hours)) {
            Some(v) => v,
            None => return ParsedTime::OutOfRangeClamp { neg },
        },
        None => hours,
    };
    let Some(total_secs) = total_hours
        .checked_mul(3600)
        .and_then(|v| v.checked_add(minutes * 60 + seconds))
    else {
        return ParsedTime::OutOfRangeClamp { neg };
    };
    if total_secs > MAX_TIME_SECS {
        return ParsedTime::OutOfRangeClamp { neg };
    }
    ParsedTime::Ok {
        neg,
        total_secs,
        frac_us,
        truncated: false,
    }
}

fn coerce_time(
    datum: Datum,
    meta: &ColumnTypeMeta,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    let fsp = meta.fsp.unwrap_or(0).min(6);
    let raw_str = match datum {
        Datum::String(ref s) => s.clone(),
        Datum::Int(n) => n.to_string(),
        Datum::UnsignedInt(u) => u.to_string(),
        Datum::Decimal { value, scale } => crate::executor::datum::format_decimal(value, scale),
        Datum::Float(f) if f.is_finite() => format!("{f}"),
        Datum::Timestamp(ms) => {
            let secs = ms.div_euclid(1000);
            let tod = secs.rem_euclid(86400);
            format!("{:02}:{:02}:{:02}", tod / 3600, (tod % 3600) / 60, tod % 60)
        }
        other => other.to_display_string(),
    };
    match parse_mysql_time_str(&raw_str) {
        ParsedTime::Ok {
            neg,
            total_secs,
            frac_us,
            truncated,
        } => {
            let val = Datum::String(format_mysql_time(neg, total_secs, frac_us, fsp));
            if truncated {
                let msg = format!(
                    "Data truncated for column '{}' at row {}",
                    ctx.col_name, ctx.row_num
                );
                if ctx.is_strict() {
                    Err(ExecutorError::mysql(1265, "01000", msg))
                } else {
                    Ok(CoercionOutcome::with_diag(
                        val,
                        DiagnosticLevel::Warning,
                        1265,
                        msg,
                    ))
                }
            } else {
                Ok(CoercionOutcome::clean(val))
            }
        }
        ParsedTime::OutOfRangeClamp { neg } => {
            let msg = format!(
                "Out of range value for column '{}' at row {}",
                ctx.col_name, ctx.row_num
            );
            if ctx.is_strict() {
                Err(ExecutorError::mysql(1264, "22003", msg))
            } else {
                let clamped = format_mysql_time(neg, MAX_TIME_SECS, 0, fsp);
                Ok(CoercionOutcome::with_diag(
                    Datum::String(clamped),
                    DiagnosticLevel::Warning,
                    1264,
                    msg,
                ))
            }
        }
        ParsedTime::OutOfRangeZero => {
            let msg = format!(
                "Out of range value for column '{}' at row {}",
                ctx.col_name, ctx.row_num
            );
            if ctx.is_strict() {
                Err(ExecutorError::mysql(1264, "22003", msg))
            } else {
                Ok(CoercionOutcome::with_diag(
                    Datum::String(format_mysql_time(false, 0, 0, fsp)),
                    DiagnosticLevel::Warning,
                    1264,
                    msg,
                ))
            }
        }
        ParsedTime::Invalid => {
            if ctx.is_strict() {
                Err(ExecutorError::mysql(
                    1292,
                    "22007",
                    format!(
                        "Incorrect time value: '{}' for column '{}' at row {}",
                        raw_str, ctx.col_name, ctx.row_num
                    ),
                ))
            } else {
                Ok(CoercionOutcome::with_diag(
                    Datum::String(format_mysql_time(false, 0, 0, fsp)),
                    DiagnosticLevel::Warning,
                    1265,
                    format!(
                        "Data truncated for column '{}' at row {}",
                        ctx.col_name, ctx.row_num
                    ),
                ))
            }
        }
    }
}

fn coerce_timestamp(
    datum: Datum,
    meta: &ColumnTypeMeta,
    ctx: CoerceContext<'_>,
) -> ExecutorResult<CoercionOutcome> {
    use crate::catalog::TemporalKind;
    let push_date_truncation_note = |diags: &mut Vec<DiagnosticCondition>, raw: &str| {
        if ctx.is_strict() {
            diags.push(DiagnosticCondition {
                level: DiagnosticLevel::Note,
                code: 1292,
                sqlstate: "01000".to_string(),
                message: format!(
                    "Incorrect date value: '{}' for column '{}' at row {}",
                    raw, ctx.col_name, ctx.row_num
                ),
            });
        } else {
            diags.push(DiagnosticCondition {
                level: DiagnosticLevel::Note,
                code: 1265,
                sqlstate: "01000".to_string(),
                message: format!(
                    "Data truncated for column '{}' at row {}",
                    ctx.col_name, ctx.row_num
                ),
            });
        }
    };
    let temporal_err = |raw: &str, err: TemporalParseError| -> ExecutorResult<CoercionOutcome> {
        let kind_word = if matches!(meta.temporal_kind, TemporalKind::Date) {
            "date"
        } else {
            "datetime"
        };
        if ctx.is_strict() {
            return Err(ExecutorError::mysql(
                1292,
                "22007",
                format!(
                    "Incorrect {kind_word} value: '{}' for column '{}' at row {}",
                    raw, ctx.col_name, ctx.row_num
                ),
            ));
        }
        let zero = if matches!(meta.temporal_kind, TemporalKind::Date) {
            "0000-00-00"
        } else {
            "0000-00-00 00:00:00"
        };
        let (code, msg) = match err {
            TemporalParseError::OutOfRange => (
                1264,
                format!(
                    "Out of range value for column '{}' at row {}",
                    ctx.col_name, ctx.row_num
                ),
            ),
            TemporalParseError::Invalid => (
                1265,
                format!(
                    "Data truncated for column '{}' at row {}",
                    ctx.col_name, ctx.row_num
                ),
            ),
        };
        Ok(CoercionOutcome::with_diag(
            Datum::String(zero.to_string()),
            DiagnosticLevel::Warning,
            code,
            msg,
        ))
    };
    match datum {
        Datum::Timestamp(ms) => {
            let secs = ms.div_euclid(1000);
            let days = secs.div_euclid(86400);
            let tod = secs.rem_euclid(86400);
            let (y, m, d) = days_to_ymd_year(days);
            let dt_str = format!(
                "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}",
                tod / 3600,
                (tod % 3600) / 60,
                tod % 60
            );
            match meta.temporal_kind {
                TemporalKind::Date => {
                    let mut diags = Vec::new();
                    if tod != 0 || ms.rem_euclid(1000) != 0 {
                        push_date_truncation_note(&mut diags, &dt_str);
                    }
                    Ok(CoercionOutcome {
                        value: Datum::String(format!("{y:04}-{m:02}-{d:02}")),
                        diagnostics: diags,
                    })
                }
                _ => Ok(CoercionOutcome::clean(Datum::String(dt_str))),
            }
        }
        Datum::Int(n) => {
            // MySQL 8.0 accepts 5-digit positive integers like `30304` as `030304` (2003-03-04),
            // while still reporting the original unpadded value in error messages.
            let orig = n.to_string();
            let raw = if (10_000..100_000).contains(&n) {
                format!("{n:06}")
            } else {
                orig.clone()
            };
            let fsp = meta.fsp.unwrap_or(0).min(6);
            match parse_mysql_temporal_meta_fsp(&raw, ctx.sql_mode, meta.temporal_kind, fsp) {
                Ok(parsed) => {
                    let mut diags = Vec::new();
                    if matches!(meta.temporal_kind, TemporalKind::Date) && parsed.had_time {
                        push_date_truncation_note(&mut diags, &orig);
                    }
                    Ok(CoercionOutcome {
                        value: Datum::String(parsed.formatted),
                        diagnostics: diags,
                    })
                }
                Err(err) => temporal_err(&orig, err),
            }
        }
        Datum::UnsignedInt(n) => {
            let orig = n.to_string();
            let raw = if (10_000..100_000).contains(&n) {
                format!("{n:06}")
            } else {
                orig.clone()
            };
            let fsp = meta.fsp.unwrap_or(0).min(6);
            match parse_mysql_temporal_meta_fsp(&raw, ctx.sql_mode, meta.temporal_kind, fsp) {
                Ok(parsed) => {
                    let mut diags = Vec::new();
                    if matches!(meta.temporal_kind, TemporalKind::Date) && parsed.had_time {
                        push_date_truncation_note(&mut diags, &orig);
                    }
                    Ok(CoercionOutcome {
                        value: Datum::String(parsed.formatted),
                        diagnostics: diags,
                    })
                }
                Err(err) => temporal_err(&orig, err),
            }
        }
        Datum::String(ref s) => {
            let trimmed = s.trim();
            let fsp = meta.fsp.unwrap_or(0).min(6);
            match parse_mysql_temporal_meta_fsp(trimmed, ctx.sql_mode, meta.temporal_kind, fsp) {
                Ok(parsed) => {
                    let mut diags = Vec::new();
                    if let Some((ch, pos)) = parsed.deprecated_delim {
                        diags.push(DiagnosticCondition {
                            level: DiagnosticLevel::Warning,
                            code: 4095,
                            sqlstate: "HY000".to_string(),
                            message: format!(
                                "Delimiter '{ch}' in position {pos} in datetime value '{trimmed}' \
                                 at row {} is deprecated. Prefer the standard '-'.",
                                ctx.row_num
                            ),
                        });
                    }
                    if matches!(meta.temporal_kind, TemporalKind::Date) && parsed.had_time {
                        push_date_truncation_note(&mut diags, trimmed);
                    }
                    Ok(CoercionOutcome {
                        value: Datum::String(parsed.formatted),
                        diagnostics: diags,
                    })
                }
                Err(err) => temporal_err(s, err),
            }
        }
        other => Ok(CoercionOutcome::clean(other)),
    }
}

pub(crate) struct ParsedTemporalMeta {
    pub formatted: String,
    pub deprecated_delim: Option<(char, usize)>,
    pub had_time: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TemporalParseError {
    /// Syntactically invalid or out-of-syntax range (`month > 12`, `day > 31`,
    /// non-date string): MySQL emits Error 1292 in strict mode and Warning 1265
    /// (`Data truncated`) in non-strict mode.
    Invalid,
    /// Valid syntax but calendrically out of range (`'2008-04-31'`,
    /// `'2009-02-30'`) or outside `TIMESTAMP` epoch range: MySQL emits Error
    /// 1292 in strict mode and Warning 1264 (`Out of range value`) in non-strict
    /// mode.
    OutOfRange,
}

fn expand_two_digit_year(y: u32) -> u32 {
    if y < 70 {
        2000 + y
    } else if y < 100 {
        1900 + y
    } else {
        y
    }
}

/// Parse a MySQL date/datetime string (accepting any ASCII punctuation
/// delimiter, 2-digit years, and compact 6/8/12/14-digit forms) and return
/// its canonical string for `kind`.
pub(crate) fn normalize_mysql_temporal(
    s: &str,
    sql_mode: SqlMode,
    kind: crate::catalog::TemporalKind,
) -> Option<String> {
    parse_mysql_temporal_meta(s, sql_mode, kind)
        .ok()
        .map(|p| p.formatted)
}

pub(crate) fn parse_mysql_temporal_meta(
    s: &str,
    sql_mode: SqlMode,
    kind: crate::catalog::TemporalKind,
) -> Result<ParsedTemporalMeta, TemporalParseError> {
    parse_mysql_temporal_meta_fsp(s, sql_mode, kind, 0)
}

pub(crate) fn parse_mysql_temporal_meta_fsp(
    s: &str,
    sql_mode: SqlMode,
    kind: crate::catalog::TemporalKind,
    fsp: u8,
) -> Result<ParsedTemporalMeta, TemporalParseError> {
    parse_mysql_temporal_meta_inner(s, sql_mode, kind, fsp, true)
}

/// Normalize a MySQL date/datetime/timestamp literal for comparison against a
/// column with precision `col_fsp` without rounding away fractional digits that
/// exceed `col_fsp`: trailing zeros beyond `col_fsp` are trimmed, shorter
/// fractions are zero-padded to `col_fsp`, and extra non-zero digits are kept
/// verbatim so ASCII comparison preserves exact temporal order.
pub(crate) fn normalize_temporal_for_compare(
    s: &str,
    kind: crate::catalog::TemporalKind,
    col_fsp: u8,
) -> Result<ParsedTemporalMeta, TemporalParseError> {
    parse_mysql_temporal_meta_inner(s, SqlMode::EMPTY, kind, col_fsp, false)
}

fn parse_mysql_temporal_meta_inner(
    s: &str,
    sql_mode: SqlMode,
    kind: crate::catalog::TemporalKind,
    fsp: u8,
    round_frac: bool,
) -> Result<ParsedTemporalMeta, TemporalParseError> {
    use crate::catalog::TemporalKind;
    let trimmed = s.trim();
    if trimmed.is_empty() || !trimmed.as_bytes()[0].is_ascii_digit() {
        return Err(TemporalParseError::Invalid);
    }

    let (main_str, frac_str) = match trimmed.split_once('.') {
        Some((m, f))
            if m.bytes().all(|b| b.is_ascii_digit()) && f.bytes().all(|b| b.is_ascii_digit()) =>
        {
            (m, Some(f))
        }
        _ => (trimmed, None),
    };
    let mut deprecated_delim: Option<(char, usize)> = None;
    let (mut year, mut month, mut day, mut hour, mut minute, mut second, has_time, frac_digits) =
        if main_str.bytes().all(|b| b.is_ascii_digit()) {
            match main_str.len() {
                6 => {
                    let y = main_str[0..2]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?;
                    let m = main_str[2..4]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?;
                    let d = main_str[4..6]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?;
                    let y = if y == 0 && m == 0 && d == 0 {
                        0
                    } else {
                        expand_two_digit_year(y)
                    };
                    (y, m, d, 0, 0, 0, false, frac_str)
                }
                8 => (
                    main_str[0..4]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    main_str[4..6]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    main_str[6..8]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    0,
                    0,
                    0,
                    false,
                    frac_str,
                ),
                12 => {
                    let y = main_str[0..2]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?;
                    let m = main_str[2..4]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?;
                    let d = main_str[4..6]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?;
                    let y = if y == 0 && m == 0 && d == 0 {
                        0
                    } else {
                        expand_two_digit_year(y)
                    };
                    (
                        y,
                        m,
                        d,
                        main_str[6..8]
                            .parse::<u32>()
                            .map_err(|_| TemporalParseError::Invalid)?,
                        main_str[8..10]
                            .parse::<u32>()
                            .map_err(|_| TemporalParseError::Invalid)?,
                        main_str[10..12]
                            .parse::<u32>()
                            .map_err(|_| TemporalParseError::Invalid)?,
                        true,
                        frac_str,
                    )
                }
                14 => (
                    main_str[0..4]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    main_str[4..6]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    main_str[6..8]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    main_str[8..10]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    main_str[10..12]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    main_str[12..14]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    true,
                    frac_str,
                ),
                _ => return Err(TemporalParseError::Invalid),
            }
        } else {
            let mut groups: Vec<&str> = Vec::with_capacity(7);
            let mut cur_start: Option<usize> = None;
            let bytes = trimmed.as_bytes();
            for (idx, &b) in bytes.iter().enumerate() {
                if b.is_ascii_digit() {
                    if cur_start.is_none() {
                        cur_start = Some(idx);
                    }
                } else if b.is_ascii_punctuation() || b == b' ' || b == b'T' || b == b't' {
                    if let Some(st) = cur_start.take() {
                        if groups.is_empty() && b != b'-' {
                            deprecated_delim = Some((b as char, idx));
                        }
                        groups.push(&trimmed[st..idx]);
                    }
                } else {
                    return Err(TemporalParseError::Invalid);
                }
            }
            if let Some(st) = cur_start {
                groups.push(&trimmed[st..]);
            }
            if groups.len() < 3 || groups.len() > 7 || groups[0].len() > 4 {
                return Err(TemporalParseError::Invalid);
            }
            let raw_y = groups[0]
                .parse::<u32>()
                .map_err(|_| TemporalParseError::Invalid)?;
            let m = groups[1]
                .parse::<u32>()
                .map_err(|_| TemporalParseError::Invalid)?;
            let d = groups[2]
                .parse::<u32>()
                .map_err(|_| TemporalParseError::Invalid)?;
            // Only 2-digit years expand via MySQL's 1970..2069 window; 1-digit
            // years like '5-10-10 1:2:3' stay year 0005.
            let y = if groups[0].len() == 2 && !(raw_y == 0 && m == 0 && d == 0) {
                expand_two_digit_year(raw_y)
            } else {
                raw_y
            };
            let (h, min, sec, ht, frac) = match groups.len() {
                3 => (0, 0, 0, false, None),
                4 => (
                    groups[3]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    0,
                    0,
                    true,
                    None,
                ),
                5 => (
                    groups[3]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    groups[4]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    0,
                    true,
                    None,
                ),
                6 => (
                    groups[3]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    groups[4]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    groups[5]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    true,
                    None,
                ),
                7 => (
                    groups[3]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    groups[4]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    groups[5]
                        .parse::<u32>()
                        .map_err(|_| TemporalParseError::Invalid)?,
                    true,
                    Some(groups[6]),
                ),
                _ => return Err(TemporalParseError::Invalid),
            };
            (y, m, d, h, min, sec, ht, frac)
        };

    if year > 9999 || hour > 23 || minute > 59 || second > 59 || month > 12 || day > 31 {
        return Err(TemporalParseError::Invalid);
    }
    if year == 0 && month == 0 && day == 0 {
        if sql_mode.contains(SqlMode::NO_ZERO_DATE) {
            return Err(TemporalParseError::OutOfRange);
        }
        if matches!(kind, TemporalKind::Timestamp) && (hour != 0 || minute != 0 || second != 0) {
            return Err(TemporalParseError::OutOfRange);
        }
    } else {
        if month == 0 || day == 0 {
            if matches!(kind, TemporalKind::Timestamp)
                || sql_mode.contains(SqlMode::NO_ZERO_IN_DATE)
            {
                return Err(TemporalParseError::OutOfRange);
            }
        } else if !sql_mode.contains(SqlMode::ALLOW_INVALID_DATES) {
            let max_day = days_in_month(year, month);
            if day > max_day {
                return Err(TemporalParseError::OutOfRange);
            }
        }
    }

    // Round fractional seconds to `fsp` decimal places for DATETIME(fsp)/TIMESTAMP(fsp)
    // storage, carrying across second/minute/hour/day/month/year when rounding overflows.
    // For comparisons (`round_frac == false`), preserve extra non-zero fractional digits
    // verbatim while padding shorter fractions to `fsp`.
    let fsp = fsp.min(6) as usize;
    let mut rounded_frac: u32 = 0;
    let mut carry_sec = false;
    if round_frac
        && matches!(kind, TemporalKind::DateTime | TemporalKind::Timestamp)
        && month > 0
        && day > 0
    {
        if let Some(f) = frac_digits {
            if fsp == 0 {
                carry_sec = f.as_bytes().first().copied().is_some_and(|b| b >= b'5');
            } else {
                let mut val: u32 = 0;
                let fb = f.as_bytes();
                for pos in 0..fsp {
                    let d = fb.get(pos).copied().unwrap_or(b'0').saturating_sub(b'0') as u32;
                    val = val * 10 + d;
                }
                if fb.get(fsp).copied().is_some_and(|b| b >= b'5') {
                    val += 1;
                    let limit = 10u32.pow(fsp as u32);
                    if val >= limit {
                        val = 0;
                        carry_sec = true;
                    }
                }
                rounded_frac = val;
            }
        }
    }
    if carry_sec {
        second += 1;
        if second >= 60 {
            second = 0;
            minute += 1;
            if minute >= 60 {
                minute = 0;
                hour += 1;
                if hour >= 24 {
                    hour = 0;
                    day += 1;
                    let max_day = days_in_month(year, month);
                    if day > max_day {
                        day = 1;
                        month += 1;
                        if month > 12 {
                            month = 1;
                            year += 1;
                            if year > 9999 {
                                return Err(TemporalParseError::OutOfRange);
                            }
                        }
                    }
                }
            }
        }
    }

    if !(year == 0 && month == 0 && day == 0) && matches!(kind, TemporalKind::Timestamp) {
        let ymdhms = (year, month, day, hour, minute, second);
        if !((1970, 1, 1, 0, 0, 1)..=(2038, 1, 19, 3, 14, 7)).contains(&ymdhms) {
            return Err(TemporalParseError::OutOfRange);
        }
    }

    let formatted = if !round_frac {
        let trimmed_frac = frac_digits.unwrap_or("").trim_end_matches('0');
        let out_len = trimmed_frac.len().max(fsp);
        let has_nonzero_time = hour != 0 || minute != 0 || second != 0 || out_len > 0;
        if (matches!(kind, TemporalKind::Date) && !has_nonzero_time)
            || (matches!(kind, TemporalKind::Default) && !has_time && out_len == 0)
        {
            format!("{year:04}-{month:02}-{day:02}")
        } else if out_len == 0 {
            format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
        } else {
            let pad = out_len - trimmed_frac.len();
            format!(
                "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{trimmed_frac}{}",
                "0".repeat(pad)
            )
        }
    } else {
        match kind {
            TemporalKind::Date => format!("{year:04}-{month:02}-{day:02}"),
            TemporalKind::DateTime | TemporalKind::Timestamp => {
                if fsp > 0 {
                    format!(
                        "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{rounded_frac:0width$}",
                        width = fsp
                    )
                } else {
                    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
                }
            }
            TemporalKind::Default => {
                if has_time {
                    if fsp > 0 {
                        format!(
                            "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{rounded_frac:0width$}",
                            width = fsp
                        )
                    } else {
                        format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
                    }
                } else {
                    format!("{year:04}-{month:02}-{day:02}")
                }
            }
        }
    };
    let frac_nonzero = frac_digits.is_some_and(|f| f.bytes().any(|b| b != b'0'));
    Ok(ParsedTemporalMeta {
        formatted,
        deprecated_delim,
        had_time: has_time && (hour != 0 || minute != 0 || second != 0 || frac_nonzero),
    })
}

fn implicit_default_for_parts(
    data_type: &crate::catalog::DataType,
    type_meta: &crate::catalog::ColumnTypeMeta,
    enum_set: Option<&crate::catalog::EnumSetDef>,
) -> Datum {
    use crate::catalog::{DataType, EnumSetDef, TemporalKind, TextKind};
    if let Some(es) = enum_set {
        return match es {
            EnumSetDef::Enum(members) => {
                Datum::String(members.first().cloned().unwrap_or_default())
            }
            EnumSetDef::Set(_) => Datum::String(String::new()),
        };
    }
    match data_type {
        DataType::Text if type_meta.text_kind == TextKind::Time => {
            let fsp = type_meta.fsp.unwrap_or(0).min(6);
            Datum::String(format_mysql_time(false, 0, 0, fsp))
        }
        DataType::Timestamp => match type_meta.temporal_kind {
            TemporalKind::Date => Datum::String("0000-00-00".to_string()),
            _ => {
                let fsp = type_meta.fsp.unwrap_or(0).min(6);
                if fsp > 0 {
                    Datum::String(format!(
                        "0000-00-00 00:00:00.{:0width$}",
                        0,
                        width = fsp as usize
                    ))
                } else {
                    Datum::String("0000-00-00 00:00:00".to_string())
                }
            }
        },
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
            if type_meta.unsigned =>
        {
            Datum::Int(0)
        }
        other => Datum::default_for_type(other),
    }
}

/// Return the MySQL implicit default value for a column when omitted in
/// non-strict mode or `INSERT IGNORE`, honoring `ColumnTypeMeta` subtypes
/// (`TIME`, `DATE`, `DATETIME`/`TIMESTAMP`, `ENUM`, `SET`, `YEAR`).
pub fn implicit_default_for_resolved_column(
    col: &crate::planner::logical::ResolvedColumn,
) -> Datum {
    implicit_default_for_parts(&col.data_type, &col.type_meta, col.enum_set.as_deref())
}

/// Return the MySQL implicit default value for a catalog [`ColumnDef`], honoring
/// `ColumnTypeMeta` subtypes (`TIME`, `DATE`, `DATETIME`/`TIMESTAMP`, `ENUM`, `SET`, `YEAR`).
pub fn implicit_default_for_column_def(col: &crate::catalog::ColumnDef) -> Datum {
    implicit_default_for_parts(&col.data_type, &col.type_meta, col.enum_set.as_ref())
}

pub(crate) fn is_plausible_temporal_string(s: &str, sql_mode: SqlMode) -> bool {
    normalize_mysql_temporal(s, sql_mode, crate::catalog::TemporalKind::Default).is_some()
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap =
                (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400);
            if leap {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strict_ctx() -> CoerceContext<'static> {
        CoerceContext {
            col_name: "c",
            table_name: None,
            row_num: 1,
            sql_mode: SqlMode::DEFAULT,
            ignore: false,
        }
    }

    fn non_strict_ctx() -> CoerceContext<'static> {
        CoerceContext {
            col_name: "c",
            table_name: None,
            row_num: 1,
            sql_mode: SqlMode::EMPTY,
            ignore: false,
        }
    }

    #[test]
    fn decimal_into_integer_rounds_instead_of_zero() {
        let meta = ColumnTypeMeta::default();
        let res = coerce_for_column(
            Datum::Decimal {
                value: 1275,
                scale: 2,
            },
            &DataType::Int,
            &meta,
            strict_ctx(),
        )
        .unwrap();
        assert_eq!(res.value, Datum::Int(13));

        let neg = coerce_for_column(
            Datum::Decimal {
                value: -25,
                scale: 1,
            },
            &DataType::Int,
            &meta,
            strict_ctx(),
        )
        .unwrap();
        assert_eq!(neg.value, Datum::Int(-3));
    }

    #[test]
    fn decimal_rescaling_preserves_trailing_zeros_and_checks_precision() {
        let meta = ColumnTypeMeta::default();
        let dt = DataType::Decimal {
            precision: 6,
            scale: 3,
        };
        let res = coerce_for_column(
            Datum::Decimal {
                value: 10055,
                scale: 2,
            },
            &dt,
            &meta,
            strict_ctx(),
        )
        .unwrap();
        assert_eq!(
            res.value,
            Datum::Decimal {
                value: 100550,
                scale: 3
            }
        );
        assert_eq!(res.value.to_display_string(), "100.550");
        assert!(res.diagnostics.is_empty());

        // Precision overflow (1000.000 exceeds DECIMAL(6,3) max 999.999)
        let err = coerce_for_column(Datum::Int(1000), &dt, &meta, strict_ctx()).unwrap_err();
        assert!(matches!(err, ExecutorError::Mysql { code: 1264, .. }));

        // Non-strict clamps to 999.999 with warning 1264
        let clamped = coerce_for_column(Datum::Int(1000), &dt, &meta, non_strict_ctx()).unwrap();
        assert_eq!(clamped.value.to_display_string(), "999.999");
        assert_eq!(clamped.diagnostics[0].code, 1264);
    }

    #[test]
    fn integer_range_checks_signed_and_unsigned() {
        let signed = ColumnTypeMeta::default();
        let unsigned = ColumnTypeMeta {
            unsigned: true,
            ..Default::default()
        };
        // TINYINT signed: -128..127
        assert!(
            coerce_for_column(Datum::Int(128), &DataType::TinyInt, &signed, strict_ctx()).is_err()
        );
        let clamped = coerce_for_column(
            Datum::Int(128),
            &DataType::TinyInt,
            &signed,
            non_strict_ctx(),
        )
        .unwrap();
        assert_eq!(clamped.value, Datum::Int(127));
        assert_eq!(clamped.diagnostics[0].code, 1264);

        // TINYINT UNSIGNED: 0..255
        let ok = coerce_for_column(Datum::Int(200), &DataType::TinyInt, &unsigned, strict_ctx())
            .unwrap();
        assert_eq!(ok.value, Datum::Int(200));
        assert!(
            coerce_for_column(Datum::Int(-1), &DataType::TinyInt, &unsigned, strict_ctx()).is_err()
        );

        // MEDIUMINT signed: -8388608..8388607
        let med = ColumnTypeMeta {
            medium_int: true,
            ..Default::default()
        };
        assert!(
            coerce_for_column(Datum::Int(8_388_608), &DataType::Int, &med, strict_ctx()).is_err()
        );
        assert!(
            coerce_for_column(Datum::Int(8_388_607), &DataType::Int, &med, strict_ctx()).is_ok()
        );
    }

    #[test]
    fn varchar_length_checks_and_trailing_spaces() {
        let meta = ColumnTypeMeta::default();
        let dt = DataType::Varchar(4);

        // Too long in strict mode -> 1406
        let err =
            coerce_for_column(Datum::String("abcde".into()), &dt, &meta, strict_ctx()).unwrap_err();
        assert!(matches!(err, ExecutorError::Mysql { code: 1406, .. }));

        // Non-strict truncates with warning 1265
        let trunc =
            coerce_for_column(Datum::String("abcde".into()), &dt, &meta, non_strict_ctx()).unwrap();
        assert_eq!(trunc.value, Datum::String("abcd".into()));
        assert_eq!(trunc.diagnostics[0].code, 1265);

        // Excess trailing spaces allowed in strict mode with Note 1265
        let sp =
            coerce_for_column(Datum::String("abcd   ".into()), &dt, &meta, strict_ctx()).unwrap();
        assert_eq!(sp.value, Datum::String("abcd".into()));
        assert_eq!(sp.diagnostics[0].level, DiagnosticLevel::Note);
        assert_eq!(sp.diagnostics[0].code, 1265);
    }

    #[test]
    fn bool_coercion_into_int_column() {
        let meta = ColumnTypeMeta::default();
        let t = coerce_for_column(Datum::Bool(true), &DataType::Int, &meta, strict_ctx()).unwrap();
        assert_eq!(t.value, Datum::Int(1));
        let f = coerce_for_column(Datum::Bool(false), &DataType::Int, &meta, strict_ctx()).unwrap();
        assert_eq!(f.value, Datum::Int(0));
    }

    #[test]
    fn enum_and_set_coercion_index_bitmask_and_strict() {
        let enum_col = ColumnDef::new("e", DataType::Text).enum_set(Some(EnumSetDef::Enum(vec![
            "small".into(),
            "medium".into(),
            "large".into(),
        ])));
        // 1-based index mapping
        assert_eq!(
            coerce_for_column_def(Datum::Int(2), &enum_col, strict_ctx())
                .unwrap()
                .value,
            Datum::String("medium".into())
        );
        // Case-insensitive match returns canonical member spelling
        assert_eq!(
            coerce_for_column_def(Datum::String("LARGE  ".into()), &enum_col, strict_ctx())
                .unwrap()
                .value,
            Datum::String("large".into())
        );
        // Out-of-range fails in strict mode (1265), falls back to "" with warning in non-strict
        let err = coerce_for_column_def(Datum::Int(4), &enum_col, strict_ctx()).unwrap_err();
        assert!(matches!(err, ExecutorError::Mysql { code: 1265, .. }));
        let ns = coerce_for_column_def(Datum::Int(4), &enum_col, non_strict_ctx()).unwrap();
        assert_eq!(ns.value, Datum::String(String::new()));
        assert_eq!(ns.diagnostics[0].code, 1265);

        // SET bitmask and canonical declaration order
        let set_col = ColumnDef::new("s", DataType::Text).enum_set(Some(EnumSetDef::Set(vec![
            "a".into(),
            "b".into(),
            "c".into(),
        ])));
        assert_eq!(
            coerce_for_column_def(Datum::Int(7), &set_col, strict_ctx())
                .unwrap()
                .value,
            Datum::String("a,b,c".into())
        );
        assert_eq!(
            coerce_for_column_def(Datum::Int(5), &set_col, strict_ctx())
                .unwrap()
                .value,
            Datum::String("a,c".into())
        );
        assert_eq!(
            coerce_for_column_def(Datum::Int(0), &set_col, strict_ctx())
                .unwrap()
                .value,
            Datum::String(String::new())
        );
        assert_eq!(
            coerce_for_column_def(Datum::String("c,a,c".into()), &set_col, strict_ctx())
                .unwrap()
                .value,
            Datum::String("a,c".into())
        );
        // Out-of-range bitmask (8 > 7) -> strict 1265, non-strict masked
        let err = coerce_for_column_def(Datum::Int(8), &set_col, strict_ctx()).unwrap_err();
        assert!(matches!(err, ExecutorError::Mysql { code: 1265, .. }));
        let ns = coerce_for_column_def(Datum::Int(9), &set_col, non_strict_ctx()).unwrap();
        assert_eq!(ns.value, Datum::String("a".into()));
        assert_eq!(ns.diagnostics[0].code, 1265);

        // Huge i128 DECIMAL values must not wrap or panic on usize conversion
        for huge in [1_i128 << 64, (1_i128 << 64) + 1] {
            let err = coerce_for_column_def(
                Datum::Decimal {
                    value: huge,
                    scale: 0,
                },
                &enum_col,
                strict_ctx(),
            )
            .unwrap_err();
            assert!(matches!(err, ExecutorError::Mysql { code: 1265, .. }));
        }
        // Scale > 38 rounds cleanly to 0 (not raw unscaled value)
        let err = coerce_for_column_def(
            Datum::Decimal {
                value: 2,
                scale: 40,
            },
            &enum_col,
            strict_ctx(),
        )
        .unwrap_err();
        assert!(matches!(err, ExecutorError::Mysql { code: 1265, .. }));

        // Negative integer into SET in non-strict mode yields "" (not all members)
        let err = coerce_for_column_def(Datum::Int(-1), &set_col, strict_ctx()).unwrap_err();
        assert!(matches!(err, ExecutorError::Mysql { code: 1265, .. }));
        let ns = coerce_for_column_def(Datum::Int(-1), &set_col, non_strict_ctx()).unwrap();
        assert_eq!(ns.value, Datum::String(String::new()));
        assert_eq!(ns.diagnostics[0].code, 1265);
    }

    #[test]
    fn temporal_year_expansion_fsp_rounding_and_error_codes() {
        use crate::catalog::TemporalKind;
        let dt_meta = ColumnTypeMeta {
            temporal_kind: TemporalKind::DateTime,
            ..Default::default()
        };
        let ts_meta = ColumnTypeMeta {
            temporal_kind: TemporalKind::Timestamp,
            ..Default::default()
        };
        let date_meta = ColumnTypeMeta {
            temporal_kind: TemporalKind::Date,
            ..Default::default()
        };

        // 1-digit year stays year 0005 for DATETIME and fails TIMESTAMP bounds
        let dt = coerce_for_column(
            Datum::String("5-10-10 1:2:3".into()),
            &DataType::Timestamp,
            &dt_meta,
            strict_ctx(),
        )
        .unwrap();
        assert_eq!(dt.value, Datum::String("0005-10-10 01:02:03".into()));
        let ts_err = coerce_for_column(
            Datum::String("5-10-10 1:2:3".into()),
            &DataType::Timestamp,
            &ts_meta,
            strict_ctx(),
        )
        .unwrap_err();
        assert!(matches!(ts_err, ExecutorError::Mysql { code: 1292, .. }));

        // Fractional seconds >= .5 round up across midnight for DATETIME(0)
        let rounded = coerce_for_column(
            Datum::String("2009-01-02 23:59:59.999999".into()),
            &DataType::Timestamp,
            &dt_meta,
            strict_ctx(),
        )
        .unwrap();
        assert_eq!(rounded.value, Datum::String("2009-01-03 00:00:00".into()));

        // Mixed compact date + space + time is rejected
        let mixed = coerce_for_column(
            Datum::String("20020109 01:30:40".into()),
            &DataType::Timestamp,
            &dt_meta,
            strict_ctx(),
        )
        .unwrap_err();
        assert!(matches!(mixed, ExecutorError::Mysql { code: 1292, .. }));

        // Non-strict DATE: impossible day -> Warning 1264; month > 12 / non-date -> Warning 1265
        let oor = coerce_for_column(
            Datum::String("2008-04-31".into()),
            &DataType::Timestamp,
            &date_meta,
            non_strict_ctx(),
        )
        .unwrap();
        assert_eq!(oor.value, Datum::String("0000-00-00".into()));
        assert_eq!(oor.diagnostics[0].code, 1264);

        for bad in ["2009-13-01", "2009-12-32", "", "abcd"] {
            let inv = coerce_for_column(
                Datum::String(bad.into()),
                &DataType::Timestamp,
                &date_meta,
                non_strict_ctx(),
            )
            .unwrap();
            assert_eq!(inv.value, Datum::String("0000-00-00".into()));
            assert_eq!(inv.diagnostics[0].code, 1265, "for input {bad:?}");
        }
    }

    #[test]
    fn char_trailing_spaces_trimmed_and_latin1_bytes_preserved() {
        let char_col = ColumnDef::new("c1", DataType::Varchar(10))
            .type_meta(ColumnTypeMeta {
                fixed_char: true,
                ..Default::default()
            })
            .collation(CollationId::Latin1SwedishCi);
        let res =
            coerce_for_column_def(Datum::String("a   ".into()), &char_col, strict_ctx()).unwrap();
        assert_eq!(res.value, Datum::String("a".into()));

        // Raw latin1 byte 0x80 survives without UTF-8 replacement character U+FFFD
        let res_byte =
            coerce_for_column_def(Datum::Bytes(vec![0x80]), &char_col, strict_ctx()).unwrap();
        assert_eq!(res_byte.value, Datum::String("\u{0080}".into()));

        // CP932 hex/binary bytes (0x82A0 = 'あ') decode via Shift-JIS instead of U+FFFD.
        let cp932_col =
            ColumnDef::new("c_jp", DataType::Varchar(10)).collation(CollationId::Cp932JapaneseCi);
        let res_jp =
            coerce_for_column_def(Datum::Bytes(vec![0x82, 0xA0]), &cp932_col, strict_ctx())
                .unwrap();
        assert_eq!(res_jp.value, Datum::String("あ".into()));
    }
}
