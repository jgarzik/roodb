//! Expression evaluation
//!
//! What evaluating an expression is made of: operators, functions,
//! casts. Expressions are compiled and evaluated in `exec_expr`.

use crate::planner::logical::{BinaryOp, Literal, ResolvedExpr, UnaryOp};
use crate::server::session::UserVariables;

use super::datum::Datum;
use super::error::{ExecutorError, ExecutorResult};

/// Default MySQL `max_allowed_packet` (64 MiB) cap for string-producing
/// functions (`LPAD`, `RPAD`, `REPEAT`, `SPACE`) so huge lengths return `NULL`
/// instead of hanging or exhausting memory.
const MAX_STRING_ALLOC_BYTES: usize = 67_108_864;

/// Session-internal key in [`UserVariables`] used to carry rare runtime
/// warnings raised during expression evaluation (e.g., `1301` / `1292` from
/// `LPAD`/`RPAD`/`REPEAT`/`SPACE`) back to `Session::diagnostics` without
/// touching the hot path when no warning fires.
const EVAL_WARNINGS_VAR: &str = "__sys_eval_warnings";

/// Record a runtime diagnostic (Warning, Note, or Error) produced during
/// scalar expression evaluation.
pub(crate) fn push_eval_diagnostic(
    vars: Option<&UserVariables>,
    level: crate::sql::DiagnosticLevel,
    code: u16,
    sqlstate: &str,
    message: &str,
) {
    let Some(v) = vars else {
        return;
    };
    let level_tag = match level {
        crate::sql::DiagnosticLevel::Error => 'E',
        crate::sql::DiagnosticLevel::Warning => 'W',
        crate::sql::DiagnosticLevel::Note => 'N',
    };
    // Sanitize internal record/field delimiters so untrusted JSON keys or
    // messages can never forge extra diagnostic records.
    let safe_msg: std::borrow::Cow<'_, str> =
        if message.contains('\x1e') || message.contains('\x1f') {
            std::borrow::Cow::Owned(message.replace(['\x1e', '\x1f'], " "))
        } else {
            std::borrow::Cow::Borrowed(message)
        };
    let mut w = v.write();
    let entry = format!("{level_tag}\x1f{code}\x1f{sqlstate}\x1f{safe_msg}");
    match w.get_mut(EVAL_WARNINGS_VAR) {
        Some(Datum::String(existing)) => {
            existing.push('\x1e');
            existing.push_str(&entry);
        }
        _ => {
            w.insert(EVAL_WARNINGS_VAR.to_string(), Datum::String(entry));
        }
    }
}

/// Snapshot the current serialized eval diagnostics length so callers like
/// `CHECK` constraint evaluation can inspect, discard, or downgrade diagnostics
/// pushed during a single expression evaluation.
pub(crate) fn snapshot_eval_warnings_len(vars: &UserVariables) -> usize {
    match vars.read().get(EVAL_WARNINGS_VAR) {
        Some(Datum::String(s)) => s.len(),
        _ => 0,
    }
}

/// Remove only `Error`-level eval diagnostics matching `target_code` that were
/// pushed since `prev_len`, preserving any unrelated warnings/notes added during
/// the same expression evaluation.
pub(crate) fn remove_eval_errors_since(vars: &UserVariables, prev_len: usize, target_code: u16) {
    let mut w = vars.write();
    let Some(Datum::String(s)) = w.get_mut(EVAL_WARNINGS_VAR) else {
        return;
    };
    if prev_len >= s.len() || !s.is_char_boundary(prev_len) {
        return;
    }
    let head = s[..prev_len].to_string();
    let tail = s[prev_len..].trim_start_matches('\x1e');
    let needle = format!("E\x1f{target_code}\x1f");
    let kept: Vec<&str> = tail
        .split('\x1e')
        .filter(|rec| !rec.is_empty() && !rec.starts_with(&needle))
        .collect();
    if head.is_empty() && kept.is_empty() {
        w.remove(EVAL_WARNINGS_VAR);
        return;
    }
    let mut rebuilt = head;
    for rec in kept {
        if !rebuilt.is_empty() {
            rebuilt.push('\x1e');
        }
        rebuilt.push_str(rec);
    }
    *s = rebuilt;
}

/// Inspect whether any `Error`-level eval diagnostic with `target_code` was
/// pushed since `prev_len`.
pub(crate) fn has_eval_error_since(
    vars: &UserVariables,
    prev_len: usize,
    target_code: u16,
) -> bool {
    let r = vars.read();
    let Some(Datum::String(s)) = r.get(EVAL_WARNINGS_VAR) else {
        return false;
    };
    let tail = if prev_len == 0 {
        s.as_str()
    } else if prev_len < s.len() && s.is_char_boundary(prev_len) {
        s[prev_len..].trim_start_matches('\x1e')
    } else {
        return false;
    };
    let needle = format!("E\x1f{target_code}\x1f");
    tail.split('\x1e').any(|rec| rec.starts_with(&needle))
}

/// Downgrade any `Error`-level eval diagnostics pushed since `prev_len` to
/// `Warning` level (used when `INSERT IGNORE` / `UPDATE IGNORE` downgrades a
/// failed `CHECK` constraint).
pub(crate) fn downgrade_eval_errors_since(vars: &UserVariables, prev_len: usize) {
    let mut w = vars.write();
    let Some(Datum::String(s)) = w.get_mut(EVAL_WARNINGS_VAR) else {
        return;
    };
    if prev_len >= s.len() || !s.is_char_boundary(prev_len) {
        return;
    }
    let head = s[..prev_len].to_string();
    let tail = &s[prev_len..];
    let has_leading_sep = tail.starts_with('\x1e');
    let body = tail.trim_start_matches('\x1e');
    let mut rebuilt = head;
    if has_leading_sep {
        rebuilt.push('\x1e');
    }
    for (idx, rec) in body.split('\x1e').enumerate() {
        if idx > 0 {
            rebuilt.push('\x1e');
        }
        if let Some(rest) = rec.strip_prefix("E\x1f") {
            rebuilt.push_str("W\x1f");
            rebuilt.push_str(rest);
        } else {
            rebuilt.push_str(rec);
        }
    }
    *s = rebuilt;
}

/// Record a runtime warning produced during scalar expression evaluation.
pub(crate) fn push_eval_warning(
    vars: Option<&UserVariables>,
    code: u16,
    sqlstate: &str,
    message: &str,
) {
    push_eval_diagnostic(
        vars,
        crate::sql::DiagnosticLevel::Warning,
        code,
        sqlstate,
        message,
    );
}

/// Drain any runtime diagnostics accumulated during scalar expression evaluation.
pub fn take_eval_warnings(vars: &UserVariables) -> Vec<crate::sql::DiagnosticCondition> {
    if !vars.read().contains_key(EVAL_WARNINGS_VAR) {
        return Vec::new();
    }
    let Some(Datum::String(raw)) = vars.write().remove(EVAL_WARNINGS_VAR) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for rec in raw.split('\x1e') {
        let mut parts = rec.splitn(4, '\x1f');
        if let (Some(lvl), Some(code_s), Some(state), Some(msg)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        {
            if let Ok(code) = code_s.parse::<u16>() {
                let level = match lvl {
                    "E" => crate::sql::DiagnosticLevel::Error,
                    "N" => crate::sql::DiagnosticLevel::Note,
                    _ => crate::sql::DiagnosticLevel::Warning,
                };
                out.push(crate::sql::DiagnosticCondition {
                    level,
                    code,
                    sqlstate: state.to_string(),
                    message: msg.to_string(),
                });
            }
        }
    }
    out
}

/// Classification of a string length / repeat count against [`MAX_STRING_ALLOC_BYTES`].
enum BoundedStringLen {
    Negative,
    Bounded(usize),
    Overflow,
}

/// Check whether a `Decimal` length argument lies outside signed/unsigned 64-bit
/// integer range and record MySQL warning 1292 (`Truncated incorrect DECIMAL value`).
fn warn_if_decimal_len_out_of_range(d: &Datum, vars: Option<&UserVariables>) {
    if let Datum::Decimal { value, scale } = d {
        let Some(divisor) = 10_i128.checked_pow(u32::from(*scale)) else {
            return;
        };
        let q = *value / divisor;
        if q < i128::from(i64::MIN) || q > i128::from(u64::MAX) {
            push_eval_warning(
                vars,
                1292,
                "22007",
                &format!(
                    "Truncated incorrect DECIMAL value: '{}'",
                    d.to_display_string()
                ),
            );
        }
    }
}

/// Parse a string length/repeat count bounded by [`MAX_STRING_ALLOC_BYTES`],
/// distinguishing negative counts (which return `""` for `REPEAT`/`SPACE` and
/// `NULL` for `LPAD`/`RPAD`) from overflows (which return `NULL`).
fn parse_bounded_string_len(d: &Datum) -> BoundedStringLen {
    let max = MAX_STRING_ALLOC_BYTES as i128;
    let classify_i128 = |val: i128| {
        if val < 0 {
            BoundedStringLen::Negative
        } else if val > max {
            BoundedStringLen::Overflow
        } else {
            BoundedStringLen::Bounded(val as usize)
        }
    };
    let classify_f64 = |f: f64| {
        if f.is_nan() {
            BoundedStringLen::Overflow
        } else if f < 0.0 {
            BoundedStringLen::Negative
        } else if !f.is_finite() || f > max as f64 {
            BoundedStringLen::Overflow
        } else {
            BoundedStringLen::Bounded(f.round() as usize)
        }
    };
    match d {
        Datum::Int(v) => classify_i128(i128::from(*v)),
        Datum::UnsignedInt(v) => classify_i128(i128::from(*v)),
        Datum::Bool(b) => BoundedStringLen::Bounded(usize::from(*b)),
        Datum::Float(f) => classify_f64(*f),
        Datum::Decimal { value, scale } => {
            let Some(divisor) = 10_i128.checked_pow(u32::from(*scale)) else {
                return BoundedStringLen::Bounded(0);
            };
            let q = *value / divisor;
            let r = *value % divisor;
            let rounded = if r.abs().saturating_mul(2) >= divisor {
                if *value >= 0 {
                    q + 1
                } else {
                    q - 1
                }
            } else {
                q
            };
            classify_i128(rounded)
        }
        Datum::String(s) => {
            let t = s.trim();
            if let Ok(v) = t.parse::<i128>() {
                classify_i128(v)
            } else if let Ok(f) = t.parse::<f64>() {
                classify_f64(f)
            } else {
                classify_i128(i128::from(d.as_int().unwrap_or(0)))
            }
        }
        other => classify_i128(i128::from(other.as_int().unwrap_or(0))),
    }
}

/// Convert a Datum::Bytes (hex literal) to Datum::UnsignedInt for numeric comparison
fn bytes_to_int(datum: &Datum) -> Datum {
    match datum {
        Datum::Bytes(b) => {
            let mut val: u64 = 0;
            for &byte in b.iter().take(8) {
                val = (val << 8) | byte as u64;
            }
            Datum::UnsignedInt(val)
        }
        _ => datum.clone(),
    }
}

/// How long `SLEEP(args)` waits: `None` for longer than can be represented,
/// as good as forever. NULL or negative is refused, as in strict mode.
pub(crate) fn sleep_duration(args: &[Datum]) -> ExecutorResult<Option<std::time::Duration>> {
    let bad = || ExecutorError::InvalidOperation("Incorrect arguments to sleep".into());
    if args.len() != 1 {
        return Err(bad());
    }
    let seconds = match &args[0] {
        Datum::String(s) => s.trim().parse::<f64>().map_err(|_| bad())?,
        other => other.as_float().ok_or_else(bad)?,
    };
    if seconds.is_nan() || seconds < 0.0 {
        return Err(bad());
    }
    Ok(std::time::Duration::try_from_secs_f64(seconds).ok())
}

/// MySQL's my_rnd() algorithm — advance state and return [0, 1) double
fn mysql_rand_next(seed1: &mut u64, seed2: &mut u64) -> f64 {
    const MAX_VALUE: u64 = 0x3FFFFFFF;
    *seed1 = (*seed1 * 3 + *seed2) % MAX_VALUE;
    *seed2 = (*seed1 + *seed2 + 33) % MAX_VALUE;
    *seed1 as f64 / MAX_VALUE as f64
}

/// Seed MySQL RAND from integer — matches MySQL's seed_random() in item_func.cc
/// MySQL uses `(uint32)` casts causing 32-bit wrapping, and only seed1 gets +55555555.
fn mysql_rand_seed(seed: u64) -> (u64, u64) {
    const MAX_VALUE: u64 = 0x3FFFFFFF;
    let tmp = seed as u32;
    let s1 = tmp.wrapping_mul(0x10001).wrapping_add(55555555);
    let s2 = tmp.wrapping_mul(0x10000001); // No +55555555 on seed2
    ((s1 as u64) % MAX_VALUE, (s2 as u64) % MAX_VALUE)
}

/// The state of the session's RAND() generator (two 30-bit seeds, packed),
/// kept with its variables.
const RAND_STATE_VAR: &str = "__sys_rand_state";

/// The session's RAND() state; a session that has none yet starts from a
/// random seed, as a MySQL connection does.
fn session_rand_state(vars: Option<&UserVariables>) -> (u64, u64) {
    let stored = vars.and_then(|v| match v.read().get(RAND_STATE_VAR) {
        Some(Datum::UnsignedInt(packed)) => Some((packed >> 32, packed & 0xFFFF_FFFF)),
        _ => None,
    });
    stored.unwrap_or_else(|| mysql_rand_seed(rand::random()))
}

/// Internal variable name for NO_UNSIGNED_SUBTRACTION flag (stored in UserVariables)
const NO_UNSIGNED_SUB_VAR: &str = "__sys_no_unsigned_sub";

/// Internal variable name for ERROR_FOR_DIVISION_BY_ZERO flag (stored in UserVariables)
const ERROR_DIV_ZERO_VAR: &str = "__sys_error_div_zero";

/// Internal variable name for strict-DML context flag (set during INSERT/UPDATE evaluation)
const STRICT_DML_CONTEXT_VAR: &str = "__sys_strict_dml";

/// Internal variable name for STRICT_TRANS_TABLES sql_mode flag
const STRICT_TRANS_VAR: &str = "__sys_strict_trans_tables";

/// Set the STRICT_TRANS_TABLES flag for a session
pub fn set_strict_trans_tables(vars: &UserVariables, val: bool) {
    let mut w = vars.write();
    if val {
        w.insert(STRICT_TRANS_VAR.to_string(), Datum::Bool(true));
    } else {
        w.remove(STRICT_TRANS_VAR);
    }
}

/// Check if STRICT_TRANS_TABLES is active
pub fn is_strict_trans_tables(vars: &UserVariables) -> bool {
    let r = vars.read();
    matches!(r.get(STRICT_TRANS_VAR), Some(Datum::Bool(true)))
}

/// Set the NO_UNSIGNED_SUBTRACTION flag for a session (stored in UserVariables)
pub fn set_no_unsigned_subtraction(vars: &UserVariables, val: bool) {
    let mut w = vars.write();
    if val {
        w.insert(NO_UNSIGNED_SUB_VAR.to_string(), Datum::Bool(true));
    } else {
        w.remove(NO_UNSIGNED_SUB_VAR);
    }
}

/// Set the ERROR_FOR_DIVISION_BY_ZERO flag for a session (stored in UserVariables)
pub fn set_error_for_division_by_zero(vars: &UserVariables, val: bool) {
    let mut w = vars.write();
    if val {
        w.insert(ERROR_DIV_ZERO_VAR.to_string(), Datum::Bool(true));
    } else {
        w.remove(ERROR_DIV_ZERO_VAR);
    }
}

/// Get the ERROR_FOR_DIVISION_BY_ZERO flag from UserVariables
fn error_for_division_by_zero(vars: Option<&UserVariables>) -> bool {
    match vars {
        Some(v) => {
            let r = v.read();
            matches!(r.get(ERROR_DIV_ZERO_VAR), Some(Datum::Bool(true)))
        }
        None => false,
    }
}

/// Set/clear the strict DML context flag (called by Insert/Update executors)
pub fn set_strict_dml_context(vars: &UserVariables, val: bool) {
    let mut w = vars.write();
    if val {
        w.insert(STRICT_DML_CONTEXT_VAR.to_string(), Datum::Bool(true));
    } else {
        w.remove(STRICT_DML_CONTEXT_VAR);
    }
}

/// RAII guard that sets strict DML context on creation and clears on drop.
/// Ensures the flag is always cleared, even on early returns or errors.
pub struct StrictDmlGuard {
    vars: UserVariables,
}

impl StrictDmlGuard {
    pub fn new(vars: &UserVariables) -> Self {
        set_strict_dml_context(vars, true);
        StrictDmlGuard { vars: vars.clone() }
    }
}

impl Drop for StrictDmlGuard {
    fn drop(&mut self) {
        set_strict_dml_context(&self.vars, false);
    }
}

/// Internal variable name for `div_precision_increment` (0..=30, default 4).
pub const DIV_PRECISION_INCREMENT_VAR: &str = "__sys_div_precision_increment";

/// Internal variable name for the session's `default_storage_engine` (default `"RooDB"`).
pub const DEFAULT_STORAGE_ENGINE_VAR: &str = "__sys_default_storage_engine";

/// Internal variable name for `--sysdate-is-now` (when `true`, `SYSDATE()` aliases `NOW()`).
pub const SYSDATE_IS_NOW_VAR: &str = "__sys_sysdate_is_now";

fn is_sysdate_is_now(vars: Option<&UserVariables>) -> bool {
    let Some(vars) = vars else {
        return false;
    };
    let r = vars.read();
    matches!(r.get(SYSDATE_IS_NOW_VAR), Some(Datum::Bool(true)))
}

/// Normalize well-known MySQL storage engine names to their canonical casing.
pub fn canonical_storage_engine_name(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("innodb") {
        "InnoDB".to_string()
    } else if trimmed.eq_ignore_ascii_case("roodb") {
        "RooDB".to_string()
    } else if trimmed.eq_ignore_ascii_case("myisam") {
        "MyISAM".to_string()
    } else if trimmed.eq_ignore_ascii_case("memory") || trimmed.eq_ignore_ascii_case("heap") {
        "MEMORY".to_string()
    } else if trimmed.is_empty() {
        "RooDB".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Read the session's effective storage engine name (`"RooDB"` by default).
pub fn effective_storage_engine_from_vars(vars: &UserVariables) -> String {
    let r = vars.read();
    match r.get(DEFAULT_STORAGE_ENGINE_VAR) {
        Some(Datum::String(s)) if !s.is_empty() => canonical_storage_engine_name(s),
        _ => "RooDB".to_string(),
    }
}

/// Session sql_mode flags hoisted once per batch/statement so hot-path
/// binary evaluation does not lock `UserVariables` on every operator.
#[derive(Debug, Clone, Copy)]
pub struct StrictFlags {
    pub strict_trans_tables: bool,
    pub strict_dml: bool,
    pub no_unsigned_subtraction: bool,
    pub error_for_division_by_zero: bool,
    pub div_precision_increment: u8,
}

impl Default for StrictFlags {
    fn default() -> Self {
        Self {
            strict_trans_tables: false,
            strict_dml: false,
            no_unsigned_subtraction: false,
            error_for_division_by_zero: false,
            div_precision_increment: 4,
        }
    }
}

impl StrictFlags {
    /// Snapshot all strict/sql_mode flags under a single read lock.
    pub fn from_vars(vars: &UserVariables) -> Self {
        let r = vars.read();
        let div_inc = match r.get(DIV_PRECISION_INCREMENT_VAR) {
            Some(Datum::Int(v)) => (*v).clamp(0, 30) as u8,
            Some(Datum::UnsignedInt(v)) => (*v).min(30) as u8,
            _ => 4,
        };
        Self {
            strict_trans_tables: matches!(r.get(STRICT_TRANS_VAR), Some(Datum::Bool(true))),
            strict_dml: matches!(r.get(STRICT_DML_CONTEXT_VAR), Some(Datum::Bool(true))),
            no_unsigned_subtraction: matches!(r.get(NO_UNSIGNED_SUB_VAR), Some(Datum::Bool(true))),
            error_for_division_by_zero: matches!(
                r.get(ERROR_DIV_ZERO_VAR),
                Some(Datum::Bool(true))
            ),
            div_precision_increment: div_inc,
        }
    }

    pub(crate) fn from_opt_vars(vars: Option<&UserVariables>) -> Self {
        match vars {
            Some(v) => Self::from_vars(v),
            None => Self::default(),
        }
    }
}

/// Check if we're in a strict DML context (INSERT/UPDATE with strict mode)
fn in_strict_dml_context(vars: Option<&UserVariables>) -> bool {
    match vars {
        Some(v) => {
            let r = v.read();
            matches!(r.get(STRICT_DML_CONTEXT_VAR), Some(Datum::Bool(true)))
        }
        None => false,
    }
}

/// Evaluate a binary operation.
/// `vars` is optional — when provided, sql_mode flags (e.g. NO_UNSIGNED_SUBTRACTION) apply.
pub fn eval_binary_op(op: &BinaryOp, left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    eval_binary_op_ex(op, left, right, None)
}

fn eval_binary_op_ex(
    op: &BinaryOp,
    left: &Datum,
    right: &Datum,
    vars: Option<&UserVariables>,
) -> ExecutorResult<Datum> {
    let flags = if matches!(
        op,
        BinaryOp::Add
            | BinaryOp::Sub
            | BinaryOp::Mul
            | BinaryOp::Div
            | BinaryOp::Mod
            | BinaryOp::IntDiv
    ) {
        StrictFlags::from_opt_vars(vars)
    } else {
        StrictFlags::default()
    };
    eval_binary_op_with_flags(
        op,
        left,
        right,
        flags,
        crate::collation::CollationId::DEFAULT,
    )
}

pub(crate) fn eval_binary_op_with_flags(
    op: &BinaryOp,
    left: &Datum,
    right: &Datum,
    flags: StrictFlags,
    collation: crate::collation::CollationId,
) -> ExecutorResult<Datum> {
    // Handle NULL propagation for most operations
    // Geometry in arithmetic/DIV is always an error (MySQL: "Incorrect arguments to ...")
    if matches!(
        op,
        BinaryOp::Add
            | BinaryOp::Sub
            | BinaryOp::Mul
            | BinaryOp::Div
            | BinaryOp::Mod
            | BinaryOp::IntDiv
    ) && (matches!(left, Datum::Geometry(_)) || matches!(right, Datum::Geometry(_)))
    {
        let op_name = match op {
            BinaryOp::IntDiv => "DIV",
            BinaryOp::Add => "+",
            BinaryOp::Sub => "-",
            BinaryOp::Mul => "*",
            BinaryOp::Div => "/",
            BinaryOp::Mod => "MOD",
            _ => "operator",
        };
        return Err(ExecutorError::InvalidOperation(format!(
            "Incorrect arguments to {}",
            op_name
        )));
    }

    if matches!(
        op,
        BinaryOp::Add
            | BinaryOp::Sub
            | BinaryOp::Mul
            | BinaryOp::Div
            | BinaryOp::Mod
            | BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
            | BinaryOp::Like
            | BinaryOp::NotLike
            | BinaryOp::BitwiseOr
            | BinaryOp::BitwiseAnd
            | BinaryOp::BitwiseXor
            | BinaryOp::ShiftLeft
            | BinaryOp::ShiftRight
            | BinaryOp::IntDiv
    ) && (left.is_null() || right.is_null())
    {
        return Ok(Datum::Null);
    }

    // Coerce hex literals (Bytes) to integer when compared with numeric types
    let coerced_left;
    let coerced_right;
    let left = if matches!(left, Datum::Bytes(_))
        && matches!(
            right,
            Datum::Int(_) | Datum::UnsignedInt(_) | Datum::Float(_)
        ) {
        coerced_left = bytes_to_int(left);
        &coerced_left
    } else {
        left
    };
    let right = if matches!(right, Datum::Bytes(_))
        && matches!(
            left,
            Datum::Int(_) | Datum::UnsignedInt(_) | Datum::Float(_)
        ) {
        coerced_right = bytes_to_int(right);
        &coerced_right
    } else {
        right
    };

    // In strict DML context (INSERT/UPDATE), non-numeric strings in arithmetic
    // must raise ER_TRUNCATED_WRONG_VALUE (1292) instead of silently becoming 0
    if matches!(
        op,
        BinaryOp::Add
            | BinaryOp::Sub
            | BinaryOp::Mul
            | BinaryOp::Div
            | BinaryOp::Mod
            | BinaryOp::IntDiv
    ) && flags.strict_dml
        && flags.strict_trans_tables
    {
        for operand in [left, right] {
            if let Datum::String(s) = operand {
                let trimmed = s.trim();
                if !trimmed.is_empty() && trimmed.parse::<f64>().is_err() {
                    // Leading digits might exist (e.g. "123abc" → 123) but MySQL
                    // still raises TRUNCATED_WRONG_VALUE in strict mode
                    return Err(ExecutorError::TruncatedWrongValue(format!(
                        "Truncated incorrect DOUBLE value: '{}'",
                        trimmed
                    )));
                }
            }
        }
    }

    // Coerce Bool to Int when comparing with Bit (MySQL: TRUE=1, FALSE=0)
    let coerced = match (left, right) {
        (Datum::Bit { .. }, Datum::Bool(b)) => {
            Some((None, Some(Datum::Int(if *b { 1 } else { 0 }))))
        }
        (Datum::Bool(b), Datum::Bit { .. }) => {
            Some((Some(Datum::Int(if *b { 1 } else { 0 })), None))
        }
        _ => None,
    };
    let left = coerced
        .as_ref()
        .and_then(|(l, _)| l.as_ref())
        .unwrap_or(left);
    let right = coerced
        .as_ref()
        .and_then(|(_, r)| r.as_ref())
        .unwrap_or(right);

    match op {
        // Arithmetic
        BinaryOp::Add => eval_add(left, right),
        BinaryOp::Sub => eval_sub(left, right, flags.no_unsigned_subtraction),
        BinaryOp::Mul => eval_mul(left, right),
        BinaryOp::Div => eval_div(left, right, flags.div_precision_increment),
        BinaryOp::Mod => eval_mod(left, right),

        // Comparison
        BinaryOp::Eq => Ok(Datum::Bool(left.sql_eq(right, collation))),
        BinaryOp::NotEq => Ok(Datum::Bool(!left.sql_eq(right, collation))),
        BinaryOp::Lt => Ok(Datum::Bool(left.sql_cmp(right, collation).is_lt())),
        BinaryOp::LtEq => Ok(Datum::Bool(left.sql_cmp(right, collation).is_le())),
        BinaryOp::Gt => Ok(Datum::Bool(left.sql_cmp(right, collation).is_gt())),
        BinaryOp::GtEq => Ok(Datum::Bool(left.sql_cmp(right, collation).is_ge())),

        // Logical - special NULL handling for AND/OR
        BinaryOp::And => eval_and(left, right),
        BinaryOp::Or => eval_or(left, right),

        // String
        BinaryOp::Like => left
            .like(right, collation)
            .ok_or_else(|| ExecutorError::InvalidOperation("LIKE requires strings".to_string())),
        BinaryOp::NotLike => {
            let result = left.like(right, collation).ok_or_else(|| {
                ExecutorError::InvalidOperation("NOT LIKE requires strings".to_string())
            })?;
            match result {
                Datum::Bool(b) => Ok(Datum::Bool(!b)),
                Datum::Null => Ok(Datum::Null),
                _ => Err(ExecutorError::InvalidOperation(
                    "LIKE produced non-bool".to_string(),
                )),
            }
        }

        // Bitwise
        BinaryOp::BitwiseOr => eval_bitwise_or(left, right),
        BinaryOp::BitwiseAnd => eval_bitwise_and(left, right),
        BinaryOp::BitwiseXor => eval_bitwise_xor(left, right),
        BinaryOp::ShiftLeft => eval_shift_left(left, right),
        BinaryOp::ShiftRight => eval_shift_right(left, right),

        // Integer division (DIV)
        BinaryOp::IntDiv => eval_int_div(left, right),

        // Logical XOR (with three-valued logic)
        BinaryOp::Xor => eval_xor(left, right),

        // NULL-safe equality (<=>)
        BinaryOp::Spaceship => Ok(Datum::Bool(eval_spaceship(left, right, collation))),

        // Assignment (:=) — handled at the top level in evaluate()
        BinaryOp::Assign => Err(ExecutorError::InvalidOperation(
            "Assignment operator handled at expression level".to_string(),
        )),
    }
}

/// Check if a float result overflows in integer-promoted context.
/// For Int+Float, UnsignedInt+Float etc., values beyond BIGINT UNSIGNED
/// max (~1.8e19) are rejected (MySQL semantics).
fn check_float_overflow(v: f64) -> ExecutorResult<Datum> {
    if v.is_infinite() {
        Err(ExecutorError::DataOutOfRange(
            "DOUBLE value is out of range".to_string(),
        ))
    } else if v.abs() > 1.844_674_407_370_955e19 {
        Err(ExecutorError::DataOutOfRange(
            "BIGINT UNSIGNED value is out of range".to_string(),
        ))
    } else {
        Ok(Datum::Float(v))
    }
}

/// Convert float to i64, raising DataOutOfRange if it exceeds BIGINT range.
fn checked_float_to_int(v: f64) -> ExecutorResult<Datum> {
    if v > i64::MAX as f64 || v < i64::MIN as f64 || v.is_infinite() || v.is_nan() {
        Err(ExecutorError::DataOutOfRange(
            "BIGINT value is out of range".to_string(),
        ))
    } else {
        Ok(Datum::Int(v as i64))
    }
}

/// Promote Bit and String to numeric types for arithmetic operations (MySQL implicit coercion).
/// Convert a byte slice (big-endian) to a u64 for numeric context.
/// MySQL interprets hex literals as big-endian unsigned integers in numeric contexts.
/// Bytes beyond the first 8 are silently ignored (only the last 8 bytes matter for u64).
fn bytes_to_u64(b: &[u8]) -> u64 {
    let start = if b.len() > 8 { b.len() - 8 } else { 0 };
    b[start..]
        .iter()
        .fold(0u64, |acc, &byte| (acc << 8) | byte as u64)
}

/// Parse a canonical ISO DATE (`YYYY-MM-DD`) or DATETIME (`YYYY-MM-DD HH:MM:SS[.frac]`)
/// string into MySQL's numeric representation (`YYYYMMDD`, `YYYYMMDDHHMMSS`, or
/// `Decimal(YYYYMMDDHHMMSS.frac)`).
fn parse_iso_temporal_to_numeric(s: &str) -> Option<Datum> {
    if !s.is_ascii() {
        return None;
    }
    let bytes = s.as_bytes();
    if bytes.len() < 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let y: i64 = s[0..4].parse().ok()?;
    let mo: i64 = s[5..7].parse().ok()?;
    let d: i64 = s[8..10].parse().ok()?;
    if bytes.len() == 10 {
        return Some(Datum::Int(y * 10_000 + mo * 100 + d));
    }
    if bytes.len() < 19
        || !matches!(bytes[10], b' ' | b'T')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let h: i64 = s[11..13].parse().ok()?;
    let mi: i64 = s[14..16].parse().ok()?;
    let sec: i64 = s[17..19].parse().ok()?;
    let whole = y * 10_000_000_000 + mo * 100_000_000 + d * 1_000_000 + h * 10_000 + mi * 100 + sec;
    if bytes.len() == 19 {
        return Some(Datum::Int(whole));
    }
    if bytes[19] != b'.' {
        return None;
    }
    let frac = &s[20..];
    if frac.is_empty() || frac.len() > 6 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let frac_val: i128 = frac.parse().ok()?;
    let scale = frac.len() as u8;
    let mult = 10i128.pow(u32::from(scale));
    Some(Datum::Decimal {
        value: i128::from(whole) * mult + frac_val,
        scale,
    })
}

fn promote_to_numeric(d: &Datum) -> std::borrow::Cow<'_, Datum> {
    match d {
        // MySQL: TRUE=1, FALSE=0 in numeric context
        Datum::Bool(b) => std::borrow::Cow::Owned(Datum::Int(if *b { 1 } else { 0 })),
        Datum::Bit { value, .. } => std::borrow::Cow::Owned(Datum::UnsignedInt(*value)),
        Datum::Decimal { .. } => std::borrow::Cow::Borrowed(d),
        // MySQL: hex literals (Bytes) become unsigned integers in numeric context
        Datum::Bytes(b) => std::borrow::Cow::Owned(Datum::UnsignedInt(bytes_to_u64(b))),
        // MySQL: DATE/DATETIME/TIMESTAMP in numeric context becomes YYYYMMDD
        // (for midnight dates) or YYYYMMDDHHMMSS[.mmm].
        Datum::Timestamp(ms) => {
            let total_secs = ms.div_euclid(1000);
            let sub_ms = ms.rem_euclid(1000);
            let days = total_secs.div_euclid(86_400);
            let day_secs = total_secs.rem_euclid(86_400);
            let (y, mo, d) = days_from_epoch_to_ymd(days);
            let h = day_secs / 3600;
            let mi = (day_secs % 3600) / 60;
            let s = day_secs % 60;
            if h == 0 && mi == 0 && s == 0 && sub_ms == 0 {
                std::borrow::Cow::Owned(Datum::Int(y * 10_000 + i64::from(mo) * 100 + i64::from(d)))
            } else if sub_ms == 0 {
                std::borrow::Cow::Owned(Datum::Int(
                    y * 10_000_000_000
                        + i64::from(mo) * 100_000_000
                        + i64::from(d) * 1_000_000
                        + h * 10_000
                        + mi * 100
                        + s,
                ))
            } else {
                let whole = i128::from(
                    y * 10_000_000_000
                        + i64::from(mo) * 100_000_000
                        + i64::from(d) * 1_000_000
                        + h * 10_000
                        + mi * 100
                        + s,
                );
                std::borrow::Cow::Owned(Datum::Decimal {
                    value: whole * 1000 + i128::from(sub_ms),
                    scale: 3,
                })
            }
        }
        Datum::String(s) => {
            // MySQL coerces strings to numbers in arithmetic: "123.5" → 123.5, "abc" → 0
            let trimmed = s.trim();
            if let Ok(f) = trimmed.parse::<f64>() {
                if f.fract() == 0.0
                    && !trimmed.contains('.')
                    && !trimmed.contains('e')
                    && !trimmed.contains('E')
                {
                    if let Ok(i) = trimmed.parse::<i64>() {
                        return std::borrow::Cow::Owned(Datum::Int(i));
                    }
                }
                std::borrow::Cow::Owned(Datum::Float(f))
            } else {
                std::borrow::Cow::Owned(Datum::Int(parse_leading_int(trimmed)))
            }
        }
        other => std::borrow::Cow::Borrowed(other),
    }
}

fn eval_add(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    let left = promote_to_numeric(left);
    let right = promote_to_numeric(right);
    match (left.as_ref(), right.as_ref()) {
        (Datum::Int(a), Datum::Int(b)) => a.checked_add(*b).map(Datum::Int).ok_or_else(|| {
            ExecutorError::DataOutOfRange("BIGINT value is out of range".to_string())
        }),
        (Datum::UnsignedInt(a), Datum::UnsignedInt(b)) => {
            a.checked_add(*b).map(Datum::UnsignedInt).ok_or_else(|| {
                ExecutorError::DataOutOfRange("BIGINT UNSIGNED value is out of range".to_string())
            })
        }
        (Datum::Int(a), Datum::UnsignedInt(b)) | (Datum::UnsignedInt(b), Datum::Int(a)) => {
            let result = (*b as i128) + (*a as i128);
            if result < 0 || result > u64::MAX as i128 {
                Err(ExecutorError::DataOutOfRange(
                    "BIGINT UNSIGNED value is out of range".to_string(),
                ))
            } else {
                Ok(Datum::UnsignedInt(result as u64))
            }
        }
        (Datum::Float(a), Datum::Float(b)) => check_float_overflow(a + b),
        (Datum::Int(a), Datum::Float(b)) | (Datum::Float(b), Datum::Int(a)) => {
            check_float_overflow(*a as f64 + b)
        }
        (Datum::UnsignedInt(a), Datum::Float(b)) | (Datum::Float(b), Datum::UnsignedInt(a)) => {
            check_float_overflow(*a as f64 + b)
        }
        // Decimal arithmetic
        (
            Datum::Decimal {
                value: a,
                scale: sa,
            },
            Datum::Decimal {
                value: b,
                scale: sb,
            },
        ) => {
            let (a_norm, b_norm, result_scale) = normalize_decimal_scales(*a, *sa, *b, *sb)
                .ok_or_else(|| {
                    ExecutorError::DataOutOfRange("DECIMAL value is out of range".to_string())
                })?;
            match a_norm.checked_add(b_norm) {
                Some(v) => {
                    // For integer-valued decimals (scale 0), check BIGINT range
                    if result_scale == 0
                        && (v > i64::MAX as i128 || v < i64::MIN as i128)
                        && (*sa == 0 && *sb == 0)
                    {
                        return Err(ExecutorError::DataOutOfRange(
                            "BIGINT value is out of range".to_string(),
                        ));
                    }
                    Ok(Datum::Decimal {
                        value: v,
                        scale: result_scale,
                    })
                }
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { value: d, scale: s }, Datum::Int(i))
        | (Datum::Int(i), Datum::Decimal { value: d, scale: s }) => {
            let i_scaled = (*i as i128).checked_mul(10i128.pow(*s as u32));
            match i_scaled.and_then(|is| d.checked_add(is)) {
                Some(v) => {
                    // For integer-valued decimals (scale 0), check BIGINT range
                    if *s == 0 && (v > i64::MAX as i128 || v < i64::MIN as i128) {
                        return Err(ExecutorError::DataOutOfRange(
                            "BIGINT value is out of range".to_string(),
                        ));
                    }
                    Ok(Datum::Decimal {
                        value: v,
                        scale: *s,
                    })
                }
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { value: d, scale: s }, Datum::UnsignedInt(u))
        | (Datum::UnsignedInt(u), Datum::Decimal { value: d, scale: s }) => {
            let u_scaled = (*u as i128).checked_mul(10i128.pow(*s as u32));
            match u_scaled.and_then(|us| d.checked_add(us)) {
                Some(v) => Ok(Datum::Decimal {
                    value: v,
                    scale: *s,
                }),
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { .. }, Datum::Float(_)) | (Datum::Float(_), Datum::Decimal { .. }) => {
            let a = left.as_float().unwrap();
            let b = right.as_float().unwrap();
            check_float_overflow(a + b)
        }
        (Datum::String(a), Datum::String(b)) => Ok(Datum::String(format!("{}{}", a, b))),
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot add {:?} and {:?}",
            left, right
        ))),
    }
}

fn eval_sub(left: &Datum, right: &Datum, no_unsigned_sub: bool) -> ExecutorResult<Datum> {
    let left = promote_to_numeric(left);
    let right = promote_to_numeric(right);

    // When NO_UNSIGNED_SUBTRACTION is active, mixed/unsigned subtraction produces signed result
    if no_unsigned_sub {
        match (left.as_ref(), right.as_ref()) {
            (Datum::UnsignedInt(a), Datum::UnsignedInt(b)) => {
                let result = (*a as i128) - (*b as i128);
                if result > i64::MAX as i128 || result < i64::MIN as i128 {
                    return Err(ExecutorError::DataOutOfRange(
                        "BIGINT value is out of range".to_string(),
                    ));
                }
                return Ok(Datum::Int(result as i64));
            }
            (Datum::UnsignedInt(a), Datum::Int(b)) => {
                let result = (*a as i128) - (*b as i128);
                if result > i64::MAX as i128 || result < i64::MIN as i128 {
                    return Err(ExecutorError::DataOutOfRange(
                        "BIGINT value is out of range".to_string(),
                    ));
                }
                return Ok(Datum::Int(result as i64));
            }
            (Datum::Int(a), Datum::UnsignedInt(b)) => {
                let result = (*a as i128) - (*b as i128);
                if result > i64::MAX as i128 || result < i64::MIN as i128 {
                    return Err(ExecutorError::DataOutOfRange(
                        "BIGINT value is out of range".to_string(),
                    ));
                }
                return Ok(Datum::Int(result as i64));
            }
            _ => {} // fall through to normal path
        }
    }

    match (left.as_ref(), right.as_ref()) {
        (Datum::Int(a), Datum::Int(b)) => a.checked_sub(*b).map(Datum::Int).ok_or_else(|| {
            ExecutorError::DataOutOfRange("BIGINT value is out of range".to_string())
        }),
        (Datum::UnsignedInt(a), Datum::UnsignedInt(b)) => {
            a.checked_sub(*b).map(Datum::UnsignedInt).ok_or_else(|| {
                ExecutorError::DataOutOfRange("BIGINT UNSIGNED value is out of range".to_string())
            })
        }
        (Datum::UnsignedInt(a), Datum::Int(b)) => {
            let result = (*a as i128) - (*b as i128);
            if result < 0 || result > u64::MAX as i128 {
                Err(ExecutorError::DataOutOfRange(
                    "BIGINT UNSIGNED value is out of range".to_string(),
                ))
            } else {
                Ok(Datum::UnsignedInt(result as u64))
            }
        }
        (Datum::Int(a), Datum::UnsignedInt(b)) => {
            let result = (*a as i128) - (*b as i128);
            if result < 0 || result > u64::MAX as i128 {
                Err(ExecutorError::DataOutOfRange(
                    "BIGINT UNSIGNED value is out of range".to_string(),
                ))
            } else {
                Ok(Datum::UnsignedInt(result as u64))
            }
        }
        (Datum::Float(a), Datum::Float(b)) => check_float_overflow(a - b),
        (Datum::Int(a), Datum::Float(b)) => check_float_overflow(*a as f64 - b),
        (Datum::Float(a), Datum::Int(b)) => check_float_overflow(a - *b as f64),
        (Datum::UnsignedInt(a), Datum::Float(b)) => check_float_overflow(*a as f64 - b),
        (Datum::Float(a), Datum::UnsignedInt(b)) => check_float_overflow(a - *b as f64),
        // Decimal subtraction
        (
            Datum::Decimal {
                value: a,
                scale: sa,
            },
            Datum::Decimal {
                value: b,
                scale: sb,
            },
        ) => {
            let (a_norm, b_norm, result_scale) = normalize_decimal_scales(*a, *sa, *b, *sb)
                .ok_or_else(|| {
                    ExecutorError::DataOutOfRange("DECIMAL value is out of range".to_string())
                })?;
            match a_norm.checked_sub(b_norm) {
                Some(v) => {
                    if result_scale == 0
                        && (v > i64::MAX as i128 || v < i64::MIN as i128)
                        && (*sa == 0 && *sb == 0)
                    {
                        return Err(ExecutorError::DataOutOfRange(
                            "BIGINT value is out of range".to_string(),
                        ));
                    }
                    Ok(Datum::Decimal {
                        value: v,
                        scale: result_scale,
                    })
                }
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { value: d, scale: s }, Datum::Int(i)) => {
            let i_scaled = (*i as i128).checked_mul(10i128.pow(*s as u32));
            match i_scaled.and_then(|is| d.checked_sub(is)) {
                Some(v) => {
                    if *s == 0 && (v > i64::MAX as i128 || v < i64::MIN as i128) {
                        return Err(ExecutorError::DataOutOfRange(
                            "BIGINT value is out of range".to_string(),
                        ));
                    }
                    Ok(Datum::Decimal {
                        value: v,
                        scale: *s,
                    })
                }
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::Int(i), Datum::Decimal { value: d, scale: s }) => {
            let i_scaled = (*i as i128).checked_mul(10i128.pow(*s as u32));
            match i_scaled.and_then(|is| is.checked_sub(*d)) {
                Some(v) => {
                    if *s == 0 && (v > i64::MAX as i128 || v < i64::MIN as i128) {
                        return Err(ExecutorError::DataOutOfRange(
                            "BIGINT value is out of range".to_string(),
                        ));
                    }
                    Ok(Datum::Decimal {
                        value: v,
                        scale: *s,
                    })
                }
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { value: d, scale: s }, Datum::UnsignedInt(u)) => {
            let u_scaled = (*u as i128).checked_mul(10i128.pow(*s as u32));
            match u_scaled.and_then(|us| d.checked_sub(us)) {
                Some(v) => Ok(Datum::Decimal {
                    value: v,
                    scale: *s,
                }),
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::UnsignedInt(u), Datum::Decimal { value: d, scale: s }) => {
            let u_scaled = (*u as i128).checked_mul(10i128.pow(*s as u32));
            match u_scaled.and_then(|us| us.checked_sub(*d)) {
                Some(v) => Ok(Datum::Decimal {
                    value: v,
                    scale: *s,
                }),
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { .. }, Datum::Float(_)) | (Datum::Float(_), Datum::Decimal { .. }) => {
            let a = left.as_float().unwrap();
            let b = right.as_float().unwrap();
            check_float_overflow(a - b)
        }
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot subtract {:?} from {:?}",
            right, left
        ))),
    }
}

fn eval_mul(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    let left = promote_to_numeric(left);
    let right = promote_to_numeric(right);
    match (left.as_ref(), right.as_ref()) {
        (Datum::Int(a), Datum::Int(b)) => a.checked_mul(*b).map(Datum::Int).ok_or_else(|| {
            ExecutorError::DataOutOfRange("BIGINT value is out of range".to_string())
        }),
        (Datum::UnsignedInt(a), Datum::UnsignedInt(b)) => {
            a.checked_mul(*b).map(Datum::UnsignedInt).ok_or_else(|| {
                ExecutorError::DataOutOfRange("BIGINT UNSIGNED value is out of range".to_string())
            })
        }
        (Datum::Int(a), Datum::UnsignedInt(b)) | (Datum::UnsignedInt(b), Datum::Int(a)) => {
            let result = (*a as i128) * (*b as i128);
            if result < 0 || result > u64::MAX as i128 {
                Err(ExecutorError::DataOutOfRange(
                    "BIGINT UNSIGNED value is out of range".to_string(),
                ))
            } else {
                Ok(Datum::UnsignedInt(result as u64))
            }
        }
        (Datum::Float(a), Datum::Float(b)) => check_float_overflow(a * b),
        (Datum::Int(a), Datum::Float(b)) | (Datum::Float(b), Datum::Int(a)) => {
            check_float_overflow(*a as f64 * b)
        }
        (Datum::UnsignedInt(a), Datum::Float(b)) | (Datum::Float(b), Datum::UnsignedInt(a)) => {
            check_float_overflow(*a as f64 * b)
        }
        // Decimal multiplication
        (
            Datum::Decimal {
                value: a,
                scale: sa,
            },
            Datum::Decimal {
                value: b,
                scale: sb,
            },
        ) => match a.checked_mul(*b) {
            Some(v) => Ok(Datum::Decimal {
                value: v,
                scale: sa + sb,
            }),
            None => Err(ExecutorError::DataOutOfRange(
                "DECIMAL value is out of range".to_string(),
            )),
        },
        (Datum::Decimal { value: d, scale: s }, Datum::Int(i))
        | (Datum::Int(i), Datum::Decimal { value: d, scale: s }) => {
            match d.checked_mul(*i as i128) {
                Some(v) => Ok(Datum::Decimal {
                    value: v,
                    scale: *s,
                }),
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { value: d, scale: s }, Datum::UnsignedInt(u))
        | (Datum::UnsignedInt(u), Datum::Decimal { value: d, scale: s }) => {
            match d.checked_mul(*u as i128) {
                Some(v) => Ok(Datum::Decimal {
                    value: v,
                    scale: *s,
                }),
                None => Err(ExecutorError::DataOutOfRange(
                    "DECIMAL value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { .. }, Datum::Float(_)) | (Datum::Float(_), Datum::Decimal { .. }) => {
            let a = left.as_float().unwrap();
            let b = right.as_float().unwrap();
            check_float_overflow(a * b)
        }
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot multiply {:?} and {:?}",
            left, right
        ))),
    }
}

fn eval_div(left: &Datum, right: &Datum, div_precision_increment: u8) -> ExecutorResult<Datum> {
    let left = promote_to_numeric(left);
    let right = promote_to_numeric(right);
    // Division by zero returns NULL (MySQL semantics)
    match right.as_ref() {
        Datum::Int(0) => return Ok(Datum::Null),
        Datum::UnsignedInt(0) => return Ok(Datum::Null),
        Datum::Float(f) if *f == 0.0 => return Ok(Datum::Null),
        Datum::Decimal { value: v, .. } if *v == 0 => return Ok(Datum::Null),
        _ => {}
    }

    let as_exact_decimal = |d: &Datum| -> Option<(i128, u8)> {
        match d {
            Datum::Int(v) => Some((i128::from(*v), 0)),
            Datum::UnsignedInt(v) | Datum::Bit { value: v, .. } => Some((i128::from(*v), 0)),
            Datum::Bool(b) => Some((i128::from(*b), 0)),
            Datum::Decimal { value, scale } => Some((*value, *scale)),
            _ => None,
        }
    };

    if let (Some((a, sa)), Some((b, sb))) = (
        as_exact_decimal(left.as_ref()),
        as_exact_decimal(right.as_ref()),
    ) {
        // MySQL 8.0 exact DECIMAL division:
        // result_scale = min(30, left_scale + @@div_precision_increment), rounded half-away-from-zero.
        let result_scale = sa.saturating_add(div_precision_increment).min(30);
        let scale_diff = i32::from(result_scale) + i32::from(sb) - i32::from(sa);
        if (0..=38).contains(&scale_diff) {
            if let Some(factor) = 10_i128.checked_pow(scale_diff as u32) {
                if let Some(scaled_a) = a.checked_mul(factor) {
                    let q = scaled_a / b;
                    let rem = scaled_a % b;
                    let round_up = rem
                        .unsigned_abs()
                        .checked_mul(2)
                        .is_some_and(|r2| r2 >= b.unsigned_abs());
                    let rounded = if round_up {
                        if (scaled_a >= 0) == (b >= 0) {
                            q.saturating_add(1)
                        } else {
                            q.saturating_sub(1)
                        }
                    } else {
                        q
                    };
                    return Ok(Datum::Decimal {
                        value: rounded,
                        scale: result_scale,
                    });
                }
            }
        }
        let fa = left.as_float().unwrap();
        let fb = right.as_float().unwrap();
        return check_float_overflow(fa / fb);
    }

    match (left.as_ref(), right.as_ref()) {
        (Datum::Float(a), Datum::Float(b)) => check_float_overflow(a / b),
        (Datum::Int(a), Datum::Float(b)) => check_float_overflow(*a as f64 / b),
        (Datum::Float(a), Datum::Int(b)) => check_float_overflow(a / *b as f64),
        (Datum::UnsignedInt(a), Datum::Float(b)) => check_float_overflow(*a as f64 / b),
        (Datum::Float(a), Datum::UnsignedInt(b)) => check_float_overflow(a / *b as f64),
        (Datum::Decimal { .. }, _) | (_, Datum::Decimal { .. }) => {
            let a = left.as_float().unwrap();
            let b = right.as_float().unwrap();
            check_float_overflow(a / b)
        }
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot divide {:?} by {:?}",
            left, right
        ))),
    }
}

fn eval_mod(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    let left = promote_to_numeric(left);
    let right = promote_to_numeric(right);
    // Modulo by zero returns NULL (MySQL semantics)
    match right.as_ref() {
        Datum::Int(0) => return Ok(Datum::Null),
        Datum::UnsignedInt(0) => return Ok(Datum::Null),
        Datum::Float(f) if *f == 0.0 => return Ok(Datum::Null),
        Datum::Decimal { value: v, .. } if *v == 0 => return Ok(Datum::Null),
        _ => {}
    }

    // Use checked_rem for Int/Int to avoid panic on i64::MIN % -1.
    match (left.as_ref(), right.as_ref()) {
        (Datum::Int(a), Datum::Int(b)) => Ok(Datum::Int(a.checked_rem(*b).unwrap_or(0))),
        (Datum::UnsignedInt(a), Datum::UnsignedInt(b)) => Ok(Datum::UnsignedInt(a % b)),
        (Datum::Int(a), Datum::UnsignedInt(b)) => Ok(Datum::UnsignedInt((*a as u64) % b)),
        (Datum::UnsignedInt(a), Datum::Int(b)) => Ok(Datum::UnsignedInt(a % (*b as u64))),
        (Datum::Float(a), Datum::Float(b)) => Ok(Datum::Float(a % b)),
        (Datum::Int(a), Datum::Float(b)) => Ok(Datum::Float(*a as f64 % b)),
        (Datum::Float(a), Datum::Int(b)) => Ok(Datum::Float(a % *b as f64)),
        (Datum::UnsignedInt(a), Datum::Float(b)) => Ok(Datum::Float(*a as f64 % b)),
        (Datum::Float(a), Datum::UnsignedInt(b)) => Ok(Datum::Float(a % *b as f64)),
        // Decimal modulo
        (
            Datum::Decimal {
                value: a,
                scale: sa,
            },
            Datum::Decimal {
                value: b,
                scale: sb,
            },
        ) => {
            let (a_norm, b_norm, result_scale) = normalize_decimal_scales(*a, *sa, *b, *sb)
                .ok_or_else(|| {
                    ExecutorError::DataOutOfRange("DECIMAL value is out of range".to_string())
                })?;
            Ok(Datum::Decimal {
                value: a_norm.checked_rem(b_norm).unwrap_or(0),
                scale: result_scale,
            })
        }
        // Decimal % Int (exact)
        (Datum::Decimal { value: d, scale: s }, Datum::Int(i)) => {
            let i_scaled = (*i as i128)
                .checked_mul(10i128.pow(*s as u32))
                .ok_or_else(|| {
                    ExecutorError::DataOutOfRange("DECIMAL value is out of range".to_string())
                })?;
            Ok(Datum::Decimal {
                value: d.checked_rem(i_scaled).unwrap_or(0),
                scale: *s,
            })
        }
        (Datum::Int(i), Datum::Decimal { value: d, scale: s }) => {
            let i_scaled = (*i as i128)
                .checked_mul(10i128.pow(*s as u32))
                .ok_or_else(|| {
                    ExecutorError::DataOutOfRange("DECIMAL value is out of range".to_string())
                })?;
            Ok(Datum::Decimal {
                value: i_scaled.checked_rem(*d).unwrap_or(0),
                scale: *s,
            })
        }
        (Datum::Decimal { value: d, scale: s }, Datum::UnsignedInt(u)) => {
            let u_scaled = (*u as i128)
                .checked_mul(10i128.pow(*s as u32))
                .ok_or_else(|| {
                    ExecutorError::DataOutOfRange("DECIMAL value is out of range".to_string())
                })?;
            Ok(Datum::Decimal {
                value: d.checked_rem(u_scaled).unwrap_or(0),
                scale: *s,
            })
        }
        (Datum::UnsignedInt(u), Datum::Decimal { value: d, scale: s }) => {
            let u_scaled = (*u as i128)
                .checked_mul(10i128.pow(*s as u32))
                .ok_or_else(|| {
                    ExecutorError::DataOutOfRange("DECIMAL value is out of range".to_string())
                })?;
            Ok(Datum::Decimal {
                value: u_scaled.checked_rem(*d).unwrap_or(0),
                scale: *s,
            })
        }
        (Datum::Decimal { .. }, Datum::Float(_)) | (Datum::Float(_), Datum::Decimal { .. }) => {
            let a = left.as_float().unwrap();
            let b = right.as_float().unwrap();
            Ok(Datum::Float(a % b))
        }
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot compute modulo of {:?} and {:?}",
            left, right
        ))),
    }
}

/// Normalize two decimal values to the same scale, returning (a_scaled, b_scaled, result_scale).
/// Returns None if the scaling multiplication overflows i128.
fn normalize_decimal_scales(a: i128, sa: u8, b: i128, sb: u8) -> Option<(i128, i128, u8)> {
    if sa == sb {
        Some((a, b, sa))
    } else if sa < sb {
        let factor = 10i128.pow((sb - sa) as u32);
        Some((a.checked_mul(factor)?, b, sb))
    } else {
        let factor = 10i128.pow((sa - sb) as u32);
        Some((a, b.checked_mul(factor)?, sa))
    }
}

/// Parse leading integer from a string (MySQL semantics: "123abc" → 123, "abc" → 0).
/// Caller should pass pre-trimmed input.
fn parse_leading_int(s: &str) -> i64 {
    if s.is_empty() {
        return 0;
    }
    // Try full parse first
    if let Ok(v) = s.parse::<i64>() {
        return v;
    }
    if let Ok(v) = s.parse::<f64>() {
        return v as i64;
    }
    // Extract leading numeric chars
    let mut end = 0;
    let bytes = s.as_bytes();
    if !bytes.is_empty() && (bytes[0] == b'-' || bytes[0] == b'+') {
        end = 1;
    }
    while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
    }
    if end == 0 || (end == 1 && (bytes[0] == b'-' || bytes[0] == b'+')) {
        return 0;
    }
    s[..end].parse::<i64>().unwrap_or(0)
}

/// Coerce a Datum to i64 for bitwise operations (MySQL truncates floats, parses strings).
fn to_bitwise_int(d: &Datum) -> Option<i64> {
    match d {
        Datum::Int(i) => Some(*i),
        Datum::UnsignedInt(u) => Some(*u as i64),
        Datum::Float(f) => Some(*f as i64),
        Datum::Bool(b) => Some(if *b { 1 } else { 0 }),
        Datum::Bit { value, .. } => Some(*value as i64),
        Datum::Decimal { value, scale } => {
            let divisor = 10i128.pow(*scale as u32);
            Some((value / divisor) as i64)
        }
        Datum::String(s) => Some(parse_leading_int(s)),
        // MySQL: hex literals (Bytes) become unsigned integers in bitwise context
        Datum::Bytes(b) => Some(bytes_to_u64(b) as i64),
        _ => None,
    }
}

fn eval_bitwise_or(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    match (to_bitwise_int(left), to_bitwise_int(right)) {
        (Some(a), Some(b)) => Ok(Datum::Int(a | b)),
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot bitwise OR {:?} and {:?}",
            left, right
        ))),
    }
}

fn eval_bitwise_and(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    match (to_bitwise_int(left), to_bitwise_int(right)) {
        (Some(a), Some(b)) => Ok(Datum::Int(a & b)),
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot bitwise AND {:?} and {:?}",
            left, right
        ))),
    }
}

fn eval_bitwise_xor(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    match (to_bitwise_int(left), to_bitwise_int(right)) {
        (Some(a), Some(b)) => Ok(Datum::Int(a ^ b)),
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot bitwise XOR {:?} and {:?}",
            left, right
        ))),
    }
}

fn eval_shift_left(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    match (to_bitwise_int(left), to_bitwise_int(right)) {
        (Some(a), Some(b)) => {
            // MySQL treats shift count as u64; any value >= 64 gives 0
            let shift = b as u64;
            let result = if shift >= 64 {
                0u64
            } else {
                (a as u64) << shift
            };
            Ok(Datum::UnsignedInt(result))
        }
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot shift {:?} << {:?}",
            left, right
        ))),
    }
}

fn eval_shift_right(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    match (to_bitwise_int(left), to_bitwise_int(right)) {
        (Some(a), Some(b)) => {
            let shift = b as u64;
            let result = if shift >= 64 {
                0u64
            } else {
                (a as u64) >> shift
            };
            Ok(Datum::UnsignedInt(result))
        }
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot shift {:?} >> {:?}",
            left, right
        ))),
    }
}

fn eval_int_div(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    let left = promote_to_numeric(left);
    let right = promote_to_numeric(right);
    // DIV by zero returns NULL (MySQL semantics)
    match right.as_ref() {
        Datum::Int(0) => return Ok(Datum::Null),
        Datum::UnsignedInt(0) => return Ok(Datum::Null),
        Datum::Float(f) if *f == 0.0 => return Ok(Datum::Null),
        Datum::Decimal { value: v, .. } if *v == 0 => return Ok(Datum::Null),
        _ => {}
    }
    // MySQL DIV: perform float division, then truncate toward zero.
    // Use checked_div for Int/Int to avoid panic on i64::MIN / -1.
    match (left.as_ref(), right.as_ref()) {
        (Datum::Int(a), Datum::Int(b)) => match a.checked_div(*b) {
            Some(v) => Ok(Datum::Int(v)),
            None => Err(ExecutorError::DataOutOfRange(
                "BIGINT value is out of range".to_string(),
            )),
        },
        (Datum::UnsignedInt(a), Datum::UnsignedInt(b)) => Ok(Datum::UnsignedInt(a / b)),
        (Datum::Int(a), Datum::UnsignedInt(b)) => {
            if *a < 0 {
                // Negative / positive unsigned → negative result
                // Use i128 to avoid overflow
                let result = (*a as i128) / (*b as i128);
                if result < i64::MIN as i128 || result > i64::MAX as i128 {
                    Err(ExecutorError::DataOutOfRange(
                        "BIGINT value is out of range".to_string(),
                    ))
                } else {
                    Ok(Datum::Int(result as i64))
                }
            } else {
                // Both non-negative: safe to use unsigned
                Ok(Datum::UnsignedInt(*a as u64 / *b))
            }
        }
        (Datum::UnsignedInt(a), Datum::Int(b)) => {
            if *b < 0 {
                // Unsigned / negative → negative result
                let result = -(*a as i128 / (-*b as i128));
                if result < i64::MIN as i128 || result > i64::MAX as i128 {
                    Err(ExecutorError::DataOutOfRange(
                        "BIGINT value is out of range".to_string(),
                    ))
                } else {
                    Ok(Datum::Int(result as i64))
                }
            } else {
                // Both non-negative: safe to use unsigned
                Ok(Datum::UnsignedInt(*a / *b as u64))
            }
        }
        (Datum::Float(a), Datum::Float(b)) => checked_float_to_int((a / b).trunc()),
        (Datum::Int(a), Datum::Float(b)) => checked_float_to_int((*a as f64 / b).trunc()),
        (Datum::Float(a), Datum::Int(b)) => checked_float_to_int((a / *b as f64).trunc()),
        (Datum::UnsignedInt(a), Datum::Float(b)) => checked_float_to_int((*a as f64 / b).trunc()),
        (Datum::Float(a), Datum::UnsignedInt(b)) => checked_float_to_int((a / *b as f64).trunc()),
        // Decimal DIV: normalize scales, divide i128 values, return Int
        (
            Datum::Decimal {
                value: a,
                scale: sa,
            },
            Datum::Decimal {
                value: b,
                scale: sb,
            },
        ) => {
            let (a_norm, b_norm, _) =
                normalize_decimal_scales(*a, *sa, *b, *sb).ok_or_else(|| {
                    ExecutorError::DataOutOfRange("DECIMAL value is out of range".to_string())
                })?;
            match a_norm.checked_div(b_norm) {
                Some(v) => {
                    // Result is an integer (truncated)
                    if v > i64::MAX as i128 || v < i64::MIN as i128 {
                        Err(ExecutorError::DataOutOfRange(
                            "BIGINT value is out of range".to_string(),
                        ))
                    } else {
                        Ok(Datum::Int(v as i64))
                    }
                }
                None => Err(ExecutorError::DataOutOfRange(
                    "BIGINT value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { value: d, scale: s }, Datum::Int(i)) => {
            // Decimal DIV Int: divide the unscaled value by (i * 10^scale)
            let divisor = (*i as i128).checked_mul(10i128.pow(*s as u32));
            match divisor.and_then(|div| d.checked_div(div)) {
                Some(v) => {
                    if v > i64::MAX as i128 || v < i64::MIN as i128 {
                        Err(ExecutorError::DataOutOfRange(
                            "BIGINT value is out of range".to_string(),
                        ))
                    } else {
                        Ok(Datum::Int(v as i64))
                    }
                }
                None => Err(ExecutorError::DataOutOfRange(
                    "BIGINT value is out of range".to_string(),
                )),
            }
        }
        (Datum::Int(i), Datum::Decimal { value: d, scale: s }) => {
            // Int DIV Decimal: (i * 10^scale) / d
            let numerator = (*i as i128).checked_mul(10i128.pow(*s as u32));
            match numerator.and_then(|n| n.checked_div(*d)) {
                Some(v) => {
                    if v > i64::MAX as i128 || v < i64::MIN as i128 {
                        Err(ExecutorError::DataOutOfRange(
                            "BIGINT value is out of range".to_string(),
                        ))
                    } else {
                        Ok(Datum::Int(v as i64))
                    }
                }
                None => Err(ExecutorError::DataOutOfRange(
                    "BIGINT value is out of range".to_string(),
                )),
            }
        }
        (Datum::Decimal { .. }, _) | (_, Datum::Decimal { .. }) => {
            let a = left.as_float().unwrap();
            let b = right.as_float().unwrap();
            checked_float_to_int((a / b).trunc())
        }
        _ => Err(ExecutorError::InvalidOperation(format!(
            "cannot integer divide {:?} by {:?}",
            left, right
        ))),
    }
}

/// SQL XOR with three-valued logic
fn eval_xor(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    match (left.as_bool(), right.as_bool()) {
        (Some(a), Some(b)) => Ok(Datum::Bool(a ^ b)),
        _ => Ok(Datum::Null),
    }
}

/// NULL-safe equality: NULL <=> NULL is true, NULL <=> non-NULL is false
fn eval_spaceship(left: &Datum, right: &Datum, collation: crate::collation::CollationId) -> bool {
    match (left.is_null(), right.is_null()) {
        (true, true) => true,
        (true, false) | (false, true) => false,
        (false, false) => left.sql_eq(right, collation),
    }
}

fn datum_raw_bytes(d: &Datum) -> std::borrow::Cow<'_, [u8]> {
    match d {
        Datum::Bytes(b) => std::borrow::Cow::Borrowed(b.as_slice()),
        Datum::String(s) => std::borrow::Cow::Borrowed(s.as_bytes()),
        other => std::borrow::Cow::Owned(other.to_display_string().into_bytes()),
    }
}

fn find_subslice_bytes(haystack: &[u8], needle: &[u8], start_byte: usize) -> usize {
    if needle.is_empty() {
        return if start_byte <= haystack.len() {
            start_byte + 1
        } else {
            0
        };
    }
    let Some(max_start) = haystack.len().checked_sub(needle.len()) else {
        return 0;
    };
    if start_byte > max_start {
        return 0;
    }
    for i in start_byte..=max_start {
        if &haystack[i..i + needle.len()] == needle {
            return i + 1;
        }
    }
    0
}

/// Find the 1-based character position of `needle` inside `haystack`, starting at
/// 0-based character index `start_char`, comparing characters under `collation`.
fn find_substring_collated(
    haystack: &str,
    needle: &str,
    start_char: usize,
    collation: crate::collation::CollationId,
) -> usize {
    if needle.is_empty() {
        let hlen = haystack.chars().count();
        return if start_char <= hlen {
            start_char + 1
        } else {
            0
        };
    }
    let h: Vec<char> = haystack.chars().collect();
    let n: Vec<char> = needle.chars().collect();
    if start_char + n.len() > h.len() {
        return 0;
    }
    for i in start_char..=(h.len() - n.len()) {
        if h[i..i + n.len()]
            .iter()
            .zip(n.iter())
            .all(|(&a, &b)| collation.char_eq(a, b))
        {
            return i + 1;
        }
    }
    0
}

/// Get the connection ID from user variables (stored as __sys_connection_id).
fn get_connection_id(vars: Option<&UserVariables>) -> u32 {
    if let Some(v) = vars {
        let r = v.read();
        if let Some(Datum::Int(id)) = r.get("__sys_connection_id") {
            return *id as u32;
        }
    }
    0
}

/// Read a string system variable from UserVariables, with a default fallback.
fn get_sys_var_string(vars: Option<&UserVariables>, key: &str, default: &str) -> Datum {
    if let Some(v) = vars {
        let r = v.read();
        if let Some(Datum::String(s)) = r.get(key) {
            return Datum::String(s.clone());
        }
    }
    Datum::String(default.to_string())
}

/// Read an integer system variable from UserVariables, defaulting to 0.
fn get_sys_var_int(vars: Option<&UserVariables>, key: &str) -> i64 {
    if let Some(v) = vars {
        let r = v.read();
        if let Some(Datum::Int(n)) = r.get(key) {
            return *n;
        }
    }
    0
}

/// Clamp an overflow value to the nearest type boundary (MAX or MIN).
/// Used in non-strict INSERT mode when coercion overflows.
pub fn clamp_to_type_boundary(datum: &Datum, target: &crate::catalog::DataType) -> Datum {
    use crate::catalog::DataType;

    // Determine the numeric value to clamp
    let f_val = match datum {
        Datum::Float(f) => Some(*f),
        Datum::String(s) => s.trim().parse::<f64>().ok(),
        Datum::Int(i) => Some(*i as f64),
        Datum::UnsignedInt(u) => Some(*u as f64),
        _ => None,
    };

    match target {
        DataType::BigInt | DataType::Int | DataType::SmallInt | DataType::TinyInt => match f_val {
            Some(f) if f >= 0.0 => Datum::Int(i64::MAX),
            Some(_) => Datum::Int(i64::MIN),
            None => Datum::Int(0),
        },
        DataType::BigIntUnsigned => match f_val {
            Some(f) if f >= 0.0 => Datum::UnsignedInt(u64::MAX),
            Some(_) => Datum::UnsignedInt(0), // negative → 0
            None => Datum::UnsignedInt(0),
        },
        _ => Datum::default_for_type(target),
    }
}

/// Coerce a datum to match a target column type for implicit conversion (e.g. INSERT).
/// Only performs conversion when the source type doesn't match the target and a safe
/// conversion exists. Returns the datum unchanged for non-Bit types.
pub fn coerce_to_column_type(
    datum: Datum,
    target: &crate::catalog::DataType,
) -> ExecutorResult<Datum> {
    use crate::catalog::DataType;
    if datum.is_null() {
        return Ok(datum);
    }
    // Check if type already matches
    let already_matches = matches!(
        (&datum, target),
        (
            Datum::Int(_),
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
        ) | (Datum::UnsignedInt(_), DataType::BigIntUnsigned)
            | (Datum::Float(_), DataType::Double)
            | (Datum::String(_), DataType::Varchar(_) | DataType::Text)
            | (Datum::Bool(_), DataType::Boolean)
            | (Datum::Bytes(_), DataType::Blob)
            | (Datum::Bit { .. }, DataType::Bit(_))
            | (Datum::Timestamp(_), DataType::Timestamp)
            | (Datum::Decimal { .. }, DataType::Decimal { .. })
            | (Datum::Json(_), DataType::Json)
    );
    if !already_matches {
        match eval_cast(&datum, target) {
            Ok(v) => Ok(v),
            Err(ExecutorError::DataOutOfRange(ref msg))
                if msg.starts_with("Out of range value for column") =>
            {
                // Propagate INSERT column overflow — real data integrity violation
                Err(ExecutorError::DataOutOfRange(msg.clone()))
            }
            Err(_) => {
                // Other cast failures (type mismatch, internal overflow, etc.) — fall back
                Ok(datum)
            }
        }
    } else {
        Ok(datum)
    }
}

/// CAST(expr AS type)
pub(crate) fn eval_cast(val: &Datum, target: &crate::catalog::DataType) -> ExecutorResult<Datum> {
    use crate::catalog::DataType;

    if val.is_null() {
        return Ok(Datum::Null);
    }

    match target {
        DataType::BigInt | DataType::Int | DataType::SmallInt | DataType::TinyInt => match val {
            Datum::Int(i) => Ok(Datum::Int(*i)),
            Datum::UnsignedInt(u) => {
                if *u > i64::MAX as u64 {
                    return Err(ExecutorError::DataOutOfRange(format!(
                        "BIGINT value is out of range, casting {} to SIGNED",
                        u
                    )));
                }
                Ok(Datum::Int(*u as i64))
            }
            Datum::Float(f) => {
                let rounded = f.round();
                // 2^63 = 9223372036854775808.0 — exact threshold
                const MAX_SIGNED: f64 = 9_223_372_036_854_775_808.0; // 2^63
                const MIN_SIGNED: f64 = -9_223_372_036_854_775_808.0; // -2^63
                if !(MIN_SIGNED..MAX_SIGNED).contains(&rounded) || f.is_nan() || f.is_infinite() {
                    return Err(ExecutorError::DataOutOfRange(format!(
                        "BIGINT value is out of range, casting {} to SIGNED",
                        f
                    )));
                }
                Ok(Datum::Int(rounded as i64))
            }
            Datum::Bool(b) => Ok(Datum::Int(if *b { 1 } else { 0 })),
            Datum::Decimal { value, scale } => {
                let rounded = super::coerce::round_decimal_to_i128(*value, *scale).0;
                // MySQL 8.0: CAST(decimal AS SIGNED) clamps out-of-range
                // decimals to i64::MIN / i64::MAX rather than erroring.
                let clamped = rounded.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
                Ok(Datum::Int(clamped))
            }
            Datum::String(s) => {
                let trimmed = s.trim();
                // Try direct i64 parse
                if let Ok(v) = trimmed.parse::<i64>() {
                    return Ok(Datum::Int(v));
                }
                // Try f64 — check for overflow
                if let Ok(v) = trimmed.parse::<f64>() {
                    if v.is_finite() && v >= i64::MIN as f64 && v < 9_223_372_036_854_775_808.0 {
                        return Ok(Datum::Int(v.round() as i64));
                    }
                    return Err(ExecutorError::DataOutOfRange(format!(
                        "Out of range value for column, value '{}'",
                        &trimmed[..trimmed.len().min(64)]
                    )));
                }
                // Extract leading digits
                Ok(Datum::Int(parse_leading_int(trimmed)))
            }
            Datum::Bytes(b) => {
                // Interpret bytes as big-endian unsigned integer
                let mut val = 0i64;
                for &byte in b.iter().take(8) {
                    val = (val << 8) | byte as i64;
                }
                Ok(Datum::Int(val))
            }
            Datum::Bit { value, .. } => Ok(Datum::Int(*value as i64)),
            _ => Ok(Datum::Int(0)),
        },
        DataType::BigIntUnsigned => match val {
            Datum::UnsignedInt(u) => Ok(Datum::UnsignedInt(*u)),
            Datum::Int(i) => Ok(Datum::UnsignedInt(*i as u64)),
            Datum::Float(f) => Ok(Datum::UnsignedInt(f.round() as u64)),
            Datum::Bool(b) => Ok(Datum::UnsignedInt(if *b { 1 } else { 0 })),
            Datum::Decimal { value, scale } => {
                let rounded = super::coerce::round_decimal_to_i128(*value, *scale).0;
                if rounded > i128::from(u64::MAX) || rounded < i128::from(i64::MIN) {
                    return Err(ExecutorError::DataOutOfRange(
                        "BIGINT UNSIGNED value is out of range".to_string(),
                    ));
                }
                if rounded < 0 {
                    Ok(Datum::UnsignedInt(rounded as i64 as u64))
                } else {
                    Ok(Datum::UnsignedInt(rounded as u64))
                }
            }
            Datum::String(s) => {
                let trimmed = s.trim();
                // Try direct u64 parse
                if let Ok(v) = trimmed.parse::<u64>() {
                    return Ok(Datum::UnsignedInt(v));
                }
                // Try i64 for negative strings (wraps via two's complement)
                if let Ok(i) = trimmed.parse::<i64>() {
                    return Ok(Datum::UnsignedInt(i as u64));
                }
                // Try f64
                if let Ok(v) = trimmed.parse::<f64>() {
                    if v.is_finite() && v >= 0.0 && v <= u64::MAX as f64 {
                        return Ok(Datum::UnsignedInt(v.round() as u64));
                    }
                    if v.is_finite() && v < 0.0 {
                        return Ok(Datum::UnsignedInt(v.round() as i64 as u64));
                    }
                    // Overflow: clamp to u64::MAX (MySQL behavior for SELECT CAST)
                    return Ok(Datum::UnsignedInt(u64::MAX));
                }
                Ok(Datum::UnsignedInt(0))
            }
            Datum::Bit { value, .. } => Ok(Datum::UnsignedInt(*value)),
            Datum::Bytes(b) => {
                let mut val = 0u64;
                for &byte in b.iter().take(8) {
                    val = (val << 8) | byte as u64;
                }
                Ok(Datum::UnsignedInt(val))
            }
            _ => Ok(Datum::UnsignedInt(0)),
        },
        DataType::Double | DataType::Float => {
            let f = match val {
                Datum::Int(i) => *i as f64,
                Datum::UnsignedInt(u) => *u as f64,
                Datum::Float(f) => *f,
                Datum::Bool(b) => {
                    if *b {
                        1.0
                    } else {
                        0.0
                    }
                }
                Datum::String(s) => s.trim().parse::<f64>().unwrap_or(0.0),
                Datum::Decimal { value, scale } => {
                    let divisor = 10f64.powi(*scale as i32);
                    *value as f64 / divisor
                }
                _ => 0.0,
            };
            let narrowed = if matches!(target, DataType::Float) {
                (f as f32) as f64
            } else {
                f
            };
            Ok(Datum::Float(if narrowed == 0.0 { 0.0 } else { narrowed }))
        }
        DataType::Varchar(max_len) => {
            let mut s = match val {
                Datum::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                other => other.to_display_string(),
            };
            if s.chars().count() > *max_len as usize {
                s = s.chars().take(*max_len as usize).collect();
            }
            Ok(Datum::String(s))
        }
        DataType::Text => {
            let s = match val {
                Datum::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
                other => other.to_display_string(),
            };
            Ok(Datum::String(s))
        }
        DataType::Boolean => Ok(Datum::Bool(val.as_bool().unwrap_or(false))),
        DataType::Bit(w) => {
            let mask = if *w >= 64 { u64::MAX } else { (1u64 << w) - 1 };
            match val {
                Datum::Int(i) => Ok(Datum::Bit {
                    value: (*i as u64) & mask,
                    width: *w,
                }),
                Datum::UnsignedInt(u) => Ok(Datum::Bit {
                    value: u & mask,
                    width: *w,
                }),
                Datum::Bit { value, .. } => Ok(Datum::Bit {
                    value: value & mask,
                    width: *w,
                }),
                Datum::Float(f) => Ok(Datum::Bit {
                    value: (*f as u64) & mask,
                    width: *w,
                }),
                Datum::Bool(b) => Ok(Datum::Bit {
                    value: if *b { 1 } else { 0 },
                    width: *w,
                }),
                Datum::String(s) => {
                    let v = s.parse::<u64>().unwrap_or(0);
                    Ok(Datum::Bit {
                        value: v & mask,
                        width: *w,
                    })
                }
                Datum::Bytes(b) => {
                    // Convert big-endian bytes to u64
                    let mut padded = [0u8; 8];
                    let start = 8 - b.len().min(8);
                    padded[start..].copy_from_slice(&b[..b.len().min(8)]);
                    let v = u64::from_be_bytes(padded);
                    Ok(Datum::Bit {
                        value: v & mask,
                        width: *w,
                    })
                }
                _ => Ok(Datum::Bit {
                    value: 0,
                    width: *w,
                }),
            }
        }
        DataType::Decimal { scale, .. } => {
            let s = *scale;
            let factor = 10i128.pow(s as u32);
            match val {
                Datum::Int(i) => match (*i as i128).checked_mul(factor) {
                    Some(v) => Ok(Datum::Decimal { value: v, scale: s }),
                    None => Err(ExecutorError::DataOutOfRange(
                        "DECIMAL value is out of range".to_string(),
                    )),
                },
                Datum::UnsignedInt(u) => match (*u as i128).checked_mul(factor) {
                    Some(v) => Ok(Datum::Decimal { value: v, scale: s }),
                    None => Err(ExecutorError::DataOutOfRange(
                        "DECIMAL value is out of range".to_string(),
                    )),
                },
                Datum::Float(f) => {
                    let scaled = f * factor as f64;
                    if scaled > i128::MAX as f64 || scaled < i128::MIN as f64 {
                        Err(ExecutorError::DataOutOfRange(
                            "DECIMAL value is out of range".to_string(),
                        ))
                    } else {
                        Ok(Datum::Decimal {
                            value: scaled.round() as i128,
                            scale: s,
                        })
                    }
                }
                Datum::Decimal {
                    value: v,
                    scale: vs,
                } => {
                    // Rescale
                    if *vs == s {
                        Ok(Datum::Decimal {
                            value: *v,
                            scale: s,
                        })
                    } else if s > *vs {
                        let up = 10i128.pow((s - vs) as u32);
                        match v.checked_mul(up) {
                            Some(scaled) => Ok(Datum::Decimal {
                                value: scaled,
                                scale: s,
                            }),
                            None => Err(ExecutorError::DataOutOfRange(
                                "DECIMAL value is out of range".to_string(),
                            )),
                        }
                    } else {
                        let down = 10i128.pow((vs - s) as u32);
                        Ok(Datum::Decimal {
                            value: v / down,
                            scale: s,
                        })
                    }
                }
                Datum::String(str_val) => parse_decimal_string(str_val, s),
                _ => Ok(Datum::Decimal { value: 0, scale: s }),
            }
        }
        DataType::Blob => match val {
            Datum::Bytes(b) => Ok(Datum::Bytes(b.clone())),
            _ => Ok(Datum::Bytes(val.to_display_string().into_bytes())),
        },
        DataType::Geometry => {
            // Geometry values pass through — Bytes/Geometry are both valid WKB
            match val {
                Datum::Geometry(_) | Datum::Bytes(_) => Ok(val.clone()),
                _ => Ok(Datum::String(val.to_display_string())),
            }
        }
        DataType::Json => {
            // Parse string as JSON; return as Datum::Json if valid
            match val {
                Datum::Json(v) => {
                    crate::executor::json::validate_json_key_lengths(v)?;
                    Ok(val.clone())
                }
                Datum::Timestamp(_) => Ok(Datum::Json(serde_json::Value::String(
                    val.to_display_string(),
                ))),
                Datum::Bytes(b) => {
                    use base64::Engine as _;
                    let encoded = base64::engine::general_purpose::STANDARD.encode(b);
                    Ok(Datum::Json(serde_json::Value::String(format!(
                        "base64:type15:{encoded}"
                    ))))
                }
                Datum::String(s) => {
                    let v = crate::executor::json::parse_json_str_strict(s, 1, "cast_as_json")?;
                    Ok(Datum::Json(v))
                }
                _ => {
                    let s = val.to_display_string();
                    match serde_json::from_str(&s) {
                        Ok(v) => Ok(Datum::Json(v)),
                        Err(_) => Ok(Datum::Json(crate::executor::json::datum_to_json(val))),
                    }
                }
            }
        }
        DataType::Timestamp => match val {
            Datum::Timestamp(_) => Ok(val.clone()),
            other => {
                let s = other.to_display_string();
                match super::coerce::normalize_mysql_temporal(
                    &s,
                    crate::sql::SqlMode::from_bits_truncate(0),
                    crate::catalog::TemporalKind::Default,
                ) {
                    Some(norm) => Ok(Datum::String(norm)),
                    None => Ok(Datum::Null),
                }
            }
        },
    }
}

/// Parse a string into a Decimal datum with the given target scale.
fn parse_decimal_string(s: &str, target_scale: u8) -> ExecutorResult<Datum> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(Datum::Decimal {
            value: 0,
            scale: target_scale,
        });
    }

    let negative = trimmed.starts_with('-');
    let digits = if negative || trimmed.starts_with('+') {
        &trimmed[1..]
    } else {
        trimmed
    };

    let (integer_part, frac_part) = if let Some((ip, fp)) = digits.split_once('.') {
        (ip, fp)
    } else {
        (digits, "")
    };

    let src_scale = frac_part.len() as u8;

    // Build unscaled integer
    let mut combined = String::with_capacity(integer_part.len() + frac_part.len());
    combined.push_str(integer_part);
    combined.push_str(frac_part);

    let abs_val = combined.parse::<i128>().unwrap_or(0);
    let value = if negative { -abs_val } else { abs_val };

    // Rescale to target
    if src_scale == target_scale {
        Ok(Datum::Decimal {
            value,
            scale: target_scale,
        })
    } else if target_scale > src_scale {
        let factor = 10i128.pow((target_scale - src_scale) as u32);
        match value.checked_mul(factor) {
            Some(v) => Ok(Datum::Decimal {
                value: v,
                scale: target_scale,
            }),
            None => Err(ExecutorError::DataOutOfRange(
                "DECIMAL value is out of range".to_string(),
            )),
        }
    } else {
        let factor = 10i128.pow((src_scale - target_scale) as u32);
        Ok(Datum::Decimal {
            value: value / factor,
            scale: target_scale,
        })
    }
}

/// SQL AND with three-valued logic
fn eval_and(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    match (left.as_bool(), right.as_bool()) {
        (Some(false), _) | (_, Some(false)) => Ok(Datum::Bool(false)),
        (Some(true), Some(true)) => Ok(Datum::Bool(true)),
        _ => Ok(Datum::Null),
    }
}

/// SQL OR with three-valued logic
fn eval_or(left: &Datum, right: &Datum) -> ExecutorResult<Datum> {
    match (left.as_bool(), right.as_bool()) {
        (Some(true), _) | (_, Some(true)) => Ok(Datum::Bool(true)),
        (Some(false), Some(false)) => Ok(Datum::Bool(false)),
        _ => Ok(Datum::Null),
    }
}

/// Evaluate a unary operation
pub fn eval_unary_op(op: &UnaryOp, val: &Datum) -> ExecutorResult<Datum> {
    match op {
        UnaryOp::Not => val
            .not()
            .ok_or_else(|| ExecutorError::InvalidOperation("NOT requires boolean".to_string())),
        UnaryOp::Neg => val.negate().ok_or_else(|| {
            // If the value is numeric but negate() failed, it's an overflow (e.g. i64::MIN)
            match val {
                Datum::Int(_) | Datum::UnsignedInt(_) | Datum::Float(_) | Datum::Decimal { .. } => {
                    ExecutorError::DataOutOfRange("BIGINT value is out of range".to_string())
                }
                _ => ExecutorError::InvalidOperation("negation requires number".to_string()),
            }
        }),
        UnaryOp::Plus => Ok(val.clone()),
        UnaryOp::BitwiseNot => {
            if val.is_null() {
                return Ok(Datum::Null);
            }
            match to_bitwise_int(val) {
                Some(v) => Ok(Datum::Int(!(v as u64) as i64)),
                None => Err(ExecutorError::InvalidOperation(
                    "bitwise NOT requires integer".to_string(),
                )),
            }
        }
    }
}

/// Evaluate a scalar function
pub fn eval_function(
    name: &str,
    args: &[Datum],
    vars: Option<&UserVariables>,
) -> ExecutorResult<Datum> {
    let name_upper = name.to_uppercase();
    eval_function_upper(
        name,
        &name_upper,
        args,
        vars,
        crate::collation::CollationId::DEFAULT,
        false,
    )
}

/// Evaluate a scalar function whose name is already uppercased.
/// `name` preserves the original case for case-sensitive database-qualified UDF lookup.
pub(crate) fn eval_function_upper(
    name: &str,
    name_upper: &str,
    args: &[Datum],
    vars: Option<&UserVariables>,
    collation: crate::collation::CollationId,
    in_check_constraint: bool,
) -> ExecutorResult<Datum> {
    match name_upper {
        // String functions
        "UPPER" | "UCASE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "UPPER requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::String(s) => Ok(Datum::String(s.to_uppercase())),
                Datum::Bytes(b) => Ok(Datum::Bytes(b.clone())),
                Datum::Null => Ok(Datum::Null),
                other => Ok(Datum::String(other.to_display_string().to_uppercase())),
            }
        }

        "LOWER" | "LCASE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "LOWER requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::String(s) => Ok(Datum::String(s.to_lowercase())),
                Datum::Bytes(b) => Ok(Datum::Bytes(b.clone())),
                Datum::Null => Ok(Datum::Null),
                other => Ok(Datum::String(other.to_display_string().to_lowercase())),
            }
        }

        "LENGTH" | "LEN" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "LENGTH requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::String(s) => Ok(Datum::Int(s.len() as i64)),
                Datum::Bytes(b) => Ok(Datum::Int(b.len() as i64)),
                Datum::Null => Ok(Datum::Null),
                other => Ok(Datum::Int(other.to_display_string().len() as i64)),
            }
        }

        "SUBSTRING" | "SUBSTR" | "MID" => {
            if args.is_empty() || args.len() > 3 {
                return Err(ExecutorError::InvalidOperation(
                    "SUBSTRING requires 2-3 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let chars: Vec<char> = s.chars().collect();
            // MySQL SUBSTRING is 1-based; pos=0 returns empty
            let pos = if args.len() >= 2 {
                args[1].as_int().unwrap_or(1)
            } else {
                1
            };
            let len = if args.len() >= 3 {
                Some(args[2].as_int().unwrap_or(0) as usize)
            } else {
                None
            };
            // Convert 1-based position to 0-based index
            let start = if pos > 0 {
                (pos - 1) as usize
            } else if pos < 0 {
                // Negative position: count from end
                let from_end = (-pos) as usize;
                chars.len().saturating_sub(from_end)
            } else {
                return Ok(Datum::String(String::new()));
            };
            if start >= chars.len() {
                return Ok(Datum::String(String::new()));
            }
            let result: String = match len {
                Some(l) => chars[start..].iter().take(l).collect(),
                None => chars[start..].iter().collect(),
            };
            Ok(Datum::String(result))
        }

        "SUBSTRING_INDEX" => {
            if args.len() != 3 {
                return Err(ExecutorError::InvalidOperation(
                    "SUBSTRING_INDEX requires 3 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() || args[2].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let delim = args[1].to_display_string();
            let count = args[2].as_int().unwrap_or(0);
            if delim.is_empty() {
                return Ok(Datum::String(String::new()));
            }
            let parts: Vec<&str> = s.split(&*delim).collect();
            if count > 0 {
                let n = (count as usize).min(parts.len());
                Ok(Datum::String(parts[..n].join(&delim)))
            } else if count < 0 {
                let n = ((-count) as usize).min(parts.len());
                Ok(Datum::String(parts[parts.len() - n..].join(&delim)))
            } else {
                Ok(Datum::String(String::new()))
            }
        }

        "TRIM" => {
            if args.is_empty() {
                return Err(ExecutorError::InvalidOperation(
                    "TRIM requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            if args.len() >= 2 {
                // TRIM with specific character
                let what = args[1].to_display_string();
                let trimmed = s.trim_matches(|c: char| what.contains(c));
                Ok(Datum::String(trimmed.to_string()))
            } else {
                Ok(Datum::String(s.trim().to_string()))
            }
        }

        "LTRIM" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutorError::InvalidOperation(
                    "LTRIM requires 1 or 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            if args.len() == 2 {
                let what = args[1].to_display_string();
                let trimmed = s.trim_start_matches(|c: char| what.contains(c));
                Ok(Datum::String(trimmed.to_string()))
            } else {
                Ok(Datum::String(s.trim_start().to_string()))
            }
        }

        "RTRIM" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutorError::InvalidOperation(
                    "RTRIM requires 1 or 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            if args.len() == 2 {
                let what = args[1].to_display_string();
                let trimmed = s.trim_end_matches(|c: char| what.contains(c));
                Ok(Datum::String(trimmed.to_string()))
            } else {
                Ok(Datum::String(s.trim_end().to_string()))
            }
        }

        "INSERT" | "_ROODB_INSERT" => {
            // INSERT(str, pos, len, newstr) — MySQL string INSERT function
            if args.len() != 4 {
                return Err(ExecutorError::InvalidOperation(
                    "INSERT requires 4 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[3].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let pos = args[1].as_int().unwrap_or(0);
            let len = args[2].as_int().unwrap_or(0).max(0) as usize;
            let newstr = args[3].to_display_string();
            if pos < 1 || pos as usize > s.len() {
                return Ok(Datum::String(s));
            }
            let start = (pos - 1) as usize;
            let end = (start + len).min(s.len());
            let mut result = String::with_capacity(s.len() + newstr.len());
            result.push_str(&s[..start]);
            result.push_str(&newstr);
            result.push_str(&s[end..]);
            Ok(Datum::String(result))
        }

        "CONCAT" => {
            let mut result = Vec::new();
            let mut has_binary = false;
            for arg in args {
                match arg {
                    Datum::String(s) => result.extend_from_slice(s.as_bytes()),
                    Datum::Int(i) => result.extend_from_slice(i.to_string().as_bytes()),
                    Datum::Float(f) => result.extend_from_slice(f.to_string().as_bytes()),
                    Datum::Bool(b) => result.extend_from_slice(if *b { b"true" } else { b"false" }),
                    Datum::Bytes(b) => {
                        result.extend_from_slice(b);
                        has_binary = true;
                    }
                    Datum::Bit { value, width } => {
                        let byte_len = ((*width as usize).max(1)).div_ceil(8);
                        let be = value.to_be_bytes();
                        result.extend_from_slice(&be[8 - byte_len..]);
                        has_binary = true;
                    }
                    Datum::Null => return Ok(Datum::Null),
                    _ => result.extend_from_slice(arg.to_display_string().as_bytes()),
                }
            }
            if has_binary {
                Ok(Datum::Bytes(result))
            } else {
                Ok(Datum::String(String::from_utf8(result).unwrap_or_default()))
            }
        }

        "CONCAT_WS" => {
            // CONCAT_WS(separator, str1, str2, ...)
            // NULL separator → NULL; NULL arguments are skipped
            if args.is_empty() {
                return Err(ExecutorError::InvalidOperation(
                    "CONCAT_WS requires at least 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let sep = args[0].to_display_string();
            let parts: Vec<String> = args[1..]
                .iter()
                .filter(|a| !a.is_null())
                .map(|a| a.to_display_string())
                .collect();
            Ok(Datum::String(parts.join(&sep)))
        }

        "COALESCE" => {
            for arg in args {
                if !arg.is_null() {
                    return Ok(arg.clone());
                }
            }
            Ok(Datum::Null)
        }

        "NULLIF" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "NULLIF requires 2 arguments".to_string(),
                ));
            }
            if !args[0].is_null() && !args[1].is_null() && args[0].sql_eq(&args[1], collation) {
                Ok(Datum::Null)
            } else {
                Ok(args[0].clone())
            }
        }

        "ABS" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ABS requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::Int(i) => i.checked_abs().map(Datum::Int).ok_or_else(|| {
                    ExecutorError::DataOutOfRange("BIGINT value is out of range".to_string())
                }),
                Datum::Float(f) => Ok(Datum::Float(f.abs())),
                Datum::Null => Ok(Datum::Null),
                Datum::Decimal { value, scale } => {
                    let abs_val = value.checked_abs().ok_or_else(|| {
                        ExecutorError::DataOutOfRange("DECIMAL value is out of range".to_string())
                    })?;
                    Ok(Datum::Decimal {
                        value: abs_val,
                        scale: *scale,
                    })
                }
                Datum::UnsignedInt(u) => Ok(Datum::UnsignedInt(*u)),
                Datum::String(s) => {
                    // MySQL: ABS coerces string to number
                    let trimmed = s.trim();
                    if let Ok(f) = trimmed.parse::<f64>() {
                        Ok(Datum::Float(f.abs()))
                    } else {
                        Ok(Datum::Int(parse_leading_int(trimmed).abs()))
                    }
                }
                _ => Ok(Datum::Int(0)),
            }
        }

        "ISNULL" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ISNULL requires 1 argument".to_string(),
                ));
            }
            Ok(Datum::Int(if args[0].is_null() { 1 } else { 0 }))
        }

        "IFNULL" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "IFNULL requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                Ok(args[1].clone())
            } else {
                Ok(args[0].clone())
            }
        }

        "WEIGHT_STRING" => {
            if args.is_empty() {
                return Err(ExecutorError::InvalidOperation(
                    "WEIGHT_STRING requires at least 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let target_len = if let Some(len_arg) = args.get(1) {
                if len_arg.is_null() {
                    return Ok(Datum::Null);
                }
                match parse_bounded_string_len(len_arg) {
                    BoundedStringLen::Bounded(n) => Some(n),
                    BoundedStringLen::Negative => return Ok(Datum::Null),
                    BoundedStringLen::Overflow => {
                        push_eval_warning(
                            vars,
                            1301,
                            "HY000",
                            &format!(
                                "Result of weight_string() was larger than max_allowed_packet ({MAX_STRING_ALLOC_BYTES}) - truncated"
                            ),
                        );
                        return Ok(Datum::Null);
                    }
                }
            } else {
                None
            };
            match &args[0] {
                Datum::Bytes(b) => {
                    let mut out = b.clone();
                    if let Some(n) = target_len {
                        out.resize(n, 0);
                    }
                    Ok(Datum::Bytes(out))
                }
                other => {
                    let mut s = match other {
                        Datum::String(s) => s.clone(),
                        _ => other.to_display_string(),
                    };
                    if let Some(n) = target_len {
                        let char_count = s.chars().count();
                        if char_count > n {
                            s = s.chars().take(n).collect();
                        } else if char_count < n {
                            s.extend(std::iter::repeat_n(' ', n - char_count));
                        }
                    }
                    Ok(Datum::Bytes(collation.weight_string(&s)))
                }
            }
        }

        "EXTRACTVALUE" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "EXTRACTVALUE requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let xml = args[0].to_display_string();
            let xpath = args[1].to_display_string();
            Ok(Datum::String(extract_xml_value(&xml, &xpath)?))
        }

        "CHARSET" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "CHARSET requires 1 argument".to_string(),
                ));
            }
            let name = match &args[0] {
                Datum::String(_) => collation.charset().sql_name(),
                _ => "binary",
            };
            Ok(Datum::String(name.to_string()))
        }

        "COLLATION" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "COLLATION requires 1 argument".to_string(),
                ));
            }
            let name = match &args[0] {
                Datum::String(_) => collation.sql_name(),
                _ => "binary",
            };
            Ok(Datum::String(name.to_string()))
        }

        "COERCIBILITY" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "COERCIBILITY requires 1 argument".to_string(),
                ));
            }
            let val = match &args[0] {
                Datum::Null => 6,
                Datum::String(_) => 4,
                _ => 5,
            };
            Ok(Datum::Int(val))
        }

        "HEX" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "HEX requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::Null => Ok(Datum::Null),
                Datum::Int(i) => Ok(Datum::String(format!("{:X}", i))),
                Datum::String(s) => {
                    let hex: String = s.bytes().map(|b| format!("{:02X}", b)).collect();
                    Ok(Datum::String(hex))
                }
                Datum::Bytes(b) => {
                    let hex: String = b.iter().map(|byte| format!("{:02X}", byte)).collect();
                    Ok(Datum::String(hex))
                }
                _ => Ok(Datum::String(format!(
                    "{:X}",
                    args[0].as_int().unwrap_or(0)
                ))),
            }
        }

        "__HEX_SINGLE_BYTE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "HEX requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::Null => Ok(Datum::Null),
                Datum::String(s) => {
                    let mut hex = String::with_capacity(s.len() * 2);
                    for ch in s.chars() {
                        if (ch as u32) <= 0xFF {
                            use std::fmt::Write as _;
                            let _ = write!(hex, "{:02X}", ch as u8);
                        } else {
                            let mut buf = [0u8; 4];
                            for b in ch.encode_utf8(&mut buf).as_bytes() {
                                use std::fmt::Write as _;
                                let _ = write!(hex, "{:02X}", b);
                            }
                        }
                    }
                    Ok(Datum::String(hex))
                }
                Datum::Bytes(b) => {
                    let hex: String = b.iter().map(|byte| format!("{:02X}", byte)).collect();
                    Ok(Datum::String(hex))
                }
                Datum::Int(i) => Ok(Datum::String(format!("{:X}", i))),
                _ => Ok(Datum::String(format!(
                    "{:X}",
                    args[0].as_int().unwrap_or(0)
                ))),
            }
        }

        "UNHEX" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "UNHEX requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let hex_str = args[0].to_display_string();
            let trimmed = hex_str.trim();
            // Decode hex string to bytes; odd-length gets leading 0
            let padded = if trimmed.len() % 2 == 1 {
                format!("0{}", trimmed)
            } else {
                trimmed.to_string()
            };
            let bytes: Result<Vec<u8>, _> = (0..padded.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&padded[i..i + 2], 16))
                .collect();
            match bytes {
                Ok(b) => Ok(Datum::String(String::from_utf8_lossy(&b).to_string())),
                Err(_) => Ok(Datum::Null),
            }
        }

        "LPAD" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "LPAD requires 2-3 arguments".to_string(),
                ));
            }
            if args.iter().any(|a| a.is_null()) {
                return Ok(Datum::Null);
            }
            warn_if_decimal_len_out_of_range(&args[1], vars);
            let len = match parse_bounded_string_len(&args[1]) {
                BoundedStringLen::Bounded(n) => n,
                BoundedStringLen::Negative => return Ok(Datum::Null),
                BoundedStringLen::Overflow => {
                    push_eval_warning(
                        vars,
                        1301,
                        "HY000",
                        &format!(
                            "Result of lpad() was larger than max_allowed_packet ({MAX_STRING_ALLOC_BYTES}) - truncated"
                        ),
                    );
                    return Ok(Datum::Null);
                }
            };
            let s = args[0].to_display_string();
            let pad = if args.len() >= 3 {
                args[2].to_display_string()
            } else {
                " ".to_string()
            };
            if len == 0 {
                return Ok(Datum::String(String::new()));
            }
            let s_chars = s.chars().count();
            if len <= s_chars {
                return Ok(Datum::String(s.chars().take(len).collect()));
            }
            if pad.is_empty() {
                return Ok(Datum::String(String::new()));
            }
            let need = len - s_chars;
            let pad_chars: Vec<char> = pad.chars().collect();
            let max_char_bytes = pad_chars.iter().map(|c| c.len_utf8()).max().unwrap_or(1);
            if need.saturating_mul(max_char_bytes).saturating_add(s.len()) > MAX_STRING_ALLOC_BYTES
            {
                push_eval_warning(
                    vars,
                    1301,
                    "HY000",
                    &format!(
                        "Result of lpad() was larger than max_allowed_packet ({MAX_STRING_ALLOC_BYTES}) - truncated"
                    ),
                );
                return Ok(Datum::Null);
            }
            let mut result = String::with_capacity(
                s.len()
                    .saturating_add(need.saturating_mul(max_char_bytes))
                    .min(MAX_STRING_ALLOC_BYTES),
            );
            for i in 0..need {
                result.push(pad_chars[i % pad_chars.len()]);
            }
            result.push_str(&s);
            Ok(Datum::String(result))
        }

        "RPAD" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "RPAD requires 2-3 arguments".to_string(),
                ));
            }
            if args.iter().any(|a| a.is_null()) {
                return Ok(Datum::Null);
            }
            warn_if_decimal_len_out_of_range(&args[1], vars);
            let len = match parse_bounded_string_len(&args[1]) {
                BoundedStringLen::Bounded(n) => n,
                BoundedStringLen::Negative => return Ok(Datum::Null),
                BoundedStringLen::Overflow => {
                    push_eval_warning(
                        vars,
                        1301,
                        "HY000",
                        &format!(
                            "Result of rpad() was larger than max_allowed_packet ({MAX_STRING_ALLOC_BYTES}) - truncated"
                        ),
                    );
                    return Ok(Datum::Null);
                }
            };
            let s = args[0].to_display_string();
            let pad = if args.len() >= 3 {
                args[2].to_display_string()
            } else {
                " ".to_string()
            };
            if len == 0 {
                return Ok(Datum::String(String::new()));
            }
            let s_chars = s.chars().count();
            if len <= s_chars {
                return Ok(Datum::String(s.chars().take(len).collect()));
            }
            if pad.is_empty() {
                return Ok(Datum::String(String::new()));
            }
            let need = len - s_chars;
            let pad_chars: Vec<char> = pad.chars().collect();
            let max_char_bytes = pad_chars.iter().map(|c| c.len_utf8()).max().unwrap_or(1);
            if need.saturating_mul(max_char_bytes).saturating_add(s.len()) > MAX_STRING_ALLOC_BYTES
            {
                push_eval_warning(
                    vars,
                    1301,
                    "HY000",
                    &format!(
                        "Result of rpad() was larger than max_allowed_packet ({MAX_STRING_ALLOC_BYTES}) - truncated"
                    ),
                );
                return Ok(Datum::Null);
            }
            let mut result = s;
            result.reserve(
                need.saturating_mul(max_char_bytes)
                    .min(MAX_STRING_ALLOC_BYTES),
            );
            for i in 0..need {
                result.push(pad_chars[i % pad_chars.len()]);
            }
            Ok(Datum::String(result))
        }

        "LEFT" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "LEFT requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let n = args[1].as_int().unwrap_or(0).max(0) as usize;
            Ok(Datum::String(s.chars().take(n).collect()))
        }

        "RIGHT" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "RIGHT requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let n = args[1].as_int().unwrap_or(0).max(0) as usize;
            let chars: Vec<char> = s.chars().collect();
            let start = chars.len().saturating_sub(n);
            Ok(Datum::String(chars[start..].iter().collect()))
        }

        "ANY_VALUE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ANY_VALUE requires 1 argument".to_string(),
                ));
            }
            Ok(args[0].clone())
        }

        "REVERSE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "REVERSE requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match &args[0] {
                Datum::Bytes(b) => {
                    let mut rev = b.clone();
                    rev.reverse();
                    Ok(Datum::Bytes(rev))
                }
                other => Ok(Datum::String(
                    other.to_display_string().chars().rev().collect(),
                )),
            }
        }

        "SOUNDEX" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "SOUNDEX requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            Ok(Datum::String(mysql_soundex(&s)))
        }

        "REPEAT" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "REPEAT requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            if let Datum::Bytes(b) = &args[0] {
                let n = match parse_bounded_string_len(&args[1]) {
                    BoundedStringLen::Negative | BoundedStringLen::Bounded(0) => {
                        return Ok(Datum::Bytes(Vec::new()));
                    }
                    BoundedStringLen::Overflow => {
                        return Ok(if b.is_empty() {
                            Datum::Bytes(Vec::new())
                        } else {
                            Datum::Null
                        });
                    }
                    BoundedStringLen::Bounded(v) => v,
                };
                if b.len().saturating_mul(n) > MAX_STRING_ALLOC_BYTES {
                    return Ok(Datum::Null);
                }
                return Ok(Datum::Bytes(b.repeat(n)));
            }
            let s = args[0].to_display_string();
            let n = match parse_bounded_string_len(&args[1]) {
                BoundedStringLen::Negative | BoundedStringLen::Bounded(0) => {
                    return Ok(Datum::String(String::new()));
                }
                BoundedStringLen::Overflow => {
                    return Ok(if s.is_empty() {
                        Datum::String(String::new())
                    } else {
                        Datum::Null
                    });
                }
                BoundedStringLen::Bounded(v) => v,
            };
            if s.len().saturating_mul(n) > MAX_STRING_ALLOC_BYTES {
                return Ok(Datum::Null);
            }
            Ok(Datum::String(s.repeat(n)))
        }

        "SPACE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "SPACE requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let n = match parse_bounded_string_len(&args[0]) {
                BoundedStringLen::Negative | BoundedStringLen::Bounded(0) => {
                    return Ok(Datum::String(String::new()));
                }
                BoundedStringLen::Overflow => return Ok(Datum::Null),
                BoundedStringLen::Bounded(v) => v,
            };
            Ok(Datum::String(" ".repeat(n)))
        }

        "REPLACE" => {
            if args.len() != 3 {
                return Err(ExecutorError::InvalidOperation(
                    "REPLACE requires 3 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let from = args[1].to_display_string();
            let to = args[2].to_display_string();
            Ok(Datum::String(s.replace(&from, &to)))
        }

        "STRCMP" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "STRCMP requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let a = args[0].to_display_string();
            let b = args[1].to_display_string();
            Ok(Datum::Int(match collation.cmp_str(&a, &b) {
                std::cmp::Ordering::Less => -1,
                std::cmp::Ordering::Equal => 0,
                std::cmp::Ordering::Greater => 1,
            }))
        }

        "MOD" | "_ROODB_MOD" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "MOD requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            eval_mod(&args[0], &args[1])
        }

        "GREATEST" | "LEAST" => {
            if args.is_empty() {
                return Err(ExecutorError::InvalidOperation(format!(
                    "{} requires arguments",
                    name_upper
                )));
            }
            if args.iter().any(|a| a.is_null()) {
                return Ok(Datum::Null);
            }
            let is_greatest = name_upper == "GREATEST";
            let is_numeric = |d: &Datum| {
                matches!(
                    d,
                    Datum::Bool(_)
                        | Datum::Int(_)
                        | Datum::UnsignedInt(_)
                        | Datum::Float(_)
                        | Datum::Decimal { .. }
                        | Datum::Bit { .. }
                )
            };
            let all_numeric = args.iter().all(is_numeric);
            let all_timestamp = args.iter().all(|d| matches!(d, Datum::Timestamp(_)));
            if all_numeric || all_timestamp {
                let mut best = &args[0];
                for arg in &args[1..] {
                    let ord = arg.sql_cmp(best, collation);
                    if (is_greatest && ord.is_gt()) || (!is_greatest && ord.is_lt()) {
                        best = arg;
                    }
                }
                Ok(best.clone())
            } else {
                let format_for_cmp = |d: &Datum| -> String {
                    match d {
                        Datum::Timestamp(ms) => {
                            let total_secs = ms.div_euclid(1000);
                            let sub_ms = ms.rem_euclid(1000);
                            let days = total_secs.div_euclid(86_400);
                            let day_secs = total_secs.rem_euclid(86_400);
                            let (y, mo, day) = days_from_epoch_to_ymd(days);
                            let h = day_secs / 3600;
                            let mi = (day_secs % 3600) / 60;
                            let s = day_secs % 60;
                            if sub_ms == 0 {
                                format!("{y:04}-{mo:02}-{day:02} {h:02}:{mi:02}:{s:02}")
                            } else {
                                format!("{y:04}-{mo:02}-{day:02} {h:02}:{mi:02}:{s:02}.{sub_ms:03}")
                            }
                        }
                        other => other.to_display_string(),
                    }
                };
                if args.iter().any(|d| matches!(d, Datum::Bytes(_))) {
                    let to_bytes = |d: &Datum| -> Vec<u8> {
                        match d {
                            Datum::Bytes(b) => b.clone(),
                            other => format_for_cmp(other).into_bytes(),
                        }
                    };
                    let mut best_bytes = to_bytes(&args[0]);
                    for arg in &args[1..] {
                        let b = to_bytes(arg);
                        let ord = b.cmp(&best_bytes);
                        if (is_greatest && ord.is_gt()) || (!is_greatest && ord.is_lt()) {
                            best_bytes = b;
                        }
                    }
                    Ok(Datum::Bytes(best_bytes))
                } else {
                    // Mixed string/numeric or temporal/numeric: MySQL compares as strings.
                    let mut best_str = format_for_cmp(&args[0]);
                    for arg in &args[1..] {
                        let s = format_for_cmp(arg);
                        let ord = collation.cmp_str(&s, &best_str);
                        if (is_greatest && ord.is_gt()) || (!is_greatest && ord.is_lt()) {
                            best_str = s;
                        }
                    }
                    Ok(Datum::String(best_str))
                }
            }
        }

        "SIGN" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "SIGN requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::Null => Ok(Datum::Null),
                Datum::Int(i) => Ok(Datum::Int(i.signum())),
                Datum::Float(f) => Ok(Datum::Int(if *f > 0.0 {
                    1
                } else if *f < 0.0 {
                    -1
                } else {
                    0
                })),
                _ => Ok(Datum::Int(0)),
            }
        }

        "POW" | "POWER" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "POW requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let base = args[0].as_float().unwrap_or(0.0);
            let exp = args[1].as_float().unwrap_or(0.0);
            let result = base.powf(exp);
            if result.is_infinite() {
                return Err(ExecutorError::DataOutOfRange(
                    "DOUBLE value is out of range".to_string(),
                ));
            }
            Ok(float_or_null(result))
        }

        "SQRT" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "SQRT requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            Ok(float_or_null(args[0].as_float().unwrap_or(0.0).sqrt()))
        }

        "CEIL" | "CEILING" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "CEIL requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::Null => Ok(Datum::Null),
                Datum::Int(i) => Ok(Datum::Int(*i)),
                Datum::UnsignedInt(u) => Ok(Datum::UnsignedInt(*u)),
                Datum::Float(f) => {
                    let v = f.ceil();
                    if v >= 0.0 && v > i64::MAX as f64 {
                        Ok(Datum::UnsignedInt(v as u64))
                    } else {
                        Ok(Datum::Int(v as i64))
                    }
                }
                Datum::Decimal { value, scale } => {
                    if *scale == 0 {
                        // Already integer — fit into Int or UnsignedInt
                        decimal_int_result(*value)
                    } else {
                        let divisor = 10i128.pow(*scale as u32);
                        let truncated = *value / divisor;
                        let remainder = *value % divisor;
                        // Ceil: round toward +infinity
                        let result = if remainder > 0 {
                            truncated + 1
                        } else {
                            truncated
                        };
                        decimal_int_result(result)
                    }
                }
                _ => Ok(Datum::Int(0)),
            }
        }

        "FLOOR" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "FLOOR requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::Null => Ok(Datum::Null),
                Datum::Int(i) => Ok(Datum::Int(*i)),
                Datum::UnsignedInt(u) => Ok(Datum::UnsignedInt(*u)),
                Datum::Float(f) => {
                    let v = f.floor();
                    if v >= 0.0 && v > i64::MAX as f64 {
                        Ok(Datum::UnsignedInt(v as u64))
                    } else {
                        Ok(Datum::Int(v as i64))
                    }
                }
                Datum::Decimal { value, scale } => {
                    if *scale == 0 {
                        decimal_int_result(*value)
                    } else {
                        let divisor = 10i128.pow(*scale as u32);
                        let truncated = *value / divisor;
                        let remainder = *value % divisor;
                        // Floor: round toward -infinity
                        let result = if remainder < 0 {
                            truncated - 1
                        } else {
                            truncated
                        };
                        decimal_int_result(result)
                    }
                }
                _ => Ok(Datum::Int(0)),
            }
        }

        "ROUND" | "__ROUND_VARSCALE" => {
            if args.is_empty() {
                return Err(ExecutorError::InvalidOperation(
                    "ROUND requires 1-2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let preserve_dec_scale = name_upper == "__ROUND_VARSCALE";
            let decimals = if args.len() >= 2 {
                if args[1].is_null() {
                    return Ok(Datum::Null);
                }
                match &args[1] {
                    Datum::UnsignedInt(u) => i64::try_from(*u).unwrap_or(i64::MAX),
                    other => other.as_int().unwrap_or(0),
                }
            } else {
                0
            };
            // Exact decimal rounding (half-away-from-zero). When the 2nd arg is
            // non-constant (`__ROUND_VARSCALE`), MySQL preserves arg0's scale.
            if let Datum::Decimal { value, scale } = args[0] {
                let s = i64::from(scale);
                let d = decimals.clamp(-30, 30);
                let shift = s - d;
                if shift <= 0 {
                    if !preserve_dec_scale || d == s {
                        return Ok(Datum::Decimal { value, scale });
                    }
                    let extra = (d - s) as u32;
                    if let Some(scaled) = 10_i128
                        .checked_pow(extra)
                        .and_then(|m| value.checked_mul(m))
                    {
                        return Ok(Datum::Decimal {
                            value: scaled,
                            scale: d as u8,
                        });
                    }
                    return Ok(Datum::Decimal { value, scale });
                }
                let rounded_at_d = if shift >= 39 {
                    0
                } else {
                    let div = 10_i128.pow(shift as u32);
                    let q = value / div;
                    let r = value % div;
                    let half = div / 2;
                    if r.abs() >= half {
                        if value >= 0 {
                            q + 1
                        } else {
                            q - 1
                        }
                    } else {
                        q
                    }
                };
                if d < 0 {
                    let out_scale = if preserve_dec_scale { scale } else { 0 };
                    let mul_pow = ((-d) + i64::from(out_scale)) as u32;
                    let scaled = 10_i128
                        .checked_pow(mul_pow)
                        .and_then(|m| rounded_at_d.checked_mul(m))
                        .unwrap_or(0);
                    return Ok(Datum::Decimal {
                        value: scaled,
                        scale: out_scale,
                    });
                }
                let target_scale = if preserve_dec_scale {
                    scale.max(d as u8)
                } else {
                    (d as u8).min(scale)
                };
                let extra = i64::from(target_scale) - d;
                let final_val = if extra > 0 {
                    10_i128
                        .checked_pow(extra as u32)
                        .and_then(|m| rounded_at_d.checked_mul(m))
                        .unwrap_or(rounded_at_d)
                } else if extra < 0 {
                    let div = 10_i128.pow((-extra) as u32);
                    rounded_at_d / div
                } else {
                    rounded_at_d
                };
                return Ok(Datum::Decimal {
                    value: final_val,
                    scale: target_scale,
                });
            }
            // For integer types with negative decimals, use integer arithmetic
            // to avoid float precision loss on large values
            if decimals < 0 {
                match &args[0] {
                    Datum::UnsignedInt(u) => {
                        let d = (-decimals) as u32;
                        if d >= 20 {
                            return Ok(Datum::UnsignedInt(0));
                        }
                        let divisor = 10u64.pow(d);
                        let rounded = (u + divisor / 2) / divisor * divisor;
                        return Ok(Datum::UnsignedInt(rounded));
                    }
                    Datum::Int(i) => {
                        let d = (-decimals) as u32;
                        if d >= 19 {
                            return Ok(Datum::Int(0));
                        }
                        let divisor = 10i64.pow(d);
                        // Check for overflow: i64::MIN rounded can overflow
                        if *i == i64::MIN && divisor > 1 {
                            return Err(ExecutorError::DataOutOfRange(
                                "BIGINT value is out of range".to_string(),
                            ));
                        }
                        let rounded = if *i >= 0 {
                            (i + divisor / 2) / divisor * divisor
                        } else {
                            (i - divisor / 2) / divisor * divisor
                        };
                        return Ok(Datum::Int(rounded));
                    }
                    _ => {} // fall through to float path
                }
            }

            let val = args[0].as_float().unwrap_or(0.0);
            let factor = 10_f64.powi(decimals as i32);
            // MySQL uses round-half-to-even (IEEE 754 rint) for FLOAT/DOUBLE
            // and half-away-from-zero for exact numeric types.
            let is_approx = matches!(args[0], Datum::Float(_));
            let rounded = if factor.is_infinite() || factor == 0.0 {
                0.0
            } else if is_approx {
                (val * factor).round_ties_even() / factor
            } else {
                (val * factor).round() / factor
            };
            if decimals <= 0 {
                Ok(Datum::Int(rounded as i64))
            } else {
                Ok(Datum::Float(rounded))
            }
        }

        "TRUNCATE" | "__TRUNCATE_VARSCALE" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "TRUNCATE requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let preserve_dec_scale = name_upper == "__TRUNCATE_VARSCALE";
            let decimals = match &args[1] {
                Datum::UnsignedInt(u) => i64::try_from(*u).unwrap_or(i64::MAX),
                other => other.as_int().unwrap_or(0),
            };
            if let Datum::Decimal { value, scale } = args[0] {
                let s = i64::from(scale);
                let d = decimals.clamp(-30, 30);
                let shift = s - d;
                if shift <= 0 {
                    if !preserve_dec_scale || d == s {
                        return Ok(Datum::Decimal { value, scale });
                    }
                    let extra = (d - s) as u32;
                    if let Some(scaled) = 10_i128
                        .checked_pow(extra)
                        .and_then(|m| value.checked_mul(m))
                    {
                        return Ok(Datum::Decimal {
                            value: scaled,
                            scale: d as u8,
                        });
                    }
                    return Ok(Datum::Decimal { value, scale });
                }
                let trunc_at_d = if shift >= 39 {
                    0
                } else {
                    value / 10_i128.pow(shift as u32)
                };
                if d < 0 {
                    let out_scale = if preserve_dec_scale { scale } else { 0 };
                    let mul_pow = ((-d) + i64::from(out_scale)) as u32;
                    let scaled = 10_i128
                        .checked_pow(mul_pow)
                        .and_then(|m| trunc_at_d.checked_mul(m))
                        .unwrap_or(0);
                    return Ok(Datum::Decimal {
                        value: scaled,
                        scale: out_scale,
                    });
                }
                let target_scale = if preserve_dec_scale {
                    scale.max(d as u8)
                } else {
                    (d as u8).min(scale)
                };
                let extra = i64::from(target_scale) - d;
                let final_val = if extra > 0 {
                    10_i128
                        .checked_pow(extra as u32)
                        .and_then(|m| trunc_at_d.checked_mul(m))
                        .unwrap_or(trunc_at_d)
                } else if extra < 0 {
                    trunc_at_d / 10_i128.pow((-extra) as u32)
                } else {
                    trunc_at_d
                };
                return Ok(Datum::Decimal {
                    value: final_val,
                    scale: target_scale,
                });
            }
            let val = args[0].as_float().unwrap_or(0.0);
            let factor = 10_f64.powi(decimals as i32);
            Ok(Datum::Float((val * factor).trunc() / factor))
        }

        "LOG" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutorError::InvalidOperation(
                    "LOG requires 1-2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || (args.len() == 2 && args[1].is_null()) {
                return Ok(Datum::Null);
            }
            let result = if args.len() == 1 {
                let v = args[0].as_float().unwrap_or(0.0);
                check_log_arg(v, "log", vars)?;
                v.ln()
            } else {
                let base = args[0].as_float().unwrap_or(0.0);
                let val = args[1].as_float().unwrap_or(0.0);
                check_log_arg(val, "log", vars)?;
                val.log(base)
            };
            Ok(float_or_null(result))
        }

        "LOG2" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "LOG2 requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let v = args[0].as_float().unwrap_or(0.0);
            check_log_arg(v, "log2", vars)?;
            Ok(float_or_null(v.log2()))
        }

        "LOG10" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "LOG10 requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let v = args[0].as_float().unwrap_or(0.0);
            check_log_arg(v, "log10", vars)?;
            Ok(float_or_null(v.log10()))
        }

        "LN" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "LN requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let v = args[0].as_float().unwrap_or(0.0);
            check_log_arg(v, "ln", vars)?;
            Ok(float_or_null(v.ln()))
        }

        "EXP" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "EXP requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let result = args[0].as_float().unwrap_or(0.0).exp();
            if result.is_infinite() {
                return Err(ExecutorError::DataOutOfRange(
                    "DOUBLE value is out of range".to_string(),
                ));
            }
            Ok(Datum::Float(result))
        }

        "PI" => Ok(Datum::Float(std::f64::consts::PI)),

        "RAND" => {
            // MySQL-compatible RAND([seed]); RAND(NULL) seeds with 0. The
            // generator is the session's, as in MySQL.
            let (mut s1, mut s2) = match args.first() {
                Some(seed) => mysql_rand_seed(seed.as_int().unwrap_or(0) as u64),
                None => session_rand_state(vars),
            };
            let result = mysql_rand_next(&mut s1, &mut s2);
            if let Some(vars) = vars {
                vars.write().insert(
                    RAND_STATE_VAR.to_string(),
                    Datum::UnsignedInt((s1 << 32) | s2),
                );
            }
            Ok(Datum::Float(result))
        }

        "RADIANS" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "RADIANS requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            Ok(Datum::Float(args[0].as_float().unwrap_or(0.0).to_radians()))
        }

        "DEGREES" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "DEGREES requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            check_float_overflow(args[0].as_float().unwrap_or(0.0).to_degrees())
        }

        "SIN" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "SIN requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            Ok(Datum::Float(args[0].as_float().unwrap_or(0.0).sin()))
        }

        "COS" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "COS requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            Ok(Datum::Float(args[0].as_float().unwrap_or(0.0).cos()))
        }

        "TAN" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "TAN requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            Ok(Datum::Float(args[0].as_float().unwrap_or(0.0).tan()))
        }

        "ASIN" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ASIN requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let x = args[0].as_float().unwrap_or(0.0);
            if !(-1.0..=1.0).contains(&x) {
                return Ok(Datum::Null);
            }
            Ok(Datum::Float(x.asin()))
        }

        "ACOS" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ACOS requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let x = args[0].as_float().unwrap_or(0.0);
            if !(-1.0..=1.0).contains(&x) {
                return Ok(Datum::Null);
            }
            Ok(Datum::Float(x.acos()))
        }

        "ATAN" | "ATAN2" => {
            if args.is_empty() {
                return Err(ExecutorError::InvalidOperation(
                    "ATAN requires 1-2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            if args.len() == 1 {
                Ok(Datum::Float(args[0].as_float().unwrap_or(0.0).atan()))
            } else {
                let y = args[0].as_float().unwrap_or(0.0);
                let x = args[1].as_float().unwrap_or(0.0);
                Ok(Datum::Float(y.atan2(x)))
            }
        }

        "COT" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "COT requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let v = args[0].as_float().unwrap_or(0.0);
            let result = 1.0 / v.tan();
            if result.is_infinite() {
                return Err(ExecutorError::DataOutOfRange(
                    "DOUBLE value is out of range in 'cot'".to_string(),
                ));
            }
            Ok(float_or_null(result))
        }

        "CONV" => {
            if args.len() != 3 {
                return Err(ExecutorError::InvalidOperation(
                    "CONV requires 3 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let from_base = args[1].as_int().unwrap_or(10) as u32;
            let to_base = args[2].as_int().unwrap_or(10) as u32;
            if !(2..=36).contains(&from_base) || !(2..=36).contains(&to_base) {
                return Ok(Datum::Null);
            }
            match i64::from_str_radix(&s, from_base) {
                Ok(val) => Ok(Datum::String(radix_string(val, to_base))),
                Err(_) => Ok(Datum::Null),
            }
        }

        "BIN" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "BIN requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let n: i64 = match &args[0] {
                Datum::String(s) => s.trim().parse::<i64>().unwrap_or_else(|_| {
                    s.trim()
                        .parse::<u64>()
                        .map(|u| u as i64)
                        .unwrap_or_else(|_| args[0].as_int().unwrap_or(0))
                }),
                other => other.as_int().unwrap_or(0),
            };
            Ok(Datum::String(format!("{:b}", n)))
        }

        "OCT" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "OCT requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            Ok(Datum::String(format!(
                "{:o}",
                args[0].as_int().unwrap_or(0)
            )))
        }

        "BIT_LENGTH" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "BIT_LENGTH requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::Null => Ok(Datum::Null),
                Datum::String(s) => Ok(Datum::Int(s.len() as i64 * 8)),
                Datum::Bytes(b) => Ok(Datum::Int(b.len() as i64 * 8)),
                other => Ok(Datum::Int(other.to_display_string().len() as i64 * 8)),
            }
        }

        "OCTET_LENGTH" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "OCTET_LENGTH requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::Null => Ok(Datum::Null),
                Datum::String(s) => Ok(Datum::Int(s.len() as i64)),
                Datum::Bytes(b) => Ok(Datum::Int(b.len() as i64)),
                other => Ok(Datum::Int(other.to_display_string().len() as i64)),
            }
        }

        "CHAR_LENGTH" | "CHARACTER_LENGTH" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "CHAR_LENGTH requires 1 argument".to_string(),
                ));
            }
            match &args[0] {
                Datum::Null => Ok(Datum::Null),
                Datum::String(s) => Ok(Datum::Int(s.chars().count() as i64)),
                other => Ok(Datum::Int(other.to_display_string().chars().count() as i64)),
            }
        }

        "LOCATE" | "POSITION" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "LOCATE requires 2-3 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let start = if args.len() >= 3 {
                if args[2].is_null() {
                    return Ok(Datum::Null);
                }
                (args[2].as_int().unwrap_or(1) - 1).max(0) as usize
            } else {
                0
            };
            if matches!(args[0], Datum::Bytes(_)) || matches!(args[1], Datum::Bytes(_)) {
                let needle = datum_raw_bytes(&args[0]);
                let haystack = datum_raw_bytes(&args[1]);
                return Ok(Datum::Int(
                    find_subslice_bytes(&haystack, &needle, start) as i64
                ));
            }
            let substr = args[0].to_display_string();
            let s = args[1].to_display_string();
            Ok(Datum::Int(
                find_substring_collated(&s, &substr, start, collation) as i64,
            ))
        }

        "INSTR" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "INSTR requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            if matches!(args[0], Datum::Bytes(_)) || matches!(args[1], Datum::Bytes(_)) {
                let haystack = datum_raw_bytes(&args[0]);
                let needle = datum_raw_bytes(&args[1]);
                return Ok(Datum::Int(find_subslice_bytes(&haystack, &needle, 0) as i64));
            }
            let s = args[0].to_display_string();
            let substr = args[1].to_display_string();
            Ok(Datum::Int(
                find_substring_collated(&s, &substr, 0, collation) as i64,
            ))
        }

        "ASCII" | "ORD" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ASCII requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            Ok(Datum::Int(s.bytes().next().unwrap_or(0) as i64))
        }

        "__TEMPORAL_TO_NUM" => {
            if args.is_empty() || args[0].is_null() {
                return Ok(Datum::Null);
            }
            match &args[0] {
                Datum::Timestamp(_) => Ok(promote_to_numeric(&args[0]).into_owned()),
                Datum::String(s) => {
                    if let Some(num) = parse_iso_temporal_to_numeric(s.trim()) {
                        Ok(num)
                    } else {
                        Ok(args[0].clone())
                    }
                }
                other => Ok(other.clone()),
            }
        }

        "CHAR" => {
            // MySQL 8.0: CHAR(N, ...) without USING returns a binary string
            // (Datum::Bytes), so control characters compare byte-for-byte.
            let mut bytes = Vec::new();
            for arg in args {
                if arg.is_null() {
                    continue;
                }
                let u: u64 = match arg {
                    Datum::Int(i) => {
                        if *i < 0 {
                            continue;
                        }
                        *i as u64
                    }
                    Datum::UnsignedInt(u) => *u,
                    Datum::Float(f) => {
                        if !f.is_finite() || *f < 0.0 {
                            continue;
                        }
                        if *f >= u64::MAX as f64 {
                            u64::MAX
                        } else {
                            f.round() as u64
                        }
                    }
                    Datum::Decimal { value, scale } => {
                        let r = super::coerce::round_decimal_to_i128(*value, *scale).0;
                        if r < 0 {
                            continue;
                        }
                        r.min(i128::from(u64::MAX)) as u64
                    }
                    other => {
                        let i = other.as_int().unwrap_or(0);
                        if i < 0 {
                            continue;
                        }
                        i as u64
                    }
                };
                if u == 0 {
                    bytes.push(0);
                } else {
                    let raw = u.to_be_bytes();
                    let first_nz = raw.iter().position(|&b| b != 0).unwrap_or(7);
                    bytes.extend_from_slice(&raw[first_nz..]);
                }
            }
            Ok(Datum::Bytes(bytes))
        }

        "FORMAT" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "FORMAT requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let decimals = args[1].as_int().unwrap_or(0).clamp(0, 30) as usize;
            let formatted = match &args[0] {
                Datum::Decimal { value, scale } => {
                    let sc = usize::from(*scale);
                    let (scaled_val, eff_scale) = if decimals < sc {
                        let diff = (sc - decimals) as u8;
                        (
                            super::coerce::round_decimal_to_i128(*value, diff).0,
                            decimals,
                        )
                    } else {
                        (*value, sc)
                    };
                    let negative = scaled_val < 0;
                    let abs_str = scaled_val.unsigned_abs().to_string();
                    let mut s = if eff_scale == 0 {
                        abs_str
                    } else if abs_str.len() <= eff_scale {
                        format!("0.{}{}", "0".repeat(eff_scale - abs_str.len()), abs_str)
                    } else {
                        let split = abs_str.len() - eff_scale;
                        format!("{}.{}", &abs_str[..split], &abs_str[split..])
                    };
                    if decimals > eff_scale {
                        if eff_scale == 0 {
                            s.push('.');
                        }
                        s.push_str(&"0".repeat(decimals - eff_scale));
                    }
                    if negative && scaled_val != 0 {
                        format!("-{s}")
                    } else {
                        s
                    }
                }
                _ => {
                    let val = args[0].as_float().unwrap_or(0.0);
                    format!("{:.prec$}", val, prec = decimals)
                }
            };
            // Add thousand separators
            let parts: Vec<&str> = formatted.splitn(2, '.').collect();
            let int_part = parts[0];
            let dec_part = if parts.len() > 1 {
                Some(parts[1])
            } else {
                None
            };
            let negative = int_part.starts_with('-');
            let digits: &str = if negative { &int_part[1..] } else { int_part };
            let mut with_commas = String::new();
            for (i, c) in digits.chars().rev().enumerate() {
                if i > 0 && i % 3 == 0 {
                    with_commas.push(',');
                }
                with_commas.push(c);
            }
            let with_commas: String = with_commas.chars().rev().collect();
            let mut result = if negative {
                format!("-{}", with_commas)
            } else {
                with_commas
            };
            if let Some(dec) = dec_part {
                result.push('.');
                result.push_str(dec);
            }
            Ok(Datum::String(result))
        }

        "SLEEP" => {
            // SLEEP(seconds): 0 after the wait, 1 if the request was
            // cancelled first. Operators await it (`exec_expr::eval`); this
            // is for the evaluator of stored routines, which cannot.
            let duration = sleep_duration(args)?;
            Ok(Datum::Int(i64::from(super::cancel::wait(duration))))
        }

        "__ROODB_OMITTED_NOT_NULL" => Ok(Datum::Null),

        "__TIME_TO_HHMMSS" => {
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            match super::coerce::parse_mysql_time_micros(&s) {
                Some(us) => {
                    let neg = us < 0;
                    let total_secs = us.unsigned_abs() / 1_000_000;
                    let h = total_secs / 3600;
                    let m = (total_secs % 3600) / 60;
                    let sec = total_secs % 60;
                    let hhmmss = (h * 10000 + m * 100 + sec) as i64;
                    Ok(Datum::Int(if neg { -hhmmss } else { hhmmss }))
                }
                None => Ok(Datum::Int(0)),
            }
        }

        "__TIME_TO_SORT_INT" => {
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let peer_is_datetime = args
                .get(1)
                .is_some_and(|p| !p.is_null() && is_full_datetime_str(&p.to_display_string()));
            if peer_is_datetime || is_full_datetime_str(&s) {
                if let Some(dt_us) = time_or_datetime_to_micros(&s, vars) {
                    return Ok(Datum::Int(dt_us));
                }
            }
            match super::coerce::parse_mysql_time_micros(&s) {
                Some(us) => Ok(Datum::Int(us)),
                None => Ok(Datum::Null),
            }
        }

        "__CAST_TIME" => {
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let fsp = args.get(1).and_then(Datum::as_int).unwrap_or(0).clamp(0, 6) as u8;
            match super::coerce::cast_datum_to_time(&args[0], fsp) {
                Ok(formatted) => Ok(Datum::String(formatted)),
                Err(raw) => {
                    push_eval_warning(
                        vars,
                        1292,
                        "22007",
                        &format!("Truncated incorrect time value: '{raw}'"),
                    );
                    Ok(Datum::Null)
                }
            }
        }

        "__CAST_DATE" => {
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let raw = args[0].to_display_string();
            match super::coerce::parse_mysql_temporal_meta_fsp(
                &raw,
                crate::sql::SqlMode::EMPTY,
                crate::catalog::TemporalKind::Date,
                0,
            ) {
                Ok(parsed) => Ok(Datum::String(parsed.formatted)),
                Err(_) => {
                    push_eval_warning(
                        vars,
                        1292,
                        "22007",
                        &format!("Incorrect date value: '{raw}'"),
                    );
                    Ok(Datum::Null)
                }
            }
        }

        "__TEMPORAL_CMP_NORM" => {
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            if matches!(args[0], Datum::Int(0) | Datum::UnsignedInt(0)) {
                return Ok(Datum::String("0000-00-00 00:00:00".to_string()));
            }
            let raw = args[0].to_display_string();
            match super::coerce::normalize_temporal_for_compare(
                &raw,
                crate::catalog::TemporalKind::DateTime,
                0,
            ) {
                Ok(parsed) => Ok(Datum::String(parsed.formatted)),
                Err(_) => Ok(args[0].clone()),
            }
        }

        "__CAST_DATETIME" => {
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let fsp = args.get(1).and_then(Datum::as_int).unwrap_or(0).clamp(0, 6) as u8;
            let raw = args[0].to_display_string();
            match super::coerce::parse_mysql_temporal_meta_fsp(
                &raw,
                crate::sql::SqlMode::EMPTY,
                crate::catalog::TemporalKind::DateTime,
                fsp,
            ) {
                Ok(parsed) => Ok(Datum::String(parsed.formatted)),
                Err(_) => {
                    push_eval_warning(
                        vars,
                        1292,
                        "22007",
                        &format!("Incorrect datetime value: '{raw}'"),
                    );
                    Ok(Datum::Null)
                }
            }
        }

        "__YEAR_COERCE" => Ok(super::coerce::coerce_year_cmp_datum(&args[0])),

        "__ENUM_TO_INT" => {
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let val = args[0].to_display_string();
            if val.is_empty() {
                return Ok(Datum::Int(0));
            }
            let trimmed = val.trim_end_matches(' ');
            for (idx, m) in args[1..].iter().enumerate() {
                let ms = m.to_display_string();
                if collation.cmp_str(trimmed, ms.trim_end_matches(' ')) == std::cmp::Ordering::Equal
                {
                    return Ok(Datum::Int((idx + 1) as i64));
                }
            }
            Ok(Datum::Int(0))
        }

        "__FLOAT32_ROUND" => {
            let f = match &args[0] {
                Datum::Null => return Ok(Datum::Null),
                Datum::Float(v) => *v,
                Datum::Int(i) => *i as f64,
                Datum::UnsignedInt(u) => *u as f64,
                Datum::Decimal { value, scale } => *value as f64 / 10f64.powi(i32::from(*scale)),
                Datum::String(s) => s.trim().parse::<f64>().unwrap_or(0.0),
                other => other.numeric_as_f64().unwrap_or(0.0),
            };
            let v = (f as f32) as f64;
            Ok(Datum::Float(if v == 0.0 { 0.0 } else { v }))
        }

        "LOAD_FILE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "LOAD_FILE requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let path = args[0].to_display_string();
            let priv_dir = crate::executor::cancel::secure_file_priv();
            let resolved =
                match crate::sql::load_data::resolve_secure_file_path(priv_dir.as_deref(), &path) {
                    Ok(p) => p,
                    Err(_) => return Ok(Datum::Null),
                };
            let meta = match std::fs::metadata(&resolved) {
                Ok(m) if m.is_file() && m.len() <= 64 * 1024 * 1024 => m,
                _ => return Ok(Datum::Null),
            };
            let _ = meta;
            match std::fs::read(&resolved) {
                Ok(bytes) => Ok(Datum::Bytes(bytes)),
                Err(_) => Ok(Datum::Null),
            }
        }

        "CONNECTION_ID" => Ok(Datum::Int(get_connection_id(vars) as i64)),

        "USER" | "SESSION_USER" | "SYSTEM_USER" => {
            Ok(get_sys_var_string(vars, "__sys_user", "root@localhost"))
        }

        "CURRENT_USER" => Ok(get_sys_var_string(vars, "__sys_current_user", "root@%")),

        "CURRENT_ROLE" => Ok(get_sys_var_string(vars, "__sys_current_role", "NONE")),

        "VERSION" => Ok(Datum::String("8.0.0-RooDB".to_string())),

        "DATABASE" | "SCHEMA" => {
            // MySQL returns NULL when no database is selected
            if let Some(v) = vars {
                let r = v.read();
                match r.get("__sys_database") {
                    Some(Datum::Null) | None => Ok(Datum::Null),
                    Some(d) => Ok(d.clone()),
                }
            } else {
                Ok(Datum::Null)
            }
        }

        "LAST_INSERT_ID" => {
            if !args.is_empty() {
                // LAST_INSERT_ID(expr) — set the value and return it
                let datum = match &args[0] {
                    Datum::UnsignedInt(u) => Datum::UnsignedInt(*u),
                    other => Datum::Int(other.as_int().unwrap_or(0)),
                };
                if let Some(v) = vars {
                    let mut w = v.write();
                    w.insert("__sys_last_insert_id".to_string(), datum.clone());
                }
                Ok(datum)
            } else if let Some(v) = vars {
                let r = v.read();
                match r.get("__sys_last_insert_id") {
                    Some(Datum::UnsignedInt(u)) => Ok(Datum::UnsignedInt(*u)),
                    Some(Datum::Int(i)) => Ok(Datum::Int(*i)),
                    _ => Ok(Datum::Int(0)),
                }
            } else {
                Ok(Datum::Int(0))
            }
        }

        "FOUND_ROWS" => Ok(Datum::Int(get_sys_var_int(vars, "__sys_found_rows"))),

        "ROW_COUNT" => Ok(Datum::Int(get_sys_var_int(vars, "__sys_row_count"))),

        "TO_DAYS" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "TO_DAYS requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            // Parse date string and convert to days since year 0
            let s = args[0].to_display_string();
            match parse_date_to_days(&s) {
                Some(days) => Ok(Datum::Int(days)),
                None => Ok(Datum::Null),
            }
        }

        "TO_SECONDS" => {
            // TO_SECONDS(date) — number of seconds since year 0
            // = TO_DAYS(date) * 86400 + HOUR*3600 + MINUTE*60 + SECOND
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "TO_SECONDS requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            match parse_date_to_days(&s) {
                Some(days) => {
                    let p = parse_to_parts(&s);
                    let time_secs = p
                        .map(|p| p.hour as i64 * 3600 + p.minute as i64 * 60 + p.second as i64)
                        .unwrap_or(0);
                    Ok(Datum::Int(days * 86400 + time_secs))
                }
                None => Ok(Datum::Null),
            }
        }

        "FROM_DAYS" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "FROM_DAYS requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let day_num = args[0].as_int().unwrap_or(0);
            if day_num <= 0 {
                return Ok(Datum::String("0000-00-00".to_string()));
            }
            // MySQL TO_DAYS('1970-01-01') = 719528 (days since year 0).
            let epoch_days = day_num - 719_528;
            let (y, m, d) = days_from_epoch_to_ymd(epoch_days);
            Ok(Datum::String(format!("{:04}-{:02}-{:02}", y, m, d)))
        }

        "DATEDIFF" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "DATEDIFF requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let d1 = parse_date_to_days(&args[0].to_display_string());
            let d2 = parse_date_to_days(&args[1].to_display_string());
            match (d1, d2) {
                (Some(a), Some(b)) => Ok(Datum::Int(a - b)),
                _ => Ok(Datum::Null),
            }
        }

        "YEAR" | "MONTH" | "DAYOFMONTH" | "DAY" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(format!(
                    "{} requires 1 argument",
                    name_upper
                )));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            match parse_to_parts(&s) {
                Some(p) => {
                    let val = match name_upper {
                        "YEAR" => p.year,
                        "MONTH" => p.month as i64,
                        "DAYOFMONTH" | "DAY" => p.day as i64,
                        _ => unreachable!(),
                    };
                    Ok(Datum::Int(val))
                }
                None => Ok(Datum::Null),
            }
        }

        "FIELD" => {
            if args.is_empty() {
                return Err(ExecutorError::InvalidOperation(
                    "FIELD requires at least 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Int(0));
            }
            let search = &args[0];
            for (i, arg) in args[1..].iter().enumerate() {
                if !arg.is_null() && search.sql_eq(arg, collation) {
                    return Ok(Datum::Int((i + 1) as i64));
                }
            }
            Ok(Datum::Int(0))
        }

        "ELT" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "ELT requires at least 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let idx = args[0].as_int().unwrap_or(0);
            if idx < 1 || idx as usize > args.len() - 1 {
                return Ok(Datum::Null);
            }
            Ok(args[idx as usize].clone())
        }

        "FIND_IN_SET" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "FIND_IN_SET requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let needle = args[0].to_display_string();
            let haystack = args[1].to_display_string();
            if haystack.is_empty() {
                return Ok(Datum::Int(0));
            }
            for (i, item) in haystack.split(',').enumerate() {
                if collation.eq_str(item, &needle) {
                    return Ok(Datum::Int((i + 1) as i64));
                }
            }
            Ok(Datum::Int(0))
        }

        "MAKE_SET" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "MAKE_SET requires at least 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let bits = args[0].as_int().unwrap_or(0) as u64;
            let mut result = Vec::new();
            for (i, arg) in args[1..].iter().enumerate() {
                if bits & (1u64 << i) != 0 && !arg.is_null() {
                    result.push(arg.to_display_string());
                }
            }
            Ok(Datum::String(result.join(",")))
        }

        "TIMEDIFF" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "TIMEDIFF requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let s1 = args[0].to_display_string();
            let s2 = args[1].to_display_string();
            let secs1 = parse_time_to_secs(&s1);
            let secs2 = parse_time_to_secs(&s2);
            let diff = secs1 - secs2;
            let sign = if diff < 0 { "-" } else { "" };
            let abs_diff = diff.unsigned_abs();
            let hours = abs_diff / 3600;
            let mins = (abs_diff % 3600) / 60;
            let secs = abs_diff % 60;
            Ok(Datum::String(format!(
                "{}{:02}:{:02}:{:02}",
                sign, hours, mins, secs
            )))
        }

        "ADDTIME" | "SUBTIME" => {
            // ADDTIME(expr1, expr2) — adds time expr2 to expr1
            // SUBTIME(expr1, expr2) — subtracts time expr2 from expr1
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(format!(
                    "{} requires 2 arguments",
                    name_upper
                )));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let s1 = args[0].to_display_string();
            let s2 = args[1].to_display_string();
            let is_datetime = s1.contains('-');
            // Parse arg2 as a MySQL TIME value (accepts 'D HH:MM:SS[.ffffff]')
            let Some(time_micros) = super::coerce::parse_mysql_time_micros(&s2) else {
                return Ok(Datum::Null);
            };
            let frac_precision = |s: &str| -> usize {
                s.trim()
                    .rsplit_once('.')
                    .filter(|(_, f)| !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()))
                    .map(|(_, f)| f.len().min(6))
                    .unwrap_or(0)
            };
            let parse_frac_us = |s: &str| -> i64 {
                s.trim()
                    .rsplit_once('.')
                    .filter(|(_, f)| !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()))
                    .and_then(|(_, f)| {
                        let mut buf = String::with_capacity(6);
                        for ch in f.chars().take(6) {
                            buf.push(ch);
                        }
                        while buf.len() < 6 {
                            buf.push('0');
                        }
                        buf.parse::<i64>().ok()
                    })
                    .unwrap_or(0)
            };
            let out_fsp = frac_precision(&s1).max(frac_precision(&s2));
            if is_datetime {
                match parse_to_parts(&s1) {
                    Some(p) => {
                        let total_secs = ymd_to_days_from_epoch(p.year, p.month, p.day) * 86400
                            + p.hour as i64 * 3600
                            + p.minute as i64 * 60
                            + p.second as i64;
                        let total_us = total_secs * 1_000_000 + parse_frac_us(&s1);
                        let res_us = if name_upper == "ADDTIME" {
                            total_us + time_micros
                        } else {
                            total_us - time_micros
                        };
                        let res_secs = res_us.div_euclid(1_000_000);
                        let rem_us = res_us.rem_euclid(1_000_000);
                        let rp = DateTimeParts::from_unix_seconds(res_secs);
                        if out_fsp > 0 {
                            let div = 10_i64.pow(6 - out_fsp as u32);
                            Ok(Datum::String(format!(
                                "{}.{:0width$}",
                                rp.format_datetime(),
                                rem_us / div,
                                width = out_fsp
                            )))
                        } else {
                            Ok(Datum::String(rp.format_datetime()))
                        }
                    }
                    None => Ok(Datum::Null),
                }
            } else {
                // Time + time
                let us1 = super::coerce::parse_mysql_time_micros(&s1)
                    .unwrap_or_else(|| parse_time_hms_to_secs(&s1) * 1_000_000);
                let res_us = if name_upper == "ADDTIME" {
                    us1 + time_micros
                } else {
                    us1 - time_micros
                };
                let sign = if res_us < 0 { "-" } else { "" };
                let abs_us = res_us.unsigned_abs();
                let abs_secs = abs_us / 1_000_000;
                let rem_us = abs_us % 1_000_000;
                if out_fsp > 0 {
                    let div = 10_u64.pow(6 - out_fsp as u32);
                    Ok(Datum::String(format!(
                        "{}{:02}:{:02}:{:02}.{:0width$}",
                        sign,
                        abs_secs / 3600,
                        (abs_secs % 3600) / 60,
                        abs_secs % 60,
                        rem_us / div,
                        width = out_fsp
                    )))
                } else {
                    Ok(Datum::String(format!(
                        "{}{:02}:{:02}:{:02}",
                        sign,
                        abs_secs / 3600,
                        (abs_secs % 3600) / 60,
                        abs_secs % 60
                    )))
                }
            }
        }

        "TIMESTAMPDIFF" => {
            // TIMESTAMPDIFF(unit, datetime1, datetime2) -> integer
            if args.len() != 3 {
                return Err(ExecutorError::InvalidOperation(
                    "TIMESTAMPDIFF requires 3 arguments".to_string(),
                ));
            }
            if args[1].is_null() || args[2].is_null() {
                return Ok(Datum::Null);
            }
            let unit = args[0].to_display_string().to_uppercase();
            let s1 = args[1].to_display_string();
            let s2 = args[2].to_display_string();
            let dt1 = parse_datetime_simple(&s1);
            let dt2 = parse_datetime_simple(&s2);
            match (dt1, dt2) {
                (Some(d1), Some(d2)) => {
                    let result = timestampdiff_calc(&unit, &d1, &d2);
                    Ok(Datum::Int(result))
                }
                _ => Ok(Datum::Null),
            }
        }

        "TIMESTAMPADD" => {
            // TIMESTAMPADD(unit, interval, datetime) -> datetime string
            if args.len() != 3 {
                return Err(ExecutorError::InvalidOperation(
                    "TIMESTAMPADD requires 3 arguments".to_string(),
                ));
            }
            if args[1].is_null() || args[2].is_null() {
                return Ok(Datum::Null);
            }
            let unit = args[0].to_display_string().to_uppercase();
            let interval_val = args[1].as_int().unwrap_or(0);
            let s = args[2].to_display_string();
            match parse_datetime_simple(&s) {
                Some(dt) => {
                    let result = timestampadd_calc(&unit, interval_val, &dt);
                    Ok(Datum::String(result))
                }
                None => Ok(Datum::Null),
            }
        }

        // GET_LOCK waits: operators await it (`exec_expr::eval`); this is
        // for the evaluator of stored routines, which cannot.
        "GET_LOCK" => super::user_lock::get_lock_blocking(args),
        "RELEASE_LOCK" => super::user_lock::release_lock(args),
        "RELEASE_ALL_LOCKS" => super::user_lock::release_all_locks(),
        "IS_FREE_LOCK" => super::user_lock::is_free_lock(args),
        "IS_USED_LOCK" => super::user_lock::is_used_lock(args),

        "INET_NTOA" => {
            if args.is_empty() || args[0].is_null() {
                return Ok(Datum::Null);
            }
            let n = args[0].as_int().unwrap_or(0) as u32;
            Ok(Datum::String(format!(
                "{}.{}.{}.{}",
                (n >> 24) & 0xFF,
                (n >> 16) & 0xFF,
                (n >> 8) & 0xFF,
                n & 0xFF
            )))
        }

        "INET_ATON" => {
            if args.is_empty() || args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let raw_parts: Vec<&str> = s.split('.').collect();
            if raw_parts.len() != 4 {
                return Ok(Datum::Null);
            }
            let mut parts = [0u32; 4];
            for (i, p) in raw_parts.iter().enumerate() {
                match p.parse::<u32>() {
                    Ok(v) if v <= 255 => parts[i] = v,
                    _ => return Ok(Datum::Null),
                }
            }
            let val = (parts[0] << 24) | (parts[1] << 16) | (parts[2] << 8) | parts[3];
            Ok(Datum::Int(val as i64))
        }

        "INET6_ATON" => {
            if args.is_empty() || args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let trimmed = s.trim();
            // Try IPv6
            if let Ok(addr) = trimmed.parse::<std::net::Ipv6Addr>() {
                return Ok(Datum::Bytes(addr.octets().to_vec()));
            }
            // Try IPv4 (returns 4-byte binary)
            if let Ok(addr) = trimmed.parse::<std::net::Ipv4Addr>() {
                return Ok(Datum::Bytes(addr.octets().to_vec()));
            }
            Ok(Datum::Null)
        }

        "INET6_NTOA" => {
            if args.is_empty() || args[0].is_null() {
                return Ok(Datum::Null);
            }
            match &args[0] {
                Datum::Bytes(b) if b.len() == 16 => {
                    let octets: [u8; 16] = b[..16].try_into().unwrap();
                    let addr = std::net::Ipv6Addr::from(octets);
                    Ok(Datum::String(addr.to_string()))
                }
                Datum::Bytes(b) if b.len() == 4 => {
                    let octets: [u8; 4] = b[..4].try_into().unwrap();
                    let addr = std::net::Ipv4Addr::from(octets);
                    Ok(Datum::String(addr.to_string()))
                }
                _ => Ok(Datum::Null),
            }
        }

        "CURDATE" | "CURRENT_DATE" => {
            let p = session_now_parts(vars);
            Ok(Datum::String(p.format_date()))
        }
        "NOW" | "CURRENT_TIMESTAMP" | "LOCALTIME" | "LOCALTIMESTAMP" => {
            let fsp = parse_fsp_arg(args, name)?;
            let p = session_now_parts(vars);
            Ok(Datum::String(p.format_datetime_fsp(fsp)))
        }
        "SYSDATE" => {
            let fsp = parse_fsp_arg(args, name)?;
            let p = if is_sysdate_is_now(vars) {
                session_now_parts(vars)
            } else {
                system_now_parts()
            };
            Ok(Datum::String(p.format_datetime_fsp(fsp)))
        }
        "CURTIME" | "CURRENT_TIME" => {
            let fsp = parse_fsp_arg(args, name)?;
            let p = session_now_parts(vars);
            Ok(Datum::String(p.format_time_fsp(fsp)))
        }
        "UTC_DATE" => {
            let p = session_now_utc_parts(vars);
            Ok(Datum::String(p.format_date()))
        }
        "UTC_TIME" => {
            let fsp = parse_fsp_arg(args, name)?;
            let p = session_now_utc_parts(vars);
            Ok(Datum::String(p.format_time_fsp(fsp)))
        }
        "UTC_TIMESTAMP" => {
            let fsp = parse_fsp_arg(args, name)?;
            let p = session_now_utc_parts(vars);
            Ok(Datum::String(p.format_datetime_fsp(fsp)))
        }

        // ── Date/time format-string functions ──
        "DATE_FORMAT" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "DATE_FORMAT requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let fmt = args[1].to_display_string();
            match parse_to_parts(&s) {
                Some(p) => Ok(Datum::String(format_datetime_fmt(&p, &fmt))),
                None => Ok(Datum::Null),
            }
        }

        "TIME_FORMAT" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "TIME_FORMAT requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let fmt = args[1].to_display_string();
            // TIME_FORMAT: parse as time, date parts stay zero
            match parse_to_parts(&s) {
                Some(p) => {
                    let time_only = DateTimeParts {
                        year: 0,
                        month: 0,
                        day: 0,
                        hour: p.hour,
                        minute: p.minute,
                        second: p.second,
                        microsecond: p.microsecond,
                        negative: p.negative,
                    };
                    Ok(Datum::String(format_datetime_fmt(&time_only, &fmt)))
                }
                None => Ok(Datum::Null),
            }
        }

        "STR_TO_DATE" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "STR_TO_DATE requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let input = args[0].to_display_string();
            let fmt = args[1].to_display_string();
            match parse_datetime_fmt(&input, &fmt) {
                Some(p) => {
                    let has_date = p.year != 0 || p.month != 0 || p.day != 0;
                    let has_time =
                        p.hour != 0 || p.minute != 0 || p.second != 0 || p.microsecond != 0;
                    if has_date && has_time {
                        Ok(Datum::String(p.format_datetime()))
                    } else if has_date {
                        Ok(Datum::String(p.format_date()))
                    } else {
                        Ok(Datum::String(p.format_time()))
                    }
                }
                None => Ok(Datum::Null),
            }
        }

        "GET_FORMAT" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "GET_FORMAT requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let type_name = args[0].to_display_string().to_uppercase();
            let standard = args[1].to_display_string().to_uppercase();
            match get_format_string(&type_name, &standard) {
                Some(fmt) => Ok(Datum::String(fmt.to_string())),
                None => Ok(Datum::Null),
            }
        }

        "FROM_UNIXTIME" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutorError::InvalidOperation(
                    "FROM_UNIXTIME requires 1 or 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let ts = args[0].as_int().unwrap_or(0);
            if ts < 0 {
                return Ok(Datum::Null);
            }
            let tz_offset = session_time_zone_offset_secs(vars);
            let Some(adj) = ts.checked_add(tz_offset) else {
                return Ok(Datum::Null);
            };
            let p = DateTimeParts::from_unix_seconds(adj);
            if args.len() == 2 {
                if args[1].is_null() {
                    return Ok(Datum::Null);
                }
                let fmt = args[1].to_display_string();
                Ok(Datum::String(format_datetime_fmt(&p, &fmt)))
            } else {
                Ok(Datum::String(p.format_datetime()))
            }
        }

        "CONVERT_TZ" => {
            // CONVERT_TZ(dt, from_tz, to_tz)
            // Simplified: supports '+HH:MM' / '-HH:MM' offset format and 'SYSTEM'/'UTC'
            if args.len() != 3 {
                return Err(ExecutorError::InvalidOperation(
                    "CONVERT_TZ requires 3 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() || args[2].is_null() {
                return Ok(Datum::Null);
            }
            let dt_str = args[0].to_display_string();
            let from_tz = args[1].to_display_string();
            let to_tz = args[2].to_display_string();

            let from_offset = tz_offset_seconds(&from_tz);
            let to_offset = tz_offset_seconds(&to_tz);

            match (from_offset, to_offset) {
                (Some(from_off), Some(to_off)) => {
                    match parse_to_parts(&dt_str) {
                        Some(p) => {
                            // Convert to UTC first, then to target TZ
                            let unix_secs = ymd_to_days_from_epoch(p.year, p.month, p.day) * 86400
                                + p.hour as i64 * 3600
                                + p.minute as i64 * 60
                                + p.second as i64
                                - from_off;
                            let result_secs = unix_secs + to_off;
                            let rp = DateTimeParts::from_unix_seconds(result_secs);
                            Ok(Datum::String(rp.format_datetime()))
                        }
                        None => Ok(Datum::Null),
                    }
                }
                _ => Ok(Datum::Null),
            }
        }

        // ── Date/time extraction functions ──
        "HOUR" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "HOUR requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => Ok(Datum::Int(p.hour as i64)),
                None => Ok(Datum::Null),
            }
        }

        "MINUTE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "MINUTE requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => Ok(Datum::Int(p.minute as i64)),
                None => Ok(Datum::Null),
            }
        }

        "SECOND" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "SECOND requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => Ok(Datum::Int(p.second as i64)),
                None => Ok(Datum::Null),
            }
        }

        "MICROSECOND" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "MICROSECOND requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => Ok(Datum::Int(p.microsecond as i64)),
                None => Ok(Datum::Null),
            }
        }

        "DAYOFWEEK" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "DAYOFWEEK requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) if p.month > 0 && p.day > 0 => Ok(Datum::Int(p.day_of_week() as i64)),
                _ => Ok(Datum::Null),
            }
        }

        "DAYOFYEAR" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "DAYOFYEAR requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) if p.month > 0 && p.day > 0 => Ok(Datum::Int(p.day_of_year() as i64)),
                _ => Ok(Datum::Null),
            }
        }

        "WEEKDAY" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "WEEKDAY requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) if p.month > 0 && p.day > 0 => Ok(Datum::Int(p.weekday() as i64)),
                _ => Ok(Datum::Null),
            }
        }

        "DAYNAME" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "DAYNAME requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => {
                    if p.month == 0 || p.day == 0 {
                        return Ok(Datum::Null);
                    }
                    let dow = p.day_of_week_zero() as usize;
                    Ok(Datum::String(WEEKDAY_NAMES[dow % 7].to_string()))
                }
                None => Ok(Datum::Null),
            }
        }

        "MONTHNAME" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "MONTHNAME requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => {
                    if p.month == 0 || p.month > 12 {
                        return Ok(Datum::Null);
                    }
                    Ok(Datum::String(MONTH_NAMES[p.month as usize].to_string()))
                }
                None => Ok(Datum::Null),
            }
        }

        "WEEK" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutorError::InvalidOperation(
                    "WEEK requires 1 or 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let mode = if args.len() == 2 {
                args[1].as_int().unwrap_or(0) as u32
            } else {
                0
            };
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) if p.month > 0 && p.day > 0 => Ok(Datum::Int(p.week_number(mode) as i64)),
                _ => Ok(Datum::Null),
            }
        }

        "WEEKOFYEAR" => {
            // WEEKOFYEAR(date) is equivalent to WEEK(date, 3) — ISO week number
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "WEEKOFYEAR requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) if p.month > 0 && p.day > 0 => Ok(Datum::Int(p.week_number(3) as i64)),
                _ => Ok(Datum::Null),
            }
        }

        "QUARTER" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "QUARTER requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => Ok(Datum::Int(p.quarter() as i64)),
                None => Ok(Datum::Null),
            }
        }

        "YEARWEEK" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutorError::InvalidOperation(
                    "YEARWEEK requires 1 or 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let mode = if args.len() == 2 {
                args[1].as_int().unwrap_or(0) as u32
            } else {
                0
            };
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) if p.month > 0 && p.day > 0 => {
                    // MySQL YEARWEEK always sets the WEEK_YEAR bit (mode | 2) so
                    // early-January days before the first week belong to the prior year.
                    let wk = p.week_number(mode | 2);
                    // If early January falls in the last week of the prior year,
                    // YEARWEEK must report the prior year
                    let display_year = if wk > 51 && p.month == 1 {
                        p.year - 1
                    } else {
                        p.year
                    };
                    Ok(Datum::Int(display_year * 100 + wk as i64))
                }
                _ => Ok(Datum::Null),
            }
        }

        // ── Conversion/constructor functions ──
        "UNIX_TIMESTAMP" | "__UNIX_TIMESTAMP_FSP" => {
            if args.is_empty() {
                // 0-arg: current Unix timestamp (respects SET timestamp and statement-fixed clock)
                return Ok(Datum::Int(session_now_unix_secs(vars)));
            }
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "UNIX_TIMESTAMP requires 0 or 1 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let force_fsp = name == "__UNIX_TIMESTAMP_FSP";
            let tz_offset = session_time_zone_offset_secs(vars);
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => {
                    let secs = p.to_unix_seconds() - tz_offset;
                    if force_fsp || p.microsecond != 0 {
                        let scaled = i128::from(secs) * 1_000_000 + i128::from(p.microsecond);
                        Ok(Datum::Decimal {
                            value: scaled,
                            scale: 6,
                        })
                    } else {
                        Ok(Datum::Int(secs))
                    }
                }
                None => Ok(Datum::Null),
            }
        }

        "LAST_DAY" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "LAST_DAY requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let raw = args[0].to_display_string();
            match parse_to_parts(&raw) {
                Some(p) => {
                    if p.month == 0 || p.month > 12 || p.day == 0 {
                        let shown = if p.year == 0 && p.month == 0 && p.day == 0 {
                            "0000-00-00"
                        } else {
                            raw.as_str()
                        };
                        push_eval_warning(
                            vars,
                            1292,
                            "22007",
                            &format!("Incorrect datetime value: '{shown}'"),
                        );
                        return Ok(Datum::Null);
                    }
                    let last = days_in_month(p.year, p.month);
                    Ok(Datum::String(format!(
                        "{:04}-{:02}-{:02}",
                        p.year, p.month, last
                    )))
                }
                None => Ok(Datum::Null),
            }
        }

        // Internal: __INTERVAL(value, unit) — encodes INTERVAL for DATE_ADD/DATE_SUB
        "__INTERVAL" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "__INTERVAL requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let val = args[0].to_display_string();
            let unit = args[1].to_display_string();
            Ok(Datum::String(format!("{} {}", val, unit)))
        }

        // Internal: __EXTRACT(field, expr) — implements EXTRACT(field FROM expr)
        "__EXTRACT" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "__EXTRACT requires 2 arguments".to_string(),
                ));
            }
            if args[1].is_null() {
                return Ok(Datum::Null);
            }
            let field = args[0].to_display_string().to_uppercase();
            let s = args[1].to_display_string();
            match parse_to_parts(&s) {
                Some(p) => Ok(Datum::Int(extract_field(&field, &p))),
                None => Ok(Datum::Null),
            }
        }

        "DATE_ADD" | "ADDDATE" | "DATE_SUB" | "SUBDATE" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(format!(
                    "{} requires 2 arguments",
                    name_upper
                )));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let date_str = args[0].to_display_string();
            let interval_str = args[1].to_display_string();
            let is_sub = name_upper == "DATE_SUB" || name_upper == "SUBDATE";
            // Warn with 1292 when 2-arg ADDDATE/SUBDATE receives a string day
            // count with trailing non-integer text (e.g. '1 01:01:01').
            let trimmed_iv = interval_str.trim();
            let has_unit = trimmed_iv
                .rsplit_once(' ')
                .is_some_and(|(_, u)| u.bytes().all(|b| b.is_ascii_alphabetic() || b == b'_'));
            if !has_unit && matches!(args[1], Datum::String(_)) {
                let lead_len = trimmed_iv
                    .bytes()
                    .enumerate()
                    .take_while(|&(i, b)| {
                        b.is_ascii_digit() || (i == 0 && matches!(b, b'+' | b'-'))
                    })
                    .count();
                if lead_len > 0 && lead_len < trimmed_iv.len() {
                    push_eval_warning(
                        vars,
                        1292,
                        "22007",
                        &format!("Truncated incorrect INTEGER value: '{interval_str}'"),
                    );
                }
            }
            match eval_date_add_sub(&date_str, &interval_str, is_sub) {
                DateAddResult::Value(result) => Ok(Datum::String(result)),
                DateAddResult::Overflow => {
                    push_eval_warning(
                        vars,
                        1441,
                        "22008",
                        "Datetime function: datetime field overflow",
                    );
                    Ok(Datum::Null)
                }
                DateAddResult::Invalid => Ok(Datum::Null),
            }
        }

        "MAKEDATE" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "MAKEDATE requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let year = args[0].as_int().unwrap_or(0);
            let doy = args[1].as_int().unwrap_or(0);
            if doy < 1 {
                return Ok(Datum::Null);
            }
            // Jan 1 of year + (doy - 1) days
            let epoch_days = ymd_to_days_from_epoch(year, 1, 1) + doy - 1;
            let (y, m, d) = days_from_epoch_to_ymd(epoch_days);
            Ok(Datum::String(format!("{:04}-{:02}-{:02}", y, m, d)))
        }

        "MAKETIME" => {
            if args.len() != 3 {
                return Err(ExecutorError::InvalidOperation(
                    "MAKETIME requires 3 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() || args[2].is_null() {
                return Ok(Datum::Null);
            }
            let h = args[0].as_int().unwrap_or(0);
            let m = args[1].as_int().unwrap_or(0);
            let s = args[2].as_int().unwrap_or(0);
            Ok(Datum::String(format!("{:02}:{:02}:{:02}", h, m, s)))
        }

        "SEC_TO_TIME" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "SEC_TO_TIME requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let total = args[0].as_int().unwrap_or(0);
            Ok(Datum::String(secs_to_time_string(total)))
        }

        "TIME_TO_SEC" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "TIME_TO_SEC requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            Ok(Datum::Int(parse_time_to_secs(&s)))
        }

        "PERIOD_ADD" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "PERIOD_ADD requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let period = args[0].as_int().unwrap_or(0);
            let n = args[1].as_int().unwrap_or(0);
            let total = period_to_months(period) + n;
            Ok(Datum::Int(months_to_period(total)))
        }

        "PERIOD_DIFF" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "PERIOD_DIFF requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let p1 = args[0].as_int().unwrap_or(0);
            let p2 = args[1].as_int().unwrap_or(0);
            let diff = period_to_months(p1) - period_to_months(p2);
            Ok(Datum::Int(diff))
        }

        "DATE" => {
            // DATE(expr) — extract date part from datetime
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "DATE requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => Ok(Datum::String(p.format_date())),
                None => Ok(Datum::Null),
            }
        }

        "TIME" => {
            // TIME(expr) — extract time part from datetime
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "TIME requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match parse_to_parts(&args[0].to_display_string()) {
                Some(p) => Ok(Datum::String(p.format_time())),
                None => Ok(Datum::Null),
            }
        }

        // STDDEV/VARIANCE family: handled as aggregate functions in aggregate.rs.
        // If called as scalar (e.g. SELECT STDDEV(1)), treat as single-value aggregate.
        "STDDEV" | "STDDEV_POP" | "STDDEV_SAMP" | "STD" | "VARIANCE" | "VAR_POP" | "VAR_SAMP" => {
            if args.is_empty() || args[0].is_null() {
                return Ok(Datum::Null);
            }
            // Single value: population stddev/variance is 0
            Ok(Datum::Float(0.0))
        }

        "TIMESTAMP" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutorError::InvalidOperation(
                    "TIMESTAMP requires 1 or 2 arguments".to_string(),
                ));
            }
            if args.iter().any(Datum::is_null) {
                return Ok(Datum::Null);
            }
            let a0_str = args[0].to_display_string();
            let Some(mut base) = parse_to_parts(&a0_str) else {
                return Ok(Datum::Null);
            };
            let base_has_frac = split_date_time_str(a0_str.trim())
                .and_then(|(_, t)| t)
                .is_some_and(|t| t.contains('.'));
            if args.len() == 2 {
                let time_s = args[1].to_display_string();
                let time_trimmed = time_s.trim();
                let (neg, rest) = if let Some(r) = time_trimmed.strip_prefix('-') {
                    (true, r)
                } else {
                    (false, time_trimmed)
                };
                let Some(tp) = parse_time_parts(rest) else {
                    return Ok(Datum::Null);
                };
                let delta_us: i128 = (i128::from(tp.hour) * 3600
                    + i128::from(tp.minute) * 60
                    + i128::from(tp.second))
                    * 1_000_000
                    + i128::from(tp.microsecond);
                let signed_delta = if neg { -delta_us } else { delta_us };
                let base_us: i128 =
                    i128::from(base.to_unix_seconds()) * 1_000_000 + i128::from(base.microsecond);
                let Some(total_us) = base_us.checked_add(signed_delta) else {
                    return Ok(Datum::Null);
                };
                let secs_128 = total_us.div_euclid(1_000_000);
                let Ok(secs) = i64::try_from(secs_128) else {
                    return Ok(Datum::Null);
                };
                let micros = total_us.rem_euclid(1_000_000) as u32;
                base = DateTimeParts::from_unix_seconds(secs);
                base.microsecond = micros;
                let want_frac =
                    base_has_frac || time_trimmed.contains('.') || base.microsecond != 0;
                if want_frac {
                    return Ok(Datum::String(format!(
                        "{}.{:06}",
                        base.format_datetime(),
                        base.microsecond
                    )));
                }
            } else if base.microsecond != 0 || base_has_frac {
                return Ok(Datum::String(format!(
                    "{}.{:06}",
                    base.format_datetime(),
                    base.microsecond
                )));
            }
            Ok(Datum::String(base.format_datetime()))
        }

        "REGEXP" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "REGEXP requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let pattern = args[1].to_display_string();
            match regex::Regex::new(&pattern) {
                Ok(re) => Ok(Datum::Bool(re.is_match(&s))),
                Err(_) => Ok(Datum::Null),
            }
        }

        "REGEXP_LIKE" => {
            if args.len() < 2 || args.len() > 3 {
                return Err(ExecutorError::InvalidOperation(
                    "REGEXP_LIKE requires 2 or 3 arguments".to_string(),
                ));
            }
            if args.iter().any(Datum::is_null) {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let pat = args[1].to_display_string();
            let match_type = args.get(2).map(Datum::to_display_string);
            let default_ci = collation != crate::collation::CollationId::Binary
                && !collation.sql_name().ends_with("_bin")
                && !collation.sql_name().ends_with("_cs");
            let re = build_mysql_regex(&pat, match_type.as_deref(), default_ci, "regexp_like")?;
            Ok(Datum::Int(i64::from(re.is_match(&s))))
        }

        "REGEXP_INSTR" => {
            if args.len() < 2 || args.len() > 6 {
                return Err(ExecutorError::InvalidOperation(
                    "REGEXP_INSTR requires 2 to 6 arguments".to_string(),
                ));
            }
            if args.iter().any(Datum::is_null) {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let pat = args[1].to_display_string();
            let pos = match args.get(2) {
                Some(d) => parse_regex_int_arg(d, "regexp_instr")?,
                None => 1,
            };
            let occ = match args.get(3) {
                Some(d) => parse_regex_int_arg(d, "regexp_instr")?,
                None => 1,
            };
            let ret_opt = match args.get(4) {
                Some(d) => parse_regex_int_arg(d, "regexp_instr")?,
                None => 0,
            };
            let match_type = args.get(5).map(Datum::to_display_string);
            if pos < 1 || occ < 1 || !(0..=1).contains(&ret_opt) {
                return Err(ExecutorError::mysql(
                    1210,
                    "HY000",
                    "Incorrect arguments to regexp_instr",
                ));
            }
            let default_ci = collation != crate::collation::CollationId::Binary
                && !collation.sql_name().ends_with("_bin")
                && !collation.sql_name().ends_with("_cs");
            let re = build_mysql_regex(&pat, match_type.as_deref(), default_ci, "regexp_instr")?;
            let start_byte = char_pos_to_byte_index_checked(&s, pos)?;
            let target_idx = (occ - 1) as usize;
            let hit = regex_find_nth_at(&re, &s, start_byte, target_idx).map(|m| {
                if ret_opt == 0 {
                    m.start()
                } else {
                    m.end()
                }
            });
            if let Some(abs_byte) = hit {
                let char_idx = s[..abs_byte].chars().count() as i64 + 1;
                Ok(Datum::Int(char_idx))
            } else {
                Ok(Datum::Int(0))
            }
        }

        "REGEXP_SUBSTR" => {
            if args.len() < 2 || args.len() > 5 {
                return Err(ExecutorError::InvalidOperation(
                    "REGEXP_SUBSTR requires 2 to 5 arguments".to_string(),
                ));
            }
            if args.iter().any(Datum::is_null) {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let pat = args[1].to_display_string();
            let pos = match args.get(2) {
                Some(d) => parse_regex_int_arg(d, "regexp_substr")?,
                None => 1,
            };
            let occ = match args.get(3) {
                Some(d) => parse_regex_int_arg(d, "regexp_substr")?,
                None => 1,
            };
            let match_type = args.get(4).map(Datum::to_display_string);
            if pos < 1 || occ < 1 {
                return Err(ExecutorError::mysql(
                    1210,
                    "HY000",
                    "Incorrect arguments to regexp_substr",
                ));
            }
            let default_ci = collation != crate::collation::CollationId::Binary
                && !collation.sql_name().ends_with("_bin")
                && !collation.sql_name().ends_with("_cs");
            let re = build_mysql_regex(&pat, match_type.as_deref(), default_ci, "regexp_substr")?;
            let start_byte = char_pos_to_byte_index_checked(&s, pos)?;
            let target_idx = (occ - 1) as usize;
            let found =
                regex_find_nth_at(&re, &s, start_byte, target_idx).map(|m| m.as_str().to_string());
            match found {
                Some(matched) => Ok(Datum::String(matched)),
                None => Ok(Datum::Null),
            }
        }

        "REGEXP_REPLACE" => {
            if args.len() < 3 || args.len() > 6 {
                return Err(ExecutorError::InvalidOperation(
                    "REGEXP_REPLACE requires 3 to 6 arguments".to_string(),
                ));
            }
            if args.iter().any(Datum::is_null) {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let pat = args[1].to_display_string();
            let repl_raw = args[2].to_display_string();
            let pos = match args.get(3) {
                Some(d) => parse_regex_int_arg(d, "regexp_replace")?,
                None => 1,
            };
            let occ = match args.get(4) {
                Some(d) => parse_regex_int_arg(d, "regexp_replace")?,
                None => 0,
            };
            let match_type = args.get(5).map(Datum::to_display_string);
            if pos < 1 || occ < 0 {
                return Err(ExecutorError::mysql(
                    1210,
                    "HY000",
                    "Incorrect arguments to regexp_replace",
                ));
            }
            let default_ci = collation != crate::collation::CollationId::Binary
                && !collation.sql_name().ends_with("_bin")
                && !collation.sql_name().ends_with("_cs");
            let re = build_mysql_regex(&pat, match_type.as_deref(), default_ci, "regexp_replace")?;
            let start_byte = char_pos_to_byte_index_checked(&s, pos)?;
            let repl = translate_mysql_regex_replacement(&repl_raw);
            let mut out = String::with_capacity(s.len().min(MAX_STRING_ALLOC_BYTES));
            out.push_str(&s[..start_byte]);
            let mut cursor = start_byte;
            let mut copy_from = start_byte;
            let mut match_idx = 0usize;
            let target_idx = if occ > 0 {
                Some((occ - 1) as usize)
            } else {
                None
            };
            let mut expanded = String::new();
            while cursor <= s.len() {
                let Some(caps) = re.captures_at(&s, cursor) else {
                    break;
                };
                let m = caps.get(0).unwrap();
                let should_replace = target_idx.is_none_or(|t| t == match_idx);
                if should_replace {
                    let gap = &s[copy_from..m.start()];
                    expanded.clear();
                    caps.expand(&repl, &mut expanded);
                    if out
                        .len()
                        .saturating_add(gap.len())
                        .saturating_add(expanded.len())
                        > MAX_STRING_ALLOC_BYTES
                    {
                        return Ok(Datum::Null);
                    }
                    out.push_str(gap);
                    out.push_str(&expanded);
                    copy_from = m.end();
                    if target_idx.is_some() {
                        break;
                    }
                }
                match_idx += 1;
                if m.end() > cursor {
                    cursor = m.end();
                } else if cursor < s.len() {
                    let ch_len = s[cursor..].chars().next().map_or(1, char::len_utf8);
                    cursor += ch_len;
                } else {
                    break;
                }
            }
            let tail = &s[copy_from..];
            if out.len().saturating_add(tail.len()) > MAX_STRING_ALLOC_BYTES {
                return Ok(Datum::Null);
            }
            out.push_str(tail);
            Ok(Datum::String(out))
        }

        "BIT_COUNT" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "BIT_COUNT requires 1 argument".to_string(),
                ));
            }
            match to_bitwise_int(&args[0]) {
                Some(v) => Ok(Datum::Int((v as u64).count_ones() as i64)),
                None => Ok(Datum::Null),
            }
        }

        "CRC32" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "CRC32 requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            // Simple CRC32 implementation
            let s = args[0].to_display_string();
            let crc = crc32_compute(s.as_bytes());
            Ok(Datum::Int(crc as i64))
        }

        // ============ Geometry/Spatial Functions ============
        "ST_GEOMFROMTEXT" | "ST_GEOMETRYFROMTEXT" => {
            if args.is_empty() {
                return Err(ExecutorError::InvalidOperation(
                    "ST_GeomFromText requires at least 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let wkt = args[0].to_display_string();
            match crate::executor::geometry::wkt_to_wkb(&wkt) {
                Ok(wkb) => Ok(Datum::Geometry(wkb)),
                Err(e) => Err(ExecutorError::InvalidOperation(format!(
                    "Invalid WKT: {}",
                    e
                ))),
            }
        }

        // WKB (Well-Known Binary) constructors — accept binary input, return Geometry
        "ST_GEOMFROMWKB"
        | "ST_GEOMETRYFROMWKB"
        | "ST_LINESTRINGFROMWKB"
        | "ST_POINTFROMWKB"
        | "ST_POLYFROMWKB"
        | "ST_POLYGONFROMWKB" => {
            if args.is_empty() {
                return Err(ExecutorError::InvalidOperation(format!(
                    "{} requires at least 1 argument",
                    name_upper
                )));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            match &args[0] {
                Datum::Bytes(b) | Datum::Geometry(b) => Ok(Datum::Geometry(b.clone())),
                // MySQL accepts non-binary args and returns a geometry (which then
                // fails in arithmetic operators like DIV)
                _ => {
                    let bytes = args[0].to_display_string().into_bytes();
                    Ok(Datum::Geometry(bytes))
                }
            }
        }

        "ST_X" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ST_X requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let wkb = match &args[0] {
                Datum::Geometry(b) | Datum::Bytes(b) => b,
                _ => {
                    return Err(ExecutorError::InvalidOperation(
                        "ST_X requires a geometry argument".to_string(),
                    ))
                }
            };
            match crate::executor::geometry::st_x(wkb) {
                Ok(x) => Ok(Datum::Float(x)),
                Err(e) => Err(ExecutorError::InvalidOperation(e)),
            }
        }

        "ST_Y" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ST_Y requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let wkb = match &args[0] {
                Datum::Geometry(b) | Datum::Bytes(b) => b,
                _ => {
                    return Err(ExecutorError::InvalidOperation(
                        "ST_Y requires a geometry argument".to_string(),
                    ))
                }
            };
            match crate::executor::geometry::st_y(wkb) {
                Ok(y) => Ok(Datum::Float(y)),
                Err(e) => Err(ExecutorError::InvalidOperation(e)),
            }
        }

        "ST_NUMPOINTS" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ST_NumPoints requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let wkb = match &args[0] {
                Datum::Geometry(b) | Datum::Bytes(b) => b,
                _ => {
                    return Err(ExecutorError::InvalidOperation(
                        "ST_NumPoints requires a geometry argument".to_string(),
                    ))
                }
            };
            match crate::executor::geometry::st_numpoints(wkb) {
                Ok(n) => Ok(Datum::Int(n)),
                Err(e) => Err(ExecutorError::InvalidOperation(e)),
            }
        }

        "ST_LENGTH" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ST_Length requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let wkb = match &args[0] {
                Datum::Geometry(b) | Datum::Bytes(b) => b,
                _ => {
                    return Err(ExecutorError::InvalidOperation(
                        "ST_Length requires a geometry argument".to_string(),
                    ))
                }
            };
            match crate::executor::geometry::st_length(wkb) {
                Ok(l) => Ok(Datum::Float(l)),
                Err(e) => Err(ExecutorError::InvalidOperation(e)),
            }
        }

        "ST_AREA" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "ST_Area requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let wkb = match &args[0] {
                Datum::Geometry(b) | Datum::Bytes(b) => b,
                _ => {
                    return Err(ExecutorError::InvalidOperation(
                        "ST_Area requires a geometry argument".to_string(),
                    ))
                }
            };
            match crate::executor::geometry::st_area(wkb) {
                Ok(a) => Ok(Datum::Float(a)),
                Err(e) => Err(ExecutorError::InvalidOperation(e)),
            }
        }

        // ── Hash functions ──
        "MD5" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "MD5 requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            use md5::Digest as _;
            let mut hasher = md5::Md5::new();
            hasher.update(args[0].to_display_string().as_bytes());
            Ok(Datum::String(format!("{:x}", hasher.finalize())))
        }

        "SHA" | "SHA1" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "SHA1 requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            use sha1::Digest as _;
            let mut hasher = sha1::Sha1::new();
            hasher.update(args[0].to_display_string().as_bytes());
            Ok(Datum::String(format!("{:x}", hasher.finalize())))
        }

        "SHA2" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "SHA2 requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let data = args[0].to_display_string();
            let hash_len = args[1].as_int().unwrap_or(-1);
            use sha2::Digest as _;
            match hash_len {
                0 | 256 => {
                    let mut h = sha2::Sha256::new();
                    h.update(data.as_bytes());
                    Ok(Datum::String(format!("{:x}", h.finalize())))
                }
                224 => {
                    let mut h = sha2::Sha224::new();
                    h.update(data.as_bytes());
                    Ok(Datum::String(format!("{:x}", h.finalize())))
                }
                384 => {
                    let mut h = sha2::Sha384::new();
                    h.update(data.as_bytes());
                    Ok(Datum::String(format!("{:x}", h.finalize())))
                }
                512 => {
                    let mut h = sha2::Sha512::new();
                    h.update(data.as_bytes());
                    Ok(Datum::String(format!("{:x}", h.finalize())))
                }
                _ => Ok(Datum::Null),
            }
        }

        // ── Encoding functions ──
        "TO_BASE64" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "TO_BASE64 requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            use base64::Engine as _;
            let s = args[0].to_display_string();
            Ok(Datum::String(
                base64::engine::general_purpose::STANDARD.encode(s.as_bytes()),
            ))
        }

        "FROM_BASE64" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "FROM_BASE64 requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            use base64::Engine as _;
            let s = args[0].to_display_string();
            match base64::engine::general_purpose::STANDARD.decode(s.as_bytes()) {
                Ok(bytes) => Ok(Datum::String(String::from_utf8_lossy(&bytes).into_owned())),
                Err(_) => Ok(Datum::Null),
            }
        }

        "POINT" => {
            if args.len() != 2 {
                return Err(ExecutorError::mysql(
                    1582,
                    "42000",
                    "Incorrect parameter count in the call to native function 'point'",
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let x = args[0].as_float().unwrap_or(0.0);
            let y = args[1].as_float().unwrap_or(0.0);
            Ok(Datum::Geometry(crate::executor::geometry::encode_point(
                x, y,
            )))
        }

        // ── Crypto functions ──
        "RANDOM_BYTES" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "RANDOM_BYTES requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let len = args[0].as_int().unwrap_or(0);
            if !(1..=1024).contains(&len) {
                return Err(ExecutorError::mysql(
                    1690,
                    "22003",
                    "length value is out of range in 'random_bytes'",
                ));
            }
            let mut buf = vec![0u8; len as usize];
            rand::fill(&mut buf[..]);
            Ok(Datum::Bytes(buf))
        }

        "AES_ENCRYPT" => {
            // AES_ENCRYPT(str, key) — AES-128-ECB (MySQL default)
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "AES_ENCRYPT requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let plaintext = args[0].to_display_string();
            let key_str = args[1].to_display_string();
            Ok(Datum::Bytes(aes_ecb_encrypt(
                plaintext.as_bytes(),
                key_str.as_bytes(),
            )))
        }

        "AES_DECRYPT" => {
            // AES_DECRYPT(crypt, key) — AES-128-ECB (MySQL default)
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "AES_DECRYPT requires 2 arguments".to_string(),
                ));
            }
            if args[0].is_null() || args[1].is_null() {
                return Ok(Datum::Null);
            }
            let ciphertext = match &args[0] {
                Datum::Bytes(b) => b.clone(),
                other => other.to_display_string().into_bytes(),
            };
            let key_str = args[1].to_display_string();
            match aes_ecb_decrypt(&ciphertext, key_str.as_bytes()) {
                Some(plain) => Ok(Datum::String(String::from_utf8_lossy(&plain).into_owned())),
                None => Ok(Datum::Null),
            }
        }

        // ── Compression functions ──
        "COMPRESS" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "COMPRESS requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            if s.is_empty() {
                return Ok(Datum::Bytes(Vec::new()));
            }
            let uncompressed_len = s.len() as u32;
            let mut output = Vec::new();
            output.extend_from_slice(&uncompressed_len.to_le_bytes());
            {
                use flate2::write::ZlibEncoder;
                use std::io::Write;
                let mut encoder = ZlibEncoder::new(&mut output, flate2::Compression::default());
                let _ = encoder.write_all(s.as_bytes());
                let _ = encoder.finish();
            }
            Ok(Datum::Bytes(output))
        }

        "UNCOMPRESS" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "UNCOMPRESS requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let data = match &args[0] {
                Datum::Bytes(b) => b.clone(),
                other => other.to_display_string().into_bytes(),
            };
            if data.len() < 4 {
                return Ok(Datum::Null);
            }
            let compressed = &data[4..];
            use flate2::read::ZlibDecoder;
            use std::io::Read;
            let mut decoder = ZlibDecoder::new(compressed);
            let mut result = String::new();
            match decoder.read_to_string(&mut result) {
                Ok(_) => Ok(Datum::String(result)),
                Err(_) => Ok(Datum::Null),
            }
        }

        "UNCOMPRESSED_LENGTH" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "UNCOMPRESSED_LENGTH requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let data = match &args[0] {
                Datum::Bytes(b) => b.clone(),
                other => other.to_display_string().into_bytes(),
            };
            if data.len() < 4 {
                return Ok(Datum::Int(0));
            }
            let len = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
            Ok(Datum::Int(len as i64))
        }

        // ── String functions (QUOTE, EXPORT_SET) ──
        "QUOTE" => {
            // QUOTE(NULL) returns the string 'NULL', not Datum::Null
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "QUOTE requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::String("NULL".to_string()));
            }
            let s = args[0].to_display_string();
            let mut out = String::with_capacity(s.len() + 10);
            out.push('\'');
            for ch in s.chars() {
                match ch {
                    '\\' => out.push_str("\\\\"),
                    '\'' => out.push_str("\\'"),
                    '\0' => out.push_str("\\0"),
                    '\x1a' => out.push_str("\\Z"),
                    _ => out.push(ch),
                }
            }
            out.push('\'');
            Ok(Datum::String(out))
        }

        "EXPORT_SET" => {
            // EXPORT_SET(bits, on, off [, separator [, number_of_bits]])
            if args.len() < 3 || args.len() > 5 {
                return Err(ExecutorError::InvalidOperation(
                    "EXPORT_SET requires 3-5 arguments".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let bits = args[0].as_int().unwrap_or(0) as u64;
            let on_str = args[1].to_display_string();
            let off_str = args[2].to_display_string();
            let sep = if args.len() >= 4 {
                args[3].to_display_string()
            } else {
                ",".to_string()
            };
            let nbits = if args.len() >= 5 {
                args[4].as_int().unwrap_or(64).clamp(0, 64) as u32
            } else {
                64
            };
            let mut parts = Vec::with_capacity(nbits as usize);
            for i in 0..nbits {
                if bits & (1u64 << i) != 0 {
                    parts.push(on_str.as_str());
                } else {
                    parts.push(off_str.as_str());
                }
            }
            Ok(Datum::String(parts.join(&sep)))
        }

        // ── Network functions ──
        "IS_IPV4" => {
            // IS_IPV4(NULL) returns 0, not NULL
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "IS_IPV4 requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Int(0));
            }
            let s = args[0].to_display_string();
            let valid = s.trim().parse::<std::net::Ipv4Addr>().is_ok();
            Ok(Datum::Int(if valid { 1 } else { 0 }))
        }

        "IS_IPV6" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "IS_IPV6 requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Int(0));
            }
            let s = args[0].to_display_string();
            let valid = s.trim().parse::<std::net::Ipv6Addr>().is_ok();
            Ok(Datum::Int(if valid { 1 } else { 0 }))
        }

        // ── Utility functions ──
        "UUID" => {
            // UUID v4: 16 random bytes with version/variant bits set
            let mut bytes = [0u8; 16];
            rand::fill(&mut bytes);
            bytes[6] = (bytes[6] & 0x0F) | 0x40; // version 4
            bytes[8] = (bytes[8] & 0x3F) | 0x80; // variant 1
            Ok(Datum::String(format!(
                "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                bytes[0], bytes[1], bytes[2], bytes[3],
                bytes[4], bytes[5],
                bytes[6], bytes[7],
                bytes[8], bytes[9],
                bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]
            )))
        }

        "UUID_SHORT" => {
            let val = rand::random::<u64>();
            Ok(Datum::UnsignedInt(val))
        }

        "BENCHMARK" => {
            // BENCHMARK(count, expr) — MySQL perf-testing function.
            // Args are eagerly evaluated before reaching here, so we cannot
            // re-execute expr N times. Return 0 per MySQL semantics.
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "BENCHMARK requires 2 arguments".to_string(),
                ));
            }
            Ok(Datum::Int(0))
        }

        // ── JSON functions ──
        "JSON_ARRAY" => {
            let elements: Vec<serde_json::Value> = args
                .iter()
                .map(crate::executor::json::datum_to_json)
                .collect();
            Ok(Datum::Json(serde_json::Value::Array(elements)))
        }

        "JSON_OBJECT" => {
            if !args.len().is_multiple_of(2) {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_OBJECT requires an even number of arguments".to_string(),
                ));
            }
            let mut map = serde_json::Map::new();
            for pair in args.chunks(2) {
                let key = pair[0].to_display_string();
                let val = crate::executor::json::datum_to_json(&pair[1]);
                map.insert(key, val);
            }
            Ok(Datum::Json(serde_json::Value::Object(map)))
        }

        "JSON_QUOTE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_QUOTE requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            Ok(Datum::String(
                serde_json::to_string(&s).unwrap_or_else(|_| format!("\"{}\"", s)),
            ))
        }

        "JSON_UNQUOTE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_UNQUOTE requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            // If it's a JSON string literal (starts with "), unquote it
            if s.starts_with('"') && s.ends_with('"') {
                let unquoted: Result<String, _> = serde_json::from_str(&s);
                match unquoted {
                    Ok(u) => Ok(Datum::String(u)),
                    Err(_) => Ok(Datum::String(s)),
                }
            } else {
                Ok(Datum::String(s))
            }
        }

        "JSON_EXTRACT" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_EXTRACT requires at least 2 arguments".to_string(),
                ));
            }
            let Some(doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_extract")?
            else {
                return Ok(Datum::Null);
            };
            // Multiple paths: return array if >1 path, single value if 1 path
            if args.len() == 2 {
                let Some(path) = crate::executor::json::parse_json_path_arg(&args[1])? else {
                    return Ok(Datum::Null);
                };
                let could_match_multiple = path.iter().any(|leg| {
                    matches!(
                        leg,
                        crate::executor::json::PathLeg::ObjectWildcard
                            | crate::executor::json::PathLeg::ArrayWildcard
                            | crate::executor::json::PathLeg::DoubleWildcard
                    )
                });
                let results = crate::executor::json::json_extract_all(&doc, &path);
                match results.len() {
                    0 => Ok(Datum::Null),
                    1 if !could_match_multiple => Ok(Datum::Json(results[0].clone())),
                    _ => Ok(Datum::Json(serde_json::Value::Array(
                        results.into_iter().cloned().collect(),
                    ))),
                }
            } else {
                // Multiple paths: return array of all results (NULL if any path is NULL)
                let mut all_results = Vec::new();
                for arg in &args[1..] {
                    let Some(path) = crate::executor::json::parse_json_path_arg(arg)? else {
                        return Ok(Datum::Null);
                    };
                    for v in crate::executor::json::json_extract_all(&doc, &path) {
                        all_results.push(v.clone());
                    }
                }
                if all_results.is_empty() {
                    Ok(Datum::Null)
                } else {
                    Ok(Datum::Json(serde_json::Value::Array(all_results)))
                }
            }
        }

        "JSON_VALUE" => {
            if args.len() < 2 || args.len() > 3 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_VALUE requires 2 arguments".to_string(),
                ));
            }
            crate::executor::json::eval_json_value(
                &args[0],
                &args[1],
                "",
                &crate::executor::json::JsonOnBehavior::Null,
                &crate::executor::json::JsonOnBehavior::Null,
                vars,
            )
        }

        "_ROODB_JSON_VALUE" => {
            if args.len() != 7 {
                return Err(ExecutorError::InvalidOperation(
                    "_ROODB_JSON_VALUE requires 7 arguments".to_string(),
                ));
            }
            let type_spec = args[2].to_display_string();
            let parse_behavior = |mode_datum: &Datum, def_datum: &Datum| match mode_datum
                .to_display_string()
                .as_str()
            {
                "ERROR" => crate::executor::json::JsonOnBehavior::Error,
                "DEFAULT" => crate::executor::json::JsonOnBehavior::Default(def_datum.clone()),
                _ => crate::executor::json::JsonOnBehavior::Null,
            };
            let on_empty = parse_behavior(&args[3], &args[4]);
            let on_error = parse_behavior(&args[5], &args[6]);
            crate::executor::json::eval_json_value(
                &args[0], &args[1], &type_spec, &on_empty, &on_error, vars,
            )
        }

        "JSON_KEYS" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_KEYS requires 1-2 arguments".to_string(),
                ));
            }
            let Some(doc) = crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_keys")?
            else {
                return Ok(Datum::Null);
            };
            let target = if args.len() == 2 {
                let Some(path) = crate::executor::json::parse_json_path_arg(&args[1])? else {
                    return Ok(Datum::Null);
                };
                match crate::executor::json::json_extract(&doc, &path) {
                    Some(v) => v.clone(),
                    None => return Ok(Datum::Null),
                }
            } else {
                doc
            };
            match target {
                serde_json::Value::Object(obj) => {
                    let mut raw_keys: Vec<&String> = obj.keys().collect();
                    raw_keys.sort_by(|a, b| {
                        a.len()
                            .cmp(&b.len())
                            .then_with(|| a.as_bytes().cmp(b.as_bytes()))
                    });
                    let keys: Vec<serde_json::Value> = raw_keys
                        .into_iter()
                        .map(|k| serde_json::Value::String(k.clone()))
                        .collect();
                    Ok(Datum::Json(serde_json::Value::Array(keys)))
                }
                _ => Ok(Datum::Null),
            }
        }

        "JSON_TYPE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_TYPE requires 1 argument".to_string(),
                ));
            }
            let Some(doc) = crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_type")?
            else {
                return Ok(Datum::Null);
            };
            Ok(Datum::String(
                crate::executor::json::json_type(&doc).to_string(),
            ))
        }

        "JSON_VALID" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_VALID requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            let valid = serde_json::from_str::<serde_json::Value>(&s).is_ok()
                || matches!(&args[0], Datum::Json(_));
            Ok(Datum::Int(if valid { 1 } else { 0 }))
        }

        "JSON_LENGTH" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_LENGTH requires 1-2 arguments".to_string(),
                ));
            }
            let Some(doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_length")?
            else {
                return Ok(Datum::Null);
            };
            let target = if args.len() == 2 {
                let Some(path) = crate::executor::json::parse_json_path_arg(&args[1])? else {
                    return Ok(Datum::Null);
                };
                match crate::executor::json::json_extract(&doc, &path) {
                    Some(v) => v.clone(),
                    None => return Ok(Datum::Null),
                }
            } else {
                doc
            };
            let len = match &target {
                serde_json::Value::Object(obj) => obj.len(),
                serde_json::Value::Array(arr) => arr.len(),
                _ => 1, // scalars have length 1
            };
            Ok(Datum::Int(len as i64))
        }

        "JSON_DEPTH" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_DEPTH requires 1 argument".to_string(),
                ));
            }
            let Some(doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_depth")?
            else {
                return Ok(Datum::Null);
            };
            Ok(Datum::Int(crate::executor::json::json_depth(&doc) as i64))
        }

        "JSON_PRETTY" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_PRETTY requires 1 argument".to_string(),
                ));
            }
            let Some(doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_pretty")?
            else {
                return Ok(Datum::Null);
            };
            Ok(Datum::Json(doc))
        }

        "JSON_STORAGE_SIZE" => {
            if args.len() != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_STORAGE_SIZE requires 1 argument".to_string(),
                ));
            }
            if args[0].is_null() {
                return Ok(Datum::Null);
            }
            let s = args[0].to_display_string();
            Ok(Datum::Int(s.len() as i64))
        }

        "JSON_STORAGE_FREE" => {
            // MySQL-specific: returns 0 for non-partially-updated documents
            Ok(Datum::Int(0))
        }

        // ── JSON modification functions ──
        "JSON_SET" | "JSON_INSERT" | "JSON_REPLACE" => {
            if args.len() < 3 || args.len() % 2 != 1 {
                return Err(ExecutorError::InvalidOperation(format!(
                    "{} requires odd number of arguments >= 3",
                    name_upper
                )));
            }
            let fn_lower = name_upper.to_ascii_lowercase();
            let Some(mut doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, &fn_lower)?
            else {
                return Ok(Datum::Null);
            };
            for pair in args[1..].chunks(2) {
                let Some(path) = crate::executor::json::parse_json_path_arg(&pair[0])? else {
                    return Ok(Datum::Null);
                };
                if crate::executor::json::path_has_wildcard(&path) {
                    return Err(ExecutorError::mysql(
                        3149,
                        "42000",
                        "In this situation, path expressions may not contain the * and ** tokens or an array range.",
                    ));
                }
                let value = crate::executor::json::datum_to_json(&pair[1]);
                match name_upper {
                    "JSON_SET" => crate::executor::json::json_set(&mut doc, &path, value),
                    "JSON_INSERT" => crate::executor::json::json_insert(&mut doc, &path, value),
                    "JSON_REPLACE" => crate::executor::json::json_replace(&mut doc, &path, value),
                    _ => unreachable!(),
                }
            }
            Ok(Datum::Json(doc))
        }

        "JSON_REMOVE" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_REMOVE requires at least 2 arguments".to_string(),
                ));
            }
            let Some(mut doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_remove")?
            else {
                return Ok(Datum::Null);
            };
            for arg in &args[1..] {
                let Some(path) = crate::executor::json::parse_json_path_arg(arg)? else {
                    return Ok(Datum::Null);
                };
                if path.is_empty() {
                    return Err(ExecutorError::mysql(
                        3153,
                        "42000",
                        "The path expression '$' is not allowed in this context.",
                    ));
                }
                if crate::executor::json::path_has_wildcard(&path) {
                    return Err(ExecutorError::mysql(
                        3149,
                        "42000",
                        "In this situation, path expressions may not contain the * and ** tokens or an array range.",
                    ));
                }
                crate::executor::json::json_remove(&mut doc, &path);
            }
            Ok(Datum::Json(doc))
        }

        "JSON_ARRAY_APPEND" => {
            if args.len() < 3 || args.len() % 2 != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_ARRAY_APPEND requires odd number of arguments >= 3".to_string(),
                ));
            }
            let Some(mut doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_array_append")?
            else {
                return Ok(Datum::Null);
            };
            for pair in args[1..].chunks(2) {
                let Some(path) = crate::executor::json::parse_json_path_arg(&pair[0])? else {
                    return Ok(Datum::Null);
                };
                if crate::executor::json::path_has_wildcard(&path) {
                    return Err(ExecutorError::mysql(
                        3149,
                        "42000",
                        "In this situation, path expressions may not contain the * and ** tokens or an array range.",
                    ));
                }
                let value = crate::executor::json::datum_to_json(&pair[1]);
                crate::executor::json::json_array_append(&mut doc, &path, value);
            }
            Ok(Datum::Json(doc))
        }

        "JSON_ARRAY_INSERT" => {
            if args.len() < 3 || args.len() % 2 != 1 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_ARRAY_INSERT requires odd number of arguments >= 3".to_string(),
                ));
            }
            let Some(mut doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_array_insert")?
            else {
                return Ok(Datum::Null);
            };
            for pair in args[1..].chunks(2) {
                let Some(path) = crate::executor::json::parse_json_path_arg(&pair[0])? else {
                    return Ok(Datum::Null);
                };
                if crate::executor::json::path_has_wildcard(&path) {
                    return Err(ExecutorError::mysql(
                        3149,
                        "42000",
                        "In this situation, path expressions may not contain the * and ** tokens or an array range.",
                    ));
                }
                let value = crate::executor::json::datum_to_json(&pair[1]);
                // The last leg must be an array index
                if path.is_empty() {
                    continue;
                }
                let parent_path = &path[..path.len() - 1];
                if let Some(crate::executor::json::PathLeg::Index(idx)) = path.last() {
                    if let Some(parent) =
                        crate::executor::json::json_extract_mut(&mut doc, parent_path)
                    {
                        if let Some(arr) = parent.as_array_mut() {
                            let pos = (*idx).min(arr.len());
                            arr.insert(pos, value);
                        }
                    }
                }
            }
            Ok(Datum::Json(doc))
        }

        "JSON_MERGE_PRESERVE" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_MERGE_PRESERVE requires at least 2 arguments".to_string(),
                ));
            }
            let Some(mut result) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_merge_preserve")?
            else {
                return Ok(Datum::Null);
            };
            for (i, arg) in args[1..].iter().enumerate() {
                let Some(other) = crate::executor::json::parse_json_arg_strict(
                    arg,
                    i + 2,
                    "json_merge_preserve",
                )?
                else {
                    return Ok(Datum::Null);
                };
                result = crate::executor::json::json_merge_preserve(&result, &other);
            }
            Ok(Datum::Json(result))
        }

        "JSON_MERGE_PATCH" => {
            if args.len() < 2 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_MERGE_PATCH requires at least 2 arguments".to_string(),
                ));
            }
            let Some(mut result) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_merge_patch")?
            else {
                return Ok(Datum::Null);
            };
            for (i, arg) in args[1..].iter().enumerate() {
                let Some(other) =
                    crate::executor::json::parse_json_arg_strict(arg, i + 2, "json_merge_patch")?
                else {
                    return Ok(Datum::Null);
                };
                result = crate::executor::json::json_merge_patch(&result, &other);
            }
            Ok(Datum::Json(result))
        }

        // ── JSON search functions ──
        "JSON_CONTAINS" => {
            if args.len() < 2 || args.len() > 3 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_CONTAINS requires 2-3 arguments".to_string(),
                ));
            }
            let Some(target) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_contains")?
            else {
                return Ok(Datum::Null);
            };
            let Some(candidate) =
                crate::executor::json::parse_json_arg_strict(&args[1], 2, "json_contains")?
            else {
                return Ok(Datum::Null);
            };
            let search_target = if args.len() == 3 {
                let Some(path) = crate::executor::json::parse_json_path_arg(&args[2])? else {
                    return Ok(Datum::Null);
                };
                match crate::executor::json::json_extract(&target, &path) {
                    Some(v) => v.clone(),
                    None => return Ok(Datum::Null),
                }
            } else {
                target
            };
            Ok(Datum::Int(
                if crate::executor::json::json_contains(&search_target, &candidate) {
                    1
                } else {
                    0
                },
            ))
        }

        "JSON_CONTAINS_PATH" => {
            if args.len() < 3 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_CONTAINS_PATH requires at least 3 arguments".to_string(),
                ));
            }
            let Some(doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_contains_path")?
            else {
                return Ok(Datum::Null);
            };
            if args[1].is_null() {
                return Ok(Datum::Null);
            }
            let mode = args[1].to_display_string().to_lowercase();
            let is_one = match mode.as_str() {
                "one" => true,
                "all" => false,
                _ => {
                    return Err(ExecutorError::mysql(
                        3154,
                        "42000",
                        "The oneOrAll argument to json_contains_path may take these values only: 'one' or 'all'.",
                    ));
                }
            };
            let mut found_count = 0;
            let total = args.len() - 2;
            for arg in &args[2..] {
                let Some(path) = crate::executor::json::parse_json_path_arg(arg)? else {
                    return Ok(Datum::Null);
                };
                if !crate::executor::json::json_extract_all(&doc, &path).is_empty() {
                    found_count += 1;
                    if is_one {
                        return Ok(Datum::Int(1));
                    }
                }
            }
            Ok(Datum::Int(if is_one {
                0
            } else if found_count == total {
                1
            } else {
                0
            }))
        }

        "JSON_SEARCH" => {
            if args.len() < 3 || args.len() > 4 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_SEARCH requires 3-4 arguments".to_string(),
                ));
            }
            let Some(doc) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_search")?
            else {
                return Ok(Datum::Null);
            };
            if args[1].is_null() || args[2].is_null() {
                return Ok(Datum::Null);
            }
            let mode = args[1].to_display_string();
            let pattern = args[2].to_display_string();
            let results = crate::executor::json::json_search(&doc, &mode, &pattern);
            if results.is_empty() {
                Ok(Datum::Null)
            } else if mode.eq_ignore_ascii_case("one") {
                Ok(Datum::String(results[0].clone()))
            } else {
                let arr: Vec<serde_json::Value> =
                    results.into_iter().map(serde_json::Value::String).collect();
                Ok(Datum::Json(serde_json::Value::Array(arr)))
            }
        }

        "JSON_OVERLAPS" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "JSON_OVERLAPS requires 2 arguments".to_string(),
                ));
            }
            let Some(a) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, "json_overlaps")?
            else {
                return Ok(Datum::Null);
            };
            let Some(b) =
                crate::executor::json::parse_json_arg_strict(&args[1], 2, "json_overlaps")?
            else {
                return Ok(Datum::Null);
            };
            // Two arrays overlap if they share at least one element
            // Two objects overlap if they share at least one key-value pair
            let overlaps = match (&a, &b) {
                (serde_json::Value::Array(a1), serde_json::Value::Array(a2)) => {
                    a1.iter().any(|v| a2.contains(v))
                }
                (serde_json::Value::Object(o1), serde_json::Value::Object(o2)) => {
                    o1.iter().any(|(k, v)| o2.get(k) == Some(v))
                }
                _ => a == b,
            };
            Ok(Datum::Int(if overlaps { 1 } else { 0 }))
        }

        "_ROODB_CONVERT_USING" => {
            if args.len() != 2 {
                return Err(ExecutorError::InvalidOperation(
                    "_ROODB_CONVERT_USING requires 2 arguments".to_string(),
                ));
            }
            let target_cs = args[1].to_display_string();
            let cs = crate::collation::CharsetId::from_compat_name(&target_cs)
                .unwrap_or(crate::collation::CharsetId::Utf8mb4);
            match &args[0] {
                Datum::Null => Ok(Datum::Null),
                Datum::Bytes(b) => {
                    if cs == crate::collation::CharsetId::Binary {
                        return Ok(Datum::Bytes(b.clone()));
                    }
                    let decoded = match cs {
                        crate::collation::CharsetId::Ucs2 | crate::collation::CharsetId::Utf16 => {
                            encoding_rs::UTF_16BE
                                .decode_without_bom_handling(b)
                                .0
                                .into_owned()
                        }
                        crate::collation::CharsetId::Utf16le => encoding_rs::UTF_16LE
                            .decode_without_bom_handling(b)
                            .0
                            .into_owned(),
                        crate::collation::CharsetId::Utf32 => {
                            let (chunks, rem) = b.as_chunks::<4>();
                            let mut s = String::new();
                            for &chunk in chunks {
                                let cp = u32::from_be_bytes(chunk);
                                s.push(char::from_u32(cp).unwrap_or('\u{FFFD}'));
                            }
                            if !rem.is_empty() {
                                s.push('\u{FFFD}');
                            }
                            s
                        }
                        crate::collation::CharsetId::Cp932 => encoding_rs::SHIFT_JIS
                            .decode_without_bom_handling(b)
                            .0
                            .into_owned(),
                        crate::collation::CharsetId::Latin1 => encoding_rs::WINDOWS_1252
                            .decode_without_bom_handling(b)
                            .0
                            .into_owned(),
                        _ => String::from_utf8_lossy(b).into_owned(),
                    };
                    Ok(Datum::String(decoded))
                }
                Datum::String(s) => {
                    if cs == crate::collation::CharsetId::Binary {
                        Ok(Datum::Bytes(s.as_bytes().to_vec()))
                    } else {
                        Ok(Datum::String(s.clone()))
                    }
                }
                other => {
                    let s = other.to_display_string();
                    if cs == crate::collation::CharsetId::Binary {
                        Ok(Datum::Bytes(s.into_bytes()))
                    } else {
                        Ok(Datum::String(s))
                    }
                }
            }
        }

        "JSON_SCHEMA_VALID" | "JSON_SCHEMA_VALIDATION_REPORT" => {
            if args.len() != 2 {
                return Err(ExecutorError::mysql(
                    1582,
                    "42000",
                    format!(
                        "Incorrect parameter count in the call to native function '{name_upper}'"
                    ),
                ));
            }
            let fn_lower = name_upper.to_ascii_lowercase();
            if matches!(args[0], Datum::Geometry(_)) {
                return Err(ExecutorError::mysql(
                    3146,
                    "22032",
                    format!(
                        "Invalid data type for JSON data in argument 1 to function {fn_lower}; a JSON string or JSON type is required."
                    ),
                ));
            }
            if matches!(args[1], Datum::Geometry(_)) {
                return Err(ExecutorError::mysql(
                    3146,
                    "22032",
                    format!(
                        "Invalid data type for JSON data in argument 2 to function {fn_lower}; a JSON string or JSON type is required."
                    ),
                ));
            }
            if args[0].is_null() {
                // Still validate argument 2's type if non-null? MySQL returns NULL
                // immediately when either argument is NULL after resolve-time type checks.
                return Ok(Datum::Null);
            }
            let Some(schema) =
                crate::executor::json::parse_json_arg_strict(&args[0], 1, &fn_lower)?
            else {
                return Ok(Datum::Null);
            };
            if !schema.is_object() {
                return Err(ExecutorError::mysql(
                    3853,
                    "22032",
                    format!(
                        "Invalid JSON type in argument 1 to function {fn_lower}; an object is required."
                    ),
                ));
            }
            if args[1].is_null() {
                return Ok(Datum::Null);
            }
            let Some(doc) = crate::executor::json::parse_json_arg_strict(&args[1], 2, &fn_lower)?
            else {
                return Ok(Datum::Null);
            };
            if crate::executor::json::json_schema_contains_ref(&schema) {
                let msg = "This version of MySQL doesn't yet support 'references in JSON Schema'";
                if in_check_constraint && name_upper == "JSON_SCHEMA_VALID" {
                    push_eval_diagnostic(
                        vars,
                        crate::sql::DiagnosticLevel::Error,
                        1235,
                        "42000",
                        msg,
                    );
                    return Ok(Datum::Int(0));
                }
                return Err(ExecutorError::mysql(1235, "42000", msg));
            }
            let result = crate::executor::json::validate_json_schema_detailed(&schema, &doc);
            if name_upper == "JSON_SCHEMA_VALID" {
                match result {
                    Ok(()) => Ok(Datum::Int(1)),
                    Err(failure) => {
                        if in_check_constraint {
                            push_eval_diagnostic(
                                vars,
                                crate::sql::DiagnosticLevel::Error,
                                3934,
                                "HY000",
                                &format!("{}.", failure.reason()),
                            );
                        }
                        Ok(Datum::Int(0))
                    }
                }
            } else {
                let report = match result {
                    Ok(()) => serde_json::json!({"valid": true}),
                    Err(failure) => failure.to_report_json(),
                };
                Ok(Datum::Json(report))
            }
        }

        // Note: Aggregate functions (COUNT, SUM, AVG, MIN, MAX) are handled
        // by the Aggregate executor, not here; stored functions are bound to
        // `ExecExpr::StoredFunction` via `StoredFunctionHost`.
        _ => {
            let full_name = if name.contains('.') {
                name.to_string()
            } else {
                let db = vars
                    .and_then(|v| {
                        v.read()
                            .get("__sys_database")
                            .and_then(|d| d.as_str().map(str::to_string))
                    })
                    .unwrap_or_default();
                if db.is_empty() {
                    name.to_string()
                } else {
                    format!("{db}.{name}")
                }
            };
            Err(ExecutorError::mysql(
                1305,
                "42000",
                format!("FUNCTION {full_name} does not exist"),
            ))
        }
    }
}

/// Sorted list of all uppercase built-in SQL scalar and aggregate function
/// names. Used so unqualified stored functions never shadow native MySQL
/// built-ins (calling a shadowing stored function requires `db.func()`).
const BUILTIN_FUNCTIONS: &[&str] = &[
    "ABS",
    "ACOS",
    "ADDDATE",
    "ADDTIME",
    "AES_DECRYPT",
    "AES_ENCRYPT",
    "ANY_VALUE",
    "ASCII",
    "ASIN",
    "ATAN",
    "ATAN2",
    "AVG",
    "BENCHMARK",
    "BIN",
    "BIT_AND",
    "BIT_COUNT",
    "BIT_LENGTH",
    "BIT_OR",
    "BIT_XOR",
    "CEIL",
    "CEILING",
    "CHAR",
    "CHARACTER_LENGTH",
    "CHARSET",
    "CHAR_LENGTH",
    "COALESCE",
    "COERCIBILITY",
    "COLLATION",
    "COMPRESS",
    "CONCAT",
    "CONCAT_WS",
    "CONNECTION_ID",
    "CONV",
    "CONVERT_TZ",
    "COS",
    "COT",
    "COUNT",
    "CRC32",
    "CUME_DIST",
    "CURDATE",
    "CURRENT_DATE",
    "CURRENT_ROLE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "CURTIME",
    "DATABASE",
    "DATE",
    "DATEDIFF",
    "DATE_ADD",
    "DATE_FORMAT",
    "DATE_SUB",
    "DAY",
    "DAYNAME",
    "DAYOFMONTH",
    "DAYOFWEEK",
    "DAYOFYEAR",
    "DEFAULT",
    "DEGREES",
    "DENSE_RANK",
    "ELT",
    "EXP",
    "EXPORT_SET",
    "EXTRACTVALUE",
    "FIELD",
    "FIND_IN_SET",
    "FIRST_VALUE",
    "FLOOR",
    "FORMAT",
    "FOUND_ROWS",
    "FROM_BASE64",
    "FROM_DAYS",
    "FROM_UNIXTIME",
    "GET_FORMAT",
    "GET_LOCK",
    "GREATEST",
    "GROUPING",
    "GROUP_CONCAT",
    "HEX",
    "HOUR",
    "IF",
    "IFNULL",
    "INET6_ATON",
    "INET6_NTOA",
    "INET_ATON",
    "INET_NTOA",
    "INSERT",
    "INSTR",
    "ISNULL",
    "IS_FREE_LOCK",
    "IS_IPV4",
    "IS_IPV6",
    "IS_USED_LOCK",
    "JSON_ARRAY",
    "JSON_ARRAYAGG",
    "JSON_ARRAY_APPEND",
    "JSON_ARRAY_INSERT",
    "JSON_CONTAINS",
    "JSON_CONTAINS_PATH",
    "JSON_DEPTH",
    "JSON_EXTRACT",
    "JSON_INSERT",
    "JSON_KEYS",
    "JSON_LENGTH",
    "JSON_MERGE_PATCH",
    "JSON_MERGE_PRESERVE",
    "JSON_OBJECT",
    "JSON_OBJECTAGG",
    "JSON_OVERLAPS",
    "JSON_PRETTY",
    "JSON_QUOTE",
    "JSON_REMOVE",
    "JSON_REPLACE",
    "JSON_SCHEMA_VALID",
    "JSON_SCHEMA_VALIDATION_REPORT",
    "JSON_SEARCH",
    "JSON_SET",
    "JSON_STORAGE_FREE",
    "JSON_STORAGE_SIZE",
    "JSON_TYPE",
    "JSON_UNQUOTE",
    "JSON_VALID",
    "JSON_VALUE",
    "LAG",
    "LAST_DAY",
    "LAST_INSERT_ID",
    "LAST_VALUE",
    "LCASE",
    "LEAD",
    "LEAST",
    "LEFT",
    "LEN",
    "LENGTH",
    "LN",
    "LOAD_FILE",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "LOCATE",
    "LOG",
    "LOG10",
    "LOG2",
    "LOWER",
    "LPAD",
    "LTRIM",
    "MAKEDATE",
    "MAKETIME",
    "MAKE_SET",
    "MAX",
    "MD5",
    "MICROSECOND",
    "MID",
    "MIN",
    "MINUTE",
    "MOD",
    "MONTH",
    "MONTHNAME",
    "NOW",
    "NTH_VALUE",
    "NTILE",
    "NULLIF",
    "OCT",
    "OCTET_LENGTH",
    "ORD",
    "PERCENT_RANK",
    "PERIOD_ADD",
    "PERIOD_DIFF",
    "PI",
    "POINT",
    "POSITION",
    "POW",
    "POWER",
    "QUARTER",
    "QUOTE",
    "RADIANS",
    "RAND",
    "RANDOM_BYTES",
    "RANK",
    "REGEXP",
    "REGEXP_INSTR",
    "REGEXP_LIKE",
    "REGEXP_REPLACE",
    "REGEXP_SUBSTR",
    "RELEASE_ALL_LOCKS",
    "RELEASE_LOCK",
    "REPEAT",
    "REPLACE",
    "REVERSE",
    "RIGHT",
    "ROUND",
    "ROW_COUNT",
    "ROW_NUMBER",
    "RPAD",
    "RTRIM",
    "SCHEMA",
    "SECOND",
    "SEC_TO_TIME",
    "SESSION_USER",
    "SHA",
    "SHA1",
    "SHA2",
    "SIGN",
    "SIN",
    "SLEEP",
    "SOUNDEX",
    "SPACE",
    "SQRT",
    "STD",
    "STDDEV",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "STRCMP",
    "STR_TO_DATE",
    "ST_AREA",
    "ST_GEOMETRYFROMTEXT",
    "ST_GEOMETRYFROMWKB",
    "ST_GEOMFROMTEXT",
    "ST_GEOMFROMWKB",
    "ST_LENGTH",
    "ST_LINESTRINGFROMWKB",
    "ST_NUMPOINTS",
    "ST_POINTFROMWKB",
    "ST_POLYFROMWKB",
    "ST_POLYGONFROMWKB",
    "ST_X",
    "ST_Y",
    "SUBDATE",
    "SUBSTR",
    "SUBSTRING",
    "SUBSTRING_INDEX",
    "SUBTIME",
    "SUM",
    "SYSDATE",
    "SYSTEM_USER",
    "TAN",
    "TIME",
    "TIMEDIFF",
    "TIMESTAMP",
    "TIMESTAMPADD",
    "TIMESTAMPDIFF",
    "TIME_FORMAT",
    "TIME_TO_SEC",
    "TO_BASE64",
    "TO_DAYS",
    "TO_SECONDS",
    "TRIM",
    "TRUNCATE",
    "UCASE",
    "UNCOMPRESS",
    "UNCOMPRESSED_LENGTH",
    "UNHEX",
    "UNIX_TIMESTAMP",
    "UPPER",
    "USER",
    "UTC_DATE",
    "UTC_TIME",
    "UTC_TIMESTAMP",
    "UUID",
    "UUID_SHORT",
    "VARIANCE",
    "VAR_POP",
    "VAR_SAMP",
    "VERSION",
    "WEEK",
    "WEEKDAY",
    "WEEKOFYEAR",
    "WEIGHT_STRING",
    "YEAR",
    "YEARWEEK",
    "_ROODB_CONVERT_USING",
    "_ROODB_INSERT",
    "_ROODB_JSON_VALUE",
    "_ROODB_MOD",
    "__BINARY_EXPR",
    "__EXTRACT",
    "__HEX_SINGLE_BYTE",
    "__INTERVAL",
    "__ROUND_VARSCALE",
    "__TRUNCATE_VARSCALE",
];

/// Return `true` if `name_upper` (an uppercase unqualified function name) is a
/// native SQL built-in scalar, aggregate, or window function.
pub fn is_builtin_function(name_upper: &str) -> bool {
    BUILTIN_FUNCTIONS.binary_search(&name_upper).is_ok()
}

// ── Date/Time infrastructure ──────────────────────────────────────────

const MONTH_NAMES: [&str; 13] = [
    "",
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const MONTH_ABBREVS: [&str; 13] = [
    "", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const WEEKDAY_NAMES: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
const WEEKDAY_ABBREVS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

/// Hinnant civil_from_days: convert days since Unix epoch to (year, month, day)
fn days_from_epoch_to_ymd(days: i64) -> (i64, u32, u32) {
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

/// Inverse Hinnant: (year, month, day) to days since Unix epoch
fn ymd_to_days_from_epoch(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u32;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe as i64 - 719468
}

fn is_leap_year(y: i64) -> bool {
    y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(y) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

#[derive(Default)]
struct DateTimeParts {
    year: i64,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    microsecond: u32,
    negative: bool,
}

impl DateTimeParts {
    fn day_of_year(&self) -> u32 {
        let mut doy = self.day;
        for m in 1..self.month {
            doy += days_in_month(self.year, m);
        }
        doy
    }

    /// 0=Sunday..6=Saturday (internal), MySQL DAYOFWEEK = 1=Sun..7=Sat
    fn day_of_week_zero(&self) -> u32 {
        let d = ymd_to_days_from_epoch(self.year, self.month, self.day);
        // Unix epoch (1970-01-01) was Thursday (4)
        ((d % 7 + 4 + 7) % 7) as u32
    }

    /// MySQL DAYOFWEEK: 1=Sunday..7=Saturday
    fn day_of_week(&self) -> u32 {
        self.day_of_week_zero() + 1
    }

    /// MySQL WEEKDAY: 0=Monday..6=Sunday
    fn weekday(&self) -> u32 {
        let dow0 = self.day_of_week_zero(); // 0=Sun
        if dow0 == 0 {
            6
        } else {
            dow0 - 1
        }
    }

    fn quarter(&self) -> u32 {
        if self.month == 0 {
            return 0;
        }
        (self.month - 1) / 3 + 1
    }

    /// MySQL WEEK function with 8 modes (0-7)
    ///
    /// | Mode | 1st day | Range | Week 1 is the first week...      |
    /// |------|---------|-------|----------------------------------|
    /// |  0   | Sunday  | 0-53  | with a Sunday in this year       |
    /// |  1   | Monday  | 0-53  | with 4 or more days this year    |
    /// |  2   | Sunday  | 1-53  | with a Sunday in this year       |
    /// |  3   | Monday  | 1-53  | with 4 or more days this year    |
    /// |  4   | Sunday  | 0-53  | with 4 or more days this year    |
    /// |  5   | Monday  | 0-53  | with a Monday in this year       |
    /// |  6   | Sunday  | 1-53  | with 4 or more days this year    |
    /// |  7   | Monday  | 1-53  | with a Monday in this year       |
    fn week_number(&self, mode: u32) -> u32 {
        let mode = mode % 8;
        let first_day: u32 = match mode {
            0 | 2 | 4 | 6 => 0, // Sunday
            _ => 1,             // Monday
        };
        let range_1_53 = matches!(mode, 2 | 3 | 6 | 7);
        // "4+ days" rule: week 1 needs >=4 days in this year (threshold=3)
        // "first [day]" rule: week 1 starts on first occurrence of first_day (threshold=0)
        let four_day_rule = matches!(mode, 1 | 3 | 4 | 6);
        let threshold: i32 = if four_day_rule { 3 } else { 0 };

        let jan1_dow = {
            let d = ymd_to_days_from_epoch(self.year, 1, 1);
            ((d % 7 + 4 + 7) % 7) as u32 // 0=Sun
        };
        let doy = self.day_of_year() as i32;

        // days_offset: how many days Jan 1 is past the "first day of week"
        let days_offset = if jan1_dow >= first_day {
            (jan1_dow - first_day) as i32
        } else {
            (7 - (first_day - jan1_dow)) as i32
        };

        if days_offset <= threshold {
            // Jan 1 is in week 1 of this year
            let week = (doy + days_offset - 1) / 7 + 1;
            if !range_1_53 {
                return week as u32;
            }
            week as u32
        } else {
            // Jan 1 is in the last week of the previous year (or week 0)
            let adjusted = doy - (7 - days_offset);
            if adjusted <= 0 {
                if !range_1_53 {
                    return 0;
                }
                // Belongs to last year's last week — compute recursively
                let prev = DateTimeParts {
                    year: self.year - 1,
                    month: 12,
                    day: 31,
                    ..Default::default()
                };
                return prev.week_number(mode);
            }
            let week = (adjusted - 1) / 7 + 1;
            if !range_1_53 {
                return week as u32;
            }
            week as u32
        }
    }

    fn to_unix_seconds(&self) -> i64 {
        let days = ymd_to_days_from_epoch(self.year, self.month, self.day);
        days * 86400 + self.hour as i64 * 3600 + self.minute as i64 * 60 + self.second as i64
    }

    fn from_unix_seconds(secs: i64) -> Self {
        let neg = secs < 0;
        let abs = secs.unsigned_abs();
        let day_secs = if neg {
            let rem = abs % 86400;
            if rem == 0 {
                0
            } else {
                86400 - rem
            }
        } else {
            abs % 86400
        };
        let days = if neg {
            -(abs as i64 + 86399) / 86400
        } else {
            secs / 86400
        };
        let (y, m, d) = days_from_epoch_to_ymd(days);
        DateTimeParts {
            year: y,
            month: m,
            day: d,
            hour: (day_secs / 3600) as u32,
            minute: ((day_secs % 3600) / 60) as u32,
            second: (day_secs % 60) as u32,
            ..Default::default()
        }
    }

    fn format_date(&self) -> String {
        format!("{:04}-{:02}-{:02}", self.year, self.month, self.day)
    }

    fn format_time(&self) -> String {
        format!("{:02}:{:02}:{:02}", self.hour, self.minute, self.second)
    }

    fn format_time_fsp(&self, fsp: u8) -> String {
        if fsp == 0 {
            self.format_time()
        } else {
            let frac = format!("{:06}", self.microsecond);
            format!(
                "{:02}:{:02}:{:02}.{}",
                self.hour,
                self.minute,
                self.second,
                &frac[..fsp as usize]
            )
        }
    }

    fn format_datetime(&self) -> String {
        format!("{} {}", self.format_date(), self.format_time())
    }

    fn format_datetime_fsp(&self, fsp: u8) -> String {
        format!("{} {}", self.format_date(), self.format_time_fsp(fsp))
    }

    fn format_with_time(&self, include_time: bool) -> String {
        if include_time {
            if self.microsecond > 0 {
                format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
                    self.year,
                    self.month,
                    self.day,
                    self.hour,
                    self.minute,
                    self.second,
                    self.microsecond
                )
            } else {
                format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                    self.year, self.month, self.day, self.hour, self.minute, self.second
                )
            }
        } else {
            format!("{:04}-{:02}-{:02}", self.year, self.month, self.day)
        }
    }
}

/// Extract a field from DateTimeParts for the EXTRACT() SQL function.
/// Returns an integer value corresponding to the requested field.
/// Compound fields (e.g. YEAR_MONTH, DAY_HOUR) return concatenated numeric values
/// matching MySQL behavior.
fn extract_field(field: &str, p: &DateTimeParts) -> i64 {
    match field {
        "YEAR" | "YEARS" => p.year,
        "MONTH" | "MONTHS" => p.month as i64,
        "DAY" | "DAYS" => p.day as i64,
        "HOUR" | "HOURS" => p.hour as i64,
        "MINUTE" | "MINUTES" => p.minute as i64,
        "SECOND" | "SECONDS" => p.second as i64,
        "MICROSECOND" | "MICROSECONDS" => p.microsecond as i64,
        "WEEK" | "WEEKS" => p.week_number(0) as i64,
        "QUARTER" => p.quarter() as i64,
        "YEAR_MONTH" => p.year * 100 + p.month as i64,
        "DAY_HOUR" => p.day as i64 * 100 + p.hour as i64,
        "DAY_MINUTE" => p.day as i64 * 10000 + p.hour as i64 * 100 + p.minute as i64,
        "DAY_SECOND" => {
            p.day as i64 * 1_000_000
                + p.hour as i64 * 10_000
                + p.minute as i64 * 100
                + p.second as i64
        }
        "HOUR_MINUTE" => p.hour as i64 * 100 + p.minute as i64,
        "HOUR_SECOND" => p.hour as i64 * 10_000 + p.minute as i64 * 100 + p.second as i64,
        "MINUTE_SECOND" => p.minute as i64 * 100 + p.second as i64,
        "DAY_MICROSECOND" => {
            p.day as i64 * 1_000_000_000_000
                + p.hour as i64 * 10_000_000_000
                + p.minute as i64 * 100_000_000
                + p.second as i64 * 1_000_000
                + p.microsecond as i64
        }
        "HOUR_MICROSECOND" => {
            p.hour as i64 * 10_000_000_000
                + p.minute as i64 * 100_000_000
                + p.second as i64 * 1_000_000
                + p.microsecond as i64
        }
        "MINUTE_MICROSECOND" => {
            p.minute as i64 * 100_000_000 + p.second as i64 * 1_000_000 + p.microsecond as i64
        }
        "SECOND_MICROSECOND" => p.second as i64 * 1_000_000 + p.microsecond as i64,
        _ => 0,
    }
}

fn parse_microseconds(frac: &str) -> u32 {
    let padded = format!("{:0<6}", &frac[..frac.len().min(6)]);
    padded.parse().unwrap_or(0)
}

/// Return the session's `@@time_zone` offset in seconds east of UTC.
fn session_time_zone_offset_secs(vars: Option<&UserVariables>) -> i64 {
    let Some(vars) = vars else {
        return 0;
    };
    let guard = vars.read();
    let Some(Datum::String(tz)) = guard.get("__sys_time_zone") else {
        return 0;
    };
    parse_tz_offset_secs(tz).unwrap_or(0)
}

/// Parse a POSIX `TZ` string (such as `GMT-3` -> `+03:00`, `GMT+5:30` -> `-05:30`).
/// Note POSIX signs are inverted relative to UTC east offsets.
fn parse_posix_tz_offset_secs(tz: &str) -> Option<i64> {
    let s = tz.trim();
    if s.eq_ignore_ascii_case("UTC")
        || s.eq_ignore_ascii_case("GMT")
        || s.eq_ignore_ascii_case("GMT0")
        || s.eq_ignore_ascii_case("UTC0")
    {
        return Some(0);
    }
    let upper = s.to_ascii_uppercase();
    let rest = upper
        .strip_prefix("GMT")
        .or_else(|| upper.strip_prefix("UTC"))?;
    let (sign, digits) = if let Some(r) = rest.strip_prefix('+') {
        (-1i64, r)
    } else {
        (1i64, rest.strip_prefix('-')?)
    };
    let (h, m) = if let Some((hh, mm)) = digits.split_once(':') {
        (hh.parse::<i64>().ok()?, mm.parse::<i64>().ok()?)
    } else {
        (digits.parse::<i64>().ok()?, 0)
    };
    if (0..=14).contains(&h) && (0..60).contains(&m) {
        Some(sign * (h * 3600 + m * 60))
    } else {
        None
    }
}

/// Parse a MySQL time zone string (`UTC`, `SYSTEM`, `+HH:MM`, `-HH:MM`, `GMT+N`, `GMT-N`).
fn parse_tz_offset_secs(tz: &str) -> Option<i64> {
    let s = tz.trim();
    if s.eq_ignore_ascii_case("UTC") || s.eq_ignore_ascii_case("GMT") {
        return Some(0);
    }
    if s.eq_ignore_ascii_case("SYSTEM") {
        if let Ok(env_tz) = std::env::var("TZ") {
            if let Some(off) = parse_posix_tz_offset_secs(&env_tz) {
                return Some(off);
            }
            if let Some(off) = parse_tz_offset_secs(&env_tz) {
                return Some(off);
            }
        }
        return Some(0);
    }
    if let Some(rest) = s.strip_prefix('+').or_else(|| s.strip_prefix('-')) {
        let sign: i64 = if s.starts_with('-') { -1 } else { 1 };
        let (hh, mm) = rest.split_once(':')?;
        let h: i64 = hh.parse().ok()?;
        let m: i64 = mm.parse().ok()?;
        if (0..=14).contains(&h) && (0..60).contains(&m) {
            return Some(sign * (h * 3600 + m * 60));
        }
    }
    parse_posix_tz_offset_secs(s)
}

/// Compile a MySQL 8.0 regex pattern with optional `match_type` flags (`c`, `i`, `m`, `n`, `u`).
fn build_mysql_regex(
    pattern: &str,
    match_type: Option<&str>,
    default_ci: bool,
    fn_name: &str,
) -> ExecutorResult<regex::Regex> {
    let mut case_insensitive = default_ci;
    let mut multi_line = false;
    let mut dot_matches_new_line = false;
    if let Some(flags) = match_type {
        for ch in flags.chars() {
            match ch {
                'c' => case_insensitive = false,
                'i' => case_insensitive = true,
                'm' => multi_line = true,
                'n' => dot_matches_new_line = true,
                'u' => {}
                _ => {
                    return Err(ExecutorError::mysql(
                        1210,
                        "HY000",
                        format!("Incorrect arguments to {fn_name}"),
                    ));
                }
            }
        }
    }
    regex::RegexBuilder::new(pattern)
        .case_insensitive(case_insensitive)
        .multi_line(multi_line)
        .dot_matches_new_line(dot_matches_new_line)
        .build()
        .map_err(|e| {
            ExecutorError::mysql(
                3685,
                "HY000",
                format!("Illegal argument to a regular expression: {e}"),
            )
        })
}

/// Parse an integer argument (`pos`, `occurrence`, `return_option`) for `REGEXP_*`
/// functions, accepting numeric or string-encoded integers and raising MySQL 1210 on failure.
fn parse_regex_int_arg(d: &Datum, fn_name: &str) -> ExecutorResult<i64> {
    if let Some(i) = d.as_int() {
        return Ok(i);
    }
    if let Some(f) = d.as_float() {
        if f.is_finite() {
            return Ok(f.round() as i64);
        }
    }
    let s = d.to_display_string();
    s.trim().parse::<i64>().map_err(|_| {
        ExecutorError::mysql(1210, "HY000", format!("Incorrect arguments to {fn_name}"))
    })
}

/// Convert a 1-based Unicode character position to a byte offset in `s`, raising
/// MySQL error 3686 when `pos` exceeds `CHAR_LENGTH(s)` (except `pos == 1` on `""`).
fn char_pos_to_byte_index_checked(s: &str, pos: i64) -> ExecutorResult<usize> {
    let char_pos = (pos - 1) as usize;
    if char_pos == 0 {
        return Ok(0);
    }
    for (count, (byte_idx, _)) in s.char_indices().enumerate() {
        if count == char_pos {
            return Ok(byte_idx);
        }
    }
    Err(ExecutorError::mysql(
        3686,
        "HY000",
        "Index out of bounds in regular expression search.",
    ))
}

/// Find the `target_idx`-th (0-based) match of `re` in full string `s` starting at
/// byte offset `start_byte`, preserving `^`/`\A`/`\b` anchors relative to `s`.
fn regex_find_nth_at<'a>(
    re: &regex::Regex,
    s: &'a str,
    start_byte: usize,
    target_idx: usize,
) -> Option<regex::Match<'a>> {
    let mut cursor = start_byte;
    let mut seen = 0usize;
    while cursor <= s.len() {
        let m = re.find_at(s, cursor)?;
        if seen == target_idx {
            return Some(m);
        }
        seen += 1;
        if m.end() > cursor {
            cursor = m.end();
        } else if cursor < s.len() {
            let ch_len = s[cursor..].chars().next().map_or(1, char::len_utf8);
            cursor += ch_len;
        } else {
            break;
        }
    }
    None
}

/// Translate MySQL `REGEXP_REPLACE` backreferences (`\1`..`\9`, `\\`) into Rust `regex`
/// replacement syntax (`${1}`..`${9}`, literal `$` escaped as `$$`).
fn translate_mysql_regex_replacement(repl: &str) -> String {
    let mut out = String::with_capacity(repl.len());
    let mut chars = repl.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '$' => out.push_str("$$"),
            '\\' => match chars.peek().copied() {
                Some('\\') => {
                    chars.next();
                    out.push('\\');
                }
                Some(d) if d.is_ascii_digit() => {
                    chars.next();
                    out.push_str("${");
                    out.push(d);
                    out.push('}');
                }
                _ => out.push('\\'),
            },
            other => out.push(other),
        }
    }
    out
}

/// Split `"YYYY-M-D[ H:M:S[.fff]]"` into `(date_part, Option<time_part>)`.
fn split_date_time_str(s: &str) -> Option<(&str, Option<&str>)> {
    if let Some(idx) = s.find([' ', 'T']) {
        let date_part = &s[..idx];
        let time_part = s[idx + 1..].trim();
        Some((
            date_part,
            if time_part.is_empty() {
                None
            } else {
                Some(time_part)
            },
        ))
    } else {
        Some((s, None))
    }
}

/// Parse `"YYYY-M[M]-D[D]"` (also accepting `'/'` or `'.'` separators).
fn parse_flexible_date(s: &str) -> Option<(i64, u32, u32)> {
    let sep = if s.contains('-') {
        '-'
    } else if s.contains('/') {
        '/'
    } else if s.contains('.') {
        '.'
    } else {
        return None;
    };
    let mut parts = s.split(sep);
    let y_str = parts.next()?;
    let m_str = parts.next()?;
    let d_str = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    if y_str.is_empty() || y_str.len() > 4 || !y_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if m_str.is_empty() || m_str.len() > 2 || !m_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if d_str.is_empty() || d_str.len() > 2 || !d_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut year: i64 = y_str.parse().ok()?;
    let month: u32 = m_str.parse().ok()?;
    let day: u32 = d_str.parse().ok()?;
    if month > 12 || day > 31 {
        return None;
    }
    // MySQL 2-digit year expansion: 00..=69 -> 2000..=2069, 70..=99 -> 1970..=1999
    // (preserving zero date 00-00-00 as year 0).
    if y_str.len() <= 2 && !(year == 0 && month == 0 && day == 0) {
        year += if year < 70 { 2000 } else { 1900 };
    }
    Some((year, month, day))
}

/// Parse MySQL date/time/datetime input string into parts
fn parse_to_parts(input: &str) -> Option<DateTimeParts> {
    let s = input.trim();
    if s.is_empty() {
        return None;
    }

    // Flexible "YYYY-M[M]-D[D][ H[H]:M[M]:S[S][.ffffff]]" (accepts '-' or '/' or '.' or 'T')
    if let Some((date_part, time_opt)) = split_date_time_str(s) {
        if let Some((year, month, day)) = parse_flexible_date(date_part) {
            if let Some(time_str) = time_opt {
                if let Some(tp) = parse_time_parts(time_str) {
                    return Some(DateTimeParts {
                        year,
                        month,
                        day,
                        hour: tp.hour,
                        minute: tp.minute,
                        second: tp.second,
                        microsecond: tp.microsecond,
                        ..Default::default()
                    });
                }
                return None;
            }
            return Some(DateTimeParts {
                year,
                month,
                day,
                ..Default::default()
            });
        }
    }

    // Try negative time "-HH:MM:SS"
    if let Some(rest) = s.strip_prefix('-') {
        if let Some(p) = parse_time_parts(rest) {
            return Some(DateTimeParts {
                negative: true,
                ..p
            });
        }
    }

    // Try "HH:MM:SS[.ffffff]"
    if let Some(p) = parse_time_parts(s) {
        return Some(p);
    }

    // Try compact "YYYYMMDDHHMMSS" (14 digits) or "YYYYMMDD" (8 digits)
    if s.chars().all(|c| c.is_ascii_digit()) {
        if s.len() == 14 {
            let year: i64 = s[0..4].parse().ok()?;
            let month: u32 = s[4..6].parse().ok()?;
            let day: u32 = s[6..8].parse().ok()?;
            let hour: u32 = s[8..10].parse().ok()?;
            let minute: u32 = s[10..12].parse().ok()?;
            let second: u32 = s[12..14].parse().ok()?;
            return Some(DateTimeParts {
                year,
                month,
                day,
                hour,
                minute,
                second,
                ..Default::default()
            });
        } else if s.len() == 8 {
            let year: i64 = s[0..4].parse().ok()?;
            let month: u32 = s[4..6].parse().ok()?;
            let day: u32 = s[6..8].parse().ok()?;
            return Some(DateTimeParts {
                year,
                month,
                day,
                ..Default::default()
            });
        }
    }

    // Try integer coercion (e.g., Datum would have produced "0")
    if s == "0" {
        return Some(DateTimeParts::default());
    }

    None
}

/// Parse a time-only string "HH:MM:SS[.ffffff]" or "H:MM:SS"
fn parse_time_parts(s: &str) -> Option<DateTimeParts> {
    let colon1 = s.find(':')?;
    let rest = &s[colon1 + 1..];
    let colon2 = rest.find(':')?;
    let hour: u32 = s[..colon1].parse().ok()?;
    let minute: u32 = rest[..colon2].parse().ok()?;
    let sec_part = &rest[colon2 + 1..];
    let (sec_str, micro) = if let Some(dot) = sec_part.find('.') {
        (&sec_part[..dot], parse_microseconds(&sec_part[dot + 1..]))
    } else {
        (sec_part, 0)
    };
    let second: u32 = sec_str.parse().ok()?;
    Some(DateTimeParts {
        hour,
        minute,
        second,
        microsecond: micro,
        ..Default::default()
    })
}

fn parse_fsp_arg(args: &[Datum], fn_name: &str) -> ExecutorResult<u8> {
    if args.is_empty() {
        return Ok(0);
    }
    let Some(n) = args[0].as_int() else {
        return Err(ExecutorError::mysql(
            1426,
            "42000",
            format!(
                "Too-big precision specified for '{}'. Maximum is 6.",
                fn_name.to_ascii_lowercase()
            ),
        ));
    };
    if !(0..=6).contains(&n) {
        return Err(ExecutorError::mysql(
            1426,
            "42000",
            format!(
                "Too-big precision {} specified for '{}'. Maximum is 6.",
                n,
                fn_name.to_ascii_lowercase()
            ),
        ));
    }
    Ok(n as u8)
}

/// Explicit `SET timestamp = ...` override if active, otherwise the
/// statement-fixed start timestamp (`__sys_stmt_ts_micros`), otherwise `None`.
fn session_fixed_unix_micros(vars: Option<&UserVariables>) -> Option<i64> {
    let r = vars?.read();
    match r.get("__sys_timestamp") {
        Some(Datum::Float(f)) if f.is_finite() => {
            return Some((f * 1_000_000.0).round() as i64);
        }
        Some(Datum::Int(i)) => return Some(i.saturating_mul(1_000_000)),
        Some(Datum::UnsignedInt(u)) => {
            return Some((*u as i64).saturating_mul(1_000_000));
        }
        _ => {}
    }
    match r.get("__sys_stmt_ts_micros") {
        Some(Datum::Int(micros)) => Some(*micros),
        _ => None,
    }
}

fn session_now_unix_secs(vars: Option<&UserVariables>) -> i64 {
    if let Some(micros) = session_fixed_unix_micros(vars) {
        return micros.div_euclid(1_000_000);
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn session_now_utc_parts(vars: Option<&UserVariables>) -> DateTimeParts {
    if let Some(micros) = session_fixed_unix_micros(vars) {
        let secs = micros.div_euclid(1_000_000);
        let sub_micros = micros.rem_euclid(1_000_000) as u32;
        let mut parts = DateTimeParts::from_unix_seconds(secs);
        parts.microsecond = sub_micros;
        return parts;
    }
    system_now_parts()
}

fn session_now_parts(vars: Option<&UserVariables>) -> DateTimeParts {
    let tz_offset = session_time_zone_offset_secs(vars);
    let micros = session_fixed_unix_micros(vars).unwrap_or_else(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as i64
    });
    let secs = micros.div_euclid(1_000_000).saturating_add(tz_offset);
    let sub_micros = micros.rem_euclid(1_000_000) as u32;
    let mut parts = DateTimeParts::from_unix_seconds(secs);
    parts.microsecond = sub_micros;
    parts
}

/// Evaluate a stored column DEFAULT string at runtime, resolving dynamic
/// expressions like `CURRENT_TIMESTAMP` / `NOW()` / `CURDATE()` / `CURTIME()`,
/// as well as arbitrary MySQL 8.0 expression defaults (`DEFAULT (expr)`).
///
/// Column default temporal values stay in UTC so sessions with different
/// `time_zone` settings write mutually consistent `TIMESTAMP` values until full
/// session-to-UTC `TIMESTAMP` column conversion is implemented.
pub fn eval_default_datum(default_expr: &str, vars: Option<&UserVariables>) -> Datum {
    let trimmed = default_expr.trim();
    let upper = trimmed.to_ascii_uppercase();
    if is_current_timestamp_expr(&upper) {
        return Datum::String(session_now_utc_parts(vars).format_datetime());
    }
    if matches!(
        upper.as_str(),
        "CURRENT_DATE" | "CURRENT_DATE()" | "CURDATE" | "CURDATE()"
    ) {
        return Datum::String(session_now_utc_parts(vars).format_date());
    }
    if matches!(
        upper.as_str(),
        "CURRENT_TIME" | "CURRENT_TIME()" | "CURTIME" | "CURTIME()"
    ) {
        return Datum::String(session_now_utc_parts(vars).format_time());
    }
    let lit = crate::sql::resolver::parse_default_value(trimmed);
    if !matches!(lit, Literal::Null) || trimmed.eq_ignore_ascii_case("NULL") {
        return Datum::from_literal(&lit);
    }
    // Fall back to evaluating general SQL default expressions (e.g. `DEFAULT (1 + 2)`,
    // `DEFAULT (CONCAT('a', 'b'))`, `DEFAULT (UUID())`).
    eval_scalar_sql_expr(trimmed, vars).unwrap_or(Datum::Null)
}

/// Evaluate a standalone scalar SQL expression (no table/column references)
/// such as a `DEFAULT (expr)` expression.
pub(crate) fn eval_scalar_sql_expr(expr_sql: &str, vars: Option<&UserVariables>) -> Option<Datum> {
    let resolved = crate::sql::resolver::resolve_scalar_default_expr(expr_sql).ok()?;
    let compiled = crate::executor::exec_expr::ExecExpr::compile_with_collation(
        &resolved,
        crate::collation::CollationId::DEFAULT,
    );
    let empty_row = super::row::Row::empty();
    let owned_vars;
    let vars_ref = match vars {
        Some(v) => v,
        None => {
            owned_vars =
                std::sync::Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new()));
            &owned_vars
        }
    };
    let ctx = super::exec_expr::EvalCtx::new(&empty_row, &[], vars_ref);
    super::exec_expr::evaluate(&compiled, &ctx).ok()
}

/// Format the current statement timestamp for an `ON UPDATE CURRENT_TIMESTAMP`
/// column according to its declared temporal subtype (stored in UTC to stay
/// consistent across sessions with different `time_zone` settings).
pub fn eval_on_update_timestamp(
    col: &crate::catalog::ColumnDef,
    vars: Option<&UserVariables>,
) -> Datum {
    let parts = session_now_utc_parts(vars);
    match col.type_meta.temporal_kind {
        crate::catalog::TemporalKind::Date => Datum::String(parts.format_date()),
        _ => Datum::String(parts.format_datetime()),
    }
}

fn is_current_timestamp_expr(upper: &str) -> bool {
    matches!(
        upper,
        "CURRENT_TIMESTAMP"
            | "CURRENT_TIMESTAMP()"
            | "NOW()"
            | "LOCALTIME"
            | "LOCALTIME()"
            | "LOCALTIMESTAMP"
            | "LOCALTIMESTAMP()"
    ) || (upper.starts_with("CURRENT_TIMESTAMP(") && upper.ends_with(')'))
        || (upper.starts_with("LOCALTIMESTAMP(") && upper.ends_with(')'))
        || (upper.starts_with("LOCALTIME(") && upper.ends_with(')'))
}

fn system_now_parts() -> DateTimeParts {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs() as i64;
    let micros = now.subsec_micros();
    let mut p = DateTimeParts::from_unix_seconds(secs);
    p.microsecond = micros;
    p
}

/// MySQL DATE_FORMAT / TIME_FORMAT format engine
fn format_datetime_fmt(parts: &DateTimeParts, fmt: &str) -> String {
    let mut out = String::with_capacity(fmt.len() * 2);
    let bytes = fmt.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 1 < bytes.len() {
            i += 1;
            match bytes[i] {
                b'Y' => out.push_str(&format!("{:04}", parts.year)),
                b'y' => out.push_str(&format!("{:02}", (parts.year % 100).unsigned_abs())),
                b'm' => out.push_str(&format!("{:02}", parts.month)),
                b'c' => out.push_str(&format!("{}", parts.month)),
                b'M' => {
                    let idx = (parts.month as usize).min(12);
                    out.push_str(MONTH_NAMES[idx]);
                }
                b'b' => {
                    let idx = (parts.month as usize).min(12);
                    out.push_str(MONTH_ABBREVS[idx]);
                }
                b'd' => out.push_str(&format!("{:02}", parts.day)),
                b'e' => out.push_str(&format!("{}", parts.day)),
                b'D' => {
                    let d = parts.day;
                    let suffix = match d % 10 {
                        1 if d != 11 => "st",
                        2 if d != 12 => "nd",
                        3 if d != 13 => "rd",
                        _ => "th",
                    };
                    out.push_str(&format!("{}{}", d, suffix));
                }
                b'j' => out.push_str(&format!("{:03}", parts.day_of_year())),
                b'H' => out.push_str(&format!("{:02}", parts.hour)),
                b'k' => out.push_str(&format!("{}", parts.hour)),
                b'h' | b'I' => {
                    let h12 = match parts.hour % 12 {
                        0 => 12,
                        h => h,
                    };
                    out.push_str(&format!("{:02}", h12));
                }
                b'l' => {
                    let h12 = match parts.hour % 12 {
                        0 => 12,
                        h => h,
                    };
                    out.push_str(&format!("{}", h12));
                }
                b'i' => out.push_str(&format!("{:02}", parts.minute)),
                b's' | b'S' => out.push_str(&format!("{:02}", parts.second)),
                b'p' => out.push_str(if parts.hour < 12 { "AM" } else { "PM" }),
                b'f' => out.push_str(&format!("{:06}", parts.microsecond)),
                b'W' => {
                    let dow = parts.day_of_week_zero() as usize;
                    out.push_str(WEEKDAY_NAMES[dow % 7]);
                }
                b'a' => {
                    let dow = parts.day_of_week_zero() as usize;
                    out.push_str(WEEKDAY_ABBREVS[dow % 7]);
                }
                b'w' => out.push_str(&format!("{}", parts.day_of_week_zero())),
                b'U' => out.push_str(&format!("{:02}", parts.week_number(0))),
                b'u' => out.push_str(&format!("{:02}", parts.week_number(1))),
                b'V' => out.push_str(&format!("{:02}", parts.week_number(2))),
                b'v' => out.push_str(&format!("{:02}", parts.week_number(3))),
                b'r' => {
                    let h12 = match parts.hour % 12 {
                        0 => 12,
                        h => h,
                    };
                    let ampm = if parts.hour < 12 { "AM" } else { "PM" };
                    out.push_str(&format!(
                        "{:02}:{:02}:{:02} {}",
                        h12, parts.minute, parts.second, ampm
                    ));
                }
                b'T' => out.push_str(&format!(
                    "{:02}:{:02}:{:02}",
                    parts.hour, parts.minute, parts.second
                )),
                b'%' => out.push('%'),
                _ => {
                    out.push('%');
                    out.push(bytes[i] as char);
                }
            }
        } else {
            out.push(bytes[i] as char);
        }
        i += 1;
    }
    out
}

/// STR_TO_DATE: parse input using a MySQL format string
fn parse_datetime_fmt(input: &str, fmt: &str) -> Option<DateTimeParts> {
    let mut parts = DateTimeParts::default();
    let ibytes = input.as_bytes();
    let fbytes = fmt.as_bytes();
    let mut ii = 0; // index into input
    let mut fi = 0; // index into fmt
    let mut ampm: Option<bool> = None; // true = PM

    while fi < fbytes.len() {
        if fbytes[fi] == b'%' && fi + 1 < fbytes.len() {
            fi += 1;
            match fbytes[fi] {
                b'Y' => {
                    let (v, n) = consume_digits(ibytes, ii, 4)?;
                    parts.year = v as i64;
                    ii += n;
                }
                b'y' => {
                    let (v, n) = consume_digits(ibytes, ii, 2)?;
                    parts.year = if v <= 69 {
                        2000 + v as i64
                    } else {
                        1900 + v as i64
                    };
                    ii += n;
                }
                b'm' | b'c' => {
                    let (v, n) = consume_digits(ibytes, ii, 2)?;
                    parts.month = v;
                    ii += n;
                }
                b'M' => {
                    let (v, n) = match_name(ibytes, ii, &MONTH_NAMES[1..])?;
                    parts.month = v as u32 + 1;
                    ii += n;
                }
                b'b' => {
                    let (v, n) = match_name(ibytes, ii, &MONTH_ABBREVS[1..])?;
                    parts.month = v as u32 + 1;
                    ii += n;
                }
                b'd' | b'e' => {
                    let (v, n) = consume_digits(ibytes, ii, 2)?;
                    parts.day = v;
                    ii += n;
                }
                b'H' | b'k' => {
                    let (v, n) = consume_digits(ibytes, ii, 2)?;
                    parts.hour = v;
                    ii += n;
                }
                b'h' | b'I' | b'l' => {
                    let (v, n) = consume_digits(ibytes, ii, 2)?;
                    parts.hour = v;
                    ii += n;
                }
                b'i' => {
                    let (v, n) = consume_digits(ibytes, ii, 2)?;
                    parts.minute = v;
                    ii += n;
                }
                b's' | b'S' => {
                    let (v, n) = consume_digits(ibytes, ii, 2)?;
                    parts.second = v;
                    ii += n;
                }
                b'f' => {
                    let (v, n) = consume_digits(ibytes, ii, 6)?;
                    // Pad right if fewer than 6 digits consumed
                    let scale = 10u32.pow(6u32.saturating_sub(n as u32));
                    parts.microsecond = v * scale;
                    ii += n;
                }
                b'p' => {
                    if ii + 2 > ibytes.len() {
                        return None;
                    }
                    let s = std::str::from_utf8(&ibytes[ii..ii + 2]).ok()?;
                    if s.eq_ignore_ascii_case("AM") {
                        ampm = Some(false);
                    } else if s.eq_ignore_ascii_case("PM") {
                        ampm = Some(true);
                    } else {
                        return None;
                    }
                    ii += 2;
                }
                b'%' => {
                    if ii >= ibytes.len() || ibytes[ii] != b'%' {
                        return None;
                    }
                    ii += 1;
                }
                b'j' => {
                    let (v, n) = consume_digits(ibytes, ii, 3)?;
                    // Day of year — set month/day later
                    parts.day = v; // temporarily store doy
                    parts.month = 0; // flag
                    ii += n;
                }
                _ => {
                    // Unknown specifier, try to skip
                }
            }
        } else {
            // Literal character — must match
            if ii >= ibytes.len() {
                return None;
            }
            if fbytes[fi] == ibytes[ii] {
                ii += 1;
            } else if fbytes[fi] == b' ' {
                // Allow optional space
            } else {
                return None;
            }
        }
        fi += 1;
    }

    // Convert day-of-year back to month/day if %j was parsed
    if parts.month == 0 && parts.day != 0 {
        let mut remaining = parts.day;
        let mut m = 1u32;
        while m <= 12 {
            let dim = days_in_month(parts.year, m);
            if remaining <= dim {
                break;
            }
            remaining -= dim;
            m += 1;
        }
        if m <= 12 {
            parts.month = m;
            parts.day = remaining;
        } else {
            return None;
        }
    }

    // Apply AM/PM
    if let Some(is_pm) = ampm {
        if is_pm {
            if parts.hour != 12 {
                parts.hour += 12;
            }
        } else if parts.hour == 12 {
            parts.hour = 0;
        }
    }

    Some(parts)
}

/// Consume up to `max` ASCII digits from input starting at pos, return (value, count)
fn consume_digits(input: &[u8], pos: usize, max: usize) -> Option<(u32, usize)> {
    let mut val: u32 = 0;
    let mut count = 0;
    while count < max && pos + count < input.len() && input[pos + count].is_ascii_digit() {
        val = val * 10 + (input[pos + count] - b'0') as u32;
        count += 1;
    }
    if count == 0 {
        None
    } else {
        Some((val, count))
    }
}

/// Match input at pos against a list of names (case-insensitive), return (index, consumed_len)
fn match_name(input: &[u8], pos: usize, names: &[&str]) -> Option<(usize, usize)> {
    let remaining = &input[pos..];
    let remaining_str = std::str::from_utf8(remaining).ok()?;
    // Try longest match first
    let mut best: Option<(usize, usize)> = None;
    for (i, name) in names.iter().enumerate() {
        if remaining_str.len() >= name.len()
            && remaining_str[..name.len()].eq_ignore_ascii_case(name)
            && (best.is_none() || name.len() > best.unwrap().1)
        {
            best = Some((i, name.len()));
        }
    }
    best
}

/// GET_FORMAT lookup table
fn get_format_string(type_name: &str, standard: &str) -> Option<&'static str> {
    match (type_name, standard) {
        ("DATE", "USA") => Some("%m.%d.%Y"),
        ("DATE", "JIS") | ("DATE", "ISO") => Some("%Y-%m-%d"),
        ("DATE", "EUR") => Some("%d.%m.%Y"),
        ("DATE", "INTERNAL") => Some("%Y%m%d"),
        ("DATETIME", "USA") => Some("%Y-%m-%d %H.%i.%s"),
        ("DATETIME", "JIS") | ("DATETIME", "ISO") => Some("%Y-%m-%d %H:%i:%s"),
        ("DATETIME", "EUR") => Some("%Y-%m-%d %H.%i.%s"),
        ("DATETIME", "INTERNAL") => Some("%Y%m%d%H%i%s"),
        ("TIME", "USA") => Some("%h:%i:%s %p"),
        ("TIME", "JIS") | ("TIME", "ISO") => Some("%H:%i:%s"),
        ("TIME", "EUR") => Some("%H.%i.%s"),
        ("TIME", "INTERNAL") => Some("%H%i%s"),
        ("TIMESTAMP", "USA") => Some("%Y-%m-%d %H.%i.%s"),
        ("TIMESTAMP", "JIS") | ("TIMESTAMP", "ISO") => Some("%Y-%m-%d %H:%i:%s"),
        ("TIMESTAMP", "EUR") => Some("%Y-%m-%d %H.%i.%s"),
        ("TIMESTAMP", "INTERNAL") => Some("%Y%m%d%H%i%s"),
        _ => None,
    }
}

/// Convert total seconds to a MySQL TIME string "[−]HH:MM:SS"
fn secs_to_time_string(total_secs: i64) -> String {
    let sign = if total_secs < 0 { "-" } else { "" };
    let abs = total_secs.unsigned_abs();
    let h = abs / 3600;
    let m = (abs % 3600) / 60;
    let s = abs % 60;
    format!("{}{:02}:{:02}:{:02}", sign, h, m, s)
}

/// PERIOD_ADD/PERIOD_DIFF helper: normalize YYMM/YYYYMM to total months
fn period_to_months(p: i64) -> i64 {
    if p == 0 {
        return 0;
    }
    let (y, m) = if p > 0 && p <= 9999 {
        // Could be YYMM or YYYYMM
        if p <= 1299 {
            // YYMM
            let yy = p / 100;
            let mm = p % 100;
            let yyyy = if yy <= 69 { 2000 + yy } else { 1900 + yy };
            (yyyy, mm)
        } else {
            (p / 100, p % 100)
        }
    } else {
        (p / 100, p % 100)
    };
    y * 12 + m
}

fn months_to_period(months: i64) -> i64 {
    let y = (months - 1) / 12;
    let m = (months - 1) % 12 + 1;
    y * 100 + m
}

// ── End date/time infrastructure ──────────────────────────────────────

/// Convert an i128 decimal integer result to the best-fitting Datum type.
/// Values in i64 range → Int, values in u64 range → UnsignedInt,
/// otherwise stays as Decimal with scale 0.
fn decimal_int_result(v: i128) -> ExecutorResult<Datum> {
    if v >= i64::MIN as i128 && v <= i64::MAX as i128 {
        Ok(Datum::Int(v as i64))
    } else if v >= 0 && v <= u64::MAX as i128 {
        Ok(Datum::UnsignedInt(v as u64))
    } else {
        Ok(Datum::Decimal { value: v, scale: 0 })
    }
}

/// Return Datum::Float for finite values, Datum::Null for NaN/Infinity.
/// MySQL returns NULL for mathematically undefined results (log of negative, etc.)
fn float_or_null(v: f64) -> Datum {
    if v.is_finite() {
        Datum::Float(v)
    } else {
        Datum::Null
    }
}

/// Check if a logarithm argument is valid (> 0). In DML context with
/// ERROR_FOR_DIVISION_BY_ZERO sql_mode, returns ER_INVALID_ARGUMENT_FOR_LOGARITHM.
/// In SELECT context, the caller returns NULL via float_or_null.
fn check_log_arg(v: f64, func_name: &str, vars: Option<&UserVariables>) -> ExecutorResult<()> {
    if v <= 0.0 && error_for_division_by_zero(vars) && in_strict_dml_context(vars) {
        return Err(ExecutorError::InvalidArgumentForLogarithm(format!(
            "Invalid argument for logarithm in function {}",
            func_name
        )));
    }
    Ok(())
}

fn parse_time_to_secs(s: &str) -> i64 {
    let s = s.trim();
    // Integer 0 means "00:00:00"
    if s == "0" {
        return 0;
    }
    let parts: Vec<&str> = s.split([' ', ':', '-']).collect();
    if parts.len() >= 6 {
        // YYYY-MM-DD HH:MM:SS
        let year: i64 = parts[0].parse().unwrap_or(0);
        let month: i64 = parts[1].parse().unwrap_or(0);
        let day: i64 = parts[2].parse().unwrap_or(0);
        let hour: i64 = parts[3].parse().unwrap_or(0);
        let min: i64 = parts[4].parse().unwrap_or(0);
        let sec: i64 = parts[5].parse().unwrap_or(0);
        // Approximate: days since epoch * 86400 + time of day
        let days = year * 365 + year / 4 - year / 100 + year / 400 + (month * 30) + day;
        days * 86400 + hour * 3600 + min * 60 + sec
    } else if parts.len() >= 3 {
        // HH:MM:SS
        let hour: i64 = parts[0].parse().unwrap_or(0);
        let min: i64 = parts[1].parse().unwrap_or(0);
        let sec: i64 = parts[2].parse().unwrap_or(0);
        hour * 3600 + min * 60 + sec
    } else {
        0
    }
}

fn parse_date_to_days(s: &str) -> Option<i64> {
    let date_part = s.split(' ').next()?;
    let parts: Vec<&str> = date_part.split('-').collect();
    if parts.len() < 3 {
        return None;
    }
    let year: i64 = parts[0].parse().ok()?;
    let month: i64 = parts[1].parse().ok()?;
    let day: i64 = parts[2].parse().ok()?;
    if year == 0 && month == 0 && day == 0 {
        return None;
    }
    // MySQL TO_DAYS formula (days since year 0000: TO_DAYS('2000-01-01') = 730485).
    let (y, m) = if month <= 2 {
        (year - 1, month + 12)
    } else {
        (year, month)
    };
    Some(365 * y + y / 4 - y / 100 + y / 400 + (153 * (m - 3) + 2) / 5 + day + 59)
}

fn is_full_datetime_str(s: &str) -> bool {
    let t = s.trim();
    t.len() >= 19
        && t.as_bytes()[4] == b'-'
        && t.as_bytes()[7] == b'-'
        && (t.as_bytes()[10] == b' ' || t.as_bytes()[10] == b'T')
}

fn time_or_datetime_to_micros(s: &str, vars: Option<&UserVariables>) -> Option<i64> {
    let t = s.trim();
    if is_full_datetime_str(t) {
        let days = parse_date_to_days(&t[..10])?;
        let us = super::coerce::parse_mysql_time_micros(&t[11..])?;
        return days
            .checked_mul(86_400_000_000)
            .and_then(|d| d.checked_add(us));
    }
    let us = super::coerce::parse_mysql_time_micros(t)?;
    let now = session_now_parts(vars);
    let today_days = parse_date_to_days(&now.format_date())?;
    today_days
        .checked_mul(86_400_000_000)
        .and_then(|d| d.checked_add(us))
}

/// Parse "YYYY-MM-DD" or "YYYY-MM-DD HH:MM:SS" into DateTimeParts
fn parse_datetime_simple(s: &str) -> Option<DateTimeParts> {
    let s = s.trim();
    let (date_part, time_part) = if let Some(pos) = s.find(' ') {
        (&s[..pos], Some(&s[pos + 1..]))
    } else {
        (s, None)
    };
    let dp: Vec<&str> = date_part.split('-').collect();
    if dp.len() < 3 {
        return None;
    }
    let year: i64 = dp[0].parse().ok()?;
    let month: u32 = dp[1].parse().ok()?;
    let day: u32 = dp[2].parse().ok()?;
    let (hour, minute, second) = if let Some(tp) = time_part {
        let tp: Vec<&str> = tp.split(':').collect();
        (
            tp.first().and_then(|v| v.parse().ok()).unwrap_or(0u32),
            tp.get(1).and_then(|v| v.parse().ok()).unwrap_or(0u32),
            tp.get(2).and_then(|v| v.parse().ok()).unwrap_or(0u32),
        )
    } else {
        (0, 0, 0)
    };
    Some(DateTimeParts {
        year,
        month,
        day,
        hour,
        minute,
        second,
        ..Default::default()
    })
}

fn timestampdiff_calc(unit: &str, d1: &DateTimeParts, d2: &DateTimeParts) -> i64 {
    match unit {
        "YEAR" => {
            let mut diff = d2.year - d1.year;
            // Adjust if d2 hasn't reached d1's month/day yet
            if (d2.month, d2.day, d2.hour, d2.minute, d2.second)
                < (d1.month, d1.day, d1.hour, d1.minute, d1.second)
            {
                diff -= 1;
            }
            diff
        }
        "QUARTER" => timestampdiff_calc("MONTH", d1, d2) / 3,
        "MONTH" => {
            let mut diff = (d2.year - d1.year) * 12 + d2.month as i64 - d1.month as i64;
            if (d2.day, d2.hour, d2.minute, d2.second) < (d1.day, d1.hour, d1.minute, d1.second) {
                diff -= 1;
            }
            diff
        }
        "WEEK" => timestampdiff_calc("DAY", d1, d2) / 7,
        _ => {
            // For DAY, HOUR, MINUTE, SECOND: convert to total seconds and divide
            let secs1 = ymd_to_days_from_epoch(d1.year, d1.month, d1.day) * 86400
                + d1.hour as i64 * 3600
                + d1.minute as i64 * 60
                + d1.second as i64;
            let secs2 = ymd_to_days_from_epoch(d2.year, d2.month, d2.day) * 86400
                + d2.hour as i64 * 3600
                + d2.minute as i64 * 60
                + d2.second as i64;
            let diff_secs = secs2 - secs1;
            match unit {
                "DAY" => diff_secs / 86400,
                "HOUR" => diff_secs / 3600,
                "MINUTE" => diff_secs / 60,
                "SECOND" | "FRAC_SECOND" => diff_secs,
                _ => diff_secs / 86400, // default to days
            }
        }
    }
}

fn timestampadd_calc(unit: &str, interval: i64, dt: &DateTimeParts) -> String {
    match unit {
        "YEAR" => {
            let new_year = dt.year + interval;
            let new_day = dt.day.min(days_in_month(new_year, dt.month));
            format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                new_year, dt.month, new_day, dt.hour, dt.minute, dt.second
            )
        }
        "QUARTER" => timestampadd_calc("MONTH", interval * 3, dt),
        "MONTH" => {
            let total_months = dt.year * 12 + dt.month as i64 - 1 + interval;
            let new_year = total_months.div_euclid(12);
            let new_month = (total_months.rem_euclid(12) + 1) as u32;
            let new_day = dt.day.min(days_in_month(new_year, new_month));
            format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                new_year, new_month, new_day, dt.hour, dt.minute, dt.second
            )
        }
        "WEEK" => timestampadd_calc("DAY", interval * 7, dt),
        _ => {
            // Convert to total seconds, add, convert back
            let total_secs = ymd_to_days_from_epoch(dt.year, dt.month, dt.day) * 86400
                + dt.hour as i64 * 3600
                + dt.minute as i64 * 60
                + dt.second as i64;
            let add_secs = match unit {
                "DAY" => interval * 86400,
                "HOUR" => interval * 3600,
                "MINUTE" => interval * 60,
                "SECOND" | "FRAC_SECOND" => interval,
                _ => interval * 86400,
            };
            let new_total = total_secs + add_secs;
            let new_days = new_total.div_euclid(86400);
            let day_secs = new_total.rem_euclid(86400);
            let (y, m, d) = days_from_epoch_to_ymd(new_days);
            format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                y,
                m,
                d,
                day_secs / 3600,
                (day_secs % 3600) / 60,
                day_secs % 60
            )
        }
    }
}

/// Parse a time-only string (HH:MM:SS or -HH:MM:SS) to total seconds.
fn parse_time_hms_to_secs(s: &str) -> i64 {
    let s = s.trim();
    let (neg, s) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else {
        (false, s)
    };
    let parts: Vec<&str> = s.split(':').collect();
    let secs = if parts.len() >= 3 {
        let h: i64 = parts[0].parse().unwrap_or(0);
        let m: i64 = parts[1].parse().unwrap_or(0);
        let s: i64 = parts[2].parse().unwrap_or(0);
        h * 3600 + m * 60 + s
    } else if parts.len() == 2 {
        let h: i64 = parts[0].parse().unwrap_or(0);
        let m: i64 = parts[1].parse().unwrap_or(0);
        h * 3600 + m * 60
    } else {
        s.parse::<i64>().unwrap_or(0)
    };
    if neg {
        -secs
    } else {
        secs
    }
}

/// Parse timezone offset string ('+HH:MM', '-05:00', 'UTC', 'SYSTEM') to seconds from UTC.
/// MySQL AES key schedule: fold key bytes into 16-byte AES-128 key
fn mysql_aes_key(key: &[u8]) -> [u8; 16] {
    let mut result = [0u8; 16];
    for (i, &b) in key.iter().enumerate() {
        result[i % 16] ^= b;
    }
    result
}

/// AES-128-ECB encrypt with PKCS7 padding (MySQL default mode)
fn aes_ecb_encrypt(plaintext: &[u8], key: &[u8]) -> Vec<u8> {
    use aes::cipher::{BlockEncrypt, KeyInit};
    let aes_key = mysql_aes_key(key);
    let cipher = aes::Aes128::new(aes_key.as_ref().into());

    // PKCS7 padding
    let pad_len = 16 - (plaintext.len() % 16);
    let mut padded = plaintext.to_vec();
    padded.extend(std::iter::repeat_n(pad_len as u8, pad_len));

    let mut output = Vec::with_capacity(padded.len());
    for chunk in padded.chunks(16) {
        let mut block = aes::Block::clone_from_slice(chunk);
        cipher.encrypt_block(&mut block);
        output.extend_from_slice(&block);
    }
    output
}

/// AES-128-ECB decrypt with PKCS7 unpadding (MySQL default mode)
fn aes_ecb_decrypt(ciphertext: &[u8], key: &[u8]) -> Option<Vec<u8>> {
    use aes::cipher::{BlockDecrypt, KeyInit};
    if ciphertext.is_empty() || !ciphertext.len().is_multiple_of(16) {
        return None;
    }
    let aes_key = mysql_aes_key(key);
    let cipher = aes::Aes128::new(aes_key.as_ref().into());

    let mut output = Vec::with_capacity(ciphertext.len());
    for chunk in ciphertext.chunks(16) {
        let mut block = aes::Block::clone_from_slice(chunk);
        cipher.decrypt_block(&mut block);
        output.extend_from_slice(&block);
    }

    // Remove PKCS7 padding
    let pad_byte = *output.last()? as usize;
    if pad_byte == 0 || pad_byte > 16 {
        return None;
    }
    if output.len() < pad_byte {
        return None;
    }
    output.truncate(output.len() - pad_byte);
    Some(output)
}

/// Basic JSON Schema validation (Draft 4 subset).
/// Checks: type, properties, required, items, minimum, maximum, minLength, maxLength, enum.
/// Substitute outer-ref column references throughout a `ResolvedQuery` (`SELECT` or `UNION`)
/// with literal values from the given outer row.
pub(crate) fn substitute_outer_refs_in_query(
    query: &mut crate::planner::logical::ResolvedQuery,
    row: &super::row::Row,
) {
    match query {
        crate::planner::logical::ResolvedQuery::Select(select) => {
            substitute_outer_refs_in_select(select, row);
        }
        crate::planner::logical::ResolvedQuery::Union(u) => {
            substitute_outer_refs_in_query(&mut u.left, row);
            substitute_outer_refs_in_query(&mut u.right, row);
            for ob in &mut u.order_by {
                substitute_outer_refs(&mut ob.expr, row);
            }
        }
        crate::planner::logical::ResolvedQuery::RecursiveCte(r) => {
            substitute_outer_refs_in_query(&mut r.seed, row);
            substitute_outer_refs_in_query(&mut r.recursive, row);
        }
        crate::planner::logical::ResolvedQuery::CteWorkTable { .. } => {}
    }
}

/// Substitute outer-ref column references in a ResolvedSelect
/// with literal values from the given row.
pub(crate) fn substitute_outer_refs_in_select(
    select: &mut crate::planner::logical::ResolvedSelect,
    row: &super::row::Row,
) {
    for tbl in &mut select.from {
        if let Some(ref mut inner) = tbl.inner_query {
            substitute_outer_refs_in_query(inner, row);
        }
        if let Some(ref mut jt) = tbl.json_table {
            substitute_outer_refs(&mut jt.json_expr, row);
        }
    }
    for join in &mut select.joins {
        if let Some(ref mut inner) = join.table.inner_query {
            substitute_outer_refs_in_query(inner, row);
        }
        if let Some(ref mut jt) = join.table.json_table {
            substitute_outer_refs(&mut jt.json_expr, row);
        }
        if let Some(ref mut cond) = join.condition {
            substitute_outer_refs(cond, row);
        }
    }
    if let Some(ref mut filter) = select.filter {
        substitute_outer_refs(filter, row);
    }
    for g in &mut select.group_by {
        substitute_outer_refs(g, row);
    }
    if let Some(ref mut having) = select.having {
        substitute_outer_refs(having, row);
    }
    for ob in &mut select.order_by {
        substitute_outer_refs(&mut ob.expr, row);
    }
    for item in &mut select.columns {
        if let crate::planner::logical::ResolvedSelectItem::Expr { expr, .. } = item {
            substitute_outer_refs(expr, row);
        }
    }
}

/// Recursively replace outer-ref Column nodes with Literal values from the row
fn substitute_outer_refs(expr: &mut ResolvedExpr, row: &super::row::Row) {
    match expr {
        ResolvedExpr::Column(col) if col.is_outer_ref => {
            if let Ok(val) = row.get(col.index) {
                *expr = ResolvedExpr::Literal(datum_to_literal(val));
            }
        }
        ResolvedExpr::BinaryOp { left, right, .. } => {
            substitute_outer_refs(left, row);
            substitute_outer_refs(right, row);
        }
        ResolvedExpr::UnaryOp { expr: inner, .. }
        | ResolvedExpr::IsNull { expr: inner, .. }
        | ResolvedExpr::BooleanTest { expr: inner, .. }
        | ResolvedExpr::Cast { expr: inner, .. }
        | ResolvedExpr::Collate { expr: inner, .. } => substitute_outer_refs(inner, row),
        ResolvedExpr::Function { args, order_by, .. } => {
            for arg in args {
                substitute_outer_refs(arg, row);
            }
            for (ob, _) in order_by {
                substitute_outer_refs(ob, row);
            }
        }
        ResolvedExpr::InList { expr, list, .. } => {
            substitute_outer_refs(expr, row);
            for item in list {
                substitute_outer_refs(item, row);
            }
        }
        ResolvedExpr::Between {
            expr, low, high, ..
        } => {
            substitute_outer_refs(expr, row);
            substitute_outer_refs(low, row);
            substitute_outer_refs(high, row);
        }
        ResolvedExpr::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                substitute_outer_refs(op, row);
            }
            for c in conditions {
                substitute_outer_refs(c, row);
            }
            for r in results {
                substitute_outer_refs(r, row);
            }
            if let Some(e) = else_result {
                substitute_outer_refs(e, row);
            }
        }
        ResolvedExpr::ScalarSubquery { query, .. } | ResolvedExpr::ExistsSubquery { query, .. } => {
            substitute_outer_refs_in_query(query, row);
        }
        ResolvedExpr::InSubquery { expr, query, .. }
        | ResolvedExpr::QuantifiedSubquery { expr, query, .. } => {
            substitute_outer_refs(expr, row);
            substitute_outer_refs_in_query(query, row);
        }
        ResolvedExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for a in args {
                substitute_outer_refs(a, row);
            }
            for p in partition_by {
                substitute_outer_refs(p, row);
            }
            for (o, _) in order_by {
                substitute_outer_refs(o, row);
            }
        }
        _ => {}
    }
}

/// Convert a Datum to a Literal for substitution
pub fn datum_to_literal(datum: &Datum) -> Literal {
    match datum {
        Datum::Null => Literal::Null,
        Datum::Bool(b) => Literal::Boolean(*b),
        Datum::Int(i) => Literal::Integer(*i),
        Datum::UnsignedInt(u) => Literal::UnsignedInteger(*u),
        Datum::Float(f) => Literal::Float(*f),
        Datum::String(s) => Literal::String(s.clone()),
        Datum::Bytes(b) => Literal::Blob(b.clone()),
        Datum::Decimal { value, scale } => Literal::Decimal(*value, *scale),
        _ => Literal::String(datum.to_display_string()),
    }
}

#[derive(Debug, Default)]
struct XmlNode {
    tag: String,
    attrs: Vec<(String, String)>,
    children: Vec<XmlNode>,
    direct_text: String,
}

fn decode_xml_entities(s: &str) -> String {
    if !s.contains('&') {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp..];
        if let Some(semi) = after.find(';') {
            let entity = &after[1..semi];
            match entity {
                "lt" => out.push('<'),
                "gt" => out.push('>'),
                "amp" => out.push('&'),
                "quot" => out.push('"'),
                "apos" => out.push('\''),
                _ => out.push_str(&after[..=semi]),
            }
            rest = &after[semi + 1..];
        } else {
            out.push_str(after);
            break;
        }
    }
    out.push_str(rest);
    out
}

fn parse_xml_attributes(raw: &str) -> Vec<(String, String)> {
    let mut attrs = Vec::new();
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let name_start = i;
        while i < bytes.len()
            && !bytes[i].is_ascii_whitespace()
            && bytes[i] != b'='
            && bytes[i] != b'/'
            && bytes[i] != b'>'
        {
            i += 1;
        }
        if i == name_start {
            if i < bytes.len() {
                i += 1;
            }
            continue;
        }
        let name = raw[name_start..i].to_string();
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            continue;
        }
        i += 1; // skip '='
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let quote = bytes[i];
        if quote == b'"' || quote == b'\'' {
            i += 1;
            let val_start = i;
            while i < bytes.len() && bytes[i] != quote {
                i += 1;
            }
            let val = decode_xml_entities(&raw[val_start..i]);
            if i < bytes.len() {
                i += 1;
            }
            attrs.push((name, val));
        } else {
            let val_start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            attrs.push((name, decode_xml_entities(&raw[val_start..i])));
        }
    }
    attrs
}

fn parse_xml_fragment(xml: &str) -> XmlNode {
    let mut stack: Vec<XmlNode> = vec![XmlNode::default()];
    let mut pos = 0usize;
    while pos < xml.len() {
        let rest = &xml[pos..];
        let Some(lt_rel) = rest.find('<') else {
            if let Some(top) = stack.last_mut() {
                top.direct_text.push_str(&decode_xml_entities(rest));
            }
            break;
        };
        if lt_rel > 0 {
            if let Some(top) = stack.last_mut() {
                top.direct_text
                    .push_str(&decode_xml_entities(&rest[..lt_rel]));
            }
        }
        let tag_start = pos + lt_rel;
        let after_lt = &xml[tag_start + 1..];

        // XML comment: <!-- ... -->
        if let Some(comment_body) = after_lt.strip_prefix("!--") {
            if let Some(end) = comment_body.find("-->") {
                pos = tag_start + 4 + end + 3;
                continue;
            }
            break;
        }
        // CDATA section: <![CDATA[ ... ]]>
        if let Some(cdata_body) = after_lt.strip_prefix("![CDATA[") {
            if let Some(end) = cdata_body.find("]]>") {
                if let Some(top) = stack.last_mut() {
                    top.direct_text.push_str(&cdata_body[..end]);
                }
                pos = tag_start + 9 + end + 3;
                continue;
            }
            break;
        }
        // Processing instruction `<?...?>` or declaration `<!...>`
        if after_lt.starts_with('?') {
            if let Some(end) = after_lt.find("?>") {
                pos = tag_start + 1 + end + 2;
                continue;
            }
            break;
        }
        if after_lt.starts_with('!') {
            if let Some(end) = after_lt.find('>') {
                pos = tag_start + 1 + end + 1;
                continue;
            }
            break;
        }

        // Find the closing '>' while respecting quoted attribute values.
        let mut gt_rel = None;
        let mut quote: Option<u8> = None;
        for (i, b) in after_lt.bytes().enumerate() {
            match quote {
                Some(q) if b == q => quote = None,
                Some(_) => {}
                None if b == b'"' || b == b'\'' => quote = Some(b),
                None if b == b'>' => {
                    gt_rel = Some(i);
                    break;
                }
                None => {}
            }
        }
        let Some(gt) = gt_rel else {
            break;
        };
        let inside = after_lt[..gt].trim();
        pos = tag_start + 1 + gt + 1;

        if let Some(close_name) = inside.strip_prefix('/') {
            let close_tag = close_name.trim();
            if let Some(match_idx) = stack
                .iter()
                .enumerate()
                .skip(1)
                .rev()
                .find(|(_, n)| n.tag == close_tag)
                .map(|(i, _)| i)
            {
                while stack.len() > match_idx {
                    let finished = stack.pop().unwrap();
                    if let Some(parent) = stack.last_mut() {
                        parent.children.push(finished);
                    }
                }
            }
            continue;
        }

        let (self_closing, body) = if let Some(stripped) = inside.strip_suffix('/') {
            (true, stripped.trim_end())
        } else {
            (false, inside)
        };
        let name_end = body
            .find(|c: char| c.is_ascii_whitespace())
            .unwrap_or(body.len());
        let tag_name = &body[..name_end];
        if tag_name.is_empty() {
            continue;
        }
        let attrs = parse_xml_attributes(&body[name_end..]);
        let node = XmlNode {
            tag: tag_name.to_string(),
            attrs,
            children: Vec::new(),
            direct_text: String::new(),
        };
        if self_closing {
            if let Some(parent) = stack.last_mut() {
                parent.children.push(node);
            }
        } else {
            stack.push(node);
        }
    }
    while stack.len() > 1 {
        let finished = stack.pop().unwrap();
        if let Some(parent) = stack.last_mut() {
            parent.children.push(finished);
        }
    }
    stack.pop().unwrap_or_default()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum XPathAxis {
    Child,
    Descendant,
}

#[derive(Debug, Clone)]
enum XPathTarget {
    Tag(String),
    Wildcard,
    Attr(String),
}

#[derive(Debug, Clone)]
struct XPathStep {
    axis: XPathAxis,
    target: XPathTarget,
    /// Optional 1-based positional predicate (`[1]`, `[2]`, ...).
    position: Option<usize>,
}

fn is_valid_xml_name(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    let first_ok = first.is_alphabetic() || first == '_' || first == ':';
    first_ok && chars.all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.' | ':'))
}

fn parse_xpath(xpath: &str) -> ExecutorResult<Vec<XPathStep>> {
    let err = || ExecutorError::mysql(1105, "HY000", format!("XPATH syntax error: '{xpath}'"));
    let s = xpath.trim();
    if s.is_empty() {
        return Err(err());
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut steps = Vec::new();
    while i < bytes.len() {
        let axis = if bytes[i] == b'/' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                i += 2;
                XPathAxis::Descendant
            } else {
                i += 1;
                XPathAxis::Child
            }
        } else if steps.is_empty() {
            XPathAxis::Child
        } else {
            return Err(err());
        };
        if i >= bytes.len() || bytes[i] == b'/' {
            return Err(err());
        }
        let step_start = i;
        while i < bytes.len() && bytes[i] != b'/' {
            i += 1;
        }
        let raw_step = &s[step_start..i];
        let (name_part, position) = if let Some(lbrack) = raw_step.find('[') {
            if !raw_step.ends_with(']') {
                return Err(err());
            }
            let pred = raw_step[lbrack + 1..raw_step.len() - 1].trim();
            let pos: usize = pred.parse().map_err(|_| err())?;
            if pos == 0 {
                return Err(err());
            }
            (&raw_step[..lbrack], Some(pos))
        } else {
            (raw_step, None)
        };
        let target = if name_part == "*" {
            XPathTarget::Wildcard
        } else if let Some(attr) = name_part.strip_prefix('@') {
            if !is_valid_xml_name(attr) || position.is_some() || i < bytes.len() {
                return Err(err());
            }
            XPathTarget::Attr(attr.to_string())
        } else if is_valid_xml_name(name_part) {
            XPathTarget::Tag(name_part.to_string())
        } else {
            return Err(err());
        };
        steps.push(XPathStep {
            axis,
            target,
            position,
        });
    }
    if steps.is_empty() {
        return Err(err());
    }
    Ok(steps)
}

fn collect_xml_descendants_or_self<'a>(node: &'a XmlNode, out: &mut Vec<&'a XmlNode>) {
    out.push(node);
    for child in &node.children {
        collect_xml_descendants_or_self(child, out);
    }
}

fn extract_xml_value(xml: &str, xpath: &str) -> ExecutorResult<String> {
    let steps = parse_xpath(xpath)?;
    let root = parse_xml_fragment(xml);
    let mut current: Vec<&XmlNode> = vec![&root];
    let mut matched_attrs: Option<Vec<&str>> = None;

    for step in &steps {
        let mut parents: Vec<&XmlNode> = Vec::new();
        match step.axis {
            XPathAxis::Child => parents.extend(current.iter().copied()),
            XPathAxis::Descendant => {
                let mut seen: std::collections::HashSet<*const XmlNode> =
                    std::collections::HashSet::new();
                for &node in &current {
                    let mut desc = Vec::new();
                    collect_xml_descendants_or_self(node, &mut desc);
                    for d in desc {
                        if seen.insert(d as *const XmlNode) {
                            parents.push(d);
                        }
                    }
                }
            }
        }
        match &step.target {
            XPathTarget::Attr(attr_name) => {
                let mut vals = Vec::new();
                for parent in parents {
                    for (k, v) in &parent.attrs {
                        if k == attr_name {
                            vals.push(v.as_str());
                        }
                    }
                }
                matched_attrs = Some(vals);
                break;
            }
            XPathTarget::Tag(tag_name) => {
                let mut next = Vec::new();
                let mut seen: std::collections::HashSet<*const XmlNode> =
                    std::collections::HashSet::new();
                for parent in parents {
                    let mut matched_children =
                        parent.children.iter().filter(|c| c.tag == *tag_name);
                    if let Some(pos) = step.position {
                        if let Some(child) = matched_children.nth(pos - 1) {
                            if seen.insert(child as *const XmlNode) {
                                next.push(child);
                            }
                        }
                    } else {
                        for child in matched_children {
                            if seen.insert(child as *const XmlNode) {
                                next.push(child);
                            }
                        }
                    }
                }
                current = next;
            }
            XPathTarget::Wildcard => {
                let mut next = Vec::new();
                let mut seen: std::collections::HashSet<*const XmlNode> =
                    std::collections::HashSet::new();
                for parent in parents {
                    if let Some(pos) = step.position {
                        if let Some(child) = parent.children.get(pos - 1) {
                            if seen.insert(child as *const XmlNode) {
                                next.push(child);
                            }
                        }
                    } else {
                        for child in &parent.children {
                            if seen.insert(child as *const XmlNode) {
                                next.push(child);
                            }
                        }
                    }
                }
                current = next;
            }
        }
    }

    if let Some(attr_vals) = matched_attrs {
        return Ok(attr_vals.join(" "));
    }
    let texts: Vec<&str> = current
        .iter()
        .map(|n| n.direct_text.as_str())
        .filter(|t| !t.is_empty())
        .collect();
    Ok(texts.join(" "))
}

fn mysql_soundex(s: &str) -> String {
    fn code(c: char) -> u8 {
        match c.to_ascii_uppercase() {
            'B' | 'F' | 'P' | 'V' => b'1',
            'C' | 'G' | 'J' | 'K' | 'Q' | 'S' | 'X' | 'Z' => b'2',
            'D' | 'T' => b'3',
            'L' => b'4',
            'M' | 'N' => b'5',
            'R' => b'6',
            _ => 0,
        }
    }
    let mut chars = s.chars().skip_while(|c| !c.is_alphabetic());
    let Some(first) = chars.next() else {
        return String::new();
    };
    let mut out = String::new();
    out.push(first.to_ascii_uppercase());
    let mut last_code = code(first);
    for ch in chars {
        if !ch.is_alphabetic() {
            continue;
        }
        let c = code(ch);
        if c != 0 && c != last_code {
            out.push(c as char);
        }
        if c != 0 {
            last_code = c;
        }
    }
    while out.len() < 4 {
        out.push('0');
    }
    out
}

fn tz_offset_seconds(tz: &str) -> Option<i64> {
    let tz = tz.trim();
    match tz.to_uppercase().as_str() {
        "UTC" | "+00:00" | "GMT" => return Some(0),
        "SYSTEM" => return Some(0), // Treat SYSTEM as UTC for simplicity
        _ => {}
    }
    // Parse +HH:MM or -HH:MM
    if tz.len() >= 5 && (tz.starts_with('+') || tz.starts_with('-')) {
        let sign: i64 = if tz.starts_with('-') { -1 } else { 1 };
        let parts: Vec<&str> = tz[1..].split(':').collect();
        if parts.len() == 2 {
            let hours: i64 = parts[0].parse().ok()?;
            let mins: i64 = parts[1].parse().ok()?;
            return Some(sign * (hours * 3600 + mins * 60));
        }
    }
    None
}

fn radix_string(val: i64, radix: u32) -> String {
    if radix == 10 {
        return val.to_string();
    }
    let negative = val < 0;
    let mut n = if negative {
        (val as i128).unsigned_abs()
    } else {
        val as u128
    };
    if n == 0 {
        return "0".to_string();
    }
    let digits = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let mut result = Vec::new();
    while n > 0 {
        result.push(digits[(n % radix as u128) as usize]);
        n /= radix as u128;
    }
    if negative {
        result.push(b'-');
    }
    result.reverse();
    String::from_utf8(result).unwrap_or_default()
}

/// Simple CRC32 (IEEE) computation
fn crc32_compute(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
        }
    }
    !crc
}

/// Result of `eval_date_add_sub`, distinguishing invalid input from arithmetic
/// or year-range (`0..=9999`) overflow so callers can emit MySQL warning 1441.
enum DateAddResult {
    Value(String),
    Overflow,
    Invalid,
}

fn add_seconds_preserving_micros(parts: &DateTimeParts, delta_secs: i64) -> Option<DateTimeParts> {
    let total_secs = parts.to_unix_seconds().checked_add(delta_secs)?;
    let days = total_secs.div_euclid(86400);
    // Guard against i64 overflow inside `days_from_epoch_to_ymd` (year 0..=9999
    // spans days [-719528, 2932896]).
    if !(-719_528..=2_932_896).contains(&days) {
        return None;
    }
    let mut r = total_seconds_to_datetime(total_secs);
    if !(0..=9999).contains(&r.year) {
        return None;
    }
    r.microsecond = parts.microsecond;
    Some(r)
}

/// Evaluate DATE_ADD/DATE_SUB with an interval string like "1 DAY".
/// Split a compound MySQL interval value string (e.g. `"-1 02:03:04.5"`)
/// into `(is_negative, numeric_parts)`.
fn parse_compound_interval_parts(s: &str) -> Option<(bool, Vec<i64>)> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (neg, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r.trim_start())
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r.trim_start())
    } else {
        (false, trimmed)
    };
    let mut parts = Vec::new();
    let mut cur = String::new();
    for ch in rest.chars() {
        if ch.is_ascii_digit() {
            cur.push(ch);
        } else if !cur.is_empty() {
            parts.push(cur.parse::<i64>().ok()?);
            cur.clear();
        }
    }
    if !cur.is_empty() {
        parts.push(cur.parse::<i64>().ok()?);
    }
    if parts.is_empty() {
        None
    } else {
        Some((neg, parts))
    }
}

fn eval_date_add_sub(date_str: &str, interval_str: &str, is_sub: bool) -> DateAddResult {
    let Some(parts) = parse_to_parts(date_str) else {
        return DateAddResult::Invalid;
    };
    let has_time = date_str.contains(' ') || (date_str.contains(':') && date_str.contains('-'));

    // Parse interval: "<value> <UNIT>" e.g. "1 DAY", "'1 1:1:1' DAY_SECOND", "-2 YEAR",
    // or a bare day count for 2-argument ADDDATE(date, days) / SUBDATE(date, days)
    // (MySQL parses the leading integer prefix as days, e.g. '1' or '1 01:01:01' -> 1).
    let interval_str = interval_str.trim();
    let (amount_str, unit_upper) = match interval_str.rsplit_once(' ') {
        Some((amt, unit)) if unit.bytes().all(|b| b.is_ascii_alphabetic() || b == b'_') => {
            (amt, unit.to_uppercase())
        }
        _ => {
            let lead_len = interval_str
                .bytes()
                .enumerate()
                .take_while(|&(i, b)| b.is_ascii_digit() || (i == 0 && matches!(b, b'+' | b'-')))
                .count();
            if lead_len == 0 {
                return DateAddResult::Invalid;
            }
            (&interval_str[..lead_len], "DAY".to_string())
        }
    };

    let finish_opt = |res: Option<String>| match res {
        Some(s) => DateAddResult::Value(s),
        None => DateAddResult::Overflow,
    };

    // Compound MySQL interval units (right-aligned components per MySQL spec).
    if unit_upper.contains('_') {
        let Some((val_neg, nums)) = parse_compound_interval_parts(amount_str) else {
            return DateAddResult::Overflow;
        };
        let sign: i64 = if val_neg ^ is_sub { -1 } else { 1 };
        let get_rev = |from_end: usize| -> i64 {
            if from_end < nums.len() {
                nums[nums.len() - 1 - from_end]
            } else {
                0
            }
        };
        let checked_secs = |days: i64, hours: i64, mins: i64, secs: i64| -> Option<i64> {
            let s_d = days.checked_mul(86_400)?;
            let s_h = hours.checked_mul(3_600)?;
            let s_m = mins.checked_mul(60)?;
            let total = s_d.checked_add(s_h)?.checked_add(s_m)?.checked_add(secs)?;
            total.checked_mul(sign)
        };
        let scale_micros = |raw_str: &str, raw_val: i64| -> i64 {
            // Fractional microseconds right-padded to 6 digits if separated by '.'
            if let Some((_, frac)) = raw_str.rsplit_once('.') {
                let digits: String = frac.chars().take_while(|c| c.is_ascii_digit()).collect();
                if !digits.is_empty() {
                    let mut padded = digits;
                    while padded.len() < 6 {
                        padded.push('0');
                    }
                    padded.truncate(6);
                    if let Ok(v) = padded.parse::<i64>() {
                        return v;
                    }
                }
            }
            raw_val
        };
        let add_secs_and_micros = |days: i64, hours: i64, mins: i64, secs: i64| -> Option<String> {
            let us = scale_micros(amount_str.trim(), get_rev(0));
            let base_secs = checked_secs(days, hours, mins, secs)?;
            let signed_us = sign.checked_mul(us)?;
            let total_us = (parts.microsecond as i64).checked_add(signed_us)?;
            let extra_secs = total_us.div_euclid(1_000_000);
            let delta_secs = base_secs.checked_add(extra_secs)?;
            let mut result = add_seconds_preserving_micros(&parts, delta_secs)?;
            result.microsecond = total_us.rem_euclid(1_000_000) as u32;
            Some(result.format_with_time(true))
        };
        return match unit_upper.as_str() {
            "YEAR_MONTH" => finish_opt((|| {
                let months = get_rev(0);
                let years = get_rev(1);
                let delta_months = years
                    .checked_mul(12)?
                    .checked_add(months)?
                    .checked_mul(sign)?;
                let base_months = parts
                    .year
                    .checked_mul(12)?
                    .checked_add(parts.month as i64 - 1)?;
                let total_months = base_months.checked_add(delta_months)?;
                let new_year = total_months.div_euclid(12);
                if !(0..=9999).contains(&new_year) {
                    return None;
                }
                let new_month = (total_months.rem_euclid(12) + 1) as u32;
                let new_day = parts.day.min(days_in_month(new_year, new_month));
                let result = DateTimeParts {
                    year: new_year,
                    month: new_month,
                    day: new_day,
                    microsecond: parts.microsecond,
                    ..parts
                };
                Some(result.format_with_time(has_time))
            })()),
            "DAY_HOUR" => finish_opt(
                checked_secs(get_rev(1), get_rev(0), 0, 0)
                    .and_then(|secs| add_seconds_preserving_micros(&parts, secs))
                    .map(|r| r.format_with_time(true)),
            ),
            "DAY_MINUTE" => finish_opt(
                checked_secs(get_rev(2), get_rev(1), get_rev(0), 0)
                    .and_then(|secs| add_seconds_preserving_micros(&parts, secs))
                    .map(|r| r.format_with_time(true)),
            ),
            "DAY_SECOND" => finish_opt(
                checked_secs(get_rev(3), get_rev(2), get_rev(1), get_rev(0))
                    .and_then(|secs| add_seconds_preserving_micros(&parts, secs))
                    .map(|r| r.format_with_time(true)),
            ),
            "HOUR_MINUTE" => finish_opt(
                checked_secs(0, get_rev(1), get_rev(0), 0)
                    .and_then(|secs| add_seconds_preserving_micros(&parts, secs))
                    .map(|r| r.format_with_time(true)),
            ),
            "HOUR_SECOND" => finish_opt(
                checked_secs(0, get_rev(2), get_rev(1), get_rev(0))
                    .and_then(|secs| add_seconds_preserving_micros(&parts, secs))
                    .map(|r| r.format_with_time(true)),
            ),
            "MINUTE_SECOND" => finish_opt(
                checked_secs(0, 0, get_rev(1), get_rev(0))
                    .and_then(|secs| add_seconds_preserving_micros(&parts, secs))
                    .map(|r| r.format_with_time(true)),
            ),
            "DAY_MICROSECOND" => finish_opt(add_secs_and_micros(
                get_rev(4),
                get_rev(3),
                get_rev(2),
                get_rev(1),
            )),
            "HOUR_MICROSECOND" => {
                finish_opt(add_secs_and_micros(0, get_rev(3), get_rev(2), get_rev(1)))
            }
            "MINUTE_MICROSECOND" => finish_opt(add_secs_and_micros(0, 0, get_rev(2), get_rev(1))),
            "SECOND_MICROSECOND" => finish_opt(add_secs_and_micros(0, 0, 0, get_rev(1))),
            _ => DateAddResult::Invalid,
        };
    }

    let Ok(raw_amount) = amount_str.trim().parse::<i64>() else {
        return DateAddResult::Invalid;
    };
    let Some(amount) = (if is_sub {
        raw_amount.checked_neg()
    } else {
        Some(raw_amount)
    }) else {
        return DateAddResult::Overflow;
    };

    match unit_upper.as_str() {
        "SECOND" | "SECONDS" => finish_opt(
            add_seconds_preserving_micros(&parts, amount).map(|r| r.format_with_time(true)),
        ),
        "MINUTE" | "MINUTES" => finish_opt(
            amount
                .checked_mul(60)
                .and_then(|secs| add_seconds_preserving_micros(&parts, secs))
                .map(|r| r.format_with_time(true)),
        ),
        "HOUR" | "HOURS" => finish_opt(
            amount
                .checked_mul(3600)
                .and_then(|secs| add_seconds_preserving_micros(&parts, secs))
                .map(|r| r.format_with_time(true)),
        ),
        "DAY" | "DAYS" => finish_opt((|| {
            let epoch_days =
                ymd_to_days_from_epoch(parts.year, parts.month, parts.day).checked_add(amount)?;
            if !(-719_528..=2_932_896).contains(&epoch_days) {
                return None;
            }
            let (y, m, d) = days_from_epoch_to_ymd(epoch_days);
            if !(0..=9999).contains(&y) {
                return None;
            }
            let result = DateTimeParts {
                year: y,
                month: m,
                day: d,
                microsecond: parts.microsecond,
                ..parts
            };
            Some(result.format_with_time(has_time))
        })()),
        "WEEK" | "WEEKS" => finish_opt((|| {
            let delta_days = amount.checked_mul(7)?;
            let epoch_days = ymd_to_days_from_epoch(parts.year, parts.month, parts.day)
                .checked_add(delta_days)?;
            if !(-719_528..=2_932_896).contains(&epoch_days) {
                return None;
            }
            let (y, m, d) = days_from_epoch_to_ymd(epoch_days);
            if !(0..=9999).contains(&y) {
                return None;
            }
            let result = DateTimeParts {
                year: y,
                month: m,
                day: d,
                microsecond: parts.microsecond,
                ..parts
            };
            Some(result.format_with_time(has_time))
        })()),
        "MONTH" | "MONTHS" => finish_opt((|| {
            let base_months = parts
                .year
                .checked_mul(12)?
                .checked_add(parts.month as i64 - 1)?;
            let total_months = base_months.checked_add(amount)?;
            let new_year = total_months.div_euclid(12);
            if !(0..=9999).contains(&new_year) {
                return None;
            }
            let new_month = (total_months.rem_euclid(12) + 1) as u32;
            let max_day = days_in_month(new_year, new_month);
            let new_day = parts.day.min(max_day);
            let result = DateTimeParts {
                year: new_year,
                month: new_month,
                day: new_day,
                microsecond: parts.microsecond,
                ..parts
            };
            Some(result.format_with_time(has_time))
        })()),
        "QUARTER" => finish_opt((|| {
            let delta_months = amount.checked_mul(3)?;
            let base_months = parts
                .year
                .checked_mul(12)?
                .checked_add(parts.month as i64 - 1)?;
            let total_months = base_months.checked_add(delta_months)?;
            let new_year = total_months.div_euclid(12);
            if !(0..=9999).contains(&new_year) {
                return None;
            }
            let new_month = (total_months.rem_euclid(12) + 1) as u32;
            let max_day = days_in_month(new_year, new_month);
            let new_day = parts.day.min(max_day);
            let result = DateTimeParts {
                year: new_year,
                month: new_month,
                day: new_day,
                microsecond: parts.microsecond,
                ..parts
            };
            Some(result.format_with_time(has_time))
        })()),
        "YEAR" | "YEARS" => finish_opt((|| {
            let new_year = parts.year.checked_add(amount)?;
            if !(0..=9999).contains(&new_year) {
                return None;
            }
            let max_day = days_in_month(new_year, parts.month);
            let new_day = parts.day.min(max_day);
            let result = DateTimeParts {
                year: new_year,
                day: new_day,
                microsecond: parts.microsecond,
                ..parts
            };
            Some(result.format_with_time(has_time))
        })()),
        "MICROSECOND" | "MICROSECONDS" => finish_opt((|| {
            let total_us = (parts.microsecond as i64).checked_add(amount)?;
            let extra_secs = total_us.div_euclid(1_000_000);
            let new_us = total_us.rem_euclid(1_000_000) as u32;
            let mut result = add_seconds_preserving_micros(&parts, extra_secs)?;
            result.microsecond = new_us;
            Some(result.format_with_time(true))
        })()),
        _ => DateAddResult::Invalid,
    }
}

/// Convert total seconds since epoch back to DateTimeParts
fn total_seconds_to_datetime(total_secs: i64) -> DateTimeParts {
    let days = total_secs.div_euclid(86400);
    let remainder = total_secs.rem_euclid(86400);
    let (y, m, d) = days_from_epoch_to_ymd(days);
    let hour = (remainder / 3600) as u32;
    let minute = ((remainder % 3600) / 60) as u32;
    let second = (remainder % 60) as u32;
    DateTimeParts {
        year: y,
        month: m,
        day: d,
        hour,
        minute,
        second,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::executor::row::Row;
    use crate::planner::logical::BooleanTestType;
    use crate::planner::logical::{Literal, ResolvedColumn};
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn empty_vars() -> UserVariables {
        Arc::new(RwLock::new(HashMap::new()))
    }

    /// Test helper: compile and evaluate with empty user variables
    fn eval(expr: &ResolvedExpr, row: &Row) -> ExecutorResult<Datum> {
        evaluate_with(expr, row, &empty_vars())
    }

    fn evaluate_with(
        expr: &ResolvedExpr,
        row: &Row,
        vars: &UserVariables,
    ) -> ExecutorResult<Datum> {
        let compiled = crate::executor::exec_expr::ExecExpr::compile(expr);
        let ctx = crate::executor::exec_expr::EvalCtx::new(row, &[], vars);
        crate::executor::exec_expr::evaluate(&compiled, &ctx)
    }

    fn make_row() -> Row {
        Row::new(vec![
            Datum::Int(42),
            Datum::String("hello".to_string()),
            Datum::Float(2.5),
            Datum::Null,
        ])
    }

    fn col_expr(index: usize) -> ResolvedExpr {
        ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: format!("c{}", index),
            index,
            data_type: DataType::Int,
            nullable: true,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        })
    }

    #[test]
    fn test_eval_column() {
        let row = make_row();
        let result = eval(&col_expr(0), &row).unwrap();
        assert!(matches!(result, Datum::Int(42)));
    }

    #[test]
    fn test_eval_literal() {
        let row = make_row();
        let expr = ResolvedExpr::Literal(Literal::Integer(100));
        let result = eval(&expr, &row).unwrap();
        assert!(matches!(result, Datum::Int(100)));
    }

    #[test]
    fn test_eval_add() {
        let row = make_row();
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(col_expr(0)),
            op: BinaryOp::Add,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(8))),
            result_type: DataType::BigInt,
        };
        let result = eval(&expr, &row).unwrap();
        assert!(matches!(result, Datum::Int(50)));
    }

    #[test]
    fn test_eval_comparison() {
        let row = make_row();
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(col_expr(0)),
            op: BinaryOp::Gt,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(40))),
            result_type: DataType::Boolean,
        };
        let result = eval(&expr, &row).unwrap();
        assert!(matches!(result, Datum::Bool(true)));
    }

    #[test]
    fn test_eval_null_propagation() {
        let row = make_row();
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(col_expr(3)), // NULL column
            op: BinaryOp::Add,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            result_type: DataType::BigInt,
        };
        let result = eval(&expr, &row).unwrap();
        assert!(result.is_null());
    }

    #[test]
    fn test_eval_and_three_valued() {
        let row = make_row();

        // false AND null = false
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Literal(Literal::Boolean(false))),
            op: BinaryOp::And,
            right: Box::new(col_expr(3)), // NULL
            result_type: DataType::Boolean,
        };
        let result = eval(&expr, &row).unwrap();
        assert!(matches!(result, Datum::Bool(false)));
    }

    #[test]
    fn test_eval_is_null() {
        let row = make_row();
        let expr = ResolvedExpr::IsNull {
            expr: Box::new(col_expr(3)),
            negated: false,
        };
        let result = eval(&expr, &row).unwrap();
        assert!(matches!(result, Datum::Bool(true)));
    }

    #[test]
    fn test_eval_between() {
        let row = make_row();
        let expr = ResolvedExpr::Between {
            expr: Box::new(col_expr(0)),
            low: Box::new(ResolvedExpr::Literal(Literal::Integer(40))),
            high: Box::new(ResolvedExpr::Literal(Literal::Integer(50))),
            negated: false,
        };
        let result = eval(&expr, &row).unwrap();
        assert!(matches!(result, Datum::Bool(true)));
    }

    #[test]
    fn test_eval_function_upper() {
        let row = make_row();
        let expr = ResolvedExpr::Function {
            name: "UPPER".to_string(),
            args: vec![col_expr(1)],
            distinct: false,
            result_type: DataType::Text,
            separator: None,
            order_by: Vec::new(),
        };
        let result = eval(&expr, &row).unwrap();
        assert_eq!(result.as_str(), Some("HELLO"));
    }

    #[test]
    fn test_eval_mod_by_zero_returns_null() {
        let row = make_row();
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(col_expr(0)),
            op: BinaryOp::Mod,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(0))),
            result_type: DataType::BigInt,
        };
        let result = eval(&expr, &row).unwrap();
        assert!(result.is_null());
    }

    #[test]
    fn test_eval_if_true() {
        let row = make_row();
        let expr = ResolvedExpr::Function {
            name: "IF".to_string(),
            args: vec![
                ResolvedExpr::Literal(Literal::Integer(1)),
                ResolvedExpr::Literal(Literal::String("yes".to_string())),
                ResolvedExpr::Literal(Literal::String("no".to_string())),
            ],
            distinct: false,
            result_type: DataType::Text,
            separator: None,
            order_by: Vec::new(),
        };
        let result = eval(&expr, &row).unwrap();
        assert_eq!(result.as_str(), Some("yes"));
    }

    #[test]
    fn test_eval_if_false() {
        let row = make_row();
        let expr = ResolvedExpr::Function {
            name: "IF".to_string(),
            args: vec![
                ResolvedExpr::Literal(Literal::Integer(0)),
                ResolvedExpr::Literal(Literal::String("yes".to_string())),
                ResolvedExpr::Literal(Literal::String("no".to_string())),
            ],
            distinct: false,
            result_type: DataType::Text,
            separator: None,
            order_by: Vec::new(),
        };
        let result = eval(&expr, &row).unwrap();
        assert_eq!(result.as_str(), Some("no"));
    }

    #[test]
    fn test_eval_if_null_condition() {
        let row = make_row();
        let expr = ResolvedExpr::Function {
            name: "IF".to_string(),
            args: vec![
                ResolvedExpr::Literal(Literal::Null),
                ResolvedExpr::Literal(Literal::String("yes".to_string())),
                ResolvedExpr::Literal(Literal::String("no".to_string())),
            ],
            distinct: false,
            result_type: DataType::Text,
            separator: None,
            order_by: Vec::new(),
        };
        let result = eval(&expr, &row).unwrap();
        assert_eq!(result.as_str(), Some("no"));
    }

    #[test]
    fn test_eval_isnull() {
        let row = make_row();
        // ISNULL(NULL) = 1
        let expr = ResolvedExpr::Function {
            name: "ISNULL".to_string(),
            args: vec![ResolvedExpr::Literal(Literal::Null)],
            distinct: false,
            result_type: DataType::BigInt,
            separator: None,
            order_by: Vec::new(),
        };
        assert_eq!(eval(&expr, &row).unwrap().as_int(), Some(1));

        // ISNULL(42) = 0
        let expr = ResolvedExpr::Function {
            name: "ISNULL".to_string(),
            args: vec![ResolvedExpr::Literal(Literal::Integer(42))],
            distinct: false,
            result_type: DataType::BigInt,
            separator: None,
            order_by: Vec::new(),
        };
        assert_eq!(eval(&expr, &row).unwrap().as_int(), Some(0));
    }

    #[test]
    fn test_eval_ifnull() {
        let row = make_row();
        // IFNULL(NULL, 2) = 2
        let expr = ResolvedExpr::Function {
            name: "IFNULL".to_string(),
            args: vec![
                ResolvedExpr::Literal(Literal::Null),
                ResolvedExpr::Literal(Literal::Integer(2)),
            ],
            distinct: false,
            result_type: DataType::BigInt,
            separator: None,
            order_by: Vec::new(),
        };
        assert_eq!(eval(&expr, &row).unwrap().as_int(), Some(2));

        // IFNULL(1, 2) = 1
        let expr = ResolvedExpr::Function {
            name: "IFNULL".to_string(),
            args: vec![
                ResolvedExpr::Literal(Literal::Integer(1)),
                ResolvedExpr::Literal(Literal::Integer(2)),
            ],
            distinct: false,
            result_type: DataType::BigInt,
            separator: None,
            order_by: Vec::new(),
        };
        assert_eq!(eval(&expr, &row).unwrap().as_int(), Some(1));
    }

    #[test]
    fn test_eval_div_by_zero_returns_null() {
        let row = make_row();
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(col_expr(0)),
            op: BinaryOp::Div,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(0))),
            result_type: DataType::BigInt,
        };
        let result = eval(&expr, &row).unwrap();
        assert!(result.is_null());
    }

    #[test]
    fn test_eval_boolean_test_is_true() {
        let row = make_row();
        // 1 IS TRUE = true
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            test: BooleanTestType::IsTrue,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(true));

        // 0 IS TRUE = false
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Integer(0))),
            test: BooleanTestType::IsTrue,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(false));

        // NULL IS TRUE = false
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Null)),
            test: BooleanTestType::IsTrue,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(false));
    }

    #[test]
    fn test_eval_boolean_test_is_false() {
        let row = make_row();
        // 0 IS FALSE = true
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Integer(0))),
            test: BooleanTestType::IsFalse,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(true));

        // NULL IS FALSE = false (NULL is unknown, not false)
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Null)),
            test: BooleanTestType::IsFalse,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(false));
    }

    #[test]
    fn test_eval_boolean_test_is_unknown() {
        let row = make_row();
        // NULL IS UNKNOWN = true
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Null)),
            test: BooleanTestType::IsUnknown,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(true));

        // 1 IS UNKNOWN = false
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            test: BooleanTestType::IsUnknown,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(false));
    }

    #[test]
    fn test_eval_boolean_test_negated() {
        let row = make_row();
        // 1 IS NOT TRUE = false
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            test: BooleanTestType::IsNotTrue,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(false));

        // NULL IS NOT TRUE = true
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Null)),
            test: BooleanTestType::IsNotTrue,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(true));

        // NULL IS NOT UNKNOWN = false
        let expr = ResolvedExpr::BooleanTest {
            expr: Box::new(ResolvedExpr::Literal(Literal::Null)),
            test: BooleanTestType::IsNotUnknown,
        };
        assert_eq!(eval(&expr, &row).unwrap(), Datum::Bool(false));
    }

    #[test]
    fn test_eval_bitwise_or() {
        let row = make_row();
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Literal(Literal::Integer(5))),
            op: BinaryOp::BitwiseOr,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(3))),
            result_type: DataType::BigInt,
        };
        assert_eq!(eval(&expr, &row).unwrap().as_int(), Some(7));
    }

    #[test]
    fn test_eval_bitwise_and() {
        let row = make_row();
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Literal(Literal::Integer(5))),
            op: BinaryOp::BitwiseAnd,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(3))),
            result_type: DataType::BigInt,
        };
        assert_eq!(eval(&expr, &row).unwrap().as_int(), Some(1));
    }

    #[test]
    fn test_eval_bitwise_xor() {
        let row = make_row();
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Literal(Literal::Integer(5))),
            op: BinaryOp::BitwiseXor,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(3))),
            result_type: DataType::BigInt,
        };
        assert_eq!(eval(&expr, &row).unwrap().as_int(), Some(6));
    }

    #[test]
    fn test_eval_bitwise_null_propagation() {
        let row = make_row();
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Literal(Literal::Integer(1))),
            op: BinaryOp::BitwiseOr,
            right: Box::new(ResolvedExpr::Literal(Literal::Null)),
            result_type: DataType::BigInt,
        };
        assert!(eval(&expr, &row).unwrap().is_null());
    }

    #[test]
    fn test_eval_bitwise_float_coercion() {
        let row = make_row();
        // 1.9 | 2 should truncate 1.9 to 1, giving 1 | 2 = 3
        let expr = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Literal(Literal::Float(1.9))),
            op: BinaryOp::BitwiseOr,
            right: Box::new(ResolvedExpr::Literal(Literal::Integer(2))),
            result_type: DataType::BigInt,
        };
        assert_eq!(eval(&expr, &row).unwrap().as_int(), Some(3));
    }

    // ── Date/time infrastructure tests ──

    #[test]
    fn test_hinnant_roundtrip() {
        // Verify days_from_epoch_to_ymd and ymd_to_days_from_epoch are inverses
        let cases: &[(i64, u32, u32)] = &[
            (1970, 1, 1),
            (2000, 1, 1),
            (2000, 2, 29),
            (1969, 12, 31),
            (2024, 3, 23),
            (1, 1, 1),
            (9999, 12, 31),
        ];
        for &(y, m, d) in cases {
            let days = ymd_to_days_from_epoch(y, m, d);
            let (y2, m2, d2) = days_from_epoch_to_ymd(days);
            assert_eq!(
                (y, m, d),
                (y2, m2, d2),
                "roundtrip failed for {}-{}-{}",
                y,
                m,
                d
            );
        }
        // Unix epoch should be day 0
        assert_eq!(ymd_to_days_from_epoch(1970, 1, 1), 0);
    }

    #[test]
    fn test_is_leap_year() {
        assert!(is_leap_year(2000));
        assert!(is_leap_year(2024));
        assert!(!is_leap_year(1900));
        assert!(!is_leap_year(2023));
        assert!(is_leap_year(2400));
    }

    #[test]
    fn test_days_in_month() {
        assert_eq!(days_in_month(2024, 2), 29);
        assert_eq!(days_in_month(2023, 2), 28);
        assert_eq!(days_in_month(2024, 1), 31);
        assert_eq!(days_in_month(2024, 4), 30);
    }

    #[test]
    fn test_parse_to_parts_datetime() {
        let p = parse_to_parts("2024-03-23 14:30:45").unwrap();
        assert_eq!(p.year, 2024);
        assert_eq!(p.month, 3);
        assert_eq!(p.day, 23);
        assert_eq!(p.hour, 14);
        assert_eq!(p.minute, 30);
        assert_eq!(p.second, 45);
        assert!(!p.negative);
    }

    #[test]
    fn test_parse_to_parts_date_only() {
        let p = parse_to_parts("2024-03-23").unwrap();
        assert_eq!(p.year, 2024);
        assert_eq!(p.month, 3);
        assert_eq!(p.day, 23);
        assert_eq!(p.hour, 0);
    }

    #[test]
    fn test_parse_to_parts_time_only() {
        let p = parse_to_parts("14:30:45").unwrap();
        assert_eq!(p.hour, 14);
        assert_eq!(p.minute, 30);
        assert_eq!(p.second, 45);
        assert_eq!(p.year, 0);
    }

    #[test]
    fn test_parse_to_parts_negative_time() {
        let p = parse_to_parts("-01:30:00").unwrap();
        assert!(p.negative);
        assert_eq!(p.hour, 1);
        assert_eq!(p.minute, 30);
    }

    #[test]
    fn test_parse_to_parts_compact() {
        let p = parse_to_parts("20240323").unwrap();
        assert_eq!((p.year, p.month, p.day), (2024, 3, 23));
        let p = parse_to_parts("20240323143045").unwrap();
        assert_eq!(
            (p.year, p.month, p.day, p.hour, p.minute, p.second),
            (2024, 3, 23, 14, 30, 45)
        );
    }

    #[test]
    fn test_parse_to_parts_microseconds() {
        let p = parse_to_parts("2024-03-23 14:30:45.123456").unwrap();
        assert_eq!(p.microsecond, 123456);
        let p = parse_to_parts("14:30:45.5").unwrap();
        assert_eq!(p.microsecond, 500000);
    }

    #[test]
    fn test_parse_to_parts_zero() {
        let p = parse_to_parts("0").unwrap();
        assert_eq!((p.year, p.month, p.day), (0, 0, 0));
    }

    #[test]
    fn test_parse_to_parts_empty() {
        assert!(parse_to_parts("").is_none());
        assert!(parse_to_parts("garbage").is_none());
    }

    #[test]
    fn test_day_of_week() {
        // 2024-01-07 was Sunday
        let p = parse_to_parts("2024-01-07").unwrap();
        assert_eq!(p.day_of_week_zero(), 0); // 0=Sunday
        assert_eq!(p.day_of_week(), 1); // MySQL DAYOFWEEK 1=Sun
        assert_eq!(p.weekday(), 6); // MySQL WEEKDAY 6=Sun

        // 2024-01-08 was Monday
        let p = parse_to_parts("2024-01-08").unwrap();
        assert_eq!(p.day_of_week_zero(), 1); // 1=Monday
        assert_eq!(p.day_of_week(), 2); // MySQL DAYOFWEEK 2=Mon
        assert_eq!(p.weekday(), 0); // MySQL WEEKDAY 0=Mon

        // 1970-01-01 was Thursday
        let p = parse_to_parts("1970-01-01").unwrap();
        assert_eq!(p.day_of_week_zero(), 4); // 4=Thursday
    }

    #[test]
    fn test_day_of_year() {
        let p = parse_to_parts("2024-01-01").unwrap();
        assert_eq!(p.day_of_year(), 1);
        let p = parse_to_parts("2024-12-31").unwrap();
        assert_eq!(p.day_of_year(), 366); // 2024 is leap
        let p = parse_to_parts("2023-12-31").unwrap();
        assert_eq!(p.day_of_year(), 365);
    }

    #[test]
    fn test_quarter() {
        let p = parse_to_parts("2024-01-15").unwrap();
        assert_eq!(p.quarter(), 1);
        let p = parse_to_parts("2024-06-15").unwrap();
        assert_eq!(p.quarter(), 2);
        let p = parse_to_parts("2024-09-15").unwrap();
        assert_eq!(p.quarter(), 3);
        let p = parse_to_parts("2024-12-15").unwrap();
        assert_eq!(p.quarter(), 4);
        // month=0 should return 0 (caller maps to NULL)
        let p = parse_to_parts("0").unwrap();
        assert_eq!(p.quarter(), 0);
    }

    #[test]
    fn test_unix_seconds_roundtrip() {
        // 2024-01-01 00:00:00 UTC
        let p = parse_to_parts("2024-01-01 00:00:00").unwrap();
        let secs = p.to_unix_seconds();
        let p2 = DateTimeParts::from_unix_seconds(secs);
        assert_eq!((p2.year, p2.month, p2.day), (2024, 1, 1));
        assert_eq!((p2.hour, p2.minute, p2.second), (0, 0, 0));
        assert!(!p2.negative);
    }

    #[test]
    fn test_from_unix_seconds_negative() {
        // -1 should be 1969-12-31 23:59:59
        let p = DateTimeParts::from_unix_seconds(-1);
        assert_eq!((p.year, p.month, p.day), (1969, 12, 31));
        assert_eq!((p.hour, p.minute, p.second), (23, 59, 59));
        assert!(!p.negative); // datetimes should never be negative
    }

    #[test]
    fn test_from_unix_seconds_zero() {
        let p = DateTimeParts::from_unix_seconds(0);
        assert_eq!((p.year, p.month, p.day), (1970, 1, 1));
        assert_eq!((p.hour, p.minute, p.second), (0, 0, 0));
    }

    #[test]
    fn test_format_datetime_fmt_basic() {
        let p = parse_to_parts("2024-03-23 14:30:45").unwrap();
        assert_eq!(format_datetime_fmt(&p, "%Y-%m-%d"), "2024-03-23");
        assert_eq!(format_datetime_fmt(&p, "%H:%i:%s"), "14:30:45");
        assert_eq!(
            format_datetime_fmt(&p, "%Y-%m-%d %H:%i:%s"),
            "2024-03-23 14:30:45"
        );
    }

    #[test]
    fn test_format_datetime_fmt_specifiers() {
        let p = parse_to_parts("2024-03-05 09:05:07").unwrap();
        assert_eq!(format_datetime_fmt(&p, "%y"), "24");
        assert_eq!(format_datetime_fmt(&p, "%c"), "3");
        assert_eq!(format_datetime_fmt(&p, "%e"), "5");
        assert_eq!(format_datetime_fmt(&p, "%k"), "9");
        assert_eq!(format_datetime_fmt(&p, "%M"), "March");
        assert_eq!(format_datetime_fmt(&p, "%b"), "Mar");
    }

    #[test]
    fn test_format_datetime_12h() {
        let p = parse_to_parts("2024-01-01 00:30:00").unwrap();
        assert_eq!(format_datetime_fmt(&p, "%h"), "12");
        assert_eq!(format_datetime_fmt(&p, "%p"), "AM");
        let p = parse_to_parts("2024-01-01 13:30:00").unwrap();
        assert_eq!(format_datetime_fmt(&p, "%h"), "01");
        assert_eq!(format_datetime_fmt(&p, "%l"), "1");
        assert_eq!(format_datetime_fmt(&p, "%p"), "PM");
    }

    #[test]
    fn test_format_day_suffix() {
        let p = |d: u32| DateTimeParts {
            year: 2024,
            month: 1,
            day: d,
            ..Default::default()
        };
        assert_eq!(format_datetime_fmt(&p(1), "%D"), "1st");
        assert_eq!(format_datetime_fmt(&p(2), "%D"), "2nd");
        assert_eq!(format_datetime_fmt(&p(3), "%D"), "3rd");
        assert_eq!(format_datetime_fmt(&p(4), "%D"), "4th");
        assert_eq!(format_datetime_fmt(&p(11), "%D"), "11th");
        assert_eq!(format_datetime_fmt(&p(12), "%D"), "12th");
        assert_eq!(format_datetime_fmt(&p(13), "%D"), "13th");
        assert_eq!(format_datetime_fmt(&p(21), "%D"), "21st");
        assert_eq!(format_datetime_fmt(&p(22), "%D"), "22nd");
        assert_eq!(format_datetime_fmt(&p(23), "%D"), "23rd");
    }

    #[test]
    fn test_format_r_and_t() {
        let p = parse_to_parts("2024-01-01 14:30:45").unwrap();
        assert_eq!(format_datetime_fmt(&p, "%r"), "02:30:45 PM");
        assert_eq!(format_datetime_fmt(&p, "%T"), "14:30:45");
    }

    #[test]
    fn test_format_literal_percent() {
        let p = parse_to_parts("2024-01-01").unwrap();
        assert_eq!(format_datetime_fmt(&p, "%%"), "%");
        assert_eq!(format_datetime_fmt(&p, "100%%"), "100%");
    }

    #[test]
    fn test_parse_datetime_fmt_basic() {
        let p = parse_datetime_fmt("2024-03-23", "%Y-%m-%d").unwrap();
        assert_eq!((p.year, p.month, p.day), (2024, 3, 23));
    }

    #[test]
    fn test_parse_datetime_fmt_month_name() {
        let p = parse_datetime_fmt("March 23, 2024", "%M %d, %Y").unwrap();
        assert_eq!((p.year, p.month, p.day), (2024, 3, 23));
    }

    #[test]
    fn test_parse_datetime_fmt_abbrev_month() {
        let p = parse_datetime_fmt("Mar 23, 2024", "%b %d, %Y").unwrap();
        assert_eq!((p.year, p.month, p.day), (2024, 3, 23));
    }

    #[test]
    fn test_parse_datetime_fmt_12h_ampm() {
        let p = parse_datetime_fmt("02:30:00 PM", "%h:%i:%s %p").unwrap();
        assert_eq!((p.hour, p.minute, p.second), (14, 30, 0));
        let p = parse_datetime_fmt("12:00:00 AM", "%h:%i:%s %p").unwrap();
        assert_eq!(p.hour, 0);
        let p = parse_datetime_fmt("12:00:00 PM", "%h:%i:%s %p").unwrap();
        assert_eq!(p.hour, 12);
    }

    #[test]
    fn test_parse_datetime_fmt_2digit_year() {
        let p = parse_datetime_fmt("69-03-23", "%y-%m-%d").unwrap();
        assert_eq!(p.year, 2069);
        let p = parse_datetime_fmt("70-03-23", "%y-%m-%d").unwrap();
        assert_eq!(p.year, 1970);
    }

    #[test]
    fn test_parse_datetime_fmt_day_of_year() {
        // Day 60 of 2024 (leap year): should be Feb 29
        let p = parse_datetime_fmt("2024 060", "%Y %j").unwrap();
        assert_eq!((p.year, p.month, p.day), (2024, 2, 29));
        // Day 1 of 2024: should be Jan 1
        let p = parse_datetime_fmt("2024 001", "%Y %j").unwrap();
        assert_eq!((p.year, p.month, p.day), (2024, 1, 1));
        // Day 366 of 2024: should be Dec 31
        let p = parse_datetime_fmt("2024 366", "%Y %j").unwrap();
        assert_eq!((p.year, p.month, p.day), (2024, 12, 31));
    }

    #[test]
    fn test_parse_datetime_fmt_microseconds() {
        let p = parse_datetime_fmt("123", "%f").unwrap();
        assert_eq!(p.microsecond, 123000);
        let p = parse_datetime_fmt("123456", "%f").unwrap();
        assert_eq!(p.microsecond, 123456);
    }

    #[test]
    fn test_week_number_mode0() {
        // Mode 0: Sunday-start, 0-53, first Sunday
        // 2024-01-01 is Monday → first Sunday is Jan 7 → Jan 1-6 are week 0
        let p = parse_to_parts("2024-01-01").unwrap();
        assert_eq!(p.week_number(0), 0);
        let p = parse_to_parts("2024-01-07").unwrap(); // first Sunday
        assert_eq!(p.week_number(0), 1);
    }

    #[test]
    fn test_week_number_mode1() {
        // Mode 1: Monday-start, 0-53, 4+ days
        // 2024-01-01 is Monday → Mon-Sun = 7 days in year → week 1
        let p = parse_to_parts("2024-01-01").unwrap();
        assert_eq!(p.week_number(1), 1);
    }

    #[test]
    fn test_week_number_mode3_iso() {
        // Mode 3: Monday-start, 1-53, 4+ days (ISO-like)
        // 2024-01-01 is Monday → ISO week 1
        let p = parse_to_parts("2024-01-01").unwrap();
        assert_eq!(p.week_number(3), 1);
        // 2023-01-01 is Sunday → ISO: belongs to week 52 of 2022
        let p = parse_to_parts("2023-01-01").unwrap();
        assert_eq!(p.week_number(3), 52);
    }

    #[test]
    fn test_get_format() {
        assert_eq!(get_format_string("DATE", "USA"), Some("%m.%d.%Y"));
        assert_eq!(
            get_format_string("DATETIME", "ISO"),
            Some("%Y-%m-%d %H:%i:%s")
        );
        assert_eq!(get_format_string("DATE", "UNKNOWN"), None);
    }

    #[test]
    fn test_secs_to_time_string() {
        assert_eq!(secs_to_time_string(3661), "01:01:01");
        assert_eq!(secs_to_time_string(0), "00:00:00");
        assert_eq!(secs_to_time_string(-3661), "-01:01:01");
    }

    #[test]
    fn test_period_to_months_and_back() {
        // YYYYMM format
        assert_eq!(period_to_months(202403), 2024 * 12 + 3);
        // Round-trip
        let m = period_to_months(202403);
        assert_eq!(months_to_period(m), 202403);
    }

    #[test]
    fn test_period_add_via_helpers() {
        // PERIOD_ADD(202401, 5) → 202406
        let total = period_to_months(202401) + 5;
        assert_eq!(months_to_period(total), 202406);
        // Cross year boundary: 202411 + 3 → 202502
        let total = period_to_months(202411) + 3;
        assert_eq!(months_to_period(total), 202502);
    }

    #[test]
    fn test_monthname_zero_date() {
        // MONTHNAME('0000-00-00') should return NULL
        let result = eval_function(
            "MONTHNAME",
            &[Datum::String("0000-00-00".to_string())],
            None,
        );
        assert_eq!(result.unwrap(), Datum::Null);
    }

    #[test]
    fn test_dayname_zero_date() {
        // DAYNAME('0000-00-00') should return NULL
        let result = eval_function("DAYNAME", &[Datum::String("0000-00-00".to_string())], None);
        assert_eq!(result.unwrap(), Datum::Null);
    }

    #[test]
    fn test_quarter_zero_date() {
        // MySQL 8.0: QUARTER('0000-00-00') returns 0; DAYOFWEEK/DAYOFYEAR return NULL.
        let result = eval_function("QUARTER", &[Datum::String("0000-00-00".to_string())], None);
        assert_eq!(result.unwrap(), Datum::Int(0));
        let dow = eval_function(
            "DAYOFWEEK",
            &[Datum::String("0000-00-00".to_string())],
            None,
        );
        assert_eq!(dow.unwrap(), Datum::Null);
        let doy = eval_function(
            "DAYOFYEAR",
            &[Datum::String("0000-00-00".to_string())],
            None,
        );
        assert_eq!(doy.unwrap(), Datum::Null);
        let td = eval_function("TO_DAYS", &[Datum::String("2000-01-01".to_string())], None);
        assert_eq!(td.unwrap(), Datum::Int(730_485));
    }

    #[test]
    fn test_date_format_function() {
        let result = eval_function(
            "DATE_FORMAT",
            &[
                Datum::String("2024-03-23".to_string()),
                Datum::String("%W, %M %D, %Y".to_string()),
            ],
            None,
        );
        assert_eq!(
            result.unwrap(),
            Datum::String("Saturday, March 23rd, 2024".to_string())
        );
    }

    #[test]
    fn test_str_to_date_function() {
        let result = eval_function(
            "STR_TO_DATE",
            &[
                Datum::String("March 23, 2024".to_string()),
                Datum::String("%M %d, %Y".to_string()),
            ],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("2024-03-23".to_string()));
    }

    #[test]
    fn test_extraction_functions() {
        let dt = Datum::String("2024-03-23 14:30:45".to_string());
        assert_eq!(
            eval_function("HOUR", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(14)
        );
        assert_eq!(
            eval_function("MINUTE", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(30)
        );
        assert_eq!(
            eval_function("SECOND", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(45)
        );
        assert_eq!(
            eval_function("YEAR", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(2024)
        );
        assert_eq!(
            eval_function("MONTH", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(3)
        );
        assert_eq!(
            eval_function("DAY", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(23)
        );
        assert_eq!(
            eval_function("DAYOFMONTH", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(23)
        );
        // 2024-03-23 is Saturday
        assert_eq!(
            eval_function("DAYOFWEEK", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(7)
        ); // 7=Sat
        assert_eq!(
            eval_function("WEEKDAY", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(5)
        ); // 5=Sat
        assert_eq!(
            eval_function("DAYNAME", std::slice::from_ref(&dt), None).unwrap(),
            Datum::String("Saturday".to_string())
        );
        assert_eq!(
            eval_function("MONTHNAME", std::slice::from_ref(&dt), None).unwrap(),
            Datum::String("March".to_string())
        );
        // Day 83 of 2024 (leap year)
        assert_eq!(
            eval_function("DAYOFYEAR", std::slice::from_ref(&dt), None).unwrap(),
            Datum::Int(83)
        );
        assert_eq!(
            eval_function("QUARTER", &[dt], None).unwrap(),
            Datum::Int(1)
        );
    }

    #[test]
    fn test_maketime() {
        let result = eval_function(
            "MAKETIME",
            &[Datum::Int(14), Datum::Int(30), Datum::Int(45)],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("14:30:45".to_string()));
    }

    #[test]
    fn test_makedate() {
        let result = eval_function("MAKEDATE", &[Datum::Int(2024), Datum::Int(1)], None);
        assert_eq!(result.unwrap(), Datum::String("2024-01-01".to_string()));
        let result = eval_function("MAKEDATE", &[Datum::Int(2024), Datum::Int(60)], None);
        assert_eq!(result.unwrap(), Datum::String("2024-02-29".to_string())); // leap year
    }

    #[test]
    fn test_last_day() {
        let result = eval_function("LAST_DAY", &[Datum::String("2024-02-15".to_string())], None);
        assert_eq!(result.unwrap(), Datum::String("2024-02-29".to_string()));
        let result = eval_function("LAST_DAY", &[Datum::String("2023-02-15".to_string())], None);
        assert_eq!(result.unwrap(), Datum::String("2023-02-28".to_string()));
    }

    #[test]
    fn test_sec_to_time() {
        assert_eq!(
            eval_function("SEC_TO_TIME", &[Datum::Int(3661)], None).unwrap(),
            Datum::String("01:01:01".to_string())
        );
        assert_eq!(
            eval_function("SEC_TO_TIME", &[Datum::Int(-3661)], None).unwrap(),
            Datum::String("-01:01:01".to_string())
        );
    }

    #[test]
    fn test_time_to_sec() {
        assert_eq!(
            eval_function(
                "TIME_TO_SEC",
                &[Datum::String("01:01:01".to_string())],
                None
            )
            .unwrap(),
            Datum::Int(3661)
        );
    }

    #[test]
    fn test_period_add() {
        assert_eq!(
            eval_function("PERIOD_ADD", &[Datum::Int(202401), Datum::Int(5)], None).unwrap(),
            Datum::Int(202406)
        );
        // Cross year boundary
        assert_eq!(
            eval_function("PERIOD_ADD", &[Datum::Int(202411), Datum::Int(3)], None).unwrap(),
            Datum::Int(202502)
        );
    }

    #[test]
    fn test_period_diff() {
        assert_eq!(
            eval_function(
                "PERIOD_DIFF",
                &[Datum::Int(202403), Datum::Int(202401)],
                None
            )
            .unwrap(),
            Datum::Int(2)
        );
    }

    #[test]
    fn test_date_and_time_extract() {
        let dt = Datum::String("2024-03-23 14:30:45".to_string());
        assert_eq!(
            eval_function("DATE", std::slice::from_ref(&dt), None).unwrap(),
            Datum::String("2024-03-23".to_string())
        );
        assert_eq!(
            eval_function("TIME", &[dt], None).unwrap(),
            Datum::String("14:30:45".to_string())
        );
    }

    #[test]
    fn test_null_propagation_datetime_funcs() {
        assert_eq!(
            eval_function("HOUR", &[Datum::Null], None).unwrap(),
            Datum::Null
        );
        assert_eq!(
            eval_function("MINUTE", &[Datum::Null], None).unwrap(),
            Datum::Null
        );
        assert_eq!(
            eval_function("DAYNAME", &[Datum::Null], None).unwrap(),
            Datum::Null
        );
        assert_eq!(
            eval_function("MONTHNAME", &[Datum::Null], None).unwrap(),
            Datum::Null
        );
        assert_eq!(
            eval_function(
                "DATE_FORMAT",
                &[Datum::Null, Datum::String("%Y".to_string())],
                None,
            )
            .unwrap(),
            Datum::Null
        );
        assert_eq!(
            eval_function(
                "DATE_FORMAT",
                &[Datum::String("2024-01-01".to_string()), Datum::Null],
                None,
            )
            .unwrap(),
            Datum::Null
        );
    }

    #[test]
    fn test_no_unsigned_subtraction_flag() {
        use crate::server::session::UserVariables;
        use std::collections::HashMap;
        use std::sync::Arc;

        let vars: UserVariables = Arc::new(parking_lot::RwLock::new(HashMap::new()));

        // Without the flag: UnsignedInt(MAX) - Int(1) should succeed
        set_no_unsigned_subtraction(&vars, false);
        let result = eval_sub(
            &Datum::UnsignedInt(u64::MAX),
            &Datum::Int(1),
            StrictFlags::from_vars(&vars).no_unsigned_subtraction,
        );
        assert!(result.is_ok(), "Without flag, should succeed");
        assert_eq!(result.unwrap(), Datum::UnsignedInt(u64::MAX - 1));

        // With the flag: UnsignedInt(MAX) - Int(1) should overflow (> i64::MAX)
        set_no_unsigned_subtraction(&vars, true);
        let result = eval_sub(
            &Datum::UnsignedInt(u64::MAX),
            &Datum::Int(1),
            StrictFlags::from_vars(&vars).no_unsigned_subtraction,
        );
        assert!(
            result.is_err(),
            "With NO_UNSIGNED_SUBTRACTION, u64::MAX - 1 should overflow"
        );

        // With the flag: UnsignedInt(1) - Int(2) should return -1
        let result = eval_sub(
            &Datum::UnsignedInt(1),
            &Datum::Int(2),
            StrictFlags::from_vars(&vars).no_unsigned_subtraction,
        );
        assert!(result.is_ok(), "With flag, 1 - 2 should succeed");
        assert_eq!(result.unwrap(), Datum::Int(-1));
    }

    #[test]
    fn test_abs_int() {
        assert_eq!(
            eval_function("ABS", &[Datum::Int(-42)], None).unwrap(),
            Datum::Int(42)
        );
        assert_eq!(
            eval_function("ABS", &[Datum::Int(42)], None).unwrap(),
            Datum::Int(42)
        );
        assert_eq!(
            eval_function("ABS", &[Datum::Int(0)], None).unwrap(),
            Datum::Int(0)
        );
    }

    #[test]
    fn test_abs_int_min_overflow() {
        // ABS(i64::MIN) should error — |i64::MIN| > i64::MAX
        let result = eval_function("ABS", &[Datum::Int(i64::MIN)], None);
        assert!(result.is_err(), "ABS(i64::MIN) should overflow");
    }

    #[test]
    fn test_abs_decimal() {
        assert_eq!(
            eval_function(
                "ABS",
                &[Datum::Decimal {
                    value: -100,
                    scale: 2
                }],
                None,
            )
            .unwrap(),
            Datum::Decimal {
                value: 100,
                scale: 2
            }
        );
        assert_eq!(
            eval_function(
                "ABS",
                &[Datum::Decimal {
                    value: 100,
                    scale: 2
                }],
                None,
            )
            .unwrap(),
            Datum::Decimal {
                value: 100,
                scale: 2
            }
        );
    }

    #[test]
    fn test_abs_unsigned() {
        assert_eq!(
            eval_function("ABS", &[Datum::UnsignedInt(42)], None).unwrap(),
            Datum::UnsignedInt(42)
        );
    }

    #[test]
    fn test_abs_null() {
        assert_eq!(
            eval_function("ABS", &[Datum::Null], None).unwrap(),
            Datum::Null
        );
    }

    #[test]
    fn test_unary_neg_int_min_overflow() {
        use crate::planner::logical::UnaryOp;
        // Negating i64::MIN should produce DataOutOfRange, not InvalidOperation
        let result = eval_unary_op(&UnaryOp::Neg, &Datum::Int(i64::MIN));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            matches!(err, ExecutorError::DataOutOfRange(_)),
            "Expected DataOutOfRange, got {:?}",
            err
        );
    }

    #[test]
    fn test_unary_neg_non_numeric() {
        use crate::planner::logical::UnaryOp;
        // Negating a string should produce InvalidOperation
        let result = eval_unary_op(&UnaryOp::Neg, &Datum::String("hello".to_string()));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            matches!(err, ExecutorError::InvalidOperation(_)),
            "Expected InvalidOperation, got {:?}",
            err
        );
    }

    #[test]
    fn test_date_add_days() {
        // DATE_ADD('2020-01-01', INTERVAL 1 DAY) → '2020-01-02'
        let result = eval_function(
            "DATE_ADD",
            &[
                Datum::String("2020-01-01".to_string()),
                Datum::String("1 DAY".to_string()),
            ],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("2020-01-02".to_string()));
    }

    #[test]
    fn test_date_add_months() {
        // DATE_ADD('2020-01-31', INTERVAL 1 MONTH) → '2020-02-29' (leap year, clamped)
        let result = eval_function(
            "DATE_ADD",
            &[
                Datum::String("2020-01-31".to_string()),
                Datum::String("1 MONTH".to_string()),
            ],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("2020-02-29".to_string()));
    }

    #[test]
    fn test_date_add_years() {
        // DATE_ADD('2020-02-29', INTERVAL 1 YEAR) → '2021-02-28' (not leap, clamped)
        let result = eval_function(
            "DATE_ADD",
            &[
                Datum::String("2020-02-29".to_string()),
                Datum::String("1 YEAR".to_string()),
            ],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("2021-02-28".to_string()));
    }

    #[test]
    fn test_date_sub_days() {
        // DATE_SUB('2020-01-01', INTERVAL 1 DAY) → '2019-12-31'
        let result = eval_function(
            "DATE_SUB",
            &[
                Datum::String("2020-01-01".to_string()),
                Datum::String("1 DAY".to_string()),
            ],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("2019-12-31".to_string()));
    }

    #[test]
    fn test_date_add_datetime_hours() {
        // DATE_ADD('2020-01-01 10:00:00', INTERVAL 3 HOUR) → '2020-01-01 13:00:00'
        let result = eval_function(
            "DATE_ADD",
            &[
                Datum::String("2020-01-01 10:00:00".to_string()),
                Datum::String("3 HOUR".to_string()),
            ],
            None,
        );
        assert_eq!(
            result.unwrap(),
            Datum::String("2020-01-01 13:00:00".to_string())
        );
    }

    #[test]
    fn test_adddate_alias() {
        // ADDDATE is alias for DATE_ADD
        let result = eval_function(
            "ADDDATE",
            &[
                Datum::String("2020-06-15".to_string()),
                Datum::String("10 DAY".to_string()),
            ],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("2020-06-25".to_string()));
    }

    #[test]
    fn test_subdate_alias() {
        // SUBDATE is alias for DATE_SUB
        let result = eval_function(
            "SUBDATE",
            &[
                Datum::String("2020-06-15".to_string()),
                Datum::String("10 DAY".to_string()),
            ],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("2020-06-05".to_string()));
    }

    #[test]
    fn test_date_add_null() {
        // NULL input → NULL output
        let result = eval_function(
            "DATE_ADD",
            &[Datum::Null, Datum::String("1 DAY".to_string())],
            None,
        );
        assert_eq!(result.unwrap(), Datum::Null);

        let result = eval_function(
            "DATE_ADD",
            &[Datum::String("2020-01-01".to_string()), Datum::Null],
            None,
        );
        assert_eq!(result.unwrap(), Datum::Null);
    }

    #[test]
    fn test_date_add_week() {
        // DATE_ADD('2020-01-01', INTERVAL 2 WEEK) → '2020-01-15'
        let result = eval_function(
            "DATE_ADD",
            &[
                Datum::String("2020-01-01".to_string()),
                Datum::String("2 WEEK".to_string()),
            ],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("2020-01-15".to_string()));
    }

    #[test]
    fn test_date_add_quarter() {
        // DATE_ADD('2020-01-31', INTERVAL 1 QUARTER) → '2020-04-30' (clamped)
        let result = eval_function(
            "DATE_ADD",
            &[
                Datum::String("2020-01-31".to_string()),
                Datum::String("1 QUARTER".to_string()),
            ],
            None,
        );
        assert_eq!(result.unwrap(), Datum::String("2020-04-30".to_string()));
    }

    #[test]
    fn test_date_add_seconds() {
        // DATE_ADD('2020-01-01 23:59:59', INTERVAL 1 SECOND) → '2020-01-02 00:00:00'
        let result = eval_function(
            "DATE_ADD",
            &[
                Datum::String("2020-01-01 23:59:59".to_string()),
                Datum::String("1 SECOND".to_string()),
            ],
            None,
        );
        assert_eq!(
            result.unwrap(),
            Datum::String("2020-01-02 00:00:00".to_string())
        );
    }

    #[test]
    fn test_date_add_minutes() {
        // DATE_ADD('2020-01-01 10:30:00', INTERVAL 45 MINUTE) → '2020-01-01 11:15:00'
        let result = eval_function(
            "DATE_ADD",
            &[
                Datum::String("2020-01-01 10:30:00".to_string()),
                Datum::String("45 MINUTE".to_string()),
            ],
            None,
        );
        assert_eq!(
            result.unwrap(),
            Datum::String("2020-01-01 11:15:00".to_string())
        );
    }

    #[test]
    fn test_extract_basic_fields() {
        let dt = Datum::String("2024-03-23 14:30:45".to_string());
        // EXTRACT(YEAR FROM '2024-03-23 14:30:45') = 2024
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("YEAR".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(2024)
        );
        // EXTRACT(MONTH FROM ...) = 3
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("MONTH".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(3)
        );
        // EXTRACT(DAY FROM ...) = 23
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("DAY".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(23)
        );
        // EXTRACT(HOUR FROM ...) = 14
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("HOUR".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(14)
        );
        // EXTRACT(MINUTE FROM ...) = 30
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("MINUTE".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(30)
        );
        // EXTRACT(SECOND FROM ...) = 45
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("SECOND".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(45)
        );
        // EXTRACT(MICROSECOND FROM ...) = 0 (no fractional seconds)
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("MICROSECOND".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(0)
        );
        // EXTRACT(QUARTER FROM ...) = 1 (March is Q1)
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("QUARTER".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(1)
        );
        // EXTRACT(WEEK FROM ...) — week number with mode 0
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("WEEK".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            eval_function("WEEK", &[dt], None).unwrap()
        );
    }

    #[test]
    fn test_extract_compound_fields() {
        let dt = Datum::String("2024-03-23 14:30:45".to_string());
        // EXTRACT(YEAR_MONTH FROM '2024-03-23 14:30:45') = 202403
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("YEAR_MONTH".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(202403)
        );
        // EXTRACT(DAY_HOUR FROM ...) = 2314
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("DAY_HOUR".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(2314)
        );
        // EXTRACT(DAY_MINUTE FROM ...) = 231430
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("DAY_MINUTE".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(231430)
        );
        // EXTRACT(DAY_SECOND FROM ...) = 23143045
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("DAY_SECOND".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(23143045)
        );
        // EXTRACT(HOUR_MINUTE FROM ...) = 1430
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("HOUR_MINUTE".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(1430)
        );
        // EXTRACT(HOUR_SECOND FROM ...) = 143045
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("HOUR_SECOND".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(143045)
        );
        // EXTRACT(MINUTE_SECOND FROM ...) = 3045
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("MINUTE_SECOND".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(3045)
        );
    }

    #[test]
    fn test_extract_with_microseconds() {
        let dt = Datum::String("2024-03-23 14:30:45.123456".to_string());
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("MICROSECOND".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(123456)
        );
        // SECOND_MICROSECOND = SSffffff = 45123456
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("SECOND_MICROSECOND".to_string()), dt.clone()],
                None
            )
            .unwrap(),
            Datum::Int(45123456)
        );
    }

    #[test]
    fn test_extract_date_only() {
        let d = Datum::String("2024-12-25".to_string());
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("YEAR".to_string()), d.clone()],
                None
            )
            .unwrap(),
            Datum::Int(2024)
        );
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("MONTH".to_string()), d.clone()],
                None
            )
            .unwrap(),
            Datum::Int(12)
        );
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("DAY".to_string()), d.clone()],
                None
            )
            .unwrap(),
            Datum::Int(25)
        );
        // Time fields should be 0 for date-only input
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("HOUR".to_string()), d.clone()],
                None
            )
            .unwrap(),
            Datum::Int(0)
        );
    }

    #[test]
    fn test_extract_null_propagation() {
        assert_eq!(
            eval_function(
                "__EXTRACT",
                &[Datum::String("YEAR".to_string()), Datum::Null],
                None
            )
            .unwrap(),
            Datum::Null
        );
    }

    #[test]
    fn test_bytes_to_u64_conversion() {
        // Single byte: 0x41 = 65
        assert_eq!(bytes_to_u64(&[0x41]), 65);
        // Two bytes: 0xFF00 = 65280
        assert_eq!(bytes_to_u64(&[0xFF, 0x00]), 65280);
        // Empty bytes = 0
        assert_eq!(bytes_to_u64(&[]), 0);
        // Single byte 0xFF = 255
        assert_eq!(bytes_to_u64(&[0xFF]), 255);
        // 8 bytes: full u64
        assert_eq!(
            bytes_to_u64(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01]),
            1
        );
        assert_eq!(
            bytes_to_u64(&[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]),
            u64::MAX
        );
    }

    #[test]
    fn test_hex_bytes_in_arithmetic() {
        // 0x41 + 0 = 65 (MySQL: hex literal in numeric context becomes unsigned int)
        let result = eval_add(&Datum::Bytes(vec![0x41]), &Datum::Int(0)).unwrap();
        assert_eq!(result, Datum::UnsignedInt(65));

        // 0x41 + 1 = 66
        let result = eval_add(&Datum::Bytes(vec![0x41]), &Datum::Int(1)).unwrap();
        assert_eq!(result, Datum::UnsignedInt(66));

        // 0xFF * 2 = 510
        let result = eval_mul(&Datum::Bytes(vec![0xFF]), &Datum::Int(2)).unwrap();
        assert_eq!(result, Datum::UnsignedInt(510));
    }

    #[test]
    fn test_hex_bytes_in_bitwise() {
        // 0x41 | 0x0F = 0x4F = 79
        let result = eval_bitwise_or(&Datum::Bytes(vec![0x41]), &Datum::Bytes(vec![0x0F])).unwrap();
        assert_eq!(result, Datum::Int(0x4F));

        // 0x41 & 0x0F = 0x01 = 1
        let result =
            eval_bitwise_and(&Datum::Bytes(vec![0x41]), &Datum::Bytes(vec![0x0F])).unwrap();
        assert_eq!(result, Datum::Int(0x01));

        // 0xFF ^ 0x0F = 0xF0 = 240
        let result =
            eval_bitwise_xor(&Datum::Bytes(vec![0xFF]), &Datum::Bytes(vec![0x0F])).unwrap();
        assert_eq!(result, Datum::Int(0xF0));

        // 0xFF << 8 = 65280
        let result = eval_shift_left(&Datum::Bytes(vec![0xFF]), &Datum::Int(8)).unwrap();
        assert_eq!(result, Datum::UnsignedInt(65280));
    }

    #[test]
    fn test_cast_to_blob_and_binary_locate() {
        assert_eq!(
            eval_cast(
                &Datum::String("$".to_string()),
                &crate::catalog::DataType::Blob
            )
            .unwrap(),
            Datum::Bytes(b"$".to_vec())
        );
        assert_eq!(
            eval_cast(&Datum::Bytes(vec![0x10]), &crate::catalog::DataType::Blob).unwrap(),
            Datum::Bytes(vec![0x10])
        );
        assert_eq!(find_subslice_bytes(b"hello", b"ll", 0), 3);
        assert_eq!(find_subslice_bytes(b"hello", b"LL", 0), 0);
        assert_eq!(find_subslice_bytes(b"hello", b"ll", usize::MAX), 0);
        assert_eq!(find_subslice_bytes(b"hello", b"", 5), 6);
        assert_eq!(find_subslice_bytes(b"hello", b"", 6), 0);
    }

    #[test]
    fn test_weight_string_bounded_len_prevents_oom() {
        let vars: crate::server::session::UserVariables = Default::default();
        let huge = Datum::Int(99_999_999_999);
        let res_str = eval_function(
            "WEIGHT_STRING",
            &[Datum::String("a".to_string()), huge.clone()],
            Some(&vars),
        )
        .unwrap();
        assert_eq!(res_str, Datum::Null);
        let res_bin = eval_function(
            "WEIGHT_STRING",
            &[Datum::Bytes(b"a".to_vec()), huge],
            Some(&vars),
        )
        .unwrap();
        assert_eq!(res_bin, Datum::Null);
        let warns = take_eval_warnings(&vars);
        assert!(
            warns.iter().any(|w| w.code == 1301),
            "expected warning 1301, got {warns:?}"
        );
    }

    #[test]
    fn test_builtin_functions_strictly_sorted() {
        for pair in BUILTIN_FUNCTIONS.windows(2) {
            assert!(
                pair[0] < pair[1],
                "BUILTIN_FUNCTIONS out of order: {:?} >= {:?}",
                pair[0],
                pair[1]
            );
        }
    }
}
