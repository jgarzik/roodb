//! Datum type - runtime values in the executor

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use crate::catalog::DataType;
use crate::collation::CollationId;
use crate::planner::logical::Literal;

/// A single value in a row
#[derive(Debug, Clone, Default)]
pub enum Datum {
    /// NULL value
    #[default]
    Null,
    /// Boolean value
    Bool(bool),
    /// Integer value (covers TinyInt, SmallInt, Int, BigInt)
    Int(i64),
    /// Unsigned 64-bit integer (BIGINT UNSIGNED, CAST AS UNSIGNED, shift results)
    UnsignedInt(u64),
    /// Floating point value (covers Float, Double)
    Float(f64),
    /// String value (covers Varchar, Text)
    String(String),
    /// Binary data (Blob)
    Bytes(Vec<u8>),
    /// Bit string value (width 1..64, value masked to width)
    Bit { value: u64, width: u8 },
    /// Timestamp as unix milliseconds
    Timestamp(i64),
    /// Fixed-point decimal (unscaled value, scale)
    Decimal { value: i128, scale: u8 },
    /// Spatial geometry (WKB binary)
    Geometry(Vec<u8>),
    /// JSON document (stored as serde_json::Value)
    Json(serde_json::Value),
}

impl Datum {
    /// Check if this datum is NULL
    pub fn is_null(&self) -> bool {
        matches!(self, Datum::Null)
    }

    /// Get the default/zero value for a given data type.
    /// Used when MySQL silently coerces NULL to default on NOT NULL columns.
    pub fn default_for_type(dt: &DataType) -> Datum {
        match dt {
            DataType::Boolean => Datum::Bool(false),
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
                Datum::Int(0)
            }
            DataType::Float | DataType::Double => Datum::Float(0.0),
            DataType::Varchar(_) | DataType::Text => Datum::String(String::new()),
            DataType::Blob => Datum::Bytes(Vec::new()),
            DataType::Geometry => Datum::Geometry(Vec::new()),
            DataType::Json => Datum::Json(serde_json::Value::Null),
            DataType::Bit(w) => Datum::Bit {
                value: 0,
                width: *w,
            },
            DataType::BigIntUnsigned => Datum::UnsignedInt(0),
            DataType::Timestamp => Datum::Int(0),
            DataType::Decimal { scale, .. } => Datum::Decimal {
                value: 0,
                scale: *scale,
            },
        }
    }

    /// Get a numeric type tag for ordering different types
    fn type_tag(&self) -> u8 {
        match self {
            Datum::Null => 0,
            Datum::Bool(_) => 1,
            Datum::Int(_)
            | Datum::UnsignedInt(_)
            | Datum::Float(_)
            | Datum::Decimal { .. }
            | Datum::Bit { .. } => 2,
            Datum::String(_) => 4,
            Datum::Bytes(_) => 5,
            Datum::Timestamp(_) => 6,
            Datum::Json(_) => 8,
            Datum::Geometry(_) => 9,
        }
    }

    /// Get the data type of this datum
    pub fn data_type(&self) -> Option<DataType> {
        match self {
            Datum::Null => None,
            Datum::Bool(_) => Some(DataType::Boolean),
            Datum::Int(_) => Some(DataType::BigInt),
            Datum::UnsignedInt(_) => Some(DataType::BigIntUnsigned),
            Datum::Float(_) => Some(DataType::Double),
            Datum::String(_) => Some(DataType::Text),
            Datum::Bytes(_) => Some(DataType::Blob),
            Datum::Geometry(_) => Some(DataType::Geometry),
            Datum::Json(_) => Some(DataType::Json),
            Datum::Bit { width, .. } => Some(DataType::Bit(*width)),
            Datum::Timestamp(_) => Some(DataType::Timestamp),
            Datum::Decimal { value, scale } => {
                let digits = if *value == 0 {
                    1
                } else {
                    value.unsigned_abs().ilog10() as u8 + 1
                };
                let precision = digits.max(*scale);
                Some(DataType::Decimal {
                    precision,
                    scale: *scale,
                })
            }
        }
    }

    /// Convert to boolean, returns None if NULL or not convertible
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Datum::Bool(b) => Some(*b),
            Datum::Int(i) => Some(*i != 0),
            Datum::UnsignedInt(u) => Some(*u != 0),
            Datum::Bit { value, .. } => Some(*value != 0),
            Datum::Decimal { value, .. } => Some(*value != 0),
            Datum::Null => None,
            _ => None,
        }
    }

    /// Convert to i64, returns None if NULL or not convertible
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Datum::Int(i) => Some(*i),
            Datum::UnsignedInt(u) => Some(*u as i64),
            Datum::Float(f) => Some(*f as i64),
            Datum::Bool(b) => Some(if *b { 1 } else { 0 }),
            Datum::Bit { value, .. } => Some(*value as i64),
            Datum::Decimal { value, scale } => {
                let divisor = 10i128.pow(*scale as u32);
                Some((value / divisor) as i64)
            }
            Datum::Null => None,
            _ => None,
        }
    }

    /// Convert to f64, returns None if NULL or not convertible
    pub fn as_float(&self) -> Option<f64> {
        match self {
            Datum::Float(f) => Some(*f),
            Datum::Int(i) => Some(*i as f64),
            Datum::UnsignedInt(u) => Some(*u as f64),
            Datum::Bit { value, .. } => Some(*value as f64),
            Datum::Decimal { value, scale } => Some(*value as f64 / 10f64.powi(*scale as i32)),
            Datum::Null => None,
            _ => None,
        }
    }

    /// Convert to string reference, returns None if NULL or not a string
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Datum::String(s) => Some(s),
            _ => None,
        }
    }

    /// Convert to bytes reference, returns None if NULL or not bytes
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Datum::Bytes(b) => Some(b),
            _ => None,
        }
    }

    /// Convert to timestamp (unix millis), returns None if NULL or not timestamp
    pub fn as_timestamp(&self) -> Option<i64> {
        match self {
            Datum::Timestamp(t) => Some(*t),
            Datum::Int(i) => Some(*i),
            Datum::Null => None,
            _ => None,
        }
    }

    /// Convert to a SQL literal string for substitution into SQL statements.
    /// Properly escapes and quotes values for safe embedding in SQL.
    pub fn to_sql_literal(&self) -> String {
        match self {
            Datum::Null => "NULL".to_string(),
            Datum::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
            Datum::Int(i) => i.to_string(),
            Datum::UnsignedInt(u) => u.to_string(),
            Datum::Float(f) => f.to_string(),
            Datum::String(s) => crate::executor::procedure::mysql_string_literal(s),
            Datum::Bytes(b) | Datum::Geometry(b) => {
                let mut s = String::with_capacity(3 + b.len() * 2);
                s.push_str("X'");
                for byte in b {
                    s.push_str(&format!("{:02X}", byte));
                }
                s.push('\'');
                s
            }
            Datum::Bit { value, width } => {
                let w = *width as usize;
                let mut s = String::with_capacity(w + 2);
                s.push_str("b'");
                for i in (0..w).rev() {
                    s.push(if (value >> i) & 1 == 1 { '1' } else { '0' });
                }
                s.push('\'');
                s
            }
            Datum::Timestamp(t) => t.to_string(),
            Datum::Decimal { value, scale } => format_decimal(*value, *scale),
            Datum::Json(v) => {
                let j = crate::executor::json::format_mysql_json(v);
                format!(
                    "CAST({} AS JSON)",
                    crate::executor::procedure::mysql_string_literal(&j)
                )
            }
        }
    }

    /// Convert to display string for CAST and output formatting
    pub fn to_display_string(&self) -> String {
        match self {
            Datum::Null => "NULL".to_string(),
            Datum::Bool(b) => if *b { "1" } else { "0" }.to_string(),
            Datum::Int(i) => i.to_string(),
            Datum::UnsignedInt(u) => u.to_string(),
            Datum::Float(f) => {
                if f.fract() == 0.0 && f.abs() < 1e15 {
                    format!("{:.1}", f) // Show at least one decimal
                } else {
                    f.to_string()
                }
            }
            Datum::String(s) => s.clone(),
            Datum::Bytes(b) | Datum::Geometry(b) => {
                let mut s = String::with_capacity(2 + b.len() * 2);
                s.push_str("0x");
                for byte in b {
                    s.push_str(&format!("{:02X}", byte));
                }
                s
            }
            Datum::Bit { value, .. } => value.to_string(),
            Datum::Timestamp(t) => t.to_string(),
            Datum::Decimal { value, scale } => format_decimal(*value, *scale),
            Datum::Json(v) => crate::executor::json::format_mysql_json(v),
        }
    }

    /// Create a Datum from a Literal
    pub fn from_literal(lit: &Literal) -> Self {
        match lit {
            Literal::Null => Datum::Null,
            Literal::Boolean(b) => Datum::Bool(*b),
            Literal::Integer(i) => Datum::Int(*i),
            Literal::UnsignedInteger(u) => Datum::UnsignedInt(*u),
            Literal::Float(f) => Datum::Float(*f),
            Literal::String(s) => Datum::String(s.clone()),
            Literal::Blob(b) => Datum::Bytes(b.clone()),
            Literal::Decimal(value, scale) => Datum::Decimal {
                value: *value,
                scale: *scale,
            },
            Literal::Placeholder(i) => {
                panic!("Unsubstituted placeholder ?{} in plan execution", i)
            }
        }
    }

    /// Negate this datum (for unary minus)
    pub fn negate(&self) -> Option<Datum> {
        match self {
            Datum::Bool(b) => Some(Datum::Int(if *b { -1 } else { 0 })),
            Datum::Int(i) => i.checked_neg().map(Datum::Int),
            Datum::Float(f) => Some(Datum::Float(-f)),
            Datum::UnsignedInt(u) => {
                // -UnsignedInt: convert to signed if result fits in BIGINT
                // e.g. -(2^63) == i64::MIN, which fits; larger values overflow
                let neg = -(*u as i128);
                if neg >= i64::MIN as i128 {
                    Some(Datum::Int(neg as i64))
                } else {
                    None // overflow — result doesn't fit in BIGINT
                }
            }
            Datum::Decimal { value, scale } => Some(Datum::Decimal {
                value: -value,
                scale: *scale,
            }),
            Datum::Null => Some(Datum::Null),
            Datum::Bit { .. } => None,
            _ => None,
        }
    }

    /// Logical NOT — MySQL treats NOT on integers as: NOT 0 = 1, NOT nonzero = 0
    pub fn not(&self) -> Option<Datum> {
        match self {
            Datum::Bool(b) => Some(Datum::Bool(!b)),
            Datum::Int(i) => Some(Datum::Bool(*i == 0)),
            Datum::UnsignedInt(u) => Some(Datum::Bool(*u == 0)),
            Datum::Float(f) => Some(Datum::Bool(*f == 0.0)),
            Datum::Bit { value, .. } => Some(Datum::Bool(*value == 0)),
            Datum::Decimal { value, .. } => Some(Datum::Bool(*value == 0)),
            Datum::Null => Some(Datum::Null),
            _ => None,
        }
    }

    /// Check if string matches pattern (SQL LIKE) under `collation`.
    /// MySQL coerces non-string operands to strings for LIKE comparison.
    pub fn like(&self, pattern: &Datum, collation: CollationId) -> Option<Datum> {
        match (self, pattern) {
            (Datum::Null, _) | (_, Datum::Null) => Some(Datum::Null),
            (Datum::String(s), Datum::String(p)) => {
                Some(Datum::Bool(collation.like_match(s, p, '\\')))
            }
            (Datum::Bytes(s), Datum::String(p)) => {
                let s_str = String::from_utf8_lossy(s);
                Some(Datum::Bool(CollationId::Binary.like_match(&s_str, p, '\\')))
            }
            (Datum::String(s), Datum::Bytes(p)) => {
                let p_str = String::from_utf8_lossy(p);
                Some(Datum::Bool(CollationId::Binary.like_match(s, &p_str, '\\')))
            }
            (Datum::Bytes(s), Datum::Bytes(p)) => {
                let s_str = String::from_utf8_lossy(s);
                let p_str = String::from_utf8_lossy(p);
                Some(Datum::Bool(
                    CollationId::Binary.like_match(&s_str, &p_str, '\\'),
                ))
            }
            _ => {
                let s = self.to_display_string();
                let p = pattern.to_display_string();
                Some(Datum::Bool(collation.like_match(&s, &p, '\\')))
            }
        }
    }
}

/// Reduce a decimal to canonical form by stripping trailing fractional zeros.
/// e.g., (12300, 2) → (123, 0), (12345, 2) → (12345, 2)
fn canonical_decimal(value: i128, scale: u8) -> (i128, u8) {
    let mut v = value;
    let mut s = scale;
    while s > 0 && v % 10 == 0 {
        v /= 10;
        s -= 1;
    }
    (v, s)
}

/// Format a decimal value with the given scale as a string.
/// e.g., value=12345, scale=2 → "123.45"
pub fn format_decimal(value: i128, scale: u8) -> String {
    if scale == 0 {
        return value.to_string();
    }
    let negative = value < 0;
    let abs_val = value.unsigned_abs();
    let divisor = 10u128.pow(scale as u32);
    let integer_part = abs_val / divisor;
    let frac_part = abs_val % divisor;
    if negative {
        format!(
            "-{}.{:0>width$}",
            integer_part,
            frac_part,
            width = scale as usize
        )
    } else {
        format!(
            "{}.{:0>width$}",
            integer_part,
            frac_part,
            width = scale as usize
        )
    }
}

/// Simple SQL LIKE pattern matching (binary/raw-byte) used by internal metadata
/// filters (`SHOW TABLES LIKE`, etc.). SQL expression `LIKE` calls
/// [`CollationId::like_match`] directly.
pub(crate) fn like_match(s: &str, pattern: &str) -> bool {
    CollationId::Binary.like_match(s, pattern, '\\')
}

/// Exact canonical numeric value shared by `Datum` and `CanonicalKey` so that
/// `PartialEq`, `Eq`, `Ord`, and `Hash` agree unconditionally across `Int`,
/// `UnsignedInt`, `Bit`, `Decimal`, and `Float`.
///
/// Any finite number representable as `value / 10^scale` (`i128`, `u8`) is
/// stored in reduced form (`Exact` with `scale == 0 || value % 10 != 0`, and
/// zero normalized to `(0, 0)`). Finite `f64` values that cannot fit in
/// `(i128, u8)` (e.g., `0.1f64` or `1e100`) are stored as `FiniteFloat(bits)`.
/// All `NaN` bit patterns normalize to `NaN` (< `-Inf`).
#[derive(Debug, Clone, Copy)]
pub(crate) enum ExactNum {
    NaN,
    NegInf,
    Exact { value: i128, scale: u8 },
    FiniteFloat(u64),
    PosInf,
}

impl ExactNum {
    pub(crate) fn to_f64(self) -> f64 {
        match self {
            ExactNum::NaN => f64::NAN,
            ExactNum::NegInf => f64::NEG_INFINITY,
            ExactNum::PosInf => f64::INFINITY,
            ExactNum::FiniteFloat(bits) => f64::from_bits(bits),
            ExactNum::Exact { value, scale } => value as f64 / 10f64.powi(i32::from(scale)),
        }
    }

    pub(crate) fn from_datum(datum: &Datum) -> Option<Self> {
        match datum {
            Datum::Bool(b) => Some(ExactNum::Exact {
                value: i128::from(*b),
                scale: 0,
            }),
            Datum::Int(i) => Some(ExactNum::Exact {
                value: i128::from(*i),
                scale: 0,
            }),
            Datum::UnsignedInt(u) | Datum::Bit { value: u, .. } => Some(ExactNum::Exact {
                value: i128::from(*u),
                scale: 0,
            }),
            Datum::Decimal { value, scale } => {
                let (cv, cs) = canonical_decimal(*value, *scale);
                Some(ExactNum::Exact {
                    value: cv,
                    scale: cs,
                })
            }
            Datum::Float(f) => Some(Self::from_f64(*f)),
            _ => None,
        }
    }

    pub(crate) fn from_f64(f: f64) -> Self {
        if f.is_nan() {
            return ExactNum::NaN;
        }
        if f.is_infinite() {
            return if f.is_sign_positive() {
                ExactNum::PosInf
            } else {
                ExactNum::NegInf
            };
        }
        if f == 0.0 {
            return ExactNum::Exact { value: 0, scale: 0 };
        }
        if let Some((value, scale)) = f64_to_exact_decimal(f) {
            ExactNum::Exact { value, scale }
        } else {
            ExactNum::FiniteFloat(f.to_bits())
        }
    }
}

/// Convert a finite non-zero `f64` to its exact canonical `(value, scale)` if
/// representable in `(i128, u8)`.
fn f64_to_exact_decimal(f: f64) -> Option<(i128, u8)> {
    debug_assert!(f.is_finite() && f != 0.0);
    let bits = f.to_bits();
    let neg = (bits >> 63) != 0;
    let exp_bits = ((bits >> 52) & 0x7ff) as i32;
    let frac_bits = bits & ((1u64 << 52) - 1);
    let (mut sig, mut exp2) = if exp_bits == 0 {
        (frac_bits, -1074i32)
    } else {
        ((1u64 << 52) | frac_bits, exp_bits - 1023 - 52)
    };
    let tz = sig.trailing_zeros();
    sig >>= tz;
    exp2 += tz as i32;

    if exp2 >= 0 {
        let shift = exp2 as u32;
        if shift >= 128 {
            return None;
        }
        let mag = u128::from(sig);
        if mag.leading_zeros() < shift {
            return None;
        }
        let val = mag << shift;
        let signed = u128_to_signed(val, neg)?;
        // Value is exact integer (may have trailing decimal zeros; scale is 0).
        Some((signed, 0))
    } else {
        let k = (-exp2) as u32;
        // sig is odd, so sig * 5^k is odd (never divisible by 10); minimal
        // scale is exactly k. 5^55 > i128::MAX, so k > 54 never fits.
        if k > 54 {
            return None;
        }
        let pow5 = 5u128.checked_pow(k)?;
        let val = u128::from(sig).checked_mul(pow5)?;
        let signed = u128_to_signed(val, neg)?;
        Some((signed, k as u8))
    }
}

fn u128_to_signed(val: u128, neg: bool) -> Option<i128> {
    if neg {
        if val == (1u128 << 127) {
            Some(i128::MIN)
        } else if val <= i128::MAX as u128 {
            Some(-(val as i128))
        } else {
            None
        }
    } else if val <= i128::MAX as u128 {
        Some(val as i128)
    } else {
        None
    }
}

/// Overflow-free comparison of two canonical `(value, scale)` decimals.
fn cmp_exact_decimal(a: i128, sa: u8, b: i128, sb: u8) -> Ordering {
    let sign_ord = a.signum().cmp(&b.signum());
    if sign_ord != Ordering::Equal || a == 0 {
        return sign_ord;
    }
    let abs_a = a.unsigned_abs();
    let abs_b = b.unsigned_abs();
    let mag_ord = if sa == sb {
        abs_a.cmp(&abs_b)
    } else {
        let diff = u32::from(sa.abs_diff(sb));
        if diff > 38 {
            // u128::MAX < 10^39 and both magnitudes are >= 1, so scaling by
            // 10^diff always exceeds u128::MAX.
            if sa < sb {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        } else {
            let factor = 10u128.pow(diff);
            if sa < sb {
                match abs_a.checked_mul(factor) {
                    Some(scaled) => scaled.cmp(&abs_b),
                    None => Ordering::Greater,
                }
            } else {
                match abs_b.checked_mul(factor) {
                    Some(scaled) => abs_a.cmp(&scaled),
                    None => Ordering::Less,
                }
            }
        }
    };
    if a < 0 {
        mag_ord.reverse()
    } else {
        mag_ord
    }
}

/// Exact comparison of a canonical `Decimal(v, s)` against a finite `f64` that
/// is guaranteed NOT representable as `(i128, u8)` (hence never equal).
fn cmp_decimal_vs_non_dec_float(v: i128, s: u8, f: f64) -> Ordering {
    debug_assert!(f.is_finite() && f != 0.0);
    let f_neg = f.is_sign_negative();
    if v == 0 {
        return if f_neg {
            Ordering::Greater
        } else {
            Ordering::Less
        };
    }
    let v_neg = v < 0;
    if v_neg != f_neg {
        return if v_neg {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    let bits = f.to_bits();
    let exp_bits = ((bits >> 52) & 0x7ff) as i32;
    let frac_bits = bits & ((1u64 << 52) - 1);
    let (mut sig, mut exp2) = if exp_bits == 0 {
        (frac_bits, -1074i32)
    } else {
        ((1u64 << 52) | frac_bits, exp_bits - 1023 - 52)
    };
    let tz = sig.trailing_zeros();
    sig >>= tz;
    exp2 += tz as i32;

    let mag_ord = if exp2 >= 0 {
        // Because f64_to_exact_decimal returned None with exp2 >= 0, |f| > i128::MAX
        // (and |f| != 2^127 when negative), while |v| / 10^s <= 2^127 (strictly less
        // unless v == i128::MIN && s == 0, in which case |f| > 2^127 as well).
        Ordering::Less
    } else {
        // Compare |v| / 10^s vs sig / 2^k  <=>  |v| * 2^k vs sig * 10^s,
        // where k = -exp2 <= 1074 and s <= 255.
        // Max bit length: 128 + 1074 = 1202 bits <= 19 u64 limbs (use 24 for headroom).
        let k = (-exp2) as usize;
        let abs_v = v.unsigned_abs();
        let mut lhs = [0u64; 24];
        lhs[0] = abs_v as u64;
        lhs[1] = (abs_v >> 64) as u64;
        bigint_shl(&mut lhs, k);

        let mut rhs = [0u64; 24];
        rhs[0] = sig;
        let mut rem_s = u32::from(s);
        while rem_s > 0 {
            let step = rem_s.min(18);
            bigint_mul_u64(&mut rhs, 10u64.pow(step));
            rem_s -= step;
        }
        bigint_cmp(&lhs, &rhs)
    };
    if v_neg {
        mag_ord.reverse()
    } else {
        mag_ord
    }
}

fn bigint_shl(limbs: &mut [u64; 24], shift: usize) {
    let word_shift = shift / 64;
    let bit_shift = shift % 64;
    if word_shift >= limbs.len() {
        limbs.fill(0);
        return;
    }
    for i in (word_shift..limbs.len()).rev() {
        let mut val = limbs[i - word_shift] << bit_shift;
        if bit_shift > 0 && i > word_shift {
            val |= limbs[i - word_shift - 1] >> (64 - bit_shift);
        }
        limbs[i] = val;
    }
    for limb in &mut limbs[..word_shift] {
        *limb = 0;
    }
}

fn bigint_mul_u64(limbs: &mut [u64; 24], factor: u64) {
    let mut carry = 0u128;
    let f = u128::from(factor);
    for limb in limbs.iter_mut() {
        let prod = u128::from(*limb) * f + carry;
        *limb = prod as u64;
        carry = prod >> 64;
    }
}

fn bigint_cmp(a: &[u64; 24], b: &[u64; 24]) -> Ordering {
    for i in (0..24).rev() {
        let ord = a[i].cmp(&b[i]);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

impl PartialEq for ExactNum {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (ExactNum::NaN, ExactNum::NaN)
            | (ExactNum::NegInf, ExactNum::NegInf)
            | (ExactNum::PosInf, ExactNum::PosInf) => true,
            (
                ExactNum::Exact {
                    value: a,
                    scale: sa,
                },
                ExactNum::Exact {
                    value: b,
                    scale: sb,
                },
            ) => a == b && sa == sb,
            (ExactNum::FiniteFloat(a), ExactNum::FiniteFloat(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for ExactNum {}

impl PartialOrd for ExactNum {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ExactNum {
    fn cmp(&self, other: &Self) -> Ordering {
        use ExactNum::*;
        match (self, other) {
            (NaN, NaN) | (NegInf, NegInf) | (PosInf, PosInf) => Ordering::Equal,
            (NaN, _) => Ordering::Less,
            (_, NaN) => Ordering::Greater,
            (NegInf, _) => Ordering::Less,
            (_, NegInf) => Ordering::Greater,
            (PosInf, _) => Ordering::Greater,
            (_, PosInf) => Ordering::Less,
            (
                Exact {
                    value: a,
                    scale: sa,
                },
                Exact {
                    value: b,
                    scale: sb,
                },
            ) => cmp_exact_decimal(*a, *sa, *b, *sb),
            (FiniteFloat(a), FiniteFloat(b)) => f64::from_bits(*a).total_cmp(&f64::from_bits(*b)),
            (Exact { value, scale }, FiniteFloat(b)) => {
                cmp_decimal_vs_non_dec_float(*value, *scale, f64::from_bits(*b))
            }
            (FiniteFloat(a), Exact { value, scale }) => {
                cmp_decimal_vs_non_dec_float(*value, *scale, f64::from_bits(*a)).reverse()
            }
        }
    }
}

impl Hash for ExactNum {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            ExactNum::NaN => 0u8.hash(state),
            ExactNum::NegInf => 1u8.hash(state),
            ExactNum::Exact { value, scale } => {
                2u8.hash(state);
                value.hash(state);
                scale.hash(state);
            }
            ExactNum::FiniteFloat(bits) => {
                3u8.hash(state);
                bits.hash(state);
            }
            ExactNum::PosInf => 4u8.hash(state),
        }
    }
}

fn json_type_rank(v: &serde_json::Value) -> u8 {
    match v {
        serde_json::Value::Null => 0,
        serde_json::Value::Bool(_) => 1,
        serde_json::Value::Number(_) => 2,
        serde_json::Value::String(_) => 3,
        serde_json::Value::Array(_) => 4,
        serde_json::Value::Object(_) => 5,
    }
}

fn json_number_exact(n: &serde_json::Number) -> ExactNum {
    if let Some(i) = n.as_i64() {
        ExactNum::Exact {
            value: i128::from(i),
            scale: 0,
        }
    } else if let Some(u) = n.as_u64() {
        ExactNum::Exact {
            value: i128::from(u),
            scale: 0,
        }
    } else {
        ExactNum::from_f64(n.as_f64().unwrap_or(0.0))
    }
}

pub(crate) fn cmp_json(a: &serde_json::Value, b: &serde_json::Value) -> Ordering {
    let rank_ord = json_type_rank(a).cmp(&json_type_rank(b));
    if rank_ord != Ordering::Equal {
        return rank_ord;
    }
    match (a, b) {
        (serde_json::Value::Null, serde_json::Value::Null) => Ordering::Equal,
        (serde_json::Value::Bool(x), serde_json::Value::Bool(y)) => x.cmp(y),
        (serde_json::Value::Number(x), serde_json::Value::Number(y)) => {
            json_number_exact(x).cmp(&json_number_exact(y))
        }
        (serde_json::Value::String(x), serde_json::Value::String(y)) => x.cmp(y),
        (serde_json::Value::Array(x), serde_json::Value::Array(y)) => {
            for (ex, ey) in x.iter().zip(y.iter()) {
                let ord = cmp_json(ex, ey);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        (serde_json::Value::Object(x), serde_json::Value::Object(y)) => {
            for ((kx, vx), (ky, vy)) in x.iter().zip(y.iter()) {
                let ord = kx.cmp(ky).then_with(|| cmp_json(vx, vy));
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        _ => unreachable!(),
    }
}

/// Compare a `serde_json::Value` against a non-null, non-JSON SQL [`Datum`]
/// using MySQL 8.0 JSON comparison rules (SQL scalars are promoted to JSON
/// values; exact numeric comparison is used when both sides are numeric).
fn cmp_json_with_datum(j: &serde_json::Value, d: &Datum) -> Ordering {
    if let serde_json::Value::Number(n) = j {
        if (n.as_i64().is_some() || n.as_u64().is_some()) && !matches!(d, Datum::Float(_)) {
            if let Some(d_exact) = ExactNum::from_datum(d) {
                return json_number_exact(n).cmp(&d_exact);
            }
        }
        if let (Some(jf), Some(df)) = (n.as_f64(), d.numeric_as_f64()) {
            let jf = if jf == 0.0 { 0.0 } else { jf };
            let df = if df == 0.0 { 0.0 } else { df };
            return jf.total_cmp(&df);
        }
    }
    let rhs = match d {
        Datum::Bool(b) => serde_json::Value::Bool(*b),
        Datum::Int(i) => serde_json::Value::Number((*i).into()),
        Datum::UnsignedInt(u) | Datum::Bit { value: u, .. } => {
            serde_json::Value::Number((*u).into())
        }
        Datum::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Datum::Decimal { value, scale } => {
            let s = format_decimal(*value, *scale);
            s.parse::<f64>()
                .ok()
                .and_then(serde_json::Number::from_f64)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::String(s))
        }
        Datum::String(s) => serde_json::Value::String(s.clone()),
        other => serde_json::Value::String(other.to_display_string()),
    };
    cmp_json(j, &rhs)
}

pub(crate) fn hash_json<H: Hasher>(v: &serde_json::Value, state: &mut H) {
    json_type_rank(v).hash(state);
    match v {
        serde_json::Value::Null => {}
        serde_json::Value::Bool(b) => b.hash(state),
        serde_json::Value::Number(n) => json_number_exact(n).hash(state),
        serde_json::Value::String(s) => s.hash(state),
        serde_json::Value::Array(arr) => {
            arr.len().hash(state);
            for item in arr {
                hash_json(item, state);
            }
        }
        serde_json::Value::Object(map) => {
            map.len().hash(state);
            for (k, val) in map {
                k.hash(state);
                hash_json(val, state);
            }
        }
    }
}

impl Datum {
    /// SQL-semantic ordering used by comparison operators (`=`, `<`, `<=`, `>`,
    /// `>=`, `BETWEEN`, `ORDER BY`). Matches MySQL's `DOUBLE` comparison rule
    /// when either numeric operand is a `Float` (e.g., `DECIMAL 0.1 = DOUBLE 0.1`
    /// is true), uses `collation` for strings, and uses exact comparison otherwise.
    pub fn sql_cmp(&self, other: &Self, collation: CollationId) -> Ordering {
        if matches!(self, Datum::Float(_)) || matches!(other, Datum::Float(_)) {
            if let (Some(a), Some(b)) = (self.numeric_as_f64(), other.numeric_as_f64()) {
                let a = if a == 0.0 { 0.0 } else { a };
                let b = if b == 0.0 { 0.0 } else { b };
                return a.total_cmp(&b);
            }
        }
        // MySQL implicit string-to-number comparison when one operand is numeric
        // (or boolean) and the other is a string, matching `key::for_lookup`.
        match (self, other) {
            (
                Datum::Int(_)
                | Datum::UnsignedInt(_)
                | Datum::Bit { .. }
                | Datum::Float(_)
                | Datum::Decimal { .. }
                | Datum::Bool(_),
                Datum::String(text),
            ) => return super::key::compare_numeric_and_string(self, text),
            (
                Datum::String(text),
                Datum::Int(_)
                | Datum::UnsignedInt(_)
                | Datum::Bit { .. }
                | Datum::Float(_)
                | Datum::Decimal { .. }
                | Datum::Bool(_),
            ) => return super::key::compare_numeric_and_string(other, text).reverse(),
            (Datum::Bytes(a), Datum::String(b)) => return a.as_slice().cmp(b.as_bytes()),
            (Datum::String(a), Datum::Bytes(b)) => return a.as_bytes().cmp(b.as_slice()),
            (Datum::Json(j), other) if !matches!(other, Datum::Null | Datum::Json(_)) => {
                return cmp_json_with_datum(j, other);
            }
            (other, Datum::Json(j)) if !matches!(other, Datum::Null | Datum::Json(_)) => {
                return cmp_json_with_datum(j, other).reverse();
            }
            _ => {}
        }
        self.cmp_collated(other, collation)
    }

    /// SQL-semantic equality matching `sql_cmp(other, collation) == Ordering::Equal`.
    pub fn sql_eq(&self, other: &Self, collation: CollationId) -> bool {
        self.sql_cmp(other, collation) == Ordering::Equal
    }

    /// Total ordering on [`Datum`] using an explicit [`CollationId`] for strings.
    ///
    /// `Datum` intentionally does NOT implement `Ord` or `PartialOrd` so that
    /// callers cannot silently fall back to raw-byte string ordering.
    pub fn cmp_collated(&self, other: &Self, collation: CollationId) -> Ordering {
        if let (Some(a), Some(b)) = (ExactNum::from_datum(self), ExactNum::from_datum(other)) {
            return a.cmp(&b);
        }
        match (self, other) {
            (Datum::Null, Datum::Null) => Ordering::Equal,
            (Datum::Null, _) => Ordering::Less,
            (_, Datum::Null) => Ordering::Greater,
            (Datum::Bool(a), Datum::Bool(b)) => a.cmp(b),
            (Datum::String(a), Datum::String(b)) => collation.cmp_str(a, b),
            (Datum::Bytes(a), Datum::Bytes(b)) => a.cmp(b),
            (Datum::Geometry(a), Datum::Geometry(b)) => a.cmp(b),
            (Datum::Timestamp(a), Datum::Timestamp(b)) => a.cmp(b),
            (Datum::Json(a), Datum::Json(b)) => cmp_json(a, b),
            _ => self.type_tag().cmp(&other.type_tag()),
        }
    }

    /// Convert strictly numeric datums (Int, UnsignedInt, Bit, Float, Decimal) to `f64`.
    pub(crate) fn numeric_as_f64(&self) -> Option<f64> {
        match self {
            Datum::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
            Datum::Int(i) => Some(*i as f64),
            Datum::UnsignedInt(u) | Datum::Bit { value: u, .. } => Some(*u as f64),
            Datum::Float(f) => Some(*f),
            Datum::Decimal { value, scale } => Some(*value as f64 / 10f64.powi(i32::from(*scale))),
            _ => None,
        }
    }
}

impl PartialEq for Datum {
    fn eq(&self, other: &Self) -> bool {
        if let (Some(a), Some(b)) = (ExactNum::from_datum(self), ExactNum::from_datum(other)) {
            return a == b;
        }
        match (self, other) {
            (Datum::Null, Datum::Null) => true,
            (Datum::Bool(a), Datum::Bool(b)) => a == b,
            (Datum::String(a), Datum::String(b)) => a == b,
            (Datum::Bytes(a), Datum::Bytes(b)) => a == b,
            (Datum::Geometry(a), Datum::Geometry(b)) => a == b,
            (Datum::Timestamp(a), Datum::Timestamp(b)) => a == b,
            (Datum::Json(a), Datum::Json(b)) => cmp_json(a, b) == Ordering::Equal,
            _ => false,
        }
    }
}

impl Eq for Datum {}

impl Hash for Datum {
    fn hash<H: Hasher>(&self, state: &mut H) {
        if let Some(num) = ExactNum::from_datum(self) {
            2u8.hash(state);
            num.hash(state);
            return;
        }
        self.type_tag().hash(state);
        match self {
            Datum::Null => {}
            Datum::Bool(b) => b.hash(state),
            Datum::String(s) => s.hash(state),
            Datum::Bytes(b) | Datum::Geometry(b) => b.hash(state),
            Datum::Json(v) => hash_json(v, state),
            Datum::Timestamp(t) => t.hash(state),
            Datum::Int(_)
            | Datum::UnsignedInt(_)
            | Datum::Float(_)
            | Datum::Bit { .. }
            | Datum::Decimal { .. } => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_datum_null() {
        let d = Datum::Null;
        assert!(d.is_null());
        assert!(d.data_type().is_none());
    }

    #[test]
    fn test_datum_bool() {
        let d = Datum::Bool(true);
        assert!(!d.is_null());
        assert_eq!(d.as_bool(), Some(true));
        assert_eq!(d.as_int(), Some(1));
    }

    #[test]
    fn test_datum_int() {
        let d = Datum::Int(42);
        assert_eq!(d.as_int(), Some(42));
        assert_eq!(d.as_float(), Some(42.0));
    }

    #[test]
    fn test_datum_float() {
        let d = Datum::Float(2.5);
        assert_eq!(d.as_float(), Some(2.5));
        assert_eq!(d.as_int(), Some(2));
    }

    #[test]
    fn test_datum_string() {
        let d = Datum::String("hello".to_string());
        assert_eq!(d.as_str(), Some("hello"));
    }

    #[test]
    fn test_datum_comparison() {
        assert!(Datum::Int(1)
            .cmp_collated(&Datum::Int(2), CollationId::Binary)
            .is_lt());
        assert!(Datum::Null
            .cmp_collated(&Datum::Int(0), CollationId::Binary)
            .is_lt());
        assert_eq!(Datum::Float(1.0), Datum::Float(1.0));
    }

    #[test]
    fn test_datum_like() {
        let s = Datum::String("hello world".to_string());
        let p1 = Datum::String("hello%".to_string());
        let p2 = Datum::String("%world".to_string());
        let p3 = Datum::String("h_llo%".to_string());

        assert_eq!(s.like(&p1, CollationId::Binary), Some(Datum::Bool(true)));
        assert_eq!(s.like(&p2, CollationId::Binary), Some(Datum::Bool(true)));
        assert_eq!(s.like(&p3, CollationId::Binary), Some(Datum::Bool(true)));
    }

    #[test]
    fn test_datum_from_literal() {
        assert!(matches!(Datum::from_literal(&Literal::Null), Datum::Null));
        assert!(matches!(
            Datum::from_literal(&Literal::Integer(42)),
            Datum::Int(42)
        ));
    }

    #[test]
    fn test_datum_negate() {
        assert_eq!(Datum::Int(5).negate(), Some(Datum::Int(-5)));
        assert_eq!(Datum::Int(-5).negate(), Some(Datum::Int(5)));
        assert_eq!(Datum::Int(0).negate(), Some(Datum::Int(0)));
        assert_eq!(Datum::Float(2.5).negate(), Some(Datum::Float(-2.5)));
        assert_eq!(Datum::Null.negate(), Some(Datum::Null));
    }

    #[test]
    fn test_datum_negate_int_min_overflow() {
        // i64::MIN cannot be negated (|i64::MIN| > i64::MAX)
        assert_eq!(Datum::Int(i64::MIN).negate(), None);
        // i64::MAX can be negated
        assert_eq!(Datum::Int(i64::MAX).negate(), Some(Datum::Int(-i64::MAX)));
    }

    #[test]
    fn test_datum_negate_unsigned_fits_bigint() {
        // -(2^63) == i64::MIN, which fits in BIGINT
        let val = i64::MAX as u64 + 1; // 2^63
        assert_eq!(Datum::UnsignedInt(val).negate(), Some(Datum::Int(i64::MIN)));
        // Small unsigned values negate fine
        assert_eq!(Datum::UnsignedInt(42).negate(), Some(Datum::Int(-42)));
        assert_eq!(Datum::UnsignedInt(0).negate(), Some(Datum::Int(0)));
    }

    #[test]
    fn test_datum_negate_unsigned_overflow() {
        // 2^63 + 1 doesn't fit in BIGINT when negated
        let val = i64::MAX as u64 + 2; // 2^63 + 1
        assert_eq!(Datum::UnsignedInt(val).negate(), None);
        // u64::MAX doesn't fit
        assert_eq!(Datum::UnsignedInt(u64::MAX).negate(), None);
    }

    #[test]
    fn test_datum_not() {
        assert_eq!(Datum::Bool(true).not(), Some(Datum::Bool(false)));
        assert_eq!(Datum::Bool(false).not(), Some(Datum::Bool(true)));
    }

    #[test]
    fn test_hash_eq_consistency_int_float() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        fn compute_hash(d: &Datum) -> u64 {
            let mut h = DefaultHasher::new();
            d.hash(&mut h);
            h.finish()
        }

        // Exact f64-representable Int(N) == Float(N.0) must imply identical hashes
        for n in [0, 1, -1, 42, i64::MIN, 1i64 << 53] {
            let int_val = Datum::Int(n);
            let float_val = Datum::Float(n as f64);
            assert_eq!(int_val, float_val, "PartialEq failed for {n}");
            assert_eq!(
                compute_hash(&int_val),
                compute_hash(&float_val),
                "Hash mismatch for Int({n}) vs Float({}.0)",
                n
            );
        }
        // i64::MAX rounds to 2^63 in f64: exact PartialEq keeps them distinct
        // (preserving transitivity), while SQL Float-coerced sql_eq treats them equal.
        assert_ne!(Datum::Int(i64::MAX), Datum::Float(i64::MAX as f64));
        assert!(Datum::Int(i64::MAX).sql_eq(&Datum::Float(i64::MAX as f64), CollationId::Binary));
        assert!(
            Datum::Decimal { value: 1, scale: 1 }.sql_eq(&Datum::Float(0.1), CollationId::Binary)
        );

        // Different values must not be equal
        assert_ne!(Datum::Int(1), Datum::Float(2.0));

        // In MySQL BOOL is TINYINT(1), so TRUE == 1 and FALSE == 0 must hash identically
        assert_eq!(Datum::Bool(true), Datum::Int(1));
        assert_eq!(
            compute_hash(&Datum::Bool(true)),
            compute_hash(&Datum::Int(1))
        );
        // Non-numeric types must still hash distinctly from numerics
        assert_ne!(
            compute_hash(&Datum::String("1".to_string())),
            compute_hash(&Datum::Int(1))
        );
    }

    #[test]
    fn test_int_float_hashmap_lookup() {
        use std::collections::HashMap;

        // Simulate the hash join scenario: build with Float, probe with Int
        let mut map: HashMap<Vec<Datum>, &str> = HashMap::new();
        map.insert(vec![Datum::Float(1.0)], "matched");

        // Probing with Int(1) must find the Float(1.0) entry
        assert_eq!(map.get(&vec![Datum::Int(1)]), Some(&"matched"));

        // And vice versa
        let mut map2: HashMap<Vec<Datum>, &str> = HashMap::new();
        map2.insert(vec![Datum::Int(42)], "found");
        assert_eq!(map2.get(&vec![Datum::Float(42.0)]), Some(&"found"));
    }

    #[test]
    fn test_datum_bit_basic() {
        let d = Datum::Bit { value: 5, width: 8 };
        assert!(!d.is_null());
        assert_eq!(d.as_bool(), Some(true));
        assert_eq!(d.as_int(), Some(5));
        assert_eq!(d.as_float(), Some(5.0));
        assert_eq!(d.data_type(), Some(DataType::Bit(8)));
        assert_eq!(d.to_display_string(), "5");
        assert_eq!(d.to_sql_literal(), "b'00000101'");
    }

    #[test]
    fn test_datum_bit_zero() {
        let d = Datum::Bit { value: 0, width: 1 };
        assert_eq!(d.as_bool(), Some(false));
        assert_eq!(d.as_int(), Some(0));
    }

    #[test]
    fn test_datum_bit_negate() {
        let d = Datum::Bit { value: 5, width: 8 };
        assert_eq!(d.negate(), None);
    }

    #[test]
    fn test_datum_bit_equality() {
        // Bit-Bit: same value, different width → equal
        assert_eq!(
            Datum::Bit { value: 5, width: 8 },
            Datum::Bit {
                value: 5,
                width: 16
            }
        );

        // Bit-Int cross-type
        assert_eq!(
            Datum::Bit {
                value: 42,
                width: 8
            },
            Datum::Int(42)
        );
        assert_eq!(
            Datum::Int(42),
            Datum::Bit {
                value: 42,
                width: 8
            }
        );

        // Not equal
        assert_ne!(Datum::Bit { value: 1, width: 1 }, Datum::Int(2));
    }

    #[test]
    fn test_datum_bit_ordering() {
        // Bit-Bit ordering: unsigned
        assert!(Datum::Bit { value: 1, width: 8 }
            .cmp_collated(&Datum::Bit { value: 2, width: 8 }, CollationId::Binary)
            .is_lt());
        assert!(Datum::Bit {
            value: 255,
            width: 8
        }
        .cmp_collated(&Datum::Bit { value: 0, width: 8 }, CollationId::Binary)
        .is_gt());

        // Cross-type Bit/Int ordering
        assert!(Datum::Bit {
            value: 10,
            width: 8
        }
        .cmp_collated(&Datum::Int(5), CollationId::Binary)
        .is_gt());
        assert!(Datum::Int(5)
            .cmp_collated(
                &Datum::Bit {
                    value: 10,
                    width: 8
                },
                CollationId::Binary
            )
            .is_lt());
    }

    #[test]
    fn test_datum_bit_hash_consistency() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        fn compute_hash(d: &Datum) -> u64 {
            let mut h = DefaultHasher::new();
            d.hash(&mut h);
            h.finish()
        }

        // Bit(N) == Int(N) must hash identically for small values
        for n in [0u64, 1, 42, 255] {
            let bit_val = Datum::Bit { value: n, width: 8 };
            let int_val = Datum::Int(n as i64);
            assert_eq!(bit_val, int_val, "PartialEq failed for {n}");
            assert_eq!(
                compute_hash(&bit_val),
                compute_hash(&int_val),
                "Hash mismatch for Bit({n}) vs Int({n})"
            );
        }
    }

    #[test]
    fn test_datum_bit_hashmap_lookup() {
        use std::collections::HashMap;

        // Build with Bit, probe with Int
        let mut map: HashMap<Vec<Datum>, &str> = HashMap::new();
        map.insert(
            vec![Datum::Bit {
                value: 42,
                width: 8,
            }],
            "found",
        );
        assert_eq!(map.get(&vec![Datum::Int(42)]), Some(&"found"));

        // Build with Int, probe with Bit
        let mut map2: HashMap<Vec<Datum>, &str> = HashMap::new();
        map2.insert(vec![Datum::Int(7)], "found");
        assert_eq!(
            map2.get(&vec![Datum::Bit { value: 7, width: 8 }]),
            Some(&"found")
        );
    }

    #[test]
    fn test_format_decimal() {
        assert_eq!(format_decimal(0, 0), "0");
        assert_eq!(format_decimal(123, 0), "123");
        assert_eq!(format_decimal(-5, 0), "-5");
        assert_eq!(format_decimal(12345, 2), "123.45");
        assert_eq!(format_decimal(-12345, 2), "-123.45");
        assert_eq!(format_decimal(0, 3), "0.000");
        assert_eq!(format_decimal(1, 3), "0.001");
        assert_eq!(format_decimal(-1, 3), "-0.001");
        assert_eq!(format_decimal(1, 10), "0.0000000001");
    }

    #[test]
    fn test_datum_decimal_equality() {
        // Same scale
        assert_eq!(
            Datum::Decimal {
                value: 100,
                scale: 2
            },
            Datum::Decimal {
                value: 100,
                scale: 2
            }
        );
        // Different scale, same value: 1.00 == 1.0
        assert_eq!(
            Datum::Decimal {
                value: 100,
                scale: 2
            },
            Datum::Decimal {
                value: 10,
                scale: 1
            }
        );
        // Decimal == Int: 5.0 == 5
        assert_eq!(
            Datum::Decimal {
                value: 50,
                scale: 1
            },
            Datum::Int(5)
        );
        // Decimal != Int when fractional
        assert_ne!(
            Datum::Decimal {
                value: 51,
                scale: 1
            },
            Datum::Int(5)
        );
    }

    #[test]
    fn test_datum_decimal_hash_consistency() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        fn compute_hash(d: &Datum) -> u64 {
            let mut h = DefaultHasher::new();
            d.hash(&mut h);
            h.finish()
        }

        // Decimal(100, 2) == Decimal(10, 1) must hash identically
        let a = Datum::Decimal {
            value: 100,
            scale: 2,
        };
        let b = Datum::Decimal {
            value: 10,
            scale: 1,
        };
        assert_eq!(a, b);
        assert_eq!(compute_hash(&a), compute_hash(&b));

        // Decimal(50, 1) == Int(5): both hash consistently
        let dec = Datum::Decimal {
            value: 50,
            scale: 1,
        };
        let int = Datum::Int(5);
        assert_eq!(dec, int);
        assert_eq!(compute_hash(&dec), compute_hash(&int));
    }

    #[test]
    fn test_datum_decimal_hashmap_lookup() {
        use std::collections::HashMap;

        // Build with Decimal, probe with Int
        let mut map: HashMap<Vec<Datum>, &str> = HashMap::new();
        map.insert(
            vec![Datum::Decimal {
                value: 420,
                scale: 1,
            }],
            "found",
        );
        assert_eq!(map.get(&vec![Datum::Int(42)]), Some(&"found"));

        // Build with Decimal at one scale, probe with another
        let mut map2: HashMap<Vec<Datum>, &str> = HashMap::new();
        map2.insert(
            vec![Datum::Decimal {
                value: 1000,
                scale: 3,
            }],
            "found",
        );
        assert_eq!(
            map2.get(&vec![Datum::Decimal {
                value: 10,
                scale: 1
            }]),
            Some(&"found")
        );
    }

    #[test]
    fn test_datum_eq_ord_hash_contract_invariants() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        fn hash_of(d: &Datum) -> u64 {
            let mut h = DefaultHasher::new();
            d.hash(&mut h);
            h.finish()
        }

        let samples: Vec<Datum> = vec![
            Datum::Null,
            Datum::Bool(false),
            Datum::Bool(true),
            Datum::Int(i64::MIN),
            Datum::Int(-1),
            Datum::Int(0),
            Datum::Int(1),
            Datum::Int(1i64 << 53),
            Datum::Int((1i64 << 53) + 1),
            Datum::Int(i64::MAX),
            Datum::UnsignedInt(0),
            Datum::UnsignedInt(1),
            Datum::UnsignedInt(1u64 << 53),
            Datum::UnsignedInt(i64::MAX as u64 + 1),
            Datum::UnsignedInt(u64::MAX),
            Datum::Bit { value: 0, width: 8 },
            Datum::Bit { value: 1, width: 8 },
            Datum::Bit {
                value: u64::MAX,
                width: 64,
            },
            Datum::Float(-0.0),
            Datum::Float(0.0),
            Datum::Float(1.0),
            Datum::Float(1.5),
            Datum::Float(0.1),
            Datum::Float((1i64 << 53) as f64),
            Datum::Float(i64::MIN as f64),
            Datum::Float((1u64 << 63) as f64),
            Datum::Float(f64::INFINITY),
            Datum::Float(f64::NEG_INFINITY),
            Datum::Float(f64::NAN),
            Datum::Decimal { value: 0, scale: 2 },
            Datum::Decimal {
                value: 10,
                scale: 1,
            },
            Datum::Decimal {
                value: 15,
                scale: 1,
            },
            Datum::Decimal {
                value: 150,
                scale: 2,
            },
            Datum::Decimal { value: 1, scale: 1 },
            Datum::Decimal {
                value: u64::MAX as i128,
                scale: 0,
            },
            Datum::Decimal {
                value: 1,
                scale: 40,
            },
            Datum::String("a".into()),
            Datum::Bytes(vec![1, 2]),
            Datum::Geometry(vec![1, 2]),
            Datum::Json(serde_json::json!({"a": 1})),
            Datum::Json(serde_json::json!({"b": 2})),
        ];

        // Reflexivity & Eq/Ord/Hash contracts on all pairs/triples
        for a in &samples {
            assert_eq!(a, a, "reflexivity failed for {a:?}");
            assert_eq!(
                a.cmp_collated(a, CollationId::Binary),
                Ordering::Equal,
                "Ord reflexivity failed for {a:?}"
            );
            for b in &samples {
                assert_eq!(a == b, b == a, "symmetry failed for {a:?} vs {b:?}");
                assert_eq!(
                    a == b,
                    a.cmp_collated(b, CollationId::Binary) == Ordering::Equal,
                    "Eq/Ord mismatch for {a:?} vs {b:?} (eq={}, cmp={:?})",
                    a == b,
                    a.cmp_collated(b, CollationId::Binary)
                );
                assert_eq!(
                    a.cmp_collated(b, CollationId::Binary),
                    b.cmp_collated(a, CollationId::Binary).reverse(),
                    "Ord antisymmetry failed for {a:?} vs {b:?}"
                );
                if a == b {
                    assert_eq!(
                        hash_of(a),
                        hash_of(b),
                        "Hash/Eq contract violated: {a:?} == {b:?} but hashes differ"
                    );
                }
            }
        }

        // Targeted regression assertions
        assert_eq!(
            Datum::Decimal {
                value: 15,
                scale: 1
            },
            Datum::Float(1.5),
            "exact fractional Decimal 1.5 must equal Float 1.5"
        );
        assert_eq!(
            hash_of(&Datum::Decimal {
                value: 15,
                scale: 1
            }),
            hash_of(&Datum::Float(1.5))
        );
        assert_ne!(
            Datum::Bit {
                value: u64::MAX,
                width: 64
            },
            Datum::Int(-1),
            "unsigned Bit(u64::MAX) must not equal negative Int(-1)"
        );
        assert!(Datum::Int(-1)
            .cmp_collated(&Datum::Bit { value: 0, width: 8 }, CollationId::Binary)
            .is_lt());
        assert_eq!(Datum::UnsignedInt(1), Datum::Float(1.0));
        assert_eq!(Datum::Bit { value: 1, width: 8 }, Datum::Float(1.0));
        assert_eq!(
            Datum::Bit { value: 1, width: 8 },
            Datum::Decimal {
                value: 10,
                scale: 1
            }
        );
        assert_eq!(
            Datum::UnsignedInt(u64::MAX),
            Datum::Decimal {
                value: u64::MAX as i128,
                scale: 0
            }
        );
        assert_eq!(
            hash_of(&Datum::UnsignedInt(u64::MAX)),
            hash_of(&Datum::Decimal {
                value: u64::MAX as i128,
                scale: 0
            })
        );
        assert_eq!(
            hash_of(&Datum::UnsignedInt(u64::MAX)),
            hash_of(&Datum::Bit {
                value: u64::MAX,
                width: 64
            })
        );
        assert_ne!(
            Datum::Int((1i64 << 53) + 1),
            Datum::Float((1i64 << 53) as f64),
            "transitivity requires exact comparison against Float"
        );
    }
}
