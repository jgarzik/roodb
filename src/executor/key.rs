//! Values as they appear in storage keys.
//!
//! A key is compared as bytes, so a value must be written such that its
//! bytes sort as the values do. Every type is: integers big-endian with the
//! sign bit flipped, floats by their bits arranged to sort, decimals as
//! sign, magnitude and digits (independent of scale), strings and bytes
//! escaped and terminated so that no value's bytes are the start of
//! another's.
//!
//! Each value is one *part* of a key: a presence byte (NULL sorts before
//! every value) and the value's bytes. A part may be descending (every byte
//! inverted), and a string part goes through its column's collation, which
//! turns a string into the bytes it sorts by.
//!
//! A value looked up by key must first be put in the key column's type
//! (`for_lookup`): the key of the integer 3 is not that of the float 3.0.

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use crate::catalog::DataType;
use crate::collation::CollationId;

use super::datum::{cmp_json, hash_json, Datum, ExactNum};

/// How one value is written into a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyPart {
    /// Larger values first.
    pub descending: bool,
    /// Only the first so many characters (strings) or bytes of the value
    /// take part (`KEY (name(10))`).
    pub prefix: Option<usize>,
    /// What strings sort by.
    pub collation: CollationId,
}

impl KeyPart {
    /// Ascending, whole value, raw binary collation (used for internal system
    /// keys and lossless round-trip encoding).
    pub const PLAIN: KeyPart = KeyPart {
        descending: false,
        prefix: None,
        collation: CollationId::Binary,
    };
}

const ABSENT: u8 = 0x00;
const PRESENT: u8 = 0x01;
/// Presence tag for 8-byte integer `Datum::Timestamp(i64)` keys so
/// `DataType::Timestamp` columns that store canonical `Datum::String`
/// (`YYYY-MM-DD[ HH:MM:SS]`, tag `PRESENT`) remain unambiguously distinguishable
/// in `decode_part` and `skip_part`.
const PRESENT_TIMESTAMP: u8 = 0x02;

/// Append `datum` to `key` as one part.
pub fn encode_part(key: &mut Vec<u8>, datum: &Datum, part: &KeyPart) {
    let start = key.len();
    match datum {
        Datum::Null => key.push(ABSENT),
        Datum::Timestamp(_) => {
            key.push(PRESENT_TIMESTAMP);
            encode_value(key, datum, part);
        }
        _ => {
            key.push(PRESENT);
            encode_value(key, datum, part);
        }
    }
    if part.descending {
        for byte in &mut key[start..] {
            *byte = !*byte;
        }
    }
}

/// Append a pre-computed non-NULL string sort key as one key part (used for
/// collation-aware `LIKE 'prefix%'` range bounds).
pub fn encode_sort_key_part(key: &mut Vec<u8>, sort_key: &[u8], descending: bool) {
    let start = key.len();
    key.push(PRESENT);
    encode_bytes(key, sort_key);
    if descending {
        for byte in &mut key[start..] {
            *byte = !*byte;
        }
    }
}

fn encode_value(key: &mut Vec<u8>, datum: &Datum, part: &KeyPart) {
    match datum {
        Datum::Null => {}
        Datum::Bool(value) => key.push(u8::from(*value)),
        Datum::Int(value) => key.extend_from_slice(&((*value as u64) ^ (1 << 63)).to_be_bytes()),
        Datum::UnsignedInt(value) => key.extend_from_slice(&value.to_be_bytes()),
        Datum::Timestamp(value) => {
            key.extend_from_slice(&((*value as u64) ^ (1 << 63)).to_be_bytes())
        }
        Datum::Bit { value, .. } => key.extend_from_slice(&value.to_be_bytes()),
        Datum::Float(value) => key.extend_from_slice(&float_bits(*value).to_be_bytes()),
        Datum::Decimal { value, scale } => encode_decimal(key, *value, *scale),
        Datum::String(text) => {
            let text = match part.prefix {
                Some(chars) => match text.char_indices().nth(chars) {
                    Some((end, _)) => &text[..end],
                    None => text.as_str(),
                },
                None => text.as_str(),
            };
            let mut sort_key = Vec::with_capacity(text.len());
            part.collation.sort_key(text, &mut sort_key);
            encode_bytes(key, &sort_key);
        }
        Datum::Bytes(bytes) | Datum::Geometry(bytes) => {
            let bytes = match part.prefix {
                Some(len) if len < bytes.len() => &bytes[..len],
                _ => bytes.as_slice(),
            };
            encode_bytes(key, bytes);
        }
        // JSON has no order of its own; its text gives it one.
        Datum::Json(value) => encode_bytes(key, value.to_string().as_bytes()),
    }
}

/// A float's bits, arranged so that they sort as the floats do. Negative
/// zero is zero; every NaN is the same, below everything.
fn float_bits(value: f64) -> u64 {
    if value.is_nan() {
        return 0;
    }
    let value = if value == 0.0 { 0.0 } else { value };
    let bits = value.to_bits();
    if bits >> 63 == 0 {
        bits | (1 << 63)
    } else {
        !bits
    }
}

/// Bytes, such that no encoding is the start of another and the encodings
/// sort as the bytes do: a zero byte is written `00 FF`, and the end `00 01`.
fn encode_bytes(key: &mut Vec<u8>, bytes: &[u8]) {
    for &byte in bytes {
        if byte == 0x00 {
            key.extend_from_slice(&[0x00, 0xFF]);
        } else {
            key.push(byte);
        }
    }
    key.extend_from_slice(&[0x00, 0x01]);
}

/// The string that a key part written with `KeyPart::PLAIN` holds, if the
/// part is a present string in the binary collation. The reverse of
/// `encode_part` for that case.
pub fn decode_string(part: &[u8]) -> Option<String> {
    decode_string_part(part).map(|(text, _)| text)
}

/// As `decode_string`, for a part that other parts may follow: the string,
/// and the bytes after it.
pub fn decode_string_part(part: &[u8]) -> Option<(String, &[u8])> {
    let (&presence, mut rest) = part.split_first()?;
    if presence != PRESENT {
        return None;
    }
    let mut bytes = Vec::with_capacity(rest.len());
    loop {
        let (&byte, after) = rest.split_first()?;
        if byte != 0x00 {
            bytes.push(byte);
            rest = after;
            continue;
        }
        let (&next, after) = after.split_first()?;
        match next {
            0x01 => return String::from_utf8(bytes).ok().map(|text| (text, after)),
            0xFF => {
                bytes.push(0x00);
                rest = after;
            }
            _ => return None,
        }
    }
}

/// A decimal, whatever its scale: 1.5 and 1.50 give the same bytes.
///
/// A sign byte; then, for a non-zero value, the number of digits before the
/// decimal point (which may be negative: 0.001 has -2) and the digits
/// without leading or trailing zeros, each as digit + 1, ended by a zero
/// byte. For a negative value everything after the sign byte is inverted,
/// so that the larger magnitude sorts first.
fn encode_decimal(key: &mut Vec<u8>, value: i128, scale: u8) {
    const NEGATIVE: u8 = 0x00;
    const ZERO: u8 = 0x01;
    const POSITIVE: u8 = 0x02;
    if value == 0 {
        key.push(ZERO);
        return;
    }
    let digits = value.unsigned_abs().to_string();
    let before_point = digits.len() as i32 - i32::from(scale);
    let digits = digits.trim_end_matches('0');
    key.push(if value < 0 { NEGATIVE } else { POSITIVE });
    let start = key.len();
    key.extend_from_slice(&((before_point as u32) ^ (1 << 31)).to_be_bytes());
    key.extend(digits.bytes().map(|digit| digit - b'0' + 1));
    key.push(0x00);
    if value < 0 {
        for byte in &mut key[start..] {
            *byte = !*byte;
        }
    }
}

/// Reverse of [`float_bits`]: reconstruct the `f64` encoded by `float_bits`.
fn unfloat_bits(bits: u64) -> f64 {
    if bits == 0 {
        return f64::NAN;
    }
    if bits >> 63 == 1 {
        f64::from_bits(bits & !(1 << 63))
    } else {
        f64::from_bits(!bits)
    }
}

/// Whether values of `data_type` under `collation` can be losslessly decoded
/// back from an index key part (for covering index-only scans).
///
/// String columns encoded under a non-binary collation store a lossy sort key
/// (case/accent folded or space-padded), so covering index decoding is only
/// lossless when `collation == CollationId::Binary`.
pub fn is_decodable(data_type: &DataType, collation: CollationId) -> bool {
    match data_type {
        DataType::Json => false,
        DataType::Varchar(_) | DataType::Text => collation == CollationId::Binary,
        _ => true,
    }
}

/// Decode one key part encoded with [`encode_part`], returning `(datum, bytes_consumed)`.
/// Reverses `DESC` byte inversion when `descending` is `true`. Returns `None` if
/// `bytes` is truncated/malformed or the type cannot be decoded losslessly.
pub fn decode_part(bytes: &[u8], data_type: &DataType, descending: bool) -> Option<(Datum, usize)> {
    let norm = |b: u8| if descending { !b } else { b };
    let presence = norm(*bytes.first()?);
    if presence == ABSENT {
        return Some((Datum::Null, 1));
    }
    if presence != PRESENT && !(presence == PRESENT_TIMESTAMP && *data_type == DataType::Timestamp)
    {
        return None;
    }
    let read_u64 = || -> Option<u64> {
        if bytes.len() < 9 {
            return None;
        }
        let mut arr = [0u8; 8];
        for (i, slot) in arr.iter_mut().enumerate() {
            *slot = norm(bytes[1 + i]);
        }
        Some(u64::from_be_bytes(arr))
    };
    match data_type {
        DataType::Boolean => Some((Datum::Bool(norm(*bytes.get(1)?) != 0), 2)),
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
            let v = (read_u64()? ^ (1 << 63)) as i64;
            Some((Datum::Int(v), 9))
        }
        DataType::BigIntUnsigned => Some((Datum::UnsignedInt(read_u64()?), 9)),
        DataType::Timestamp => {
            if presence == PRESENT_TIMESTAMP {
                let v = (read_u64()? ^ (1 << 63)) as i64;
                Some((Datum::Timestamp(v), 9))
            } else {
                let mut raw = Vec::new();
                let mut i = 1;
                loop {
                    let b = norm(*bytes.get(i)?);
                    i += 1;
                    if b != 0x00 {
                        raw.push(b);
                        continue;
                    }
                    let next = norm(*bytes.get(i)?);
                    i += 1;
                    match next {
                        0x01 => return Some((Datum::String(String::from_utf8(raw).ok()?), i)),
                        0xFF => raw.push(0x00),
                        _ => return None,
                    }
                }
            }
        }
        DataType::Bit(width) => Some((
            Datum::Bit {
                value: read_u64()?,
                width: *width,
            },
            9,
        )),
        DataType::Float | DataType::Double => Some((Datum::Float(unfloat_bits(read_u64()?)), 9)),
        DataType::Decimal { scale, .. } => {
            let sign = norm(*bytes.get(1)?);
            match sign {
                0x01 => Some((
                    Datum::Decimal {
                        value: 0,
                        scale: *scale,
                    },
                    2,
                )),
                0x00 | 0x02 => {
                    if bytes.len() < 7 {
                        return None;
                    }
                    let neg = sign == 0x00;
                    let dbyte = |idx: usize| -> Option<u8> {
                        let b = norm(*bytes.get(idx)?);
                        Some(if neg { !b } else { b })
                    };
                    let exp_arr = [dbyte(2)?, dbyte(3)?, dbyte(4)?, dbyte(5)?];
                    let before_point = (u32::from_be_bytes(exp_arr) ^ (1 << 31)) as i32;
                    let mut digits = Vec::new();
                    let mut i = 6;
                    loop {
                        let b = dbyte(i)?;
                        i += 1;
                        if b == 0x00 {
                            break;
                        }
                        let digit = b.checked_sub(1)?;
                        if digit > 9 {
                            return None;
                        }
                        digits.push(digit);
                    }
                    let target_len = before_point.checked_add(i32::from(*scale))?;
                    if target_len < digits.len() as i32 {
                        return None;
                    }
                    let mut value: i128 = 0;
                    for d in &digits {
                        value = value.checked_mul(10)?.checked_add(i128::from(*d))?;
                    }
                    let trailing_zeros = (target_len as usize).saturating_sub(digits.len());
                    for _ in 0..trailing_zeros {
                        value = value.checked_mul(10)?;
                    }
                    if neg {
                        value = value.checked_neg()?;
                    }
                    Some((
                        Datum::Decimal {
                            value,
                            scale: *scale,
                        },
                        i,
                    ))
                }
                _ => None,
            }
        }
        DataType::Varchar(_) | DataType::Text | DataType::Blob | DataType::Geometry => {
            let mut out = Vec::new();
            let mut i = 1;
            loop {
                let b = norm(*bytes.get(i)?);
                i += 1;
                if b != 0x00 {
                    out.push(b);
                    continue;
                }
                let next = norm(*bytes.get(i)?);
                i += 1;
                match next {
                    0x01 => break,
                    0xFF => out.push(0x00),
                    _ => return None,
                }
            }
            match data_type {
                DataType::Varchar(_) | DataType::Text => {
                    String::from_utf8(out).ok().map(|s| (Datum::String(s), i))
                }
                DataType::Blob => Some((Datum::Bytes(out), i)),
                DataType::Geometry => Some((Datum::Geometry(out), i)),
                _ => unreachable!(),
            }
        }
        DataType::Json => None,
    }
}

/// Convert a SQL string into its numeric [`Datum`] representation under MySQL
/// implicit string-to-number comparison rules (exact `Decimal` when representable,
/// else `Float`).
pub(crate) fn string_as_sql_datum(text: &str) -> Datum {
    let s_datum = Datum::String(text.to_string());
    match exact_decimal(&s_datum) {
        Some(Ok(dec)) => dec,
        _ => Datum::Float(number_in(text).parse::<f64>().unwrap_or(0.0)),
    }
}

/// Compare a numeric (or boolean) [`Datum`] against a SQL string under MySQL's
/// implicit string-to-number comparison rules, matching [`for_lookup`].
pub(crate) fn compare_numeric_and_string(num: &Datum, text: &str) -> Ordering {
    if let Datum::Float(f) = num {
        let a = if *f == 0.0 { 0.0 } else { *f };
        let parsed = number_in(text).parse::<f64>().unwrap_or(0.0);
        let b = if parsed == 0.0 { 0.0 } else { parsed };
        return a.total_cmp(&b);
    }
    let coerced_num = match num {
        Datum::Bool(b) => Datum::Int(i64::from(*b)),
        other => other.clone(),
    };
    let s_datum = Datum::String(text.to_string());
    match exact_decimal(&s_datum) {
        Some(Ok(dec)) => coerced_num.cmp_collated(&dec, CollationId::Binary),
        // String's numeric value overflows i128 on `side`, so `num` lies on the opposite side.
        Some(Err(side)) => side.reverse(),
        None => {
            let a = coerced_num.numeric_as_f64().unwrap_or(0.0);
            let parsed = number_in(text).parse::<f64>().unwrap_or(0.0);
            let a = if a == 0.0 { 0.0 } else { a };
            let b = if parsed == 0.0 { 0.0 } else { parsed };
            a.total_cmp(&b)
        }
    }
}

/// Advance past one key part encoded with `encode_part`, returning
/// `(bytes_consumed, is_null)`. Returns `None` if `bytes` is truncated or
/// malformed for `(data_type, descending)`.
pub fn skip_part(bytes: &[u8], data_type: &DataType, descending: bool) -> Option<(usize, bool)> {
    let norm = |b: u8| if descending { !b } else { b };
    let presence = norm(*bytes.first()?);
    if presence == ABSENT {
        return Some((1, true));
    }
    if presence != PRESENT && !(presence == PRESENT_TIMESTAMP && *data_type == DataType::Timestamp)
    {
        return None;
    }
    match data_type {
        DataType::Boolean => (bytes.len() >= 2).then_some((2, false)),
        DataType::TinyInt
        | DataType::SmallInt
        | DataType::Int
        | DataType::BigInt
        | DataType::BigIntUnsigned
        | DataType::Float
        | DataType::Double
        | DataType::Bit(_) => (bytes.len() >= 9).then_some((9, false)),
        DataType::Timestamp => {
            if presence == PRESENT_TIMESTAMP {
                (bytes.len() >= 9).then_some((9, false))
            } else {
                let mut i = 1;
                while i < bytes.len() {
                    let b = norm(bytes[i]);
                    i += 1;
                    if b != 0x00 {
                        continue;
                    }
                    let next = norm(*bytes.get(i)?);
                    i += 1;
                    match next {
                        0x01 => return Some((i, false)),
                        0xFF => continue,
                        _ => return None,
                    }
                }
                None
            }
        }
        DataType::Decimal { .. } => {
            let sign = norm(*bytes.get(1)?);
            match sign {
                0x01 => Some((2, false)), // ZERO
                0x00 | 0x02 => {
                    // NEGATIVE (0x00, bytes after sign inverted -> terminator 0xFF)
                    // or POSITIVE (0x02, terminator 0x00).
                    if bytes.len() < 7 {
                        return None;
                    }
                    let term = if sign == 0x00 { 0xFF } else { 0x00 };
                    let mut i = 6; // 1 presence + 1 sign + 4 exponent
                    while i < bytes.len() {
                        if norm(bytes[i]) == term {
                            return Some((i + 1, false));
                        }
                        i += 1;
                    }
                    None
                }
                _ => None,
            }
        }
        DataType::Varchar(_)
        | DataType::Text
        | DataType::Blob
        | DataType::Json
        | DataType::Geometry => {
            let mut i = 1;
            while i < bytes.len() {
                let b = norm(bytes[i]);
                i += 1;
                if b != 0x00 {
                    continue;
                }
                let next = norm(*bytes.get(i)?);
                i += 1;
                match next {
                    0x01 => return Some((i, false)),
                    0xFF => continue,
                    _ => return None,
                }
            }
            None
        }
    }
}

/// Which way a value that the key column cannot hold is moved to one it can.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Toward {
    /// The nearest value of the column's type that is not below it.
    Above,
    /// The nearest value of the column's type that is not above it.
    Below,
}

/// A looked-up value in the key column's type.
#[derive(Debug, Clone, PartialEq)]
pub enum Lookup {
    /// The column can hold exactly this value.
    Exact(Datum),
    /// The column cannot hold the value; this is the nearest it can, on the
    /// side asked for. No row has the value itself.
    Nearest(Datum),
    /// The value lies beyond every value the column can hold, on this side.
    Beyond(Ordering),
}

/// Put `datum` in the type of a key column of type `column`, to look it up
/// or to bound a range. `toward` says which neighbour to take where the
/// column cannot hold the value (2.5 in an integer column: 3 above, 2
/// below).
pub fn for_lookup(datum: Datum, column: &DataType, toward: Toward) -> Lookup {
    let integer = matches!(
        column,
        DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt
    );
    let unsigned = matches!(column, DataType::BigIntUnsigned);
    if integer || unsigned {
        return match whole_number(&datum, toward) {
            Some((whole, exact)) => {
                let in_type = if unsigned {
                    u64::try_from(whole)
                        .map(Datum::UnsignedInt)
                        .map_err(|_| whole < 0)
                } else {
                    i64::try_from(whole).map(Datum::Int).map_err(|_| whole < 0)
                };
                match (in_type, exact) {
                    (Ok(datum), true) => Lookup::Exact(datum),
                    (Ok(datum), false) => Lookup::Nearest(datum),
                    (Err(true), _) => Lookup::Beyond(Ordering::Less),
                    (Err(false), _) => Lookup::Beyond(Ordering::Greater),
                }
            }
            None => convert(datum, column),
        };
    }
    if let DataType::Bit(width) = *column {
        let max_val: u64 = if width >= 64 {
            u64::MAX
        } else {
            (1u64 << width) - 1
        };
        return match whole_number(&datum, toward) {
            Some((whole, exact)) => {
                if whole < 0 {
                    Lookup::Beyond(Ordering::Less)
                } else if whole > i128::from(max_val) {
                    Lookup::Beyond(Ordering::Greater)
                } else {
                    let d = Datum::Bit {
                        value: whole as u64,
                        width,
                    };
                    if exact {
                        Lookup::Exact(d)
                    } else {
                        Lookup::Nearest(d)
                    }
                }
            }
            None => convert(datum, column),
        };
    }
    if matches!(column, DataType::Decimal { .. }) {
        // A decimal key orders by value whatever its scale, so the value
        // is looked up as it is, never rounded to the column's scale: 2.5
        // then lies between the keys 2 and 3, and equals neither.
        return match exact_decimal(&datum) {
            Some(Ok(decimal)) => Lookup::Exact(decimal),
            Some(Err(side)) => Lookup::Beyond(side),
            None => convert(datum, column),
        };
    }
    if matches!(column, DataType::Timestamp) {
        return for_lookup_temporal(datum, crate::catalog::TemporalKind::DateTime, 0);
    }
    convert(datum, column)
}

/// Normalize a lookup/bound value for a `DATE`/`DATETIME(fsp)`/`TIMESTAMP(fsp)`
/// key column without rounding away fractional seconds.
pub fn for_lookup_temporal(datum: Datum, kind: crate::catalog::TemporalKind, fsp: u8) -> Lookup {
    let raw = match &datum {
        Datum::String(s) => s.clone(),
        Datum::Timestamp(_) => datum.to_display_string(),
        Datum::Int(0) | Datum::UnsignedInt(0) => {
            let zero = if matches!(kind, crate::catalog::TemporalKind::Date) {
                "0000-00-00".to_string()
            } else if fsp > 0 {
                format!("0000-00-00 00:00:00.{}", "0".repeat(fsp.min(6) as usize))
            } else {
                "0000-00-00 00:00:00".to_string()
            };
            return Lookup::Exact(Datum::String(zero));
        }
        _ => datum.to_display_string(),
    };
    match super::coerce::normalize_temporal_for_compare(&raw, kind, fsp) {
        Ok(parsed) => Lookup::Exact(Datum::String(parsed.formatted)),
        Err(_) => Lookup::Exact(datum),
    }
}

/// Like [`for_bound`], but preserves fractional seconds and pads to the
/// temporal column's `(kind, fsp)` precision.
pub fn for_bound_temporal(
    value: Datum,
    inclusive: bool,
    kind: crate::catalog::TemporalKind,
    fsp: u8,
    lower: bool,
) -> Bound {
    if value.is_null() {
        return Bound::Nothing;
    }
    let _ = lower;
    match for_lookup_temporal(value, kind, fsp) {
        Lookup::Exact(v) => Bound::At {
            value: v,
            inclusive,
        },
        Lookup::Nearest(v) => Bound::At {
            value: v,
            inclusive: true,
        },
        Lookup::Beyond(_) => Bound::Nothing,
    }
}

/// A number as a decimal of exactly its value. `Err` says on which side
/// of every decimal it lies when it is too large to be one; `None` is for
/// what is not a number (or is one already in the column's own kind).
fn exact_decimal(datum: &Datum) -> Option<Result<Datum, Ordering>> {
    let text = match datum {
        Datum::Float(value) if value.is_finite() => value.to_string(),
        Datum::Float(value) if value.is_infinite() => {
            return Some(Err(if *value > 0.0 {
                Ordering::Greater
            } else {
                Ordering::Less
            }))
        }
        Datum::String(text) => number_in(text).into_owned(),
        _ => return None,
    };
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.as_str()),
    };
    let beyond = if negative {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let fraction = fraction.trim_end_matches('0');
    let Ok(scale) = u8::try_from(fraction.len()) else {
        // More digits after the point than a decimal carries: not one this
        // function can give exactly.
        return None;
    };
    match format!("{whole}{fraction}").parse::<i128>() {
        Ok(value) => Some(Ok(Datum::Decimal {
            value: if negative { -value } else { value },
            scale,
        })),
        Err(_) => Some(Err(beyond)),
    }
}

/// The longest beginning of `text` that is a number: an optional sign,
/// digits with an optional point among them, and an exponent if one is
/// written out in full. Empty if `text` does not begin with a number. One
/// pass over the text, however long it is.
fn numeric_prefix(text: &str) -> &str {
    let bytes = text.as_bytes();
    let digits = |from: usize| {
        bytes[from..]
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count()
    };
    let mut end = usize::from(matches!(bytes.first(), Some(b'-' | b'+')));
    let whole = digits(end);
    end += whole;
    let mut fraction = 0;
    if bytes.get(end) == Some(&b'.') {
        fraction = digits(end + 1);
        // A point with no digit on either side is not part of a number.
        if whole + fraction > 0 {
            end += 1 + fraction;
        }
    }
    if whole + fraction == 0 {
        return "";
    }
    if matches!(bytes.get(end), Some(b'e' | b'E')) {
        let sign = usize::from(matches!(bytes.get(end + 1), Some(b'-' | b'+')));
        let exponent = digits(end + 1 + sign);
        if exponent > 0 {
            end += 1 + sign + exponent;
        }
    }
    &text[..end]
}

/// The number a string is compared as, as MySQL reads it: the number it
/// begins with, or zero if it begins with none. Written without an
/// exponent, it is given digit for digit; with one, as the floating-point
/// value it reads as (`inf` if that is beyond them).
fn number_in(text: &str) -> std::borrow::Cow<'_, str> {
    let number = numeric_prefix(text.trim_start());
    let number = number.strip_prefix('+').unwrap_or(number);
    if number.is_empty() {
        return std::borrow::Cow::Borrowed("0");
    }
    if !number.contains(['e', 'E']) {
        return std::borrow::Cow::Borrowed(number);
    }
    let value = number.parse::<f64>().unwrap_or(0.0);
    std::borrow::Cow::Owned(value.to_string())
}

/// The value to look a single row up by, in the key column's type; `None`
/// if the column cannot hold the value, so that no row has it. Without a
/// type (executors run without a catalog) the value is taken as it is.
pub fn for_point(datum: Datum, column: Option<&DataType>) -> Option<Datum> {
    // Nothing equals NULL.
    if datum.is_null() {
        return None;
    }
    match column {
        None => Some(datum),
        Some(column) => match for_lookup(datum, column, Toward::Above) {
            Lookup::Exact(datum) => Some(datum),
            Lookup::Nearest(_) | Lookup::Beyond(_) => None,
        },
    }
}

/// One end of a range of keys.
#[derive(Debug, Clone, PartialEq)]
pub enum Bound {
    /// From or to this value, itself included or not.
    At { value: Datum, inclusive: bool },
    /// No limit on this side.
    Open,
    /// Nothing lies within the range on this side: the range is empty.
    Nothing,
}

/// The lower (`lower`) or upper end of a range, given as `value` and
/// whether the range includes it, in the key column's type. A lower bound
/// of `> 2.5` on an integer column is `>= 3`.
pub fn for_bound(value: Datum, inclusive: bool, column: Option<&DataType>, lower: bool) -> Bound {
    // No key is above, below or equal to NULL.
    if value.is_null() {
        return Bound::Nothing;
    }
    let Some(column) = column else {
        return Bound::At { value, inclusive };
    };
    let toward = if lower { Toward::Above } else { Toward::Below };
    match for_lookup(value, column, toward) {
        Lookup::Exact(value) => Bound::At { value, inclusive },
        // The nearest value on the range's side is in the range.
        Lookup::Nearest(value) => Bound::At {
            value,
            inclusive: true,
        },
        Lookup::Beyond(side) => {
            // Beyond the column's values on the side the range extends
            // from: the range covers nothing. On the other: no limit.
            let outside = if lower {
                Ordering::Greater
            } else {
                Ordering::Less
            };
            if side == outside {
                Bound::Nothing
            } else {
                Bound::Open
            }
        }
    }
}

/// The column's own conversion, as an insert would apply it. A value it
/// cannot convert is left as it is: it then matches no stored key.
fn convert(datum: Datum, column: &DataType) -> Lookup {
    match super::eval::coerce_to_column_type(datum.clone(), column) {
        Ok(converted) => Lookup::Exact(converted),
        Err(_) => Lookup::Exact(datum),
    }
}

/// A number as a whole number, moved `toward` if it has a fraction, and
/// whether it was whole to begin with. `None` for what is not a number.
fn whole_number(datum: &Datum, toward: Toward) -> Option<(i128, bool)> {
    match datum {
        Datum::Int(value) => Some((i128::from(*value), true)),
        Datum::UnsignedInt(value) | Datum::Bit { value, .. } => Some((i128::from(*value), true)),
        Datum::Bool(value) => Some((i128::from(*value), true)),
        Datum::Float(value) => {
            if value.is_nan() {
                return None;
            }
            let moved = match toward {
                Toward::Above => value.ceil(),
                Toward::Below => value.floor(),
            };
            // Beyond what any integer column holds either way: the caller
            // finds it out of range from the sign and size.
            let whole = if moved >= 1.0e38 {
                i128::MAX
            } else if moved <= -1.0e38 {
                i128::MIN
            } else {
                moved as i128
            };
            Some((whole, moved == *value))
        }
        // A string is compared with a number as the number it reads as.
        Datum::String(_) => match exact_decimal(datum)? {
            Ok(decimal) => whole_number(&decimal, toward),
            Err(Ordering::Less) => Some((i128::MIN, false)),
            Err(_) => Some((i128::MAX, false)),
        },
        Datum::Decimal { value, scale } => {
            let unit = 10i128.checked_pow(u32::from(*scale))?;
            let below = value.div_euclid(unit);
            let exact = value.rem_euclid(unit) == 0;
            let whole = match toward {
                Toward::Above if !exact => below + 1,
                _ => below,
            };
            Some((whole, exact))
        }
        _ => None,
    }
}

/// Comparison domain for [`CanonicalKey`].
///
/// Separates SQL comparison semantics (such as MySQL's `DOUBLE` promotion when
/// floats meet integers or decimals, and collation-aware string comparison)
/// from raw [`Datum`] storage values so hash sets, hash joins, `GROUP BY`,
/// `DISTINCT`, `WINDOW`, and prepared `IN` sets all satisfy `Eq + Ord + Hash`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyDomain {
    /// General value domain: exact numeric equivalence plus `collation` for strings.
    Generic(CollationId),
    /// Floating-point comparison domain (MySQL `DOUBLE` promotion).
    Float,
    /// Exact numeric domain (`Int`, `UnsignedInt`, `Bit`, `Decimal`, exact `Float`).
    ExactNumeric,
    /// Collation-aware string domain.
    String(CollationId),
}

/// Canonical, collation-aware comparison and hash key derived from a [`Datum`].
///
/// Two keys compare equal if and only if they represent the same SQL value in
/// their [`KeyDomain`], and their `Ord` and `Hash` implementations are
/// guaranteed consistent with `Eq`.
#[derive(Debug, Clone)]
pub struct CanonicalKey(CanonicalKeyRepr);

#[derive(Debug, Clone)]
enum CanonicalKeyRepr {
    Null,
    Bool(bool),
    Number(ExactNum),
    FloatBits(u64),
    String(Vec<u8>),
    Bytes(Vec<u8>),
    Timestamp(i64),
    Json(serde_json::Value),
    Geometry(Vec<u8>),
}

impl CanonicalKey {
    /// True if this key wraps a JSON value.
    pub fn is_json(&self) -> bool {
        matches!(self.0, CanonicalKeyRepr::Json(_))
    }

    /// Build a canonical key in the general domain using `collation` for strings.
    pub fn from_datum(datum: &Datum, collation: CollationId) -> Self {
        if let Some(num) = ExactNum::from_datum(datum) {
            return Self(CanonicalKeyRepr::Number(num));
        }
        let repr = match datum {
            Datum::Null => CanonicalKeyRepr::Null,
            Datum::Bool(b) => CanonicalKeyRepr::Bool(*b),
            Datum::String(s) => {
                if collation == CollationId::Binary {
                    CanonicalKeyRepr::Bytes(s.as_bytes().to_vec())
                } else {
                    let mut sort_key = Vec::with_capacity(s.len());
                    collation.sort_key(s, &mut sort_key);
                    CanonicalKeyRepr::String(sort_key)
                }
            }
            Datum::Bytes(b) => CanonicalKeyRepr::Bytes(b.clone()),
            Datum::Timestamp(t) => CanonicalKeyRepr::Timestamp(*t),
            Datum::Json(v) => CanonicalKeyRepr::Json(v.clone()),
            Datum::Geometry(g) => CanonicalKeyRepr::Geometry(g.clone()),
            Datum::Int(_)
            | Datum::UnsignedInt(_)
            | Datum::Float(_)
            | Datum::Bit { .. }
            | Datum::Decimal { .. } => unreachable!(),
        };
        Self(repr)
    }

    /// Build a canonical key for a slice of datums using a single `collation`.
    pub fn from_row(values: &[Datum], collation: CollationId) -> Vec<Self> {
        values
            .iter()
            .map(|d| Self::from_datum(d, collation))
            .collect()
    }

    /// Build a canonical key for a slice of datums where each position has its
    /// own [`CollationId`] (falling back to `CollationId::DEFAULT` if shorter).
    pub fn from_row_collated(values: &[Datum], collations: &[CollationId]) -> Vec<Self> {
        values
            .iter()
            .enumerate()
            .map(|(i, d)| {
                let col = collations.get(i).copied().unwrap_or(CollationId::DEFAULT);
                Self::from_datum(d, col)
            })
            .collect()
    }

    /// Build a canonical key in a specific comparison `domain`.
    /// Returns `None` when `datum` cannot match any value in `domain`.
    pub fn from_datum_in_domain(datum: &Datum, domain: KeyDomain) -> Option<Self> {
        match domain {
            KeyDomain::Generic(collation) => Some(Self::from_datum(datum, collation)),
            KeyDomain::Float => {
                let f = datum.numeric_as_f64()?;
                let normalized = if f.is_nan() {
                    return None;
                } else if f == 0.0 {
                    0.0f64.to_bits()
                } else {
                    f.to_bits()
                };
                Some(Self(CanonicalKeyRepr::FloatBits(normalized)))
            }
            KeyDomain::ExactNumeric => {
                ExactNum::from_datum(datum).map(|n| Self(CanonicalKeyRepr::Number(n)))
            }
            KeyDomain::String(collation) => match datum {
                Datum::String(s) => {
                    let mut sort_key = Vec::with_capacity(s.len());
                    collation.sort_key(s, &mut sort_key);
                    Some(Self(CanonicalKeyRepr::String(sort_key)))
                }
                _ => None,
            },
        }
    }

    /// Returns `true` if this key represents SQL `NULL`.
    pub fn is_null(&self) -> bool {
        matches!(self.0, CanonicalKeyRepr::Null)
    }

    /// Approximate memory footprint in bytes (stack + owned heap buffer).
    pub fn approx_bytes(&self) -> usize {
        let heap = match &self.0 {
            CanonicalKeyRepr::String(b)
            | CanonicalKeyRepr::Bytes(b)
            | CanonicalKeyRepr::Geometry(b) => b.capacity(),
            CanonicalKeyRepr::Json(_) => 64,
            _ => 0,
        };
        std::mem::size_of::<Self>() + heap
    }

    /// Project a numeric key into the `KeyDomain::Float` domain (matching
    /// MySQL `DOUBLE` promotion when a `Float` probes an exact numeric set).
    pub(crate) fn to_float_key(&self) -> Option<Self> {
        let f = match &self.0 {
            CanonicalKeyRepr::Number(n) => n.to_f64(),
            CanonicalKeyRepr::FloatBits(bits) => f64::from_bits(*bits),
            _ => return None,
        };
        let bits = if f.is_nan() {
            f64::NAN.to_bits()
        } else if f == 0.0 {
            0.0f64.to_bits()
        } else {
            f.to_bits()
        };
        Some(Self(CanonicalKeyRepr::FloatBits(bits)))
    }

    fn rank(&self) -> u8 {
        match self.0 {
            CanonicalKeyRepr::Null => 0,
            CanonicalKeyRepr::Bool(_) => 1,
            CanonicalKeyRepr::Number(_) => 2,
            CanonicalKeyRepr::FloatBits(_) => 3,
            CanonicalKeyRepr::String(_) => 4,
            CanonicalKeyRepr::Bytes(_) => 5,
            CanonicalKeyRepr::Timestamp(_) => 6,
            CanonicalKeyRepr::Json(_) => 7,
            CanonicalKeyRepr::Geometry(_) => 8,
        }
    }
}

impl PartialEq for CanonicalKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for CanonicalKey {}

impl PartialOrd for CanonicalKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CanonicalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        let rank_ord = self.rank().cmp(&other.rank());
        if rank_ord != Ordering::Equal {
            return rank_ord;
        }
        match (&self.0, &other.0) {
            (CanonicalKeyRepr::Null, CanonicalKeyRepr::Null) => Ordering::Equal,
            (CanonicalKeyRepr::Bool(a), CanonicalKeyRepr::Bool(b)) => a.cmp(b),
            (CanonicalKeyRepr::Number(a), CanonicalKeyRepr::Number(b)) => a.cmp(b),
            (CanonicalKeyRepr::FloatBits(a), CanonicalKeyRepr::FloatBits(b)) => {
                f64::from_bits(*a).total_cmp(&f64::from_bits(*b))
            }
            (CanonicalKeyRepr::String(a), CanonicalKeyRepr::String(b)) => a.cmp(b),
            (CanonicalKeyRepr::Bytes(a), CanonicalKeyRepr::Bytes(b)) => a.cmp(b),
            (CanonicalKeyRepr::Timestamp(a), CanonicalKeyRepr::Timestamp(b)) => a.cmp(b),
            (CanonicalKeyRepr::Json(a), CanonicalKeyRepr::Json(b)) => cmp_json(a, b),
            (CanonicalKeyRepr::Geometry(a), CanonicalKeyRepr::Geometry(b)) => a.cmp(b),
            _ => unreachable!(),
        }
    }
}

impl Hash for CanonicalKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.rank().hash(state);
        match &self.0 {
            CanonicalKeyRepr::Null => {}
            CanonicalKeyRepr::Bool(b) => b.hash(state),
            CanonicalKeyRepr::Number(n) => n.hash(state),
            CanonicalKeyRepr::FloatBits(bits) => bits.hash(state),
            CanonicalKeyRepr::String(s) => s.hash(state),
            CanonicalKeyRepr::Bytes(b) | CanonicalKeyRepr::Geometry(b) => b.hash(state),
            CanonicalKeyRepr::Timestamp(t) => t.hash(state),
            CanonicalKeyRepr::Json(v) => hash_json(v, state),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key_of(datum: &Datum) -> Vec<u8> {
        let mut key = Vec::new();
        encode_part(&mut key, datum, &KeyPart::PLAIN);
        key
    }

    /// The keys of `values`, which are given in ascending order, ascend;
    /// equal values give equal keys.
    fn assert_ascending(values: &[Datum]) {
        for pair in values.windows(2) {
            let (low, high) = (key_of(&pair[0]), key_of(&pair[1]));
            assert!(low < high, "{:?} is not below {:?}", pair[0], pair[1]);
        }
        let descending = KeyPart {
            descending: true,
            ..KeyPart::PLAIN
        };
        for pair in values.windows(2) {
            let (mut low, mut high) = (Vec::new(), Vec::new());
            encode_part(&mut low, &pair[0], &descending);
            encode_part(&mut high, &pair[1], &descending);
            assert!(low > high, "descending: {:?} and {:?}", pair[0], pair[1]);
        }
    }

    fn decimal(text: &str) -> Datum {
        let negative = text.starts_with('-');
        let text = text.trim_start_matches('-');
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let value: i128 = format!("{whole}{fraction}").parse().unwrap();
        Datum::Decimal {
            value: if negative { -value } else { value },
            scale: fraction.len() as u8,
        }
    }

    #[test]
    fn integers_sort() {
        assert_ascending(&[
            Datum::Null,
            Datum::Int(i64::MIN),
            Datum::Int(-65_536),
            Datum::Int(-1),
            Datum::Int(0),
            Datum::Int(1),
            Datum::Int(255),
            Datum::Int(256),
            Datum::Int(i64::MAX),
        ]);
        assert_ascending(&[
            Datum::Null,
            Datum::UnsignedInt(0),
            Datum::UnsignedInt(1 << 40),
            Datum::UnsignedInt(u64::MAX),
        ]);
        assert_ascending(&[
            Datum::Timestamp(-1),
            Datum::Timestamp(0),
            Datum::Timestamp(1_700_000_000_000),
        ]);
    }

    #[test]
    fn floats_sort() {
        assert_ascending(&[
            Datum::Null,
            Datum::Float(f64::NEG_INFINITY),
            Datum::Float(-1.0e300),
            Datum::Float(-250.5),
            Datum::Float(-2.5),
            Datum::Float(-1.0),
            Datum::Float(-1.0e-300),
            Datum::Float(0.0),
            Datum::Float(1.0e-300),
            Datum::Float(0.5),
            Datum::Float(3.0),
            Datum::Float(100.25),
            Datum::Float(f64::INFINITY),
        ]);
        assert_eq!(key_of(&Datum::Float(-0.0)), key_of(&Datum::Float(0.0)));
    }

    #[test]
    fn decimals_sort_whatever_their_scale() {
        assert_ascending(&[
            Datum::Null,
            decimal("-1000000.10"),
            decimal("-1000.50"),
            decimal("-999.999"),
            decimal("-10.25"),
            decimal("-10.2"),
            decimal("-1"),
            decimal("-0.5"),
            decimal("-0.01"),
            decimal("-0.001"),
            decimal("0"),
            decimal("0.001"),
            decimal("0.01"),
            decimal("0.099"),
            decimal("0.1"),
            decimal("0.99"),
            decimal("1"),
            decimal("1.5"),
            decimal("7"),
            decimal("9.99"),
            decimal("10"),
            decimal("10.01"),
            decimal("65536.00"),
            decimal("1000000.10"),
        ]);
        assert_eq!(key_of(&decimal("1.5")), key_of(&decimal("1.500")));
        assert_eq!(key_of(&decimal("0")), key_of(&decimal("0.00")));
        assert_eq!(key_of(&decimal("-20")), key_of(&decimal("-20.0")));
    }

    #[test]
    fn strings_and_bytes_sort_and_none_starts_another() {
        let texts = [
            "", "\0", "\0\0", "\0a", "a", "a\0", "a\0b", "aa", "ab", "b", "é",
        ];
        let values: Vec<Datum> = texts.iter().map(|t| Datum::String(t.to_string())).collect();
        assert_ascending(&values);
        for a in &values {
            for b in &values {
                if a != b {
                    assert!(
                        !key_of(b).starts_with(&key_of(a)),
                        "the key of {a:?} starts the key of {b:?}"
                    );
                }
            }
        }
        assert_ascending(&[
            Datum::Bytes(vec![]),
            Datum::Bytes(vec![0]),
            Datum::Bytes(vec![0, 0xFF]),
            Datum::Bytes(vec![1]),
            Datum::Bytes(vec![0xFF]),
            Datum::Bytes(vec![0xFF, 0]),
        ]);
    }

    #[test]
    fn a_prefix_takes_the_first_characters() {
        let part = KeyPart {
            prefix: Some(2),
            ..KeyPart::PLAIN
        };
        let mut long = Vec::new();
        encode_part(&mut long, &Datum::String("héllo".into()), &part);
        let mut short = Vec::new();
        encode_part(&mut short, &Datum::String("hé".into()), &part);
        assert_eq!(long, short);
    }

    #[test]
    fn several_parts_sort_part_by_part() {
        let key = |a: &str, b: i64| {
            let mut key = Vec::new();
            encode_part(&mut key, &Datum::String(a.into()), &KeyPart::PLAIN);
            encode_part(&mut key, &Datum::Int(b), &KeyPart::PLAIN);
            key
        };
        // "a" with a large number sorts before "ab" with a small one.
        assert!(key("a", 1_000_000) < key("ab", -5));
        assert!(key("a", -5) < key("a", 3));
    }

    #[test]
    fn a_looked_up_value_takes_the_columns_type() {
        use Toward::{Above, Below};
        let int = DataType::Int;
        assert_eq!(
            for_lookup(Datum::Float(3.0), &int, Above),
            Lookup::Exact(Datum::Int(3))
        );
        assert_eq!(
            for_lookup(Datum::Float(2.5), &int, Above),
            Lookup::Nearest(Datum::Int(3))
        );
        assert_eq!(
            for_lookup(Datum::Float(2.5), &int, Below),
            Lookup::Nearest(Datum::Int(2))
        );
        assert_eq!(
            for_lookup(decimal("-2.5"), &int, Above),
            Lookup::Nearest(Datum::Int(-2))
        );
        assert_eq!(
            for_lookup(decimal("-2.5"), &int, Below),
            Lookup::Nearest(Datum::Int(-3))
        );
        assert_eq!(
            for_lookup(decimal("7.00"), &int, Below),
            Lookup::Exact(Datum::Int(7))
        );
        assert_eq!(
            for_lookup(Datum::UnsignedInt(u64::MAX), &DataType::BigInt, Above),
            Lookup::Beyond(Ordering::Greater)
        );
        assert_eq!(
            for_lookup(Datum::Int(-1), &DataType::BigIntUnsigned, Above),
            Lookup::Beyond(Ordering::Less)
        );
        assert_eq!(
            for_lookup(Datum::Int(5), &DataType::BigIntUnsigned, Above),
            Lookup::Exact(Datum::UnsignedInt(5))
        );
        assert_eq!(
            for_lookup(Datum::Float(1.0e300), &int, Below),
            Lookup::Beyond(Ordering::Greater)
        );
        // An integer looked up in a float column is that float.
        assert_eq!(
            for_lookup(Datum::Int(-3), &DataType::Double, Above),
            Lookup::Exact(Datum::Float(-3.0))
        );
    }

    #[test]
    fn a_number_is_looked_up_in_a_decimal_key_as_itself() {
        let column = DataType::Decimal {
            precision: 10,
            scale: 0,
        };
        let decimal = |value, scale| Datum::Decimal { value, scale };
        // Not rounded to the column's scale.
        assert_eq!(
            for_lookup(Datum::Float(2.5), &column, Toward::Above),
            Lookup::Exact(decimal(25, 1))
        );
        assert_eq!(
            for_lookup(Datum::Float(-0.125), &column, Toward::Below),
            Lookup::Exact(decimal(-125, 3))
        );
        assert_eq!(
            for_lookup(Datum::Float(3.0), &column, Toward::Above),
            Lookup::Exact(decimal(3, 0))
        );
        assert_eq!(
            for_lookup(Datum::String(" 1.50 ".into()), &column, Toward::Above),
            Lookup::Exact(decimal(15, 1))
        );
        // Too large to be a decimal: beyond them all.
        assert_eq!(
            for_lookup(Datum::Float(1.0e300), &column, Toward::Above),
            Lookup::Beyond(Ordering::Greater)
        );
        assert_eq!(
            for_lookup(Datum::Float(f64::NEG_INFINITY), &column, Toward::Above),
            Lookup::Beyond(Ordering::Less)
        );
        // 2.5 sorts between the keys 2 and 3.
        let (two, half, three) = (
            key_of(&decimal(2, 0)),
            key_of(&decimal(25, 1)),
            key_of(&decimal(3, 0)),
        );
        assert!(two < half && half < three);
    }

    #[test]
    fn a_string_is_looked_up_in_an_integer_key_as_the_number_it_reads_as() {
        let lookup =
            |text: &str, toward| for_lookup(Datum::String(text.into()), &DataType::Int, toward);
        assert_eq!(lookup("3", Toward::Above), Lookup::Exact(Datum::Int(3)));
        assert_eq!(lookup("3.0", Toward::Above), Lookup::Exact(Datum::Int(3)));
        assert_eq!(lookup("-7", Toward::Below), Lookup::Exact(Datum::Int(-7)));
        assert_eq!(lookup("2.7", Toward::Above), Lookup::Nearest(Datum::Int(3)));
        assert_eq!(lookup("2.7", Toward::Below), Lookup::Nearest(Datum::Int(2)));
        // As MySQL reads a string: the number it begins with, or zero.
        assert_eq!(
            lookup("12abc", Toward::Above),
            Lookup::Exact(Datum::Int(12))
        );
        assert_eq!(lookup("1e2", Toward::Above), Lookup::Exact(Datum::Int(100)));
        assert_eq!(lookup("abc", Toward::Above), Lookup::Exact(Datum::Int(0)));
        assert_eq!(
            lookup("99999999999999999999999999", Toward::Above),
            Lookup::Beyond(Ordering::Greater)
        );
    }

    #[test]
    fn null_is_no_key_and_bounds_nothing() {
        assert_eq!(for_point(Datum::Null, Some(&DataType::Int)), None);
        assert_eq!(for_point(Datum::Null, None), None);
        for lower in [true, false] {
            assert_eq!(
                for_bound(Datum::Null, true, Some(&DataType::Int), lower),
                Bound::Nothing
            );
            assert_eq!(for_bound(Datum::Null, false, None, lower), Bound::Nothing);
        }
    }

    #[test]
    fn the_number_a_string_begins_with() {
        for (text, number) in [
            ("12abc", "12"),
            ("-7.5e2x", "-7.5e2"),
            ("+3", "+3"),
            (".5", ".5"),
            ("5.", "5."),
            ("1e", "1"),
            ("1e+", "1"),
            ("1E-3 ", "1E-3"),
            ("1.2.3", "1.2"),
            ("", ""),
            ("-", ""),
            (".", ""),
            ("-.e5", ""),
            ("abc", ""),
            ("nan", ""),
            ("inf", ""),
            ("é1", ""),
        ] {
            assert_eq!(numeric_prefix(text), number, "{text:?}");
        }
        for (text, number) in [
            ("  12abc", "12"),
            ("+3", "3"),
            ("abc", "0"),
            ("", "0"),
            ("1e2", "100"),
            ("-1.5E1x", "-15"),
            ("1e999", "inf"),
            ("-1e999", "-inf"),
        ] {
            assert_eq!(number_in(text), number, "{text:?}");
        }
        let int =
            |text: &str| for_lookup(Datum::String(text.into()), &DataType::Int, Toward::Above);
        assert_eq!(int("1e999"), Lookup::Beyond(Ordering::Greater));
        assert_eq!(int("-1e999"), Lookup::Beyond(Ordering::Less));
        assert_eq!(int(".5"), Lookup::Nearest(Datum::Int(1)));
        assert_eq!(int("5."), Lookup::Exact(Datum::Int(5)));
        // A long string is read once: a megabyte of digits with a letter
        // at the end is its digits.
        let long = format!("{}x", "7".repeat(1 << 20));
        assert_eq!(numeric_prefix(&long).len(), 1 << 20);
        assert_eq!(
            for_lookup(Datum::String(long), &DataType::Int, Toward::Above),
            Lookup::Beyond(Ordering::Greater)
        );
    }

    #[test]
    fn canonical_key_respects_collation_and_domains() {
        use std::collections::HashSet;

        // Binary vs case-insensitive collation
        let bin_a = CanonicalKey::from_datum(&Datum::String("Foo".into()), CollationId::Binary);
        let bin_b = CanonicalKey::from_datum(&Datum::String("foo".into()), CollationId::Binary);
        assert_ne!(bin_a, bin_b);

        let ci_a =
            CanonicalKey::from_datum(&Datum::String("Foo".into()), CollationId::Utf8mb40900AiCi);
        let ci_b =
            CanonicalKey::from_datum(&Datum::String("foo".into()), CollationId::Utf8mb40900AiCi);
        assert_eq!(ci_a, ci_b);
        let mut set = HashSet::new();
        set.insert(ci_a);
        assert!(set.contains(&ci_b));

        // ExactNumeric domain matches Int, UnsignedInt, Bit, Decimal, exact Float
        let mut num_set = HashSet::new();
        num_set.insert(
            CanonicalKey::from_datum_in_domain(
                &Datum::Decimal {
                    value: 15,
                    scale: 1,
                },
                KeyDomain::ExactNumeric,
            )
            .unwrap(),
        );
        assert!(num_set.contains(
            &CanonicalKey::from_datum_in_domain(&Datum::Float(1.5), KeyDomain::ExactNumeric)
                .unwrap()
        ));

        // Float domain matches Decimal(1,1) and Float(0.1) under SQL DOUBLE rules
        let mut fset = HashSet::new();
        fset.insert(
            CanonicalKey::from_datum_in_domain(
                &Datum::Decimal { value: 1, scale: 1 },
                KeyDomain::Float,
            )
            .unwrap(),
        );
        assert!(fset.contains(
            &CanonicalKey::from_datum_in_domain(&Datum::Float(0.1), KeyDomain::Float).unwrap()
        ));

        // Bit in for_lookup
        assert_eq!(
            for_lookup(
                Datum::Bit { value: 7, width: 8 },
                &DataType::Int,
                Toward::Above
            ),
            Lookup::Exact(Datum::Int(7))
        );
    }

    #[test]
    fn skip_part_every_type_asc_desc_and_null() {
        let cases: Vec<(DataType, Datum)> = vec![
            (DataType::Boolean, Datum::Bool(false)),
            (DataType::Boolean, Datum::Bool(true)),
            (DataType::TinyInt, Datum::Int(-128)),
            (DataType::SmallInt, Datum::Int(32767)),
            (DataType::Int, Datum::Int(0)),
            (DataType::BigInt, Datum::Int(i64::MIN)),
            (DataType::BigIntUnsigned, Datum::UnsignedInt(u64::MAX)),
            (DataType::Float, Datum::Float(-0.0)),
            (DataType::Double, Datum::Float(3.25)),
            (DataType::Double, Datum::Float(f64::NEG_INFINITY)),
            (DataType::Timestamp, Datum::Timestamp(1_700_000_000_000)),
            (
                DataType::Bit(8),
                Datum::Bit {
                    value: 0xAA,
                    width: 8,
                },
            ),
            (
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                Datum::Decimal { value: 0, scale: 2 },
            ),
            (
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                Datum::Decimal {
                    value: 12345,
                    scale: 2,
                },
            ),
            (
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                Datum::Decimal {
                    value: -98765,
                    scale: 2,
                },
            ),
            (DataType::Varchar(32), Datum::String(String::new())),
            (DataType::Varchar(32), Datum::String("hello".to_string())),
            (DataType::Text, Datum::String("a\0b\0\0c".to_string())),
            (DataType::Blob, Datum::Bytes(vec![0x00, 0x01, 0xFF, 0x00])),
            (
                DataType::Json,
                Datum::Json(serde_json::json!({"k": [1, true, "z"]})),
            ),
            (DataType::Geometry, Datum::Geometry(vec![1, 0, 2, 0, 3])),
        ];

        let trailing = b"TRAILING_PK_SUFFIX";
        for descending in [false, true] {
            for (dt, datum) in &cases {
                let kp = KeyPart {
                    descending,
                    prefix: None,
                    collation: CollationId::Binary,
                };
                // Non-NULL value followed by trailing suffix bytes
                let mut buf = Vec::new();
                encode_part(&mut buf, datum, &kp);
                let part_len = buf.len();
                buf.extend_from_slice(trailing);
                assert_eq!(
                    skip_part(&buf, dt, descending),
                    Some((part_len, false)),
                    "failed for {dt:?} ({datum:?}) desc={descending}"
                );
                assert_eq!(&buf[part_len..], trailing);

                // NULL followed by trailing suffix bytes
                let mut null_buf = Vec::new();
                encode_part(&mut null_buf, &Datum::Null, &kp);
                null_buf.extend_from_slice(trailing);
                assert_eq!(
                    skip_part(&null_buf, dt, descending),
                    Some((1, true)),
                    "failed NULL for {dt:?} desc={descending}"
                );
                assert_eq!(&null_buf[1..], trailing);
            }
        }

        // Truncated inputs return None
        assert_eq!(skip_part(&[], &DataType::Int, false), None);
        assert_eq!(skip_part(&[0x01, 0x00], &DataType::Int, false), None);
        assert_eq!(skip_part(&[0x01, b'a', b'b'], &DataType::Text, false), None);
    }

    #[test]
    fn decode_part_roundtrips_every_decodable_type_asc_desc_and_null() {
        let cases: Vec<(DataType, Datum)> = vec![
            (DataType::Boolean, Datum::Bool(false)),
            (DataType::Boolean, Datum::Bool(true)),
            (DataType::TinyInt, Datum::Int(-128)),
            (DataType::SmallInt, Datum::Int(32767)),
            (DataType::Int, Datum::Int(-42)),
            (DataType::BigInt, Datum::Int(i64::MIN)),
            (DataType::BigInt, Datum::Int(i64::MAX)),
            (DataType::BigIntUnsigned, Datum::UnsignedInt(0)),
            (DataType::BigIntUnsigned, Datum::UnsignedInt(u64::MAX)),
            (DataType::Float, Datum::Float(0.0)),
            (DataType::Double, Datum::Float(-3.25)),
            (DataType::Double, Datum::Float(f64::INFINITY)),
            (DataType::Double, Datum::Float(f64::NEG_INFINITY)),
            (DataType::Timestamp, Datum::Timestamp(-1_000_000)),
            (DataType::Timestamp, Datum::Timestamp(1_700_000_000_000)),
            (
                DataType::Bit(8),
                Datum::Bit {
                    value: 0x5A,
                    width: 8,
                },
            ),
            (
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                Datum::Decimal { value: 0, scale: 2 },
            ),
            (
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                Datum::Decimal {
                    value: 150,
                    scale: 2,
                },
            ),
            (
                DataType::Decimal {
                    precision: 10,
                    scale: 3,
                },
                Datum::Decimal {
                    value: -98760,
                    scale: 3,
                },
            ),
            (DataType::Varchar(32), Datum::String(String::new())),
            (DataType::Varchar(32), Datum::String("hello".to_string())),
            (DataType::Text, Datum::String("a\0b\0\0c".to_string())),
            (DataType::Blob, Datum::Bytes(vec![0x00, 0x01, 0xFF, 0x00])),
            (DataType::Geometry, Datum::Geometry(vec![1, 0, 2, 0, 3])),
        ];

        let trailing = b"CLUSTERED_PK_SUFFIX";
        for descending in [false, true] {
            for (dt, datum) in &cases {
                assert!(is_decodable(dt, CollationId::Binary));
                let kp = KeyPart {
                    descending,
                    prefix: None,
                    collation: CollationId::Binary,
                };
                let mut buf = Vec::new();
                encode_part(&mut buf, datum, &kp);
                let part_len = buf.len();
                buf.extend_from_slice(trailing);
                let (decoded, consumed) = decode_part(&buf, dt, descending).unwrap_or_else(|| {
                    panic!("decode failed for {dt:?} ({datum:?}) desc={descending}")
                });
                assert_eq!(consumed, part_len);
                assert_eq!(&decoded, datum, "mismatch for {dt:?} desc={descending}");
                assert_eq!(&buf[consumed..], trailing);

                // NULL round-trip
                let mut null_buf = Vec::new();
                encode_part(&mut null_buf, &Datum::Null, &kp);
                null_buf.extend_from_slice(trailing);
                assert_eq!(
                    decode_part(&null_buf, dt, descending),
                    Some((Datum::Null, 1))
                );
            }
        }
        assert!(!is_decodable(&DataType::Json, CollationId::Binary));
        assert!(!is_decodable(
            &DataType::Varchar(32),
            CollationId::Utf8mb40900AiCi
        ));
        assert!(!is_decodable(&DataType::Text, CollationId::Utf8mb4Bin));
    }

    #[test]
    fn string_encoded_timestamp_key_skips_and_decodes_without_truncation() {
        let mut k1 = Vec::new();
        let mut k2 = Vec::new();
        encode_part(
            &mut k1,
            &Datum::String("1998-12-31".to_string()),
            &KeyPart::PLAIN,
        );
        encode_part(
            &mut k2,
            &Datum::String("1998-12-30".to_string()),
            &KeyPart::PLAIN,
        );
        let (len1, is_null1) = skip_part(&k1, &DataType::Timestamp, false).unwrap();
        let (len2, is_null2) = skip_part(&k2, &DataType::Timestamp, false).unwrap();
        assert!(!is_null1 && !is_null2);
        assert_eq!(len1, k1.len());
        assert_eq!(len2, k2.len());
        assert_ne!(&k1[..len1], &k2[..len2]);
        assert_eq!(
            decode_part(&k1, &DataType::Timestamp, false).unwrap().0,
            Datum::String("1998-12-31".to_string())
        );

        let mut k_ts = Vec::new();
        encode_part(
            &mut k_ts,
            &Datum::Timestamp(1_700_000_000_000),
            &KeyPart::PLAIN,
        );
        let (len_ts, is_null_ts) = skip_part(&k_ts, &DataType::Timestamp, false).unwrap();
        assert!(!is_null_ts && len_ts == 9);
        assert_eq!(
            decode_part(&k_ts, &DataType::Timestamp, false).unwrap().0,
            Datum::Timestamp(1_700_000_000_000)
        );
    }
}
