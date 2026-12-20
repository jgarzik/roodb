//! Multi-part `KeySpan` and `RangeSet` algebra over [`crate::executor::key`].
//!
//! Represents predicates over single-column and composite ordered keys (primary
//! keys today, and secondary indexes directly in IDX Step 11) as sorted,
//! disjoint, coalesced key spans. Supports:
//! - Exact type-boundary coercion via [`crate::executor::key::for_lookup`] and
//!   [`crate::executor::key::for_bound`]
//! - Discrete integer canonicalization (`x > 5` -> `x >= 6`, adjacent range
//!   merging `[1, 5] U [6, 10] = [1, 10]`, empty detection `x > 5 AND x < 6`)
//! - Composite (multi-part) equality prefixes + trailing range part, descending
//!   key parts, and prefix-truncated string/bytes parts
//! - Set intersection, union, overlapping-interval merging, and empty/full
//!   detection
//! - Storage byte-range encoding ([`crate::storage::KeyRange`])
//! - Proof-based residual filter tracking: drops conjuncts completely proven by
//!   the resulting storage access path while retaining unproven conjuncts (such
//!   as prefix-truncated parts, non-key columns, or lossy coercions).

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::catalog::DataType;
use crate::collation::CollationId;
use crate::executor::datum::Datum;
use crate::executor::encoding::{IndexId, ROWS};
use crate::executor::error::ExecutorResult;
use crate::executor::eval::eval_unary_op;
use crate::executor::exec_expr::{evaluate, EvalCtx, ExecExpr};
use crate::executor::key::{
    encode_part, encode_sort_key_part, for_bound, for_lookup, Bound, CanonicalKey, KeyPart, Lookup,
    Toward,
};
use crate::planner::logical::{BinaryOp, Literal, ResolvedExpr, UnaryOp};
use crate::storage::{merge_key_ranges, KeyRange};

/// Maximum number of spans produced by cross-product expansion on composite
/// `IN` predicates before falling back to a broader prefix span with residual.
pub const MAX_COMPOSITE_SPANS: usize = 200_000;

/// Specification of one column in an ordered key (PK or secondary index).
#[derive(Clone)]
pub struct KeyColumnSpec {
    /// Column position in the table's full row.
    pub col_index: usize,
    /// Declared column data type.
    pub data_type: DataType,
    /// Whether the column may contain `NULL` values.
    pub nullable: bool,
    /// True for `DESC` key parts (bytes inverted in storage).
    pub descending: bool,
    /// Optional prefix length in chars (strings) or bytes (`KEY (name(10))`).
    pub prefix: Option<usize>,
    /// Collation used to encode string sort keys.
    pub collation: CollationId,
    /// Temporal subtype (`Date`, `DateTime`, `Timestamp`) for `DataType::Timestamp` keys.
    pub temporal_kind: crate::catalog::TemporalKind,
    /// Fractional seconds precision (`0..=6`) for `DATETIME(n)` / `TIMESTAMP(n)` keys.
    pub temporal_fsp: u8,
}

impl std::fmt::Debug for KeyColumnSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyColumnSpec")
            .field("col_index", &self.col_index)
            .field("data_type", &self.data_type)
            .field("nullable", &self.nullable)
            .field("descending", &self.descending)
            .field("prefix", &self.prefix)
            .field("collation", &self.collation.sql_name())
            .finish()
    }
}

impl KeyColumnSpec {
    /// Ascending, whole-value, non-nullable, binary-collation key column.
    pub fn plain(col_index: usize, data_type: DataType) -> Self {
        Self {
            col_index,
            data_type,
            nullable: false,
            descending: false,
            prefix: None,
            collation: CollationId::Binary,
            temporal_kind: crate::catalog::TemporalKind::Default,
            temporal_fsp: 0,
        }
    }

    #[must_use]
    pub fn with_temporal(mut self, kind: crate::catalog::TemporalKind, fsp: u8) -> Self {
        self.temporal_kind = kind;
        self.temporal_fsp = fsp.min(6);
        self
    }

    #[must_use]
    pub fn with_collation(mut self, collation: CollationId) -> Self {
        self.collation = collation;
        self
    }

    #[must_use]
    pub fn with_nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    #[must_use]
    pub fn with_descending(mut self, descending: bool) -> Self {
        self.descending = descending;
        self
    }

    #[must_use]
    pub fn with_prefix(mut self, prefix: Option<usize>) -> Self {
        self.prefix = prefix;
        self
    }

    pub fn to_key_part(&self) -> KeyPart {
        KeyPart {
            descending: self.descending,
            prefix: self.prefix,
            collation: self.collation,
        }
    }

    fn is_integer_type(&self) -> bool {
        matches!(
            self.data_type,
            DataType::TinyInt
                | DataType::SmallInt
                | DataType::Int
                | DataType::BigInt
                | DataType::BigIntUnsigned
        )
    }

    pub fn is_prefix_truncated(&self) -> bool {
        self.prefix.is_some()
    }
}

/// Ordered schema of a single-column or composite key.
#[derive(Debug, Clone)]
pub struct KeySchema {
    /// Storage index ID (`ROWS` = 0 for primary key, `>= 1` for secondary indexes).
    pub index_id: IndexId,
    /// SQL index name (`"PRIMARY"` or secondary index name).
    pub index_name: String,
    pub parts: Vec<KeyColumnSpec>,
    /// Number of leading `parts` eligible for predicate bound extraction and
    /// key-order satisfaction (less than `parts.len()` when a later key column
    /// is `TIME` or `YEAR`, while `parts` retains the full stored key layout
    /// for decoding and splitting index keys).
    pub usable_prefix_len: usize,
    /// Whether a full key (all parts fixed, non-NULL) uniquely identifies at most one row.
    pub unique: bool,
}

impl KeySchema {
    pub fn new(parts: Vec<KeyColumnSpec>, unique: bool) -> Self {
        let usable_prefix_len = parts.len();
        Self {
            index_id: ROWS,
            index_name: "PRIMARY".to_string(),
            parts,
            usable_prefix_len,
            unique,
        }
    }

    pub fn for_index(
        index_id: IndexId,
        index_name: String,
        parts: Vec<KeyColumnSpec>,
        unique: bool,
    ) -> Self {
        let usable_prefix_len = parts.len();
        Self {
            index_id,
            index_name,
            parts,
            usable_prefix_len,
            unique,
        }
    }

    #[must_use]
    pub fn with_usable_prefix(mut self, len: usize) -> Self {
        self.usable_prefix_len = len.min(self.parts.len());
        self
    }

    pub fn single(col_index: usize, data_type: DataType, unique: bool) -> Self {
        Self {
            index_id: ROWS,
            index_name: "PRIMARY".to_string(),
            parts: vec![KeyColumnSpec::plain(col_index, data_type)],
            usable_prefix_len: 1,
            unique,
        }
    }

    pub fn is_primary(&self) -> bool {
        self.index_id == ROWS
    }

    pub fn len(&self) -> usize {
        self.parts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    pub fn part_position(&self, col_index: usize) -> Option<usize> {
        self.parts[..self.usable_prefix_len]
            .iter()
            .position(|p| p.col_index == col_index)
    }
}

/// One side of an interval in logical column order (before any `DESC` inversion).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundVal {
    Unbounded,
    Included(Datum),
    Excluded(Datum),
    /// Raw sort-key prefix inclusive bound (used by collated `LIKE 'prefix%'`).
    SortKeyIncluded(Vec<u8>),
    /// Raw sort-key prefix exclusive bound (used by collated `LIKE 'prefix%'`).
    SortKeyExcluded(Vec<u8>),
}

impl BoundVal {
    /// Step an integer datum by `+1` (`up == true`) or `-1` (`up == false`)
    /// within the storage `Datum` representation width.
    ///
    /// Note: `TinyInt`, `SmallInt`, and `Int` also carry `UNSIGNED`, `MEDIUMINT`,
    /// and `YEAR` values stored in `Datum::Int(i64)`, matching `key::for_lookup`,
    /// so we step within `i64::MIN..=i64::MAX` rather than clamping to signed
    /// `i8`/`i16`/`i32` limits.
    fn step_integer(d: &Datum, dt: &DataType, up: bool) -> Option<Datum> {
        match dt {
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
                if let Datum::Int(i) = d {
                    if up {
                        i.checked_add(1).map(Datum::Int)
                    } else {
                        i.checked_sub(1).map(Datum::Int)
                    }
                } else {
                    None
                }
            }
            DataType::BigIntUnsigned => {
                if let Datum::UnsignedInt(u) = d {
                    if up {
                        u.checked_add(1).map(Datum::UnsignedInt)
                    } else {
                        u.checked_sub(1).map(Datum::UnsignedInt)
                    }
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Canonicalize an exclusive bound on a discrete integer column to an
    /// inclusive bound (`> n` -> `>= n + 1`, `< n` -> `<= n - 1`).
    /// `Excluded(Datum::Null)` is preserved verbatim as the non-NULL lower sentinel.
    /// Returns `None` if the resulting bound is impossible (empty set).
    fn canonicalize(self, spec: &KeyColumnSpec, lower: bool) -> Option<Self> {
        if !spec.is_integer_type() {
            return Some(self);
        }
        match self {
            BoundVal::Excluded(Datum::Null) => Some(BoundVal::Excluded(Datum::Null)),
            BoundVal::Excluded(d) => {
                let stepped = Self::step_integer(&d, &spec.data_type, lower)?;
                Some(BoundVal::Included(stepped))
            }
            other => Some(other),
        }
    }
}

/// Non-empty interval over a single key column (in logical column order).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartInterval {
    pub low: BoundVal,
    pub high: BoundVal,
}

impl PartInterval {
    pub fn full() -> Self {
        Self {
            low: BoundVal::Unbounded,
            high: BoundVal::Unbounded,
        }
    }

    /// All non-NULL values: `(NULL, +inf)`.
    pub fn not_null() -> Self {
        Self {
            low: BoundVal::Excluded(Datum::Null),
            high: BoundVal::Unbounded,
        }
    }

    pub fn point(v: Datum) -> Self {
        Self {
            low: BoundVal::Included(v.clone()),
            high: BoundVal::Included(v),
        }
    }

    /// Build a canonical interval, returning `None` if empty.
    pub fn new(low: BoundVal, high: BoundVal, spec: &KeyColumnSpec) -> Option<Self> {
        let low = low.canonicalize(spec, true)?;
        let high = high.canonicalize(spec, false)?;
        let iv = Self { low, high };
        if iv.is_empty(spec.collation) {
            None
        } else {
            Some(iv)
        }
    }

    /// Build a single-sided interval from a comparison bound using `key::for_bound`.
    /// Returns `(Option<PartInterval>, exact)`:
    /// - `None` means the bound is impossible (empty set).
    /// - `exact` is `false` when prefix truncation requires a residual check.
    ///
    /// For nullable columns, upper-only bounds (`< v`, `<= v`) and `Bound::Open`
    /// exclude `NULL` via `BoundVal::Excluded(Datum::Null)` because SQL
    /// comparisons never match `NULL`.
    pub fn from_comparison(
        datum: Datum,
        lower: bool,
        inclusive: bool,
        spec: &KeyColumnSpec,
    ) -> (Option<Self>, bool) {
        if datum.is_null() {
            return (None, true);
        }
        // Prefix-truncated string/bytes columns and single-precision FLOAT
        // columns (whose f32 index bound can round an f64 literal like
        // '99999.99999' up to 100000.0) cannot prove inequality exactness from
        // the index bound alone.
        let exact = !spec.is_prefix_truncated() && !matches!(spec.data_type, DataType::Float);
        let bound = if matches!(spec.data_type, DataType::Timestamp) {
            crate::executor::key::for_bound_temporal(
                datum,
                inclusive,
                spec.temporal_kind,
                spec.temporal_fsp,
                lower,
            )
        } else {
            for_bound(datum, inclusive, Some(&spec.data_type), lower)
        };
        match bound {
            Bound::Nothing => (None, true),
            Bound::Open => {
                let iv = if spec.nullable {
                    Self::not_null()
                } else {
                    Self::full()
                };
                (Some(iv), exact)
            }
            Bound::At { value, inclusive } => {
                let bv = if inclusive {
                    BoundVal::Included(value)
                } else {
                    BoundVal::Excluded(value)
                };
                let iv = if lower {
                    Self::new(bv, BoundVal::Unbounded, spec)
                } else {
                    let low = if spec.nullable {
                        BoundVal::Excluded(Datum::Null)
                    } else {
                        BoundVal::Unbounded
                    };
                    Self::new(low, bv, spec)
                };
                (iv, exact)
            }
        }
    }

    /// Build an exact point interval from `col = datum` via `key::for_lookup`.
    /// Returns `(Option<PartInterval>, exact)`:
    /// - `None` means the column cannot hold `datum` (empty set, exact = true).
    pub fn from_point(datum: Datum, spec: &KeyColumnSpec) -> (Option<Self>, bool) {
        if datum.is_null() {
            return (None, true);
        }
        let lookup = if matches!(spec.data_type, DataType::Timestamp) {
            crate::executor::key::for_lookup_temporal(datum, spec.temporal_kind, spec.temporal_fsp)
        } else {
            for_lookup(datum, &spec.data_type, Toward::Above)
        };
        match lookup {
            Lookup::Exact(v) => (Some(Self::point(v)), !spec.is_prefix_truncated()),
            Lookup::Nearest(_) | Lookup::Beyond(_) => (None, true),
        }
    }

    /// Build an interval for `col <=> datum` (NULL-safe equality).
    pub fn from_null_safe_eq(datum: Datum, spec: &KeyColumnSpec) -> (Option<Self>, bool) {
        if datum.is_null() {
            Self::from_is_null(spec)
        } else {
            Self::from_point(datum, spec)
        }
    }

    /// Build an exact interval for `col IS NULL`.
    pub fn from_is_null(spec: &KeyColumnSpec) -> (Option<Self>, bool) {
        if spec.nullable {
            (Some(Self::point(Datum::Null)), true)
        } else {
            (None, true)
        }
    }

    /// Build an exact interval for `col IS NOT NULL`.
    pub fn from_is_not_null(spec: &KeyColumnSpec) -> (Option<Self>, bool) {
        if spec.nullable {
            (Some(Self::not_null()), true)
        } else {
            (Some(Self::full()), true)
        }
    }

    /// Build a range interval from `col LIKE pattern` on a string column when
    /// `pattern` begins with a non-empty literal prefix before the first
    /// unescaped `%` or `_`.
    ///
    /// Returns `None` if `pattern` is not sargable (e.g. non-string column or
    /// leading wildcard `%abc` / `_abc`).
    pub fn from_like_prefix(pattern: &str, spec: &KeyColumnSpec) -> Option<(Option<Self>, bool)> {
        if !matches!(spec.data_type, DataType::Varchar(_) | DataType::Text) {
            return None;
        }
        let chars: Vec<char> = pattern.chars().collect();
        let mut prefix = String::new();
        let mut i = 0;
        while i < chars.len() {
            match chars[i] {
                '\\' if i + 1 < chars.len() => {
                    prefix.push(chars[i + 1]);
                    i += 2;
                }
                '%' | '_' => break,
                c => {
                    prefix.push(c);
                    i += 1;
                }
            }
        }
        if prefix.is_empty() {
            return None;
        }
        let rest = &chars[i..];
        let is_prefix_trunc = spec.is_prefix_truncated();
        if rest.is_empty() && !is_prefix_trunc {
            // No wildcards at all: exact equality on literal string.
            // Only exact without residual under Binary collation (PAD SPACE
            // matches trailing spaces and UCA expansions match multi-char).
            let exact = spec.collation == CollationId::Binary;
            return Some((Some(Self::point(Datum::String(prefix))), exact));
        }
        // If the index key is prefix-truncated to N chars, truncate the LIKE
        // prefix to at most N chars so we never skip rows whose truncated key
        // sorts before the full prefix.
        let effective_prefix: String = match spec.prefix {
            Some(limit) if prefix.chars().count() > limit => prefix.chars().take(limit).collect(),
            _ => prefix,
        };
        if effective_prefix.is_empty() {
            return None;
        }
        let only_pct = rest.iter().all(|&c| c == '%');
        let (lo, hi, bounds_exact) = spec.collation.like_prefix_bounds(&effective_prefix)?;
        let exact = bounds_exact && only_pct && !is_prefix_trunc;
        let low = BoundVal::SortKeyIncluded(lo);
        let high = match hi {
            Some(upper) => BoundVal::SortKeyExcluded(upper),
            None => BoundVal::Unbounded,
        };
        let iv = Self::new(low, high, spec);
        Some((iv, exact))
    }

    pub fn is_full(&self) -> bool {
        (matches!(self.low, BoundVal::Unbounded)
            || matches!(self.low, BoundVal::Included(Datum::Null)))
            && matches!(self.high, BoundVal::Unbounded)
    }

    pub fn as_point(&self) -> Option<&Datum> {
        match (&self.low, &self.high) {
            (BoundVal::Included(l), BoundVal::Included(h)) if l == h => Some(l),
            _ => None,
        }
    }

    /// Compare two non-Unbounded bound values by their underlying value in
    /// `collation` order (ignoring inclusivity).
    fn cmp_bound_value(a: &BoundVal, b: &BoundVal, collation: CollationId) -> Ordering {
        match (a, b) {
            (
                BoundVal::Included(x) | BoundVal::Excluded(x),
                BoundVal::Included(y) | BoundVal::Excluded(y),
            ) => x.cmp_collated(y, collation),
            (
                BoundVal::SortKeyIncluded(x) | BoundVal::SortKeyExcluded(x),
                BoundVal::SortKeyIncluded(y) | BoundVal::SortKeyExcluded(y),
            ) => x.as_slice().cmp(y.as_slice()),
            (
                BoundVal::Included(d) | BoundVal::Excluded(d),
                BoundVal::SortKeyIncluded(sk) | BoundVal::SortKeyExcluded(sk),
            ) => match d {
                Datum::Null => Ordering::Less,
                Datum::String(s) => {
                    let mut buf = Vec::new();
                    collation.sort_key(s, &mut buf);
                    buf.as_slice().cmp(sk.as_slice())
                }
                _ => Ordering::Less,
            },
            (
                BoundVal::SortKeyIncluded(sk) | BoundVal::SortKeyExcluded(sk),
                BoundVal::Included(d) | BoundVal::Excluded(d),
            ) => match d {
                Datum::Null => Ordering::Greater,
                Datum::String(s) => {
                    let mut buf = Vec::new();
                    collation.sort_key(s, &mut buf);
                    sk.as_slice().cmp(buf.as_slice())
                }
                _ => Ordering::Greater,
            },
            _ => unreachable!("cmp_bound_value called on Unbounded"),
        }
    }

    fn is_inclusive(b: &BoundVal) -> bool {
        matches!(b, BoundVal::Included(_) | BoundVal::SortKeyIncluded(_))
    }

    fn is_empty(&self, collation: CollationId) -> bool {
        if matches!(self.low, BoundVal::Unbounded) || matches!(self.high, BoundVal::Unbounded) {
            return false;
        }
        let ord = Self::cmp_bound_value(&self.low, &self.high, collation);
        if Self::is_inclusive(&self.low) && Self::is_inclusive(&self.high) {
            ord.is_gt()
        } else {
            ord.is_ge()
        }
    }

    /// Compare two lower bounds (`-inf` is smallest; for equal datum, `Included < Excluded`).
    fn cmp_low(a: &BoundVal, b: &BoundVal, collation: CollationId) -> Ordering {
        match (a, b) {
            (BoundVal::Unbounded, BoundVal::Unbounded) => Ordering::Equal,
            (BoundVal::Unbounded, _) => Ordering::Less,
            (_, BoundVal::Unbounded) => Ordering::Greater,
            _ => Self::cmp_bound_value(a, b, collation).then_with(|| {
                match (Self::is_inclusive(a), Self::is_inclusive(b)) {
                    (true, false) => Ordering::Less,
                    (false, true) => Ordering::Greater,
                    _ => Ordering::Equal,
                }
            }),
        }
    }

    /// Compare two upper bounds (`+inf` is largest; for equal datum, `Excluded < Included`).
    fn cmp_high(a: &BoundVal, b: &BoundVal, collation: CollationId) -> Ordering {
        match (a, b) {
            (BoundVal::Unbounded, BoundVal::Unbounded) => Ordering::Equal,
            (BoundVal::Unbounded, _) => Ordering::Greater,
            (_, BoundVal::Unbounded) => Ordering::Less,
            _ => Self::cmp_bound_value(a, b, collation).then_with(|| {
                match (Self::is_inclusive(a), Self::is_inclusive(b)) {
                    (false, true) => Ordering::Less,
                    (true, false) => Ordering::Greater,
                    _ => Ordering::Equal,
                }
            }),
        }
    }

    pub fn intersect(&self, other: &Self, spec: &KeyColumnSpec) -> Option<Self> {
        let low = if Self::cmp_low(&self.low, &other.low, spec.collation).is_ge() {
            self.low.clone()
        } else {
            other.low.clone()
        };
        let high = if Self::cmp_high(&self.high, &other.high, spec.collation).is_le() {
            self.high.clone()
        } else {
            other.high.clone()
        };
        Self::new(low, high, spec)
    }

    /// True if `self` (assumed `cmp_low(self, other) <= Equal`) overlaps or is
    /// immediately adjacent to `other` (including integer adjacency `5` and `6`).
    pub fn can_merge_ordered(&self, other: &Self, spec: &KeyColumnSpec) -> bool {
        if matches!(self.high, BoundVal::Unbounded) || matches!(other.low, BoundVal::Unbounded) {
            return true;
        }
        let ord = Self::cmp_bound_value(&self.high, &other.low, spec.collation);
        match (
            Self::is_inclusive(&self.high),
            Self::is_inclusive(&other.low),
        ) {
            (true, true) => {
                if ord.is_ge() {
                    return true;
                }
                if spec.is_integer_type() {
                    if let (BoundVal::Included(h), BoundVal::Included(l)) = (&self.high, &other.low)
                    {
                        if let Some(next_h) = BoundVal::step_integer(h, &spec.data_type, true) {
                            return next_h == *l;
                        }
                    }
                }
                false
            }
            (true, false) | (false, true) => ord.is_ge(),
            (false, false) => ord.is_gt(),
        }
    }

    pub fn merge_ordered(&self, other: &Self, collation: CollationId) -> Self {
        let low = if Self::cmp_low(&self.low, &other.low, collation).is_le() {
            self.low.clone()
        } else {
            other.low.clone()
        };
        let high = if Self::cmp_high(&self.high, &other.high, collation).is_ge() {
            self.high.clone()
        } else {
            other.high.clone()
        };
        Self { low, high }
    }
}

/// A single contiguous span over a (possibly composite) [`KeySchema`].
///
/// Consists of `prefix_eq` (exact equality values for leading parts `0..k`)
/// followed by an optional non-point, non-full `tail` interval on part `k`.
/// Invariant: if `tail` is `Some(iv)`, `iv.as_point().is_none()` and `!iv.is_full()`
/// (point tails are promoted into `prefix_eq`; full tails are normalized to `None`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeySpan {
    pub prefix_eq: Vec<Datum>,
    pub tail: Option<PartInterval>,
}

impl KeySpan {
    pub fn full() -> Self {
        Self {
            prefix_eq: Vec::new(),
            tail: None,
        }
    }

    pub fn point(values: Vec<Datum>) -> Self {
        Self {
            prefix_eq: values,
            tail: None,
        }
    }

    pub fn from_prefix_and_tail(mut prefix_eq: Vec<Datum>, tail: Option<PartInterval>) -> Self {
        match tail {
            Some(iv) if iv.is_full() => Self {
                prefix_eq,
                tail: None,
            },
            Some(iv) => {
                if let Some(pt) = iv.as_point() {
                    prefix_eq.push(pt.clone());
                    Self {
                        prefix_eq,
                        tail: None,
                    }
                } else {
                    Self {
                        prefix_eq,
                        tail: Some(iv),
                    }
                }
            }
            None => Self {
                prefix_eq,
                tail: None,
            },
        }
    }

    pub fn is_full(&self) -> bool {
        self.prefix_eq.is_empty() && self.tail.is_none()
    }

    /// True if every column of `schema` is fixed to an exact point value.
    pub fn is_full_point(&self, schema: &KeySchema) -> bool {
        self.prefix_eq.len() == schema.len() && self.tail.is_none()
    }

    /// Return the interval constraint of this span on key part `idx`.
    fn part_interval(&self, idx: usize) -> PartInterval {
        if idx < self.prefix_eq.len() {
            PartInterval::point(self.prefix_eq[idx].clone())
        } else if idx == self.prefix_eq.len() {
            self.tail.clone().unwrap_or_else(PartInterval::full)
        } else {
            PartInterval::full()
        }
    }

    /// Intersect two spans over `schema`. Returns `None` if disjoint.
    pub fn intersect(&self, other: &Self, schema: &KeySchema) -> Option<Self> {
        let mut prefix_eq = Vec::new();
        let mut tail = None;
        for (i, spec) in schema.parts.iter().enumerate() {
            let a = self.part_interval(i);
            let b = other.part_interval(i);
            let inter = a.intersect(&b, spec)?;
            if let Some(pt) = inter.as_point() {
                prefix_eq.push(pt.clone());
            } else {
                if !inter.is_full() {
                    tail = Some(inter);
                }
                break;
            }
        }
        Some(Self::from_prefix_and_tail(prefix_eq, tail))
    }

    /// Encode this span into a storage byte [`KeyRange`] `[start, end)` under
    /// `table_prefix` and `table_end`.
    pub fn encode_storage_range(
        &self,
        table_prefix: &[u8],
        table_end: &[u8],
        schema: &KeySchema,
    ) -> KeyRange {
        if self.is_full() {
            return KeyRange::bounded(table_prefix.to_vec(), table_end.to_vec());
        }

        let mut base = table_prefix.to_vec();
        for (val, spec) in self.prefix_eq.iter().zip(schema.parts.iter()) {
            encode_part(&mut base, val, &spec.to_key_part());
        }

        let Some(ref tail) = self.tail else {
            // Either a full point or an exact leading prefix (e.g. a = 1 on (a, b)).
            // All matching keys start with `base`.
            let end = next_prefix_bytes(&base, table_end);
            return KeyRange::bounded(base, end);
        };

        let spec = &schema.parts[self.prefix_eq.len()];
        let kp = spec.to_key_part();
        let is_prefix_trunc = spec.is_prefix_truncated();

        // Map logical (low, high) to storage (storage_low, storage_high),
        // flipping sides when the key part is DESC.
        let (s_low, s_high) = if spec.descending {
            (&tail.high, &tail.low)
        } else {
            (&tail.low, &tail.high)
        };

        let start = match s_low {
            BoundVal::Unbounded => base.clone(),
            BoundVal::Included(v) => {
                let mut k = base.clone();
                encode_part(&mut k, v, &kp);
                k
            }
            BoundVal::Excluded(v) => {
                let mut k = base.clone();
                encode_part(&mut k, v, &kp);
                if is_prefix_trunc && !v.is_null() {
                    // Truncated prefix cannot safely exclude matching prefixes.
                    k
                } else {
                    next_prefix_bytes(&k, table_end)
                }
            }
            BoundVal::SortKeyIncluded(sk) => {
                let mut k = base.clone();
                encode_sort_key_part(&mut k, sk, kp.descending);
                k
            }
            BoundVal::SortKeyExcluded(sk) => {
                let mut k = base.clone();
                encode_sort_key_part(&mut k, sk, kp.descending);
                if is_prefix_trunc {
                    k
                } else {
                    next_prefix_bytes(&k, table_end)
                }
            }
        };

        let end = match s_high {
            BoundVal::Unbounded => next_prefix_bytes(&base, table_end),
            BoundVal::Included(v) => {
                let mut k = base.clone();
                encode_part(&mut k, v, &kp);
                next_prefix_bytes(&k, table_end)
            }
            BoundVal::Excluded(v) => {
                let mut k = base.clone();
                encode_part(&mut k, v, &kp);
                if is_prefix_trunc && !v.is_null() {
                    next_prefix_bytes(&k, table_end)
                } else {
                    k
                }
            }
            BoundVal::SortKeyIncluded(sk) => {
                let mut k = base.clone();
                encode_sort_key_part(&mut k, sk, kp.descending);
                next_prefix_bytes(&k, table_end)
            }
            BoundVal::SortKeyExcluded(sk) => {
                let mut k = base.clone();
                encode_sort_key_part(&mut k, sk, kp.descending);
                if is_prefix_trunc {
                    next_prefix_bytes(&k, table_end)
                } else {
                    k
                }
            }
        };

        KeyRange::bounded(start, end)
    }

    /// Encode a full point span directly into its exact storage key bytes.
    pub fn encode_point_key(&self, table_prefix: &[u8], schema: &KeySchema) -> Option<Vec<u8>> {
        if !self.is_full_point(schema) {
            return None;
        }
        let mut key = table_prefix.to_vec();
        for (val, spec) in self.prefix_eq.iter().zip(schema.parts.iter()) {
            encode_part(&mut key, val, &spec.to_key_part());
        }
        Some(key)
    }
}

/// Compute the smallest byte slice strictly greater than every key that begins
/// with `prefix` (used as an exclusive upper bound or exclusive lower-bound
/// skip across both single-column and composite keys). Falls back to `fallback`
/// if every byte in `prefix` is `0xFF`.
pub fn next_prefix_bytes(prefix: &[u8], fallback: &[u8]) -> Vec<u8> {
    let mut out = prefix.to_vec();
    while let Some(last) = out.pop() {
        if last < 0xFF {
            out.push(last + 1);
            return out;
        }
    }
    fallback.to_vec()
}

/// Sorted, disjoint, coalesced union of [`KeySpan`]s over a [`KeySchema`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeSet {
    pub spans: Vec<KeySpan>,
}

impl RangeSet {
    pub fn empty() -> Self {
        Self { spans: Vec::new() }
    }

    pub fn full() -> Self {
        Self {
            spans: vec![KeySpan::full()],
        }
    }

    pub fn single(span: KeySpan) -> Self {
        Self { spans: vec![span] }
    }

    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.spans.len() == 1 && self.spans[0].is_full()
    }

    /// Normalize a collection of spans by sorting, deduplicating, absorbing
    /// subsumed spans, and merging overlapping or discrete-integer adjacent spans
    /// sharing the same `prefix_eq`.
    pub fn from_spans(spans: Vec<KeySpan>, schema: &KeySchema) -> Self {
        if spans.is_empty() {
            return Self::empty();
        }
        if spans.iter().any(KeySpan::is_full) {
            return Self::full();
        }

        // Group spans that share the same leading prefix (under each part's
        // collation) so adjacent/overlapping intervals on the next column merge.
        let prefix_key = |prefix: &[Datum]| -> Vec<CanonicalKey> {
            prefix
                .iter()
                .enumerate()
                .map(|(i, d)| {
                    let col = schema
                        .parts
                        .get(i)
                        .map_or(CollationId::Binary, |p| p.collation);
                    CanonicalKey::from_datum(d, col)
                })
                .collect()
        };
        let mut by_parent: BTreeMap<Vec<CanonicalKey>, (Vec<Datum>, Vec<PartInterval>)> =
            BTreeMap::new();
        let mut exact_prefixes: Vec<Vec<Datum>> = Vec::new();

        for span in spans {
            match span.tail {
                Some(iv) => {
                    let key = prefix_key(&span.prefix_eq);
                    by_parent
                        .entry(key)
                        .or_insert_with(|| (span.prefix_eq, Vec::new()))
                        .1
                        .push(iv);
                }
                None => {
                    if span.prefix_eq.is_empty() {
                        return Self::full();
                    }
                    let mut parent = span.prefix_eq;
                    let last = parent.pop().unwrap();
                    let col_idx = parent.len();
                    if col_idx < schema.len() {
                        let key = prefix_key(&parent);
                        by_parent
                            .entry(key)
                            .or_insert_with(|| (parent, Vec::new()))
                            .1
                            .push(PartInterval::point(last));
                    } else {
                        exact_prefixes.push(parent);
                    }
                }
            }
        }

        let mut merged_spans = Vec::new();
        for (_key, (parent, mut intervals)) in by_parent {
            let spec = &schema.parts[parent.len()];
            intervals.sort_by(|a, b| {
                PartInterval::cmp_low(&a.low, &b.low, spec.collation)
                    .then_with(|| PartInterval::cmp_high(&a.high, &b.high, spec.collation))
            });
            let mut coalesced: Vec<PartInterval> = Vec::with_capacity(intervals.len());
            for iv in intervals {
                if let Some(last) = coalesced.last_mut() {
                    if last.can_merge_ordered(&iv, spec) {
                        *last = last.merge_ordered(&iv, spec.collation);
                        continue;
                    }
                }
                coalesced.push(iv);
            }
            for iv in coalesced {
                merged_spans.push(KeySpan::from_prefix_and_tail(parent.clone(), Some(iv)));
            }
        }
        for p in exact_prefixes {
            merged_spans.push(KeySpan::from_prefix_and_tail(p, None));
        }

        // Remove any span subsumed by an exact shorter prefix (e.g., `(a=1)`
        // subsumes `(a=1, b=5)`).
        let exact_short: Vec<Vec<CanonicalKey>> = merged_spans
            .iter()
            .filter(|s| s.tail.is_none() && s.prefix_eq.len() < schema.len())
            .map(|s| prefix_key(&s.prefix_eq))
            .collect();
        if !exact_short.is_empty() {
            merged_spans.retain(|s| {
                let sk = prefix_key(&s.prefix_eq);
                !exact_short
                    .iter()
                    .any(|short| short.len() < sk.len() && sk.starts_with(short))
            });
        }

        // Canonical deterministic order by `(prefix_eq, low, high)`.
        merged_spans.sort_by(|a, b| {
            cmp_prefix_slice(&a.prefix_eq, &b.prefix_eq, schema).then_with(|| {
                match (&a.tail, &b.tail) {
                    (None, None) => Ordering::Equal,
                    (None, Some(_)) => Ordering::Less,
                    (Some(_), None) => Ordering::Greater,
                    (Some(ta), Some(tb)) => {
                        let col = schema
                            .parts
                            .get(a.prefix_eq.len())
                            .map_or(CollationId::Binary, |p| p.collation);
                        PartInterval::cmp_low(&ta.low, &tb.low, col)
                            .then_with(|| PartInterval::cmp_high(&ta.high, &tb.high, col))
                    }
                }
            })
        });
        merged_spans.dedup();

        if merged_spans.iter().any(KeySpan::is_full) {
            return Self::full();
        }
        Self {
            spans: merged_spans,
        }
    }

    pub fn union(&self, other: &Self, schema: &KeySchema) -> Self {
        if self.is_full() || other.is_full() {
            return Self::full();
        }
        if self.is_empty() {
            return other.clone();
        }
        if other.is_empty() {
            return self.clone();
        }
        let mut all = Vec::with_capacity(self.spans.len() + other.spans.len());
        all.extend(self.spans.iter().cloned());
        all.extend(other.spans.iter().cloned());
        Self::from_spans(all, schema)
    }

    pub fn intersect(&self, other: &Self, schema: &KeySchema) -> Self {
        self.intersect_checked(other, schema).0
    }

    /// Intersect two `RangeSet`s, returning `(result, truncated)` where
    /// `truncated` is `true` if the Cartesian product exceeded
    /// [`MAX_COMPOSITE_SPANS`] and fell back to `self.clone()`. Callers MUST
    /// retain the `other` predicate in the residual filter whenever `truncated`
    /// is `true`.
    pub fn intersect_checked(&self, other: &Self, schema: &KeySchema) -> (Self, bool) {
        if self.is_empty() || other.is_empty() {
            return (Self::empty(), false);
        }
        if self.is_full() {
            return (other.clone(), false);
        }
        if other.is_full() {
            return (self.clone(), false);
        }
        let mut out = Vec::new();
        for a in &self.spans {
            for b in &other.spans {
                if let Some(inter) = a.intersect(b, schema) {
                    out.push(inter);
                    if out.len() > MAX_COMPOSITE_SPANS {
                        return (self.clone(), true);
                    }
                }
            }
        }
        (Self::from_spans(out, schema), false)
    }

    /// If every span in this set is a full point (all schema columns bound),
    /// return the list of key tuples.
    pub fn all_full_points(&self, schema: &KeySchema) -> Option<Vec<Vec<Datum>>> {
        if self.spans.is_empty() {
            return None;
        }
        if self.spans.iter().all(|s| s.is_full_point(schema)) {
            Some(self.spans.iter().map(|s| s.prefix_eq.clone()).collect())
        } else {
            None
        }
    }

    /// Encode all spans into sorted, merged storage [`KeyRange`]s.
    pub fn to_storage_ranges(
        &self,
        table_prefix: &[u8],
        table_end: &[u8],
        schema: &KeySchema,
    ) -> Vec<KeyRange> {
        let raw: Vec<KeyRange> = self
            .spans
            .iter()
            .map(|s| s.encode_storage_range(table_prefix, table_end, schema))
            .filter(|r| !r.is_empty())
            .collect();
        merge_key_ranges(raw)
    }
}

/// Convert a static [`Datum`] back into a literal [`ResolvedExpr`] when
/// representable (for lowering single-point / multi-point / range spans to
/// `PointGet`, `MultiGet`, and `RangeScan`).
pub fn datum_to_key_expr(d: &Datum) -> Option<ResolvedExpr> {
    let lit = match d {
        Datum::Null => Literal::Null,
        Datum::Bool(b) => Literal::Boolean(*b),
        Datum::Int(i) => Literal::Integer(*i),
        Datum::UnsignedInt(u) => Literal::UnsignedInteger(*u),
        Datum::Float(f) => Literal::Float(*f),
        Datum::String(s) => Literal::String(s.clone()),
        Datum::Bytes(b) => Literal::Blob(b.clone()),
        Datum::Decimal { value, scale } => Literal::Decimal(*value, *scale),
        _ => return None,
    };
    Some(ResolvedExpr::Literal(lit))
}

/// Returns `true` if `expr` can safely be evaluated once in `Executor::open()`
/// against `Row::empty()` (no column references, user variables, assignments,
/// subqueries, window functions, or volatile/nondeterministic functions).
/// `Literal::Placeholder` is allowed so prepared statements use index paths.
pub fn is_safe_constant_bound(expr: &ResolvedExpr) -> bool {
    let mut stack = vec![expr];
    while let Some(node) = stack.pop() {
        match node {
            ResolvedExpr::Literal(_) => {}
            ResolvedExpr::Column(_)
            | ResolvedExpr::UserVariable { .. }
            | ResolvedExpr::SystemVariable { .. }
            | ResolvedExpr::ScalarSubquery { .. }
            | ResolvedExpr::InSubquery { .. }
            | ResolvedExpr::QuantifiedSubquery { .. }
            | ResolvedExpr::ExistsSubquery { .. }
            | ResolvedExpr::WindowFunction { .. } => return false,
            ResolvedExpr::UnaryOp { expr, .. }
            | ResolvedExpr::Cast { expr, .. }
            | ResolvedExpr::IsNull { expr, .. }
            | ResolvedExpr::BooleanTest { expr, .. }
            | ResolvedExpr::Collate { expr, .. } => stack.push(expr),
            ResolvedExpr::BinaryOp {
                left, op, right, ..
            } => {
                if matches!(op, BinaryOp::Assign) {
                    return false;
                }
                stack.push(left);
                stack.push(right);
            }
            ResolvedExpr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            ResolvedExpr::InList { expr, list, .. } => {
                stack.push(expr);
                for item in list {
                    stack.push(item);
                }
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for c in conditions {
                    stack.push(c);
                }
                for r in results {
                    stack.push(r);
                }
                if let Some(e) = else_result {
                    stack.push(e);
                }
            }
            ResolvedExpr::Function { name, args, .. } => {
                if is_volatile_function(name) {
                    return false;
                }
                for arg in args {
                    stack.push(arg);
                }
            }
        }
    }
    true
}

fn is_volatile_function(name: &str) -> bool {
    // Statement-constant clock functions (`NOW`, `CURDATE`, `CURTIME`,
    // `CURRENT_TIMESTAMP`, `CURRENT_DATE`, `CURRENT_TIME`, `UTC_*`,
    // `LOCALTIME`, `LOCALTIMESTAMP`, `UNIX_TIMESTAMP`) are evaluated once per
    // statement in `Executor::open()` (never folded at plan-cache time), so
    // they are safe for `RangeSource::Dynamic` index lookups just like in MySQL.
    matches!(
        name.to_ascii_uppercase().as_str(),
        "RAND"
            | "UUID"
            | "UUID_SHORT"
            | "RANDOM_BYTES"
            | "SYSDATE"
            | "CONNECTION_ID"
            | "LAST_INSERT_ID"
            | "FOUND_ROWS"
            | "ROW_COUNT"
            | "GET_LOCK"
            | "RELEASE_LOCK"
            | "IS_FREE_LOCK"
            | "IS_USED_LOCK"
            | "RELEASE_ALL_LOCKS"
            | "SLEEP"
            | "BENCHMARK"
    )
}

/// One key-part predicate evaluated at runtime in `Executor::open()` (for
/// prepared `?` parameters and constant non-literal expressions).
#[derive(Debug, Clone)]
pub enum DynamicPartPred {
    Static(Vec<PartInterval>),
    Eq(ResolvedExpr),
    NullSafeEq(ResolvedExpr),
    Gt(ResolvedExpr),
    GtEq(ResolvedExpr),
    Lt(ResolvedExpr),
    LtEq(ResolvedExpr),
    Between {
        low: ResolvedExpr,
        high: ResolvedExpr,
    },
    InList(Vec<ResolvedExpr>),
}

impl DynamicPartPred {
    fn guarantees_point(&self) -> bool {
        match self {
            DynamicPartPred::Static(ivs) => ivs.iter().all(|iv| iv.as_point().is_some()),
            DynamicPartPred::Eq(_)
            | DynamicPartPred::NullSafeEq(_)
            | DynamicPartPred::InList(_) => true,
            DynamicPartPred::Gt(_)
            | DynamicPartPred::GtEq(_)
            | DynamicPartPred::Lt(_)
            | DynamicPartPred::LtEq(_)
            | DynamicPartPred::Between { .. } => false,
        }
    }

    pub fn push_exprs<F: FnMut(&ResolvedExpr)>(&self, push: &mut F) {
        match self {
            DynamicPartPred::Static(_) => {}
            DynamicPartPred::Eq(e)
            | DynamicPartPred::NullSafeEq(e)
            | DynamicPartPred::Gt(e)
            | DynamicPartPred::GtEq(e)
            | DynamicPartPred::Lt(e)
            | DynamicPartPred::LtEq(e) => push(e),
            DynamicPartPred::Between { low, high } => {
                push(low);
                push(high);
            }
            DynamicPartPred::InList(list) => {
                for item in list {
                    push(item);
                }
            }
        }
    }

    pub fn take_compiled<F: FnMut() -> Arc<ExecExpr>>(
        &self,
        take: &mut F,
    ) -> CompiledDynamicPartPred {
        match self {
            DynamicPartPred::Static(ivs) => CompiledDynamicPartPred::Static(ivs.clone()),
            DynamicPartPred::Eq(_) => CompiledDynamicPartPred::Eq(take()),
            DynamicPartPred::NullSafeEq(_) => CompiledDynamicPartPred::NullSafeEq(take()),
            DynamicPartPred::Gt(_) => CompiledDynamicPartPred::Gt(take()),
            DynamicPartPred::GtEq(_) => CompiledDynamicPartPred::GtEq(take()),
            DynamicPartPred::Lt(_) => CompiledDynamicPartPred::Lt(take()),
            DynamicPartPred::LtEq(_) => CompiledDynamicPartPred::LtEq(take()),
            DynamicPartPred::Between { .. } => CompiledDynamicPartPred::Between {
                low: take(),
                high: take(),
            },
            DynamicPartPred::InList(list) => {
                CompiledDynamicPartPred::InList((0..list.len()).map(|_| take()).collect())
            }
        }
    }
}

/// Compiled form of [`DynamicPartPred`], holding pre-compiled [`ExecExpr`]s.
#[derive(Debug, Clone)]
pub enum CompiledDynamicPartPred {
    Static(Vec<PartInterval>),
    Eq(Arc<ExecExpr>),
    NullSafeEq(Arc<ExecExpr>),
    Gt(Arc<ExecExpr>),
    GtEq(Arc<ExecExpr>),
    Lt(Arc<ExecExpr>),
    LtEq(Arc<ExecExpr>),
    Between {
        low: Arc<ExecExpr>,
        high: Arc<ExecExpr>,
    },
    InList(Vec<Arc<ExecExpr>>),
}

#[inline]
fn is_string_or_blob_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Varchar(_) | DataType::Text | DataType::Blob)
}

#[inline]
fn is_numeric_or_bool_datum(d: &Datum) -> bool {
    matches!(
        d,
        Datum::Int(_)
            | Datum::UnsignedInt(_)
            | Datum::Float(_)
            | Datum::Decimal { .. }
            | Datum::Bool(_)
            | Datum::Bit { .. }
    )
}

#[inline]
fn is_string_or_blob_expr(expr: &ResolvedExpr) -> bool {
    match expr {
        ResolvedExpr::Literal(Literal::String(_) | Literal::Blob(_) | Literal::Null) => true,
        ResolvedExpr::Literal(Literal::Placeholder(_)) => false,
        _ => {
            if expr_contains_placeholder(expr) {
                false
            } else {
                is_string_or_blob_type(&expr.data_type())
            }
        }
    }
}

fn expr_contains_placeholder(expr: &ResolvedExpr) -> bool {
    match expr {
        ResolvedExpr::Literal(Literal::Placeholder(_)) => true,
        ResolvedExpr::BinaryOp { left, right, .. } => {
            expr_contains_placeholder(left) || expr_contains_placeholder(right)
        }
        ResolvedExpr::UnaryOp { expr, .. }
        | ResolvedExpr::Cast { expr, .. }
        | ResolvedExpr::Collate { expr, .. } => expr_contains_placeholder(expr),
        ResolvedExpr::Function { args, .. } => args.iter().any(expr_contains_placeholder),
        _ => false,
    }
}

fn cmp_prefix_slice(a: &[Datum], b: &[Datum], schema: &KeySchema) -> Ordering {
    for (i, (da, db)) in a.iter().zip(b.iter()).enumerate() {
        let col = schema
            .parts
            .get(i)
            .map_or(CollationId::Binary, |p| p.collation);
        let ord = da.cmp_collated(db, col);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

/// Deduplicate and sort a slice of discrete single-point intervals without
/// coalescing adjacent integers into a `[a, b]` range, so subsequent composite
/// key parts remain applicable to every point.
fn dedup_point_intervals(mut ivs: Vec<PartInterval>, collation: CollationId) -> Vec<PartInterval> {
    ivs.sort_by(|a, b| {
        PartInterval::cmp_low(&a.low, &b.low, collation)
            .then_with(|| PartInterval::cmp_high(&a.high, &b.high, collation))
    });
    ivs.dedup();
    ivs
}

impl CompiledDynamicPartPred {
    fn eval_intervals(
        &self,
        spec: &KeyColumnSpec,
        eval_ctx: &EvalCtx<'_>,
    ) -> ExecutorResult<Vec<PartInterval>> {
        let is_str_col = is_string_or_blob_type(&spec.data_type);
        match self {
            CompiledDynamicPartPred::Static(ivs) => Ok(ivs.clone()),
            CompiledDynamicPartPred::Eq(e) => {
                let d = evaluate(e, eval_ctx)?;
                if is_str_col && is_numeric_or_bool_datum(&d) {
                    return Ok(vec![PartInterval::full()]);
                }
                let (iv, _) = PartInterval::from_point(d, spec);
                Ok(iv.into_iter().collect())
            }
            CompiledDynamicPartPred::NullSafeEq(e) => {
                let d = evaluate(e, eval_ctx)?;
                if is_str_col && is_numeric_or_bool_datum(&d) {
                    return Ok(vec![PartInterval::full()]);
                }
                let (iv, _) = PartInterval::from_null_safe_eq(d, spec);
                Ok(iv.into_iter().collect())
            }
            CompiledDynamicPartPred::Gt(e) => {
                let d = evaluate(e, eval_ctx)?;
                if is_str_col && is_numeric_or_bool_datum(&d) {
                    return Ok(vec![PartInterval::full()]);
                }
                let (iv, _) = PartInterval::from_comparison(d, true, false, spec);
                Ok(iv.into_iter().collect())
            }
            CompiledDynamicPartPred::GtEq(e) => {
                let d = evaluate(e, eval_ctx)?;
                if is_str_col && is_numeric_or_bool_datum(&d) {
                    return Ok(vec![PartInterval::full()]);
                }
                let (iv, _) = PartInterval::from_comparison(d, true, true, spec);
                Ok(iv.into_iter().collect())
            }
            CompiledDynamicPartPred::Lt(e) => {
                let d = evaluate(e, eval_ctx)?;
                if is_str_col && is_numeric_or_bool_datum(&d) {
                    return Ok(vec![PartInterval::full()]);
                }
                let (iv, _) = PartInterval::from_comparison(d, false, false, spec);
                Ok(iv.into_iter().collect())
            }
            CompiledDynamicPartPred::LtEq(e) => {
                let d = evaluate(e, eval_ctx)?;
                if is_str_col && is_numeric_or_bool_datum(&d) {
                    return Ok(vec![PartInterval::full()]);
                }
                let (iv, _) = PartInterval::from_comparison(d, false, true, spec);
                Ok(iv.into_iter().collect())
            }
            CompiledDynamicPartPred::Between { low, high } => {
                let ld = evaluate(low, eval_ctx)?;
                let hd = evaluate(high, eval_ctx)?;
                if is_str_col && (is_numeric_or_bool_datum(&ld) || is_numeric_or_bool_datum(&hd)) {
                    return Ok(vec![PartInterval::full()]);
                }
                let (low_iv, _) = PartInterval::from_comparison(ld, true, true, spec);
                let (high_iv, _) = PartInterval::from_comparison(hd, false, true, spec);
                let combined = match (low_iv, high_iv) {
                    (Some(a), Some(b)) => a.intersect(&b, spec),
                    _ => None,
                };
                Ok(combined.into_iter().collect())
            }
            CompiledDynamicPartPred::InList(list) => {
                let mut out = Vec::with_capacity(list.len());
                for item in list {
                    let d = evaluate(item, eval_ctx)?;
                    if is_str_col && is_numeric_or_bool_datum(&d) {
                        return Ok(vec![PartInterval::full()]);
                    }
                    let (iv, _) = PartInterval::from_point(d, spec);
                    if let Some(iv) = iv {
                        out.push(iv);
                    }
                }
                Ok(out)
            }
        }
    }
}

/// Runtime-evaluated range tree over a [`KeySchema`] (supports prepared `?`
/// parameters across single-column, composite, `IN`, `BETWEEN`, `AND`, and `OR`).
#[derive(Debug, Clone)]
pub enum DynamicRangeExpr {
    Static(RangeSet),
    And {
        /// Key-part predicates in ascending part order `0..k`.
        per_part: Vec<(usize, Vec<DynamicPartPred>)>,
        /// Optional nested `OR` branches to intersect.
        ors: Vec<DynamicRangeExpr>,
    },
    Or(Vec<DynamicRangeExpr>),
}

impl DynamicRangeExpr {
    pub fn push_exprs<F: FnMut(&ResolvedExpr)>(&self, push: &mut F) {
        match self {
            DynamicRangeExpr::Static(_) => {}
            DynamicRangeExpr::And { per_part, ors } => {
                for (_, preds) in per_part {
                    for p in preds {
                        p.push_exprs(push);
                    }
                }
                for sub in ors {
                    sub.push_exprs(push);
                }
            }
            DynamicRangeExpr::Or(branches) => {
                for b in branches {
                    b.push_exprs(push);
                }
            }
        }
    }

    pub fn take_compiled<F: FnMut() -> Arc<ExecExpr>>(
        &self,
        take: &mut F,
    ) -> CompiledDynamicRangeExpr {
        match self {
            DynamicRangeExpr::Static(rs) => CompiledDynamicRangeExpr::Static(rs.clone()),
            DynamicRangeExpr::And { per_part, ors } => CompiledDynamicRangeExpr::And {
                per_part: per_part
                    .iter()
                    .map(|(idx, preds)| {
                        (*idx, preds.iter().map(|p| p.take_compiled(take)).collect())
                    })
                    .collect(),
                ors: ors.iter().map(|sub| sub.take_compiled(take)).collect(),
            },
            DynamicRangeExpr::Or(branches) => CompiledDynamicRangeExpr::Or(
                branches.iter().map(|b| b.take_compiled(take)).collect(),
            ),
        }
    }

    /// Return `(eq_prefix_len, has_trailing_range)` for dynamic cost estimation.
    pub fn prefix_shape(&self) -> (usize, bool) {
        let DynamicRangeExpr::And { per_part, .. } = self else {
            return (0, true);
        };
        let mut eq_prefix = 0usize;
        let mut has_range = false;
        for (part_idx, preds) in per_part {
            if *part_idx != eq_prefix {
                break;
            }
            if preds.iter().any(DynamicPartPred::guarantees_point) {
                eq_prefix += 1;
            } else {
                has_range = true;
                break;
            }
        }
        (eq_prefix, has_range)
    }

    /// If this dynamic expression is a single equality `col = expr` on a
    /// single-column unique key (and not `<=>`), return `Some(expr)` for `PointGet`.
    pub fn as_single_point(&self, schema: &KeySchema) -> Option<ResolvedExpr> {
        if schema.len() != 1 || !schema.unique {
            return None;
        }
        let DynamicRangeExpr::And { per_part, ors } = self else {
            return None;
        };
        if !ors.is_empty() || per_part.len() != 1 {
            return None;
        }
        let (part_idx, preds) = &per_part[0];
        if *part_idx != 0 || preds.len() != 1 {
            return None;
        }
        match &preds[0] {
            DynamicPartPred::Eq(e) => {
                if is_string_or_blob_type(&schema.parts[0].data_type) && !is_string_or_blob_expr(e)
                {
                    return None;
                }
                Some(e.clone())
            }
            _ => None,
        }
    }

    /// If every branch resolves to full key-point tuples on `schema` (e.g.
    /// `id IN (?, ?)`, `a = ? AND b = ?`, `(a = ? AND b = ?) OR (a = ? AND b = ?)`),
    /// return the tuple expressions for `MultiGet`.
    /// Never lowers `NullSafeEq` (`<=>`) because `MultiGet` uses `key::for_point`
    /// which treats `NULL` as no-match.
    pub fn as_multi_points(&self, schema: &KeySchema) -> Option<Vec<Vec<ResolvedExpr>>> {
        match self {
            DynamicRangeExpr::Static(rs) => {
                let pts = rs.all_full_points(schema)?;
                pts.iter()
                    .map(|tuple| {
                        if tuple.iter().any(Datum::is_null) {
                            return None;
                        }
                        tuple.iter().map(datum_to_key_expr).collect()
                    })
                    .collect()
            }
            DynamicRangeExpr::And { per_part, ors } => {
                if !ors.is_empty() || per_part.len() != schema.len() {
                    return None;
                }
                let mut per_part_exprs: Vec<Vec<ResolvedExpr>> = Vec::with_capacity(schema.len());
                let mut total: usize = 1;
                for (expected_idx, (part_idx, preds)) in per_part.iter().enumerate() {
                    if *part_idx != expected_idx || preds.len() != 1 {
                        return None;
                    }
                    let is_str = is_string_or_blob_type(&schema.parts[*part_idx].data_type);
                    let exprs: Vec<ResolvedExpr> = match &preds[0] {
                        DynamicPartPred::Eq(e) => {
                            if is_str && !is_string_or_blob_expr(e) {
                                return None;
                            }
                            vec![e.clone()]
                        }
                        DynamicPartPred::InList(list) => {
                            if is_str && list.iter().any(|e| !is_string_or_blob_expr(e)) {
                                return None;
                            }
                            list.clone()
                        }
                        DynamicPartPred::Static(ivs) => {
                            let mut pts = Vec::with_capacity(ivs.len());
                            for iv in ivs {
                                let d = iv.as_point()?;
                                if d.is_null() {
                                    return None;
                                }
                                pts.push(datum_to_key_expr(d)?);
                            }
                            pts
                        }
                        _ => return None,
                    };
                    if exprs.is_empty() {
                        return None;
                    }
                    total = total.checked_mul(exprs.len())?;
                    if total > MAX_COMPOSITE_SPANS {
                        return None;
                    }
                    per_part_exprs.push(exprs);
                }
                let mut tuples: Vec<Vec<ResolvedExpr>> = vec![Vec::with_capacity(schema.len())];
                for part_vals in per_part_exprs {
                    let mut next = Vec::with_capacity(tuples.len() * part_vals.len());
                    for prefix in &tuples {
                        for val in &part_vals {
                            let mut t = prefix.clone();
                            t.push(val.clone());
                            next.push(t);
                        }
                    }
                    tuples = next;
                }
                Some(tuples)
            }
            DynamicRangeExpr::Or(branches) => {
                let mut out = Vec::new();
                for br in branches {
                    let pts = br.as_multi_points(schema)?;
                    if out.len().saturating_add(pts.len()) > MAX_COMPOSITE_SPANS {
                        return None;
                    }
                    out.extend(pts);
                }
                (!out.is_empty()).then_some(out)
            }
        }
    }

    /// If this dynamic expression is a single contiguous range on a 1-column,
    /// ascending, non-nullable, non-prefixed key with at most one lower bound
    /// and at most one upper bound, return `(start, inc_start, end, inc_end)`
    /// for `RangeScan`.
    pub fn as_single_range(
        &self,
        schema: &KeySchema,
    ) -> Option<(Option<ResolvedExpr>, bool, Option<ResolvedExpr>, bool)> {
        if schema.len() != 1
            || schema.parts[0].descending
            || schema.parts[0].is_prefix_truncated()
            || schema.parts[0].nullable
        {
            return None;
        }
        let DynamicRangeExpr::And { per_part, ors } = self else {
            return None;
        };
        if !ors.is_empty() || per_part.len() != 1 || per_part[0].0 != 0 {
            return None;
        }
        let is_str = is_string_or_blob_type(&schema.parts[0].data_type);
        let mut start: Option<(ResolvedExpr, bool)> = None;
        let mut end: Option<(ResolvedExpr, bool)> = None;
        for pred in &per_part[0].1 {
            match pred {
                DynamicPartPred::Gt(e) => {
                    if start.is_some() || (is_str && !is_string_or_blob_expr(e)) {
                        return None;
                    }
                    start = Some((e.clone(), false));
                }
                DynamicPartPred::GtEq(e) => {
                    if start.is_some() || (is_str && !is_string_or_blob_expr(e)) {
                        return None;
                    }
                    start = Some((e.clone(), true));
                }
                DynamicPartPred::Lt(e) => {
                    if end.is_some() || (is_str && !is_string_or_blob_expr(e)) {
                        return None;
                    }
                    end = Some((e.clone(), false));
                }
                DynamicPartPred::LtEq(e) => {
                    if end.is_some() || (is_str && !is_string_or_blob_expr(e)) {
                        return None;
                    }
                    end = Some((e.clone(), true));
                }
                DynamicPartPred::Between { low, high } => {
                    if start.is_some()
                        || end.is_some()
                        || (is_str
                            && (!is_string_or_blob_expr(low) || !is_string_or_blob_expr(high)))
                    {
                        return None;
                    }
                    start = Some((low.clone(), true));
                    end = Some((high.clone(), true));
                }
                DynamicPartPred::Static(ivs) if ivs.len() == 1 => {
                    let iv = &ivs[0];
                    match &iv.low {
                        BoundVal::Unbounded => {}
                        BoundVal::Included(d) => {
                            if start.is_some() || d.is_null() {
                                return None;
                            }
                            start = Some((datum_to_key_expr(d)?, true));
                        }
                        BoundVal::Excluded(d) => {
                            if start.is_some() || d.is_null() {
                                return None;
                            }
                            start = Some((datum_to_key_expr(d)?, false));
                        }
                        BoundVal::SortKeyIncluded(_) | BoundVal::SortKeyExcluded(_) => {
                            return None;
                        }
                    }
                    match &iv.high {
                        BoundVal::Unbounded => {}
                        BoundVal::Included(d) => {
                            if end.is_some() || d.is_null() {
                                return None;
                            }
                            end = Some((datum_to_key_expr(d)?, true));
                        }
                        BoundVal::Excluded(d) => {
                            if end.is_some() || d.is_null() {
                                return None;
                            }
                            end = Some((datum_to_key_expr(d)?, false));
                        }
                        BoundVal::SortKeyIncluded(_) | BoundVal::SortKeyExcluded(_) => {
                            return None;
                        }
                    }
                }
                _ => return None,
            }
        }
        if start.is_none() && end.is_none() {
            return None;
        }
        let (sk, is) = match start {
            Some((e, inc)) => (Some(e), inc),
            None => (None, false),
        };
        let (ek, ie) = match end {
            Some((e, inc)) => (Some(e), inc),
            None => (None, false),
        };
        Some((sk, is, ek, ie))
    }

    pub fn span_count_hint(&self) -> usize {
        match self {
            DynamicRangeExpr::Static(rs) => rs.spans.len(),
            DynamicRangeExpr::And { .. } => 1,
            DynamicRangeExpr::Or(branches) => branches.iter().map(Self::span_count_hint).sum(),
        }
    }
}

/// Compiled form of [`DynamicRangeExpr`], evaluated once in `MultiRange::open()`.
#[derive(Debug, Clone)]
pub enum CompiledDynamicRangeExpr {
    Static(RangeSet),
    And {
        per_part: Vec<(usize, Vec<CompiledDynamicPartPred>)>,
        ors: Vec<CompiledDynamicRangeExpr>,
    },
    Or(Vec<CompiledDynamicRangeExpr>),
}

impl CompiledDynamicRangeExpr {
    pub fn evaluate(&self, schema: &KeySchema, eval_ctx: &EvalCtx<'_>) -> ExecutorResult<RangeSet> {
        match self {
            CompiledDynamicRangeExpr::Static(rs) => Ok(rs.clone()),
            CompiledDynamicRangeExpr::Or(branches) => {
                let mut combined = RangeSet::empty();
                for br in branches {
                    let sub = br.evaluate(schema, eval_ctx)?;
                    combined = combined.union(&sub, schema);
                }
                Ok(combined)
            }
            CompiledDynamicRangeExpr::And { per_part, ors } => {
                let mut current = RangeSet::full();
                for (step_idx, (part_idx, preds)) in per_part.iter().enumerate() {
                    let has_more_parts = step_idx + 1 < per_part.len();
                    let spec = &schema.parts[*part_idx];
                    let mut part_intervals: Option<Vec<PartInterval>> = None;
                    for pred in preds {
                        let ivs = pred.eval_intervals(spec, eval_ctx)?;
                        if ivs.is_empty() {
                            return Ok(RangeSet::empty());
                        }
                        part_intervals = match part_intervals {
                            None => {
                                if has_more_parts && ivs.iter().all(|iv| iv.as_point().is_some()) {
                                    Some(dedup_point_intervals(ivs, spec.collation))
                                } else {
                                    Some(coalesce_intervals(ivs, spec))
                                }
                            }
                            Some(existing) => {
                                let mut inter = Vec::new();
                                for a in &existing {
                                    for b in &ivs {
                                        if let Some(m) = a.intersect(b, spec) {
                                            inter.push(m);
                                        }
                                    }
                                }
                                if inter.is_empty() {
                                    return Ok(RangeSet::empty());
                                }
                                if has_more_parts && inter.iter().all(|iv| iv.as_point().is_some())
                                {
                                    Some(dedup_point_intervals(inter, spec.collation))
                                } else {
                                    Some(coalesce_intervals(inter, spec))
                                }
                            }
                        };
                    }
                    let Some(ivs) = part_intervals else {
                        break;
                    };
                    if !current
                        .spans
                        .iter()
                        .all(|s| s.prefix_eq.len() == *part_idx && s.tail.is_none())
                    {
                        break;
                    }
                    if current.spans.len().saturating_mul(ivs.len()) > MAX_COMPOSITE_SPANS {
                        break;
                    }
                    let mut next_spans = Vec::with_capacity(current.spans.len() * ivs.len());
                    for span in &current.spans {
                        for iv in &ivs {
                            next_spans.push(KeySpan::from_prefix_and_tail(
                                span.prefix_eq.clone(),
                                Some(iv.clone()),
                            ));
                        }
                    }
                    // When further composite key parts follow and every span is
                    // an exact point on this part, keep them as discrete
                    // `prefix_eq` points rather than coalescing adjacent
                    // integers into a `[a, b]` range (which would block
                    // narrowing subsequent key parts).
                    if has_more_parts
                        && next_spans
                            .iter()
                            .all(|s| s.prefix_eq.len() == part_idx + 1 && s.tail.is_none())
                    {
                        next_spans
                            .sort_by(|a, b| cmp_prefix_slice(&a.prefix_eq, &b.prefix_eq, schema));
                        next_spans.dedup();
                        current = RangeSet { spans: next_spans };
                    } else {
                        current = RangeSet::from_spans(next_spans, schema);
                    }
                    if !current
                        .spans
                        .iter()
                        .all(|s| s.prefix_eq.len() == part_idx + 1 && s.tail.is_none())
                    {
                        break;
                    }
                }
                for sub in ors {
                    let sub_rs = sub.evaluate(schema, eval_ctx)?;
                    current = current.intersect(&sub_rs, schema);
                    if current.is_empty() {
                        return Ok(RangeSet::empty());
                    }
                }
                Ok(current)
            }
        }
    }
}

/// Source of key spans carried by `PhysicalPlan::MultiRange`.
#[derive(Debug, Clone)]
pub enum RangeSource {
    /// Static constants resolved at plan time.
    Static(RangeSet),
    /// Runtime-constant expressions (e.g. `?` parameters) resolved at `open()`.
    Dynamic(DynamicRangeExpr),
}

impl RangeSource {
    pub fn as_static(&self) -> Option<&RangeSet> {
        match self {
            RangeSource::Static(rs) => Some(rs),
            RangeSource::Dynamic(_) => None,
        }
    }

    pub fn span_count_hint(&self) -> usize {
        match self {
            RangeSource::Static(rs) => rs.spans.len(),
            RangeSource::Dynamic(dyn_expr) => dyn_expr.span_count_hint(),
        }
    }

    pub fn push_exprs<F: FnMut(&ResolvedExpr)>(&self, push: &mut F) {
        if let RangeSource::Dynamic(dyn_expr) = self {
            dyn_expr.push_exprs(push);
        }
    }

    pub fn take_compiled<F: FnMut() -> Arc<ExecExpr>>(&self, take: &mut F) -> CompiledRangeSource {
        match self {
            RangeSource::Static(rs) => CompiledRangeSource::Static(rs.clone()),
            RangeSource::Dynamic(dyn_expr) => {
                CompiledRangeSource::Dynamic(dyn_expr.take_compiled(take))
            }
        }
    }
}

/// Compiled form of [`RangeSource`] held by the `MultiRange` executor.
#[derive(Debug, Clone)]
pub enum CompiledRangeSource {
    Static(RangeSet),
    Dynamic(CompiledDynamicRangeExpr),
}

impl CompiledRangeSource {
    pub fn resolve(&self, schema: &KeySchema, eval_ctx: &EvalCtx<'_>) -> ExecutorResult<RangeSet> {
        match self {
            CompiledRangeSource::Static(rs) => Ok(rs.clone()),
            CompiledRangeSource::Dynamic(dyn_expr) => dyn_expr.evaluate(schema, eval_ctx),
        }
    }
}

/// Result of extracting an access path from a filter predicate against a [`KeySchema`].
#[derive(Debug, Clone)]
pub struct AccessExtraction {
    pub source: RangeSource,
    /// Conjuncts NOT completely proven by `source` (must remain as residual filter).
    pub residual: Vec<ResolvedExpr>,
    /// True iff `source` is non-full (either empty or narrower than a full scan).
    pub narrowed: bool,
}

impl AccessExtraction {
    /// Return the static [`RangeSet`] if all extracted bounds were compile-time
    /// constants.
    pub fn as_static(&self) -> Option<&RangeSet> {
        self.source.as_static()
    }
}

fn try_const_datum(expr: &ResolvedExpr) -> Option<Datum> {
    match expr {
        ResolvedExpr::Collate { expr: inner, .. } => try_const_datum(inner),
        ResolvedExpr::Literal(Literal::Placeholder(_)) => None,
        ResolvedExpr::Literal(lit) => Some(Datum::from_literal(lit)),
        ResolvedExpr::UnaryOp {
            op: UnaryOp::Plus,
            expr: inner,
            ..
        } => try_const_datum(inner),
        ResolvedExpr::UnaryOp {
            op: UnaryOp::Neg,
            expr: inner,
            ..
        } => {
            let val = try_const_datum(inner)?;
            match eval_unary_op(&UnaryOp::Neg, &val) {
                Ok(v) => Some(v),
                Err(_) => match val {
                    Datum::UnsignedInt(u) => Some(Datum::Decimal {
                        value: -(u as i128),
                        scale: 0,
                    }),
                    Datum::Int(i) => Some(Datum::Decimal {
                        value: -(i as i128),
                        scale: 0,
                    }),
                    _ => None,
                },
            }
        }
        _ => None,
    }
}

fn flatten_and_refs<'a>(expr: &'a ResolvedExpr, out: &mut Vec<&'a ResolvedExpr>) {
    let mut stack = vec![expr];
    while let Some(node) = stack.pop() {
        if let ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } = node
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(node);
        }
    }
}

fn flatten_or_refs<'a>(expr: &'a ResolvedExpr, out: &mut Vec<&'a ResolvedExpr>) {
    let mut stack = vec![expr];
    while let Some(node) = stack.pop() {
        if let ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } = node
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(node);
        }
    }
}

enum AtomicConstraint {
    Static {
        part_idx: usize,
        intervals: Vec<PartInterval>,
        exact: bool,
    },
    Dynamic {
        part_idx: usize,
        pred: Box<DynamicPartPred>,
        exact: bool,
    },
}

impl AtomicConstraint {
    fn part_idx(&self) -> usize {
        match self {
            AtomicConstraint::Static { part_idx, .. }
            | AtomicConstraint::Dynamic { part_idx, .. } => *part_idx,
        }
    }
}

/// Extract a single-part constraint from an atomic predicate on key part `p`.
/// Handles static constants, placeholders / safe constant expressions,
/// `LIKE 'prefix%'`, `IS [NOT] NULL`, and `<=>`.
fn extract_atomic_part_constraint(
    expr: &ResolvedExpr,
    schema: &KeySchema,
) -> Option<AtomicConstraint> {
    match expr {
        ResolvedExpr::IsNull { expr: lhs, negated } => {
            let ResolvedExpr::Column(c) = lhs.as_ref() else {
                return None;
            };
            if c.is_outer_ref {
                return None;
            }
            // MySQL ODBC quirk: `date_not_null_col IS NULL` matches `'0000-00-00'`
            // (and `datetime_not_null_col IS NULL` matches `'0000-00-00 00:00:00'`).
            // Do not prune the index range to empty for these columns.
            if !*negated
                && !c.nullable
                && c.data_type == DataType::Timestamp
                && matches!(
                    c.type_meta.temporal_kind,
                    crate::catalog::TemporalKind::Date | crate::catalog::TemporalKind::DateTime
                )
            {
                return None;
            }
            let part_idx = schema.part_position(c.index)?;
            let spec = &schema.parts[part_idx];
            let (iv, exact) = if *negated {
                PartInterval::from_is_not_null(spec)
            } else {
                PartInterval::from_is_null(spec)
            };
            // On a non-nullable column, `IS NOT NULL` is always full (doesn't narrow).
            if iv.as_ref().is_some_and(PartInterval::is_full) {
                return None;
            }
            Some(AtomicConstraint::Static {
                part_idx,
                intervals: iv.into_iter().collect(),
                exact,
            })
        }
        ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::Like,
            right,
            ..
        } => {
            let ResolvedExpr::Column(c) = left.unwrap_collate() else {
                return None;
            };
            if c.is_outer_ref {
                return None;
            }
            let part_idx = schema.part_position(c.index)?;
            let spec = &schema.parts[part_idx];
            if matches!(spec.data_type, DataType::Varchar(_) | DataType::Text) {
                let cmp_col =
                    ResolvedExpr::comparison_collation(left, right, "LIKE", CollationId::DEFAULT)
                        .ok()?;
                if cmp_col != spec.collation {
                    return None;
                }
            }
            let Datum::String(pattern) = try_const_datum(right)? else {
                return None;
            };
            let (iv, exact) = PartInterval::from_like_prefix(&pattern, spec)?;
            Some(AtomicConstraint::Static {
                part_idx,
                intervals: iv.into_iter().collect(),
                exact,
            })
        }
        ResolvedExpr::BinaryOp {
            left, op, right, ..
        } => {
            let (col_idx, effective_op, bound_expr) =
                if let ResolvedExpr::Column(c) = left.unwrap_collate() {
                    if c.is_outer_ref {
                        return None;
                    }
                    (c.index, *op, right.as_ref())
                } else if let ResolvedExpr::Column(c) = right.unwrap_collate() {
                    if c.is_outer_ref {
                        return None;
                    }
                    let flipped = match op {
                        BinaryOp::Eq => BinaryOp::Eq,
                        BinaryOp::Spaceship => BinaryOp::Spaceship,
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::LtEq => BinaryOp::GtEq,
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::GtEq => BinaryOp::LtEq,
                        _ => return None,
                    };
                    (c.index, flipped, left.as_ref())
                } else {
                    return None;
                };
            let part_idx = schema.part_position(col_idx)?;
            let spec = &schema.parts[part_idx];
            if matches!(spec.data_type, DataType::Varchar(_) | DataType::Text) {
                let cmp_col =
                    ResolvedExpr::comparison_collation(left, right, "=", CollationId::DEFAULT)
                        .ok()?;
                if cmp_col != spec.collation {
                    return None;
                }
            }
            let is_str_col = is_string_or_blob_type(&spec.data_type);
            if let Some(const_val) = try_const_datum(bound_expr) {
                // MySQL compares string columns against numbers numerically, so
                // a lexicographic string index cannot narrow `varchar_col = 123`.
                if is_str_col && is_numeric_or_bool_datum(&const_val) {
                    return None;
                }
                match effective_op {
                    BinaryOp::Eq => {
                        let (iv, exact) = PartInterval::from_point(const_val, spec);
                        Some(AtomicConstraint::Static {
                            part_idx,
                            intervals: iv.into_iter().collect(),
                            exact,
                        })
                    }
                    BinaryOp::Spaceship => {
                        let (iv, exact) = PartInterval::from_null_safe_eq(const_val, spec);
                        Some(AtomicConstraint::Static {
                            part_idx,
                            intervals: iv.into_iter().collect(),
                            exact,
                        })
                    }
                    BinaryOp::Gt => {
                        let (iv, exact) =
                            PartInterval::from_comparison(const_val, true, false, spec);
                        Some(AtomicConstraint::Static {
                            part_idx,
                            intervals: iv.into_iter().collect(),
                            exact,
                        })
                    }
                    BinaryOp::GtEq => {
                        let (iv, exact) =
                            PartInterval::from_comparison(const_val, true, true, spec);
                        Some(AtomicConstraint::Static {
                            part_idx,
                            intervals: iv.into_iter().collect(),
                            exact,
                        })
                    }
                    BinaryOp::Lt => {
                        let (iv, exact) =
                            PartInterval::from_comparison(const_val, false, false, spec);
                        Some(AtomicConstraint::Static {
                            part_idx,
                            intervals: iv.into_iter().collect(),
                            exact,
                        })
                    }
                    BinaryOp::LtEq => {
                        let (iv, exact) =
                            PartInterval::from_comparison(const_val, false, true, spec);
                        Some(AtomicConstraint::Static {
                            part_idx,
                            intervals: iv.into_iter().collect(),
                            exact,
                        })
                    }
                    _ => None,
                }
            } else if is_safe_constant_bound(bound_expr) {
                if is_str_col
                    && !expr_contains_placeholder(bound_expr)
                    && !is_string_or_blob_type(&bound_expr.data_type())
                {
                    return None;
                }
                let exact = !spec.is_prefix_truncated()
                    && (!is_str_col || is_string_or_blob_expr(bound_expr));
                let pred = match effective_op {
                    BinaryOp::Eq => DynamicPartPred::Eq(bound_expr.clone()),
                    BinaryOp::Spaceship => DynamicPartPred::NullSafeEq(bound_expr.clone()),
                    BinaryOp::Gt => DynamicPartPred::Gt(bound_expr.clone()),
                    BinaryOp::GtEq => DynamicPartPred::GtEq(bound_expr.clone()),
                    BinaryOp::Lt => DynamicPartPred::Lt(bound_expr.clone()),
                    BinaryOp::LtEq => DynamicPartPred::LtEq(bound_expr.clone()),
                    _ => return None,
                };
                Some(AtomicConstraint::Dynamic {
                    part_idx,
                    pred: Box::new(pred),
                    exact,
                })
            } else {
                None
            }
        }
        ResolvedExpr::Between {
            expr: lhs,
            low,
            high,
            negated: false,
        } => {
            let ResolvedExpr::Column(c) = lhs.unwrap_collate() else {
                return None;
            };
            if c.is_outer_ref {
                return None;
            }
            let part_idx = schema.part_position(c.index)?;
            let spec = &schema.parts[part_idx];
            if matches!(spec.data_type, DataType::Varchar(_) | DataType::Text) {
                let cmp_lo =
                    ResolvedExpr::comparison_collation(lhs, low, "BETWEEN", CollationId::DEFAULT)
                        .ok()?;
                let cmp_hi =
                    ResolvedExpr::comparison_collation(lhs, high, "BETWEEN", CollationId::DEFAULT)
                        .ok()?;
                if cmp_lo != spec.collation || cmp_hi != spec.collation {
                    return None;
                }
            }
            let is_str_col = is_string_or_blob_type(&spec.data_type);
            if let (Some(ld), Some(hd)) = (try_const_datum(low), try_const_datum(high)) {
                if is_str_col && (is_numeric_or_bool_datum(&ld) || is_numeric_or_bool_datum(&hd)) {
                    return None;
                }
                let (low_iv, ex1) = PartInterval::from_comparison(ld, true, true, spec);
                let (high_iv, ex2) = PartInterval::from_comparison(hd, false, true, spec);
                let combined = match (low_iv, high_iv) {
                    (Some(a), Some(b)) => a.intersect(&b, spec),
                    _ => None,
                };
                Some(AtomicConstraint::Static {
                    part_idx,
                    intervals: combined.into_iter().collect(),
                    exact: ex1 && ex2,
                })
            } else if is_safe_constant_bound(low) && is_safe_constant_bound(high) {
                if is_str_col
                    && ((!expr_contains_placeholder(low)
                        && !is_string_or_blob_type(&low.data_type()))
                        || (!expr_contains_placeholder(high)
                            && !is_string_or_blob_type(&high.data_type())))
                {
                    return None;
                }
                let exact = !spec.is_prefix_truncated()
                    && (!is_str_col
                        || (is_string_or_blob_expr(low) && is_string_or_blob_expr(high)));
                Some(AtomicConstraint::Dynamic {
                    part_idx,
                    pred: Box::new(DynamicPartPred::Between {
                        low: low.as_ref().clone(),
                        high: high.as_ref().clone(),
                    }),
                    exact,
                })
            } else {
                None
            }
        }
        ResolvedExpr::InList {
            expr: lhs,
            list,
            negated: false,
        } => {
            let ResolvedExpr::Column(c) = lhs.unwrap_collate() else {
                return None;
            };
            if c.is_outer_ref || list.len() > MAX_COMPOSITE_SPANS {
                return None;
            }
            let part_idx = schema.part_position(c.index)?;
            let spec = &schema.parts[part_idx];
            if matches!(spec.data_type, DataType::Varchar(_) | DataType::Text) {
                for item in list {
                    let cmp_col =
                        ResolvedExpr::comparison_collation(lhs, item, "IN", CollationId::DEFAULT)
                            .ok()?;
                    if cmp_col != spec.collation {
                        return None;
                    }
                }
            }
            let is_str_col = is_string_or_blob_type(&spec.data_type);
            if list.iter().all(|item| try_const_datum(item).is_some()) {
                let mut intervals = Vec::with_capacity(list.len());
                let mut all_exact = true;
                for item in list {
                    let d = try_const_datum(item)?;
                    if is_str_col && is_numeric_or_bool_datum(&d) {
                        return None;
                    }
                    let (iv, ex) = PartInterval::from_point(d, spec);
                    all_exact &= ex;
                    if let Some(iv) = iv {
                        intervals.push(iv);
                    }
                }
                Some(AtomicConstraint::Static {
                    part_idx,
                    intervals,
                    exact: all_exact,
                })
            } else if !list.is_empty() && list.iter().all(is_safe_constant_bound) {
                if is_str_col
                    && list.iter().any(|e| {
                        !expr_contains_placeholder(e) && !is_string_or_blob_type(&e.data_type())
                    })
                {
                    return None;
                }
                let exact = !spec.is_prefix_truncated()
                    && (!is_str_col || list.iter().all(is_string_or_blob_expr));
                Some(AtomicConstraint::Dynamic {
                    part_idx,
                    pred: Box::new(DynamicPartPred::InList(list.clone())),
                    exact,
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Extract a [`RangeSource`] and proof-based residual filter from `filter` against `schema`.
///
/// Handles:
/// - `Literal(Boolean(false))` -> empty `RangeSet` (proven contradiction)
/// - Conjunctions (`AND`) across leading and composite key parts (static & placeholder)
/// - `LIKE 'prefix%'` on string columns, `IS NULL`, `IS NOT NULL`, and `<=>`
/// - Disjunctions (`OR`) whose every branch narrows the key (producing a union
///   of `RangeSet`s or `DynamicRangeExpr::Or`).
pub fn extract_access_path(filter: &ResolvedExpr, schema: &KeySchema) -> AccessExtraction {
    if schema.is_empty() {
        return AccessExtraction {
            source: RangeSource::Static(RangeSet::full()),
            residual: vec![filter.clone()],
            narrowed: false,
        };
    }

    if matches!(filter, ResolvedExpr::Literal(Literal::Boolean(false))) {
        return AccessExtraction {
            source: RangeSource::Static(RangeSet::empty()),
            residual: Vec::new(),
            narrowed: true,
        };
    }

    // Handle top-level OR: if EVERY branch narrows the key, union their RangeSources.
    if matches!(
        filter,
        ResolvedExpr::BinaryOp {
            op: BinaryOp::Or,
            ..
        }
    ) {
        let mut branches = Vec::new();
        flatten_or_refs(filter, &mut branches);
        let mut subs = Vec::with_capacity(branches.len());
        let mut any_dynamic = false;
        let mut all_exact_no_residual = true;
        for br in &branches {
            let sub = extract_conjunction(br, schema);
            if !sub.narrowed {
                return AccessExtraction {
                    source: RangeSource::Static(RangeSet::full()),
                    residual: vec![filter.clone()],
                    narrowed: false,
                };
            }
            if !sub.residual.is_empty() {
                all_exact_no_residual = false;
            }
            if matches!(sub.source, RangeSource::Dynamic(_)) {
                any_dynamic = true;
            }
            subs.push(sub);
        }
        let residual = if all_exact_no_residual {
            Vec::new()
        } else {
            vec![filter.clone()]
        };
        if !any_dynamic {
            let mut combined = RangeSet::empty();
            for sub in subs {
                if let RangeSource::Static(rs) = sub.source {
                    combined = combined.union(&rs, schema);
                    if combined.spans.len() > MAX_COMPOSITE_SPANS {
                        return AccessExtraction {
                            source: RangeSource::Static(RangeSet::full()),
                            residual: vec![filter.clone()],
                            narrowed: false,
                        };
                    }
                }
            }
            if !combined.is_full() {
                return AccessExtraction {
                    source: RangeSource::Static(combined),
                    residual,
                    narrowed: true,
                };
            }
            return AccessExtraction {
                source: RangeSource::Static(RangeSet::full()),
                residual: vec![filter.clone()],
                narrowed: false,
            };
        }
        let dyn_branches: Vec<DynamicRangeExpr> = subs
            .into_iter()
            .map(|sub| match sub.source {
                RangeSource::Static(rs) => DynamicRangeExpr::Static(rs),
                RangeSource::Dynamic(de) => de,
            })
            .collect();
        return AccessExtraction {
            source: RangeSource::Dynamic(DynamicRangeExpr::Or(dyn_branches)),
            residual,
            narrowed: true,
        };
    }

    extract_conjunction(filter, schema)
}

/// Extract access path from a conjunction (single predicate or `AND` chain).
fn extract_conjunction(filter: &ResolvedExpr, schema: &KeySchema) -> AccessExtraction {
    let mut conjuncts = Vec::new();
    flatten_and_refs(filter, &mut conjuncts);

    // Quick contradiction check
    if conjuncts
        .iter()
        .any(|c| matches!(c, ResolvedExpr::Literal(Literal::Boolean(false))))
    {
        return AccessExtraction {
            source: RangeSource::Static(RangeSet::empty()),
            residual: Vec::new(),
            narrowed: true,
        };
    }

    struct StaticPartConstraint {
        conjunct_idx: usize,
        intervals: Vec<PartInterval>,
        exact: bool,
    }

    struct DynPartConstraint {
        conjunct_idx: usize,
        pred: DynamicPartPred,
        exact: bool,
    }

    enum PartItem {
        Static(StaticPartConstraint),
        Dynamic(Box<DynPartConstraint>),
    }

    let mut per_part: Vec<Vec<PartItem>> = (0..schema.len()).map(|_| Vec::new()).collect();
    let mut or_sub_extractions: Vec<(usize, RangeSource, bool)> = Vec::new();

    for (ci, conj) in conjuncts.iter().enumerate() {
        if let Some(constraint) = extract_atomic_part_constraint(conj, schema) {
            let p = constraint.part_idx();
            match constraint {
                AtomicConstraint::Static {
                    intervals, exact, ..
                } => per_part[p].push(PartItem::Static(StaticPartConstraint {
                    conjunct_idx: ci,
                    intervals,
                    exact,
                })),
                AtomicConstraint::Dynamic { pred, exact, .. } => {
                    per_part[p].push(PartItem::Dynamic(Box::new(DynPartConstraint {
                        conjunct_idx: ci,
                        pred: *pred,
                        exact,
                    })))
                }
            }
        } else if matches!(
            conj,
            ResolvedExpr::BinaryOp {
                op: BinaryOp::Or,
                ..
            }
        ) {
            let sub = extract_access_path(conj, schema);
            if sub.narrowed {
                or_sub_extractions.push((ci, sub.source, sub.residual.is_empty()));
            }
        }
    }

    // Check whether any leading key part (before the first gap) or nested OR
    // contains a dynamic bound expression.
    let mut has_dynamic = or_sub_extractions
        .iter()
        .any(|(_, src, _)| matches!(src, RangeSource::Dynamic(_)));
    for items in &per_part {
        if items.is_empty() {
            break;
        }
        if items.iter().any(|i| matches!(i, PartItem::Dynamic(_))) {
            has_dynamic = true;
            break;
        }
    }

    let mut proven = vec![false; conjuncts.len()];

    if !has_dynamic {
        // Pure static path: full compile-time normalization, coalescing, and
        // contradiction detection.
        let mut current = RangeSet::full();
        let mut narrowed = false;

        for (p, items) in per_part.iter().enumerate() {
            if items.is_empty() {
                break;
            }
            let spec = &schema.parts[p];

            let mut part_intervals: Option<Vec<PartInterval>> = None;
            for item in items {
                let PartItem::Static(c) = item else {
                    unreachable!()
                };
                if c.intervals.is_empty() {
                    return AccessExtraction {
                        source: RangeSource::Static(RangeSet::empty()),
                        residual: Vec::new(),
                        narrowed: true,
                    };
                }
                part_intervals = match part_intervals {
                    None => Some(coalesce_intervals(c.intervals.clone(), spec)),
                    Some(existing) => {
                        let mut inter = Vec::new();
                        for a in &existing {
                            for b in &c.intervals {
                                if let Some(m) = a.intersect(b, spec) {
                                    inter.push(m);
                                }
                            }
                        }
                        if inter.is_empty() {
                            return AccessExtraction {
                                source: RangeSource::Static(RangeSet::empty()),
                                residual: Vec::new(),
                                narrowed: true,
                            };
                        }
                        Some(coalesce_intervals(inter, spec))
                    }
                };
            }

            let Some(ivs) = part_intervals else {
                break;
            };

            if !current
                .spans
                .iter()
                .all(|s| s.prefix_eq.len() == p && s.tail.is_none())
            {
                break;
            }
            if current.spans.len().saturating_mul(ivs.len()) > MAX_COMPOSITE_SPANS {
                break;
            }

            let mut next_spans = Vec::with_capacity(current.spans.len() * ivs.len());
            for span in &current.spans {
                for iv in &ivs {
                    next_spans.push(KeySpan::from_prefix_and_tail(
                        span.prefix_eq.clone(),
                        Some(iv.clone()),
                    ));
                }
            }
            current = RangeSet::from_spans(next_spans, schema);
            narrowed = !current.is_full();

            for item in items {
                if let PartItem::Static(c) = item {
                    if c.exact {
                        proven[c.conjunct_idx] = true;
                    }
                }
            }

            if !current
                .spans
                .iter()
                .all(|s| s.prefix_eq.len() == p + 1 && s.tail.is_none())
            {
                break;
            }
        }

        for (ci, src, sub_exact) in or_sub_extractions {
            let RangeSource::Static(sub_rs) = src else {
                unreachable!()
            };
            let (next, truncated) = current.intersect_checked(&sub_rs, schema);
            current = next;
            narrowed = !current.is_full();
            if sub_exact && !truncated {
                proven[ci] = true;
            }
            if current.is_empty() {
                return AccessExtraction {
                    source: RangeSource::Static(RangeSet::empty()),
                    residual: Vec::new(),
                    narrowed: true,
                };
            }
        }

        if !narrowed {
            return AccessExtraction {
                source: RangeSource::Static(RangeSet::full()),
                residual: conjuncts.into_iter().cloned().collect(),
                narrowed: false,
            };
        }

        let residual: Vec<ResolvedExpr> = conjuncts
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !proven[*i])
            .map(|(_, c)| c.clone())
            .collect();

        return AccessExtraction {
            source: RangeSource::Static(current),
            residual,
            narrowed: true,
        };
    }

    // Dynamic path (at least one leading key part or nested OR has a
    // placeholder / runtime-constant expression).
    let mut dyn_parts: Vec<(usize, Vec<DynamicPartPred>)> = Vec::new();
    let mut max_possible_spans: usize = 1;
    let mut prefix_guaranteed_exact = true;
    for (p, items) in per_part.into_iter().enumerate() {
        if items.is_empty() {
            break;
        }
        let spec = &schema.parts[p];
        let mut preds = Vec::with_capacity(items.len());
        let mut any_point = false;
        let mut part_min_max_ivs: usize = usize::MAX;
        let mut part_can_widen_at_runtime = false;
        let mut part_conjuncts: Vec<(usize, bool)> = Vec::with_capacity(items.len());
        for item in items {
            match item {
                PartItem::Static(c) => {
                    if c.intervals.is_empty() {
                        return AccessExtraction {
                            source: RangeSource::Static(RangeSet::empty()),
                            residual: Vec::new(),
                            narrowed: true,
                        };
                    }
                    part_min_max_ivs = part_min_max_ivs.min(c.intervals.len());
                    part_conjuncts.push((c.conjunct_idx, c.exact));
                    let pred = DynamicPartPred::Static(c.intervals);
                    if pred.guarantees_point() {
                        any_point = true;
                    }
                    preds.push(pred);
                }
                PartItem::Dynamic(c) => {
                    let pred_max = match &c.pred {
                        DynamicPartPred::InList(list) => list.len(),
                        DynamicPartPred::Static(ivs) => ivs.len(),
                        _ => 1,
                    };
                    part_min_max_ivs = part_min_max_ivs.min(pred_max);
                    if is_string_or_blob_type(&spec.data_type) && !c.exact {
                        // A runtime numeric parameter on a string column widens
                        // this part to `PartInterval::full()`, preventing any
                        // subsequent parts from applying.
                        part_can_widen_at_runtime = true;
                    }
                    part_conjuncts.push((c.conjunct_idx, c.exact));
                    if c.pred.guarantees_point() {
                        any_point = true;
                    }
                    preds.push(c.pred);
                }
            }
        }
        let part_max_ivs = if part_min_max_ivs == usize::MAX {
            1
        } else {
            part_min_max_ivs
        };
        let next_max_spans = max_possible_spans.saturating_mul(part_max_ivs);
        let can_overflow = next_max_spans > MAX_COMPOSITE_SPANS;
        if prefix_guaranteed_exact && !can_overflow {
            for (ci, exact) in part_conjuncts {
                if exact {
                    proven[ci] = true;
                }
            }
        }
        max_possible_spans = next_max_spans;
        if can_overflow || part_can_widen_at_runtime {
            prefix_guaranteed_exact = false;
        }
        dyn_parts.push((p, preds));
        if !any_point {
            break;
        }
    }

    let mut dyn_ors = Vec::with_capacity(or_sub_extractions.len());
    for (_ci, src, _sub_exact) in or_sub_extractions {
        // Dynamic OR intersections can overflow `MAX_COMPOSITE_SPANS` at
        // runtime, so retain the OR conjunct in `residual` to stay sound.
        match src {
            RangeSource::Static(rs) => dyn_ors.push(DynamicRangeExpr::Static(rs)),
            RangeSource::Dynamic(de) => dyn_ors.push(de),
        }
    }

    if dyn_parts.is_empty() && dyn_ors.is_empty() {
        return AccessExtraction {
            source: RangeSource::Static(RangeSet::full()),
            residual: conjuncts.into_iter().cloned().collect(),
            narrowed: false,
        };
    }

    let residual: Vec<ResolvedExpr> = conjuncts
        .into_iter()
        .enumerate()
        .filter(|(i, _)| !proven[*i])
        .map(|(_, c)| c.clone())
        .collect();

    AccessExtraction {
        source: RangeSource::Dynamic(DynamicRangeExpr::And {
            per_part: dyn_parts,
            ors: dyn_ors,
        }),
        residual,
        narrowed: true,
    }
}

fn coalesce_intervals(mut ivs: Vec<PartInterval>, spec: &KeyColumnSpec) -> Vec<PartInterval> {
    if ivs.len() <= 1 {
        return ivs;
    }
    ivs.sort_by(|a, b| {
        PartInterval::cmp_low(&a.low, &b.low, spec.collation)
            .then_with(|| PartInterval::cmp_high(&a.high, &b.high, spec.collation))
    });
    let mut out: Vec<PartInterval> = Vec::with_capacity(ivs.len());
    for iv in ivs {
        if let Some(last) = out.last_mut() {
            if last.can_merge_ordered(&iv, spec) {
                *last = last.merge_ordered(&iv, spec.collation);
                continue;
            }
        }
        out.push(iv);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::logical::ResolvedColumn;

    fn col(index: usize, name: &str, dt: DataType) -> ResolvedExpr {
        ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: name.to_string(),
            index,
            data_type: dt,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::Binary,
            type_meta: Default::default(),
            enum_set: None,
        })
    }

    fn bin(l: ResolvedExpr, op: BinaryOp, r: ResolvedExpr) -> ResolvedExpr {
        ResolvedExpr::BinaryOp {
            left: Box::new(l),
            op,
            right: Box::new(r),
            result_type: DataType::Boolean,
        }
    }

    fn int_lit(n: i64) -> ResolvedExpr {
        ResolvedExpr::Literal(Literal::Integer(n))
    }

    #[test]
    fn single_col_discrete_integer_merging_and_empty_detection() {
        let schema = KeySchema::single(0, DataType::Int, true);
        let id = col(0, "id", DataType::Int);

        // Dense IN (1, 2, 3, 4, 5) merges into single contiguous span [1, 5]
        let dense_in = ResolvedExpr::InList {
            expr: Box::new(id.clone()),
            list: (1..=5).map(int_lit).collect(),
            negated: false,
        };
        let ext = extract_access_path(&dense_in, &schema);
        assert!(ext.narrowed);
        assert!(ext.residual.is_empty());
        assert_eq!(ext.as_static().unwrap().spans.len(), 1);
        assert_eq!(
            ext.as_static().unwrap().spans[0].tail,
            Some(PartInterval {
                low: BoundVal::Included(Datum::Int(1)),
                high: BoundVal::Included(Datum::Int(5)),
            })
        );

        // Sparse IN (1, 10, 100) stays 3 exact points
        let sparse_in = ResolvedExpr::InList {
            expr: Box::new(id.clone()),
            list: vec![int_lit(100), int_lit(1), int_lit(10)],
            negated: false,
        };
        let ext = extract_access_path(&sparse_in, &schema);
        assert!(ext.narrowed);
        assert!(ext.residual.is_empty());
        assert_eq!(
            ext.as_static().unwrap().all_full_points(&schema),
            Some(vec![
                vec![Datum::Int(1)],
                vec![Datum::Int(10)],
                vec![Datum::Int(100)],
            ])
        );

        // Integer gap contradiction: id > 5 AND id < 6 -> empty!
        let empty_gap = bin(
            bin(id.clone(), BinaryOp::Gt, int_lit(5)),
            BinaryOp::And,
            bin(id.clone(), BinaryOp::Lt, int_lit(6)),
        );
        let ext = extract_access_path(&empty_gap, &schema);
        assert!(ext.narrowed);
        assert!(ext.as_static().unwrap().is_empty());
        assert!(ext.residual.is_empty());

        // Fractional equality on INT PK: id = 2.5 -> empty!
        let frac = bin(id, BinaryOp::Eq, ResolvedExpr::Literal(Literal::Float(2.5)));
        let ext = extract_access_path(&frac, &schema);
        assert!(ext.narrowed);
        assert!(ext.as_static().unwrap().is_empty());
    }

    #[test]
    fn composite_two_and_three_column_key_spans_and_storage_encoding() {
        // Composite key (a INT, b INT, c VARCHAR(32))
        let schema = KeySchema::new(
            vec![
                KeyColumnSpec::plain(0, DataType::Int),
                KeyColumnSpec::plain(1, DataType::Int),
                KeyColumnSpec::plain(2, DataType::Varchar(32)),
            ],
            true,
        );
        let a = col(0, "a", DataType::Int);
        let b = col(1, "b", DataType::Int);
        let c = col(2, "c", DataType::Varchar(32));
        let d = col(3, "d", DataType::Int);

        // a = 1 AND b IN (10, 20) AND c = 'x' AND d > 5
        // -> 2 full points: (1, 10, 'x') and (1, 20, 'x'); residual = [d > 5]
        let pred = bin(
            bin(
                bin(a.clone(), BinaryOp::Eq, int_lit(1)),
                BinaryOp::And,
                ResolvedExpr::InList {
                    expr: Box::new(b.clone()),
                    list: vec![int_lit(10), int_lit(20)],
                    negated: false,
                },
            ),
            BinaryOp::And,
            bin(
                bin(
                    c.clone(),
                    BinaryOp::Eq,
                    ResolvedExpr::Literal(Literal::String("x".into())),
                ),
                BinaryOp::And,
                bin(d, BinaryOp::Gt, int_lit(5)),
            ),
        );
        let ext = extract_access_path(&pred, &schema);
        assert!(ext.narrowed);
        assert_eq!(ext.residual.len(), 1, "only non-key d > 5 stays residual");
        assert_eq!(
            ext.as_static().unwrap().all_full_points(&schema),
            Some(vec![
                vec![Datum::Int(1), Datum::Int(10), Datum::String("x".into())],
                vec![Datum::Int(1), Datum::Int(20), Datum::String("x".into())],
            ])
        );

        // a = 1 AND b >= 5 AND b <= 8 AND c = 'z'
        // Part 1 (b) is a range, so part 2 (c) CANNOT be pushed into prefix_eq
        // and MUST stay in residual!
        let partial = bin(
            bin(a, BinaryOp::Eq, int_lit(1)),
            BinaryOp::And,
            bin(
                ResolvedExpr::Between {
                    expr: Box::new(b),
                    low: Box::new(int_lit(5)),
                    high: Box::new(int_lit(8)),
                    negated: false,
                },
                BinaryOp::And,
                bin(
                    c,
                    BinaryOp::Eq,
                    ResolvedExpr::Literal(Literal::String("z".into())),
                ),
            ),
        );
        let ext = extract_access_path(&partial, &schema);
        assert!(ext.narrowed);
        assert_eq!(ext.as_static().unwrap().spans.len(), 1);
        assert_eq!(
            ext.as_static().unwrap().spans[0].prefix_eq,
            vec![Datum::Int(1)]
        );
        assert_eq!(
            ext.as_static().unwrap().spans[0].tail,
            Some(PartInterval {
                low: BoundVal::Included(Datum::Int(5)),
                high: BoundVal::Included(Datum::Int(8)),
            })
        );
        assert_eq!(
            ext.residual.len(),
            1,
            "c = 'z' after range on b must remain residual"
        );

        // Verify storage range includes (1, 8, 'zzz') and excludes (1, 9, 'aaa')
        let prefix = vec![b't', 0, 0, 0, 0, 0, 0, 0, 1];
        let table_end = vec![b't', 0, 0, 0, 0, 0, 0, 0, 2];
        let ranges = ext
            .as_static()
            .unwrap()
            .to_storage_ranges(&prefix, &table_end, &schema);
        assert_eq!(ranges.len(), 1);
        let key_in = KeySpan::point(vec![
            Datum::Int(1),
            Datum::Int(8),
            Datum::String("zzz".into()),
        ])
        .encode_point_key(&prefix, &schema)
        .unwrap();
        let key_out = KeySpan::point(vec![
            Datum::Int(1),
            Datum::Int(9),
            Datum::String("aaa".into()),
        ])
        .encode_point_key(&prefix, &schema)
        .unwrap();
        let start = ranges[0].start.as_deref().unwrap();
        let end = ranges[0].end.as_deref().unwrap();
        assert!(key_in.as_slice() >= start && key_in.as_slice() < end);
        assert!(key_out.as_slice() >= end);
    }

    #[test]
    fn descending_and_prefix_truncated_key_parts() {
        // Composite key (a INT DESC, name VARCHAR(64) PREFIX 4)
        let schema = KeySchema::new(
            vec![
                KeyColumnSpec::plain(0, DataType::Int).with_descending(true),
                KeyColumnSpec::plain(1, DataType::Varchar(64)).with_prefix(Some(4)),
            ],
            false,
        );
        let a = col(0, "a", DataType::Int);
        let name = col(1, "name", DataType::Varchar(64));

        // a BETWEEN 10 AND 20 on DESC part: storage start must encode 20, end > 10!
        let pred_desc = ResolvedExpr::Between {
            expr: Box::new(a.clone()),
            low: Box::new(int_lit(10)),
            high: Box::new(int_lit(20)),
            negated: false,
        };
        let ext = extract_access_path(&pred_desc, &schema);
        assert!(ext.narrowed);
        assert!(ext.residual.is_empty());
        let prefix = vec![b't', 1];
        let table_end = vec![b't', 2];
        let ranges = ext
            .as_static()
            .unwrap()
            .to_storage_ranges(&prefix, &table_end, &schema);
        assert_eq!(ranges.len(), 1);
        let k20 = KeySpan::point(vec![Datum::Int(20), Datum::String("a".into())])
            .encode_point_key(&prefix, &schema)
            .unwrap();
        let k10 = KeySpan::point(vec![Datum::Int(10), Datum::String("z".into())])
            .encode_point_key(&prefix, &schema)
            .unwrap();
        let k21 = KeySpan::point(vec![Datum::Int(21), Datum::String("a".into())])
            .encode_point_key(&prefix, &schema)
            .unwrap();
        let k9 = KeySpan::point(vec![Datum::Int(9), Datum::String("a".into())])
            .encode_point_key(&prefix, &schema)
            .unwrap();
        let start = ranges[0].start.as_deref().unwrap();
        let end = ranges[0].end.as_deref().unwrap();
        assert!(k20.as_slice() >= start && k20.as_slice() < end);
        assert!(k10.as_slice() >= start && k10.as_slice() < end);
        assert!(k21.as_slice() < start);
        assert!(k9.as_slice() >= end);

        // Prefix-truncated part MUST retain residual filter!
        let pred_prefix = bin(
            bin(a, BinaryOp::Eq, int_lit(5)),
            BinaryOp::And,
            bin(
                name,
                BinaryOp::Eq,
                ResolvedExpr::Literal(Literal::String("abcdefgh".into())),
            ),
        );
        let ext = extract_access_path(&pred_prefix, &schema);
        assert!(ext.narrowed);
        assert_eq!(
            ext.residual.len(),
            1,
            "prefix-truncated column equality must remain in residual filter"
        );
    }

    #[test]
    fn overlapping_and_disjoint_or_ranges_coalesce() {
        let schema = KeySchema::single(0, DataType::Int, true);
        let id = col(0, "id", DataType::Int);

        // (id BETWEEN 10 AND 20) OR (id BETWEEN 15 AND 30) OR (id BETWEEN 100 AND 110)
        // -> merges into 2 disjoint ranges: [10, 30] and [100, 110], zero residual
        let r1 = ResolvedExpr::Between {
            expr: Box::new(id.clone()),
            low: Box::new(int_lit(10)),
            high: Box::new(int_lit(20)),
            negated: false,
        };
        let r2 = ResolvedExpr::Between {
            expr: Box::new(id.clone()),
            low: Box::new(int_lit(15)),
            high: Box::new(int_lit(30)),
            negated: false,
        };
        let r3 = ResolvedExpr::Between {
            expr: Box::new(id),
            low: Box::new(int_lit(100)),
            high: Box::new(int_lit(110)),
            negated: false,
        };
        let pred = bin(bin(r1, BinaryOp::Or, r2), BinaryOp::Or, r3);
        let ext = extract_access_path(&pred, &schema);
        assert!(ext.narrowed);
        assert!(ext.residual.is_empty());
        assert_eq!(ext.as_static().unwrap().spans.len(), 2);
        assert_eq!(
            ext.as_static().unwrap().spans[0].tail,
            Some(PartInterval {
                low: BoundVal::Included(Datum::Int(10)),
                high: BoundVal::Included(Datum::Int(30)),
            })
        );
        assert_eq!(
            ext.as_static().unwrap().spans[1].tail,
            Some(PartInterval {
                low: BoundVal::Included(Datum::Int(100)),
                high: BoundVal::Included(Datum::Int(110)),
            })
        );
    }

    #[test]
    fn unsigned_small_int_pk_ranges_do_not_clamp_to_signed_max() {
        // TINYINT UNSIGNED / INT UNSIGNED map onto DataType::TinyInt / DataType::Int
        // with values stored in Datum::Int(i64) beyond signed i8::MAX / i32::MAX.
        let tiny_schema = KeySchema::single(0, DataType::TinyInt, true);
        let tiny_id = col(0, "id", DataType::TinyInt);
        let pred = bin(tiny_id, BinaryOp::Gt, int_lit(150));
        let ext = extract_access_path(&pred, &tiny_schema);
        assert!(ext.narrowed);
        assert!(
            !ext.as_static().unwrap().is_empty(),
            "TINYINT UNSIGNED id > 150 must not collapse to Empty"
        );
        assert_eq!(
            ext.as_static().unwrap().spans[0].tail,
            Some(PartInterval {
                low: BoundVal::Included(Datum::Int(151)),
                high: BoundVal::Unbounded,
            })
        );

        let int_schema = KeySchema::single(0, DataType::Int, true);
        let int_id = col(0, "id", DataType::Int);
        let pred_u32 = bin(int_id, BinaryOp::Gt, int_lit(2_147_483_647));
        let ext_u32 = extract_access_path(&pred_u32, &int_schema);
        assert!(ext_u32.narrowed);
        assert!(
            !ext_u32.as_static().unwrap().is_empty(),
            "INT UNSIGNED id > 2147483647 must not collapse to Empty"
        );
        assert_eq!(
            ext_u32.as_static().unwrap().spans[0].tail,
            Some(PartInterval {
                low: BoundVal::Included(Datum::Int(2_147_483_648)),
                high: BoundVal::Unbounded,
            })
        );
    }

    #[test]
    fn like_prefix_and_is_null_bounds_asc_and_desc() {
        let str_schema = KeySchema::for_index(
            1,
            "idx_name".to_string(),
            vec![KeyColumnSpec::plain(0, DataType::Varchar(32)).with_nullable(true)],
            false,
        );
        let name = col(0, "name", DataType::Varchar(32));

        // LIKE 'abc%' -> exact [abc, abd)
        let like_pct = bin(
            name.clone(),
            BinaryOp::Like,
            ResolvedExpr::Literal(Literal::String("abc%".to_string())),
        );
        let ext = extract_access_path(&like_pct, &str_schema);
        assert!(ext.narrowed);
        assert!(ext.residual.is_empty());
        assert_eq!(
            ext.as_static().unwrap().spans[0].tail,
            Some(PartInterval {
                low: BoundVal::SortKeyIncluded(b"abc".to_vec()),
                high: BoundVal::SortKeyExcluded(b"abd".to_vec()),
            })
        );

        // LIKE 'abc_z%' -> narrowed [abc, abd) with residual kept
        let like_wild = bin(
            name.clone(),
            BinaryOp::Like,
            ResolvedExpr::Literal(Literal::String("abc_z%".to_string())),
        );
        let ext = extract_access_path(&like_wild, &str_schema);
        assert!(ext.narrowed);
        assert_eq!(ext.residual.len(), 1);

        // Leading wildcard '%abc' -> not narrowed
        let leading = bin(
            name.clone(),
            BinaryOp::Like,
            ResolvedExpr::Literal(Literal::String("%abc".to_string())),
        );
        assert!(!extract_access_path(&leading, &str_schema).narrowed);

        // Nullable INT index: ASC and DESC for IS NULL, IS NOT NULL, and `< 5`
        for descending in [false, true] {
            let schema = KeySchema::for_index(
                1,
                "idx_a".to_string(),
                vec![KeyColumnSpec::plain(0, DataType::Int)
                    .with_nullable(true)
                    .with_descending(descending)],
                false,
            );
            let a = col(0, "a", DataType::Int);
            let prefix = b"t\0\0\0\0\0\0\0\x01\0\0\0\x01";
            let end = b"t\0\0\0\0\0\0\0\x01\0\0\0\x02";

            let mut k_null = prefix.to_vec();
            encode_part(&mut k_null, &Datum::Null, &schema.parts[0].to_key_part());
            let mut k_3 = prefix.to_vec();
            encode_part(&mut k_3, &Datum::Int(3), &schema.parts[0].to_key_part());
            let mut k_10 = prefix.to_vec();
            encode_part(&mut k_10, &Datum::Int(10), &schema.parts[0].to_key_part());

            // a IS NULL matches ONLY k_null
            let is_null = ResolvedExpr::IsNull {
                expr: Box::new(a.clone()),
                negated: false,
            };
            let ext = extract_access_path(&is_null, &schema);
            assert!(ext.narrowed && ext.residual.is_empty());
            let ranges = ext
                .as_static()
                .unwrap()
                .to_storage_ranges(prefix, end, &schema);
            assert_eq!(ranges.len(), 1);
            let r_start = ranges[0].start.as_deref().unwrap();
            let r_end = ranges[0].end.as_deref().unwrap();
            assert!(k_null.as_slice() >= r_start && k_null.as_slice() < r_end);
            assert!(!(k_3.as_slice() >= r_start && k_3.as_slice() < r_end));

            // a IS NOT NULL excludes k_null and includes k_3, k_10
            let is_not_null = ResolvedExpr::IsNull {
                expr: Box::new(a.clone()),
                negated: true,
            };
            let ext = extract_access_path(&is_not_null, &schema);
            assert!(ext.narrowed && ext.residual.is_empty());
            let ranges = ext
                .as_static()
                .unwrap()
                .to_storage_ranges(prefix, end, &schema);
            assert_eq!(ranges.len(), 1);
            let r_start = ranges[0].start.as_deref().unwrap();
            let r_end = ranges[0].end.as_deref().unwrap();
            assert!(!(k_null.as_slice() >= r_start && k_null.as_slice() < r_end));
            assert!(k_3.as_slice() >= r_start && k_3.as_slice() < r_end);
            assert!(k_10.as_slice() >= r_start && k_10.as_slice() < r_end);

            // a < 5 on nullable column MUST exclude k_null, include k_3, exclude k_10
            let lt5 = bin(a.clone(), BinaryOp::Lt, int_lit(5));
            let ext = extract_access_path(&lt5, &schema);
            assert!(ext.narrowed && ext.residual.is_empty());
            let ranges = ext
                .as_static()
                .unwrap()
                .to_storage_ranges(prefix, end, &schema);
            assert_eq!(ranges.len(), 1);
            let r_start = ranges[0].start.as_deref().unwrap();
            let r_end = ranges[0].end.as_deref().unwrap();
            assert!(
                !(k_null.as_slice() >= r_start && k_null.as_slice() < r_end),
                "a < 5 must not match NULL (desc={descending})"
            );
            assert!(k_3.as_slice() >= r_start && k_3.as_slice() < r_end);
            assert!(!(k_10.as_slice() >= r_start && k_10.as_slice() < r_end));

            // a IS NULL AND a = 5 -> empty contradiction
            let contra = bin(is_null, BinaryOp::And, bin(a, BinaryOp::Eq, int_lit(5)));
            let ext = extract_access_path(&contra, &schema);
            assert!(ext.narrowed && ext.as_static().unwrap().is_empty());
        }
    }

    #[test]
    fn dynamic_placeholder_extraction_and_evaluation() {
        use crate::executor::row::Row;
        use parking_lot::RwLock;
        use std::collections::HashMap;

        let schema = KeySchema::new(
            vec![
                KeyColumnSpec::plain(0, DataType::Int),
                KeyColumnSpec::plain(1, DataType::Int),
            ],
            true,
        );
        let a = col(0, "a", DataType::Int);
        let b = col(1, "b", DataType::Int);
        let p0 = ResolvedExpr::Literal(Literal::Placeholder(0));
        let p1 = ResolvedExpr::Literal(Literal::Placeholder(1));
        let p2 = ResolvedExpr::Literal(Literal::Placeholder(2));

        // Composite prepared: a = ? AND b >= ? AND b < ?
        let pred = bin(
            bin(a.clone(), BinaryOp::Eq, p0.clone()),
            BinaryOp::And,
            bin(
                bin(b.clone(), BinaryOp::GtEq, p1.clone()),
                BinaryOp::And,
                bin(b.clone(), BinaryOp::Lt, p2.clone()),
            ),
        );
        let ext = extract_access_path(&pred, &schema);
        assert!(ext.narrowed);
        assert!(ext.residual.is_empty());
        let mut exprs = Vec::new();
        ext.source
            .push_exprs(&mut |e| exprs.push(ExecExpr::compile_arc(e)));
        let mut idx = 0;
        let compiled = ext.source.take_compiled(&mut || {
            let e = Arc::clone(&exprs[idx]);
            idx += 1;
            e
        });

        let empty = Row::empty();
        let vars = Arc::new(RwLock::new(HashMap::new()));
        let params = [Datum::Int(7), Datum::Int(10), Datum::Int(20)];
        let ctx = EvalCtx::new(&empty, &params, &vars);
        let rs = compiled.resolve(&schema, &ctx).unwrap();
        assert_eq!(rs.spans.len(), 1);
        assert_eq!(rs.spans[0].prefix_eq, vec![Datum::Int(7)]);
        assert_eq!(
            rs.spans[0].tail,
            Some(PartInterval {
                low: BoundVal::Included(Datum::Int(10)),
                high: BoundVal::Included(Datum::Int(19)),
            })
        );

        // Inverted bounds at runtime: b >= 20 AND b < 10 -> empty RangeSet!
        let params_empty = [Datum::Int(7), Datum::Int(20), Datum::Int(10)];
        let ctx_empty = EvalCtx::new(&empty, &params_empty, &vars);
        assert!(compiled.resolve(&schema, &ctx_empty).unwrap().is_empty());

        // Composite point prepared: a = ? AND b = ? lowers to MultiGet points
        let pt_pred = bin(
            bin(a, BinaryOp::Eq, p0),
            BinaryOp::And,
            bin(b, BinaryOp::Eq, p1),
        );
        let ext_pt = extract_access_path(&pt_pred, &schema);
        let RangeSource::Dynamic(dyn_pt) = &ext_pt.source else {
            panic!("expected dynamic source");
        };
        let pts = dyn_pt.as_multi_points(&schema).unwrap();
        assert_eq!(pts.len(), 1);
        assert_eq!(pts[0].len(), 2);
    }
}
