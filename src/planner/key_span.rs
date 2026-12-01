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

use crate::catalog::DataType;
use crate::executor::datum::Datum;
use crate::executor::eval::eval_unary_op;
use crate::executor::key::{
    encode_part, for_bound, for_lookup, Binary, Bound, Collation, KeyPart, Lookup, Toward,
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
    /// True for `DESC` key parts (bytes inverted in storage).
    pub descending: bool,
    /// Optional prefix length in chars (strings) or bytes (`KEY (name(10))`).
    pub prefix: Option<usize>,
    /// Collation used to encode string sort keys.
    pub collation: &'static dyn Collation,
}

impl std::fmt::Debug for KeyColumnSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyColumnSpec")
            .field("col_index", &self.col_index)
            .field("data_type", &self.data_type)
            .field("descending", &self.descending)
            .field("prefix", &self.prefix)
            .field("collation", &self.collation.name())
            .finish()
    }
}

impl KeyColumnSpec {
    /// Ascending, whole-value, binary-collation key column.
    pub fn plain(col_index: usize, data_type: DataType) -> Self {
        Self {
            col_index,
            data_type,
            descending: false,
            prefix: None,
            collation: &Binary,
        }
    }

    pub fn to_key_part(&self) -> KeyPart<'static> {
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

    fn is_prefix_truncated(&self) -> bool {
        self.prefix.is_some()
    }
}

/// Ordered schema of a single-column or composite key.
#[derive(Debug, Clone)]
pub struct KeySchema {
    pub parts: Vec<KeyColumnSpec>,
    /// Whether a full key (all parts fixed) uniquely identifies at most one row.
    pub unique: bool,
}

impl KeySchema {
    pub fn new(parts: Vec<KeyColumnSpec>, unique: bool) -> Self {
        Self { parts, unique }
    }

    pub fn single(col_index: usize, data_type: DataType, unique: bool) -> Self {
        Self {
            parts: vec![KeyColumnSpec::plain(col_index, data_type)],
            unique,
        }
    }

    pub fn len(&self) -> usize {
        self.parts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    pub fn part_position(&self, col_index: usize) -> Option<usize> {
        self.parts.iter().position(|p| p.col_index == col_index)
    }
}

/// One side of an interval in logical column order (before any `DESC` inversion).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundVal {
    Unbounded,
    Included(Datum),
    Excluded(Datum),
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
    /// Returns `None` if the resulting bound is impossible (empty set).
    fn canonicalize(self, spec: &KeyColumnSpec, lower: bool) -> Option<Self> {
        if !spec.is_integer_type() {
            return Some(self);
        }
        match self {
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
        if iv.is_empty() {
            None
        } else {
            Some(iv)
        }
    }

    /// Build a single-sided interval from a comparison bound using `key::for_bound`.
    /// Returns `(Option<PartInterval>, exact)`:
    /// - `None` means the bound is impossible (empty set).
    /// - `exact` is `false` when prefix truncation requires a residual check.
    pub fn from_comparison(
        datum: Datum,
        lower: bool,
        inclusive: bool,
        spec: &KeyColumnSpec,
    ) -> (Option<Self>, bool) {
        if datum.is_null() {
            return (None, true);
        }
        // Prefix-truncated string/bytes columns cannot prove exactness from
        // the truncated index key alone.
        let exact = !spec.is_prefix_truncated();
        let bound = for_bound(datum, inclusive, Some(&spec.data_type), lower);
        match bound {
            Bound::Nothing => (None, true),
            Bound::Open => (Some(Self::full()), exact),
            Bound::At { value, inclusive } => {
                let bv = if inclusive {
                    BoundVal::Included(value)
                } else {
                    BoundVal::Excluded(value)
                };
                let iv = if lower {
                    Self::new(bv, BoundVal::Unbounded, spec)
                } else {
                    Self::new(BoundVal::Unbounded, bv, spec)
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
        match for_lookup(datum, &spec.data_type, Toward::Above) {
            Lookup::Exact(v) => (Some(Self::point(v)), !spec.is_prefix_truncated()),
            Lookup::Nearest(_) | Lookup::Beyond(_) => (None, true),
        }
    }

    pub fn is_full(&self) -> bool {
        matches!(self.low, BoundVal::Unbounded) && matches!(self.high, BoundVal::Unbounded)
    }

    pub fn as_point(&self) -> Option<&Datum> {
        match (&self.low, &self.high) {
            (BoundVal::Included(l), BoundVal::Included(h)) if l == h => Some(l),
            _ => None,
        }
    }

    fn is_empty(&self) -> bool {
        match (&self.low, &self.high) {
            (BoundVal::Unbounded, _) | (_, BoundVal::Unbounded) => false,
            (BoundVal::Included(l), BoundVal::Included(h)) => l.cmp(h).is_gt(),
            (BoundVal::Included(l), BoundVal::Excluded(h))
            | (BoundVal::Excluded(l), BoundVal::Included(h))
            | (BoundVal::Excluded(l), BoundVal::Excluded(h)) => l.cmp(h).is_ge(),
        }
    }

    /// Compare two lower bounds (`-inf` is smallest; for equal datum, `Included < Excluded`).
    fn cmp_low(a: &BoundVal, b: &BoundVal) -> Ordering {
        match (a, b) {
            (BoundVal::Unbounded, BoundVal::Unbounded) => Ordering::Equal,
            (BoundVal::Unbounded, _) => Ordering::Less,
            (_, BoundVal::Unbounded) => Ordering::Greater,
            (BoundVal::Included(x), BoundVal::Included(y))
            | (BoundVal::Excluded(x), BoundVal::Excluded(y)) => x.cmp(y),
            (BoundVal::Included(x), BoundVal::Excluded(y)) => x.cmp(y).then(Ordering::Less),
            (BoundVal::Excluded(x), BoundVal::Included(y)) => x.cmp(y).then(Ordering::Greater),
        }
    }

    /// Compare two upper bounds (`+inf` is largest; for equal datum, `Excluded < Included`).
    fn cmp_high(a: &BoundVal, b: &BoundVal) -> Ordering {
        match (a, b) {
            (BoundVal::Unbounded, BoundVal::Unbounded) => Ordering::Equal,
            (BoundVal::Unbounded, _) => Ordering::Greater,
            (_, BoundVal::Unbounded) => Ordering::Less,
            (BoundVal::Included(x), BoundVal::Included(y))
            | (BoundVal::Excluded(x), BoundVal::Excluded(y)) => x.cmp(y),
            (BoundVal::Excluded(x), BoundVal::Included(y)) => x.cmp(y).then(Ordering::Less),
            (BoundVal::Included(x), BoundVal::Excluded(y)) => x.cmp(y).then(Ordering::Greater),
        }
    }

    pub fn intersect(&self, other: &Self, spec: &KeyColumnSpec) -> Option<Self> {
        let low = if Self::cmp_low(&self.low, &other.low).is_ge() {
            self.low.clone()
        } else {
            other.low.clone()
        };
        let high = if Self::cmp_high(&self.high, &other.high).is_le() {
            self.high.clone()
        } else {
            other.high.clone()
        };
        Self::new(low, high, spec)
    }

    /// True if `self` (assumed `cmp_low(self, other) <= Equal`) overlaps or is
    /// immediately adjacent to `other` (including integer adjacency `5` and `6`).
    pub fn can_merge_ordered(&self, other: &Self, spec: &KeyColumnSpec) -> bool {
        match (&self.high, &other.low) {
            (BoundVal::Unbounded, _) | (_, BoundVal::Unbounded) => true,
            (BoundVal::Included(h), BoundVal::Included(l)) => {
                if h.cmp(l).is_ge() {
                    return true;
                }
                if spec.is_integer_type() {
                    if let Some(next_h) = BoundVal::step_integer(h, &spec.data_type, true) {
                        return next_h == *l;
                    }
                }
                false
            }
            (BoundVal::Included(h), BoundVal::Excluded(l))
            | (BoundVal::Excluded(h), BoundVal::Included(l)) => h.cmp(l).is_ge(),
            (BoundVal::Excluded(h), BoundVal::Excluded(l)) => h.cmp(l).is_gt(),
        }
    }

    pub fn merge_ordered(&self, other: &Self) -> Self {
        let low = if Self::cmp_low(&self.low, &other.low).is_le() {
            self.low.clone()
        } else {
            other.low.clone()
        };
        let high = if Self::cmp_high(&self.high, &other.high).is_ge() {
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
                if is_prefix_trunc {
                    // Truncated prefix cannot safely exclude matching prefixes.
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

        // Group spans that share the same leading prefix so adjacent/overlapping
        // intervals on the next column can merge (e.g., `[1, 1] U [2, 2] -> [1, 2]`,
        // or `(a=1, b=1) U (a=1, b=2) -> (a=1, b IN [1, 2])`).
        let mut by_parent: BTreeMap<Vec<Datum>, Vec<PartInterval>> = BTreeMap::new();
        let mut exact_prefixes: Vec<Vec<Datum>> = Vec::new();

        for span in spans {
            match span.tail {
                Some(iv) => {
                    by_parent.entry(span.prefix_eq).or_default().push(iv);
                }
                None => {
                    if span.prefix_eq.is_empty() {
                        return Self::full();
                    }
                    // A span with `prefix_eq = [v0, ..., vk]` and `tail = None`:
                    // treat as a point interval on part `k` under parent `[v0..vk-1]`
                    // ONLY when it is a full point (all schema columns bound), so
                    // adjacent full points like `id = 1 OR id = 2` merge into `[1, 2]`!
                    // Non-full exact prefixes like `(a = 1)` stay in `exact_prefixes`
                    // (and can also coalesce with siblings sharing `a = 2` if both
                    // are exact prefixes on part `k`).
                    let mut parent = span.prefix_eq;
                    let last = parent.pop().unwrap();
                    let col_idx = parent.len();
                    if col_idx < schema.len() {
                        by_parent
                            .entry(parent)
                            .or_default()
                            .push(PartInterval::point(last));
                    } else {
                        exact_prefixes.push(parent);
                    }
                }
            }
        }

        let mut merged_spans = Vec::new();
        for (parent, mut intervals) in by_parent {
            let spec = &schema.parts[parent.len()];
            intervals.sort_by(|a, b| {
                PartInterval::cmp_low(&a.low, &b.low)
                    .then_with(|| PartInterval::cmp_high(&a.high, &b.high))
            });
            let mut coalesced: Vec<PartInterval> = Vec::with_capacity(intervals.len());
            for iv in intervals {
                if let Some(last) = coalesced.last_mut() {
                    if last.can_merge_ordered(&iv, spec) {
                        *last = last.merge_ordered(&iv);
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
        let exact_short: Vec<Vec<Datum>> = merged_spans
            .iter()
            .filter(|s| s.tail.is_none() && s.prefix_eq.len() < schema.len())
            .map(|s| s.prefix_eq.clone())
            .collect();
        if !exact_short.is_empty() {
            merged_spans.retain(|s| {
                !exact_short
                    .iter()
                    .any(|short| short.len() < s.prefix_eq.len() && s.prefix_eq.starts_with(short))
            });
        }

        // Canonical deterministic order by `(prefix_eq, low, high)`.
        merged_spans.sort_by(|a, b| {
            a.prefix_eq
                .cmp(&b.prefix_eq)
                .then_with(|| match (&a.tail, &b.tail) {
                    (None, None) => Ordering::Equal,
                    (None, Some(_)) => Ordering::Less,
                    (Some(_), None) => Ordering::Greater,
                    (Some(ta), Some(tb)) => PartInterval::cmp_low(&ta.low, &tb.low)
                        .then_with(|| PartInterval::cmp_high(&ta.high, &tb.high)),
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
        if self.is_empty() || other.is_empty() {
            return Self::empty();
        }
        if self.is_full() {
            return other.clone();
        }
        if other.is_full() {
            return self.clone();
        }
        let mut out = Vec::new();
        for a in &self.spans {
            for b in &other.spans {
                if let Some(inter) = a.intersect(b, schema) {
                    out.push(inter);
                    if out.len() > MAX_COMPOSITE_SPANS {
                        return self.clone();
                    }
                }
            }
        }
        Self::from_spans(out, schema)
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

/// Result of extracting an access path from a filter predicate against a [`KeySchema`].
#[derive(Debug, Clone)]
pub struct AccessExtraction {
    pub range_set: RangeSet,
    /// Conjuncts NOT completely proven by `range_set` (must remain as residual filter).
    pub residual: Vec<ResolvedExpr>,
    /// True iff `range_set` is non-full (either empty or narrower than a full scan).
    pub narrowed: bool,
}

fn try_const_datum(expr: &ResolvedExpr) -> Option<Datum> {
    match expr {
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

/// Extract a single-part constraint from an atomic predicate on key part `p`.
/// Returns `Some((part_idx, intervals, exact))` if the predicate constrains a
/// key column with constant values.
fn extract_atomic_part_constraint(
    expr: &ResolvedExpr,
    schema: &KeySchema,
) -> Option<(usize, Vec<PartInterval>, bool)> {
    match expr {
        ResolvedExpr::BinaryOp {
            left, op, right, ..
        } => {
            let (col_idx, effective_op, const_val) = if let (ResolvedExpr::Column(c), Some(d)) =
                (left.as_ref(), try_const_datum(right))
            {
                if c.is_outer_ref {
                    return None;
                }
                (c.index, *op, d)
            } else if let (Some(d), ResolvedExpr::Column(c)) =
                (try_const_datum(left), right.as_ref())
            {
                if c.is_outer_ref {
                    return None;
                }
                let flipped = match op {
                    BinaryOp::Eq => BinaryOp::Eq,
                    BinaryOp::Lt => BinaryOp::Gt,
                    BinaryOp::LtEq => BinaryOp::GtEq,
                    BinaryOp::Gt => BinaryOp::Lt,
                    BinaryOp::GtEq => BinaryOp::LtEq,
                    _ => return None,
                };
                (c.index, flipped, d)
            } else {
                return None;
            };
            let part_idx = schema.part_position(col_idx)?;
            let spec = &schema.parts[part_idx];
            match effective_op {
                BinaryOp::Eq => {
                    let (iv, exact) = PartInterval::from_point(const_val, spec);
                    Some((part_idx, iv.into_iter().collect(), exact))
                }
                BinaryOp::Gt => {
                    let (iv, exact) = PartInterval::from_comparison(const_val, true, false, spec);
                    Some((part_idx, iv.into_iter().collect(), exact))
                }
                BinaryOp::GtEq => {
                    let (iv, exact) = PartInterval::from_comparison(const_val, true, true, spec);
                    Some((part_idx, iv.into_iter().collect(), exact))
                }
                BinaryOp::Lt => {
                    let (iv, exact) = PartInterval::from_comparison(const_val, false, false, spec);
                    Some((part_idx, iv.into_iter().collect(), exact))
                }
                BinaryOp::LtEq => {
                    let (iv, exact) = PartInterval::from_comparison(const_val, false, true, spec);
                    Some((part_idx, iv.into_iter().collect(), exact))
                }
                _ => None,
            }
        }
        ResolvedExpr::Between {
            expr: lhs,
            low,
            high,
            negated: false,
        } => {
            let ResolvedExpr::Column(c) = lhs.as_ref() else {
                return None;
            };
            if c.is_outer_ref {
                return None;
            }
            let part_idx = schema.part_position(c.index)?;
            let spec = &schema.parts[part_idx];
            let ld = try_const_datum(low)?;
            let hd = try_const_datum(high)?;
            let (low_iv, ex1) = PartInterval::from_comparison(ld, true, true, spec);
            let (high_iv, ex2) = PartInterval::from_comparison(hd, false, true, spec);
            let combined = match (low_iv, high_iv) {
                (Some(a), Some(b)) => a.intersect(&b, spec),
                _ => None,
            };
            Some((part_idx, combined.into_iter().collect(), ex1 && ex2))
        }
        ResolvedExpr::InList {
            expr: lhs,
            list,
            negated: false,
        } => {
            let ResolvedExpr::Column(c) = lhs.as_ref() else {
                return None;
            };
            if c.is_outer_ref || list.len() > MAX_COMPOSITE_SPANS {
                return None;
            }
            let part_idx = schema.part_position(c.index)?;
            let spec = &schema.parts[part_idx];
            let mut intervals = Vec::with_capacity(list.len());
            let mut all_exact = true;
            for item in list {
                let d = try_const_datum(item)?;
                let (iv, ex) = PartInterval::from_point(d, spec);
                all_exact &= ex;
                if let Some(iv) = iv {
                    intervals.push(iv);
                }
            }
            Some((part_idx, intervals, all_exact))
        }
        _ => None,
    }
}

/// Extract a [`RangeSet`] and proof-based residual filter from `filter` against `schema`.
///
/// Handles:
/// - `Literal(Boolean(false))` -> empty `RangeSet` (proven contradiction)
/// - Conjunctions (`AND`) across leading and composite key parts
/// - Disjunctions (`OR`) whose every branch narrows the key (producing a union
///   of `RangeSet`s, e.g. `(id >= 1 AND id <= 5) OR (id >= 10 AND id <= 20)`
///   or `(a = 1 AND b = 2) OR (a = 3 AND b = 4)`).
pub fn extract_access_path(filter: &ResolvedExpr, schema: &KeySchema) -> AccessExtraction {
    if schema.is_empty() {
        return AccessExtraction {
            range_set: RangeSet::full(),
            residual: vec![filter.clone()],
            narrowed: false,
        };
    }

    if matches!(filter, ResolvedExpr::Literal(Literal::Boolean(false))) {
        return AccessExtraction {
            range_set: RangeSet::empty(),
            residual: Vec::new(),
            narrowed: true,
        };
    }

    // Handle top-level OR: if EVERY branch narrows the key, union their RangeSets.
    if matches!(
        filter,
        ResolvedExpr::BinaryOp {
            op: BinaryOp::Or,
            ..
        }
    ) {
        let mut branches = Vec::new();
        flatten_or_refs(filter, &mut branches);
        let mut combined = RangeSet::empty();
        let mut all_narrowed = true;
        let mut all_exact_no_residual = true;
        for br in &branches {
            let sub = extract_conjunction(br, schema);
            if !sub.narrowed {
                all_narrowed = false;
                break;
            }
            if !sub.residual.is_empty() {
                all_exact_no_residual = false;
            }
            combined = combined.union(&sub.range_set, schema);
            if combined.spans.len() > MAX_COMPOSITE_SPANS {
                all_narrowed = false;
                break;
            }
        }
        if all_narrowed && !combined.is_full() {
            let residual = if all_exact_no_residual {
                Vec::new()
            } else {
                vec![filter.clone()]
            };
            return AccessExtraction {
                range_set: combined,
                residual,
                narrowed: true,
            };
        }
        return AccessExtraction {
            range_set: RangeSet::full(),
            residual: vec![filter.clone()],
            narrowed: false,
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
            range_set: RangeSet::empty(),
            residual: Vec::new(),
            narrowed: true,
        };
    }

    // Collect constraints per key part index, remembering which conjunct index
    // produced each constraint so we know exactly which conjuncts are proven!
    struct PartConstraint {
        conjunct_idx: usize,
        intervals: Vec<PartInterval>,
        exact: bool,
    }

    let mut per_part: Vec<Vec<PartConstraint>> = (0..schema.len()).map(|_| Vec::new()).collect();
    let mut or_sub_extractions: Vec<(usize, RangeSet, bool)> = Vec::new();

    for (ci, conj) in conjuncts.iter().enumerate() {
        if let Some((part_idx, intervals, exact)) = extract_atomic_part_constraint(conj, schema) {
            per_part[part_idx].push(PartConstraint {
                conjunct_idx: ci,
                intervals,
                exact,
            });
        } else if matches!(
            conj,
            ResolvedExpr::BinaryOp {
                op: BinaryOp::Or,
                ..
            }
        ) {
            // A nested OR inside an AND (e.g. `((id >= 1 AND id <= 5) OR (id >= 10 AND id <= 20)) AND status = 1`)
            let sub = extract_access_path(conj, schema);
            if sub.narrowed {
                or_sub_extractions.push((ci, sub.range_set, sub.residual.is_empty()));
            }
        }
    }

    let mut proven = vec![false; conjuncts.len()];

    // Walk key parts 0, 1, ..., k in order.
    // A part `p` can constrain `current_spans` as long as every existing span has
    // exact point values on parts `0..p`.
    let mut current = RangeSet::full();
    let mut narrowed = false;

    for (p, constraints) in per_part.iter().enumerate() {
        if constraints.is_empty() {
            break;
        }
        let spec = &schema.parts[p];

        // Intersect all constraints on part `p` into a normalized list of disjoint intervals.
        let mut part_intervals: Option<Vec<PartInterval>> = None;
        for c in constraints {
            if c.intervals.is_empty() {
                // Proven contradiction on this key column!
                return AccessExtraction {
                    range_set: RangeSet::empty(),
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
                            range_set: RangeSet::empty(),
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

        // Can we attach `ivs` at part `p` onto `current`?
        // Every span in `current` must have `prefix_eq.len() == p` and `tail == None`.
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

        for c in constraints {
            if c.exact {
                proven[c.conjunct_idx] = true;
            }
        }

        // Only continue to part `p + 1` if EVERY span now has part `p` fixed to a point.
        if !current
            .spans
            .iter()
            .all(|s| s.prefix_eq.len() == p + 1 && s.tail.is_none())
        {
            break;
        }
    }

    // Intersect any nested OR range sets found inside the AND.
    for (ci, sub_rs, sub_exact) in or_sub_extractions {
        current = current.intersect(&sub_rs, schema);
        narrowed = !current.is_full();
        if sub_exact {
            proven[ci] = true;
        }
        if current.is_empty() {
            return AccessExtraction {
                range_set: RangeSet::empty(),
                residual: Vec::new(),
                narrowed: true,
            };
        }
    }

    if !narrowed {
        return AccessExtraction {
            range_set: RangeSet::full(),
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
        range_set: current,
        residual,
        narrowed: true,
    }
}

fn coalesce_intervals(mut ivs: Vec<PartInterval>, spec: &KeyColumnSpec) -> Vec<PartInterval> {
    if ivs.len() <= 1 {
        return ivs;
    }
    ivs.sort_by(|a, b| {
        PartInterval::cmp_low(&a.low, &b.low).then_with(|| PartInterval::cmp_high(&a.high, &b.high))
    });
    let mut out: Vec<PartInterval> = Vec::with_capacity(ivs.len());
    for iv in ivs {
        if let Some(last) = out.last_mut() {
            if last.can_merge_ordered(&iv, spec) {
                *last = last.merge_ordered(&iv);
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
        assert_eq!(ext.range_set.spans.len(), 1);
        assert_eq!(
            ext.range_set.spans[0].tail,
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
            ext.range_set.all_full_points(&schema),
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
        assert!(ext.range_set.is_empty());
        assert!(ext.residual.is_empty());

        // Fractional equality on INT PK: id = 2.5 -> empty!
        let frac = bin(id, BinaryOp::Eq, ResolvedExpr::Literal(Literal::Float(2.5)));
        let ext = extract_access_path(&frac, &schema);
        assert!(ext.narrowed);
        assert!(ext.range_set.is_empty());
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
            ext.range_set.all_full_points(&schema),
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
        assert_eq!(ext.range_set.spans.len(), 1);
        assert_eq!(ext.range_set.spans[0].prefix_eq, vec![Datum::Int(1)]);
        assert_eq!(
            ext.range_set.spans[0].tail,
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
            .range_set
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
                KeyColumnSpec {
                    col_index: 0,
                    data_type: DataType::Int,
                    descending: true,
                    prefix: None,
                    collation: &Binary,
                },
                KeyColumnSpec {
                    col_index: 1,
                    data_type: DataType::Varchar(64),
                    descending: false,
                    prefix: Some(4),
                    collation: &Binary,
                },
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
            .range_set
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
        assert_eq!(ext.range_set.spans.len(), 2);
        assert_eq!(
            ext.range_set.spans[0].tail,
            Some(PartInterval {
                low: BoundVal::Included(Datum::Int(10)),
                high: BoundVal::Included(Datum::Int(30)),
            })
        );
        assert_eq!(
            ext.range_set.spans[1].tail,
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
            !ext.range_set.is_empty(),
            "TINYINT UNSIGNED id > 150 must not collapse to Empty"
        );
        assert_eq!(
            ext.range_set.spans[0].tail,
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
            !ext_u32.range_set.is_empty(),
            "INT UNSIGNED id > 2147483647 must not collapse to Empty"
        );
        assert_eq!(
            ext_u32.range_set.spans[0].tail,
            Some(PartInterval {
                low: BoundVal::Included(Datum::Int(2_147_483_648)),
                high: BoundVal::Unbounded,
            })
        );
    }
}
