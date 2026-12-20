//! Aggregate executor
//!
//! Implements GROUP BY with aggregate functions (COUNT, SUM, AVG, MIN, MAX).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::logical::expr::AggregateFunc;
use crate::planner::logical::ResolvedExpr;

use crate::server::session::UserVariables;

use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::key::CanonicalKey;
use super::row::Row;
use super::Executor;
use crate::collation::CollationId;

/// Add two exact `i128` decimals, aligning to `max(s1, s2)` without precision loss.
fn add_decimals_exact(a: i128, sa: u8, b: i128, sb: u8) -> Option<(i128, u8)> {
    let target = sa.max(sb);
    let a_scaled = if sa < target {
        let factor = 10i128.checked_pow(u32::from(target - sa))?;
        a.checked_mul(factor)?
    } else {
        a
    };
    let b_scaled = if sb < target {
        let factor = 10i128.checked_pow(u32::from(target - sb))?;
        b.checked_mul(factor)?
    } else {
        b
    };
    Some((a_scaled.checked_add(b_scaled)?, target))
}

/// Divide an exact `i128` decimal `(sum, src_scale)` by `count`, rounding
/// half-away-from-zero to `target_scale` (MySQL `AVG(DECIMAL)` uses `scale + 4`).
fn div_decimal_by_i64_exact(
    sum: i128,
    src_scale: u8,
    count: i64,
    target_scale: u8,
) -> Option<i128> {
    if count <= 0 {
        return None;
    }
    let scale_diff = target_scale.checked_sub(src_scale)?;
    let factor = 10i128.checked_pow(u32::from(scale_diff))?;
    let numer = sum.checked_mul(factor)?;
    let denom = i128::from(count);
    let q = numer / denom;
    let r = (numer % denom).abs();
    // Half-away-from-zero: round when 2 * |r| >= denom.
    if r.checked_mul(2)? >= denom {
        if numer >= 0 {
            q.checked_add(1)
        } else {
            q.checked_sub(1)
        }
    } else {
        Some(q)
    }
}

/// Accumulator for a single aggregate function
#[derive(Debug, Clone)]
enum Accumulator {
    Count(i64),
    Sum {
        float_sum: Option<f64>,
        /// Exact `DECIMAL` accumulator: `Some((unscaled_sum, scale))` while all
        /// non-null inputs are `Datum::Decimal` and fit in `i128`.
        dec_sum: Option<(i128, u8)>,
        saw_non_decimal: bool,
    },
    Avg {
        float_sum: f64,
        count: i64,
        dec_sum: Option<(i128, u8)>,
        saw_non_decimal: bool,
    },
    Min(Option<Datum>),
    Max(Option<Datum>),
    BitAnd(u64),
    BitOr(u64),
    BitXor(u64),
    /// ANY_VALUE: keeps the first non-null value seen
    AnyValue(Option<Datum>),
    /// Internal `__FIRST_ROW`: captures the first row's datum in the group
    /// (preserving `Datum::Null` if the first row had NULL) for functionally
    /// dependent or non-`ONLY_FULL_GROUP_BY` columns.
    FirstRow(Option<Datum>),
    /// GROUP_CONCAT: collects string values (with optional distinct tuple keys,
    /// sort keys, DISTINCT flag, and separator).
    GroupConcat {
        entries: Vec<(String, Vec<CanonicalKey>, Vec<Datum>)>,
        order_spec: Vec<(bool, CollationId)>,
        separator: String,
        distinct: bool,
    },
    /// JSON_ARRAYAGG: collects values into JSON array
    JsonArrayAgg(Vec<serde_json::Value>),
    /// JSON_OBJECTAGG: collects key-value pairs into JSON object
    JsonObjectAgg(serde_json::Map<String, serde_json::Value>),
    /// Population variance/stddev: tracks sum, sum of squares, count
    /// is_stddev: if true, finalize returns sqrt(variance)
    VarPop {
        sum: f64,
        sum_sq: f64,
        count: i64,
        is_stddev: bool,
    },
    /// Sample variance/stddev
    VarSamp {
        sum: f64,
        sum_sq: f64,
        count: i64,
        is_stddev: bool,
    },
}

impl Accumulator {
    fn new_with_spec(
        func_name: &str,
        separator: Option<&str>,
        distinct: bool,
        order_spec: Vec<(bool, CollationId)>,
    ) -> Self {
        match func_name.to_uppercase().as_str() {
            "COUNT" => Accumulator::Count(0),
            "SUM" => Accumulator::Sum {
                float_sum: None,
                dec_sum: None,
                saw_non_decimal: false,
            },
            "AVG" => Accumulator::Avg {
                float_sum: 0.0,
                count: 0,
                dec_sum: None,
                saw_non_decimal: false,
            },
            "MIN" => Accumulator::Min(None),
            "MAX" => Accumulator::Max(None),
            "BIT_AND" => Accumulator::BitAnd(u64::MAX),
            "BIT_OR" => Accumulator::BitOr(0),
            "BIT_XOR" => Accumulator::BitXor(0),
            "VARIANCE" | "VAR_POP" => Accumulator::VarPop {
                sum: 0.0,
                sum_sq: 0.0,
                count: 0,
                is_stddev: false,
            },
            "VAR_SAMP" => Accumulator::VarSamp {
                sum: 0.0,
                sum_sq: 0.0,
                count: 0,
                is_stddev: false,
            },
            "STDDEV" | "STD" | "STDDEV_SAMP" => Accumulator::VarSamp {
                sum: 0.0,
                sum_sq: 0.0,
                count: 0,
                is_stddev: true,
            },
            "STDDEV_POP" => Accumulator::VarPop {
                sum: 0.0,
                sum_sq: 0.0,
                count: 0,
                is_stddev: true,
            },
            "ANY_VALUE" => Accumulator::AnyValue(None),
            crate::planner::logical::builder::FIRST_ROW_AGG => Accumulator::FirstRow(None),
            "JSON_ARRAYAGG" => Accumulator::JsonArrayAgg(Vec::new()),
            "JSON_OBJECTAGG" => Accumulator::JsonObjectAgg(serde_json::Map::new()),
            "GROUP_CONCAT" => Accumulator::GroupConcat {
                entries: Vec::new(),
                order_spec,
                separator: separator.unwrap_or(",").to_string(),
                distinct,
            },
            _ => Accumulator::Count(0), // fallback
        }
    }

    fn accumulate(&mut self, value: &Datum, collation: CollationId) {
        match self {
            Accumulator::Count(n) => {
                if !value.is_null() {
                    *n += 1;
                }
            }
            Accumulator::Sum {
                float_sum,
                dec_sum,
                saw_non_decimal,
            } => {
                let exact_part = match value {
                    Datum::Decimal { value: dv, scale } => Some((*dv, *scale)),
                    Datum::Int(i) => Some((i128::from(*i), 0)),
                    Datum::UnsignedInt(u) => Some((i128::from(*u), 0)),
                    Datum::Bool(b) => Some((i128::from(*b), 0)),
                    _ => None,
                };
                if let Some((dv, scale)) = exact_part {
                    if !*saw_non_decimal {
                        match dec_sum {
                            None => *dec_sum = Some((dv, scale)),
                            Some((acc, acc_scale)) => {
                                if let Some((sum, sc)) =
                                    add_decimals_exact(*acc, *acc_scale, dv, scale)
                                {
                                    *acc = sum;
                                    *acc_scale = sc;
                                } else {
                                    *saw_non_decimal = true;
                                    *dec_sum = None;
                                }
                            }
                        }
                    }
                    if let Some(v) = value.as_float() {
                        *float_sum = Some(float_sum.unwrap_or(0.0) + v);
                    } else if let Some(v) = value.as_int() {
                        *float_sum = Some(float_sum.unwrap_or(0.0) + v as f64);
                    }
                } else if let Some(v) = value.as_float() {
                    *saw_non_decimal = true;
                    *dec_sum = None;
                    *float_sum = Some(float_sum.unwrap_or(0.0) + v);
                } else if let Some(v) = value.as_int() {
                    *saw_non_decimal = true;
                    *dec_sum = None;
                    *float_sum = Some(float_sum.unwrap_or(0.0) + v as f64);
                }
            }
            Accumulator::Avg {
                float_sum,
                count,
                dec_sum,
                saw_non_decimal,
            } => {
                let exact_part = match value {
                    Datum::Decimal { value: dv, scale } => Some((*dv, *scale)),
                    Datum::Int(i) => Some((i128::from(*i), 0)),
                    Datum::UnsignedInt(u) => Some((i128::from(*u), 0)),
                    Datum::Bool(b) => Some((i128::from(*b), 0)),
                    _ => None,
                };
                if let Some((dv, scale)) = exact_part {
                    if !*saw_non_decimal {
                        match dec_sum {
                            None => *dec_sum = Some((dv, scale)),
                            Some((acc, acc_scale)) => {
                                if let Some((sum, sc)) =
                                    add_decimals_exact(*acc, *acc_scale, dv, scale)
                                {
                                    *acc = sum;
                                    *acc_scale = sc;
                                } else {
                                    *saw_non_decimal = true;
                                    *dec_sum = None;
                                }
                            }
                        }
                    }
                    if let Some(v) = value.as_float() {
                        *float_sum += v;
                        *count += 1;
                    } else if let Some(v) = value.as_int() {
                        *float_sum += v as f64;
                        *count += 1;
                    }
                } else if let Some(v) = value.as_float() {
                    *saw_non_decimal = true;
                    *dec_sum = None;
                    *float_sum += v;
                    *count += 1;
                } else if let Some(v) = value.as_int() {
                    *saw_non_decimal = true;
                    *dec_sum = None;
                    *float_sum += v as f64;
                    *count += 1;
                }
            }
            Accumulator::Min(min) => {
                if !value.is_null() {
                    match min {
                        None => *min = Some(value.clone()),
                        Some(m) if value.cmp_collated(m, collation).is_lt() => {
                            *min = Some(value.clone())
                        }
                        _ => {}
                    }
                }
            }
            Accumulator::Max(max) => {
                if !value.is_null() {
                    match max {
                        None => *max = Some(value.clone()),
                        Some(m) if value.cmp_collated(m, collation).is_gt() => {
                            *max = Some(value.clone())
                        }
                        _ => {}
                    }
                }
            }
            Accumulator::BitAnd(acc) => {
                if let Some(v) = Self::as_bitwise_u64(value) {
                    *acc &= v;
                }
            }
            Accumulator::BitOr(acc) => {
                if let Some(v) = Self::as_bitwise_u64(value) {
                    *acc |= v;
                }
            }
            Accumulator::BitXor(acc) => {
                if let Some(v) = Self::as_bitwise_u64(value) {
                    *acc ^= v;
                }
            }
            Accumulator::AnyValue(val) => {
                if val.is_none() && !value.is_null() {
                    *val = Some(value.clone());
                }
            }
            Accumulator::FirstRow(val) => {
                if val.is_none() {
                    *val = Some(value.clone());
                }
            }
            Accumulator::JsonArrayAgg(arr) => {
                let json_val = crate::executor::json::datum_to_json(value);
                arr.push(json_val);
            }
            Accumulator::JsonObjectAgg(map) => {
                // Single-arg fallback (two-arg path goes through `accumulate_json_object`)
                if !value.is_null() {
                    map.insert(value.to_display_string(), serde_json::Value::Null);
                }
            }
            Accumulator::GroupConcat { entries, .. } => {
                if !value.is_null() {
                    entries.push((
                        value.to_display_string(),
                        vec![CanonicalKey::from_datum(value, collation)],
                        Vec::new(),
                    ));
                }
            }
            Accumulator::VarPop {
                sum, sum_sq, count, ..
            }
            | Accumulator::VarSamp {
                sum, sum_sq, count, ..
            } => {
                let v = if let Some(f) = value.as_float() {
                    Some(f)
                } else {
                    value.as_int().map(|i| i as f64)
                };
                if let Some(v) = v {
                    *sum += v;
                    *sum_sq += v * v;
                    *count += 1;
                }
            }
        }
    }

    /// Extract u64 from a Datum for bitwise aggregate operations.
    /// BIT values are used directly; integers are reinterpreted as u64 bit patterns.
    fn as_bitwise_u64(value: &Datum) -> Option<u64> {
        match value {
            Datum::Bit { value, .. } => Some(*value),
            Datum::Int(i) => Some(*i as u64),
            Datum::UnsignedInt(u) => Some(*u),
            Datum::Float(f) => Some(*f as u64),
            Datum::Bool(b) => Some(if *b { 1 } else { 0 }),
            Datum::Null => None,
            _ => None,
        }
    }

    fn finalize(&self) -> Datum {
        match self {
            Accumulator::Count(n) => Datum::Int(*n),
            Accumulator::Sum {
                float_sum,
                dec_sum,
                saw_non_decimal,
            } => {
                if !*saw_non_decimal {
                    if let Some((v, scale)) = *dec_sum {
                        return Datum::Decimal { value: v, scale };
                    }
                }
                match float_sum {
                    Some(s) => Datum::Float(*s),
                    None => Datum::Null,
                }
            }
            Accumulator::Avg {
                float_sum,
                count,
                dec_sum,
                saw_non_decimal,
            } => {
                if *count == 0 {
                    Datum::Null
                } else {
                    if !*saw_non_decimal {
                        if let Some((sum, scale)) = *dec_sum {
                            let target_scale = scale.saturating_add(4).min(30);
                            if let Some(avg_val) =
                                div_decimal_by_i64_exact(sum, scale, *count, target_scale)
                            {
                                return Datum::Decimal {
                                    value: avg_val,
                                    scale: target_scale,
                                };
                            }
                        }
                    }
                    Datum::Float(*float_sum / *count as f64)
                }
            }
            Accumulator::Min(min) => min.clone().unwrap_or(Datum::Null),
            Accumulator::Max(max) => max.clone().unwrap_or(Datum::Null),
            Accumulator::AnyValue(val) | Accumulator::FirstRow(val) => {
                val.clone().unwrap_or(Datum::Null)
            }
            Accumulator::JsonArrayAgg(arr) => {
                if arr.is_empty() {
                    Datum::Null
                } else {
                    Datum::Json(serde_json::Value::Array(arr.clone()))
                }
            }
            Accumulator::JsonObjectAgg(map) => {
                if map.is_empty() {
                    Datum::Null
                } else {
                    Datum::Json(serde_json::Value::Object(map.clone()))
                }
            }
            Accumulator::GroupConcat {
                entries,
                order_spec,
                separator,
                distinct,
                ..
            } => {
                if entries.is_empty() {
                    Datum::Null
                } else {
                    let mut indices: Vec<usize> = (0..entries.len()).collect();
                    if !order_spec.is_empty() {
                        indices.sort_by(|&a, &b| {
                            let ka = &entries[a].2;
                            let kb = &entries[b].2;
                            for (i, &(asc, col)) in order_spec.iter().enumerate() {
                                let va = ka.get(i).unwrap_or(&Datum::Null);
                                let vb = kb.get(i).unwrap_or(&Datum::Null);
                                // MySQL GROUP_CONCAT sorts JSON expressions by their formatted
                                // string value under utf8mb4_0900_ai_ci.
                                let ord = match (va, vb) {
                                    (Datum::Json(_), Datum::Json(_)) => CollationId::DEFAULT
                                        .cmp_str(&va.to_display_string(), &vb.to_display_string()),
                                    _ => va.cmp_collated(vb, col),
                                };
                                let ord = if asc { ord } else { ord.reverse() };
                                if ord != std::cmp::Ordering::Equal {
                                    return ord;
                                }
                            }
                            std::cmp::Ordering::Equal
                        });
                    } else if *distinct
                        && entries
                            .iter()
                            .all(|e| e.1.first().is_some_and(CanonicalKey::is_json))
                    {
                        indices.sort_by(|&a, &b| {
                            CollationId::DEFAULT
                                .cmp_str(entries[a].0.as_str(), entries[b].0.as_str())
                        });
                    }
                    let mut out_parts: Vec<&str> = Vec::with_capacity(indices.len());
                    if *distinct {
                        let mut seen: HashSet<&[CanonicalKey]> =
                            HashSet::with_capacity(indices.len());
                        for idx in indices {
                            if seen.insert(entries[idx].1.as_slice()) {
                                out_parts.push(entries[idx].0.as_str());
                            }
                        }
                    } else {
                        for idx in indices {
                            out_parts.push(entries[idx].0.as_str());
                        }
                    }
                    Datum::String(out_parts.join(separator))
                }
            }
            Accumulator::BitAnd(v) => Datum::UnsignedInt(*v),
            Accumulator::BitOr(v) => Datum::UnsignedInt(*v),
            Accumulator::BitXor(v) => Datum::UnsignedInt(*v),
            Accumulator::VarPop {
                sum,
                sum_sq,
                count,
                is_stddev,
            } => {
                if *count == 0 {
                    Datum::Null
                } else {
                    let n = *count as f64;
                    let variance = *sum_sq / n - (*sum / n).powi(2);
                    let variance = variance.max(0.0); // avoid floating-point negative
                    if *is_stddev {
                        Datum::Float(variance.sqrt())
                    } else {
                        Datum::Float(variance)
                    }
                }
            }
            Accumulator::VarSamp {
                sum,
                sum_sq,
                count,
                is_stddev,
            } => {
                if *count < 2 {
                    if *count == 0 {
                        return Datum::Null;
                    }
                    return Datum::Float(0.0);
                }
                let n = *count as f64;
                let variance = (*sum_sq - *sum * *sum / n) / (n - 1.0);
                let variance = variance.max(0.0);
                if *is_stddev {
                    Datum::Float(variance.sqrt())
                } else {
                    Datum::Float(variance)
                }
            }
        }
    }
}

/// Seen-value tracker for DISTINCT aggregates.
#[derive(Debug, Clone)]
enum DistinctSeen {
    None,
    Single(HashSet<CanonicalKey>),
    Tuple(HashSet<Vec<CanonicalKey>>),
}

/// Wrapper that handles DISTINCT tracking for aggregates
#[derive(Debug, Clone)]
struct DistinctAccumulator {
    inner: Accumulator,
    /// Collation for MIN/MAX comparisons and single-arg DISTINCT deduplication
    collation: CollationId,
    /// Set of seen values/tuples (only used when distinct=true)
    seen: DistinctSeen,
}

impl DistinctAccumulator {
    fn new(
        func_name: &str,
        distinct: bool,
        multi_arg_count_distinct: bool,
        separator: Option<&str>,
        collation: CollationId,
        order_spec: Vec<(bool, CollationId)>,
    ) -> Self {
        let upper = func_name.to_uppercase();
        DistinctAccumulator {
            inner: Accumulator::new_with_spec(&upper, separator, distinct, order_spec),
            collation,
            // MIN/MAX are naturally idempotent; GROUP_CONCAT handles DISTINCT
            // inside `finalize()` after applying any `ORDER BY`.
            seen: if multi_arg_count_distinct {
                DistinctSeen::Tuple(HashSet::new())
            } else if distinct && !matches!(upper.as_str(), "MIN" | "MAX" | "GROUP_CONCAT") {
                DistinctSeen::Single(HashSet::new())
            } else {
                DistinctSeen::None
            },
        }
    }

    fn accumulate(&mut self, value: &Datum) {
        // If tracking distinct, check if we've seen this value
        if let DistinctSeen::Single(seen) = &mut self.seen {
            // Skip nulls for distinct tracking (NULL != NULL in SQL)
            if value.is_null() {
                return;
            }
            if !seen.insert(CanonicalKey::from_datum(value, self.collation)) {
                // Already seen this value, skip
                return;
            }
        }
        self.inner.accumulate(value, self.collation);
    }

    /// Accumulate a multi-argument `COUNT(DISTINCT e1, e2, ...)` tuple.
    /// Per MySQL semantics, any row where any expression evaluates to NULL is
    /// skipped; otherwise distinct tuples are counted using each argument's
    /// collation.
    fn accumulate_count_distinct_tuple(&mut self, values: &[Datum], collations: &[CollationId]) {
        if values.iter().any(Datum::is_null) {
            return;
        }
        let key: Vec<CanonicalKey> = values
            .iter()
            .enumerate()
            .map(|(idx, v)| {
                let col = collations.get(idx).copied().unwrap_or(self.collation);
                CanonicalKey::from_datum(v, col)
            })
            .collect();
        if let DistinctSeen::Tuple(seen) = &mut self.seen {
            if !seen.insert(key) {
                return;
            }
        }
        self.inner.accumulate(&Datum::Int(1), self.collation);
    }

    fn accumulate_group_concat(
        &mut self,
        rendered: String,
        distinct_keys: Vec<CanonicalKey>,
        sort_keys: Vec<Datum>,
    ) {
        if let Accumulator::GroupConcat { entries, .. } = &mut self.inner {
            entries.push((rendered, distinct_keys, sort_keys));
        }
    }

    fn accumulate_json_object(&mut self, key: &Datum, value: &Datum) -> ExecutorResult<()> {
        if key.is_null() {
            return Err(super::error::ExecutorError::mysql(
                3158,
                "22032",
                "JSON documents may not contain NULL member names.",
            ));
        }
        if let Accumulator::JsonObjectAgg(map) = &mut self.inner {
            map.insert(
                key.to_display_string(),
                crate::executor::json::datum_to_json(value),
            );
        }
        Ok(())
    }

    fn finalize(&self) -> Datum {
        self.inner.finalize()
    }
}

/// Hash aggregate executor
/// Precompiled aggregate specification.
pub struct CompiledAggregate {
    pub name: String,
    pub args: Vec<Arc<ExecExpr>>,
    pub arg_collations: Vec<CollationId>,
    pub order_by: Vec<(Arc<ExecExpr>, bool, CollationId)>,
    pub distinct: bool,
    pub separator: Option<String>,
    pub is_count_star: bool,
    pub collation: CollationId,
}

impl CompiledAggregate {
    pub fn from_parts(
        name: String,
        args: Vec<Arc<ExecExpr>>,
        distinct: bool,
        separator: Option<String>,
        collation: CollationId,
    ) -> Self {
        let is_count_star = name.eq_ignore_ascii_case("COUNT") && args.is_empty();
        Self {
            name,
            args,
            arg_collations: Vec::new(),
            order_by: Vec::new(),
            distinct,
            separator,
            is_count_star,
            collation,
        }
    }

    /// Attach per-argument collations for multi-arg `COUNT(DISTINCT ...)` and `GROUP_CONCAT`.
    #[must_use]
    pub fn with_arg_collations(mut self, arg_collations: Vec<CollationId>) -> Self {
        self.arg_collations = arg_collations;
        self
    }

    /// Attach `ORDER BY` expressions for `GROUP_CONCAT(... ORDER BY ...)`.
    #[must_use]
    pub fn with_order_by(mut self, order_by: Vec<(Arc<ExecExpr>, bool, CollationId)>) -> Self {
        self.order_by = order_by;
        self
    }

    fn is_multi_arg_count_distinct(&self) -> bool {
        self.distinct && self.name.eq_ignore_ascii_case("COUNT") && self.args.len() > 1
    }

    fn arg_collation(&self, idx: usize) -> CollationId {
        self.arg_collations
            .get(idx)
            .copied()
            .unwrap_or(self.collation)
    }

    fn order_spec(&self) -> Vec<(bool, CollationId)> {
        self.order_by
            .iter()
            .map(|(_, asc, col)| (*asc, *col))
            .collect()
    }
}

pub struct HashAggregate {
    /// Input executor
    input: Box<dyn Executor>,
    /// Compiled group by expressions
    group_by: Vec<Arc<ExecExpr>>,
    /// Per-group-by-column collations
    group_collations: Vec<CollationId>,
    /// Compiled aggregate specifications
    aggregates: Vec<CompiledAggregate>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    /// Grouped results in insertion order: (group_values, accumulators)
    groups: Vec<(Vec<Datum>, Vec<DistinctAccumulator>)>,
    /// Lookup index from canonical group key to position in `groups`
    group_index: HashMap<Vec<CanonicalKey>, usize>,
    /// Iterator over groups for output
    output: Vec<Row>,
    /// Current position in output
    position: usize,
    /// User variables
    user_variables: UserVariables,
    /// Emit MySQL `GROUP BY ... WITH ROLLUP` super-aggregate rows
    with_rollup: bool,
}

impl HashAggregate {
    /// Create a new hash aggregate executor
    pub fn new(
        input: Box<dyn Executor>,
        group_by: Vec<ResolvedExpr>,
        aggregates: Vec<(AggregateFunc, String)>,
        user_variables: UserVariables,
    ) -> Self {
        let group_collations = group_by
            .iter()
            .map(|e| e.expr_collation(CollationId::DEFAULT))
            .collect();
        let compiled_group = group_by.iter().map(ExecExpr::compile_arc).collect();
        let compiled_aggs = aggregates
            .into_iter()
            .map(|(agg, _)| {
                let arg_collations: Vec<CollationId> = agg
                    .args
                    .iter()
                    .map(|a| a.expr_collation(CollationId::DEFAULT))
                    .collect();
                let col = arg_collations
                    .first()
                    .copied()
                    .unwrap_or(CollationId::DEFAULT);
                let args = agg.args.iter().map(ExecExpr::compile_arc).collect();
                let order_by = agg
                    .order_by
                    .iter()
                    .map(|(e, asc)| {
                        (
                            ExecExpr::compile_arc(e),
                            *asc,
                            e.expr_collation(CollationId::DEFAULT),
                        )
                    })
                    .collect();
                CompiledAggregate::from_parts(agg.name, args, agg.distinct, agg.separator, col)
                    .with_arg_collations(arg_collations)
                    .with_order_by(order_by)
            })
            .collect();
        Self::from_compiled(
            input,
            compiled_group,
            group_collations,
            compiled_aggs,
            empty_params(),
            user_variables,
        )
    }

    /// Create a hash aggregate executor from precompiled expressions and parameters.
    pub fn from_compiled(
        input: Box<dyn Executor>,
        group_by: Vec<Arc<ExecExpr>>,
        group_collations: Vec<CollationId>,
        aggregates: Vec<CompiledAggregate>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        HashAggregate {
            input,
            group_by,
            group_collations,
            aggregates,
            params,
            groups: Vec::new(),
            group_index: HashMap::new(),
            output: Vec::new(),
            position: 0,
            user_variables,
            with_rollup: false,
        }
    }

    /// Enable MySQL `GROUP BY ... WITH ROLLUP` super-aggregate emission.
    pub fn with_rollup(mut self, with_rollup: bool) -> Self {
        self.with_rollup = with_rollup;
        self
    }

    /// Create a canonical collation-aware key from group values
    fn make_group_key(&self, values: &[Datum]) -> Vec<CanonicalKey> {
        CanonicalKey::from_row_collated(values, &self.group_collations)
    }

    /// Evaluate a single aggregate's finalized value at rollup `level`
    /// (columns `level..group_by.len()` are rolled up to `NULL`).
    async fn finalize_agg(
        agg: &CompiledAggregate,
        acc: &DistinctAccumulator,
        rollup_level: usize,
        params: &[Datum],
        user_variables: &UserVariables,
        strict: StrictFlags,
    ) -> ExecutorResult<Datum> {
        if agg.name.eq_ignore_ascii_case("GROUPING") {
            let empty_row = Row::new(Vec::new());
            let ctx = EvalCtx::with_strict(&empty_row, params, user_variables, strict);
            let mut mask: u64 = 0;
            for arg in &agg.args {
                let idx = eval!(arg, &ctx)?.as_int().unwrap_or(0).max(0) as usize;
                mask = (mask << 1) | u64::from(idx >= rollup_level);
            }
            return Ok(Datum::UnsignedInt(mask));
        }
        Ok(acc.finalize())
    }

    fn make_accumulators(aggregates: &[CompiledAggregate]) -> Vec<DistinctAccumulator> {
        aggregates
            .iter()
            .map(|agg| {
                DistinctAccumulator::new(
                    &agg.name,
                    agg.distinct,
                    agg.is_multi_arg_count_distinct(),
                    agg.separator.as_deref(),
                    agg.collation,
                    agg.order_spec(),
                )
            })
            .collect()
    }

    async fn accumulate_row(
        aggregates: &[CompiledAggregate],
        accumulators: &mut [DistinctAccumulator],
        ctx: &EvalCtx<'_>,
    ) -> ExecutorResult<()> {
        for (i, agg) in aggregates.iter().enumerate() {
            if agg.name.eq_ignore_ascii_case("GROUPING") {
                continue;
            }
            if agg.name.eq_ignore_ascii_case("JSON_OBJECTAGG") {
                if agg.args.len() < 2 {
                    return Err(super::error::ExecutorError::InvalidOperation(
                        "JSON_OBJECTAGG requires 2 arguments".to_string(),
                    ));
                }
                let k = eval!(&agg.args[0], ctx)?;
                let v = eval!(&agg.args[1], ctx)?;
                accumulators[i].accumulate_json_object(&k, &v)?;
            } else if agg.name.eq_ignore_ascii_case("GROUP_CONCAT") {
                let mut rendered = String::new();
                let mut distinct_keys = if agg.distinct {
                    Vec::with_capacity(agg.args.len())
                } else {
                    Vec::new()
                };
                let mut any_null = false;
                for (arg_idx, arg_expr) in agg.args.iter().enumerate() {
                    let val = eval!(arg_expr, ctx)?;
                    if val.is_null() {
                        any_null = true;
                        break;
                    }
                    if agg.distinct {
                        distinct_keys
                            .push(CanonicalKey::from_datum(&val, agg.arg_collation(arg_idx)));
                    }
                    rendered.push_str(&val.to_display_string());
                }
                if !any_null {
                    let mut sort_keys = Vec::with_capacity(agg.order_by.len());
                    for (ob_expr, _, _) in &agg.order_by {
                        sort_keys.push(eval!(ob_expr, ctx)?);
                    }
                    accumulators[i].accumulate_group_concat(rendered, distinct_keys, sort_keys);
                }
            } else if agg.is_multi_arg_count_distinct() {
                let mut values = Vec::with_capacity(agg.args.len());
                for arg_expr in &agg.args {
                    values.push(eval!(arg_expr, ctx)?);
                }
                accumulators[i].accumulate_count_distinct_tuple(&values, &agg.arg_collations);
            } else {
                let value = if agg.args.is_empty() || agg.is_count_star {
                    Datum::Int(1)
                } else {
                    eval!(&agg.args[0], ctx)?
                };
                accumulators[i].accumulate(&value);
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for HashAggregate {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.groups.clear();
        self.group_index.clear();
        self.output.clear();
        self.position = 0;

        self.input.open().await?;

        let strict = StrictFlags::from_vars(&self.user_variables);

        // Process all input rows in batches with cooperative yielding
        let mut buf = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        let mut batches = 0usize;

        if self.with_rollup && !self.group_by.is_empty() {
            let k = self.group_by.len();
            // levels[L] aggregates by prefix `group_values[0..L]` with `L..k` rolled up to NULL.
            let mut levels: Vec<
                HashMap<Vec<CanonicalKey>, (Vec<Datum>, Vec<DistinctAccumulator>)>,
            > = (0..=k).map(|_| HashMap::new()).collect();

            loop {
                if batches > 0 {
                    super::cancel::yield_checkpoint().await?;
                }
                buf.clear();
                self.input.next_batch(&mut buf).await?;
                if buf.is_empty() {
                    break;
                }
                for row in &buf {
                    let ctx = EvalCtx::with_strict(row, &self.params, &self.user_variables, strict);
                    let mut group_values = Vec::with_capacity(k);
                    for expr in &self.group_by {
                        group_values.push(eval!(expr, &ctx)?);
                    }
                    let full_key = self.make_group_key(&group_values);
                    for level in 0..=k {
                        let prefix_key = full_key[..level].to_vec();
                        let (_, accumulators) =
                            levels[level].entry(prefix_key).or_insert_with(|| {
                                let mut vals = Vec::with_capacity(k);
                                vals.extend_from_slice(&group_values[..level]);
                                vals.resize(k, Datum::Null);
                                (vals, Self::make_accumulators(&self.aggregates))
                            });
                        Self::accumulate_row(&self.aggregates, accumulators, &ctx).await?;
                    }
                }
                batches += 1;
            }

            if !levels[k].is_empty() {
                let mut detail: Vec<(Vec<CanonicalKey>, Vec<Datum>, Vec<DistinctAccumulator>)> =
                    levels[k]
                        .drain()
                        .map(|(key, (vals, accs))| (key, vals, accs))
                        .collect();
                let collations = &self.group_collations;
                detail.sort_by(|a, b| {
                    for i in 0..k {
                        let ord = a.1[i].cmp_collated(&b.1[i], collations[i]);
                        if ord != std::cmp::Ordering::Equal {
                            return ord;
                        }
                    }
                    std::cmp::Ordering::Equal
                });

                for i in 0..detail.len() {
                    let mut row_values = detail[i].1.clone();
                    for (agg, acc) in self.aggregates.iter().zip(detail[i].2.iter()) {
                        row_values.push(
                            Self::finalize_agg(
                                agg,
                                acc,
                                k,
                                &self.params,
                                &self.user_variables,
                                strict,
                            )
                            .await?,
                        );
                    }
                    self.output.push(Row::new(row_values));

                    let emit_start = if i + 1 < detail.len() {
                        let diff = (0..k)
                            .find(|&j| detail[i].0[j] != detail[i + 1].0[j])
                            .unwrap_or(k);
                        diff + 1
                    } else {
                        0
                    };
                    for level in (emit_start..k).rev() {
                        if let Some((vals, accs)) = levels[level].get(&detail[i].0[..level]) {
                            let mut sub_row = vals.clone();
                            for (agg, acc) in self.aggregates.iter().zip(accs.iter()) {
                                sub_row.push(
                                    Self::finalize_agg(
                                        agg,
                                        acc,
                                        level,
                                        &self.params,
                                        &self.user_variables,
                                        strict,
                                    )
                                    .await?,
                                );
                            }
                            self.output.push(Row::new(sub_row));
                        }
                    }
                }
            }
            return Ok(());
        }

        loop {
            if batches > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            buf.clear();
            self.input.next_batch(&mut buf).await?;
            if buf.is_empty() {
                break;
            }
            for row in &buf {
                let ctx = EvalCtx::with_strict(row, &self.params, &self.user_variables, strict);
                // Evaluate group by expressions
                let mut group_values = Vec::with_capacity(self.group_by.len());
                for expr in &self.group_by {
                    group_values.push(eval!(expr, &ctx)?);
                }

                let group_key = self.make_group_key(&group_values);

                // Get or create group entry in deterministic first-seen order
                let idx = if let Some(&idx) = self.group_index.get(&group_key) {
                    idx
                } else {
                    let idx = self.groups.len();
                    self.group_index.insert(group_key, idx);
                    self.groups.push((
                        group_values.clone(),
                        Self::make_accumulators(&self.aggregates),
                    ));
                    idx
                };
                let accumulators = &mut self.groups[idx].1;

                Self::accumulate_row(&self.aggregates, accumulators, &ctx).await?;
            }
            batches += 1;
        }

        // Build output rows
        let detail_level = self.group_by.len();
        for (group_values, accumulators) in &self.groups {
            let mut row_values = group_values.clone();
            for (agg, acc) in self.aggregates.iter().zip(accumulators.iter()) {
                row_values.push(
                    Self::finalize_agg(
                        agg,
                        acc,
                        detail_level,
                        &self.params,
                        &self.user_variables,
                        strict,
                    )
                    .await?,
                );
            }
            self.output.push(Row::new(row_values));
        }

        // Handle case with no groups (aggregates without GROUP BY over empty input)
        if self.output.is_empty() && self.group_by.is_empty() && !self.aggregates.is_empty() {
            let mut row_values = Vec::new();
            for agg in &self.aggregates {
                let acc = DistinctAccumulator::new(
                    &agg.name,
                    agg.distinct,
                    agg.is_multi_arg_count_distinct(),
                    agg.separator.as_deref(),
                    agg.collation,
                    agg.order_spec(),
                );
                row_values.push(
                    Self::finalize_agg(agg, &acc, 0, &self.params, &self.user_variables, strict)
                        .await?,
                );
            }
            self.output.push(Row::new(row_values));
        }

        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.position >= self.output.len() {
            return Ok(());
        }
        let end = (self.position + super::DEFAULT_BATCH_SIZE).min(self.output.len());
        out.extend(self.output[self.position..end].iter().cloned());
        self.position = end;
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.groups.clear();
        self.group_index.clear();
        self.output.clear();
        self.position = 0;
        self.input.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::planner::logical::Literal;
    use crate::planner::logical::ResolvedColumn;
    use crate::server::session::UserVariables;
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn empty_vars() -> UserVariables {
        Arc::new(RwLock::new(HashMap::new()))
    }

    struct MockExecutor {
        rows: Vec<Row>,
        position: usize,
    }

    #[async_trait]
    impl Executor for MockExecutor {
        async fn open(&mut self) -> ExecutorResult<()> {
            self.position = 0;
            Ok(())
        }

        async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
            if self.position < self.rows.len() {
                out.push(self.rows[self.position].clone());
                self.position += 1;
            }
            Ok(())
        }

        async fn close(&mut self) -> ExecutorResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_count_star() {
        let rows = vec![
            Row::new(vec![Datum::Int(1)]),
            Row::new(vec![Datum::Int(2)]),
            Row::new(vec![Datum::Int(3)]),
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });

        let aggregates = vec![(
            AggregateFunc {
                name: "COUNT".to_string(),
                args: vec![],
                distinct: false,
                result_type: DataType::BigInt,
                separator: None,
                order_by: Vec::new(),
            },
            "count".to_string(),
        )];

        let mut agg = HashAggregate::new(input, vec![], aggregates, empty_vars());
        agg.open().await.unwrap();

        let rows = crate::executor::collect_rows(&mut agg).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0).unwrap().as_int(), Some(3));
        agg.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_sum() {
        let rows = vec![
            Row::new(vec![Datum::Int(10)]),
            Row::new(vec![Datum::Int(20)]),
            Row::new(vec![Datum::Int(30)]),
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });

        let aggregates = vec![(
            AggregateFunc {
                name: "SUM".to_string(),
                args: vec![ResolvedExpr::Column(ResolvedColumn {
                    table: "t".to_string(),
                    name: "c".to_string(),
                    index: 0,
                    data_type: DataType::Int,
                    nullable: false,
                    default_value: None,
                    is_outer_ref: false,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                    enum_set: None,
                })],
                distinct: false,
                result_type: DataType::Double,
                separator: None,
                order_by: Vec::new(),
            },
            "sum".to_string(),
        )];

        let mut agg = HashAggregate::new(input, vec![], aggregates, empty_vars());
        agg.open().await.unwrap();

        let result = crate::executor::collect_rows(&mut agg)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(result.get(0).unwrap().as_float(), Some(60.0));

        agg.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_group_by() {
        // (category, value)
        let rows = vec![
            Row::new(vec![Datum::String("a".to_string()), Datum::Int(10)]),
            Row::new(vec![Datum::String("b".to_string()), Datum::Int(20)]),
            Row::new(vec![Datum::String("a".to_string()), Datum::Int(30)]),
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });

        let group_by = vec![ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "category".to_string(),
            index: 0,
            data_type: DataType::Text,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        })];

        let aggregates = vec![(
            AggregateFunc {
                name: "SUM".to_string(),
                args: vec![ResolvedExpr::Column(ResolvedColumn {
                    table: "t".to_string(),
                    name: "value".to_string(),
                    index: 1,
                    data_type: DataType::Int,
                    nullable: false,
                    default_value: None,
                    is_outer_ref: false,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                    enum_set: None,
                })],
                distinct: false,
                result_type: DataType::Double,
                separator: None,
                order_by: Vec::new(),
            },
            "sum".to_string(),
        )];

        let mut agg = HashAggregate::new(input, group_by, aggregates, empty_vars());
        agg.open().await.unwrap();

        let mut results: HashMap<String, f64> = HashMap::new();
        for row in crate::executor::collect_rows(&mut agg).await.unwrap() {
            let cat = row.get(0).unwrap().as_str().unwrap().to_string();
            let sum = row.get(1).unwrap().as_float().unwrap();
            results.insert(cat, sum);
        }

        assert_eq!(results.get("a"), Some(&40.0));
        assert_eq!(results.get("b"), Some(&20.0));

        agg.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_count_distinct() {
        // Values with duplicates: 1, 2, 2, 3, 3, 3
        let rows = vec![
            Row::new(vec![Datum::Int(1)]),
            Row::new(vec![Datum::Int(2)]),
            Row::new(vec![Datum::Int(2)]),
            Row::new(vec![Datum::Int(3)]),
            Row::new(vec![Datum::Int(3)]),
            Row::new(vec![Datum::Int(3)]),
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });

        let aggregates = vec![(
            AggregateFunc {
                name: "COUNT".to_string(),
                args: vec![ResolvedExpr::Column(ResolvedColumn {
                    table: "t".to_string(),
                    name: "c".to_string(),
                    index: 0,
                    data_type: DataType::Int,
                    nullable: false,
                    default_value: None,
                    is_outer_ref: false,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                    enum_set: None,
                })],
                distinct: true, // COUNT(DISTINCT c)
                result_type: DataType::BigInt,
                separator: None,
                order_by: Vec::new(),
            },
            "count_distinct".to_string(),
        )];

        let mut agg = HashAggregate::new(input, vec![], aggregates, empty_vars());
        agg.open().await.unwrap();

        let result = crate::executor::collect_rows(&mut agg)
            .await
            .unwrap()
            .remove(0);
        // Should count only unique values: 1, 2, 3 = 3
        assert_eq!(result.get(0).unwrap().as_int(), Some(3));

        agg.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_sum_distinct() {
        // Values: 10, 20, 20, 30 - SUM(DISTINCT) should be 10+20+30=60
        let rows = vec![
            Row::new(vec![Datum::Int(10)]),
            Row::new(vec![Datum::Int(20)]),
            Row::new(vec![Datum::Int(20)]),
            Row::new(vec![Datum::Int(30)]),
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });

        let aggregates = vec![(
            AggregateFunc {
                name: "SUM".to_string(),
                args: vec![ResolvedExpr::Column(ResolvedColumn {
                    table: "t".to_string(),
                    name: "c".to_string(),
                    index: 0,
                    data_type: DataType::Int,
                    nullable: false,
                    default_value: None,
                    is_outer_ref: false,
                    collation: crate::collation::CollationId::DEFAULT,
                    type_meta: Default::default(),
                    enum_set: None,
                })],
                distinct: true, // SUM(DISTINCT c)
                result_type: DataType::Double,
                separator: None,
                order_by: Vec::new(),
            },
            "sum_distinct".to_string(),
        )];

        let mut agg = HashAggregate::new(input, vec![], aggregates, empty_vars());
        agg.open().await.unwrap();

        let result = crate::executor::collect_rows(&mut agg)
            .await
            .unwrap()
            .remove(0);
        // Without DISTINCT: 10+20+20+30=80, with DISTINCT: 10+20+30=60
        assert_eq!(result.get(0).unwrap().as_float(), Some(60.0));

        agg.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_bitwise_aggregates_empty_set() {
        // MySQL behavior: BIT_AND() on empty set = 18446744073709551615 (u64::MAX)
        // BIT_OR() on empty set = 0, BIT_XOR() on empty set = 0
        let input = Box::new(MockExecutor {
            rows: vec![],
            position: 0,
        });

        let col = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "c".to_string(),
            index: 0,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });

        let aggregates = vec![
            (
                AggregateFunc {
                    name: "BIT_AND".to_string(),
                    args: vec![col.clone()],
                    distinct: false,
                    result_type: DataType::BigIntUnsigned,
                    separator: None,
                    order_by: Vec::new(),
                },
                "bit_and".to_string(),
            ),
            (
                AggregateFunc {
                    name: "BIT_OR".to_string(),
                    args: vec![col.clone()],
                    distinct: false,
                    result_type: DataType::BigIntUnsigned,
                    separator: None,
                    order_by: Vec::new(),
                },
                "bit_or".to_string(),
            ),
            (
                AggregateFunc {
                    name: "BIT_XOR".to_string(),
                    args: vec![col],
                    distinct: false,
                    result_type: DataType::BigIntUnsigned,
                    separator: None,
                    order_by: Vec::new(),
                },
                "bit_xor".to_string(),
            ),
        ];

        let mut agg = HashAggregate::new(input, vec![], aggregates, empty_vars());
        agg.open().await.unwrap();

        let result = crate::executor::collect_rows(&mut agg)
            .await
            .unwrap()
            .remove(0);

        // BIT_AND on empty set: u64::MAX (all ones)
        assert_eq!(*result.get(0).unwrap(), Datum::UnsignedInt(u64::MAX));
        // BIT_OR on empty set: 0
        assert_eq!(*result.get(1).unwrap(), Datum::UnsignedInt(0));
        // BIT_XOR on empty set: 0
        assert_eq!(*result.get(2).unwrap(), Datum::UnsignedInt(0));

        agg.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_group_by_distinct_large_integers_no_hash_collision() {
        // 2^53 and 2^53 + 1 previously hashed identically via `i as f64`
        // AND HashAggregate keyed groups by only the 8-byte hash with no equality check.
        let a = 1i64 << 53;
        let b = a + 1;
        let rows = vec![Row::new(vec![Datum::Int(a)]), Row::new(vec![Datum::Int(b)])];
        let input = Box::new(MockExecutor { rows, position: 0 });
        let col = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "k".to_string(),
            index: 0,
            data_type: DataType::BigInt,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let aggregates = vec![(
            AggregateFunc {
                name: "COUNT".to_string(),
                args: vec![ResolvedExpr::Literal(Literal::Null)],
                distinct: false,
                result_type: DataType::BigInt,
                separator: None,
                order_by: Vec::new(),
            },
            "cnt".to_string(),
        )];

        let mut agg = HashAggregate::new(input, vec![col], aggregates, empty_vars());
        agg.open().await.unwrap();
        let results = crate::executor::collect_rows(&mut agg).await.unwrap();
        agg.close().await.unwrap();

        assert_eq!(
            results.len(),
            2,
            "2^53 and 2^53+1 must form two distinct groups"
        );
    }

    #[tokio::test]
    async fn test_first_row_preserves_initial_datum_and_null() {
        let rows = vec![
            Row::new(vec![Datum::Int(1), Datum::Null]),
            Row::new(vec![Datum::Int(1), Datum::Int(99)]),
            Row::new(vec![Datum::Int(2), Datum::Int(42)]),
            Row::new(vec![Datum::Int(2), Datum::Int(77)]),
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });
        let col_a = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "a".to_string(),
            index: 0,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let col_b = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "b".to_string(),
            index: 1,
            data_type: DataType::Int,
            nullable: true,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let aggregates = vec![(
            AggregateFunc {
                name: crate::planner::logical::builder::FIRST_ROW_AGG.to_string(),
                args: vec![col_b],
                distinct: false,
                result_type: DataType::Int,
                separator: None,
                order_by: Vec::new(),
            },
            "__first_1".to_string(),
        )];
        let mut agg = HashAggregate::new(input, vec![col_a], aggregates, empty_vars());
        agg.open().await.unwrap();
        let mut results = crate::executor::collect_rows(&mut agg).await.unwrap();
        agg.close().await.unwrap();
        results.sort_by_key(|r| r.get(0).ok().and_then(|d| d.as_int()).unwrap_or(0));
        assert_eq!(results.len(), 2);
        // Group 1 saw NULL first -> must preserve NULL (not overwrite with 99)
        assert_eq!(results[0].get(0).unwrap(), &Datum::Int(1));
        assert_eq!(results[0].get(1).unwrap(), &Datum::Null);
        // Group 2 saw 42 first -> must preserve 42
        assert_eq!(results[1].get(0).unwrap(), &Datum::Int(2));
        assert_eq!(results[1].get(1).unwrap(), &Datum::Int(42));
    }

    #[tokio::test]
    async fn test_count_distinct_multi_column() {
        // Rows:
        // (1, 11), (1, 11) [dup], (2, 11), (2, 12), (2, 13), (2, 13) [dup],
        // (NULL, 13) [skip], (2, NULL) [skip]
        // Distinct non-NULL tuples: (1,11), (2,11), (2,12), (2,13) => 4.
        let rows = vec![
            Row::new(vec![Datum::Int(1), Datum::Int(11)]),
            Row::new(vec![Datum::Int(1), Datum::Int(11)]),
            Row::new(vec![Datum::Int(2), Datum::Int(11)]),
            Row::new(vec![Datum::Int(2), Datum::Int(12)]),
            Row::new(vec![Datum::Int(2), Datum::Int(13)]),
            Row::new(vec![Datum::Int(2), Datum::Int(13)]),
            Row::new(vec![Datum::Null, Datum::Int(13)]),
            Row::new(vec![Datum::Int(2), Datum::Null]),
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });
        let col_a = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "a".to_string(),
            index: 0,
            data_type: DataType::Int,
            nullable: true,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let col_b = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "b".to_string(),
            index: 1,
            data_type: DataType::Int,
            nullable: true,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let aggregates = vec![(
            AggregateFunc {
                name: "COUNT".to_string(),
                args: vec![col_a, col_b],
                distinct: true,
                result_type: DataType::BigInt,
                separator: None,
                order_by: Vec::new(),
            },
            "count_distinct_ab".to_string(),
        )];
        let mut agg = HashAggregate::new(input, vec![], aggregates, empty_vars());
        agg.open().await.unwrap();
        let result = crate::executor::collect_rows(&mut agg)
            .await
            .unwrap()
            .remove(0);
        agg.close().await.unwrap();
        assert_eq!(result.get(0).unwrap().as_int(), Some(4));
    }

    #[test]
    fn test_exact_decimal_sum_and_avg_helpers() {
        assert_eq!(add_decimals_exact(12345, 2, 67890, 3), Some((191340, 3)));
        // 100.00 / 3 at scale 6 => 33.333333
        assert_eq!(div_decimal_by_i64_exact(10000, 2, 3, 6), Some(33_333_333));
        // 200.00 / 3 at scale 6 => 66.666667 (half-away-from-zero)
        assert_eq!(div_decimal_by_i64_exact(20000, 2, 3, 6), Some(66_666_667));
        // Negative rounding half-away-from-zero: -200.00 / 3 => -66.666667
        assert_eq!(div_decimal_by_i64_exact(-20000, 2, 3, 6), Some(-66_666_667));
    }
}
