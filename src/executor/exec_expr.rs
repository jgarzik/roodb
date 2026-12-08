//! Compiled expression representation (`ExecExpr`), 3-tier prepared `IN` sets,
//! cached `REGEXP` patterns, and zero-clone compiled plans (`CompiledPlan`).
//!
//! Plan caching compiles every `ResolvedExpr` in a `PhysicalPlan` once into an
//! immutable `Arc<ExecExpr>`. Subsequent executions of a prepared statement bind
//! a flat `Arc<[Datum]>` parameter slice without cloning or rewriting the plan.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, OnceLock};

use crate::catalog::DataType;
use crate::planner::logical::expr::OutputColumn;
use crate::planner::logical::{
    BinaryOp, BooleanTestType, Literal, ResolvedExpr, ResolvedSelect, UnaryOp,
};
use crate::planner::PhysicalPlan;
use crate::server::session::UserVariables;

use super::datum::Datum;
use super::error::{ExecutorError, ExecutorResult};
use super::eval::{
    eval_binary_op_with_flags, eval_cast, eval_function_upper, eval_unary_op, sleep_duration,
    StrictFlags,
};
use super::key::{CanonicalKey, KeyDomain};
use super::row::Row;
use crate::collation::CollationId;

/// Maximum distinct entries kept in a sorted array (binary search) before
/// promoting to a hash set.
pub const IN_SORTED_ARRAY_MAX: usize = 32;

/// Maximum distinct entries allowed in an `IN` hash set before degrading cleanly
/// to a compact sorted array (binary search).
pub const MAX_IN_HASH_ENTRIES: usize = 131_072;

/// Maximum estimated memory footprint (bytes) for an `IN` hash set before
/// degrading cleanly to a compact sorted array.
pub const MAX_IN_HASH_BYTES: usize = 16 * 1024 * 1024;

static EMPTY_PARAMS: LazyLock<Arc<[Datum]>> = LazyLock::new(|| Arc::from([]));

/// Return a shared empty parameter slice without allocating.
#[inline]
pub fn empty_params() -> Arc<[Datum]> {
    Arc::clone(&EMPTY_PARAMS)
}

/// Evaluation context for [`evaluate`], hoisting `StrictFlags` once per batch
/// or statement so hot-path binary operators avoid locking `UserVariables`.
pub struct EvalCtx<'a> {
    pub row: &'a Row,
    pub params: &'a [Datum],
    pub vars: &'a UserVariables,
    pub strict: StrictFlags,
}

impl<'a> EvalCtx<'a> {
    #[inline]
    pub fn new(row: &'a Row, params: &'a [Datum], vars: &'a UserVariables) -> Self {
        Self {
            row,
            params,
            vars,
            strict: StrictFlags::from_vars(vars),
        }
    }

    #[inline]
    pub fn with_strict(
        row: &'a Row,
        params: &'a [Datum],
        vars: &'a UserVariables,
        strict: StrictFlags,
    ) -> Self {
        Self {
            row,
            params,
            vars,
            strict,
        }
    }
}

/// Three-tier lookup structure for canonical keys inside a [`PreparedInSet`].
#[derive(Debug, Clone)]
enum InLookup {
    Empty,
    /// Tier 1: single distinct value — direct equality check.
    Single(CanonicalKey),
    /// Tier 2 (or memory-capped fallback): compact sorted unique keys — binary search.
    SortedArray(Vec<CanonicalKey>),
    /// Tier 3: >32 distinct keys within the memory/entry cap — O(1) hash lookup.
    HashSet(HashSet<CanonicalKey>),
}

impl InLookup {
    fn from_keys(keys: Vec<CanonicalKey>) -> Self {
        Self::from_keys_with_limits(keys, MAX_IN_HASH_ENTRIES, MAX_IN_HASH_BYTES)
    }

    fn from_keys_with_limits(
        mut keys: Vec<CanonicalKey>,
        max_hash_entries: usize,
        max_hash_bytes: usize,
    ) -> Self {
        if keys.is_empty() {
            return Self::Empty;
        }
        if keys.len() == 1 {
            return Self::Single(keys.pop().unwrap());
        }
        keys.sort();
        keys.dedup();
        if keys.len() == 1 {
            return Self::Single(keys.pop().unwrap());
        }
        if keys.len() <= IN_SORTED_ARRAY_MAX {
            return Self::SortedArray(keys);
        }
        // Estimate HashSet memory: hashbrown uses ~8/7 load factor rounded up to
        // a power of two, plus 1 control byte per bucket.
        if keys.len() <= max_hash_entries {
            let slots = (keys.len().saturating_mul(8) / 7)
                .next_power_of_two()
                .max(8);
            let slot_bytes = slots.saturating_mul(std::mem::size_of::<CanonicalKey>() + 1);
            let heap_bytes: usize = keys
                .iter()
                .map(|k| {
                    k.approx_bytes()
                        .saturating_sub(std::mem::size_of::<CanonicalKey>())
                })
                .sum();
            let estimated_bytes = slot_bytes.saturating_add(heap_bytes);
            if estimated_bytes <= max_hash_bytes {
                let mut set = HashSet::with_capacity(keys.len());
                set.extend(keys);
                return Self::HashSet(set);
            }
        }
        Self::SortedArray(keys)
    }

    #[inline]
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    #[inline]
    fn contains(&self, key: &CanonicalKey) -> bool {
        match self {
            Self::Empty => false,
            Self::Single(only) => only == key,
            Self::SortedArray(arr) => arr.binary_search(key).is_ok(),
            Self::HashSet(set) => set.contains(key),
        }
    }

    /// Build a `KeyDomain::Float` projection of all numeric keys in this lookup.
    fn to_float_lookup(&self) -> Self {
        let keys: Vec<CanonicalKey> = match self {
            Self::Empty => Vec::new(),
            Self::Single(k) => k.to_float_key().into_iter().collect(),
            Self::SortedArray(arr) => arr.iter().filter_map(CanonicalKey::to_float_key).collect(),
            Self::HashSet(set) => set.iter().filter_map(CanonicalKey::to_float_key).collect(),
        };
        Self::from_keys(keys)
    }
}

/// Precompiled `IN` / `NOT IN` lookup table with three-valued NULL handling and
/// exact MySQL `DOUBLE`-promotion parity with [`Datum::sql_eq`].
#[derive(Debug)]
pub struct PreparedInSet {
    /// Non-float values (or all values in `KeyDomain::Float` when `float_only`).
    exact: InLookup,
    /// Present when the list itself contained one or more `Datum::Float` items
    /// (matched via `KeyDomain::Float` against any numeric probe).
    floats: Option<InLookup>,
    /// Lazy float projection of `exact` — populated ONLY if a runtime
    /// `Datum::Float` probes an exact non-float `IN` set.
    lazy_float_view: OnceLock<InLookup>,
    /// String items from the list, kept only when strings are present so a
    /// numeric probe (`WHERE int_col IN ('1', '2')`) can match lazily via
    /// MySQL string-to-number coercion.
    string_items: Vec<String>,
    /// Lazy exact-domain numeric projection of `string_items`, built only if
    /// an exact numeric/bool value probes a list containing strings.
    lazy_string_exact_view: OnceLock<InLookup>,
    /// Lazy float-domain numeric projection of `string_items`, built only if
    /// a `Datum::Float` value probes a list containing strings. Kept separate
    /// from `lazy_string_exact_view` so cached prepared plans mixing Float and
    /// Int bindings never corrupt the lookup domain.
    lazy_string_float_view: OnceLock<InLookup>,
    /// True when the list contained any numeric/bool item (so a string probe
    /// can match via MySQL string-to-number coercion).
    has_numerics: bool,
    /// Whether any item in the `IN` list was `NULL`.
    has_null: bool,
    /// When true, `exact` already holds `KeyDomain::Float` keys (LHS is `Float`/`Double`
    /// and every non-null item is numeric).
    float_only: bool,
}

impl PreparedInSet {
    /// Build a prepared `IN` set from constant/bound datums.
    pub fn from_datums(datums: &[Datum], lhs_is_float: bool) -> Self {
        Self::from_datums_with_limits(datums, lhs_is_float, MAX_IN_HASH_ENTRIES, MAX_IN_HASH_BYTES)
    }

    fn from_datums_with_limits(
        datums: &[Datum],
        lhs_is_float: bool,
        max_hash_entries: usize,
        max_hash_bytes: usize,
    ) -> Self {
        let mut has_null = false;
        let all_numeric = lhs_is_float
            && datums
                .iter()
                .all(|d| d.is_null() || d.numeric_as_f64().is_some());

        if all_numeric {
            let mut fkeys = Vec::with_capacity(datums.len());
            for d in datums {
                if d.is_null() {
                    has_null = true;
                } else if let Some(k) = float_domain_key(d) {
                    fkeys.push(k);
                }
            }
            return Self {
                exact: InLookup::from_keys_with_limits(fkeys, max_hash_entries, max_hash_bytes),
                floats: None,
                lazy_float_view: OnceLock::new(),
                string_items: Vec::new(),
                lazy_string_exact_view: OnceLock::new(),
                lazy_string_float_view: OnceLock::new(),
                has_numerics: true,
                has_null,
                float_only: true,
            };
        }

        let mut exact_keys = Vec::with_capacity(datums.len());
        let mut float_keys = Vec::new();
        let mut string_items = Vec::new();
        let mut has_numerics = false;
        for d in datums {
            match d {
                Datum::Null => has_null = true,
                Datum::Float(_) => {
                    has_numerics = true;
                    if let Some(k) = float_domain_key(d) {
                        float_keys.push(k);
                    }
                }
                Datum::Int(_)
                | Datum::UnsignedInt(_)
                | Datum::Bit { .. }
                | Datum::Decimal { .. }
                | Datum::Bool(_) => {
                    has_numerics = true;
                    exact_keys.push(CanonicalKey::from_datum(d, CollationId::Binary));
                }
                Datum::String(s) => {
                    string_items.push(s.clone());
                    exact_keys.push(CanonicalKey::from_datum(d, CollationId::Binary));
                }
                _ => exact_keys.push(CanonicalKey::from_datum(d, CollationId::Binary)),
            }
        }
        let exact = InLookup::from_keys_with_limits(exact_keys, max_hash_entries, max_hash_bytes);
        let floats = if float_keys.is_empty() {
            None
        } else {
            Some(InLookup::from_keys_with_limits(
                float_keys,
                max_hash_entries,
                max_hash_bytes,
            ))
        };
        Self {
            exact,
            floats,
            lazy_float_view: OnceLock::new(),
            string_items,
            lazy_string_exact_view: OnceLock::new(),
            lazy_string_float_view: OnceLock::new(),
            has_numerics,
            has_null,
            float_only: false,
        }
    }

    #[inline]
    fn is_completely_empty(&self) -> bool {
        !self.has_null && self.exact.is_empty() && self.floats.is_none()
    }

    /// Evaluate `val [NOT] IN (self)` with SQL three-valued logic.
    pub fn eval(&self, val: &Datum, negated: bool) -> Datum {
        if self.is_completely_empty() {
            // Empty list (e.g. uncorrelated IN subquery returning 0 rows):
            // SQL/MySQL: `x IN ()` is FALSE and `x NOT IN ()` is TRUE even for NULL.
            return Datum::Bool(negated);
        }
        if val.is_null() {
            return Datum::Null;
        }
        let found = self.contains_non_null(val);
        if !found && self.has_null {
            Datum::Null
        } else {
            Datum::Bool(if negated { !found } else { found })
        }
    }

    fn contains_non_null(&self, val: &Datum) -> bool {
        if self.float_only {
            if let Some(k) = float_domain_key(val) {
                return self.exact.contains(&k);
            }
            if let Datum::String(s) = val {
                let num = super::key::string_as_sql_datum(s);
                return float_domain_key(&num).is_some_and(|k| self.exact.contains(&k));
            }
            return false;
        }
        if matches!(val, Datum::Float(_)) {
            let Some(fk) = float_domain_key(val) else {
                return false;
            };
            if self.floats.as_ref().is_some_and(|fl| fl.contains(&fk)) {
                return true;
            }
            if !self.exact.is_empty() {
                let view = self
                    .lazy_float_view
                    .get_or_init(|| self.exact.to_float_lookup());
                if view.contains(&fk) {
                    return true;
                }
            }
            if !self.string_items.is_empty() {
                let view = self.lazy_string_float_view.get_or_init(|| {
                    let keys: Vec<CanonicalKey> = self
                        .string_items
                        .iter()
                        .filter_map(|s| float_domain_key(&super::key::string_as_sql_datum(s)))
                        .collect();
                    InLookup::from_keys(keys)
                });
                return view.contains(&fk);
            }
            return false;
        }
        let key = CanonicalKey::from_datum(val, CollationId::Binary);
        if self.exact.contains(&key) {
            return true;
        }
        if let Some(ref fl) = self.floats {
            if let Some(fk) = float_domain_key(val) {
                if fl.contains(&fk) {
                    return true;
                }
            }
        }
        // Cross-type MySQL string <-> number matching.
        match val {
            Datum::Int(_)
            | Datum::UnsignedInt(_)
            | Datum::Bit { .. }
            | Datum::Decimal { .. }
            | Datum::Bool(_)
                if !self.string_items.is_empty() =>
            {
                let view = self.lazy_string_exact_view.get_or_init(|| {
                    let keys: Vec<CanonicalKey> = self
                        .string_items
                        .iter()
                        .map(|s| {
                            CanonicalKey::from_datum(
                                &super::key::string_as_sql_datum(s),
                                CollationId::Binary,
                            )
                        })
                        .collect();
                    InLookup::from_keys(keys)
                });
                let probe = match val {
                    Datum::Bool(b) => {
                        CanonicalKey::from_datum(&Datum::Int(i64::from(*b)), CollationId::Binary)
                    }
                    _ => key,
                };
                if view.contains(&probe) {
                    return true;
                }
            }
            Datum::String(s) if self.has_numerics => {
                let num = super::key::string_as_sql_datum(s);
                let num_key = CanonicalKey::from_datum(&num, CollationId::Binary);
                if self.exact.contains(&num_key) {
                    return true;
                }
                if let Some(ref fl) = self.floats {
                    if let Some(fk) = float_domain_key(&num) {
                        if fl.contains(&fk) {
                            return true;
                        }
                    }
                }
            }
            _ => {}
        }
        false
    }
}

/// Convert a numeric datum to a `KeyDomain::Float` key matching `Datum::sql_cmp`.
#[inline]
fn float_domain_key(d: &Datum) -> Option<CanonicalKey> {
    if let Datum::Float(f) = d {
        if f.is_nan() {
            // Match Datum::sql_cmp where NaN.total_cmp(NaN) == Equal
            return CanonicalKey::from_datum(d, CollationId::Binary).to_float_key();
        }
    }
    CanonicalKey::from_datum_in_domain(d, KeyDomain::Float)
}

/// Thin compiled expression tree evaluated by operators against an [`EvalCtx`].
#[derive(Debug, Clone)]
pub enum ExecExpr {
    Literal(Datum),
    Param(usize),
    Column(usize),
    /// Iteratively flattened short-circuit 3VL conjunction.
    And(Vec<ExecExpr>),
    /// Iteratively flattened short-circuit 3VL disjunction.
    Or(Vec<ExecExpr>),
    /// `@var := expr` (variable name pre-lowercased).
    Assign {
        name: String,
        expr: Box<ExecExpr>,
    },
    BinaryOp {
        left: Box<ExecExpr>,
        op: BinaryOp,
        right: Box<ExecExpr>,
    },
    UnaryOp {
        op: UnaryOp,
        expr: Box<ExecExpr>,
    },
    IsNull {
        expr: Box<ExecExpr>,
        negated: bool,
    },
    BooleanTest {
        expr: Box<ExecExpr>,
        test: BooleanTestType,
    },
    Between {
        expr: Box<ExecExpr>,
        low: Box<ExecExpr>,
        high: Box<ExecExpr>,
        negated: bool,
    },
    /// Constant (or pre-bound) `IN` / `NOT IN` set.
    InPrepared {
        expr: Box<ExecExpr>,
        set: Arc<PreparedInSet>,
        negated: bool,
    },
    /// Row-independent `IN (?, ?, ...)` list: evaluated once per statement
    /// execution to build an [`ExecExpr::InPrepared`].
    InParameterized {
        expr: Box<ExecExpr>,
        items: Vec<ExecExpr>,
        negated: bool,
        lhs_is_float: bool,
    },
    /// Row-dependent `IN (col1, col2, ...)` list evaluated per row.
    InDynamic {
        expr: Box<ExecExpr>,
        list: Vec<ExecExpr>,
        negated: bool,
    },
    /// `expr REGEXP 'const_pattern'` with regex compiled once.
    /// `compiled == None` represents an invalid regex pattern (evaluates to `NULL`).
    Regex {
        expr: Box<ExecExpr>,
        compiled: Option<Arc<regex::Regex>>,
    },
    /// Short-circuit `IF(cond, then_expr, else_expr)`.
    If {
        cond: Box<ExecExpr>,
        then_expr: Box<ExecExpr>,
        else_expr: Box<ExecExpr>,
    },
    Cast {
        expr: Box<ExecExpr>,
        target_type: DataType,
    },
    /// User variable read `@var` (name pre-lowercased).
    UserVariable(String),
    Case {
        operand: Option<Box<ExecExpr>>,
        conditions: Vec<ExecExpr>,
        results: Vec<ExecExpr>,
        else_result: Option<Box<ExecExpr>>,
    },
    /// Scalar function call with original name (for case-sensitive db-qualified
    /// UDF lookup) and pre-uppercased name (for fast built-in dispatch).
    Function {
        name: String,
        name_upper: String,
        args: Vec<ExecExpr>,
    },
    ScalarSubquery {
        query: Box<ResolvedSelect>,
    },
    InSubquery {
        expr: Box<ExecExpr>,
        query: Box<ResolvedSelect>,
        negated: bool,
        lhs_is_float: bool,
    },
    ExistsSubquery {
        query: Box<ResolvedSelect>,
        negated: bool,
    },
    WindowFunction,
    /// `COALESCE(a, b, ...)` and `IFNULL(a, b)`: the first argument that is
    /// not NULL. As in MySQL, the arguments after it are not evaluated.
    Coalesce(Vec<ExecExpr>),
    /// A correlated subquery, bound to the statement it runs in: it reads
    /// in the statement's transaction, with its session's temporary tables,
    /// variables and parameters. Run for each row; the reads are awaited.
    Correlated {
        test: SubqueryTest,
        query: Box<ResolvedSelect>,
        env: Arc<super::engine::StatementEnv>,
    },
    /// The root of an expression that waits while it is evaluated (it has
    /// a correlated subquery, or calls `SLEEP`). Operators evaluate their
    /// expressions with [`eval`], which awaits these and evaluates any
    /// other synchronously. Placed when the executor tree is built.
    Awaits(Box<ExecExpr>),
}

/// What a [`ExecExpr::Correlated`] subquery yields.
#[derive(Debug, Clone)]
pub enum SubqueryTest {
    /// Its one value (NULL if it has no rows).
    Scalar,
    /// Whether it has rows.
    Exists { negated: bool },
    /// Whether `expr` is among its values.
    In { expr: Box<ExecExpr>, negated: bool },
}

impl ExecExpr {
    /// Compile a [`ResolvedExpr`] into a thin [`ExecExpr`].
    pub fn compile(expr: &ResolvedExpr) -> Self {
        match expr {
            ResolvedExpr::Column(col) => ExecExpr::Column(col.index),
            ResolvedExpr::Literal(Literal::Placeholder(idx)) => ExecExpr::Param(*idx),
            ResolvedExpr::Literal(lit) => ExecExpr::Literal(Datum::from_literal(lit)),
            ResolvedExpr::UserVariable { name } => ExecExpr::UserVariable(name.to_lowercase()),

            ResolvedExpr::BinaryOp {
                left,
                op: BinaryOp::Assign,
                right,
                ..
            } => {
                let name = match left.as_ref() {
                    ResolvedExpr::UserVariable { name } => name.to_lowercase(),
                    _ => String::new(),
                };
                ExecExpr::Assign {
                    name,
                    expr: Box::new(Self::compile(right)),
                }
            }

            ResolvedExpr::BinaryOp {
                op: BinaryOp::And, ..
            } => {
                let mut terms = Vec::new();
                collect_and_terms(expr, &mut terms);
                ExecExpr::And(terms)
            }

            ResolvedExpr::BinaryOp {
                op: BinaryOp::Or, ..
            } => {
                let mut terms = Vec::new();
                collect_or_terms(expr, &mut terms);
                ExecExpr::Or(terms)
            }

            ResolvedExpr::BinaryOp {
                left, op, right, ..
            } => ExecExpr::BinaryOp {
                left: Box::new(Self::compile(left)),
                op: *op,
                right: Box::new(Self::compile(right)),
            },

            ResolvedExpr::UnaryOp { op, expr, .. } => ExecExpr::UnaryOp {
                op: *op,
                expr: Box::new(Self::compile(expr)),
            },

            ResolvedExpr::IsNull { expr, negated } => ExecExpr::IsNull {
                expr: Box::new(Self::compile(expr)),
                negated: *negated,
            },

            ResolvedExpr::BooleanTest { expr, test } => ExecExpr::BooleanTest {
                expr: Box::new(Self::compile(expr)),
                test: *test,
            },

            ResolvedExpr::Between {
                expr,
                low,
                high,
                negated,
            } => ExecExpr::Between {
                expr: Box::new(Self::compile(expr)),
                low: Box::new(Self::compile(low)),
                high: Box::new(Self::compile(high)),
                negated: *negated,
            },

            ResolvedExpr::InList {
                expr,
                list,
                negated,
            } => {
                let lhs_is_float = matches!(expr.data_type(), DataType::Float | DataType::Double);
                let compiled_lhs = Box::new(Self::compile(expr));

                // Fast path 1: every list item folds to a compile-time constant.
                let mut const_vals = Vec::with_capacity(list.len());
                let mut all_const = true;
                for item in list {
                    if let Some(d) = try_fold_const(item) {
                        const_vals.push(d);
                    } else {
                        all_const = false;
                        break;
                    }
                }
                if all_const {
                    return ExecExpr::InPrepared {
                        expr: compiled_lhs,
                        set: Arc::new(PreparedInSet::from_datums(&const_vals, lhs_is_float)),
                        negated: *negated,
                    };
                }

                // Fast path 2: row-independent items (e.g. `?` params) -> bind once per execution.
                let compiled_items: Vec<ExecExpr> = list.iter().map(Self::compile).collect();
                if compiled_items.iter().all(is_row_independent) {
                    ExecExpr::InParameterized {
                        expr: compiled_lhs,
                        items: compiled_items,
                        negated: *negated,
                        lhs_is_float,
                    }
                } else {
                    ExecExpr::InDynamic {
                        expr: compiled_lhs,
                        list: compiled_items,
                        negated: *negated,
                    }
                }
            }

            ResolvedExpr::Cast {
                expr, target_type, ..
            } => ExecExpr::Cast {
                expr: Box::new(Self::compile(expr)),
                target_type: target_type.clone(),
            },

            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => ExecExpr::Case {
                operand: operand.as_ref().map(|e| Box::new(Self::compile(e))),
                conditions: conditions.iter().map(Self::compile).collect(),
                results: results.iter().map(Self::compile).collect(),
                else_result: else_result.as_ref().map(|e| Box::new(Self::compile(e))),
            },

            ResolvedExpr::Function { name, args, .. } => {
                let name_upper = name.to_uppercase();
                if (name_upper == "COALESCE" && !args.is_empty())
                    || (name_upper == "IFNULL" && args.len() == 2)
                {
                    return ExecExpr::Coalesce(args.iter().map(Self::compile).collect());
                }
                if name_upper == "IF" && args.len() == 3 {
                    return ExecExpr::If {
                        cond: Box::new(Self::compile(&args[0])),
                        then_expr: Box::new(Self::compile(&args[1])),
                        else_expr: Box::new(Self::compile(&args[2])),
                    };
                }
                if name_upper == "REGEXP" && args.len() == 2 {
                    if let Some(pat_datum) = try_fold_const(&args[1]) {
                        if pat_datum.is_null() {
                            return ExecExpr::Regex {
                                expr: Box::new(Self::compile(&args[0])),
                                compiled: None,
                            };
                        }
                        let pattern = pat_datum.to_display_string();
                        let compiled = regex::Regex::new(&pattern).ok().map(Arc::new);
                        return ExecExpr::Regex {
                            expr: Box::new(Self::compile(&args[0])),
                            compiled,
                        };
                    }
                }
                ExecExpr::Function {
                    name: name.clone(),
                    name_upper,
                    args: args.iter().map(Self::compile).collect(),
                }
            }

            ResolvedExpr::ScalarSubquery { query, .. } => ExecExpr::ScalarSubquery {
                query: query.clone(),
            },

            ResolvedExpr::InSubquery {
                expr,
                query,
                negated,
            } => ExecExpr::InSubquery {
                lhs_is_float: matches!(expr.data_type(), DataType::Float | DataType::Double),
                expr: Box::new(Self::compile(expr)),
                query: query.clone(),
                negated: *negated,
            },

            ResolvedExpr::ExistsSubquery { query, negated } => ExecExpr::ExistsSubquery {
                query: query.clone(),
                negated: *negated,
            },

            ResolvedExpr::WindowFunction { .. } => ExecExpr::WindowFunction,
        }
    }

    /// Compile and wrap in an `Arc`.
    pub fn compile_arc(expr: &ResolvedExpr) -> Arc<Self> {
        Arc::new(Self::compile(expr))
    }

    /// True if this expression tree contains any subquery node.
    pub fn contains_subquery(&self) -> bool {
        match self {
            ExecExpr::ScalarSubquery { .. }
            | ExecExpr::InSubquery { .. }
            | ExecExpr::ExistsSubquery { .. } => true,
            ExecExpr::And(v)
            | ExecExpr::Or(v)
            | ExecExpr::Coalesce(v)
            | ExecExpr::Function { args: v, .. } => v.iter().any(Self::contains_subquery),
            // Bound already: nothing left to materialize
            ExecExpr::Correlated { .. } => false,
            ExecExpr::Awaits(expr) => expr.contains_subquery(),
            ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::Regex { expr, .. }
            | ExecExpr::Cast { expr, .. } => expr.contains_subquery(),
            ExecExpr::BinaryOp { left, right, .. } => {
                left.contains_subquery() || right.contains_subquery()
            }
            ExecExpr::Between {
                expr, low, high, ..
            } => expr.contains_subquery() || low.contains_subquery() || high.contains_subquery(),
            ExecExpr::InParameterized { expr, items, .. } => {
                expr.contains_subquery() || items.iter().any(Self::contains_subquery)
            }
            ExecExpr::InDynamic { expr, list, .. } => {
                expr.contains_subquery() || list.iter().any(Self::contains_subquery)
            }
            ExecExpr::If {
                cond,
                then_expr,
                else_expr,
            } => {
                cond.contains_subquery()
                    || then_expr.contains_subquery()
                    || else_expr.contains_subquery()
            }
            ExecExpr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                operand.as_ref().is_some_and(|e| e.contains_subquery())
                    || conditions.iter().any(Self::contains_subquery)
                    || results.iter().any(Self::contains_subquery)
                    || else_result.as_ref().is_some_and(|e| e.contains_subquery())
            }
            ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::Column(_)
            | ExecExpr::UserVariable(_)
            | ExecExpr::WindowFunction => false,
        }
    }

    /// True if evaluating this expression may wait: it has a subquery that
    /// depends on the row (a correlated one, bound or not yet bound), or
    /// calls `SLEEP`. Such an expression is evaluated by awaiting it.
    pub fn contains_awaiting(&self) -> bool {
        match self {
            ExecExpr::Correlated { .. } | ExecExpr::Awaits(_) => true,
            ExecExpr::ScalarSubquery { query } | ExecExpr::ExistsSubquery { query, .. } => {
                select_has_outer_refs(query)
            }
            ExecExpr::InSubquery { expr, query, .. } => {
                expr.contains_awaiting() || select_has_outer_refs(query)
            }
            ExecExpr::Function {
                name_upper, args, ..
            } => {
                matches!(name_upper.as_str(), "SLEEP" | "GET_LOCK")
                    || args.iter().any(Self::contains_awaiting)
            }
            ExecExpr::And(v) | ExecExpr::Or(v) | ExecExpr::Coalesce(v) => {
                v.iter().any(Self::contains_awaiting)
            }
            ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::Regex { expr, .. }
            | ExecExpr::Cast { expr, .. } => expr.contains_awaiting(),
            ExecExpr::BinaryOp { left, right, .. } => {
                left.contains_awaiting() || right.contains_awaiting()
            }
            ExecExpr::Between {
                expr, low, high, ..
            } => expr.contains_awaiting() || low.contains_awaiting() || high.contains_awaiting(),
            ExecExpr::InParameterized {
                expr, items: list, ..
            }
            | ExecExpr::InDynamic { expr, list, .. } => {
                expr.contains_awaiting() || list.iter().any(Self::contains_awaiting)
            }
            ExecExpr::If {
                cond,
                then_expr,
                else_expr,
            } => {
                cond.contains_awaiting()
                    || then_expr.contains_awaiting()
                    || else_expr.contains_awaiting()
            }
            ExecExpr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                operand.as_ref().is_some_and(|e| e.contains_awaiting())
                    || conditions.iter().any(Self::contains_awaiting)
                    || results.iter().any(Self::contains_awaiting)
                    || else_result.as_ref().is_some_and(|e| e.contains_awaiting())
            }
            ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::Column(_)
            | ExecExpr::UserVariable(_)
            | ExecExpr::WindowFunction => false,
        }
    }

    /// This expression, marked [`ExecExpr::Awaits`] if evaluating it may
    /// wait.
    pub fn marked_if_awaiting(self: &Arc<Self>) -> Arc<Self> {
        if !matches!(**self, ExecExpr::Awaits(_)) && self.contains_awaiting() {
            Arc::new(ExecExpr::Awaits(Box::new((**self).clone())))
        } else {
            Arc::clone(self)
        }
    }

    /// True if this expression tree contains any [`ExecExpr::InParameterized`] node.
    pub fn contains_param_in(&self) -> bool {
        match self {
            ExecExpr::InParameterized { .. } => true,
            ExecExpr::And(v)
            | ExecExpr::Or(v)
            | ExecExpr::Coalesce(v)
            | ExecExpr::Function { args: v, .. } => v.iter().any(Self::contains_param_in),
            ExecExpr::Correlated { test, .. } => match test {
                SubqueryTest::In { expr, .. } => expr.contains_param_in(),
                SubqueryTest::Scalar | SubqueryTest::Exists { .. } => false,
            },
            ExecExpr::Awaits(expr) => expr.contains_param_in(),
            ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::InSubquery { expr, .. }
            | ExecExpr::Regex { expr, .. }
            | ExecExpr::Cast { expr, .. } => expr.contains_param_in(),
            ExecExpr::BinaryOp { left, right, .. } => {
                left.contains_param_in() || right.contains_param_in()
            }
            ExecExpr::Between {
                expr, low, high, ..
            } => expr.contains_param_in() || low.contains_param_in() || high.contains_param_in(),
            ExecExpr::InDynamic { expr, list, .. } => {
                expr.contains_param_in() || list.iter().any(Self::contains_param_in)
            }
            ExecExpr::If {
                cond,
                then_expr,
                else_expr,
            } => {
                cond.contains_param_in()
                    || then_expr.contains_param_in()
                    || else_expr.contains_param_in()
            }
            ExecExpr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                operand.as_ref().is_some_and(|e| e.contains_param_in())
                    || conditions.iter().any(Self::contains_param_in)
                    || results.iter().any(Self::contains_param_in)
                    || else_result.as_ref().is_some_and(|e| e.contains_param_in())
            }
            ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::Column(_)
            | ExecExpr::UserVariable(_)
            | ExecExpr::ScalarSubquery { .. }
            | ExecExpr::ExistsSubquery { .. }
            | ExecExpr::WindowFunction => false,
        }
    }

    /// Collect every row column index referenced by this expression (including
    /// outer-scope column references inside correlated subqueries).
    pub fn collect_columns(&self, out: &mut std::collections::BTreeSet<usize>) {
        match self {
            ExecExpr::Column(idx) => {
                out.insert(*idx);
            }
            ExecExpr::And(v)
            | ExecExpr::Or(v)
            | ExecExpr::Coalesce(v)
            | ExecExpr::Function { args: v, .. } => {
                for e in v {
                    e.collect_columns(out);
                }
            }
            ExecExpr::Correlated { test, query, .. } => {
                if let SubqueryTest::In { expr, .. } = test {
                    expr.collect_columns(out);
                }
                collect_outer_refs_in_select(query, out);
            }
            ExecExpr::Awaits(expr) => expr.collect_columns(out),
            ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::Regex { expr, .. }
            | ExecExpr::Cast { expr, .. } => expr.collect_columns(out),
            ExecExpr::BinaryOp { left, right, .. } => {
                left.collect_columns(out);
                right.collect_columns(out);
            }
            ExecExpr::Between {
                expr, low, high, ..
            } => {
                expr.collect_columns(out);
                low.collect_columns(out);
                high.collect_columns(out);
            }
            ExecExpr::InParameterized { expr, items, .. } => {
                expr.collect_columns(out);
                for i in items {
                    i.collect_columns(out);
                }
            }
            ExecExpr::InDynamic { expr, list, .. } => {
                expr.collect_columns(out);
                for i in list {
                    i.collect_columns(out);
                }
            }
            ExecExpr::If {
                cond,
                then_expr,
                else_expr,
            } => {
                cond.collect_columns(out);
                then_expr.collect_columns(out);
                else_expr.collect_columns(out);
            }
            ExecExpr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                if let Some(op) = operand {
                    op.collect_columns(out);
                }
                for c in conditions {
                    c.collect_columns(out);
                }
                for r in results {
                    r.collect_columns(out);
                }
                if let Some(el) = else_result {
                    el.collect_columns(out);
                }
            }
            ExecExpr::ScalarSubquery { query } | ExecExpr::ExistsSubquery { query, .. } => {
                collect_outer_refs_in_select(query, out);
            }
            ExecExpr::InSubquery { expr, query, .. } => {
                expr.collect_columns(out);
                collect_outer_refs_in_select(query, out);
            }
            ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::UserVariable(_)
            | ExecExpr::WindowFunction => {}
        }
    }

    /// Bind all [`ExecExpr::InParameterized`] nodes using `params` once per execution.
    pub fn bind_param_in(
        &self,
        params: &[Datum],
        vars: &UserVariables,
    ) -> ExecutorResult<ExecExpr> {
        let empty_row = Row::empty();
        let ctx = EvalCtx::new(&empty_row, params, vars);
        self.bind_param_in_ctx(&ctx)
    }

    fn bind_param_in_ctx(&self, ctx: &EvalCtx<'_>) -> ExecutorResult<ExecExpr> {
        match self {
            ExecExpr::InParameterized {
                expr,
                items,
                negated,
                lhs_is_float,
            } => {
                let bound_lhs = Box::new(expr.bind_param_in_ctx(ctx)?);
                let mut vals = Vec::with_capacity(items.len());
                for item in items {
                    vals.push(evaluate(item, ctx)?);
                }
                Ok(ExecExpr::InPrepared {
                    expr: bound_lhs,
                    set: Arc::new(PreparedInSet::from_datums(&vals, *lhs_is_float)),
                    negated: *negated,
                })
            }
            ExecExpr::And(terms) => Ok(ExecExpr::And(
                terms
                    .iter()
                    .map(|t| t.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
            )),
            ExecExpr::Or(terms) => Ok(ExecExpr::Or(
                terms
                    .iter()
                    .map(|t| t.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
            )),
            ExecExpr::Assign { name, expr } => Ok(ExecExpr::Assign {
                name: name.clone(),
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
            }),
            ExecExpr::BinaryOp { left, op, right } => Ok(ExecExpr::BinaryOp {
                left: Box::new(left.bind_param_in_ctx(ctx)?),
                op: *op,
                right: Box::new(right.bind_param_in_ctx(ctx)?),
            }),
            ExecExpr::UnaryOp { op, expr } => Ok(ExecExpr::UnaryOp {
                op: *op,
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
            }),
            ExecExpr::IsNull { expr, negated } => Ok(ExecExpr::IsNull {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                negated: *negated,
            }),
            ExecExpr::BooleanTest { expr, test } => Ok(ExecExpr::BooleanTest {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                test: *test,
            }),
            ExecExpr::Between {
                expr,
                low,
                high,
                negated,
            } => Ok(ExecExpr::Between {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                low: Box::new(low.bind_param_in_ctx(ctx)?),
                high: Box::new(high.bind_param_in_ctx(ctx)?),
                negated: *negated,
            }),
            ExecExpr::InPrepared { expr, set, negated } => Ok(ExecExpr::InPrepared {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                set: Arc::clone(set),
                negated: *negated,
            }),
            ExecExpr::InDynamic {
                expr,
                list,
                negated,
            } => Ok(ExecExpr::InDynamic {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                list: list
                    .iter()
                    .map(|i| i.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
                negated: *negated,
            }),
            ExecExpr::Regex { expr, compiled } => Ok(ExecExpr::Regex {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                compiled: compiled.clone(),
            }),
            ExecExpr::If {
                cond,
                then_expr,
                else_expr,
            } => Ok(ExecExpr::If {
                cond: Box::new(cond.bind_param_in_ctx(ctx)?),
                then_expr: Box::new(then_expr.bind_param_in_ctx(ctx)?),
                else_expr: Box::new(else_expr.bind_param_in_ctx(ctx)?),
            }),
            ExecExpr::Cast { expr, target_type } => Ok(ExecExpr::Cast {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                target_type: target_type.clone(),
            }),
            ExecExpr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => Ok(ExecExpr::Case {
                operand: operand
                    .as_ref()
                    .map(|e| e.bind_param_in_ctx(ctx).map(Box::new))
                    .transpose()?,
                conditions: conditions
                    .iter()
                    .map(|c| c.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
                results: results
                    .iter()
                    .map(|r| r.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
                else_result: else_result
                    .as_ref()
                    .map(|e| e.bind_param_in_ctx(ctx).map(Box::new))
                    .transpose()?,
            }),
            ExecExpr::Function {
                name,
                name_upper,
                args,
            } => Ok(ExecExpr::Function {
                name: name.clone(),
                name_upper: name_upper.clone(),
                args: args
                    .iter()
                    .map(|a| a.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
            }),
            ExecExpr::Coalesce(args) => Ok(ExecExpr::Coalesce(
                args.iter()
                    .map(|a| a.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
            )),
            ExecExpr::Correlated { test, query, env } => Ok(ExecExpr::Correlated {
                test: match test {
                    SubqueryTest::In { expr, negated } => SubqueryTest::In {
                        expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                        negated: *negated,
                    },
                    other => other.clone(),
                },
                query: query.clone(),
                env: Arc::clone(env),
            }),
            ExecExpr::Awaits(expr) => Ok(ExecExpr::Awaits(Box::new(expr.bind_param_in_ctx(ctx)?))),
            ExecExpr::InSubquery {
                expr,
                query,
                negated,
                lhs_is_float,
            } => Ok(ExecExpr::InSubquery {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                query: query.clone(),
                negated: *negated,
                lhs_is_float: *lhs_is_float,
            }),
            other => Ok(other.clone()),
        }
    }
}

/// Iteratively collect column indices referenced by a `ResolvedExpr` into `out`.
///
/// When `outer_only` is `false`, collects normal column references (`!is_outer_ref`)
/// and recurses into subqueries with `outer_only = true` to capture correlated
/// outer-scope references.
pub(crate) fn collect_resolved_expr_columns(
    expr: &ResolvedExpr,
    out: &mut std::collections::BTreeSet<usize>,
) {
    collect_resolved_expr_columns_inner(expr, false, out);
}

fn collect_resolved_expr_columns_inner(
    root: &ResolvedExpr,
    outer_only: bool,
    out: &mut std::collections::BTreeSet<usize>,
) {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            ResolvedExpr::Column(col) => {
                if col.is_outer_ref == outer_only {
                    out.insert(col.index);
                }
            }
            ResolvedExpr::BinaryOp { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
            ResolvedExpr::UnaryOp { expr: inner, .. }
            | ResolvedExpr::IsNull { expr: inner, .. }
            | ResolvedExpr::BooleanTest { expr: inner, .. }
            | ResolvedExpr::Cast { expr: inner, .. } => {
                stack.push(inner);
            }
            ResolvedExpr::Between {
                expr: inner,
                low,
                high,
                ..
            } => {
                stack.push(high);
                stack.push(low);
                stack.push(inner);
            }
            ResolvedExpr::InList {
                expr: inner, list, ..
            } => {
                for item in list {
                    stack.push(item);
                }
                stack.push(inner);
            }
            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                if let Some(el) = else_result {
                    stack.push(el);
                }
                for r in results {
                    stack.push(r);
                }
                for c in conditions {
                    stack.push(c);
                }
                if let Some(op) = operand {
                    stack.push(op);
                }
            }
            ResolvedExpr::Function { args, .. } => {
                for a in args {
                    stack.push(a);
                }
            }
            ResolvedExpr::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for a in args {
                    stack.push(a);
                }
                for p in partition_by {
                    stack.push(p);
                }
                for (o, _) in order_by {
                    stack.push(o);
                }
            }
            ResolvedExpr::ScalarSubquery { query, .. }
            | ResolvedExpr::ExistsSubquery { query, .. } => {
                collect_outer_refs_in_select(query, out);
            }
            ResolvedExpr::InSubquery {
                expr: inner, query, ..
            } => {
                stack.push(inner);
                collect_outer_refs_in_select(query, out);
            }
            ResolvedExpr::Literal(_) | ResolvedExpr::UserVariable { .. } => {}
        }
    }
}

/// Whether `select` uses a column of a query around it: a correlated
/// subquery, run again for each row of the outer query.
pub(crate) fn select_has_outer_refs(select: &ResolvedSelect) -> bool {
    let mut refs = std::collections::BTreeSet::new();
    collect_outer_refs_in_select(select, &mut refs);
    !refs.is_empty()
}

fn collect_outer_refs_in_select(
    select: &ResolvedSelect,
    out: &mut std::collections::BTreeSet<usize>,
) {
    for item in &select.columns {
        if let crate::planner::logical::ResolvedSelectItem::Expr { expr, .. } = item {
            collect_resolved_expr_columns_inner(expr, true, out);
        }
    }
    for tbl in &select.from {
        if let Some(ref inner) = tbl.inner_query {
            collect_outer_refs_in_select(inner, out);
        }
    }
    for join in &select.joins {
        if let Some(ref inner) = join.table.inner_query {
            collect_outer_refs_in_select(inner, out);
        }
        if let Some(ref cond) = join.condition {
            collect_resolved_expr_columns_inner(cond, true, out);
        }
    }
    if let Some(ref f) = select.filter {
        collect_resolved_expr_columns_inner(f, true, out);
    }
    for g in &select.group_by {
        collect_resolved_expr_columns_inner(g, true, out);
    }
    if let Some(ref h) = select.having {
        collect_resolved_expr_columns_inner(h, true, out);
    }
    for o in &select.order_by {
        collect_resolved_expr_columns_inner(&o.expr, true, out);
    }
}

/// Iteratively flatten a tree of `BinaryOp::And` into left-to-right terms.
fn collect_and_terms(expr: &ResolvedExpr, out: &mut Vec<ExecExpr>) {
    let mut stack = vec![expr];
    while let Some(cur) = stack.pop() {
        if let ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } = cur
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(ExecExpr::compile(cur));
        }
    }
}

/// Iteratively flatten a tree of `BinaryOp::Or` into left-to-right terms.
fn collect_or_terms(expr: &ResolvedExpr, out: &mut Vec<ExecExpr>) {
    let mut stack = vec![expr];
    while let Some(cur) = stack.pop() {
        if let ResolvedExpr::BinaryOp {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } = cur
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(ExecExpr::compile(cur));
        }
    }
}

/// Fold a constant literal (or unary `+`/`-` applied to a constant literal) at compile time.
fn try_fold_const(expr: &ResolvedExpr) -> Option<Datum> {
    match expr {
        ResolvedExpr::Literal(Literal::Placeholder(_)) => None,
        ResolvedExpr::Literal(lit) => Some(Datum::from_literal(lit)),
        ResolvedExpr::UnaryOp {
            op: UnaryOp::Plus,
            expr: inner,
            ..
        } => try_fold_const(inner),
        ResolvedExpr::UnaryOp {
            op: UnaryOp::Neg,
            expr: inner,
            ..
        } => {
            let val = try_fold_const(inner)?;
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

/// Conservative check: true iff `expr` is pure and independent of the current row
/// (depends only on constants and `?` parameters).
fn is_row_independent(expr: &ExecExpr) -> bool {
    match expr {
        ExecExpr::Literal(_) | ExecExpr::Param(_) => true,
        ExecExpr::UnaryOp { expr, .. }
        | ExecExpr::IsNull { expr, .. }
        | ExecExpr::BooleanTest { expr, .. }
        | ExecExpr::Cast { expr, .. } => is_row_independent(expr),
        ExecExpr::BinaryOp { left, right, .. } => {
            is_row_independent(left) && is_row_independent(right)
        }
        ExecExpr::And(v) | ExecExpr::Or(v) => v.iter().all(is_row_independent),
        ExecExpr::Between {
            expr, low, high, ..
        } => is_row_independent(expr) && is_row_independent(low) && is_row_independent(high),
        _ => false,
    }
}

/// Evaluate a compiled [`ExecExpr`] against an [`EvalCtx`].
pub fn evaluate(expr: &ExecExpr, ctx: &EvalCtx<'_>) -> ExecutorResult<Datum> {
    match expr {
        ExecExpr::Literal(d) => Ok(d.clone()),

        ExecExpr::Param(idx) => ctx.params.get(*idx).cloned().ok_or_else(|| {
            ExecutorError::Internal(format!(
                "Missing parameter for placeholder index {} (got {} params)",
                idx,
                ctx.params.len()
            ))
        }),

        ExecExpr::Column(idx) => Ok(ctx.row.get(*idx)?.clone()),

        ExecExpr::UserVariable(name) => {
            Ok(ctx.vars.read().get(name).cloned().unwrap_or(Datum::Null))
        }

        ExecExpr::Assign { name, expr } => {
            let rval = evaluate(expr, ctx)?;
            if !name.is_empty() {
                ctx.vars.write().insert(name.clone(), rval.clone());
            }
            Ok(rval)
        }

        ExecExpr::And(terms) => {
            let mut saw_null = false;
            for term in terms {
                let val = evaluate(term, ctx)?;
                match val.as_bool() {
                    Some(false) => return Ok(Datum::Bool(false)),
                    Some(true) => {}
                    None => saw_null = true,
                }
            }
            Ok(if saw_null {
                Datum::Null
            } else {
                Datum::Bool(true)
            })
        }

        ExecExpr::Or(terms) => {
            let mut saw_null = false;
            for term in terms {
                let val = evaluate(term, ctx)?;
                match val.as_bool() {
                    Some(true) => return Ok(Datum::Bool(true)),
                    Some(false) => {}
                    None => saw_null = true,
                }
            }
            Ok(if saw_null {
                Datum::Null
            } else {
                Datum::Bool(false)
            })
        }

        ExecExpr::BinaryOp { left, op, right } => {
            let lval = evaluate(left, ctx)?;
            let rval = evaluate(right, ctx)?;
            eval_binary_op_with_flags(op, &lval, &rval, ctx.strict)
        }

        ExecExpr::UnaryOp { op, expr } => {
            let val = evaluate(expr, ctx)?;
            let result = eval_unary_op(op, &val);
            if result.is_err() && matches!(op, UnaryOp::Neg) {
                let is_column = matches!(expr.as_ref(), ExecExpr::Column(_));
                if !is_column {
                    match &val {
                        Datum::UnsignedInt(u) => {
                            return Ok(Datum::Decimal {
                                value: -(*u as i128),
                                scale: 0,
                            });
                        }
                        Datum::Int(i) => {
                            return Ok(Datum::Decimal {
                                value: -(*i as i128),
                                scale: 0,
                            });
                        }
                        _ => {}
                    }
                }
            }
            result
        }

        ExecExpr::IsNull { expr, negated } => {
            let val = evaluate(expr, ctx)?;
            let is_null = val.is_null();
            Ok(Datum::Bool(if *negated { !is_null } else { is_null }))
        }

        ExecExpr::BooleanTest { expr, test } => {
            let val = evaluate(expr, ctx)?;
            let result = match test {
                BooleanTestType::IsTrue => val.as_bool() == Some(true),
                BooleanTestType::IsNotTrue => val.as_bool() != Some(true),
                BooleanTestType::IsFalse => val.as_bool() == Some(false),
                BooleanTestType::IsNotFalse => val.as_bool() != Some(false),
                BooleanTestType::IsUnknown => val.is_null(),
                BooleanTestType::IsNotUnknown => !val.is_null(),
            };
            Ok(Datum::Bool(result))
        }

        ExecExpr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let val = evaluate(expr, ctx)?;
            let low_val = evaluate(low, ctx)?;
            let high_val = evaluate(high, ctx)?;
            if val.is_null() || low_val.is_null() || high_val.is_null() {
                return Ok(Datum::Null);
            }
            let in_range = val.sql_cmp(&low_val, CollationId::Binary).is_ge()
                && val.sql_cmp(&high_val, CollationId::Binary).is_le();
            Ok(Datum::Bool(if *negated { !in_range } else { in_range }))
        }

        ExecExpr::InPrepared { expr, set, negated } => {
            let val = evaluate(expr, ctx)?;
            Ok(set.eval(&val, *negated))
        }

        ExecExpr::InParameterized {
            expr,
            items,
            negated,
            ..
        }
        | ExecExpr::InDynamic {
            expr,
            list: items,
            negated,
        } => {
            if items.is_empty() {
                return Ok(Datum::Bool(*negated));
            }
            let val = evaluate(expr, ctx)?;
            if val.is_null() {
                return Ok(Datum::Null);
            }
            let mut found = false;
            let mut has_null = false;
            for item in items {
                let item_val = evaluate(item, ctx)?;
                if item_val.is_null() {
                    has_null = true;
                    continue;
                }
                if val.sql_eq(&item_val, CollationId::Binary) {
                    found = true;
                    break;
                }
            }
            if !found && has_null {
                Ok(Datum::Null)
            } else {
                Ok(Datum::Bool(if *negated { !found } else { found }))
            }
        }

        ExecExpr::Regex { expr, compiled } => {
            let val = evaluate(expr, ctx)?;
            if val.is_null() {
                return Ok(Datum::Null);
            }
            match compiled {
                Some(re) => {
                    let matched = match &val {
                        Datum::String(s) => re.is_match(s),
                        other => re.is_match(&other.to_display_string()),
                    };
                    Ok(Datum::Bool(matched))
                }
                None => Ok(Datum::Null),
            }
        }

        ExecExpr::If {
            cond,
            then_expr,
            else_expr,
        } => {
            let cond_val = evaluate(cond, ctx)?;
            if cond_val.as_bool().unwrap_or(false) {
                evaluate(then_expr, ctx)
            } else {
                evaluate(else_expr, ctx)
            }
        }

        ExecExpr::Cast { expr, target_type } => {
            let val = evaluate(expr, ctx)?;
            eval_cast(&val, target_type)
        }

        ExecExpr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            if let Some(op) = operand {
                let op_val = evaluate(op, ctx)?;
                for (cond, result) in conditions.iter().zip(results.iter()) {
                    let cond_val = evaluate(cond, ctx)?;
                    if !op_val.is_null() && !cond_val.is_null() && op_val == cond_val {
                        return evaluate(result, ctx);
                    }
                }
            } else {
                for (cond, result) in conditions.iter().zip(results.iter()) {
                    let cond_val = evaluate(cond, ctx)?;
                    if cond_val.as_bool() == Some(true) {
                        return evaluate(result, ctx);
                    }
                }
            }
            match else_result {
                Some(e) => evaluate(e, ctx),
                None => Ok(Datum::Null),
            }
        }

        ExecExpr::Function {
            name,
            name_upper,
            args,
        } => {
            let mut arg_vals = Vec::with_capacity(args.len());
            for a in args {
                arg_vals.push(evaluate(a, ctx)?);
            }
            eval_function_upper(name, name_upper, &arg_vals, Some(ctx.vars))
        }

        ExecExpr::Coalesce(args) => {
            for arg in args {
                let val = evaluate(arg, ctx)?;
                if !val.is_null() {
                    return Ok(val);
                }
            }
            Ok(Datum::Null)
        }

        // Materialized, or bound and marked, when the executor is built
        ExecExpr::ScalarSubquery { .. }
        | ExecExpr::InSubquery { .. }
        | ExecExpr::ExistsSubquery { .. }
        | ExecExpr::Correlated { .. }
        | ExecExpr::Awaits(_) => Err(ExecutorError::Internal(
            "an expression that waits was evaluated without awaiting it".to_string(),
        )),

        ExecExpr::WindowFunction => Err(ExecutorError::Internal(
            "WindowFunction must be pre-computed by Window executor".to_string(),
        )),
    }
}

/// Evaluate an operator's expression (`eval!(expr, &ctx)`, in an async
/// function): synchronously, unless it is marked [`ExecExpr::Awaits`], when
/// what it waits for is awaited. A macro, so that the synchronous path is a
/// plain call, with no future around it.
macro_rules! eval {
    ($expr:expr, $ctx:expr) => {{
        let expr: &$crate::executor::exec_expr::ExecExpr = $expr;
        match expr {
            $crate::executor::exec_expr::ExecExpr::Awaits(inner) => {
                $crate::executor::exec_expr::evaluate_awaiting(inner, $ctx).await
            }
            _ => $crate::executor::exec_expr::evaluate(expr, $ctx),
        }
    }};
}
pub(crate) use eval;

type EvalFuture<'a> = Pin<Box<dyn Future<Output = ExecutorResult<Datum>> + Send + 'a>>;

/// Evaluate a part of an expression that waits: awaiting it if it may wait,
/// synchronously otherwise.
async fn eval_part(expr: &ExecExpr, ctx: &EvalCtx<'_>) -> ExecutorResult<Datum> {
    if expr.contains_awaiting() {
        evaluate_awaiting(expr, ctx).await
    } else {
        evaluate(expr, ctx)
    }
}

/// [`evaluate`] for an expression that may wait (operators reach it through
/// [`eval!`]). Each node evaluates its
/// parts as [`evaluate`] does, in the same order and as lazily, then
/// combines their values in the same way: the node is rebuilt with its
/// parts' values as literals and handed to [`evaluate`].
pub fn evaluate_awaiting<'a>(expr: &'a ExecExpr, ctx: &'a EvalCtx<'_>) -> EvalFuture<'a> {
    Box::pin(async move {
        let lit = |d: Datum| Box::new(ExecExpr::Literal(d));
        match expr {
            ExecExpr::Awaits(inner) => eval_part(inner, ctx).await,

            ExecExpr::Correlated { test, query, env } => match test {
                SubqueryTest::Scalar => env.scalar(query, ctx.row).await,
                SubqueryTest::Exists { negated } => {
                    let exists = env.exists(query, ctx.row).await?;
                    Ok(Datum::Bool(exists != *negated))
                }
                SubqueryTest::In { expr, negated } => {
                    let left = eval_part(expr, ctx).await?;
                    if left.is_null() {
                        return Ok(Datum::Null);
                    }
                    let values = env.values(query, ctx.row).await?;
                    Ok(in_values(&left, &values, *negated))
                }
            },

            ExecExpr::Function {
                name,
                name_upper,
                args,
            } => {
                let mut arg_vals = Vec::with_capacity(args.len());
                for a in args {
                    arg_vals.push(eval_part(a, ctx).await?);
                }
                if name_upper == "SLEEP" {
                    let duration = sleep_duration(&arg_vals)?;
                    let interrupted = super::cancel::sleep(duration).await;
                    return Ok(Datum::Int(i64::from(interrupted)));
                }
                if name_upper == "GET_LOCK" {
                    return super::user_lock::get_lock(&arg_vals).await;
                }
                eval_function_upper(name, name_upper, &arg_vals, Some(ctx.vars))
            }

            ExecExpr::Assign { name, expr } => {
                let rval = eval_part(expr, ctx).await?;
                evaluate(
                    &ExecExpr::Assign {
                        name: name.clone(),
                        expr: lit(rval),
                    },
                    ctx,
                )
            }

            ExecExpr::And(terms) => {
                let mut saw_null = false;
                for term in terms {
                    match eval_part(term, ctx).await?.as_bool() {
                        Some(false) => return Ok(Datum::Bool(false)),
                        Some(true) => {}
                        None => saw_null = true,
                    }
                }
                Ok(if saw_null {
                    Datum::Null
                } else {
                    Datum::Bool(true)
                })
            }

            ExecExpr::Or(terms) => {
                let mut saw_null = false;
                for term in terms {
                    match eval_part(term, ctx).await?.as_bool() {
                        Some(true) => return Ok(Datum::Bool(true)),
                        Some(false) => {}
                        None => saw_null = true,
                    }
                }
                Ok(if saw_null {
                    Datum::Null
                } else {
                    Datum::Bool(false)
                })
            }

            ExecExpr::Coalesce(args) => {
                for arg in args {
                    let val = eval_part(arg, ctx).await?;
                    if !val.is_null() {
                        return Ok(val);
                    }
                }
                Ok(Datum::Null)
            }

            ExecExpr::If {
                cond,
                then_expr,
                else_expr,
            } => {
                if eval_part(cond, ctx).await?.as_bool().unwrap_or(false) {
                    eval_part(then_expr, ctx).await
                } else {
                    eval_part(else_expr, ctx).await
                }
            }

            ExecExpr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                if let Some(op) = operand {
                    let op_val = eval_part(op, ctx).await?;
                    for (cond, result) in conditions.iter().zip(results.iter()) {
                        let cond_val = eval_part(cond, ctx).await?;
                        if !op_val.is_null() && !cond_val.is_null() && op_val == cond_val {
                            return eval_part(result, ctx).await;
                        }
                    }
                } else {
                    for (cond, result) in conditions.iter().zip(results.iter()) {
                        if eval_part(cond, ctx).await?.as_bool() == Some(true) {
                            return eval_part(result, ctx).await;
                        }
                    }
                }
                match else_result {
                    Some(e) => eval_part(e, ctx).await,
                    None => Ok(Datum::Null),
                }
            }

            ExecExpr::InParameterized {
                expr,
                items: list,
                negated,
                ..
            }
            | ExecExpr::InDynamic {
                expr,
                list,
                negated,
            } => {
                if list.is_empty() {
                    return Ok(Datum::Bool(*negated));
                }
                let val = eval_part(expr, ctx).await?;
                if val.is_null() {
                    return Ok(Datum::Null);
                }
                let mut has_null = false;
                for item in list {
                    let item_val = eval_part(item, ctx).await?;
                    if item_val.is_null() {
                        has_null = true;
                    } else if val.sql_eq(&item_val, CollationId::Binary) {
                        return Ok(Datum::Bool(!*negated));
                    }
                }
                Ok(if has_null {
                    Datum::Null
                } else {
                    Datum::Bool(*negated)
                })
            }

            ExecExpr::BinaryOp { left, op, right } => {
                let lval = eval_part(left, ctx).await?;
                let rval = eval_part(right, ctx).await?;
                eval_binary_op_with_flags(op, &lval, &rval, ctx.strict)
            }
            ExecExpr::UnaryOp { op, expr } => {
                let val = eval_part(expr, ctx).await?;
                evaluate(
                    &ExecExpr::UnaryOp {
                        op: *op,
                        expr: lit(val),
                    },
                    ctx,
                )
            }
            ExecExpr::IsNull { expr, negated } => {
                let val = eval_part(expr, ctx).await?;
                Ok(Datum::Bool(val.is_null() != *negated))
            }
            ExecExpr::BooleanTest { expr, test } => {
                let val = eval_part(expr, ctx).await?;
                evaluate(
                    &ExecExpr::BooleanTest {
                        expr: lit(val),
                        test: *test,
                    },
                    ctx,
                )
            }
            ExecExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let val = eval_part(expr, ctx).await?;
                let low_val = eval_part(low, ctx).await?;
                let high_val = eval_part(high, ctx).await?;
                evaluate(
                    &ExecExpr::Between {
                        expr: lit(val),
                        low: lit(low_val),
                        high: lit(high_val),
                        negated: *negated,
                    },
                    ctx,
                )
            }
            ExecExpr::InPrepared { expr, set, negated } => {
                let val = eval_part(expr, ctx).await?;
                Ok(set.eval(&val, *negated))
            }
            ExecExpr::Regex { expr, compiled } => {
                let val = eval_part(expr, ctx).await?;
                evaluate(
                    &ExecExpr::Regex {
                        expr: lit(val),
                        compiled: compiled.clone(),
                    },
                    ctx,
                )
            }
            ExecExpr::Cast { expr, target_type } => {
                let val = eval_part(expr, ctx).await?;
                eval_cast(&val, target_type)
            }

            // Nothing in these waits
            ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::Column(_)
            | ExecExpr::UserVariable(_)
            | ExecExpr::WindowFunction
            | ExecExpr::ScalarSubquery { .. }
            | ExecExpr::InSubquery { .. }
            | ExecExpr::ExistsSubquery { .. } => evaluate(expr, ctx),
        }
    })
}

/// `left IN (values)`, `left` not NULL: NULL if it is not found and a value
/// is NULL.
fn in_values(left: &Datum, values: &[Datum], negated: bool) -> Datum {
    let mut has_null = false;
    for v in values {
        if v.is_null() {
            has_null = true;
        } else if left.sql_eq(v, CollationId::Binary) {
            return Datum::Bool(!negated);
        }
    }
    if has_null {
        Datum::Null
    } else {
        Datum::Bool(negated)
    }
}

/// A physical plan paired with its precompiled expressions and cached output
/// schema. Stored behind `Arc<CompiledPlan>` in `CachedPlan` so prepared
/// executions never clone the `PhysicalPlan` or `ResolvedExpr` trees.
#[derive(Debug, Clone)]
pub struct CompiledPlan {
    pub physical: PhysicalPlan,
    pub output_columns: Vec<OutputColumn>,
    pub exprs: Vec<Arc<ExecExpr>>,
    pub has_subqueries: bool,
    pub has_param_in: bool,
    /// An expression may wait (see [`ExecExpr::contains_awaiting`]): the
    /// executor marks it when it is built.
    pub has_awaiting: bool,
}

impl CompiledPlan {
    /// Compile every expression in `physical` in deterministic pre-order.
    pub fn compile(physical: PhysicalPlan) -> Self {
        let output_columns = physical.output_columns();
        let mut exprs = Vec::new();
        let mut has_subqueries = false;
        let mut has_param_in = false;
        compile_plan_exprs(
            &physical,
            &mut exprs,
            &mut has_subqueries,
            &mut has_param_in,
        );
        let has_awaiting = exprs.iter().any(|e| e.contains_awaiting());
        Self {
            physical,
            output_columns,
            exprs,
            has_subqueries,
            has_param_in,
            has_awaiting,
        }
    }
}

fn push_compiled(
    expr: &ResolvedExpr,
    out: &mut Vec<Arc<ExecExpr>>,
    has_subqueries: &mut bool,
    has_param_in: &mut bool,
) {
    let compiled = ExecExpr::compile(expr);
    if !*has_subqueries && compiled.contains_subquery() {
        *has_subqueries = true;
    }
    if !*has_param_in && compiled.contains_param_in() {
        *has_param_in = true;
    }
    out.push(Arc::new(compiled));
}

/// Deterministic pre-order walk of `PhysicalPlan` expressions.
/// Must match `ExecutorEngine::build_compiled_node` cursor order exactly.
fn compile_plan_exprs(
    plan: &PhysicalPlan,
    out: &mut Vec<Arc<ExecExpr>>,
    has_subqueries: &mut bool,
    has_param_in: &mut bool,
) {
    match plan {
        PhysicalPlan::TableScan { filter, .. } => {
            if let Some(f) = filter {
                push_compiled(f, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::PointGet {
            key_value,
            remaining_filter,
            ..
        } => {
            push_compiled(key_value, out, has_subqueries, has_param_in);
            if let Some(rf) = remaining_filter {
                push_compiled(rf, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::MultiGet {
            keys,
            remaining_filter,
            ..
        } => {
            for tuple in keys {
                for expr in tuple {
                    push_compiled(expr, out, has_subqueries, has_param_in);
                }
            }
            if let Some(rf) = remaining_filter {
                push_compiled(rf, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::RangeScan {
            start_key,
            end_key,
            remaining_filter,
            ..
        } => {
            if let Some(sk) = start_key {
                push_compiled(sk, out, has_subqueries, has_param_in);
            }
            if let Some(ek) = end_key {
                push_compiled(ek, out, has_subqueries, has_param_in);
            }
            if let Some(rf) = remaining_filter {
                push_compiled(rf, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::MultiRange {
            range_source,
            remaining_filter,
            ..
        } => {
            range_source.push_exprs(&mut |e| push_compiled(e, out, has_subqueries, has_param_in));
            if let Some(rf) = remaining_filter {
                push_compiled(rf, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::Filter { input, predicate } => {
            compile_plan_exprs(input, out, has_subqueries, has_param_in);
            push_compiled(predicate, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::Project { input, expressions } => {
            compile_plan_exprs(input, out, has_subqueries, has_param_in);
            for (expr, _) in expressions {
                push_compiled(expr, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::NestedLoopJoin {
            left,
            right,
            condition,
            ..
        }
        | PhysicalPlan::HashJoin {
            left,
            right,
            condition,
            ..
        } => {
            compile_plan_exprs(left, out, has_subqueries, has_param_in);
            compile_plan_exprs(right, out, has_subqueries, has_param_in);
            if let Some(c) = condition {
                push_compiled(c, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::HashAggregate {
            input,
            group_by,
            aggregates,
        } => {
            compile_plan_exprs(input, out, has_subqueries, has_param_in);
            for g in group_by {
                push_compiled(g, out, has_subqueries, has_param_in);
            }
            for (agg, _) in aggregates {
                for arg in &agg.args {
                    push_compiled(arg, out, has_subqueries, has_param_in);
                }
            }
        }
        PhysicalPlan::Sort {
            input, order_by, ..
        } => {
            compile_plan_exprs(input, out, has_subqueries, has_param_in);
            for (expr, _) in order_by {
                push_compiled(expr, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::HashDistinct { input }
        | PhysicalPlan::Materialize { input } => {
            compile_plan_exprs(input, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::Union { left, right, .. } => {
            compile_plan_exprs(left, out, has_subqueries, has_param_in);
            compile_plan_exprs(right, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::Window {
            input,
            window_funcs,
        } => {
            compile_plan_exprs(input, out, has_subqueries, has_param_in);
            for (_, _, args, partition_by, order_by, _) in window_funcs {
                for a in args {
                    push_compiled(a, out, has_subqueries, has_param_in);
                }
                for p in partition_by {
                    push_compiled(p, out, has_subqueries, has_param_in);
                }
                for (o, _) in order_by {
                    push_compiled(o, out, has_subqueries, has_param_in);
                }
            }
        }
        PhysicalPlan::Insert {
            values,
            on_duplicate,
            ..
        } => {
            for row in values {
                for expr in row {
                    push_compiled(expr, out, has_subqueries, has_param_in);
                }
            }
            for (_, expr) in on_duplicate {
                push_compiled(expr, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::InsertSelect {
            source,
            on_duplicate,
            ..
        } => {
            compile_plan_exprs(source, out, has_subqueries, has_param_in);
            for (_, expr) in on_duplicate {
                push_compiled(expr, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::CreateTableAs { source, .. } => {
            compile_plan_exprs(source, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::Update {
            assignments,
            filter,
            key_value,
            multi_keys,
            index_scan,
            order_by,
            ..
        } => {
            for (_, expr) in assignments {
                push_compiled(expr, out, has_subqueries, has_param_in);
            }
            if let Some(f) = filter {
                push_compiled(f, out, has_subqueries, has_param_in);
            }
            if let Some(kv) = key_value {
                push_compiled(kv, out, has_subqueries, has_param_in);
            }
            for tuple in multi_keys {
                for expr in tuple {
                    push_compiled(expr, out, has_subqueries, has_param_in);
                }
            }
            if let Some(scan) = index_scan {
                scan.range_source
                    .push_exprs(&mut |e| push_compiled(e, out, has_subqueries, has_param_in));
            }
            for (o, _) in order_by {
                push_compiled(o, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::Delete {
            filter,
            key_value,
            multi_keys,
            index_scan,
            order_by,
            ..
        } => {
            if let Some(f) = filter {
                push_compiled(f, out, has_subqueries, has_param_in);
            }
            if let Some(kv) = key_value {
                push_compiled(kv, out, has_subqueries, has_param_in);
            }
            for tuple in multi_keys {
                for expr in tuple {
                    push_compiled(expr, out, has_subqueries, has_param_in);
                }
            }
            if let Some(scan) = index_scan {
                scan.range_source
                    .push_exprs(&mut |e| push_compiled(e, out, has_subqueries, has_param_in));
            }
            for (o, _) in order_by {
                push_compiled(o, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::SingleRow
        | PhysicalPlan::Empty { .. }
        | PhysicalPlan::Explain { .. }
        | PhysicalPlan::CreateTable { .. }
        | PhysicalPlan::AlterTable { .. }
        | PhysicalPlan::RenameTable { .. }
        | PhysicalPlan::DropTable { .. }
        | PhysicalPlan::DropMultipleTables { .. }
        | PhysicalPlan::TruncateTable { .. }
        | PhysicalPlan::CreateIndex { .. }
        | PhysicalPlan::DropIndex { .. }
        | PhysicalPlan::CreateDatabase { .. }
        | PhysicalPlan::AlterDatabase { .. }
        | PhysicalPlan::DropDatabase { .. }
        | PhysicalPlan::CreateView { .. }
        | PhysicalPlan::DropView { .. }
        | PhysicalPlan::CreateUser { .. }
        | PhysicalPlan::DropUser { .. }
        | PhysicalPlan::AlterUser { .. }
        | PhysicalPlan::SetPassword { .. }
        | PhysicalPlan::Grant { .. }
        | PhysicalPlan::Revoke { .. }
        | PhysicalPlan::ShowGrants { .. }
        | PhysicalPlan::ShowIndex { .. }
        | PhysicalPlan::ShowCreateTable { .. }
        | PhysicalPlan::AnalyzeTable { .. }
        | PhysicalPlan::CheckTable { .. } => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::logical::ResolvedColumn;
    use parking_lot::RwLock;
    use std::collections::HashMap;

    fn empty_vars() -> UserVariables {
        Arc::new(RwLock::new(HashMap::new()))
    }

    fn int_lit(n: i64) -> ResolvedExpr {
        ResolvedExpr::Literal(Literal::Integer(n))
    }

    fn bool_lit(b: bool) -> ResolvedExpr {
        ResolvedExpr::Literal(Literal::Boolean(b))
    }

    #[test]
    fn test_short_circuit_and_or_skips_side_effects_and_errors() {
        let vars = empty_vars();
        let row = Row::empty();

        // FALSE AND (@x := 1) -> FALSE, @x remains unset
        let assign_x = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::UserVariable {
                name: "x".to_string(),
            }),
            op: BinaryOp::Assign,
            right: Box::new(int_lit(1)),
            result_type: DataType::BigInt,
        };
        let false_and_assign = ResolvedExpr::BinaryOp {
            left: Box::new(bool_lit(false)),
            op: BinaryOp::And,
            right: Box::new(assign_x.clone()),
            result_type: DataType::Boolean,
        };
        let compiled = ExecExpr::compile(&false_and_assign);
        let ctx = EvalCtx::new(&row, &[], &vars);
        assert_eq!(evaluate(&compiled, &ctx).unwrap(), Datum::Bool(false));
        assert!(!vars.read().contains_key("x"));

        // TRUE OR (@x := 1) -> TRUE, @x remains unset
        let true_or_assign = ResolvedExpr::BinaryOp {
            left: Box::new(bool_lit(true)),
            op: BinaryOp::Or,
            right: Box::new(assign_x),
            result_type: DataType::Boolean,
        };
        let compiled = ExecExpr::compile(&true_or_assign);
        assert_eq!(evaluate(&compiled, &ctx).unwrap(), Datum::Bool(true));
        assert!(!vars.read().contains_key("x"));

        // FALSE AND (i64::MAX + 1) -> FALSE without BIGINT overflow error
        let overflow = ResolvedExpr::BinaryOp {
            left: Box::new(int_lit(i64::MAX)),
            op: BinaryOp::Add,
            right: Box::new(int_lit(1)),
            result_type: DataType::BigInt,
        };
        let false_and_overflow = ResolvedExpr::BinaryOp {
            left: Box::new(bool_lit(false)),
            op: BinaryOp::And,
            right: Box::new(overflow),
            result_type: DataType::Boolean,
        };
        let compiled = ExecExpr::compile(&false_and_overflow);
        assert_eq!(evaluate(&compiled, &ctx).unwrap(), Datum::Bool(false));
    }

    #[test]
    fn test_three_valued_logic_and_or() {
        let vars = empty_vars();
        let row = Row::empty();
        let ctx = EvalCtx::new(&row, &[], &vars);

        let cases = [
            // (op, lhs, rhs, expected)
            (
                BinaryOp::And,
                Literal::Null,
                Literal::Boolean(false),
                Datum::Bool(false),
            ),
            (
                BinaryOp::And,
                Literal::Null,
                Literal::Boolean(true),
                Datum::Null,
            ),
            (
                BinaryOp::And,
                Literal::Boolean(true),
                Literal::Null,
                Datum::Null,
            ),
            (
                BinaryOp::Or,
                Literal::Null,
                Literal::Boolean(true),
                Datum::Bool(true),
            ),
            (
                BinaryOp::Or,
                Literal::Null,
                Literal::Boolean(false),
                Datum::Null,
            ),
            (
                BinaryOp::Or,
                Literal::Boolean(false),
                Literal::Null,
                Datum::Null,
            ),
        ];
        for (op, l, r, expected) in cases {
            let expr = ResolvedExpr::BinaryOp {
                left: Box::new(ResolvedExpr::Literal(l)),
                op,
                right: Box::new(ResolvedExpr::Literal(r)),
                result_type: DataType::Boolean,
            };
            let compiled = ExecExpr::compile(&expr);
            assert_eq!(evaluate(&compiled, &ctx).unwrap(), expected);
        }
    }

    #[test]
    fn test_prepared_in_set_three_tiers_and_memory_cap_degradation() {
        // Tier 1: Single
        let s1 = PreparedInSet::from_datums(&[Datum::Int(42), Datum::Int(42)], false);
        assert!(matches!(s1.exact, InLookup::Single(_)));
        assert_eq!(s1.eval(&Datum::Int(42), false), Datum::Bool(true));
        assert_eq!(s1.eval(&Datum::Int(7), false), Datum::Bool(false));

        // Tier 2: SortedArray (<= 32)
        let v16: Vec<Datum> = (0..16).map(Datum::Int).collect();
        let s2 = PreparedInSet::from_datums(&v16, false);
        assert!(matches!(s2.exact, InLookup::SortedArray(_)));
        assert_eq!(s2.eval(&Datum::Int(15), false), Datum::Bool(true));
        assert_eq!(s2.eval(&Datum::Int(16), false), Datum::Bool(false));

        // Tier 3: HashSet (> 32)
        let v64: Vec<Datum> = (0..64).map(Datum::Int).collect();
        let s3 = PreparedInSet::from_datums(&v64, false);
        assert!(matches!(s3.exact, InLookup::HashSet(_)));
        assert_eq!(s3.eval(&Datum::Int(63), false), Datum::Bool(true));
        assert_eq!(s3.eval(&Datum::Int(64), false), Datum::Bool(false));

        // Memory-cap degradation: tight byte budget forces SortedArray fallback
        let s_capped_bytes =
            PreparedInSet::from_datums_with_limits(&v64, false, MAX_IN_HASH_ENTRIES, 128);
        assert!(matches!(s_capped_bytes.exact, InLookup::SortedArray(_)));
        assert_eq!(
            s_capped_bytes.eval(&Datum::Int(33), false),
            Datum::Bool(true)
        );
        assert_eq!(
            s_capped_bytes.eval(&Datum::Int(99), false),
            Datum::Bool(false)
        );

        // Entry-cap degradation: tight entry budget forces SortedArray fallback
        let s_capped_entries =
            PreparedInSet::from_datums_with_limits(&v64, false, 40, MAX_IN_HASH_BYTES);
        assert!(matches!(s_capped_entries.exact, InLookup::SortedArray(_)));
        assert_eq!(
            s_capped_entries.eval(&Datum::Int(0), false),
            Datum::Bool(true)
        );
    }

    #[test]
    fn test_prepared_in_set_nulls_and_cross_type_numerics() {
        // 3VL NULL handling
        let set = PreparedInSet::from_datums(&[Datum::Int(1), Datum::Null, Datum::Int(3)], false);
        assert_eq!(set.eval(&Datum::Int(1), false), Datum::Bool(true));
        assert_eq!(set.eval(&Datum::Int(2), false), Datum::Null);
        assert_eq!(set.eval(&Datum::Int(1), true), Datum::Bool(false));
        assert_eq!(set.eval(&Datum::Int(2), true), Datum::Null);
        assert_eq!(set.eval(&Datum::Null, false), Datum::Null);
        assert_eq!(set.eval(&Datum::Null, true), Datum::Null);

        // Empty list (e.g., empty IN subquery)
        let empty = PreparedInSet::from_datums(&[], false);
        assert_eq!(empty.eval(&Datum::Null, false), Datum::Bool(false));
        assert_eq!(empty.eval(&Datum::Null, true), Datum::Bool(true));

        // Exact cross-type numerics + MySQL DOUBLE promotion
        let dec_set = PreparedInSet::from_datums(
            &[
                Datum::Decimal { value: 1, scale: 1 }, // 0.1
                Datum::UnsignedInt(u64::MAX),
                Datum::Bit { value: 5, width: 8 },
            ],
            false,
        );
        // Float(0.1) probes exact Decimal(0.1) via lazy float projection
        assert_eq!(dec_set.eval(&Datum::Float(0.1), false), Datum::Bool(true));
        assert_eq!(
            dec_set.eval(&Datum::UnsignedInt(u64::MAX), false),
            Datum::Bool(true)
        );
        assert_eq!(dec_set.eval(&Datum::Int(5), false), Datum::Bool(true));
    }

    #[test]
    fn test_cached_regexp_and_param_binding() {
        let vars = empty_vars();
        let col = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "s".to_string(),
            index: 0,
            data_type: DataType::Varchar(64),
            nullable: true,
            default_value: None,
            is_outer_ref: false,
        });
        let regex_expr = ResolvedExpr::Function {
            name: "REGEXP".to_string(),
            args: vec![
                col,
                ResolvedExpr::Literal(Literal::String("^foo[0-9]+$".to_string())),
            ],
            distinct: false,
            separator: None,
            result_type: DataType::Boolean,
        };
        let compiled = ExecExpr::compile(&regex_expr);
        assert!(matches!(
            compiled,
            ExecExpr::Regex {
                compiled: Some(_),
                ..
            }
        ));

        let r1 = Row::new(vec![Datum::String("foo123".to_string())]);
        let r2 = Row::new(vec![Datum::String("bar123".to_string())]);
        let r_null = Row::new(vec![Datum::Null]);
        assert_eq!(
            evaluate(&compiled, &EvalCtx::new(&r1, &[], &vars)).unwrap(),
            Datum::Bool(true)
        );
        assert_eq!(
            evaluate(&compiled, &EvalCtx::new(&r2, &[], &vars)).unwrap(),
            Datum::Bool(false)
        );
        assert_eq!(
            evaluate(&compiled, &EvalCtx::new(&r_null, &[], &vars)).unwrap(),
            Datum::Null
        );

        // UnsignedInt > i64::MAX bound via Param without lossy wrapping
        let param_expr = ExecExpr::compile(&ResolvedExpr::Literal(Literal::Placeholder(0)));
        let params = [Datum::UnsignedInt(u64::MAX)];
        assert_eq!(
            evaluate(&param_expr, &EvalCtx::new(&r1, &params, &vars)).unwrap(),
            Datum::UnsignedInt(u64::MAX)
        );
    }

    #[test]
    fn test_parameterized_in_binds_to_prepared_set() {
        let vars = empty_vars();
        let col = ResolvedExpr::Column(ResolvedColumn {
            table: "t".to_string(),
            name: "id".to_string(),
            index: 0,
            data_type: DataType::BigIntUnsigned,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
        });
        let in_expr = ResolvedExpr::InList {
            expr: Box::new(col),
            list: vec![
                ResolvedExpr::Literal(Literal::Placeholder(0)),
                ResolvedExpr::Literal(Literal::Placeholder(1)),
            ],
            negated: false,
        };
        let compiled = ExecExpr::compile(&in_expr);
        assert!(compiled.contains_param_in());

        let params = [Datum::UnsignedInt(u64::MAX), Datum::UnsignedInt(10)];
        let bound = compiled.bind_param_in(&params, &vars).unwrap();
        assert!(matches!(bound, ExecExpr::InPrepared { .. }));

        let row_hit = Row::new(vec![Datum::UnsignedInt(u64::MAX)]);
        let row_miss = Row::new(vec![Datum::UnsignedInt(1)]);
        assert_eq!(
            evaluate(&bound, &EvalCtx::new(&row_hit, &params, &vars)).unwrap(),
            Datum::Bool(true)
        );
        assert_eq!(
            evaluate(&bound, &EvalCtx::new(&row_miss, &params, &vars)).unwrap(),
            Datum::Bool(false)
        );
    }

    #[test]
    fn test_db_qualified_udf_preserves_database_case() {
        let vars = empty_vars();
        {
            let mut w = vars.write();
            w.insert(
                "__udf_dbs_r1.which".to_string(),
                Datum::String("BEGIN RETURN 1; END".to_string()),
            );
            w.insert(
                "__udf_dbs_r1.which_params".to_string(),
                Datum::String(String::new()),
            );
        }
        let expr = ResolvedExpr::Function {
            name: "dbs_r1.WHICH".to_string(),
            args: vec![],
            result_type: DataType::Int,
            distinct: false,
            separator: None,
        };
        let compiled = ExecExpr::compile(&expr);
        let row = Row::empty();
        let val = evaluate(&compiled, &EvalCtx::new(&row, &[], &vars)).unwrap();
        assert_eq!(val, Datum::Int(1));
    }
}
