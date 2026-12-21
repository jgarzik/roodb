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
    pub in_check_constraint: bool,
}

impl<'a> EvalCtx<'a> {
    #[inline]
    pub fn new(row: &'a Row, params: &'a [Datum], vars: &'a UserVariables) -> Self {
        Self {
            row,
            params,
            vars,
            strict: StrictFlags::from_vars(vars),
            in_check_constraint: false,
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
            in_check_constraint: false,
        }
    }

    #[inline]
    pub fn for_check_constraint(
        row: &'a Row,
        params: &'a [Datum],
        vars: &'a UserVariables,
    ) -> Self {
        Self {
            row,
            params,
            vars,
            strict: StrictFlags::from_vars(vars),
            in_check_constraint: true,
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
    /// Collation used to canonicalize and compare string members.
    collation: CollationId,
}

impl PreparedInSet {
    /// Build a prepared `IN` set from constant/bound datums.
    pub fn from_datums(datums: &[Datum], lhs_is_float: bool, collation: CollationId) -> Self {
        Self::from_datums_with_limits(
            datums,
            lhs_is_float,
            collation,
            MAX_IN_HASH_ENTRIES,
            MAX_IN_HASH_BYTES,
        )
    }

    fn from_datums_with_limits(
        datums: &[Datum],
        lhs_is_float: bool,
        collation: CollationId,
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
                collation,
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
                    exact_keys.push(CanonicalKey::from_datum(d, collation));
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
            collation,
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
        let key = CanonicalKey::from_datum(val, self.collation);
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
        collation: CollationId,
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
        collation: CollationId,
    },
    /// Constant (or pre-bound) `IN` / `NOT IN` set.
    InPrepared {
        expr: Box<ExecExpr>,
        set: Arc<PreparedInSet>,
        negated: bool,
    },
    /// Pre-materialized multi-column tuple `IN (SELECT ...)` set; evaluates
    /// each LHS element once per row and tests against `rows` with SQL 3VL.
    TupleInPrepared {
        exprs: Vec<ExecExpr>,
        rows: Arc<Vec<Vec<Datum>>>,
        negated: bool,
        collation: CollationId,
    },
    /// Row-independent `IN (?, ?, ...)` list: evaluated once per statement
    /// execution to build an [`ExecExpr::InPrepared`].
    InParameterized {
        expr: Box<ExecExpr>,
        items: Vec<ExecExpr>,
        negated: bool,
        lhs_is_float: bool,
        collation: CollationId,
    },
    /// Row-dependent `IN (col1, col2, ...)` list evaluated per row.
    InDynamic {
        expr: Box<ExecExpr>,
        list: Vec<ExecExpr>,
        negated: bool,
        collation: CollationId,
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
    /// System variable read `@@[global.|session.|local.]var`, backed by a
    /// precomputed reserved slot in `EvalCtx::vars` populated per statement.
    SystemVariable {
        var: crate::sql::SysVar,
        scope: crate::sql::SysVarScope,
        slot_key: String,
    },
    Case {
        operand: Option<Box<ExecExpr>>,
        conditions: Vec<ExecExpr>,
        results: Vec<ExecExpr>,
        else_result: Option<Box<ExecExpr>>,
        collation: CollationId,
    },
    /// Scalar function call with original name (for case-sensitive db-qualified
    /// UDF lookup) and pre-uppercased name (for fast built-in dispatch).
    Function {
        name: String,
        name_upper: String,
        args: Vec<ExecExpr>,
        collation: CollationId,
    },
    ScalarSubquery {
        query: Box<crate::planner::logical::ResolvedQuery>,
    },
    InSubquery {
        expr: Box<ExecExpr>,
        query: Box<crate::planner::logical::ResolvedQuery>,
        negated: bool,
        lhs_is_float: bool,
        collation: CollationId,
    },
    QuantifiedSubquery {
        expr: Box<ExecExpr>,
        op: BinaryOp,
        is_all: bool,
        query: Box<crate::planner::logical::ResolvedQuery>,
        collation: CollationId,
    },
    /// Materialized uncorrelated `expr <op> ANY|ALL (values)`
    QuantifiedList {
        expr: Box<ExecExpr>,
        op: BinaryOp,
        is_all: bool,
        values: Arc<[Datum]>,
        collation: CollationId,
    },
    ExistsSubquery {
        query: Box<crate::planner::logical::ResolvedQuery>,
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
        query: Box<crate::planner::logical::ResolvedQuery>,
        env: Arc<super::engine::StatementEnv>,
    },
    /// A MySQL stored function call, bound to the statement's [`StatementEnv`]
    /// and executed asynchronously via [`super::procedure::StoredFunctionHost`].
    StoredFunction {
        database: String,
        name: String,
        args: Vec<ExecExpr>,
        env: Arc<super::engine::StatementEnv>,
    },
    /// The root of an expression that waits while it is evaluated (it has
    /// a correlated subquery, calls `SLEEP`/`GET_LOCK`, or invokes a stored
    /// function). Operators evaluate their expressions with [`eval`], which
    /// awaits these and evaluates any other synchronously. Placed when the
    /// executor tree is built.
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
    In {
        expr: Box<ExecExpr>,
        negated: bool,
        collation: CollationId,
    },
    /// Whether the tuple `exprs` is among its rows (with SQL 3VL).
    TupleIn {
        exprs: Vec<ExecExpr>,
        negated: bool,
        collation: CollationId,
    },
    /// Whether the row-value constructor `exprs` satisfies
    /// `exprs <op> (SELECT ...)` (or `(SELECT ...) <op> exprs` when
    /// `subquery_on_left` is `true`).
    RowCmp {
        exprs: Vec<ExecExpr>,
        op: BinaryOp,
        subquery_on_left: bool,
        collation: CollationId,
    },
    /// Whether `expr <op> ANY|ALL (values)` holds.
    Quantified {
        expr: Box<ExecExpr>,
        op: BinaryOp,
        is_all: bool,
        collation: CollationId,
    },
}

impl ExecExpr {
    /// Compile a [`ResolvedExpr`] into a thin [`ExecExpr`] using the default
    /// connection collation (`utf8mb4_0900_ai_ci`).
    pub fn compile(expr: &ResolvedExpr) -> Self {
        Self::compile_with_collation(expr, CollationId::DEFAULT)
    }

    /// Compile a [`ResolvedExpr`] into a thin [`ExecExpr`] under `conn_col`.
    pub fn compile_with_collation(expr: &ResolvedExpr, conn_col: CollationId) -> Self {
        match expr {
            ResolvedExpr::Collate { expr: inner, .. } => {
                Self::compile_with_collation(inner, conn_col)
            }
            ResolvedExpr::Column(col) => ExecExpr::Column(col.index),
            ResolvedExpr::Literal(Literal::Placeholder(idx)) => ExecExpr::Param(*idx),
            ResolvedExpr::Literal(lit) => ExecExpr::Literal(Datum::from_literal(lit)),
            ResolvedExpr::UserVariable { name } => ExecExpr::UserVariable(name.to_lowercase()),
            ResolvedExpr::SystemVariable { var, scope, .. } => ExecExpr::SystemVariable {
                var: *var,
                scope: *scope,
                slot_key: crate::sql::SysVar::slot_key(*scope, *var),
            },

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
                    expr: Box::new(Self::compile_with_collation(right, conn_col)),
                }
            }

            ResolvedExpr::BinaryOp {
                op: BinaryOp::And, ..
            } => {
                let mut terms = Vec::new();
                collect_and_terms(expr, conn_col, &mut terms);
                ExecExpr::And(terms)
            }

            ResolvedExpr::BinaryOp {
                op: BinaryOp::Or, ..
            } => {
                let mut terms = Vec::new();
                collect_or_terms(expr, conn_col, &mut terms);
                ExecExpr::Or(terms)
            }

            ResolvedExpr::BinaryOp {
                left, op, right, ..
            } => {
                let collation = ResolvedExpr::comparison_collation(left, right, "=", conn_col)
                    .unwrap_or(conn_col);
                let is_arith = matches!(
                    op,
                    BinaryOp::Add
                        | BinaryOp::Sub
                        | BinaryOp::Mul
                        | BinaryOp::Div
                        | BinaryOp::Mod
                        | BinaryOp::IntDiv
                );
                let mut l = Self::compile_with_collation(left, conn_col);
                let mut r = Self::compile_with_collation(right, conn_col);
                let is_cmp = matches!(
                    op,
                    BinaryOp::Eq
                        | BinaryOp::NotEq
                        | BinaryOp::Spaceship
                        | BinaryOp::Lt
                        | BinaryOp::LtEq
                        | BinaryOp::Gt
                        | BinaryOp::GtEq
                );
                if is_cmp {
                    let is_float_col = |e: &ResolvedExpr| matches!(e, ResolvedExpr::Column(c) if c.data_type == DataType::Float);
                    let is_time_col = |e: &ResolvedExpr| {
                        matches!(
                            e,
                            ResolvedExpr::Column(c)
                                if c.type_meta.text_kind == crate::catalog::TextKind::Time
                        ) || matches!(
                            e,
                            ResolvedExpr::Function { name, .. } if name == "__CAST_TIME"
                        )
                    };
                    let is_year_col = |e: &ResolvedExpr| matches!(e, ResolvedExpr::Column(c) if c.type_meta.is_year);
                    let is_temporal_col = |e: &ResolvedExpr| {
                        matches!(e, ResolvedExpr::Column(c) if c.data_type == DataType::Timestamp)
                            || matches!(
                                e,
                                ResolvedExpr::Function { name, .. }
                                    if name == "__CAST_DATETIME" || name == "__CAST_DATE"
                            )
                    };
                    let is_float_approx_literal = |e: &ResolvedExpr| match e {
                        ResolvedExpr::Literal(
                            Literal::Float(_)
                            | Literal::String(_)
                            | Literal::Decimal(_, _)
                            | Literal::Placeholder(_),
                        )
                        | ResolvedExpr::UserVariable { .. } => true,
                        ResolvedExpr::UnaryOp {
                            op: UnaryOp::Neg,
                            expr,
                            ..
                        } => matches!(
                            expr.as_ref(),
                            ResolvedExpr::Literal(
                                Literal::Float(_)
                                    | Literal::String(_)
                                    | Literal::Decimal(_, _)
                                    | Literal::Placeholder(_)
                            )
                        ),
                        _ => false,
                    };
                    let wrap_fn = |name: &str, arg: ExecExpr| ExecExpr::Function {
                        name: name.to_string(),
                        name_upper: name.to_string(),
                        args: vec![arg],
                        collation,
                    };
                    fn enum_members(e: &ResolvedExpr) -> Option<(&[String], CollationId)> {
                        match e {
                            ResolvedExpr::Column(c) => match c.enum_set.as_deref() {
                                Some(crate::catalog::EnumSetDef::Enum(m)) => {
                                    Some((m.as_slice(), c.collation))
                                }
                                _ => None,
                            },
                            _ => None,
                        }
                    }
                    let is_invalid_time_str_lit = |e: &ResolvedExpr| {
                        matches!(
                            e,
                            ResolvedExpr::Literal(Literal::String(s))
                                if crate::executor::coerce::parse_mysql_time_micros(s).is_none()
                        )
                    };
                    if (is_time_col(left) && !is_invalid_time_str_lit(right))
                        || (is_time_col(right) && !is_invalid_time_str_lit(left))
                    {
                        let l_peer = r.clone();
                        let r_peer = l.clone();
                        l = ExecExpr::Function {
                            name: "__TIME_TO_SORT_INT".to_string(),
                            name_upper: "__TIME_TO_SORT_INT".to_string(),
                            args: vec![l, l_peer],
                            collation,
                        };
                        r = ExecExpr::Function {
                            name: "__TIME_TO_SORT_INT".to_string(),
                            name_upper: "__TIME_TO_SORT_INT".to_string(),
                            args: vec![r, r_peer],
                            collation,
                        };
                    } else if let (Some((members, ecol)), true) =
                        (enum_members(left), right.data_type().is_numeric())
                    {
                        let mut args = Vec::with_capacity(members.len() + 1);
                        args.push(l);
                        for m in members {
                            args.push(ExecExpr::Literal(Datum::String(m.clone())));
                        }
                        l = ExecExpr::Function {
                            name: "__ENUM_TO_INT".to_string(),
                            name_upper: "__ENUM_TO_INT".to_string(),
                            args,
                            collation: ecol,
                        };
                    } else if let (Some((members, ecol)), true) =
                        (enum_members(right), left.data_type().is_numeric())
                    {
                        let mut args = Vec::with_capacity(members.len() + 1);
                        args.push(r);
                        for m in members {
                            args.push(ExecExpr::Literal(Datum::String(m.clone())));
                        }
                        r = ExecExpr::Function {
                            name: "__ENUM_TO_INT".to_string(),
                            name_upper: "__ENUM_TO_INT".to_string(),
                            args,
                            collation: ecol,
                        };
                    } else if is_year_col(left) && !is_year_col(right) {
                        r = wrap_fn("__YEAR_COERCE", r);
                    } else if is_year_col(right) && !is_year_col(left) {
                        l = wrap_fn("__YEAR_COERCE", l);
                    } else if is_temporal_col(left) || is_temporal_col(right) {
                        l = wrap_fn("__TEMPORAL_CMP_NORM", l);
                        r = wrap_fn("__TEMPORAL_CMP_NORM", r);
                    } else if is_float_col(left) && is_float_approx_literal(right) {
                        r = wrap_fn("__FLOAT32_ROUND", r);
                    } else if is_float_col(right) && is_float_approx_literal(left) {
                        l = wrap_fn("__FLOAT32_ROUND", l);
                    }
                }
                if is_arith
                    && left.data_type() == DataType::Timestamp
                    && (right.data_type().is_numeric() || right.data_type() == DataType::Timestamp)
                {
                    l = ExecExpr::Function {
                        name: "__TEMPORAL_TO_NUM".to_string(),
                        name_upper: "__TEMPORAL_TO_NUM".to_string(),
                        args: vec![l],
                        collation,
                    };
                }
                if is_arith
                    && right.data_type() == DataType::Timestamp
                    && (left.data_type().is_numeric() || left.data_type() == DataType::Timestamp)
                {
                    r = ExecExpr::Function {
                        name: "__TEMPORAL_TO_NUM".to_string(),
                        name_upper: "__TEMPORAL_TO_NUM".to_string(),
                        args: vec![r],
                        collation,
                    };
                }
                if is_arith
                    && matches!(
                        &**left,
                        ResolvedExpr::Column(c)
                            if c.type_meta.text_kind == crate::catalog::TextKind::Time
                    )
                {
                    l = ExecExpr::Function {
                        name: "__TIME_TO_HHMMSS".to_string(),
                        name_upper: "__TIME_TO_HHMMSS".to_string(),
                        args: vec![l],
                        collation,
                    };
                }
                if is_arith
                    && matches!(
                        &**right,
                        ResolvedExpr::Column(c)
                            if c.type_meta.text_kind == crate::catalog::TextKind::Time
                    )
                {
                    r = ExecExpr::Function {
                        name: "__TIME_TO_HHMMSS".to_string(),
                        name_upper: "__TIME_TO_HHMMSS".to_string(),
                        args: vec![r],
                        collation,
                    };
                }
                ExecExpr::BinaryOp {
                    left: Box::new(l),
                    op: *op,
                    right: Box::new(r),
                    collation,
                }
            }

            ResolvedExpr::UnaryOp { op, expr, .. } => ExecExpr::UnaryOp {
                op: *op,
                expr: Box::new(Self::compile_with_collation(expr, conn_col)),
            },

            ResolvedExpr::IsNull { expr, negated } => {
                // MySQL ODBC quirk: `DATE NOT NULL` / `DATETIME NOT NULL`
                // columns match `'0000-00-00'` / `'0000-00-00 00:00:00'` on
                // `IS NULL` (but `IS NOT NULL` still returns them too).
                if !*negated {
                    if let ResolvedExpr::Column(c) = expr.as_ref() {
                        if !c.nullable
                            && c.data_type == DataType::Timestamp
                            && matches!(
                                c.type_meta.temporal_kind,
                                crate::catalog::TemporalKind::Date
                                    | crate::catalog::TemporalKind::DateTime
                            )
                        {
                            let zero = if c.type_meta.temporal_kind
                                == crate::catalog::TemporalKind::Date
                            {
                                "0000-00-00"
                            } else {
                                "0000-00-00 00:00:00"
                            };
                            let compiled = Self::compile_with_collation(expr, conn_col);
                            return ExecExpr::BinaryOp {
                                left: Box::new(ExecExpr::IsNull {
                                    expr: Box::new(compiled.clone()),
                                    negated: false,
                                }),
                                op: BinaryOp::Or,
                                right: Box::new(ExecExpr::BinaryOp {
                                    left: Box::new(compiled),
                                    op: BinaryOp::Eq,
                                    right: Box::new(ExecExpr::Literal(Datum::String(
                                        zero.to_string(),
                                    ))),
                                    collation: conn_col,
                                }),
                                collation: conn_col,
                            };
                        }
                    }
                }
                ExecExpr::IsNull {
                    expr: Box::new(Self::compile_with_collation(expr, conn_col)),
                    negated: *negated,
                }
            }

            ResolvedExpr::BooleanTest { expr, test } => ExecExpr::BooleanTest {
                expr: Box::new(Self::compile_with_collation(expr, conn_col)),
                test: *test,
            },

            ResolvedExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let collation = crate::collation::derive_collation_many(
                    &[
                        expr.collation_attr(conn_col),
                        low.collation_attr(conn_col),
                        high.collation_attr(conn_col),
                    ],
                    "BETWEEN",
                    true,
                )
                .map(|a| a.collation)
                .unwrap_or(conn_col);
                let is_time_expr = matches!(
                    expr.as_ref(),
                    ResolvedExpr::Column(c)
                        if c.type_meta.text_kind == crate::catalog::TextKind::Time
                );
                let is_year_expr =
                    matches!(expr.as_ref(), ResolvedExpr::Column(c) if c.type_meta.is_year);
                let is_temporal_expr = matches!(
                    expr.as_ref(),
                    ResolvedExpr::Column(c) if c.data_type == DataType::Timestamp
                ) || matches!(
                    expr.as_ref(),
                    ResolvedExpr::Function { name, .. }
                        if name == "__CAST_DATETIME" || name == "__CAST_DATE"
                );
                let wrap_fn = |name: &str, arg: ExecExpr| ExecExpr::Function {
                    name: name.to_string(),
                    name_upper: name.to_string(),
                    args: vec![arg],
                    collation,
                };
                let mut e_c = Self::compile_with_collation(expr, conn_col);
                let mut lo_c = Self::compile_with_collation(low, conn_col);
                let mut hi_c = Self::compile_with_collation(high, conn_col);
                if is_time_expr {
                    e_c = wrap_fn("__TIME_TO_SORT_INT", e_c);
                    lo_c = wrap_fn("__TIME_TO_SORT_INT", lo_c);
                    hi_c = wrap_fn("__TIME_TO_SORT_INT", hi_c);
                } else if is_year_expr {
                    lo_c = wrap_fn("__YEAR_COERCE", lo_c);
                    hi_c = wrap_fn("__YEAR_COERCE", hi_c);
                } else if is_temporal_expr {
                    e_c = wrap_fn("__TEMPORAL_CMP_NORM", e_c);
                    lo_c = wrap_fn("__TEMPORAL_CMP_NORM", lo_c);
                    hi_c = wrap_fn("__TEMPORAL_CMP_NORM", hi_c);
                }
                ExecExpr::Between {
                    expr: Box::new(e_c),
                    low: Box::new(lo_c),
                    high: Box::new(hi_c),
                    negated: *negated,
                    collation,
                }
            }

            ResolvedExpr::InList {
                expr,
                list,
                negated,
            } => {
                let lhs_is_float = matches!(expr.data_type(), DataType::Float | DataType::Double);
                let mut attrs = Vec::with_capacity(list.len() + 1);
                attrs.push(expr.collation_attr(conn_col));
                for item in list {
                    attrs.push(item.collation_attr(conn_col));
                }
                let collation = crate::collation::derive_collation_many(&attrs, "IN", true)
                    .map(|a| a.collation)
                    .unwrap_or(conn_col);
                let compiled_lhs = Box::new(Self::compile_with_collation(expr, conn_col));

                // TIME columns normalize list members dynamically so
                // `c1 IN ('000009', ...)` uses MySQL TIME comparison rules.
                // (MySQL does NOT expand 2-digit years inside `YEAR IN (...)`.)
                let lhs_is_time = matches!(
                    expr.as_ref(),
                    ResolvedExpr::Column(c)
                        if c.type_meta.text_kind == crate::catalog::TextKind::Time
                );
                if lhs_is_time {
                    let wrap_fn = |arg: ExecExpr| ExecExpr::Function {
                        name: "__TIME_TO_SORT_INT".to_string(),
                        name_upper: "__TIME_TO_SORT_INT".to_string(),
                        args: vec![arg],
                        collation,
                    };
                    let lhs_expr = Box::new(wrap_fn(*compiled_lhs));
                    let compiled_items: Vec<ExecExpr> = list
                        .iter()
                        .map(|e| wrap_fn(Self::compile_with_collation(e, conn_col)))
                        .collect();
                    return ExecExpr::InDynamic {
                        expr: lhs_expr,
                        list: compiled_items,
                        negated: *negated,
                        collation,
                    };
                }
                let lhs_is_temporal = matches!(
                    expr.as_ref(),
                    ResolvedExpr::Column(c) if c.data_type == DataType::Timestamp
                ) || matches!(
                    expr.as_ref(),
                    ResolvedExpr::Function { name, .. }
                        if name == "__CAST_DATETIME" || name == "__CAST_DATE"
                );
                if lhs_is_temporal {
                    let wrap_fn = |arg: ExecExpr| ExecExpr::Function {
                        name: "__TEMPORAL_CMP_NORM".to_string(),
                        name_upper: "__TEMPORAL_CMP_NORM".to_string(),
                        args: vec![arg],
                        collation,
                    };
                    let lhs_expr = Box::new(wrap_fn(*compiled_lhs));
                    let compiled_items: Vec<ExecExpr> = list
                        .iter()
                        .map(|e| wrap_fn(Self::compile_with_collation(e, conn_col)))
                        .collect();
                    return ExecExpr::InDynamic {
                        expr: lhs_expr,
                        list: compiled_items,
                        negated: *negated,
                        collation,
                    };
                }

                // JSON comparisons promote SQL scalars to JSON values via `Datum::sql_eq`;
                // bypass `PreparedInSet`'s typed `CanonicalKey` fast path so `JSON IN (...)`
                // matches `=` semantics identically.
                let involves_json = matches!(expr.data_type(), DataType::Json)
                    || list
                        .iter()
                        .any(|item| matches!(item.data_type(), DataType::Json));
                if involves_json {
                    let compiled_items: Vec<ExecExpr> = list
                        .iter()
                        .map(|e| Self::compile_with_collation(e, conn_col))
                        .collect();
                    return ExecExpr::InDynamic {
                        expr: compiled_lhs,
                        list: compiled_items,
                        negated: *negated,
                        collation,
                    };
                }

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
                        set: Arc::new(PreparedInSet::from_datums(
                            &const_vals,
                            lhs_is_float,
                            collation,
                        )),
                        negated: *negated,
                    };
                }

                // Fast path 2: row-independent items (e.g. `?` params) -> bind once per execution.
                let compiled_items: Vec<ExecExpr> = list
                    .iter()
                    .map(|e| Self::compile_with_collation(e, conn_col))
                    .collect();
                if compiled_items.iter().all(is_row_independent) {
                    ExecExpr::InParameterized {
                        expr: compiled_lhs,
                        items: compiled_items,
                        negated: *negated,
                        lhs_is_float,
                        collation,
                    }
                } else {
                    ExecExpr::InDynamic {
                        expr: compiled_lhs,
                        list: compiled_items,
                        negated: *negated,
                        collation,
                    }
                }
            }

            ResolvedExpr::Cast {
                expr, target_type, ..
            } => ExecExpr::Cast {
                expr: Box::new(Self::compile_with_collation(expr, conn_col)),
                target_type: target_type.clone(),
            },

            ResolvedExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                let collation = if let Some(op) = operand {
                    let mut attrs = Vec::with_capacity(conditions.len() + 1);
                    attrs.push(op.collation_attr(conn_col));
                    for c in conditions {
                        attrs.push(c.collation_attr(conn_col));
                    }
                    crate::collation::derive_collation_many(&attrs, "CASE", true)
                        .map(|a| a.collation)
                        .unwrap_or(conn_col)
                } else {
                    conn_col
                };
                ExecExpr::Case {
                    operand: operand
                        .as_ref()
                        .map(|e| Box::new(Self::compile_with_collation(e, conn_col))),
                    conditions: conditions
                        .iter()
                        .map(|e| Self::compile_with_collation(e, conn_col))
                        .collect(),
                    results: results
                        .iter()
                        .map(|e| Self::compile_with_collation(e, conn_col))
                        .collect(),
                    else_result: else_result
                        .as_ref()
                        .map(|e| Box::new(Self::compile_with_collation(e, conn_col))),
                    collation,
                }
            }

            ResolvedExpr::Function { name, args, .. } => {
                let name_upper = name.to_uppercase();
                // Collation metadata functions resolve statically from the
                // argument's collation attribute without evaluating the arg.
                if args.len() == 1 {
                    match name_upper.as_str() {
                        "CHARSET" => {
                            let attr = args[0].collation_attr(conn_col);
                            let cs = match attr.coercibility {
                                crate::collation::Coercibility::Numeric
                                | crate::collation::Coercibility::Ignorable => "binary",
                                _ => attr.collation.charset().sql_name(),
                            };
                            return ExecExpr::Literal(Datum::String(cs.to_string()));
                        }
                        "COLLATION" => {
                            let attr = args[0].collation_attr(conn_col);
                            let col = match attr.coercibility {
                                crate::collation::Coercibility::Numeric
                                | crate::collation::Coercibility::Ignorable => "binary",
                                _ => attr.collation.sql_name(),
                            };
                            return ExecExpr::Literal(Datum::String(col.to_string()));
                        }
                        "COERCIBILITY" => {
                            let attr = args[0].collation_attr(conn_col);
                            return ExecExpr::Literal(Datum::Int(attr.coercibility as i64));
                        }
                        "UNIX_TIMESTAMP"
                            if !matches!(args[0], ResolvedExpr::Literal(_))
                                && !matches!(
                                    args[0].data_type(),
                                    crate::catalog::DataType::Timestamp
                                ) =>
                        {
                            return ExecExpr::Function {
                                name: "__UNIX_TIMESTAMP_FSP".to_string(),
                                name_upper: "__UNIX_TIMESTAMP_FSP".to_string(),
                                args: vec![Self::compile_with_collation(&args[0], conn_col)],
                                collation: conn_col,
                            };
                        }
                        _ => {}
                    }
                }
                if (name_upper == "COALESCE" && !args.is_empty())
                    || (name_upper == "IFNULL" && args.len() == 2)
                {
                    return ExecExpr::Coalesce(
                        args.iter()
                            .map(|e| Self::compile_with_collation(e, conn_col))
                            .collect(),
                    );
                }
                if name_upper == "IF" && args.len() == 3 {
                    return ExecExpr::If {
                        cond: Box::new(Self::compile_with_collation(&args[0], conn_col)),
                        then_expr: Box::new(Self::compile_with_collation(&args[1], conn_col)),
                        else_expr: Box::new(Self::compile_with_collation(&args[2], conn_col)),
                    };
                }
                if name_upper == "REGEXP" && args.len() == 2 {
                    if let Some(pat_datum) = try_fold_const(&args[1]) {
                        if pat_datum.is_null() {
                            return ExecExpr::Regex {
                                expr: Box::new(Self::compile_with_collation(&args[0], conn_col)),
                                compiled: None,
                            };
                        }
                        let pattern = pat_datum.to_display_string();
                        let compiled = regex::Regex::new(&pattern).ok().map(Arc::new);
                        return ExecExpr::Regex {
                            expr: Box::new(Self::compile_with_collation(&args[0], conn_col)),
                            compiled,
                        };
                    }
                }
                let collation = if args.is_empty() {
                    conn_col
                } else if name_upper == "WEIGHT_STRING" {
                    args[0].expr_collation(conn_col)
                } else {
                    let arg_attrs: Vec<_> =
                        args.iter().map(|a| a.collation_attr(conn_col)).collect();
                    crate::collation::derive_collation_many(&arg_attrs, &name_upper, false)
                        .map(|a| a.collation)
                        .unwrap_or(conn_col)
                };
                ExecExpr::Function {
                    name: name.clone(),
                    name_upper,
                    args: args
                        .iter()
                        .map(|e| Self::compile_with_collation(e, conn_col))
                        .collect(),
                    collation,
                }
            }

            ResolvedExpr::ScalarSubquery { query, .. } => ExecExpr::ScalarSubquery {
                query: query.clone(),
            },

            ResolvedExpr::InSubquery {
                expr,
                query,
                negated,
            } => {
                let rhs_attr = query
                    .leftmost_select()
                    .columns
                    .first()
                    .map(|item| match item {
                        crate::planner::logical::ResolvedSelectItem::Expr { expr: e, .. } => {
                            e.collation_attr(conn_col)
                        }
                        crate::planner::logical::ResolvedSelectItem::Columns(cols) => cols
                            .first()
                            .map(|c| ResolvedExpr::Column(c.clone()).collation_attr(conn_col))
                            .unwrap_or_else(|| crate::collation::CollationAttr::implicit(conn_col)),
                    })
                    .unwrap_or_else(|| crate::collation::CollationAttr::implicit(conn_col));
                let collation = crate::collation::derive_comparison_collation(
                    expr.collation_attr(conn_col),
                    rhs_attr,
                    "IN",
                )
                .unwrap_or(conn_col);
                ExecExpr::InSubquery {
                    lhs_is_float: matches!(expr.data_type(), DataType::Float | DataType::Double),
                    expr: Box::new(Self::compile_with_collation(expr, conn_col)),
                    query: query.clone(),
                    negated: *negated,
                    collation,
                }
            }

            ResolvedExpr::QuantifiedSubquery {
                expr,
                op,
                is_all,
                query,
            } => {
                let rhs_attr = query
                    .leftmost_select()
                    .columns
                    .first()
                    .map(|item| match item {
                        crate::planner::logical::ResolvedSelectItem::Expr { expr: e, .. } => {
                            e.collation_attr(conn_col)
                        }
                        crate::planner::logical::ResolvedSelectItem::Columns(cols) => cols
                            .first()
                            .map(|c| ResolvedExpr::Column(c.clone()).collation_attr(conn_col))
                            .unwrap_or_else(|| crate::collation::CollationAttr::implicit(conn_col)),
                    })
                    .unwrap_or_else(|| crate::collation::CollationAttr::implicit(conn_col));
                let collation = crate::collation::derive_comparison_collation(
                    expr.collation_attr(conn_col),
                    rhs_attr,
                    "=",
                )
                .unwrap_or(conn_col);
                ExecExpr::QuantifiedSubquery {
                    expr: Box::new(Self::compile_with_collation(expr, conn_col)),
                    op: *op,
                    is_all: *is_all,
                    query: query.clone(),
                    collation,
                }
            }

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
            | ExecExpr::QuantifiedSubquery { .. }
            | ExecExpr::ExistsSubquery { .. } => true,
            ExecExpr::And(v)
            | ExecExpr::Or(v)
            | ExecExpr::Coalesce(v)
            | ExecExpr::Function { args: v, .. }
            | ExecExpr::StoredFunction { args: v, .. }
            | ExecExpr::TupleInPrepared { exprs: v, .. } => v.iter().any(Self::contains_subquery),
            // Bound already: nothing left to materialize
            ExecExpr::Correlated { .. } => false,
            ExecExpr::Awaits(expr) => expr.contains_subquery(),
            ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::QuantifiedList { expr, .. }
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
                ..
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
            | ExecExpr::SystemVariable { .. }
            | ExecExpr::WindowFunction => false,
        }
    }

    /// True if this expression (or any nested subquery) invokes a function
    /// matched by `is_stored_fn`.
    pub fn contains_stored_function(&self, is_stored_fn: &impl Fn(&str) -> bool) -> bool {
        match self {
            ExecExpr::StoredFunction { .. } => true,
            ExecExpr::Function { name, args, .. } => {
                is_stored_fn(name)
                    || args
                        .iter()
                        .any(|a| a.contains_stored_function(is_stored_fn))
            }
            ExecExpr::ScalarSubquery { query } | ExecExpr::ExistsSubquery { query, .. } => {
                resolved_query_has_stored_function(query, is_stored_fn)
            }
            ExecExpr::InSubquery { expr, query, .. }
            | ExecExpr::QuantifiedSubquery { expr, query, .. } => {
                expr.contains_stored_function(is_stored_fn)
                    || resolved_query_has_stored_function(query, is_stored_fn)
            }
            ExecExpr::Correlated { test, query, .. } => {
                let in_expr = match test {
                    SubqueryTest::In { expr, .. } | SubqueryTest::Quantified { expr, .. } => {
                        expr.contains_stored_function(is_stored_fn)
                    }
                    SubqueryTest::TupleIn { exprs, .. } | SubqueryTest::RowCmp { exprs, .. } => {
                        exprs
                            .iter()
                            .any(|e| e.contains_stored_function(is_stored_fn))
                    }
                    SubqueryTest::Scalar | SubqueryTest::Exists { .. } => false,
                };
                in_expr || resolved_query_has_stored_function(query, is_stored_fn)
            }
            ExecExpr::Awaits(expr)
            | ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::QuantifiedList { expr, .. }
            | ExecExpr::Regex { expr, .. }
            | ExecExpr::Cast { expr, .. } => expr.contains_stored_function(is_stored_fn),
            ExecExpr::And(v)
            | ExecExpr::Or(v)
            | ExecExpr::Coalesce(v)
            | ExecExpr::TupleInPrepared { exprs: v, .. } => {
                v.iter().any(|e| e.contains_stored_function(is_stored_fn))
            }
            ExecExpr::BinaryOp { left, right, .. } => {
                left.contains_stored_function(is_stored_fn)
                    || right.contains_stored_function(is_stored_fn)
            }
            ExecExpr::Between {
                expr, low, high, ..
            } => {
                expr.contains_stored_function(is_stored_fn)
                    || low.contains_stored_function(is_stored_fn)
                    || high.contains_stored_function(is_stored_fn)
            }
            ExecExpr::InParameterized {
                expr, items: list, ..
            }
            | ExecExpr::InDynamic { expr, list, .. } => {
                expr.contains_stored_function(is_stored_fn)
                    || list
                        .iter()
                        .any(|e| e.contains_stored_function(is_stored_fn))
            }
            ExecExpr::If {
                cond,
                then_expr,
                else_expr,
            } => {
                cond.contains_stored_function(is_stored_fn)
                    || then_expr.contains_stored_function(is_stored_fn)
                    || else_expr.contains_stored_function(is_stored_fn)
            }
            ExecExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                operand
                    .as_ref()
                    .is_some_and(|e| e.contains_stored_function(is_stored_fn))
                    || conditions
                        .iter()
                        .any(|e| e.contains_stored_function(is_stored_fn))
                    || results
                        .iter()
                        .any(|e| e.contains_stored_function(is_stored_fn))
                    || else_result
                        .as_ref()
                        .is_some_and(|e| e.contains_stored_function(is_stored_fn))
            }
            ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::Column(_)
            | ExecExpr::UserVariable(_)
            | ExecExpr::SystemVariable { .. }
            | ExecExpr::WindowFunction => false,
        }
    }

    /// True if evaluating this expression may wait: it has a subquery that
    /// depends on the row (a correlated one, bound or not yet bound), calls
    /// `SLEEP`/`GET_LOCK`, or invokes a stored function. Such an expression
    /// is evaluated by awaiting it.
    pub fn contains_awaiting(&self) -> bool {
        match self {
            ExecExpr::Correlated { .. } | ExecExpr::StoredFunction { .. } | ExecExpr::Awaits(_) => {
                true
            }
            ExecExpr::ScalarSubquery { query } | ExecExpr::ExistsSubquery { query, .. } => {
                query_has_outer_refs(query)
            }
            ExecExpr::InSubquery { expr, query, .. }
            | ExecExpr::QuantifiedSubquery { expr, query, .. } => {
                expr.contains_awaiting() || query_has_outer_refs(query)
            }
            ExecExpr::Function {
                name_upper, args, ..
            } => {
                matches!(name_upper.as_str(), "SLEEP" | "GET_LOCK")
                    || args.iter().any(Self::contains_awaiting)
            }
            ExecExpr::And(v)
            | ExecExpr::Or(v)
            | ExecExpr::Coalesce(v)
            | ExecExpr::TupleInPrepared { exprs: v, .. } => v.iter().any(Self::contains_awaiting),
            ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::QuantifiedList { expr, .. }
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
                ..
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
            | ExecExpr::SystemVariable { .. }
            | ExecExpr::WindowFunction => false,
        }
    }

    /// True if evaluating this expression has observable side effects (user
    /// locks, stored functions, `SLEEP`, user-variable assignment, or
    /// `LAST_INSERT_ID(x)`), requiring row-by-row evaluation in `Project` so
    /// `INSERT ... SELECT` and `LIMIT` stop evaluating at the exact row.
    pub fn has_side_effects(&self) -> bool {
        match self {
            ExecExpr::Assign { .. }
            | ExecExpr::StoredFunction { .. }
            | ExecExpr::Correlated { .. } => true,
            ExecExpr::Awaits(inner) => inner.has_side_effects(),
            ExecExpr::Function {
                name_upper, args, ..
            } => {
                matches!(
                    name_upper.as_str(),
                    "GET_LOCK" | "RELEASE_LOCK" | "RELEASE_ALL_LOCKS" | "SLEEP" | "LAST_INSERT_ID"
                ) || args.iter().any(Self::has_side_effects)
            }
            ExecExpr::And(v)
            | ExecExpr::Or(v)
            | ExecExpr::Coalesce(v)
            | ExecExpr::TupleInPrepared { exprs: v, .. } => v.iter().any(Self::has_side_effects),
            ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::QuantifiedList { expr, .. }
            | ExecExpr::InSubquery { expr, .. }
            | ExecExpr::QuantifiedSubquery { expr, .. }
            | ExecExpr::Regex { expr, .. }
            | ExecExpr::Cast { expr, .. } => expr.has_side_effects(),
            ExecExpr::BinaryOp { left, right, .. } => {
                left.has_side_effects() || right.has_side_effects()
            }
            ExecExpr::Between {
                expr, low, high, ..
            } => expr.has_side_effects() || low.has_side_effects() || high.has_side_effects(),
            ExecExpr::InParameterized {
                expr, items: list, ..
            }
            | ExecExpr::InDynamic { expr, list, .. } => {
                expr.has_side_effects() || list.iter().any(Self::has_side_effects)
            }
            ExecExpr::If {
                cond,
                then_expr,
                else_expr,
            } => {
                cond.has_side_effects()
                    || then_expr.has_side_effects()
                    || else_expr.has_side_effects()
            }
            ExecExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                operand.as_ref().is_some_and(|e| e.has_side_effects())
                    || conditions.iter().any(Self::has_side_effects)
                    || results.iter().any(Self::has_side_effects)
                    || else_result.as_ref().is_some_and(|e| e.has_side_effects())
            }
            ExecExpr::ScalarSubquery { .. }
            | ExecExpr::ExistsSubquery { .. }
            | ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::Column(_)
            | ExecExpr::UserVariable(_)
            | ExecExpr::SystemVariable { .. }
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
            | ExecExpr::Function { args: v, .. }
            | ExecExpr::StoredFunction { args: v, .. }
            | ExecExpr::TupleInPrepared { exprs: v, .. } => v.iter().any(Self::contains_param_in),
            ExecExpr::Correlated { test, .. } => match test {
                SubqueryTest::In { expr, .. } | SubqueryTest::Quantified { expr, .. } => {
                    expr.contains_param_in()
                }
                SubqueryTest::TupleIn { exprs, .. } | SubqueryTest::RowCmp { exprs, .. } => {
                    exprs.iter().any(Self::contains_param_in)
                }
                SubqueryTest::Scalar | SubqueryTest::Exists { .. } => false,
            },
            ExecExpr::Awaits(expr) => expr.contains_param_in(),
            ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::QuantifiedList { expr, .. }
            | ExecExpr::InSubquery { expr, .. }
            | ExecExpr::QuantifiedSubquery { expr, .. }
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
                ..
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
            | ExecExpr::SystemVariable { .. }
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
            | ExecExpr::Function { args: v, .. }
            | ExecExpr::StoredFunction { args: v, .. }
            | ExecExpr::TupleInPrepared { exprs: v, .. } => {
                for e in v {
                    e.collect_columns(out);
                }
            }
            ExecExpr::Correlated { test, query, .. } => {
                match test {
                    SubqueryTest::In { expr, .. } | SubqueryTest::Quantified { expr, .. } => {
                        expr.collect_columns(out);
                    }
                    SubqueryTest::TupleIn { exprs, .. } | SubqueryTest::RowCmp { exprs, .. } => {
                        for e in exprs {
                            e.collect_columns(out);
                        }
                    }
                    SubqueryTest::Scalar | SubqueryTest::Exists { .. } => {}
                }
                collect_outer_refs_in_query(query, out);
            }
            ExecExpr::Awaits(expr) => expr.collect_columns(out),
            ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::QuantifiedList { expr, .. }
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
                ..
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
                collect_outer_refs_in_query(query, out);
            }
            ExecExpr::InSubquery { expr, query, .. }
            | ExecExpr::QuantifiedSubquery { expr, query, .. } => {
                expr.collect_columns(out);
                collect_outer_refs_in_query(query, out);
            }
            ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::UserVariable(_)
            | ExecExpr::SystemVariable { .. }
            | ExecExpr::WindowFunction => {}
        }
    }

    /// Collect all system variables referenced anywhere in this expression
    /// (including nested subqueries) so `QueryEngine` can snapshot their live
    /// values once per statement execution.
    pub fn collect_sysvars(&self, out: &mut Vec<(crate::sql::SysVarScope, crate::sql::SysVar)>) {
        match self {
            ExecExpr::SystemVariable { var, scope, .. } => {
                let entry = (*scope, *var);
                if !out.contains(&entry) {
                    out.push(entry);
                }
            }
            ExecExpr::And(v)
            | ExecExpr::Or(v)
            | ExecExpr::Coalesce(v)
            | ExecExpr::Function { args: v, .. }
            | ExecExpr::StoredFunction { args: v, .. }
            | ExecExpr::TupleInPrepared { exprs: v, .. } => {
                for e in v {
                    e.collect_sysvars(out);
                }
            }
            ExecExpr::Correlated { test, query, .. } => {
                match test {
                    SubqueryTest::In { expr, .. } | SubqueryTest::Quantified { expr, .. } => {
                        expr.collect_sysvars(out);
                    }
                    SubqueryTest::TupleIn { exprs, .. } | SubqueryTest::RowCmp { exprs, .. } => {
                        for e in exprs {
                            e.collect_sysvars(out);
                        }
                    }
                    SubqueryTest::Scalar | SubqueryTest::Exists { .. } => {}
                }
                collect_sysvars_in_query(query, out);
            }
            ExecExpr::Awaits(expr)
            | ExecExpr::Assign { expr, .. }
            | ExecExpr::UnaryOp { expr, .. }
            | ExecExpr::IsNull { expr, .. }
            | ExecExpr::BooleanTest { expr, .. }
            | ExecExpr::InPrepared { expr, .. }
            | ExecExpr::QuantifiedList { expr, .. }
            | ExecExpr::Regex { expr, .. }
            | ExecExpr::Cast { expr, .. } => expr.collect_sysvars(out),
            ExecExpr::BinaryOp { left, right, .. } => {
                left.collect_sysvars(out);
                right.collect_sysvars(out);
            }
            ExecExpr::Between {
                expr, low, high, ..
            } => {
                expr.collect_sysvars(out);
                low.collect_sysvars(out);
                high.collect_sysvars(out);
            }
            ExecExpr::InDynamic { expr, list, .. } => {
                expr.collect_sysvars(out);
                for item in list {
                    item.collect_sysvars(out);
                }
            }
            ExecExpr::InParameterized { expr, items, .. } => {
                expr.collect_sysvars(out);
                for item in items {
                    item.collect_sysvars(out);
                }
            }
            ExecExpr::If {
                cond,
                then_expr,
                else_expr,
            } => {
                cond.collect_sysvars(out);
                then_expr.collect_sysvars(out);
                else_expr.collect_sysvars(out);
            }
            ExecExpr::Case {
                operand,
                conditions,
                results,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    op.collect_sysvars(out);
                }
                for c in conditions {
                    c.collect_sysvars(out);
                }
                for r in results {
                    r.collect_sysvars(out);
                }
                if let Some(el) = else_result {
                    el.collect_sysvars(out);
                }
            }
            ExecExpr::ScalarSubquery { query } | ExecExpr::ExistsSubquery { query, .. } => {
                collect_sysvars_in_query(query, out);
            }
            ExecExpr::InSubquery { expr, query, .. }
            | ExecExpr::QuantifiedSubquery { expr, query, .. } => {
                expr.collect_sysvars(out);
                collect_sysvars_in_query(query, out);
            }
            ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::Column(_)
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
                collation,
            } => {
                let bound_lhs = Box::new(expr.bind_param_in_ctx(ctx)?);
                let mut vals = Vec::with_capacity(items.len());
                for item in items {
                    vals.push(evaluate(item, ctx)?);
                }
                Ok(ExecExpr::InPrepared {
                    expr: bound_lhs,
                    set: Arc::new(PreparedInSet::from_datums(&vals, *lhs_is_float, *collation)),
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
            ExecExpr::BinaryOp {
                left,
                op,
                right,
                collation,
            } => Ok(ExecExpr::BinaryOp {
                left: Box::new(left.bind_param_in_ctx(ctx)?),
                op: *op,
                right: Box::new(right.bind_param_in_ctx(ctx)?),
                collation: *collation,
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
                collation,
            } => Ok(ExecExpr::Between {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                low: Box::new(low.bind_param_in_ctx(ctx)?),
                high: Box::new(high.bind_param_in_ctx(ctx)?),
                negated: *negated,
                collation: *collation,
            }),
            ExecExpr::InPrepared { expr, set, negated } => Ok(ExecExpr::InPrepared {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                set: Arc::clone(set),
                negated: *negated,
            }),
            ExecExpr::TupleInPrepared {
                exprs,
                rows,
                negated,
                collation,
            } => Ok(ExecExpr::TupleInPrepared {
                exprs: exprs
                    .iter()
                    .map(|e| e.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
                rows: Arc::clone(rows),
                negated: *negated,
                collation: *collation,
            }),
            ExecExpr::InDynamic {
                expr,
                list,
                negated,
                collation,
            } => Ok(ExecExpr::InDynamic {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                list: list
                    .iter()
                    .map(|i| i.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
                negated: *negated,
                collation: *collation,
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
                collation,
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
                collation: *collation,
            }),
            ExecExpr::Function {
                name,
                name_upper,
                args,
                collation,
            } => Ok(ExecExpr::Function {
                name: name.clone(),
                name_upper: name_upper.clone(),
                args: args
                    .iter()
                    .map(|a| a.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
                collation: *collation,
            }),
            ExecExpr::StoredFunction {
                database,
                name,
                args,
                env,
            } => Ok(ExecExpr::StoredFunction {
                database: database.clone(),
                name: name.clone(),
                args: args
                    .iter()
                    .map(|a| a.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
                env: Arc::clone(env),
            }),
            ExecExpr::Coalesce(args) => Ok(ExecExpr::Coalesce(
                args.iter()
                    .map(|a| a.bind_param_in_ctx(ctx))
                    .collect::<ExecutorResult<Vec<_>>>()?,
            )),
            ExecExpr::Correlated { test, query, env } => Ok(ExecExpr::Correlated {
                test: match test {
                    SubqueryTest::In {
                        expr,
                        negated,
                        collation,
                    } => SubqueryTest::In {
                        expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                        negated: *negated,
                        collation: *collation,
                    },
                    SubqueryTest::TupleIn {
                        exprs,
                        negated,
                        collation,
                    } => SubqueryTest::TupleIn {
                        exprs: exprs
                            .iter()
                            .map(|e| e.bind_param_in_ctx(ctx))
                            .collect::<ExecutorResult<Vec<_>>>()?,
                        negated: *negated,
                        collation: *collation,
                    },
                    SubqueryTest::RowCmp {
                        exprs,
                        op,
                        subquery_on_left,
                        collation,
                    } => SubqueryTest::RowCmp {
                        exprs: exprs
                            .iter()
                            .map(|e| e.bind_param_in_ctx(ctx))
                            .collect::<ExecutorResult<Vec<_>>>()?,
                        op: *op,
                        subquery_on_left: *subquery_on_left,
                        collation: *collation,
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
                collation,
            } => Ok(ExecExpr::InSubquery {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                query: query.clone(),
                negated: *negated,
                lhs_is_float: *lhs_is_float,
                collation: *collation,
            }),
            ExecExpr::QuantifiedSubquery {
                expr,
                op,
                is_all,
                query,
                collation,
            } => Ok(ExecExpr::QuantifiedSubquery {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                op: *op,
                is_all: *is_all,
                query: query.clone(),
                collation: *collation,
            }),
            ExecExpr::QuantifiedList {
                expr,
                op,
                is_all,
                values,
                collation,
            } => Ok(ExecExpr::QuantifiedList {
                expr: Box::new(expr.bind_param_in_ctx(ctx)?),
                op: *op,
                is_all: *is_all,
                values: Arc::clone(values),
                collation: *collation,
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
            | ResolvedExpr::Cast { expr: inner, .. }
            | ResolvedExpr::Collate { expr: inner, .. } => {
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
            ResolvedExpr::Function { args, order_by, .. } => {
                for a in args {
                    stack.push(a);
                }
                for (ob, _) in order_by {
                    stack.push(ob);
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
                collect_outer_refs_in_query(query, out);
            }
            ResolvedExpr::InSubquery {
                expr: inner, query, ..
            }
            | ResolvedExpr::QuantifiedSubquery {
                expr: inner, query, ..
            } => {
                stack.push(inner);
                collect_outer_refs_in_query(query, out);
            }
            ResolvedExpr::Literal(_)
            | ResolvedExpr::UserVariable { .. }
            | ResolvedExpr::SystemVariable { .. } => {}
        }
    }
}

fn collect_sysvars_in_resolved_expr(
    root: &ResolvedExpr,
    out: &mut Vec<(crate::sql::SysVarScope, crate::sql::SysVar)>,
) {
    let mut stack = vec![root];
    while let Some(expr) = stack.pop() {
        match expr {
            ResolvedExpr::SystemVariable { var, scope, .. } => {
                let entry = (*scope, *var);
                if !out.contains(&entry) {
                    out.push(entry);
                }
            }
            ResolvedExpr::BinaryOp { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
            ResolvedExpr::UnaryOp { expr, .. }
            | ResolvedExpr::IsNull { expr, .. }
            | ResolvedExpr::BooleanTest { expr, .. }
            | ResolvedExpr::Cast { expr, .. }
            | ResolvedExpr::Collate { expr, .. } => stack.push(expr),
            ResolvedExpr::Function { args, order_by, .. } => {
                for a in args {
                    stack.push(a);
                }
                for (ob, _) in order_by {
                    stack.push(ob);
                }
            }
            ResolvedExpr::InList { expr, list, .. } => {
                stack.push(expr);
                for item in list {
                    stack.push(item);
                }
            }
            ResolvedExpr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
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
                if let Some(el) = else_result {
                    stack.push(el);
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
                collect_sysvars_in_query(query, out);
            }
            ResolvedExpr::InSubquery { expr, query, .. }
            | ResolvedExpr::QuantifiedSubquery { expr, query, .. } => {
                stack.push(expr);
                collect_sysvars_in_query(query, out);
            }
            ResolvedExpr::Column(_)
            | ResolvedExpr::Literal(_)
            | ResolvedExpr::UserVariable { .. } => {}
        }
    }
}

fn collect_sysvars_in_query(
    query: &crate::planner::logical::ResolvedQuery,
    out: &mut Vec<(crate::sql::SysVarScope, crate::sql::SysVar)>,
) {
    match query {
        crate::planner::logical::ResolvedQuery::Select(select) => {
            collect_sysvars_in_select(select, out);
        }
        crate::planner::logical::ResolvedQuery::Union(u) => {
            collect_sysvars_in_query(&u.left, out);
            collect_sysvars_in_query(&u.right, out);
            for o in &u.order_by {
                collect_sysvars_in_resolved_expr(&o.expr, out);
            }
        }
        crate::planner::logical::ResolvedQuery::RecursiveCte(r) => {
            let entry = (
                crate::sql::SysVarScope::Session,
                crate::sql::SysVar::CteMaxRecursionDepth,
            );
            if !out.contains(&entry) {
                out.push(entry);
            }
            collect_sysvars_in_query(&r.seed, out);
            collect_sysvars_in_query(&r.recursive, out);
        }
        crate::planner::logical::ResolvedQuery::CteWorkTable { .. } => {}
    }
}

fn collect_sysvars_in_select(
    select: &ResolvedSelect,
    out: &mut Vec<(crate::sql::SysVarScope, crate::sql::SysVar)>,
) {
    for item in &select.columns {
        if let crate::planner::logical::ResolvedSelectItem::Expr { expr, .. } = item {
            collect_sysvars_in_resolved_expr(expr, out);
        }
    }
    for tbl in &select.from {
        if let Some(ref inner) = tbl.inner_query {
            collect_sysvars_in_query(inner, out);
        }
        if let Some(ref jt) = tbl.json_table {
            collect_sysvars_in_resolved_expr(&jt.json_expr, out);
        }
    }
    for join in &select.joins {
        if let Some(ref inner) = join.table.inner_query {
            collect_sysvars_in_query(inner, out);
        }
        if let Some(ref jt) = join.table.json_table {
            collect_sysvars_in_resolved_expr(&jt.json_expr, out);
        }
        if let Some(ref cond) = join.condition {
            collect_sysvars_in_resolved_expr(cond, out);
        }
    }
    if let Some(f) = &select.filter {
        collect_sysvars_in_resolved_expr(f, out);
    }
    for g in &select.group_by {
        collect_sysvars_in_resolved_expr(g, out);
    }
    if let Some(h) = &select.having {
        collect_sysvars_in_resolved_expr(h, out);
    }
    for o in &select.order_by {
        collect_sysvars_in_resolved_expr(&o.expr, out);
    }
}

/// Whether `query` uses a column of a query around it: a correlated
/// subquery, run again for each row of the outer query.
pub(crate) fn query_has_outer_refs(query: &crate::planner::logical::ResolvedQuery) -> bool {
    let mut refs = std::collections::BTreeSet::new();
    collect_outer_refs_in_query(query, &mut refs);
    !refs.is_empty()
}

fn collect_outer_refs_in_query(
    query: &crate::planner::logical::ResolvedQuery,
    out: &mut std::collections::BTreeSet<usize>,
) {
    match query {
        crate::planner::logical::ResolvedQuery::Select(select) => {
            collect_outer_refs_in_select(select, out);
        }
        crate::planner::logical::ResolvedQuery::Union(u) => {
            collect_outer_refs_in_query(&u.left, out);
            collect_outer_refs_in_query(&u.right, out);
            for o in &u.order_by {
                collect_resolved_expr_columns_inner(&o.expr, true, out);
            }
        }
        crate::planner::logical::ResolvedQuery::RecursiveCte(r) => {
            collect_outer_refs_in_query(&r.seed, out);
            collect_outer_refs_in_query(&r.recursive, out);
        }
        crate::planner::logical::ResolvedQuery::CteWorkTable { .. } => {}
    }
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
            collect_outer_refs_in_query(inner, out);
        }
        if let Some(ref jt) = tbl.json_table {
            collect_resolved_expr_columns_inner(&jt.json_expr, true, out);
        }
    }
    for join in &select.joins {
        if let Some(ref inner) = join.table.inner_query {
            collect_outer_refs_in_query(inner, out);
        }
        if let Some(ref jt) = join.table.json_table {
            collect_resolved_expr_columns_inner(&jt.json_expr, true, out);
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
fn collect_and_terms(expr: &ResolvedExpr, conn_col: CollationId, out: &mut Vec<ExecExpr>) {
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
            out.push(ExecExpr::compile_with_collation(cur, conn_col));
        }
    }
}

/// Iteratively flatten a tree of `BinaryOp::Or` into left-to-right terms.
fn collect_or_terms(expr: &ResolvedExpr, conn_col: CollationId, out: &mut Vec<ExecExpr>) {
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
            out.push(ExecExpr::compile_with_collation(cur, conn_col));
        }
    }
}

/// Fold a constant literal (or unary `+`/`-` applied to a constant literal) at compile time.
fn try_fold_const(expr: &ResolvedExpr) -> Option<Datum> {
    match expr {
        ResolvedExpr::Collate { expr: inner, .. } => try_fold_const(inner),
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
        ExecExpr::SystemVariable { slot_key, .. } => Ok(ctx
            .vars
            .read()
            .get(slot_key)
            .cloned()
            .unwrap_or(Datum::Null)),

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

        ExecExpr::BinaryOp {
            left,
            op,
            right,
            collation,
        } => {
            let lval = evaluate(left, ctx)?;
            let rval = evaluate(right, ctx)?;
            eval_binary_op_with_flags(op, &lval, &rval, ctx.strict, *collation)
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
            collation,
        } => {
            let val = evaluate(expr, ctx)?;
            let low_val = evaluate(low, ctx)?;
            let high_val = evaluate(high, ctx)?;
            if val.is_null() || low_val.is_null() || high_val.is_null() {
                return Ok(Datum::Null);
            }
            let in_range = val.sql_cmp(&low_val, *collation).is_ge()
                && val.sql_cmp(&high_val, *collation).is_le();
            Ok(Datum::Bool(if *negated { !in_range } else { in_range }))
        }

        ExecExpr::InPrepared { expr, set, negated } => {
            let val = evaluate(expr, ctx)?;
            Ok(set.eval(&val, *negated))
        }

        ExecExpr::TupleInPrepared {
            exprs,
            rows,
            negated,
            collation,
        } => {
            let mut lhs = Vec::with_capacity(exprs.len());
            for e in exprs {
                lhs.push(evaluate(e, ctx)?);
            }
            Ok(eval_tuple_in_rows(&lhs, rows, *negated, *collation))
        }

        ExecExpr::InParameterized {
            expr,
            items,
            negated,
            collation,
            ..
        }
        | ExecExpr::InDynamic {
            expr,
            list: items,
            negated,
            collation,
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
                if val.sql_eq(&item_val, *collation) {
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
            collation,
        } => {
            if let Some(op) = operand {
                let op_val = evaluate(op, ctx)?;
                for (cond, result) in conditions.iter().zip(results.iter()) {
                    let cond_val = evaluate(cond, ctx)?;
                    if !op_val.is_null()
                        && !cond_val.is_null()
                        && op_val.sql_eq(&cond_val, *collation)
                    {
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
            collation,
        } => {
            let mut arg_vals = Vec::with_capacity(args.len());
            for a in args {
                arg_vals.push(evaluate(a, ctx)?);
            }
            eval_function_upper(
                name,
                name_upper,
                &arg_vals,
                Some(ctx.vars),
                *collation,
                ctx.in_check_constraint,
            )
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

        ExecExpr::QuantifiedList {
            expr,
            op,
            is_all,
            values,
            collation,
        } => {
            let left = evaluate(expr, ctx)?;
            quantified_values(&left, *op, *is_all, values, *collation)
        }

        // Materialized, or bound and marked, when the executor is built
        ExecExpr::ScalarSubquery { .. }
        | ExecExpr::InSubquery { .. }
        | ExecExpr::QuantifiedSubquery { .. }
        | ExecExpr::ExistsSubquery { .. }
        | ExecExpr::Correlated { .. }
        | ExecExpr::StoredFunction { .. }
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
                SubqueryTest::TupleIn {
                    exprs,
                    negated,
                    collation,
                } => {
                    let mut lhs = Vec::with_capacity(exprs.len());
                    for e in exprs {
                        lhs.push(eval_part(e, ctx).await?);
                    }
                    let rows = env.tuple_rows(query, ctx.row).await?;
                    Ok(eval_tuple_in_rows(&lhs, &rows, *negated, *collation))
                }
                SubqueryTest::RowCmp {
                    exprs,
                    op,
                    subquery_on_left,
                    collation,
                } => {
                    let mut tuple_vals = Vec::with_capacity(exprs.len());
                    for e in exprs {
                        tuple_vals.push(eval_part(e, ctx).await?);
                    }
                    let rows = env.tuple_rows(query, ctx.row).await?;
                    if rows.len() > 1 {
                        return Err(ExecutorError::mysql(
                            1242,
                            "21000",
                            "Subquery returns more than 1 row",
                        ));
                    }
                    let sub_vals: Vec<Datum> = if let Some(row) = rows.into_iter().next() {
                        row
                    } else {
                        vec![Datum::Null; tuple_vals.len()]
                    };
                    let (lhs, rhs) = if *subquery_on_left {
                        (&sub_vals, &tuple_vals)
                    } else {
                        (&tuple_vals, &sub_vals)
                    };
                    let l_exprs: Vec<ExecExpr> =
                        lhs.iter().cloned().map(ExecExpr::Literal).collect();
                    let r_exprs: Vec<ExecExpr> =
                        rhs.iter().cloned().map(ExecExpr::Literal).collect();
                    let cmp_expr =
                        super::engine::lower_exec_tuple_cmp(&l_exprs, *op, &r_exprs, *collation);
                    evaluate(&cmp_expr, ctx)
                }
                SubqueryTest::In {
                    expr,
                    negated,
                    collation,
                } => {
                    let left = eval_part(expr, ctx).await?;
                    let values = env.values(query, ctx.row).await?;
                    if values.is_empty() {
                        // SQL/MySQL 3VL: `x IN ()` is FALSE and `x NOT IN ()` is TRUE even for NULL.
                        return Ok(Datum::Bool(*negated));
                    }
                    if left.is_null() {
                        return Ok(Datum::Null);
                    }
                    Ok(in_values(&left, &values, *negated, *collation))
                }
                SubqueryTest::Quantified {
                    expr,
                    op,
                    is_all,
                    collation,
                } => {
                    let left = eval_part(expr, ctx).await?;
                    let values = env.values(query, ctx.row).await?;
                    quantified_values(&left, *op, *is_all, &values, *collation)
                }
            },

            ExecExpr::StoredFunction {
                database,
                name,
                args,
                env,
            } => {
                let mut arg_vals = Vec::with_capacity(args.len());
                for a in args {
                    arg_vals.push(eval_part(a, ctx).await?);
                }
                env.call_stored_function(database, name, arg_vals).await
            }

            ExecExpr::Function {
                name,
                name_upper,
                args,
                collation,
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
                eval_function_upper(
                    name,
                    name_upper,
                    &arg_vals,
                    Some(ctx.vars),
                    *collation,
                    ctx.in_check_constraint,
                )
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
                collation,
            } => {
                if let Some(op) = operand {
                    let op_val = eval_part(op, ctx).await?;
                    for (cond, result) in conditions.iter().zip(results.iter()) {
                        let cond_val = eval_part(cond, ctx).await?;
                        if !op_val.is_null()
                            && !cond_val.is_null()
                            && op_val.sql_eq(&cond_val, *collation)
                        {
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
                collation,
                ..
            }
            | ExecExpr::InDynamic {
                expr,
                list,
                negated,
                collation,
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
                    } else if val.sql_eq(&item_val, *collation) {
                        return Ok(Datum::Bool(!*negated));
                    }
                }
                Ok(if has_null {
                    Datum::Null
                } else {
                    Datum::Bool(*negated)
                })
            }

            ExecExpr::BinaryOp {
                left,
                op,
                right,
                collation,
            } => {
                let lval = eval_part(left, ctx).await?;
                let rval = eval_part(right, ctx).await?;
                eval_binary_op_with_flags(op, &lval, &rval, ctx.strict, *collation)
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
                collation,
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
                        collation: *collation,
                    },
                    ctx,
                )
            }
            ExecExpr::InPrepared { expr, set, negated } => {
                let val = eval_part(expr, ctx).await?;
                Ok(set.eval(&val, *negated))
            }
            ExecExpr::TupleInPrepared {
                exprs,
                rows,
                negated,
                collation,
            } => {
                let mut lhs = Vec::with_capacity(exprs.len());
                for e in exprs {
                    lhs.push(eval_part(e, ctx).await?);
                }
                Ok(eval_tuple_in_rows(&lhs, rows, *negated, *collation))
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

            ExecExpr::QuantifiedList {
                expr,
                op,
                is_all,
                values,
                collation,
            } => {
                let left = eval_part(expr, ctx).await?;
                quantified_values(&left, *op, *is_all, values, *collation)
            }

            // Nothing in these waits
            ExecExpr::Literal(_)
            | ExecExpr::Param(_)
            | ExecExpr::Column(_)
            | ExecExpr::UserVariable(_)
            | ExecExpr::SystemVariable { .. }
            | ExecExpr::WindowFunction
            | ExecExpr::ScalarSubquery { .. }
            | ExecExpr::InSubquery { .. }
            | ExecExpr::QuantifiedSubquery { .. }
            | ExecExpr::ExistsSubquery { .. } => evaluate(expr, ctx),
        }
    })
}

/// Evaluate `left <op> ANY|ALL (values)` with exact SQL 3-valued logic.
fn quantified_values(
    left: &Datum,
    op: BinaryOp,
    is_all: bool,
    values: &[Datum],
    collation: CollationId,
) -> ExecutorResult<Datum> {
    if values.is_empty() {
        return Ok(Datum::Bool(is_all));
    }
    let mut saw_null = false;
    for v in values {
        let cmp = super::eval::eval_binary_op_with_flags(
            &op,
            left,
            v,
            StrictFlags::default(),
            collation,
        )?;
        match cmp {
            Datum::Bool(true) if !is_all => return Ok(Datum::Bool(true)),
            Datum::Bool(false) if is_all => return Ok(Datum::Bool(false)),
            Datum::Null => saw_null = true,
            _ => {}
        }
    }
    if saw_null {
        Ok(Datum::Null)
    } else {
        Ok(Datum::Bool(is_all))
    }
}

/// Evaluate `(l1, l2, ...) [NOT] IN (rows)` with exact SQL 3VL semantics.
fn eval_tuple_in_rows(
    lhs: &[Datum],
    rows: &[Vec<Datum>],
    negated: bool,
    collation: CollationId,
) -> Datum {
    if rows.is_empty() {
        return Datum::Bool(negated);
    }
    let mut saw_null = false;
    for r in rows {
        let mut row_null = false;
        let mut row_false = false;
        for (l, rv) in lhs.iter().zip(r.iter()) {
            if l.is_null() || rv.is_null() {
                row_null = true;
            } else if !l.sql_eq(rv, collation) {
                row_false = true;
                break;
            }
        }
        if !row_false {
            if !row_null {
                return Datum::Bool(!negated);
            }
            saw_null = true;
        }
    }
    if saw_null {
        Datum::Null
    } else {
        Datum::Bool(negated)
    }
}

/// `left IN (values)`, `left` not NULL: NULL if it is not found and a value
/// is NULL.
fn in_values(left: &Datum, values: &[Datum], negated: bool, collation: CollationId) -> Datum {
    let mut has_null = false;
    for v in values {
        if v.is_null() {
            has_null = true;
        } else if left.sql_eq(v, collation) {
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
    /// Distinct `(scope, var)` system variables referenced anywhere in this plan.
    /// Empty for queries without `@@var` expressions (zero hot-path overhead).
    pub referenced_sysvars: Vec<(crate::sql::SysVarScope, crate::sql::SysVar)>,
}

impl CompiledPlan {
    /// Whether any expression in this compiled plan (including nested
    /// subqueries) calls a stored function matched by `is_stored_fn`.
    pub fn has_stored_function_call(&self, is_stored_fn: &impl Fn(&str) -> bool) -> bool {
        self.exprs
            .iter()
            .any(|e| e.contains_stored_function(is_stored_fn))
    }

    /// Compile every expression in `physical` in deterministic pre-order under
    /// the default connection collation.
    pub fn compile(physical: PhysicalPlan) -> Self {
        Self::compile_with_collation(physical, CollationId::DEFAULT)
    }

    /// Compile every expression in `physical` in deterministic pre-order under `conn_col`.
    pub fn compile_with_collation(physical: PhysicalPlan, conn_col: CollationId) -> Self {
        let output_columns = physical.output_columns();
        let mut exprs = Vec::new();
        let mut has_subqueries = false;
        let mut has_param_in = false;
        compile_plan_exprs(
            &physical,
            conn_col,
            &mut exprs,
            &mut has_subqueries,
            &mut has_param_in,
        );
        let has_awaiting = exprs.iter().any(|e| e.contains_awaiting());
        let mut referenced_sysvars = Vec::new();
        for e in &exprs {
            e.collect_sysvars(&mut referenced_sysvars);
        }
        if plan_has_recursive_cte(&physical) {
            let entry = (
                crate::sql::SysVarScope::Session,
                crate::sql::SysVar::CteMaxRecursionDepth,
            );
            if !referenced_sysvars.contains(&entry) {
                referenced_sysvars.push(entry);
            }
        }
        Self {
            physical,
            output_columns,
            exprs,
            has_subqueries,
            has_param_in,
            has_awaiting,
            referenced_sysvars,
        }
    }
}

fn plan_has_recursive_cte(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::RecursiveCte { .. } => true,
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::HashAggregate { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::HashDistinct { input }
        | PhysicalPlan::Materialize { input }
        | PhysicalPlan::Window { input, .. } => plan_has_recursive_cte(input),
        PhysicalPlan::NestedLoopJoin { left, right, .. }
        | PhysicalPlan::HashJoin { left, right, .. }
        | PhysicalPlan::Union { left, right, .. } => {
            plan_has_recursive_cte(left) || plan_has_recursive_cte(right)
        }
        PhysicalPlan::InsertSelect { source, .. } | PhysicalPlan::CreateTableAs { source, .. } => {
            plan_has_recursive_cte(source)
        }
        _ => false,
    }
}

fn push_compiled(
    expr: &ResolvedExpr,
    conn_col: CollationId,
    out: &mut Vec<Arc<ExecExpr>>,
    has_subqueries: &mut bool,
    has_param_in: &mut bool,
) {
    let compiled = ExecExpr::compile_with_collation(expr, conn_col);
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
    conn_col: CollationId,
    out: &mut Vec<Arc<ExecExpr>>,
    has_subqueries: &mut bool,
    has_param_in: &mut bool,
) {
    match plan {
        PhysicalPlan::TableScan { filter, .. } => {
            if let Some(f) = filter {
                push_compiled(f, conn_col, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::PointGet {
            key_value,
            remaining_filter,
            ..
        } => {
            push_compiled(key_value, conn_col, out, has_subqueries, has_param_in);
            if let Some(rf) = remaining_filter {
                push_compiled(rf, conn_col, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::MultiGet {
            keys,
            remaining_filter,
            ..
        } => {
            for tuple in keys {
                for expr in tuple {
                    push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
                }
            }
            if let Some(rf) = remaining_filter {
                push_compiled(rf, conn_col, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::RangeScan {
            start_key,
            end_key,
            remaining_filter,
            ..
        } => {
            if let Some(sk) = start_key {
                push_compiled(sk, conn_col, out, has_subqueries, has_param_in);
            }
            if let Some(ek) = end_key {
                push_compiled(ek, conn_col, out, has_subqueries, has_param_in);
            }
            if let Some(rf) = remaining_filter {
                push_compiled(rf, conn_col, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::MultiRange {
            range_source,
            remaining_filter,
            ..
        } => {
            range_source
                .push_exprs(&mut |e| push_compiled(e, conn_col, out, has_subqueries, has_param_in));
            if let Some(rf) = remaining_filter {
                push_compiled(rf, conn_col, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::Filter { input, predicate } => {
            compile_plan_exprs(input, conn_col, out, has_subqueries, has_param_in);
            push_compiled(predicate, conn_col, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::Project { input, expressions } => {
            compile_plan_exprs(input, conn_col, out, has_subqueries, has_param_in);
            for (expr, _) in expressions {
                push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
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
            compile_plan_exprs(left, conn_col, out, has_subqueries, has_param_in);
            compile_plan_exprs(right, conn_col, out, has_subqueries, has_param_in);
            if let Some(c) = condition {
                push_compiled(c, conn_col, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::HashAggregate {
            input,
            group_by,
            aggregates,
            ..
        } => {
            compile_plan_exprs(input, conn_col, out, has_subqueries, has_param_in);
            for g in group_by {
                push_compiled(g, conn_col, out, has_subqueries, has_param_in);
            }
            for (agg, _) in aggregates {
                for arg in &agg.args {
                    push_compiled(arg, conn_col, out, has_subqueries, has_param_in);
                }
                for (ob, _) in &agg.order_by {
                    push_compiled(ob, conn_col, out, has_subqueries, has_param_in);
                }
            }
        }
        PhysicalPlan::Sort {
            input, order_by, ..
        } => {
            compile_plan_exprs(input, conn_col, out, has_subqueries, has_param_in);
            for (expr, _) in order_by {
                if matches!(
                    expr,
                    ResolvedExpr::Column(c)
                        if c.type_meta.text_kind == crate::catalog::TextKind::Time
                ) {
                    let compiled = ExecExpr::Function {
                        name: "__TIME_TO_SORT_INT".to_string(),
                        name_upper: "__TIME_TO_SORT_INT".to_string(),
                        args: vec![ExecExpr::compile_with_collation(expr, conn_col)],
                        collation: conn_col,
                    };
                    out.push(Arc::new(compiled));
                } else {
                    push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
                }
            }
        }
        PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::HashDistinct { input }
        | PhysicalPlan::Materialize { input } => {
            compile_plan_exprs(input, conn_col, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::Union { left, right, .. } => {
            compile_plan_exprs(left, conn_col, out, has_subqueries, has_param_in);
            compile_plan_exprs(right, conn_col, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::RecursiveCte {
            seed, recursive, ..
        } => {
            compile_plan_exprs(seed, conn_col, out, has_subqueries, has_param_in);
            compile_plan_exprs(recursive, conn_col, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::Window {
            input,
            window_funcs,
        } => {
            compile_plan_exprs(input, conn_col, out, has_subqueries, has_param_in);
            for wf in window_funcs {
                for a in &wf.args {
                    push_compiled(a, conn_col, out, has_subqueries, has_param_in);
                }
                for p in &wf.partition_by {
                    push_compiled(p, conn_col, out, has_subqueries, has_param_in);
                }
                for (o, _) in &wf.order_by {
                    push_compiled(o, conn_col, out, has_subqueries, has_param_in);
                }
            }
        }
        PhysicalPlan::Insert {
            values,
            on_duplicate,
            view_checks,
            ..
        } => {
            for row in values {
                for expr in row {
                    push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
                }
            }
            for (_, expr) in on_duplicate {
                push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
            }
            for (_, expr) in view_checks {
                push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::InsertSelect {
            source,
            on_duplicate,
            view_checks,
            ..
        } => {
            compile_plan_exprs(source, conn_col, out, has_subqueries, has_param_in);
            for (_, expr) in on_duplicate {
                push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
            }
            for (_, expr) in view_checks {
                push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
            }
        }
        PhysicalPlan::CreateTableAs { source, .. } => {
            compile_plan_exprs(source, conn_col, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::Update {
            assignments,
            filter,
            key_value,
            multi_keys,
            index_scan,
            order_by,
            view_checks,
            ..
        } => {
            for (_, expr) in assignments {
                push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
            }
            if let Some(f) = filter {
                push_compiled(f, conn_col, out, has_subqueries, has_param_in);
            }
            if let Some(kv) = key_value {
                push_compiled(kv, conn_col, out, has_subqueries, has_param_in);
            }
            for tuple in multi_keys {
                for expr in tuple {
                    push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
                }
            }
            if let Some(scan) = index_scan {
                scan.range_source.push_exprs(&mut |e| {
                    push_compiled(e, conn_col, out, has_subqueries, has_param_in)
                });
            }
            for (o, _) in order_by {
                if matches!(
                    o,
                    ResolvedExpr::Column(c)
                        if c.type_meta.text_kind == crate::catalog::TextKind::Time
                ) {
                    let compiled = ExecExpr::Function {
                        name: "__TIME_TO_SORT_INT".to_string(),
                        name_upper: "__TIME_TO_SORT_INT".to_string(),
                        args: vec![ExecExpr::compile_with_collation(o, conn_col)],
                        collation: conn_col,
                    };
                    out.push(Arc::new(compiled));
                } else {
                    push_compiled(o, conn_col, out, has_subqueries, has_param_in);
                }
            }
            for (_, expr) in view_checks {
                push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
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
                push_compiled(f, conn_col, out, has_subqueries, has_param_in);
            }
            if let Some(kv) = key_value {
                push_compiled(kv, conn_col, out, has_subqueries, has_param_in);
            }
            for tuple in multi_keys {
                for expr in tuple {
                    push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
                }
            }
            if let Some(scan) = index_scan {
                scan.range_source.push_exprs(&mut |e| {
                    push_compiled(e, conn_col, out, has_subqueries, has_param_in)
                });
            }
            for (o, _) in order_by {
                if matches!(
                    o,
                    ResolvedExpr::Column(c)
                        if c.type_meta.text_kind == crate::catalog::TextKind::Time
                ) {
                    let compiled = ExecExpr::Function {
                        name: "__TIME_TO_SORT_INT".to_string(),
                        name_upper: "__TIME_TO_SORT_INT".to_string(),
                        args: vec![ExecExpr::compile_with_collation(o, conn_col)],
                        collation: conn_col,
                    };
                    out.push(Arc::new(compiled));
                } else {
                    push_compiled(o, conn_col, out, has_subqueries, has_param_in);
                }
            }
        }
        PhysicalPlan::MultiDelete { source, .. } => {
            compile_plan_exprs(source, conn_col, out, has_subqueries, has_param_in);
        }
        PhysicalPlan::MultiUpdate {
            source, targets, ..
        } => {
            compile_plan_exprs(source, conn_col, out, has_subqueries, has_param_in);
            for target in targets {
                for (_, expr) in &target.assignments {
                    push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
                }
                for (_, expr) in &target.view_checks {
                    push_compiled(expr, conn_col, out, has_subqueries, has_param_in);
                }
            }
        }
        PhysicalPlan::JsonTable { table, .. } => {
            push_compiled(
                &table.json_expr,
                conn_col,
                out,
                has_subqueries,
                has_param_in,
            );
        }
        PhysicalPlan::JsonTableJoin {
            left,
            table,
            condition,
            ..
        } => {
            compile_plan_exprs(left, conn_col, out, has_subqueries, has_param_in);
            push_compiled(
                &table.json_expr,
                conn_col,
                out,
                has_subqueries,
                has_param_in,
            );
            if let Some(cond) = condition {
                push_compiled(cond, conn_col, out, has_subqueries, has_param_in);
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
        | PhysicalPlan::CheckTable { .. }
        | PhysicalPlan::CteWorkTable { .. } => {}
    }
}

fn resolved_expr_has_stored_function(
    expr: &ResolvedExpr,
    is_stored_fn: &impl Fn(&str) -> bool,
) -> bool {
    match expr {
        ResolvedExpr::Function {
            name,
            args,
            order_by,
            ..
        } => {
            is_stored_fn(name)
                || args
                    .iter()
                    .any(|a| resolved_expr_has_stored_function(a, is_stored_fn))
                || order_by
                    .iter()
                    .any(|(o, _)| resolved_expr_has_stored_function(o, is_stored_fn))
        }
        ResolvedExpr::ScalarSubquery { query, .. } | ResolvedExpr::ExistsSubquery { query, .. } => {
            resolved_query_has_stored_function(query, is_stored_fn)
        }
        ResolvedExpr::InSubquery { expr, query, .. }
        | ResolvedExpr::QuantifiedSubquery { expr, query, .. } => {
            resolved_expr_has_stored_function(expr, is_stored_fn)
                || resolved_query_has_stored_function(query, is_stored_fn)
        }
        ResolvedExpr::BinaryOp { left, right, .. } => {
            resolved_expr_has_stored_function(left, is_stored_fn)
                || resolved_expr_has_stored_function(right, is_stored_fn)
        }
        ResolvedExpr::UnaryOp { expr, .. }
        | ResolvedExpr::IsNull { expr, .. }
        | ResolvedExpr::BooleanTest { expr, .. }
        | ResolvedExpr::Cast { expr, .. }
        | ResolvedExpr::Collate { expr, .. } => {
            resolved_expr_has_stored_function(expr, is_stored_fn)
        }
        ResolvedExpr::Between {
            expr, low, high, ..
        } => {
            resolved_expr_has_stored_function(expr, is_stored_fn)
                || resolved_expr_has_stored_function(low, is_stored_fn)
                || resolved_expr_has_stored_function(high, is_stored_fn)
        }
        ResolvedExpr::InList { expr, list, .. } => {
            resolved_expr_has_stored_function(expr, is_stored_fn)
                || list
                    .iter()
                    .any(|e| resolved_expr_has_stored_function(e, is_stored_fn))
        }
        ResolvedExpr::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => {
            operand
                .as_ref()
                .is_some_and(|e| resolved_expr_has_stored_function(e, is_stored_fn))
                || conditions
                    .iter()
                    .any(|e| resolved_expr_has_stored_function(e, is_stored_fn))
                || results
                    .iter()
                    .any(|e| resolved_expr_has_stored_function(e, is_stored_fn))
                || else_result
                    .as_ref()
                    .is_some_and(|e| resolved_expr_has_stored_function(e, is_stored_fn))
        }
        ResolvedExpr::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => {
            args.iter()
                .chain(partition_by)
                .any(|e| resolved_expr_has_stored_function(e, is_stored_fn))
                || order_by
                    .iter()
                    .any(|(o, _)| resolved_expr_has_stored_function(o, is_stored_fn))
        }
        ResolvedExpr::Column(_)
        | ResolvedExpr::Literal(_)
        | ResolvedExpr::UserVariable { .. }
        | ResolvedExpr::SystemVariable { .. } => false,
    }
}

fn resolved_query_has_stored_function(
    query: &crate::planner::logical::ResolvedQuery,
    is_stored_fn: &impl Fn(&str) -> bool,
) -> bool {
    match query {
        crate::planner::logical::ResolvedQuery::Select(sel) => {
            sel.columns.iter().any(|c| match c {
                crate::planner::logical::ResolvedSelectItem::Expr { expr, .. } => {
                    resolved_expr_has_stored_function(expr, is_stored_fn)
                }
                crate::planner::logical::ResolvedSelectItem::Columns(_) => false,
            }) || sel.from.iter().any(|t| {
                t.inner_query
                    .as_ref()
                    .is_some_and(|q| resolved_query_has_stored_function(q, is_stored_fn))
                    || t.json_table.as_ref().is_some_and(|jt| {
                        resolved_expr_has_stored_function(&jt.json_expr, is_stored_fn)
                    })
            }) || sel.joins.iter().any(|j| {
                j.table
                    .inner_query
                    .as_ref()
                    .is_some_and(|q| resolved_query_has_stored_function(q, is_stored_fn))
                    || j.table.json_table.as_ref().is_some_and(|jt| {
                        resolved_expr_has_stored_function(&jt.json_expr, is_stored_fn)
                    })
                    || j.condition
                        .as_ref()
                        .is_some_and(|e| resolved_expr_has_stored_function(e, is_stored_fn))
            }) || sel
                .filter
                .as_ref()
                .is_some_and(|e| resolved_expr_has_stored_function(e, is_stored_fn))
                || sel
                    .having
                    .as_ref()
                    .is_some_and(|e| resolved_expr_has_stored_function(e, is_stored_fn))
                || sel
                    .group_by
                    .iter()
                    .any(|e| resolved_expr_has_stored_function(e, is_stored_fn))
                || sel
                    .order_by
                    .iter()
                    .any(|o| resolved_expr_has_stored_function(&o.expr, is_stored_fn))
        }
        crate::planner::logical::ResolvedQuery::Union(u) => {
            resolved_query_has_stored_function(&u.left, is_stored_fn)
                || resolved_query_has_stored_function(&u.right, is_stored_fn)
                || u.order_by
                    .iter()
                    .any(|o| resolved_expr_has_stored_function(&o.expr, is_stored_fn))
        }
        crate::planner::logical::ResolvedQuery::RecursiveCte(r) => {
            resolved_query_has_stored_function(&r.seed, is_stored_fn)
                || resolved_query_has_stored_function(&r.recursive, is_stored_fn)
        }
        crate::planner::logical::ResolvedQuery::CteWorkTable { .. } => false,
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
        let s1 = PreparedInSet::from_datums(
            &[Datum::Int(42), Datum::Int(42)],
            false,
            CollationId::DEFAULT,
        );
        assert!(matches!(s1.exact, InLookup::Single(_)));
        assert_eq!(s1.eval(&Datum::Int(42), false), Datum::Bool(true));
        assert_eq!(s1.eval(&Datum::Int(7), false), Datum::Bool(false));

        // Tier 2: SortedArray (<= 32)
        let v16: Vec<Datum> = (0..16).map(Datum::Int).collect();
        let s2 = PreparedInSet::from_datums(&v16, false, CollationId::DEFAULT);
        assert!(matches!(s2.exact, InLookup::SortedArray(_)));
        assert_eq!(s2.eval(&Datum::Int(15), false), Datum::Bool(true));
        assert_eq!(s2.eval(&Datum::Int(16), false), Datum::Bool(false));

        // Tier 3: HashSet (> 32)
        let v64: Vec<Datum> = (0..64).map(Datum::Int).collect();
        let s3 = PreparedInSet::from_datums(&v64, false, CollationId::DEFAULT);
        assert!(matches!(s3.exact, InLookup::HashSet(_)));
        assert_eq!(s3.eval(&Datum::Int(63), false), Datum::Bool(true));
        assert_eq!(s3.eval(&Datum::Int(64), false), Datum::Bool(false));

        // Memory-cap degradation: tight byte budget forces SortedArray fallback
        let s_capped_bytes = PreparedInSet::from_datums_with_limits(
            &v64,
            false,
            CollationId::DEFAULT,
            MAX_IN_HASH_ENTRIES,
            128,
        );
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
        let s_capped_entries = PreparedInSet::from_datums_with_limits(
            &v64,
            false,
            CollationId::DEFAULT,
            40,
            MAX_IN_HASH_BYTES,
        );
        assert!(matches!(s_capped_entries.exact, InLookup::SortedArray(_)));
        assert_eq!(
            s_capped_entries.eval(&Datum::Int(0), false),
            Datum::Bool(true)
        );
    }

    #[test]
    fn test_prepared_in_set_nulls_and_cross_type_numerics() {
        // 3VL NULL handling
        let set = PreparedInSet::from_datums(
            &[Datum::Int(1), Datum::Null, Datum::Int(3)],
            false,
            CollationId::DEFAULT,
        );
        assert_eq!(set.eval(&Datum::Int(1), false), Datum::Bool(true));
        assert_eq!(set.eval(&Datum::Int(2), false), Datum::Null);
        assert_eq!(set.eval(&Datum::Int(1), true), Datum::Bool(false));
        assert_eq!(set.eval(&Datum::Int(2), true), Datum::Null);
        assert_eq!(set.eval(&Datum::Null, false), Datum::Null);
        assert_eq!(set.eval(&Datum::Null, true), Datum::Null);

        // Empty list (e.g., empty IN subquery)
        let empty = PreparedInSet::from_datums(&[], false, CollationId::DEFAULT);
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
            CollationId::DEFAULT,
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
            collation: CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let regex_expr = ResolvedExpr::Function {
            name: "REGEXP".to_string(),
            args: vec![
                col,
                ResolvedExpr::Literal(Literal::String("^foo[0-9]+$".to_string())),
            ],
            distinct: false,
            separator: None,
            order_by: Vec::new(),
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
            collation: CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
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
}
