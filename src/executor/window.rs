//! Window function executor.
//!
//! Hardware-aligned O(N) SoA window evaluation:
//! - Pre-evaluates all window expressions into contiguous per-expression slices.
//! - Groups rows by canonical partition key and sorts each partition once.
//! - Precomputes peer-group boundaries `(peer_start, peer_end)` in O(N).
//! - Precomputes frame intervals `(frame_start, frame_end_excl)` in O(N) for
//!   both `ROWS` and `RANGE` frames (honoring the MySQL 8.0 default frame:
//!   `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` when `ORDER BY` is
//!   present, and whole partition otherwise).
//! - Evaluates `COUNT`, `SUM`, `AVG` via O(N) prefix sums (exact `i128` for
//!   integer partitions), `MIN` / `MAX` via an O(N) monotonic deque, and
//!   ranking/navigation functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`,
//!   `PERCENT_RANK`, `CUME_DIST`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`,
//!   `NTH_VALUE`) in O(N).

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use async_trait::async_trait;

use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::key::CanonicalKey;
use super::row::Row;
use crate::collation::CollationId;
use crate::executor::datum::Datum;
use crate::planner::logical::{WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFuncDesc};
use crate::server::session::UserVariables;

use super::Executor;

/// Precompiled window function descriptor.
pub struct CompiledWindowFunc {
    pub name: String,
    pub args: Vec<Arc<ExecExpr>>,
    pub arg_collation: CollationId,
    pub partition_by: Vec<Arc<ExecExpr>>,
    pub partition_collations: Vec<CollationId>,
    pub order_by: Vec<(Arc<ExecExpr>, bool, CollationId)>,
    pub frame: Option<WindowFrame>,
}

/// A window function executor
pub struct Window {
    input: Box<dyn Executor>,
    window_funcs: Vec<CompiledWindowFunc>,
    params: Arc<[Datum]>,
    user_variables: UserVariables,
    /// Buffered output rows (computed in open())
    output: Vec<Row>,
    output_idx: usize,
}

impl Window {
    pub fn new(
        input: Box<dyn Executor>,
        window_funcs: Vec<WindowFuncDesc>,
        user_variables: UserVariables,
    ) -> Self {
        let compiled = window_funcs
            .into_iter()
            .map(|wf| CompiledWindowFunc {
                name: wf.name,
                arg_collation: wf.args.first().map_or(CollationId::DEFAULT, |a| {
                    a.expr_collation(CollationId::DEFAULT)
                }),
                args: wf.args.iter().map(ExecExpr::compile_arc).collect(),
                partition_collations: wf
                    .partition_by
                    .iter()
                    .map(|p| p.expr_collation(CollationId::DEFAULT))
                    .collect(),
                partition_by: wf.partition_by.iter().map(ExecExpr::compile_arc).collect(),
                order_by: wf
                    .order_by
                    .iter()
                    .map(|(e, asc)| {
                        (
                            ExecExpr::compile_arc(e),
                            *asc,
                            e.expr_collation(CollationId::DEFAULT),
                        )
                    })
                    .collect(),
                frame: wf.frame,
            })
            .collect();
        Self::from_compiled(input, compiled, empty_params(), user_variables)
    }

    pub fn from_compiled(
        input: Box<dyn Executor>,
        window_funcs: Vec<CompiledWindowFunc>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
    ) -> Self {
        Window {
            input,
            window_funcs,
            params,
            user_variables,
            output: Vec::new(),
            output_idx: 0,
        }
    }
}

/// Precompute peer-group `[peer_start[p], peer_end[p]]` (both inclusive) for
/// every position `p` in a sorted partition of length `n`.
fn compute_peer_groups<'a, F>(
    partition: &[usize],
    order_by: &[(Arc<ExecExpr>, bool, CollationId)],
    eval_row: &F,
) -> (Vec<usize>, Vec<usize>)
where
    F: Fn(&Arc<ExecExpr>, usize) -> &'a Datum,
{
    let n = partition.len();
    if n == 0 {
        return (Vec::new(), Vec::new());
    }
    if order_by.is_empty() {
        return (vec![0; n], vec![n - 1; n]);
    }

    let mut peer_start = vec![0usize; n];
    let mut peer_end = vec![0usize; n];
    let mut g_start = 0usize;
    while g_start < n {
        let mut g_end = g_start;
        while g_end + 1 < n {
            let a = partition[g_start];
            let b = partition[g_end + 1];
            let same = order_by.iter().all(|(expr, _, col)| {
                let va = eval_row(expr, a);
                let vb = eval_row(expr, b);
                va.cmp_collated(vb, *col).is_eq()
            });
            if same {
                g_end += 1;
            } else {
                break;
            }
        }
        for p in g_start..=g_end {
            peer_start[p] = g_start;
            peer_end[p] = g_end;
        }
        g_start = g_end + 1;
    }
    (peer_start, peer_end)
}

/// Resolve the effective window frame for a window function per MySQL 8.0 / SQL standard:
/// - Explicit frame if specified.
/// - `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` when `ORDER BY` is present.
/// - `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` when `ORDER BY` is absent.
#[inline]
fn effective_frame(wf: &CompiledWindowFunc) -> WindowFrame {
    wf.frame.unwrap_or(if wf.order_by.is_empty() {
        WindowFrame {
            units: WindowFrameUnits::Rows,
            start: WindowFrameBound::UnboundedPreceding,
            end: WindowFrameBound::UnboundedFollowing,
        }
    } else {
        WindowFrame {
            units: WindowFrameUnits::Range,
            start: WindowFrameBound::UnboundedPreceding,
            end: WindowFrameBound::CurrentRow,
        }
    })
}

/// Precompute `[start[p], end_excl[p])` frame intervals for every position `p`
/// in a sorted partition of length `n` in O(N) time.
fn compute_frame_bounds<'a, F>(
    partition: &[usize],
    order_by: &[(Arc<ExecExpr>, bool, CollationId)],
    peer_start: &[usize],
    peer_end: &[usize],
    frame: WindowFrame,
    eval_row: &F,
) -> Vec<(usize, usize)>
where
    F: Fn(&Arc<ExecExpr>, usize) -> &'a Datum,
{
    let n = partition.len();
    let mut bounds = Vec::with_capacity(n);

    match frame.units {
        WindowFrameUnits::Rows => {
            for p in 0..n {
                let s = match frame.start {
                    WindowFrameBound::UnboundedPreceding => 0,
                    WindowFrameBound::Preceding(k) => {
                        p.saturating_sub(k.as_u64().unwrap_or(0) as usize)
                    }
                    WindowFrameBound::CurrentRow => p,
                    WindowFrameBound::Following(k) => {
                        p.saturating_add(k.as_u64().unwrap_or(0) as usize).min(n)
                    }
                    WindowFrameBound::UnboundedFollowing => n,
                };
                let e = match frame.end {
                    WindowFrameBound::UnboundedPreceding => 0,
                    WindowFrameBound::Preceding(k) => {
                        let k = k.as_u64().unwrap_or(0) as usize;
                        if k > p {
                            0
                        } else {
                            p - k + 1
                        }
                    }
                    WindowFrameBound::CurrentRow => p + 1,
                    WindowFrameBound::Following(k) => p
                        .saturating_add(k.as_u64().unwrap_or(0) as usize)
                        .saturating_add(1)
                        .min(n),
                    WindowFrameBound::UnboundedFollowing => n,
                };
                if s < e {
                    bounds.push((s, e));
                } else {
                    bounds.push((s.min(n), s.min(n)));
                }
            }
        }
        WindowFrameUnits::Range => {
            let needs_numeric = matches!(
                frame.start,
                WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
            ) || matches!(
                frame.end,
                WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
            );
            if !needs_numeric || order_by.is_empty() {
                for p in 0..n {
                    let s = match frame.start {
                        WindowFrameBound::UnboundedPreceding => 0,
                        WindowFrameBound::CurrentRow => peer_start[p],
                        WindowFrameBound::UnboundedFollowing => n,
                        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_) => 0,
                    };
                    let e = match frame.end {
                        WindowFrameBound::UnboundedPreceding => 0,
                        WindowFrameBound::CurrentRow => peer_end[p] + 1,
                        WindowFrameBound::UnboundedFollowing => n,
                        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_) => n,
                    };
                    if s < e {
                        bounds.push((s, e));
                    } else {
                        bounds.push((s.min(n), s.min(n)));
                    }
                }
            } else {
                // Numeric RANGE with single ORDER BY expression: O(N) two-pointer sweep.
                // Use exact i128 arithmetic when all non-NULL keys are Int/UnsignedInt
                // (avoiding f64 precision loss for BIGINT > 2^53), and f64 otherwise.
                let (ref ord_expr, asc, _) = order_by[0];
                let bounds_all_int = matches!(
                    frame.start,
                    WindowFrameBound::UnboundedPreceding
                        | WindowFrameBound::CurrentRow
                        | WindowFrameBound::UnboundedFollowing
                ) || matches!(
                    frame.start,
                    WindowFrameBound::Preceding(o) | WindowFrameBound::Following(o)
                        if o.as_u64().is_some()
                );
                let end_all_int = matches!(
                    frame.end,
                    WindowFrameBound::UnboundedPreceding
                        | WindowFrameBound::CurrentRow
                        | WindowFrameBound::UnboundedFollowing
                ) || matches!(
                    frame.end,
                    WindowFrameBound::Preceding(o) | WindowFrameBound::Following(o)
                        if o.as_u64().is_some()
                );
                let all_int_ord = bounds_all_int
                    && end_all_int
                    && partition.iter().all(|&row_idx| {
                        let d = eval_row(ord_expr, row_idx);
                        d.is_null() || matches!(d, Datum::Int(_) | Datum::UnsignedInt(_))
                    });

                if all_int_ord {
                    let ord_vals: Vec<Option<i128>> = partition
                        .iter()
                        .map(|&row_idx| match eval_row(ord_expr, row_idx) {
                            Datum::Int(i) => Some(i128::from(*i)),
                            Datum::UnsignedInt(u) => Some(i128::from(*u)),
                            _ => None,
                        })
                        .collect();
                    let first_non_null = ord_vals.iter().position(|v| v.is_some()).unwrap_or(n);
                    let end_non_null = ord_vals
                        .iter()
                        .rposition(|v| v.is_some())
                        .map_or(0, |i| i + 1);
                    let mut lo_ptr = first_non_null;
                    let mut hi_ptr = first_non_null;

                    for p in 0..n {
                        let Some(cur) = ord_vals[p] else {
                            let s = match frame.start {
                                WindowFrameBound::UnboundedPreceding => 0,
                                WindowFrameBound::UnboundedFollowing => n,
                                _ => peer_start[p],
                            };
                            let e = match frame.end {
                                WindowFrameBound::UnboundedPreceding => 0,
                                WindowFrameBound::UnboundedFollowing => n,
                                _ => peer_end[p] + 1,
                            };
                            bounds.push(if s < e { (s, e) } else { (s.min(n), s.min(n)) });
                            continue;
                        };
                        let s = match frame.start {
                            WindowFrameBound::UnboundedPreceding => 0,
                            WindowFrameBound::UnboundedFollowing => n,
                            WindowFrameBound::CurrentRow => peer_start[p],
                            WindowFrameBound::Preceding(k) => {
                                let k = i128::from(k.as_u64().unwrap_or(0));
                                let target = if asc {
                                    cur.saturating_sub(k)
                                } else {
                                    cur.saturating_add(k)
                                };
                                while lo_ptr < end_non_null {
                                    let Some(v) = ord_vals[lo_ptr] else { break };
                                    if if asc { v < target } else { v > target } {
                                        lo_ptr += 1;
                                    } else {
                                        break;
                                    }
                                }
                                lo_ptr
                            }
                            WindowFrameBound::Following(k) => {
                                let k = i128::from(k.as_u64().unwrap_or(0));
                                let target = if asc {
                                    cur.saturating_add(k)
                                } else {
                                    cur.saturating_sub(k)
                                };
                                while lo_ptr < end_non_null {
                                    let Some(v) = ord_vals[lo_ptr] else { break };
                                    if if asc { v < target } else { v > target } {
                                        lo_ptr += 1;
                                    } else {
                                        break;
                                    }
                                }
                                lo_ptr
                            }
                        };
                        let e = match frame.end {
                            WindowFrameBound::UnboundedPreceding => 0,
                            WindowFrameBound::UnboundedFollowing => n,
                            WindowFrameBound::CurrentRow => peer_end[p] + 1,
                            WindowFrameBound::Preceding(k) => {
                                let k = i128::from(k.as_u64().unwrap_or(0));
                                let target = if asc {
                                    cur.saturating_sub(k)
                                } else {
                                    cur.saturating_add(k)
                                };
                                while hi_ptr < end_non_null {
                                    let Some(v) = ord_vals[hi_ptr] else { break };
                                    if if asc { v <= target } else { v >= target } {
                                        hi_ptr += 1;
                                    } else {
                                        break;
                                    }
                                }
                                hi_ptr
                            }
                            WindowFrameBound::Following(k) => {
                                let k = i128::from(k.as_u64().unwrap_or(0));
                                let target = if asc {
                                    cur.saturating_add(k)
                                } else {
                                    cur.saturating_sub(k)
                                };
                                while hi_ptr < end_non_null {
                                    let Some(v) = ord_vals[hi_ptr] else { break };
                                    if if asc { v <= target } else { v >= target } {
                                        hi_ptr += 1;
                                    } else {
                                        break;
                                    }
                                }
                                hi_ptr
                            }
                        };
                        if s < e {
                            bounds.push((s, e));
                        } else {
                            bounds.push((s.min(n), s.min(n)));
                        }
                    }
                } else {
                    let ord_vals: Vec<Option<f64>> = partition
                        .iter()
                        .map(|&row_idx| {
                            let d = eval_row(ord_expr, row_idx);
                            d.as_float().or_else(|| d.as_int().map(|i| i as f64))
                        })
                        .collect();

                    let first_non_null = ord_vals.iter().position(|v| v.is_some()).unwrap_or(n);
                    let end_non_null = ord_vals
                        .iter()
                        .rposition(|v| v.is_some())
                        .map_or(0, |i| i + 1);

                    let mut lo_ptr = first_non_null;
                    let mut hi_ptr = first_non_null;

                    for p in 0..n {
                        let Some(cur) = ord_vals[p] else {
                            // In MySQL 8.0, NULLs only match peer NULLs under numeric RANGE offsets
                            // unless bounded by UNBOUNDED PRECEDING / UNBOUNDED FOLLOWING.
                            let s = match frame.start {
                                WindowFrameBound::UnboundedPreceding => 0,
                                WindowFrameBound::UnboundedFollowing => n,
                                _ => peer_start[p],
                            };
                            let e = match frame.end {
                                WindowFrameBound::UnboundedPreceding => 0,
                                WindowFrameBound::UnboundedFollowing => n,
                                _ => peer_end[p] + 1,
                            };
                            bounds.push(if s < e { (s, e) } else { (s.min(n), s.min(n)) });
                            continue;
                        };

                        let s = match frame.start {
                            WindowFrameBound::UnboundedPreceding => 0,
                            WindowFrameBound::UnboundedFollowing => n,
                            WindowFrameBound::CurrentRow => peer_start[p],
                            WindowFrameBound::Preceding(k) => {
                                let target = if asc {
                                    cur - k.as_f64()
                                } else {
                                    cur + k.as_f64()
                                };
                                while lo_ptr < end_non_null {
                                    let Some(v) = ord_vals[lo_ptr] else { break };
                                    if if asc { v < target } else { v > target } {
                                        lo_ptr += 1;
                                    } else {
                                        break;
                                    }
                                }
                                lo_ptr
                            }
                            WindowFrameBound::Following(k) => {
                                let target = if asc {
                                    cur + k.as_f64()
                                } else {
                                    cur - k.as_f64()
                                };
                                while lo_ptr < end_non_null {
                                    let Some(v) = ord_vals[lo_ptr] else { break };
                                    if if asc { v < target } else { v > target } {
                                        lo_ptr += 1;
                                    } else {
                                        break;
                                    }
                                }
                                lo_ptr
                            }
                        };

                        let e = match frame.end {
                            WindowFrameBound::UnboundedPreceding => 0,
                            WindowFrameBound::UnboundedFollowing => n,
                            WindowFrameBound::CurrentRow => peer_end[p] + 1,
                            WindowFrameBound::Preceding(k) => {
                                let target = if asc {
                                    cur - k.as_f64()
                                } else {
                                    cur + k.as_f64()
                                };
                                while hi_ptr < end_non_null {
                                    let Some(v) = ord_vals[hi_ptr] else { break };
                                    if if asc { v <= target } else { v >= target } {
                                        hi_ptr += 1;
                                    } else {
                                        break;
                                    }
                                }
                                hi_ptr
                            }
                            WindowFrameBound::Following(k) => {
                                let target = if asc {
                                    cur + k.as_f64()
                                } else {
                                    cur - k.as_f64()
                                };
                                while hi_ptr < end_non_null {
                                    let Some(v) = ord_vals[hi_ptr] else { break };
                                    if if asc { v <= target } else { v >= target } {
                                        hi_ptr += 1;
                                    } else {
                                        break;
                                    }
                                }
                                hi_ptr
                            }
                        };

                        if s < e {
                            bounds.push((s, e));
                        } else {
                            bounds.push((s.min(n), s.min(n)));
                        }
                    }
                }
            }
        }
    }
    bounds
}

/// O(N) two-stack sliding-window sum queue for `f64` values.
/// Performs zero subtractions (eliminating catastrophic cancellation and
/// `inf - inf = NaN`) in amortized O(1) time per element.
struct SlidingSumQueue {
    front: Vec<(f64, f64)>,
    back: Vec<(f64, f64)>,
}

impl SlidingSumQueue {
    fn new() -> Self {
        Self {
            front: Vec::new(),
            back: Vec::new(),
        }
    }

    fn clear(&mut self) {
        self.front.clear();
        self.back.clear();
    }

    fn push(&mut self, val: f64) {
        let acc = self.back.last().map_or(val, |&(_, s)| s + val);
        self.back.push((val, acc));
    }

    fn pop(&mut self) {
        if self.front.is_empty() {
            while let Some((v, _)) = self.back.pop() {
                let acc = self.front.last().map_or(v, |&(_, s)| s + v);
                self.front.push((v, acc));
            }
        }
        self.front.pop();
    }

    fn sum(&self) -> f64 {
        match (self.front.last(), self.back.last()) {
            (Some(&(_, sf)), Some(&(_, sb))) => sf + sb,
            (Some(&(_, sf)), None) => sf,
            (None, Some(&(_, sb))) => sb,
            (None, None) => 0.0,
        }
    }
}

/// Evaluate `MIN` (is_min = true) or `MAX` (is_min = false) over monotonically
/// non-decreasing frame intervals `[s, e)` in strict O(N) time using a monotonic deque.
fn eval_sliding_minmax(
    arg0: &[Datum],
    bounds: &[(usize, usize)],
    collation: CollationId,
    is_min: bool,
) -> Vec<Datum> {
    let n = arg0.len();
    let mut out = Vec::with_capacity(n);
    let mut deque: VecDeque<usize> = VecDeque::new();
    let mut pushed = 0usize;

    for &(s, e) in bounds {
        while pushed < e {
            if !arg0[pushed].is_null() {
                while let Some(&back) = deque.back() {
                    let cmp = arg0[back].cmp_collated(&arg0[pushed], collation);
                    let dominated = if is_min {
                        cmp != Ordering::Less
                    } else {
                        cmp != Ordering::Greater
                    };
                    if dominated {
                        deque.pop_back();
                    } else {
                        break;
                    }
                }
                deque.push_back(pushed);
            }
            pushed += 1;
        }
        while let Some(&front) = deque.front() {
            if front < s {
                deque.pop_front();
            } else {
                break;
            }
        }
        if let Some(&front) = deque.front() {
            if front < e {
                out.push(arg0[front].clone());
            } else {
                out.push(Datum::Null);
            }
        } else {
            out.push(Datum::Null);
        }
    }
    out
}

#[async_trait]
impl Executor for Window {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.output.clear();
        self.output_idx = 0;
        self.input.open().await?;

        // Buffer all input rows in batches with cooperative yielding
        let mut rows = Vec::new();
        let mut buf = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        let mut batches = 0usize;
        loop {
            if batches > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            buf.clear();
            self.input.next_batch(&mut buf).await?;
            if buf.is_empty() {
                break;
            }
            rows.append(&mut buf);
            batches += 1;
        }

        if rows.is_empty() {
            return Ok(());
        }

        let num_input_cols = rows[0].len();
        let num_window_funcs = self.window_funcs.len();

        let mut result_rows: Vec<Vec<Datum>> = rows
            .iter()
            .map(|r| {
                let mut vals: Vec<Datum> = (0..num_input_cols)
                    .map(|i| r.get(i).cloned().unwrap_or(Datum::Null))
                    .collect();
                vals.extend(std::iter::repeat_n(Datum::Null, num_window_funcs));
                vals
            })
            .collect();

        // Pre-evaluate every expression used by any window function into
        // contiguous per-expression columns (SoA layout).
        let strict = StrictFlags::from_vars(&self.user_variables);
        // Pre-evaluate every window expression (args, partition_by, order_by)
        // once per input row in SoA columns, propagating runtime errors.
        let mut values: std::collections::HashMap<usize, Vec<Datum>> =
            std::collections::HashMap::new();
        for wf in &self.window_funcs {
            let exprs = wf
                .args
                .iter()
                .chain(&wf.partition_by)
                .chain(wf.order_by.iter().map(|(e, _, _)| e));
            for expr in exprs {
                let key = Arc::as_ptr(expr) as usize;
                if values.contains_key(&key) {
                    continue;
                }
                let mut column = Vec::with_capacity(rows.len());
                for row in &rows {
                    let ctx = EvalCtx::with_strict(row, &self.params, &self.user_variables, strict);
                    column.push(eval!(expr, &ctx)?);
                }
                values.insert(key, column);
            }
        }
        let eval_row = |expr: &Arc<ExecExpr>, row: usize| -> &Datum {
            &values[&(Arc::as_ptr(expr) as usize)][row]
        };

        for (wf_idx, wf) in self.window_funcs.iter().enumerate() {
            let name = &wf.name;
            let args = &wf.args;
            let partition_by = &wf.partition_by;
            let order_by = &wf.order_by;

            // Group row indices by canonical partition key
            let mut partitions: Vec<Vec<usize>> = Vec::new();
            if partition_by.is_empty() {
                partitions.push((0..rows.len()).collect());
            } else {
                let mut partition_map: std::collections::HashMap<Vec<CanonicalKey>, usize> =
                    std::collections::HashMap::new();
                let mut key_buf: Vec<Datum> = Vec::with_capacity(partition_by.len());
                for row in 0..rows.len() {
                    key_buf.clear();
                    for e in partition_by {
                        key_buf.push(eval_row(e, row).clone());
                    }
                    let canonical =
                        CanonicalKey::from_row_collated(&key_buf, &wf.partition_collations);
                    let next_idx = partition_map.len();
                    let idx = *partition_map.entry(canonical).or_insert(next_idx);
                    if idx == partitions.len() {
                        partitions.push(Vec::new());
                    }
                    partitions[idx].push(row);
                }
            }

            // Sort each partition by ORDER BY
            if !order_by.is_empty() {
                for partition in &mut partitions {
                    partition.sort_by(|&a, &b| {
                        for (expr, ascending, col) in order_by {
                            let va = eval_row(expr, a);
                            let vb = eval_row(expr, b);
                            let cmp = va.cmp_collated(vb, *col);
                            let cmp = if *ascending { cmp } else { cmp.reverse() };
                            if cmp != Ordering::Equal {
                                return cmp;
                            }
                        }
                        Ordering::Equal
                    });
                }
            }

            let col_offset = num_input_cols + wf_idx;
            let name_upper = name.to_uppercase();
            let frame = effective_frame(wf);

            for partition in &partitions {
                let n = partition.len();
                if n == 0 {
                    continue;
                }
                match name_upper.as_str() {
                    "ROW_NUMBER" => {
                        for (pos, &row_idx) in partition.iter().enumerate() {
                            result_rows[row_idx][col_offset] = Datum::Int((pos + 1) as i64);
                        }
                    }
                    "RANK" => {
                        let (peer_start, _) = compute_peer_groups(partition, order_by, &eval_row);
                        for (pos, &row_idx) in partition.iter().enumerate() {
                            result_rows[row_idx][col_offset] =
                                Datum::Int((peer_start[pos] + 1) as i64);
                        }
                    }
                    "DENSE_RANK" => {
                        let (peer_start, _) = compute_peer_groups(partition, order_by, &eval_row);
                        let mut dense = 0i64;
                        for (pos, &row_idx) in partition.iter().enumerate() {
                            if peer_start[pos] == pos {
                                dense += 1;
                            }
                            result_rows[row_idx][col_offset] = Datum::Int(dense);
                        }
                    }
                    "PERCENT_RANK" => {
                        let (peer_start, _) = compute_peer_groups(partition, order_by, &eval_row);
                        for (pos, &row_idx) in partition.iter().enumerate() {
                            let val = if n <= 1 {
                                0.0
                            } else {
                                (peer_start[pos] as f64) / ((n - 1) as f64)
                            };
                            result_rows[row_idx][col_offset] = Datum::Float(val);
                        }
                    }
                    "CUME_DIST" => {
                        let (_, peer_end) = compute_peer_groups(partition, order_by, &eval_row);
                        for (pos, &row_idx) in partition.iter().enumerate() {
                            let val = ((peer_end[pos] + 1) as f64) / (n as f64);
                            result_rows[row_idx][col_offset] = Datum::Float(val);
                        }
                    }
                    "NTILE" => {
                        let buckets = if !args.is_empty() {
                            eval_row(&args[0], partition[0])
                                .as_int()
                                .unwrap_or(1)
                                .max(1) as usize
                        } else {
                            1
                        };
                        let base_size = n / buckets;
                        let remainder = n % buckets;
                        let mut bucket = 1usize;
                        let mut in_bucket = 0usize;
                        let mut cur_cap = base_size + usize::from(remainder > 0);
                        for &row_idx in partition {
                            result_rows[row_idx][col_offset] = Datum::Int(bucket as i64);
                            in_bucket += 1;
                            if in_bucket == cur_cap && bucket < buckets {
                                bucket += 1;
                                in_bucket = 0;
                                cur_cap = base_size + usize::from(bucket <= remainder);
                            }
                        }
                    }
                    "LEAD" | "LAG" => {
                        for (pos, &row_idx) in partition.iter().enumerate() {
                            let default_val = if args.len() > 2 {
                                eval_row(&args[2], row_idx).clone()
                            } else {
                                Datum::Null
                            };
                            let offset: Option<usize> = if args.len() > 1 {
                                let off_d = eval_row(&args[1], row_idx);
                                if off_d.is_null() {
                                    None
                                } else {
                                    let raw = off_d.as_int().unwrap_or(0);
                                    if raw < 0 {
                                        return Err(super::error::ExecutorError::mysql(
                                            3586,
                                            "HY000",
                                            format!(
                                                "Arguments of {} must be non-negative.",
                                                name_upper.to_ascii_lowercase()
                                            ),
                                        ));
                                    }
                                    Some(usize::try_from(raw).unwrap_or(usize::MAX))
                                }
                            } else {
                                Some(1)
                            };
                            let val = match offset {
                                None => Datum::Null,
                                Some(off) => {
                                    let target_pos = if name_upper == "LEAD" {
                                        pos.checked_add(off)
                                    } else {
                                        pos.checked_sub(off)
                                    };
                                    match target_pos {
                                        Some(tp) if tp < n && !args.is_empty() => {
                                            eval_row(&args[0], partition[tp]).clone()
                                        }
                                        _ => default_val,
                                    }
                                }
                            };
                            result_rows[row_idx][col_offset] = val;
                        }
                    }
                    "FIRST_VALUE" | "LAST_VALUE" | "NTH_VALUE" => {
                        if args.is_empty() {
                            continue;
                        }
                        let (peer_start, peer_end) =
                            compute_peer_groups(partition, order_by, &eval_row);
                        let bounds = compute_frame_bounds(
                            partition,
                            order_by,
                            &peer_start,
                            &peer_end,
                            frame,
                            &eval_row,
                        );
                        let arg0: Vec<Datum> = partition
                            .iter()
                            .map(|&r| eval_row(&args[0], r).clone())
                            .collect();
                        for (pos, &row_idx) in partition.iter().enumerate() {
                            let (s, e) = bounds[pos];
                            let val = if s >= e {
                                Datum::Null
                            } else {
                                match name_upper.as_str() {
                                    "FIRST_VALUE" => arg0[s].clone(),
                                    "LAST_VALUE" => arg0[e - 1].clone(),
                                    "NTH_VALUE" => {
                                        let nth =
                                            args.get(1).and_then(|a| eval_row(a, row_idx).as_int());
                                        match nth {
                                            Some(k) if k >= 1 => {
                                                let idx = s.saturating_add((k - 1) as usize);
                                                if idx < e {
                                                    arg0[idx].clone()
                                                } else {
                                                    Datum::Null
                                                }
                                            }
                                            _ => Datum::Null,
                                        }
                                    }
                                    _ => Datum::Null,
                                }
                            };
                            result_rows[row_idx][col_offset] = val;
                        }
                    }
                    "SUM" | "COUNT" | "AVG" | "MIN" | "MAX" | "STD" | "STDDEV" | "STDDEV_POP"
                    | "STDDEV_SAMP" | "VARIANCE" | "VAR_POP" | "VAR_SAMP" => {
                        let (peer_start, peer_end) =
                            compute_peer_groups(partition, order_by, &eval_row);
                        let bounds = compute_frame_bounds(
                            partition,
                            order_by,
                            &peer_start,
                            &peer_end,
                            frame,
                            &eval_row,
                        );
                        let is_count_star = name_upper == "COUNT" && args.is_empty();

                        if is_count_star {
                            for (pos, &row_idx) in partition.iter().enumerate() {
                                let (s, e) = bounds[pos];
                                result_rows[row_idx][col_offset] =
                                    Datum::Int((e.saturating_sub(s)) as i64);
                            }
                            continue;
                        }
                        if args.is_empty() {
                            continue;
                        }

                        // Contiguous SoA slice of arg0 values in partition order
                        let arg0: Vec<Datum> = partition
                            .iter()
                            .map(|&r| eval_row(&args[0], r).clone())
                            .collect();

                        match name_upper.as_str() {
                            "COUNT" => {
                                let mut cnt_prefix = Vec::with_capacity(n + 1);
                                cnt_prefix.push(0i64);
                                let mut acc = 0i64;
                                for d in &arg0 {
                                    if !d.is_null() {
                                        acc += 1;
                                    }
                                    cnt_prefix.push(acc);
                                }
                                for (pos, &row_idx) in partition.iter().enumerate() {
                                    let (s, e) = bounds[pos];
                                    result_rows[row_idx][col_offset] =
                                        Datum::Int(cnt_prefix[e] - cnt_prefix[s]);
                                }
                            }
                            "SUM" | "AVG" => {
                                let all_int = arg0.iter().all(|d| {
                                    d.is_null()
                                        || matches!(d, Datum::Int(_) | Datum::UnsignedInt(_))
                                });
                                let any_unsigned =
                                    arg0.iter().any(|d| matches!(d, Datum::UnsignedInt(_)));
                                let mut cnt_prefix = Vec::with_capacity(n + 1);
                                cnt_prefix.push(0i64);
                                if all_int {
                                    let mut int_prefix = Vec::with_capacity(n + 1);
                                    int_prefix.push(0i128);
                                    let mut sum_acc = 0i128;
                                    let mut cnt_acc = 0i64;
                                    for d in &arg0 {
                                        match d {
                                            Datum::Int(i) => {
                                                sum_acc += i128::from(*i);
                                                cnt_acc += 1;
                                            }
                                            Datum::UnsignedInt(u) => {
                                                sum_acc += i128::from(*u);
                                                cnt_acc += 1;
                                            }
                                            _ => {}
                                        }
                                        int_prefix.push(sum_acc);
                                        cnt_prefix.push(cnt_acc);
                                    }
                                    for (pos, &row_idx) in partition.iter().enumerate() {
                                        let (s, e) = bounds[pos];
                                        let cnt = cnt_prefix[e] - cnt_prefix[s];
                                        if cnt == 0 {
                                            result_rows[row_idx][col_offset] = Datum::Null;
                                        } else {
                                            let tot = int_prefix[e] - int_prefix[s];
                                            result_rows[row_idx][col_offset] =
                                                if name_upper == "SUM" {
                                                    if any_unsigned {
                                                        if let Ok(u) = u64::try_from(tot) {
                                                            Datum::UnsignedInt(u)
                                                        } else {
                                                            Datum::Decimal {
                                                                value: tot,
                                                                scale: 0,
                                                            }
                                                        }
                                                    } else if let Ok(i) = i64::try_from(tot) {
                                                        Datum::Int(i)
                                                    } else {
                                                        Datum::Decimal {
                                                            value: tot,
                                                            scale: 0,
                                                        }
                                                    }
                                                } else {
                                                    Datum::Float(tot as f64 / cnt as f64)
                                                };
                                        }
                                    }
                                } else {
                                    let mut f_vals: Vec<Option<f64>> = Vec::with_capacity(n);
                                    let mut cnt_acc = 0i64;
                                    for d in &arg0 {
                                        let v =
                                            d.as_float().or_else(|| d.as_int().map(|i| i as f64));
                                        if v.is_some() {
                                            cnt_acc += 1;
                                        }
                                        f_vals.push(v);
                                        cnt_prefix.push(cnt_acc);
                                    }
                                    let mut queue = SlidingSumQueue::new();
                                    let mut win_s = 0usize;
                                    let mut win_e = 0usize;
                                    for (pos, &row_idx) in partition.iter().enumerate() {
                                        let (s, e) = bounds[pos];
                                        let cnt = cnt_prefix[e] - cnt_prefix[s];
                                        if cnt == 0 || s >= e {
                                            result_rows[row_idx][col_offset] = Datum::Null;
                                            continue;
                                        }
                                        if s < win_s || e < win_e || s >= win_e {
                                            queue.clear();
                                            win_s = s;
                                            win_e = s;
                                        }
                                        while win_s < s {
                                            queue.pop();
                                            win_s += 1;
                                        }
                                        while win_e < e {
                                            queue.push(f_vals[win_e].unwrap_or(0.0));
                                            win_e += 1;
                                        }
                                        let tot = queue.sum();
                                        result_rows[row_idx][col_offset] = if name_upper == "SUM" {
                                            Datum::Float(tot)
                                        } else {
                                            Datum::Float(tot / cnt as f64)
                                        };
                                    }
                                }
                            }
                            "MIN" | "MAX" => {
                                let vals = eval_sliding_minmax(
                                    &arg0,
                                    &bounds,
                                    wf.arg_collation,
                                    name_upper == "MIN",
                                );
                                for (&row_idx, val) in partition.iter().zip(vals) {
                                    result_rows[row_idx][col_offset] = val;
                                }
                            }
                            "STD" | "STDDEV" | "STDDEV_POP" | "STDDEV_SAMP" | "VARIANCE"
                            | "VAR_POP" | "VAR_SAMP" => {
                                let is_sample =
                                    matches!(name_upper.as_str(), "STDDEV_SAMP" | "VAR_SAMP");
                                let is_stddev = matches!(
                                    name_upper.as_str(),
                                    "STD" | "STDDEV" | "STDDEV_POP" | "STDDEV_SAMP"
                                );
                                let f_vals: Vec<Option<f64>> = arg0
                                    .iter()
                                    .map(|d| d.as_float().or_else(|| d.as_int().map(|i| i as f64)))
                                    .collect();
                                for (pos, &row_idx) in partition.iter().enumerate() {
                                    let (s, e) = bounds[pos];
                                    let mut n = 0u64;
                                    let mut mean = 0.0f64;
                                    let mut m2 = 0.0f64;
                                    for v in f_vals[s..e].iter().flatten() {
                                        n += 1;
                                        let delta = *v - mean;
                                        mean += delta / n as f64;
                                        let delta2 = *v - mean;
                                        m2 += delta * delta2;
                                    }
                                    let min_n = if is_sample { 2 } else { 1 };
                                    if n < min_n {
                                        result_rows[row_idx][col_offset] = Datum::Null;
                                    } else {
                                        let denom =
                                            if is_sample { (n - 1) as f64 } else { n as f64 };
                                        let var = (m2 / denom).max(0.0);
                                        result_rows[row_idx][col_offset] =
                                            Datum::Float(if is_stddev { var.sqrt() } else { var });
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    _ => {
                        // Unknown window function — leave as NULL
                    }
                }
            }
        }

        self.output = result_rows.into_iter().map(Row::new).collect();
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.output_idx < self.output.len() {
            let end = (self.output_idx + super::DEFAULT_BATCH_SIZE).min(self.output.len());
            out.extend(self.output[self.output_idx..end].iter().cloned());
            self.output_idx = end;
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.input.close().await
    }

    fn is_ignore_duplicates(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::planner::logical::{ResolvedColumn, ResolvedExpr};
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    struct MockExec {
        rows: Vec<Row>,
        pos: usize,
    }

    #[async_trait]
    impl Executor for MockExec {
        async fn open(&mut self) -> ExecutorResult<()> {
            self.pos = 0;
            Ok(())
        }
        async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
            if self.pos < self.rows.len() {
                out.push(self.rows[self.pos].clone());
                self.pos += 1;
            }
            Ok(())
        }
        async fn close(&mut self) -> ExecutorResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_window_partition_key_no_concat_collision() {
        // ("a", "bc") and ("ab", "c") previously concatenated to identical "abc"
        let rows = vec![
            Row::new(vec![Datum::String("a".into()), Datum::String("bc".into())]),
            Row::new(vec![Datum::String("ab".into()), Datum::String("c".into())]),
        ];
        let col0 = ResolvedExpr::Column(ResolvedColumn {
            table: "t".into(),
            name: "c0".into(),
            index: 0,
            data_type: DataType::Varchar(16),
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let col1 = ResolvedExpr::Column(ResolvedColumn {
            table: "t".into(),
            name: "c1".into(),
            index: 1,
            data_type: DataType::Varchar(16),
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let wf = WindowFuncDesc {
            output_idx: 0,
            name: "ROW_NUMBER".to_string(),
            args: vec![],
            partition_by: vec![col0, col1],
            order_by: vec![],
            result_type: DataType::BigInt,
            frame: None,
        };
        let vars = Arc::new(RwLock::new(HashMap::new()));
        let mut win = Window::new(Box::new(MockExec { rows, pos: 0 }), vec![wf], vars);
        win.open().await.unwrap();
        let out = crate::executor::collect_rows(&mut win).await.unwrap();
        win.close().await.unwrap();
        assert_eq!(out.len(), 2);
        let r0 = &out[0];
        let r1 = &out[1];

        assert_eq!(*r0.get(2).unwrap(), Datum::Int(1));
        assert_eq!(
            *r1.get(2).unwrap(),
            Datum::Int(1),
            "different partition keys (a,bc) vs (ab,c) must not collide"
        );
    }

    #[tokio::test]
    async fn test_window_sliding_frame_sum_minmax_and_percent_cume_nth() {
        // Values: 10, 20, 20, 40
        let rows = vec![
            Row::new(vec![Datum::Int(1), Datum::Int(10)]),
            Row::new(vec![Datum::Int(2), Datum::Int(20)]),
            Row::new(vec![Datum::Int(3), Datum::Int(20)]),
            Row::new(vec![Datum::Int(4), Datum::Int(40)]),
        ];
        let val_col = ResolvedExpr::Column(ResolvedColumn {
            table: "t".into(),
            name: "v".into(),
            index: 1,
            data_type: DataType::Int,
            nullable: false,
            default_value: None,
            is_outer_ref: false,
            collation: crate::collation::CollationId::DEFAULT,
            type_meta: Default::default(),
            enum_set: None,
        });
        let wfs = vec![
            // Default running RANGE SUM with ORDER BY v (peers 20,20 both get 50)
            WindowFuncDesc {
                output_idx: 0,
                name: "SUM".to_string(),
                args: vec![val_col.clone()],
                partition_by: vec![],
                order_by: vec![(val_col.clone(), true)],
                result_type: DataType::BigInt,
                frame: None,
            },
            // Explicit ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING MAX
            WindowFuncDesc {
                output_idx: 1,
                name: "MAX".to_string(),
                args: vec![val_col.clone()],
                partition_by: vec![],
                order_by: vec![(val_col.clone(), true)],
                result_type: DataType::Int,
                frame: Some(WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start: WindowFrameBound::Preceding(
                        crate::planner::logical::WindowFrameOffset::from_int(1),
                    ),
                    end: WindowFrameBound::Following(
                        crate::planner::logical::WindowFrameOffset::from_int(1),
                    ),
                }),
            },
            // PERCENT_RANK
            WindowFuncDesc {
                output_idx: 2,
                name: "PERCENT_RANK".to_string(),
                args: vec![],
                partition_by: vec![],
                order_by: vec![(val_col.clone(), true)],
                result_type: DataType::Double,
                frame: None,
            },
            // CUME_DIST
            WindowFuncDesc {
                output_idx: 3,
                name: "CUME_DIST".to_string(),
                args: vec![],
                partition_by: vec![],
                order_by: vec![(val_col.clone(), true)],
                result_type: DataType::Double,
                frame: None,
            },
            // NTH_VALUE(v, 2) over full partition
            WindowFuncDesc {
                output_idx: 4,
                name: "NTH_VALUE".to_string(),
                args: vec![
                    val_col.clone(),
                    ResolvedExpr::Literal(crate::planner::logical::Literal::Integer(2)),
                ],
                partition_by: vec![],
                order_by: vec![(val_col.clone(), true)],
                result_type: DataType::Int,
                frame: Some(WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start: WindowFrameBound::UnboundedPreceding,
                    end: WindowFrameBound::UnboundedFollowing,
                }),
            },
        ];
        let vars = Arc::new(RwLock::new(HashMap::new()));
        let mut win = Window::new(Box::new(MockExec { rows, pos: 0 }), wfs, vars);
        win.open().await.unwrap();
        let out = crate::executor::collect_rows(&mut win).await.unwrap();
        win.close().await.unwrap();

        // Running RANGE SUM: [10, 50, 50, 90]
        assert_eq!(out[0].get(2).unwrap(), &Datum::Int(10));
        assert_eq!(out[1].get(2).unwrap(), &Datum::Int(50));
        assert_eq!(out[2].get(2).unwrap(), &Datum::Int(50));
        assert_eq!(out[3].get(2).unwrap(), &Datum::Int(90));

        // Sliding MAX (1 PRECEDING..1 FOLLOWING): [20, 20, 40, 40]
        assert_eq!(out[0].get(3).unwrap(), &Datum::Int(20));
        assert_eq!(out[1].get(3).unwrap(), &Datum::Int(20));
        assert_eq!(out[2].get(3).unwrap(), &Datum::Int(40));
        assert_eq!(out[3].get(3).unwrap(), &Datum::Int(40));

        // PERCENT_RANK: [0.0, 1/3, 1/3, 1.0]
        assert!((out[0].get(4).unwrap().as_float().unwrap() - 0.0).abs() < 1e-9);
        assert!((out[1].get(4).unwrap().as_float().unwrap() - 1.0 / 3.0).abs() < 1e-9);
        assert!((out[2].get(4).unwrap().as_float().unwrap() - 1.0 / 3.0).abs() < 1e-9);
        assert!((out[3].get(4).unwrap().as_float().unwrap() - 1.0).abs() < 1e-9);

        // CUME_DIST: [0.25, 0.75, 0.75, 1.0]
        assert!((out[0].get(5).unwrap().as_float().unwrap() - 0.25).abs() < 1e-9);
        assert!((out[1].get(5).unwrap().as_float().unwrap() - 0.75).abs() < 1e-9);
        assert!((out[2].get(5).unwrap().as_float().unwrap() - 0.75).abs() < 1e-9);
        assert!((out[3].get(5).unwrap().as_float().unwrap() - 1.0).abs() < 1e-9);

        // NTH_VALUE(v, 2) over whole partition: [20, 20, 20, 20]
        for row in &out {
            assert_eq!(row.get(6).unwrap(), &Datum::Int(20));
        }
    }
}
