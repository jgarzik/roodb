//! Hash join executor
//!
//! Builds a hash table from the right (build) side, then probes with each
//! left (probe) row for O(n+m) equi-join performance.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;

use crate::planner::logical::{JoinType, ResolvedExpr};

use crate::server::session::UserVariables;

use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{empty_params, EvalCtx, ExecExpr};
use super::key::{CanonicalKey, KeyDomain};
use super::row::Row;
use super::Executor;
use crate::collation::CollationId;

/// Hash join executor
///
/// Algorithm:
/// 1. Build phase: materialize right side into a hash table keyed by equi-join columns
/// 2. Probe phase: for each left row, look up matching right rows via hash
/// 3. Emit matched pairs (applying any remaining non-equi condition)
/// 4. For outer joins, emit unmatched rows with NULLs
pub struct HashJoin {
    left: Box<dyn Executor>,
    right: Box<dyn Executor>,
    join_type: JoinType,
    /// Column indices in left input that form the equi-join key
    left_keys: Vec<usize>,
    /// Column indices in right input that form the equi-join key
    right_keys: Vec<usize>,
    /// Per-key-part comparison collation
    key_collations: Vec<CollationId>,
    /// Per-key-part flag: true when either join key column is Float/Double (or
    /// yields a runtime `Datum::Float`) so both build and probe keys use
    /// `KeyDomain::Float` (matching `Datum::sql_eq`).
    float_keys: Vec<bool>,
    /// True if any entry in `float_keys` is true (fast-path guard for
    /// `Datum::sql_eq` verification on float-domain candidates).
    has_float_keys: bool,
    /// Remaining non-equi condition (evaluated on combined row)
    condition: Option<Arc<ExecExpr>>,
    /// Bound prepared-statement parameters
    params: Arc<[Datum]>,
    left_width: usize,
    right_width: usize,

    // Build side
    /// Hash table: canonical equi-key → indices into right_rows
    hash_table: HashMap<Vec<CanonicalKey>, Vec<usize>>,
    /// All right-side rows
    right_rows: Vec<Row>,
    /// Tracks which right rows have been matched (for right/full outer join)
    right_matched: Vec<bool>,

    // Probe state
    current_left: Option<Row>,
    left_batch: VecDeque<Row>,
    left_buf: Vec<Row>,
    /// Indices into right_rows that match current left key
    current_matches: Vec<usize>,
    match_pos: usize,
    /// Whether current left row has matched any right row
    left_matched: bool,
    /// Whether the main probe loop is done
    main_loop_done: bool,
    /// Position for emitting unmatched right rows (right/full outer)
    unmatched_right_pos: usize,
    /// User variables
    user_variables: UserVariables,
}

impl HashJoin {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: Box<dyn Executor>,
        right: Box<dyn Executor>,
        join_type: JoinType,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        condition: Option<ResolvedExpr>,
        left_width: usize,
        right_width: usize,
        user_variables: UserVariables,
    ) -> Self {
        Self::from_compiled(
            left,
            right,
            join_type,
            left_keys,
            right_keys,
            condition.as_ref().map(ExecExpr::compile_arc),
            empty_params(),
            left_width,
            right_width,
            user_variables,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_compiled(
        left: Box<dyn Executor>,
        right: Box<dyn Executor>,
        join_type: JoinType,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        condition: Option<Arc<ExecExpr>>,
        params: Arc<[Datum]>,
        left_width: usize,
        right_width: usize,
        user_variables: UserVariables,
    ) -> Self {
        let key_len = left_keys.len();
        HashJoin {
            left,
            right,
            join_type,
            left_keys,
            right_keys,
            key_collations: vec![CollationId::DEFAULT; key_len],
            float_keys: vec![false; key_len],
            has_float_keys: false,
            condition,
            params,
            left_width,
            right_width,
            hash_table: HashMap::new(),
            right_rows: Vec::new(),
            right_matched: Vec::new(),
            current_left: None,
            left_batch: VecDeque::new(),
            left_buf: Vec::new(),
            current_matches: Vec::new(),
            match_pos: 0,
            left_matched: false,
            main_loop_done: false,
            unmatched_right_pos: 0,
            user_variables,
        }
    }

    /// Configure which join-key positions promote to `KeyDomain::Float`
    /// (true whenever either the left or right join key column is Float/Double).
    pub fn with_float_keys(mut self, float_keys: Vec<bool>) -> Self {
        self.has_float_keys = float_keys.iter().any(|&f| f);
        self.float_keys = float_keys;
        self
    }

    /// Configure per-key-part comparison collations for equi-join hashing.
    pub fn with_key_collations(mut self, key_collations: Vec<CollationId>) -> Self {
        self.key_collations = key_collations;
        self
    }

    /// Populate (or rebuild) `self.hash_table` from `self.right_rows` using
    /// the current `self.float_keys` domain configuration.
    fn rebuild_hash_table(&mut self) {
        self.hash_table.clear();
        for (idx, row) in self.right_rows.iter().enumerate() {
            let key = Self::extract_key(
                row,
                &self.right_keys,
                &self.float_keys,
                &self.key_collations,
            );
            // SQL: NULL keys never match, so skip indexing them
            if !Self::key_has_null(&key) {
                self.hash_table.entry(key).or_default().push(idx);
            }
        }
    }

    /// Verify float-domain join key pairs with `Datum::sql_eq` so that
    /// promoting a key column to `KeyDomain::Float` never causes false
    /// positives between exact non-float datums that round to the same `f64`
    /// (e.g., two distinct large `BIGINT`s above 2^53).
    fn verify_float_keys(&self, left_row: &Row, right_row: &Row) -> bool {
        for (pos, (&lk, &rk)) in self
            .left_keys
            .iter()
            .zip(self.right_keys.iter())
            .enumerate()
        {
            if self.float_keys.get(pos).copied().unwrap_or(false) {
                let col = self
                    .key_collations
                    .get(pos)
                    .copied()
                    .unwrap_or(CollationId::DEFAULT);
                match (left_row.get(lk), right_row.get(rk)) {
                    (Ok(l), Ok(r)) if !l.is_null() && !r.is_null() && l.sql_eq(r, col) => {}
                    _ => return false,
                }
            }
        }
        true
    }

    /// Extract canonical equi-join key from a row using the given column indices
    fn extract_key(
        row: &Row,
        key_indices: &[usize],
        float_keys: &[bool],
        key_collations: &[CollationId],
    ) -> Vec<CanonicalKey> {
        key_indices
            .iter()
            .enumerate()
            .map(|(pos, &idx)| {
                let d = row.get(idx).unwrap_or(&Datum::Null);
                let col = key_collations
                    .get(pos)
                    .copied()
                    .unwrap_or(CollationId::DEFAULT);
                if float_keys.get(pos).copied().unwrap_or(false) {
                    CanonicalKey::from_datum_in_domain(d, KeyDomain::Float)
                        .unwrap_or_else(|| CanonicalKey::from_datum(d, col))
                } else {
                    CanonicalKey::from_datum(d, col)
                }
            })
            .collect()
    }

    /// Returns true if any key part is NULL.
    /// Per SQL semantics, NULL keys must never match in joins.
    fn key_has_null(key: &[CanonicalKey]) -> bool {
        key.iter().any(CanonicalKey::is_null)
    }

    fn null_row(width: usize) -> Row {
        Row::new(vec![Datum::Null; width])
    }

    /// Check remaining non-equi condition on combined row
    async fn check_condition(&mut self, combined: &Row) -> ExecutorResult<bool> {
        match &self.condition {
            Some(cond) => {
                let strict = StrictFlags::from_vars(&self.user_variables);
                let ctx =
                    EvalCtx::with_strict(combined, &self.params, &self.user_variables, strict);
                let result = eval!(cond, &ctx)?;
                Ok(result.as_bool().unwrap_or(false))
            }
            None => Ok(true),
        }
    }
    async fn advance_left(&mut self) -> ExecutorResult<()> {
        if self.left_batch.is_empty() {
            self.left_buf.clear();
            self.left.next_batch(&mut self.left_buf).await?;
            self.left_batch.extend(self.left_buf.drain(..));
        }
        self.current_left = self.left_batch.pop_front();
        if let Some(ref lr) = self.current_left {
            let mut promoted = false;
            for (pos, &lk) in self.left_keys.iter().enumerate() {
                if !self.float_keys[pos] && matches!(lr.get(lk), Ok(Datum::Float(_))) {
                    self.float_keys[pos] = true;
                    promoted = true;
                }
            }
            if promoted {
                self.has_float_keys = true;
                self.rebuild_hash_table();
            }
        }
        if let Some(ref lr) = self.current_left {
            let key =
                Self::extract_key(lr, &self.left_keys, &self.float_keys, &self.key_collations);
            self.current_matches = if Self::key_has_null(&key) {
                Vec::new()
            } else {
                self.hash_table.get(&key).cloned().unwrap_or_default()
            };
        } else {
            self.current_matches.clear();
        }
        self.match_pos = 0;
        self.left_matched = false;
        Ok(())
    }
}

#[async_trait]
impl Executor for HashJoin {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.left.open().await?;
        self.right.open().await?;

        // Build phase: materialize right side in batches, detecting any runtime
        // Float keys on the build side before hashing into the hash table.
        self.right_rows.clear();
        self.hash_table.clear();
        let key_len = self.left_keys.len().max(self.right_keys.len());
        if self.float_keys.len() < key_len {
            self.float_keys.resize(key_len, false);
        }

        let mut buf = Vec::with_capacity(super::DEFAULT_BATCH_SIZE);
        let mut batches = 0usize;
        loop {
            if batches > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            buf.clear();
            self.right.next_batch(&mut buf).await?;
            if buf.is_empty() {
                break;
            }
            for row in buf.drain(..) {
                for (pos, &rk) in self.right_keys.iter().enumerate() {
                    if !self.float_keys[pos] && matches!(row.get(rk), Ok(Datum::Float(_))) {
                        self.float_keys[pos] = true;
                    }
                }
                self.right_rows.push(row);
            }
            batches += 1;
        }

        self.has_float_keys = self.float_keys.iter().any(|&f| f);
        self.rebuild_hash_table();

        self.right_matched = vec![false; self.right_rows.len()];
        self.left_batch.clear();
        self.left_buf.clear();

        // Start probe phase
        self.advance_left().await?;
        self.main_loop_done = false;
        self.unmatched_right_pos = 0;

        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        let mut work = 0usize;
        if !self.main_loop_done {
            loop {
                let left_row = match &self.current_left {
                    Some(row) => row.clone(),
                    None => {
                        self.main_loop_done = true;
                        break;
                    }
                };

                while self.match_pos < self.current_matches.len() {
                    if work > 0 && work.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                        super::cancel::yield_checkpoint().await?;
                    }
                    work += 1;

                    let right_idx = self.current_matches[self.match_pos];
                    self.match_pos += 1;

                    let right_row = &self.right_rows[right_idx];
                    if self.has_float_keys && !self.verify_float_keys(&left_row, right_row) {
                        continue;
                    }
                    let combined = Row::concat_ref(&left_row, right_row);

                    if self.check_condition(&combined).await? {
                        self.left_matched = true;
                        if matches!(self.join_type, JoinType::Right | JoinType::Full) {
                            self.right_matched[right_idx] = true;
                        }
                        out.push(combined);
                        if out.len() >= super::DEFAULT_BATCH_SIZE {
                            return Ok(());
                        }
                    }
                }

                // No more matches for this left row
                if !self.left_matched && matches!(self.join_type, JoinType::Left | JoinType::Full) {
                    let null_right = Self::null_row(self.right_width);
                    out.push(Row::concat_ref(&left_row, &null_right));
                }

                self.advance_left().await?;
                if work > 0 && work.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                    super::cancel::yield_checkpoint().await?;
                }
                work += 1;

                if out.len() >= super::DEFAULT_BATCH_SIZE {
                    return Ok(());
                }
            }
        }

        // Emit unmatched right rows for right/full outer join
        if matches!(self.join_type, JoinType::Right | JoinType::Full) {
            while self.unmatched_right_pos < self.right_rows.len() {
                let pos = self.unmatched_right_pos;
                self.unmatched_right_pos += 1;

                if !self.right_matched[pos] {
                    let null_left = Self::null_row(self.left_width);
                    let right_row = self.right_rows[pos].clone();
                    out.push(null_left.concat(right_row));
                    if out.len() >= super::DEFAULT_BATCH_SIZE {
                        return Ok(());
                    }
                }
            }
        }

        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.hash_table.clear();
        self.right_rows.clear();
        self.right_matched.clear();
        self.current_left = None;
        self.left_batch.clear();
        self.left_buf.clear();
        self.current_matches.clear();
        self.left.close().await?;
        self.right.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::DataType;
    use crate::planner::logical::{BinaryOp, ResolvedColumn};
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

    fn mock(rows: Vec<Row>) -> Box<dyn Executor> {
        Box::new(MockExecutor { rows, position: 0 })
    }

    #[tokio::test]
    async fn test_hash_inner_join() {
        // Left: (id, name)  Right: (user_id, order)
        let left = mock(vec![
            Row::new(vec![Datum::Int(1), Datum::String("alice".into())]),
            Row::new(vec![Datum::Int(2), Datum::String("bob".into())]),
            Row::new(vec![Datum::Int(3), Datum::String("carol".into())]),
        ]);
        let right = mock(vec![
            Row::new(vec![Datum::Int(1), Datum::String("order1".into())]),
            Row::new(vec![Datum::Int(1), Datum::String("order2".into())]),
            Row::new(vec![Datum::Int(2), Datum::String("order3".into())]),
        ]);

        // Equi: left.col0 = right.col0
        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Inner,
            vec![0], // left key: col 0
            vec![0], // right key: col 0
            None,
            2,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        // alice matches 2, bob matches 1, carol matches 0
        assert_eq!(results.len(), 3);
        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_left_join() {
        let left = mock(vec![
            Row::new(vec![Datum::Int(1)]),
            Row::new(vec![Datum::Int(2)]),
            Row::new(vec![Datum::Int(3)]), // no match
        ]);
        let right = mock(vec![
            Row::new(vec![Datum::Int(1), Datum::String("a".into())]),
            Row::new(vec![Datum::Int(2), Datum::String("b".into())]),
        ]);

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Left,
            vec![0],
            vec![0],
            None,
            1,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        assert_eq!(results.len(), 3); // 1→a, 2→b, 3→NULL,NULL

        // Row with id=3 should have NULL right side
        let row3 = &results[2];
        assert_eq!(row3.get(0).unwrap().as_int(), Some(3));
        assert!(row3.get(1).unwrap().is_null());
        assert!(row3.get(2).unwrap().is_null());

        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_right_join() {
        let left = mock(vec![
            Row::new(vec![Datum::Int(1)]),
            Row::new(vec![Datum::Int(2)]),
        ]);
        let right = mock(vec![
            Row::new(vec![Datum::Int(1), Datum::String("a".into())]),
            Row::new(vec![Datum::Int(3), Datum::String("c".into())]), // no match
        ]);

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Right,
            vec![0],
            vec![0],
            None,
            1,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        assert_eq!(results.len(), 2); // 1→a, NULL→c
        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_full_join() {
        let left = mock(vec![
            Row::new(vec![Datum::Int(1)]),
            Row::new(vec![Datum::Int(3)]), // no match on right
        ]);
        let right = mock(vec![
            Row::new(vec![Datum::Int(1), Datum::String("a".into())]),
            Row::new(vec![Datum::Int(2), Datum::String("b".into())]), // no match on left
        ]);

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Full,
            vec![0],
            vec![0],
            None,
            1,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        // 1→a, 3→NULL,NULL, NULL→2,b
        assert_eq!(results.len(), 3);
        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_join_with_remaining_condition() {
        // Left: (id, val)  Right: (id, threshold)
        // Equi on id, remaining: left.val > right.threshold
        let left = mock(vec![
            Row::new(vec![Datum::Int(1), Datum::Int(10)]),
            Row::new(vec![Datum::Int(1), Datum::Int(5)]),
        ]);
        let right = mock(vec![Row::new(vec![Datum::Int(1), Datum::Int(7)])]);

        // Remaining condition: combined col 1 (left.val) > combined col 3 (right.threshold)
        let remaining = ResolvedExpr::BinaryOp {
            left: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "l".into(),
                name: "val".into(),
                index: 1,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })),
            op: BinaryOp::Gt,
            right: Box::new(ResolvedExpr::Column(ResolvedColumn {
                table: "r".into(),
                name: "threshold".into(),
                index: 3,
                data_type: DataType::Int,
                nullable: false,
                default_value: None,
                is_outer_ref: false,
                collation: crate::collation::CollationId::DEFAULT,
                type_meta: Default::default(),
                enum_set: None,
            })),
            result_type: DataType::Boolean,
        };

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Inner,
            vec![0],
            vec![0],
            Some(remaining),
            2,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        // Only (1,10) matches because 10 > 7, (1,5) fails because 5 > 7 is false
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].get(1).unwrap().as_int(), Some(10));

        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_join_empty_right() {
        let left = mock(vec![Row::new(vec![Datum::Int(1)])]);
        let right = mock(vec![]);

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Inner,
            vec![0],
            vec![0],
            None,
            1,
            1,
            empty_vars(),
        );
        join.open().await.unwrap();

        let count = crate::executor::collect_rows(&mut join)
            .await
            .unwrap()
            .len();
        assert_eq!(count, 0);
        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_join_empty_left() {
        let left = mock(vec![]);
        let right = mock(vec![Row::new(vec![Datum::Int(1)])]);

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Inner,
            vec![0],
            vec![0],
            None,
            1,
            1,
            empty_vars(),
        );
        join.open().await.unwrap();

        let count = crate::executor::collect_rows(&mut join)
            .await
            .unwrap()
            .len();
        assert_eq!(count, 0);
        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_join_multi_key() {
        // Composite equi-join key: (col0, col1)
        let left = mock(vec![
            Row::new(vec![Datum::Int(1), Datum::String("a".into())]),
            Row::new(vec![Datum::Int(1), Datum::String("b".into())]),
        ]);
        let right = mock(vec![
            Row::new(vec![
                Datum::Int(1),
                Datum::String("a".into()),
                Datum::Int(100),
            ]),
            Row::new(vec![
                Datum::Int(1),
                Datum::String("b".into()),
                Datum::Int(200),
            ]),
        ]);

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Inner,
            vec![0, 1], // left keys
            vec![0, 1], // right keys
            None,
            2,
            3,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        assert_eq!(results.len(), 2);
        // (1,"a") matches (1,"a",100)
        assert_eq!(results[0].get(4).unwrap().as_int(), Some(100));
        // (1,"b") matches (1,"b",200)
        assert_eq!(results[1].get(4).unwrap().as_int(), Some(200));

        join.close().await.unwrap();
    }

    // --- NULL key handling tests (SQL: NULL != NULL in join keys) ---

    #[tokio::test]
    async fn test_hash_join_inner_null_keys_do_not_match() {
        let left = mock(vec![
            Row::new(vec![Datum::Null, Datum::String("left_null".into())]),
            Row::new(vec![Datum::Int(1), Datum::String("left_one".into())]),
        ]);
        let right = mock(vec![
            Row::new(vec![Datum::Null, Datum::String("right_null".into())]),
            Row::new(vec![Datum::Int(1), Datum::String("right_one".into())]),
        ]);

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Inner,
            vec![0],
            vec![0],
            None,
            2,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        // Only Int(1) matches; NULL keys must not join
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].get(0).unwrap().as_int(), Some(1));
        assert_eq!(results[0].get(2).unwrap().as_int(), Some(1));
        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_join_left_outer_null_keys() {
        let left = mock(vec![
            Row::new(vec![Datum::Null, Datum::String("left_null".into())]),
            Row::new(vec![Datum::Int(1), Datum::String("left_one".into())]),
        ]);
        let right = mock(vec![
            Row::new(vec![Datum::Null, Datum::String("right_null".into())]),
            Row::new(vec![Datum::Int(1), Datum::String("right_one".into())]),
        ]);

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Left,
            vec![0],
            vec![0],
            None,
            2,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        // Both left rows appear; NULL-keyed left row gets NULL right columns
        assert_eq!(results.len(), 2);
        for row in &results {
            if row.get(0).unwrap().is_null() {
                // Unmatched: right side must be NULL
                assert!(row.get(2).unwrap().is_null());
                assert!(row.get(3).unwrap().is_null());
            } else {
                // Matched: right side has real values
                assert_eq!(row.get(2).unwrap().as_int(), Some(1));
            }
        }
        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_join_full_outer_null_keys() {
        let left = mock(vec![
            Row::new(vec![Datum::Null, Datum::String("left_null".into())]),
            Row::new(vec![Datum::Int(1), Datum::String("left_one".into())]),
        ]);
        let right = mock(vec![
            Row::new(vec![Datum::Null, Datum::String("right_null".into())]),
            Row::new(vec![Datum::Int(1), Datum::String("right_one".into())]),
        ]);

        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Full,
            vec![0],
            vec![0],
            None,
            2,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();

        let results = crate::executor::collect_rows(&mut join).await.unwrap();

        // 3 rows: joined(1,1), unmatched left(NULL), unmatched right(NULL)
        assert_eq!(results.len(), 3);

        let mut saw_joined = false;
        let mut saw_left_null = false;
        let mut saw_right_null = false;
        for row in &results {
            match (row.get(0).unwrap().is_null(), row.get(2).unwrap().is_null()) {
                (false, false) => {
                    // Joined row
                    assert_eq!(row.get(0).unwrap().as_int(), Some(1));
                    assert_eq!(row.get(2).unwrap().as_int(), Some(1));
                    saw_joined = true;
                }
                (false, true) => {
                    // Unmatched left (NULL-keyed), right side padded with NULLs
                    // But left key is NULL here... actually this is left_null row
                    panic!("non-null left with null right shouldn't happen in this dataset");
                }
                (true, true) => {
                    // Unmatched left NULL-key row (right side padded) or
                    // unmatched right NULL-key row (left side padded)
                    let left_payload = row.get(1).unwrap();
                    let right_payload = row.get(3).unwrap();
                    if left_payload.as_str() == Some("left_null") && right_payload.is_null() {
                        saw_left_null = true;
                    } else if left_payload.is_null() && right_payload.as_str() == Some("right_null")
                    {
                        saw_right_null = true;
                    } else {
                        panic!("Unexpected NULL/NULL row: {row:?}");
                    }
                }
                (true, false) => {
                    // Unmatched right row (left padded with NULLs)
                    // right key is NULL but right payload present
                    if row.get(3).unwrap().as_str() == Some("right_null") {
                        saw_right_null = true;
                    } else {
                        panic!("Unexpected row");
                    }
                }
            }
        }
        assert!(saw_joined, "missing joined row");
        assert!(saw_left_null, "missing unmatched left NULL-key row");
        assert!(saw_right_null, "missing unmatched right NULL-key row");
        join.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_hash_join_decimal_and_double_keys_match() {
        // Table d(k, x DECIMAL(10,2), f DOUBLE) with (1, 0.10, 0.1), (2, 0.50, 0.5), (3, 1.00, 1.0)
        // SELECT a.k FROM d a JOIN d b ON a.x = b.f -> must match all 3 rows (1, 2, 3)
        let rows = vec![
            Row::new(vec![
                Datum::Int(1),
                Datum::Decimal {
                    value: 10,
                    scale: 2,
                },
                Datum::Float(0.1),
            ]),
            Row::new(vec![
                Datum::Int(2),
                Datum::Decimal {
                    value: 50,
                    scale: 2,
                },
                Datum::Float(0.5),
            ]),
            Row::new(vec![
                Datum::Int(3),
                Datum::Decimal {
                    value: 100,
                    scale: 2,
                },
                Datum::Float(1.0),
            ]),
        ];
        let left = mock(rows.clone());
        let right = mock(rows.clone());
        let mut join = HashJoin::new(
            left,
            right,
            JoinType::Inner,
            vec![1], // a.x (DECIMAL)
            vec![2], // b.f (DOUBLE)
            None,
            3,
            3,
            empty_vars(),
        );
        join.open().await.unwrap();
        let results = crate::executor::collect_rows(&mut join).await.unwrap();
        join.close().await.unwrap();
        let mut matched_ks: Vec<i64> = results
            .iter()
            .map(|r| r.get(0).unwrap().as_int().unwrap())
            .collect();
        matched_ks.sort();
        assert_eq!(
            matched_ks,
            vec![1, 2, 3],
            "DECIMAL(0.10/0.50/1.00) JOIN DOUBLE(0.1/0.5/1.0) must match all 3 rows"
        );

        // Also test the reversed direction: DOUBLE on left (probe), DECIMAL on right (build)
        // with schema-driven float_keys.
        let mut join_rev = HashJoin::new(
            mock(rows.clone()),
            mock(rows),
            JoinType::Inner,
            vec![2], // a.f (DOUBLE)
            vec![1], // b.x (DECIMAL)
            None,
            3,
            3,
            empty_vars(),
        )
        .with_float_keys(vec![true]);
        join_rev.open().await.unwrap();
        let rev_results = crate::executor::collect_rows(&mut join_rev).await.unwrap();
        join_rev.close().await.unwrap();
        let mut rev_ks: Vec<i64> = rev_results
            .iter()
            .map(|r| r.get(0).unwrap().as_int().unwrap())
            .collect();
        rev_ks.sort();
        assert_eq!(
            rev_ks,
            vec![1, 2, 3],
            "DOUBLE(0.1/0.5/1.0) JOIN DECIMAL(0.10/0.50/1.00) must match all 3 rows"
        );
    }

    #[tokio::test]
    async fn test_hash_join_probe_runtime_float_against_decimal_without_float_keys() {
        // Probe (left) produces Datum::Float at runtime while float_keys is NOT
        // pre-set from schema (e.g. expression/derived column whose planned type
        // was not Float/Double). Build (right) has DECIMAL values 0.10, 0.50, 1.00.
        let left_rows = vec![
            Row::new(vec![Datum::Int(1), Datum::Float(0.1)]),
            Row::new(vec![Datum::Int(2), Datum::Float(0.5)]),
            Row::new(vec![Datum::Int(3), Datum::Float(1.0)]),
            // Also include an exact large Int that shares an f64 rounding bucket
            // with 9007199254740993 so we verify float promotion does not cause
            // false-positive Int-vs-Int matches.
            Row::new(vec![Datum::Int(4), Datum::Int(9_007_199_254_740_992)]),
        ];
        let right_rows = vec![
            Row::new(vec![
                Datum::Int(10),
                Datum::Decimal {
                    value: 10,
                    scale: 2,
                },
            ]),
            Row::new(vec![
                Datum::Int(20),
                Datum::Decimal {
                    value: 50,
                    scale: 2,
                },
            ]),
            Row::new(vec![
                Datum::Int(30),
                Datum::Decimal {
                    value: 100,
                    scale: 2,
                },
            ]),
            Row::new(vec![Datum::Int(40), Datum::Int(9_007_199_254_740_993)]),
        ];

        // Deliberately omit `.with_float_keys(...)` so float_keys starts as [false].
        let mut join = HashJoin::new(
            mock(left_rows),
            mock(right_rows),
            JoinType::Inner,
            vec![1],
            vec![1],
            None,
            2,
            2,
            empty_vars(),
        );
        join.open().await.unwrap();
        let results = crate::executor::collect_rows(&mut join).await.unwrap();
        join.close().await.unwrap();

        let mut pairs: Vec<(i64, i64)> = results
            .iter()
            .map(|r| {
                (
                    r.get(0).unwrap().as_int().unwrap(),
                    r.get(2).unwrap().as_int().unwrap(),
                )
            })
            .collect();
        pairs.sort();
        assert_eq!(
            pairs,
            vec![(1, 10), (2, 20), (3, 30)],
            "probe-side runtime Float must match build-side Decimal without false Int-vs-Int matches"
        );
    }
}
