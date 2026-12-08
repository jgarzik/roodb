//! Distinct executor
//!
//! Implements SELECT DISTINCT using a hash set.

use std::collections::HashSet;

use async_trait::async_trait;

use super::error::ExecutorResult;
use super::key::CanonicalKey;
use super::row::Row;
use super::Executor;
use crate::collation::CollationId;

/// Hash-based distinct executor
pub struct HashDistinct {
    /// Input executor
    input: Box<dyn Executor>,
    /// Per-column collations for deduplication
    collations: Vec<CollationId>,
    /// Seen rows (for deduplication)
    seen: HashSet<Vec<CanonicalKey>>,
    /// Reusable input batch buffer
    in_batch: Vec<Row>,
}

impl HashDistinct {
    /// Create a new distinct executor
    pub fn new(input: Box<dyn Executor>) -> Self {
        Self::with_collations(input, Vec::new())
    }

    /// Create a new distinct executor with per-column collations
    pub fn with_collations(input: Box<dyn Executor>, collations: Vec<CollationId>) -> Self {
        HashDistinct {
            input,
            collations,
            seen: HashSet::new(),
            in_batch: Vec::new(),
        }
    }
}

#[async_trait]
impl Executor for HashDistinct {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.seen.clear();
        self.in_batch.clear();
        self.input.open().await
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        let mut pulls = 0usize;
        loop {
            if pulls > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            self.in_batch.clear();
            self.input.next_batch(&mut self.in_batch).await?;
            if self.in_batch.is_empty() {
                return Ok(());
            }
            pulls += 1;
            for row in self.in_batch.drain(..) {
                let key = CanonicalKey::from_row_collated(row.values(), &self.collations);
                if self.seen.insert(key) {
                    out.push(row);
                }
            }
            if !out.is_empty() {
                return Ok(());
            }
        }
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.seen.clear();
        self.in_batch.clear();
        self.input.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::datum::Datum;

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
    async fn test_distinct() {
        let rows = vec![
            Row::new(vec![Datum::Int(1)]),
            Row::new(vec![Datum::Int(2)]),
            Row::new(vec![Datum::Int(1)]), // duplicate
            Row::new(vec![Datum::Int(3)]),
            Row::new(vec![Datum::Int(2)]), // duplicate
        ];
        let input = Box::new(MockExecutor { rows, position: 0 });

        let mut distinct = HashDistinct::new(input);
        distinct.open().await.unwrap();

        let results: Vec<_> = crate::executor::collect_rows(&mut distinct)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get(0).unwrap().as_int().unwrap())
            .collect();

        assert_eq!(results.len(), 3);
        assert!(results.contains(&1));
        assert!(results.contains(&2));
        assert!(results.contains(&3));

        distinct.close().await.unwrap();
    }
}
