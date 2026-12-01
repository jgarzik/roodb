//! Limit executor
//!
//! Implements LIMIT and OFFSET for query results.

use async_trait::async_trait;

use super::error::ExecutorResult;
use super::row::Row;
use super::Executor;

/// Limit executor
pub struct Limit {
    /// Input executor
    input: Box<dyn Executor>,
    /// Maximum rows to return (None = unlimited)
    limit: Option<u64>,
    /// Rows to skip
    offset: u64,
    /// Number of rows skipped so far
    skipped: u64,
    /// Number of rows returned so far
    returned: u64,
    /// Reusable input batch buffer
    in_batch: Vec<Row>,
}

impl Limit {
    /// Create a new limit executor
    pub fn new(input: Box<dyn Executor>, limit: Option<u64>, offset: Option<u64>) -> Self {
        Limit {
            input,
            limit,
            offset: offset.unwrap_or(0),
            skipped: 0,
            returned: 0,
            in_batch: Vec::new(),
        }
    }
}

#[async_trait]
impl Executor for Limit {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.skipped = 0;
        self.returned = 0;
        self.in_batch.clear();
        self.input.open().await
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if let Some(limit) = self.limit {
            if self.returned >= limit {
                return Ok(());
            }
        }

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
                if self.skipped < self.offset {
                    self.skipped += 1;
                    continue;
                }
                if let Some(limit) = self.limit {
                    if self.returned >= limit {
                        return Ok(());
                    }
                }
                self.returned += 1;
                out.push(row);
                if let Some(limit) = self.limit {
                    if self.returned >= limit {
                        return Ok(());
                    }
                }
            }
            if !out.is_empty() {
                return Ok(());
            }
        }
    }

    async fn close(&mut self) -> ExecutorResult<()> {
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
    async fn test_limit_only() {
        let rows: Vec<Row> = (0..10).map(|i| Row::new(vec![Datum::Int(i)])).collect();
        let input = Box::new(MockExecutor { rows, position: 0 });

        let mut limit = Limit::new(input, Some(3), None);
        limit.open().await.unwrap();

        let got = crate::executor::collect_rows(&mut limit).await.unwrap();
        let vals: Vec<_> = got
            .iter()
            .map(|r| r.get(0).unwrap().as_int().unwrap())
            .collect();
        assert_eq!(vals, vec![0, 1, 2]);

        limit.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_offset_only() {
        let rows: Vec<Row> = (0..5).map(|i| Row::new(vec![Datum::Int(i)])).collect();
        let input = Box::new(MockExecutor { rows, position: 0 });

        let mut limit = Limit::new(input, None, Some(3));
        limit.open().await.unwrap();

        let got = crate::executor::collect_rows(&mut limit).await.unwrap();
        let vals: Vec<_> = got
            .iter()
            .map(|r| r.get(0).unwrap().as_int().unwrap())
            .collect();
        assert_eq!(vals, vec![3, 4]);

        limit.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_limit_and_offset() {
        let rows: Vec<Row> = (0..10).map(|i| Row::new(vec![Datum::Int(i)])).collect();
        let input = Box::new(MockExecutor { rows, position: 0 });

        let mut limit = Limit::new(input, Some(2), Some(5));
        limit.open().await.unwrap();

        let got = crate::executor::collect_rows(&mut limit).await.unwrap();
        let vals: Vec<_> = got
            .iter()
            .map(|r| r.get(0).unwrap().as_int().unwrap())
            .collect();
        assert_eq!(vals, vec![5, 6]);

        limit.close().await.unwrap();
    }
}
