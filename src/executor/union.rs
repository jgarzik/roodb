//! Union executor
//!
//! Concatenates results from two child executors.
//! UNION ALL returns all rows; UNION removes duplicates.

use std::collections::HashSet;

use async_trait::async_trait;

use super::error::ExecutorResult;
use super::key::CanonicalKey;
use super::row::Row;
use super::Executor;
use crate::collation::CollationId;

/// Union executor: runs left side, then right side, concatenating results.
/// For UNION (not ALL), deduplicates rows via hash set.
pub struct Union {
    left: Box<dyn Executor>,
    right: Box<dyn Executor>,
    left_exhausted: bool,
    right_opened: bool,
    collations: Vec<CollationId>,
    seen: Option<HashSet<Vec<CanonicalKey>>>,
    in_batch: Vec<Row>,
}

impl Union {
    pub fn new(left: Box<dyn Executor>, right: Box<dyn Executor>, all: bool) -> Self {
        Self::with_collations(left, right, all, Vec::new())
    }

    pub fn with_collations(
        left: Box<dyn Executor>,
        right: Box<dyn Executor>,
        all: bool,
        collations: Vec<CollationId>,
    ) -> Self {
        Union {
            left,
            right,
            left_exhausted: false,
            right_opened: false,
            collations,
            seen: if all { None } else { Some(HashSet::new()) },
            in_batch: Vec::new(),
        }
    }
}

#[async_trait]
impl Executor for Union {
    async fn open(&mut self) -> ExecutorResult<()> {
        if self.right_opened {
            self.right.close().await?;
            self.right_opened = false;
        }
        self.left.open().await?;
        self.left_exhausted = false;
        self.in_batch.clear();
        if let Some(ref mut seen) = self.seen {
            seen.clear();
        }
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        let mut pulls = 0usize;
        loop {
            if pulls > 0 {
                super::cancel::yield_checkpoint().await?;
            }
            self.in_batch.clear();
            if !self.left_exhausted {
                self.left.next_batch(&mut self.in_batch).await?;
                if self.in_batch.is_empty() {
                    self.left_exhausted = true;
                    if !self.right_opened {
                        self.right.open().await?;
                        self.right_opened = true;
                    }
                    self.right.next_batch(&mut self.in_batch).await?;
                }
            } else {
                if !self.right_opened {
                    self.right.open().await?;
                    self.right_opened = true;
                }
                self.right.next_batch(&mut self.in_batch).await?;
            }
            if self.in_batch.is_empty() {
                return Ok(());
            }
            pulls += 1;

            if let Some(ref mut seen) = self.seen {
                for row in self.in_batch.drain(..) {
                    let key = CanonicalKey::from_row_collated(row.values(), &self.collations);
                    if seen.insert(key) {
                        out.push(row);
                    }
                }
                if !out.is_empty() {
                    return Ok(());
                }
            } else {
                out.append(&mut self.in_batch);
                return Ok(());
            }
        }
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.in_batch.clear();
        self.left.close().await?;
        if self.right_opened {
            self.right.close().await?;
            self.right_opened = false;
        }
        Ok(())
    }
}
