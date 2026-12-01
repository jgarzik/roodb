//! Single row executor (TABLE_DEE)

use super::error::ExecutorResult;
use super::row::Row;
use super::Executor;

/// Executor that yields exactly one empty row (TABLE_DEE)
pub struct SingleRow {
    returned: bool,
}

impl SingleRow {
    pub fn new() -> Self {
        SingleRow { returned: false }
    }
}

impl Default for SingleRow {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl Executor for SingleRow {
    async fn open(&mut self) -> ExecutorResult<()> {
        self.returned = false;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if !self.returned {
            self.returned = true;
            out.push(Row::empty());
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        Ok(())
    }
}

/// Executor that yields zero rows without touching storage (proven-empty plans).
pub struct Empty;

impl Empty {
    pub fn new() -> Self {
        Empty
    }
}

impl Default for Empty {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl Executor for Empty {
    async fn open(&mut self) -> ExecutorResult<()> {
        Ok(())
    }

    async fn next_batch(&mut self, _out: &mut Vec<Row>) -> ExecutorResult<()> {
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        Ok(())
    }
}
