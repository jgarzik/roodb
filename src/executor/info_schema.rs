//! Executor for virtual `information_schema` tables.

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use crate::catalog::info_schema::InfoSchemaTable;
use crate::catalog::Catalog;
use crate::server::connections::ProcessList;
use crate::server::session::UserVariables;
use crate::sql::EffectivePrivileges;

use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{EvalCtx, ExecExpr};
use super::row::Row;
use super::Executor;

/// Streams rows materialized from a virtual `information_schema` table,
/// applying privilege visibility filtering and any pushed-down `WHERE` filter.
pub struct InfoSchemaScan {
    table: InfoSchemaTable,
    catalog: Arc<RwLock<Catalog>>,
    filter: Option<Arc<ExecExpr>>,
    params: Arc<[Datum]>,
    user_variables: UserVariables,
    /// Where `PROCESSLIST` rows come from; without it the table is empty.
    processes: Option<ProcessList>,
    /// Caller's effective privileges for filtering visible schemas/tables/routines/triggers.
    privileges: Option<Arc<EffectivePrivileges>>,
    rows: Vec<Row>,
    cursor: usize,
}

impl InfoSchemaScan {
    pub fn new(
        table: InfoSchemaTable,
        catalog: Arc<RwLock<Catalog>>,
        filter: Option<Arc<ExecExpr>>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
        processes: Option<ProcessList>,
        privileges: Option<Arc<EffectivePrivileges>>,
    ) -> Self {
        Self {
            table,
            catalog,
            filter,
            params,
            user_variables,
            processes,
            privileges,
            rows: Vec::new(),
            cursor: 0,
        }
    }
}

#[async_trait]
impl Executor for InfoSchemaScan {
    async fn open(&mut self) -> ExecutorResult<()> {
        let all_rows = match (self.table, &self.processes) {
            (InfoSchemaTable::Processlist, Some(processes)) => processes.rows(),
            _ => {
                let guard = self.catalog.read();
                self.table
                    .materialize_filtered(&guard, self.privileges.as_deref())
            }
        };
        if let Some(ref filter) = self.filter {
            let strict = StrictFlags::from_vars(&self.user_variables);
            let mut filtered = Vec::with_capacity(all_rows.len());
            for (i, row) in all_rows.into_iter().enumerate() {
                if i > 0 && i.is_multiple_of(super::DEFAULT_BATCH_SIZE * 2) {
                    super::cancel::yield_checkpoint().await?;
                }
                let ctx = EvalCtx::with_strict(&row, &self.params, &self.user_variables, strict);
                if eval!(filter, &ctx)?.as_bool().unwrap_or(false) {
                    filtered.push(row);
                }
            }
            self.rows = filtered;
        } else {
            self.rows = all_rows;
        }
        self.cursor = 0;
        Ok(())
    }

    async fn next_batch(&mut self, out: &mut Vec<Row>) -> ExecutorResult<()> {
        if self.cursor < self.rows.len() {
            let end = (self.cursor + super::DEFAULT_BATCH_SIZE).min(self.rows.len());
            out.extend(self.rows[self.cursor..end].iter().cloned());
            self.cursor = end;
        }
        Ok(())
    }

    async fn close(&mut self) -> ExecutorResult<()> {
        self.rows.clear();
        self.cursor = 0;
        Ok(())
    }
}
