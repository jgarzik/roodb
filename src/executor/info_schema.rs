//! Executor for virtual `information_schema` tables.

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use crate::catalog::info_schema::{
    InfoSchemaTable, PerfSchemaSnapshot, PerfSchemaTable, VirtualTable,
};
use crate::catalog::Catalog;
use crate::server::connections::ProcessList;
use crate::server::session::UserVariables;
use crate::sql::{AclStore, EffectivePrivileges};

use super::datum::Datum;
use super::error::ExecutorResult;
use super::eval::StrictFlags;
use super::exec_expr::eval;
use super::exec_expr::{EvalCtx, ExecExpr};
use super::row::Row;
use super::Executor;

/// Streams rows materialized from a virtual `information_schema` or `mysql.*` table,
/// applying privilege visibility filtering and any pushed-down `WHERE` filter.
pub struct InfoSchemaScan {
    table: VirtualTable,
    catalog: Arc<RwLock<Catalog>>,
    filter: Option<Arc<ExecExpr>>,
    params: Arc<[Datum]>,
    user_variables: UserVariables,
    /// Where `PROCESSLIST` rows come from; without it the table is empty.
    processes: Option<ProcessList>,
    /// Caller's effective privileges for filtering visible schemas/tables/routines/triggers.
    privileges: Option<Arc<EffectivePrivileges>>,
    /// Live ACL store for `mysql.user`, `mysql.db`, and `information_schema.USER_PRIVILEGES`.
    acl_store: Option<Arc<AclStore>>,
    /// On-demand snapshot for `performance_schema.{global,session}_{variables,status}`.
    perf_schema: Option<Arc<PerfSchemaSnapshot>>,
    rows: Vec<Row>,
    cursor: usize,
}

impl InfoSchemaScan {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table: VirtualTable,
        catalog: Arc<RwLock<Catalog>>,
        filter: Option<Arc<ExecExpr>>,
        params: Arc<[Datum]>,
        user_variables: UserVariables,
        processes: Option<ProcessList>,
        privileges: Option<Arc<EffectivePrivileges>>,
        acl_store: Option<Arc<AclStore>>,
        perf_schema: Option<Arc<PerfSchemaSnapshot>>,
    ) -> Self {
        Self {
            table,
            catalog,
            filter,
            params,
            user_variables,
            processes,
            privileges,
            acl_store,
            perf_schema,
            rows: Vec::new(),
            cursor: 0,
        }
    }
}

#[async_trait]
impl Executor for InfoSchemaScan {
    async fn open(&mut self) -> ExecutorResult<()> {
        let all_rows = match self.table {
            VirtualTable::InfoSchema(InfoSchemaTable::Processlist) => self
                .processes
                .as_ref()
                .map(|p| p.rows())
                .unwrap_or_default(),
            VirtualTable::InfoSchema(InfoSchemaTable::UserPrivileges) => {
                let snap = self.acl_store.as_ref().map(|a| a.snapshot());
                crate::catalog::info_schema::materialize_user_privileges(
                    snap.as_deref(),
                    self.privileges.as_deref(),
                )
            }
            VirtualTable::InfoSchema(InfoSchemaTable::SchemaPrivileges) => {
                let snap = self.acl_store.as_ref().map(|a| a.snapshot());
                crate::catalog::info_schema::materialize_schema_privileges(
                    snap.as_deref(),
                    self.privileges.as_deref(),
                )
            }
            VirtualTable::InfoSchema(InfoSchemaTable::TablePrivileges) => {
                let snap = self.acl_store.as_ref().map(|a| a.snapshot());
                crate::catalog::info_schema::materialize_table_privileges(
                    snap.as_deref(),
                    self.privileges.as_deref(),
                )
            }
            VirtualTable::InfoSchema(InfoSchemaTable::ColumnPrivileges) => Vec::new(),
            VirtualTable::InfoSchema(t) => {
                let engine_name =
                    crate::executor::eval::effective_storage_engine_from_vars(&self.user_variables);
                let guard = self.catalog.read();
                t.materialize_filtered_with_engine(&guard, self.privileges.as_deref(), &engine_name)
            }
            VirtualTable::Mysql(mt) => {
                let snap = self.acl_store.as_ref().map(|a| a.snapshot());
                mt.materialize(snap.as_deref())
            }
            VirtualTable::PerfSchema(pt) => self
                .perf_schema
                .as_ref()
                .map(|snap| match pt {
                    PerfSchemaTable::GlobalVariables => snap.global_variables.clone(),
                    PerfSchemaTable::SessionVariables => snap.session_variables.clone(),
                    PerfSchemaTable::GlobalStatus => snap.global_status.clone(),
                    PerfSchemaTable::SessionStatus => snap.session_status.clone(),
                })
                .unwrap_or_default(),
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
