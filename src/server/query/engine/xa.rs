//! MySQL 8.0 XA distributed transaction execution (`XA START/BEGIN`, `XA END`,
//! `XA PREPARE`, `XA COMMIT [ONE PHASE]`, `XA ROLLBACK`, `XA RECOVER [CONVERT XID]`).

use super::*;
use crate::catalog::DataType;
use crate::executor::Datum;
use crate::raft::{ChangeSet, RowChange};
use crate::server::session::SessionXaState;
use crate::sql::xa_stmt::{parse_xa_stmt, XaParseError, XaStmt};
use crate::txn::{PreparedXaRecord, XaBranchState, XaError, XaXid};

impl QueryEngine {
    /// Return an `XAER_RMFAIL` error if this session is currently inside an
    /// `ACTIVE` or `IDLE` XA transaction (for commands forbidden in XA such as
    /// `BEGIN`, `COMMIT`, `ROLLBACK`, `LOCK TABLES`, `FLUSH TABLES WITH READ
    /// LOCK`, or implicit-commit DDL).
    pub(super) fn check_not_in_xa(&self) -> Result<(), QueryError> {
        if let Some(ref xa) = self.session.xa_state {
            let err = XaError::RmFail(if xa.idle { "IDLE" } else { "ACTIVE" });
            return Err(QueryError::new(err.code(), err.sqlstate(), err.message()));
        }
        Ok(())
    }

    /// Return an `XAER_RMFAIL` error if this session's XA branch is `IDLE`
    /// (no regular SQL statements are permitted between `XA END` and `XA PREPARE`/
    /// `XA COMMIT ONE PHASE`/`XA ROLLBACK`).
    pub(super) fn check_not_xa_idle(&self) -> Result<(), QueryError> {
        if let Some(ref xa) = self.session.xa_state {
            if xa.idle {
                let err = XaError::RmFail("IDLE");
                return Err(QueryError::new(err.code(), err.sqlstate(), err.message()));
            }
        }
        Ok(())
    }

    /// Clean up any un-prepared (`ACTIVE` or `IDLE`) XA branch owned by this
    /// connection on disconnect or session reset. `PREPARED` branches are left
    /// intact in `XaRegistry` and Raft storage so another session (or a
    /// restarted server) can recover and finish them.
    pub(super) async fn cleanup_unprepared_xa(&mut self) {
        self.session.xa_state = None;
        let removed = self
            .txn_manager
            .xa_registry()
            .cleanup_connection(self.connection_id);
        for (_xid, txn_id) in removed {
            if let Some(tid) = txn_id {
                let _ = self.txn_manager.rollback(tid).await;
                self.mdl.release(tid);
                self.txn_manager.locks().release_all(tid);
            }
        }
    }

    /// Try to handle an `XA ...` statement. Returns `Ok(Some(()))` if `sql` was
    /// an XA statement (handled with OK, result set, or MySQL error packet), or
    /// `Ok(None)` if `sql` does not start with `XA`.
    pub(super) async fn try_handle_xa(&mut self, sql: &str) -> ProtocolResult<Option<()>> {
        let Some(parsed) = parse_xa_stmt(sql) else {
            return Ok(None);
        };
        let stmt = match parsed {
            Ok(s) => s,
            Err(XaParseError::Syntax(near)) => {
                let msg = format!(
                    "You have an error in your SQL syntax; check the manual that corresponds to \
                     your MySQL server version for the right syntax to use near '{near}' at line 1"
                );
                self.send_error(1064, states::SYNTAX_ERROR, &msg).await?;
                return Ok(Some(()));
            }
            Err(XaParseError::Xa(e)) => {
                self.send_error(e.code(), e.sqlstate(), &e.message())
                    .await?;
                return Ok(Some(()));
            }
        };

        let result = match stmt {
            XaStmt::Start { xid, join, resume } => self.handle_xa_start(xid, join, resume).await,
            XaStmt::End { xid, suspend } => self.handle_xa_end(xid, suspend),
            XaStmt::Prepare { xid } => self.handle_xa_prepare(xid).await,
            XaStmt::Commit { xid, one_phase } => self.handle_xa_commit(xid, one_phase).await,
            XaStmt::Rollback { xid } => self.handle_xa_rollback(xid).await,
            XaStmt::Recover { convert_xid } => {
                return self.handle_xa_recover(convert_xid).await.map(Some);
            }
        };

        match result {
            Ok(()) => self.send_ok().await?,
            Err(e) => self.send_error(e.code, &e.sqlstate, &e.message).await?,
        }
        Ok(Some(()))
    }

    async fn handle_xa_start(
        &mut self,
        xid: XaXid,
        join: bool,
        resume: bool,
    ) -> Result<(), QueryError> {
        if self.session.locked_tables.is_some() {
            return Err(lock_tables::locked_or_active());
        }
        if let Some(ref xa) = self.session.xa_state {
            let err = XaError::RmFail(if xa.idle { "IDLE" } else { "ACTIVE" });
            return Err(QueryError::new(err.code(), err.sqlstate(), err.message()));
        }
        if self.session.in_transaction() {
            let err = XaError::Outside;
            return Err(QueryError::new(err.code(), err.sqlstate(), err.message()));
        }
        if join || resume {
            let err = XaError::UnknownXid;
            return Err(QueryError::new(err.code(), err.sqlstate(), err.message()));
        }

        let traits = self.next_traits(None);
        self.open_transaction(traits)?;
        let txn_id = self
            .session
            .current_txn
            .expect("open_transaction sets current_txn");
        if let Err(err) =
            self.txn_manager
                .xa_registry()
                .start(xid.clone(), self.connection_id, txn_id)
        {
            let _ = self.txn_manager.rollback(txn_id).await;
            self.end_session_transaction();
            return Err(QueryError::new(err.code(), err.sqlstate(), err.message()));
        }
        self.session.xa_state = Some(SessionXaState { xid, idle: false });
        Ok(())
    }

    fn handle_xa_end(&mut self, xid: XaXid, _suspend: bool) -> Result<(), QueryError> {
        let Some(ref mut xa) = self.session.xa_state else {
            let err = XaError::RmFail("NON-EXISTING");
            return Err(QueryError::new(err.code(), err.sqlstate(), err.message()));
        };
        if xa.xid != xid {
            let err = XaError::UnknownXid;
            return Err(QueryError::new(err.code(), err.sqlstate(), err.message()));
        }
        if xa.idle {
            let err = XaError::RmFail("IDLE");
            return Err(QueryError::new(err.code(), err.sqlstate(), err.message()));
        }
        self.txn_manager
            .xa_registry()
            .end(&xid, self.connection_id)
            .map_err(|e| QueryError::new(e.code(), e.sqlstate(), e.message()))?;
        xa.idle = true;
        Ok(())
    }

    async fn handle_xa_prepare(&mut self, xid: XaXid) -> Result<(), QueryError> {
        let txn_id_opt = self
            .txn_manager
            .xa_registry()
            .check_can_prepare(&xid, self.connection_id)
            .map_err(|e| QueryError::new(e.code(), e.sqlstate(), e.message()))?;
        if self.read_only() {
            return Err(QueryError::new(1290, states::GENERAL_ERROR, NOT_PRIMARY));
        }
        if self.session.global_read_lock {
            return Err(lock_tables::global_read_lock_conflict());
        }
        let wait = self.session.metadata_lock_wait;
        self.mdl
            .lock_shared_write(
                self.lock_owner(),
                &crate::txn::global_read_lock_name(),
                wait,
            )
            .await
            .map_err(|e| {
                let (code, state, msg) = match metadata_lock_error(e) {
                    ProtocolError::Executor(ee) => executor_error_code_and_state(&ee),
                    other => (
                        codes::ER_UNKNOWN_ERROR,
                        std::borrow::Cow::Borrowed(states::GENERAL_ERROR),
                        other.to_string(),
                    ),
                };
                QueryError::new(code, state, msg)
            })?;

        let changes = self.session.take_pending_changes();
        let (temporary, shared) = self.temp.split(changes);
        if !temporary.is_empty() {
            self.temp
                .check(&temporary, false)
                .map_err(|e| QueryError::new(codes::ER_UNKNOWN_ERROR, states::GENERAL_ERROR, e))?;
        }
        let tables = self.collect_changeset_tables(&shared);
        let rec = PreparedXaRecord {
            xid: xid.clone(),
            changes: shared.clone(),
            tables: tables.clone(),
        };
        let prepare_cs =
            ChangeSet::new_with_changes(vec![RowChange::insert(xid.encode_key(), rec.encode())]);
        if let Err(e) = self.raft_node.propose_changes(prepare_cs).await {
            let (code, state, message) = commit_error(&e.to_string());
            return Err(QueryError::new(code, state, message));
        }
        if !temporary.is_empty() {
            self.temp.apply(temporary, false);
        }

        // Detach the transaction's MDL from this session so row locks and MDL
        // survive client disconnect until XA COMMIT or XA ROLLBACK.
        if let Some(txn_id) = txn_id_opt.or(self.session.current_txn) {
            self.mdl.detach_owner(txn_id);
        }
        self.txn_manager
            .xa_registry()
            .mark_prepared(&xid, shared, tables);
        self.session.end_transaction();
        self.session.xa_state = None;
        Ok(())
    }

    async fn handle_xa_commit(&mut self, xid: XaXid, one_phase: bool) -> Result<(), QueryError> {
        let branch = self
            .txn_manager
            .xa_registry()
            .lookup_for_finish(&xid, self.connection_id, one_phase, true)
            .map_err(|e| QueryError::new(e.code(), e.sqlstate(), e.message()))?;

        match branch.state {
            XaBranchState::Idle => {
                // `XA COMMIT xid ONE PHASE` on this session's IDLE branch.
                let res = self.commit_open_transaction().await;
                self.txn_manager.xa_registry().remove(&xid);
                self.session.xa_state = None;
                if let Err(e) = res {
                    let (code, state, message) = commit_error(&e);
                    return Err(QueryError::new(code, state, message));
                }
                Ok(())
            }
            XaBranchState::Prepared => {
                if self.read_only() {
                    return Err(QueryError::new(1290, states::GENERAL_ERROR, NOT_PRIMARY));
                }
                if self.session.global_read_lock {
                    return Err(lock_tables::global_read_lock_conflict());
                }
                let wait = self.session.metadata_lock_wait;
                self.mdl
                    .lock_shared_write(
                        self.lock_owner(),
                        &crate::txn::global_read_lock_name(),
                        wait,
                    )
                    .await
                    .map_err(|e| {
                        let (code, state, msg) = match metadata_lock_error(e) {
                            ProtocolError::Executor(ee) => executor_error_code_and_state(&ee),
                            other => (
                                codes::ER_UNKNOWN_ERROR,
                                std::borrow::Cow::Borrowed(states::GENERAL_ERROR),
                                other.to_string(),
                            ),
                        };
                        QueryError::new(code, state, msg)
                    })?;

                // Atomically apply the prepared row changes AND delete `xa:<xid>` in one Raft proposal.
                let mut changes = branch.prepared_changes;
                changes.push(RowChange::delete(xid.encode_key()));
                let cs = ChangeSet::new_with_changes(changes).for_tables(branch.prepared_tables);
                if let Err(e) = self.raft_node.propose_changes(cs).await {
                    let (code, state, message) = commit_error(&e.to_string());
                    return Err(QueryError::new(code, state, message));
                }
                if let Some(txn_id) = branch.txn_id {
                    let _ = self.txn_manager.commit(txn_id).await;
                    self.txn_manager.metadata_locks().release_all(txn_id);
                    self.txn_manager.locks().release_all(txn_id);
                }
                self.txn_manager.xa_registry().remove(&xid);
                Ok(())
            }
            XaBranchState::Active => {
                let err = XaError::RmFail("ACTIVE");
                Err(QueryError::new(err.code(), err.sqlstate(), err.message()))
            }
        }
    }

    async fn handle_xa_rollback(&mut self, xid: XaXid) -> Result<(), QueryError> {
        let branch = self
            .txn_manager
            .xa_registry()
            .lookup_for_finish(&xid, self.connection_id, false, false)
            .map_err(|e| QueryError::new(e.code(), e.sqlstate(), e.message()))?;

        match branch.state {
            XaBranchState::Idle => {
                self.session.clear_pending_changes();
                if let Some(txn_id) = self.session.current_txn {
                    let _ = self.txn_manager.rollback(txn_id).await;
                    self.end_session_transaction();
                }
                self.txn_manager.xa_registry().remove(&xid);
                self.session.xa_state = None;
                Ok(())
            }
            XaBranchState::Prepared => {
                if self.read_only() {
                    return Err(QueryError::new(1290, states::GENERAL_ERROR, NOT_PRIMARY));
                }
                if self.session.global_read_lock {
                    return Err(lock_tables::global_read_lock_conflict());
                }
                let cs = ChangeSet::new_with_changes(vec![RowChange::delete(xid.encode_key())]);
                if let Err(e) = self.raft_node.propose_changes(cs).await {
                    let (code, state, message) = commit_error(&e.to_string());
                    return Err(QueryError::new(code, state, message));
                }
                if let Some(txn_id) = branch.txn_id {
                    let _ = self.txn_manager.rollback(txn_id).await;
                    self.txn_manager.metadata_locks().release_all(txn_id);
                    self.txn_manager.locks().release_all(txn_id);
                }
                self.txn_manager.xa_registry().remove(&xid);
                Ok(())
            }
            XaBranchState::Active => {
                let err = XaError::RmFail("ACTIVE");
                Err(QueryError::new(err.code(), err.sqlstate(), err.message()))
            }
        }
    }

    async fn handle_xa_recover(&mut self, convert_xid: bool) -> ProtocolResult<()> {
        let xids = self.txn_manager.xa_registry().recover_list();
        let columns = vec![
            ("formatID", DataType::Int),
            ("gtrid_length", DataType::Int),
            ("bqual_length", DataType::Int),
            ("data", DataType::Varchar(256)),
        ];
        let mut rows = Vec::with_capacity(xids.len());
        for xid in xids {
            let data = if convert_xid {
                xid.data_hex()
            } else {
                String::from_utf8_lossy(&xid.data_bytes()).into_owned()
            };
            rows.push(
                vec![
                    Datum::Int(i64::from(xid.format_id)),
                    Datum::Int(xid.gtrid.len() as i64),
                    Datum::Int(xid.bqual.len() as i64),
                    Datum::String(data),
                ]
                .into(),
            );
        }
        self.send_typed_result_set(&columns, rows).await
    }

    fn collect_changeset_tables(
        &self,
        shared: &[RowChange],
    ) -> Vec<(crate::executor::encoding::TableId, u64)> {
        let catalog = self.catalog.read();
        let mut tables: Vec<(crate::executor::encoding::TableId, u64)> = Vec::new();
        for change in shared {
            let Some(id) = change.table() else { continue };
            if tables.last().is_some_and(|(last, _)| *last == id)
                || tables.iter().any(|(seen, _)| *seen == id)
            {
                continue;
            }
            match catalog.table_by_id(id) {
                Some(def) if crate::catalog::system_tables::is_system_table_id(def.id) => {}
                Some(def) => tables.push((id, def.version)),
                None => tables.push((id, u64::MAX)),
            }
        }
        tables
    }
}
