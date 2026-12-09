//! MySQL 8.0 XA distributed transactions (`XA START`, `XA END`, `XA PREPARE`,
//! `XA COMMIT`, `XA ROLLBACK`, `XA RECOVER`) with Raft-persisted `XA PREPARE`.
//!
//! Prepared XA transactions are persisted under the internal key prefix
//! [`XA_KEY_PREFIX`] (`b"xa:"`) through Raft consensus (with zero schema
//! version bump). On startup or snapshot install, [`LsmRaftStorage`] scans
//! `XA_KEY_PREFIX..XA_KEY_END` and restores all prepared XA records into the
//! node's [`XaRegistry`] so they survive both client disconnect and full server
//! crash/restart.

use std::collections::HashMap;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::raft::RowChange;

/// Internal LSM storage key prefix for prepared XA transaction records.
pub const XA_KEY_PREFIX: &[u8] = b"xa:";
/// Exclusive upper bound for scanning prepared XA records (`'a'` + 1 = `'b'`? No, `':'` + 1 = `';'`).
pub const XA_KEY_END: &[u8] = b"xa;";

/// Maximum byte length of `gtrid` or `bqual` in MySQL 8.0 (`XIDDATASIZE = 128`, 64 each).
pub const MAX_XID_PART_LEN: usize = 64;

/// A MySQL XA global transaction identifier (`gtrid [, bqual [, formatID]]`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct XaXid {
    pub gtrid: Vec<u8>,
    pub bqual: Vec<u8>,
    pub format_id: i32,
}

impl XaXid {
    /// Encode as an internal LSM storage key under [`XA_KEY_PREFIX`].
    pub fn encode_key(&self) -> Vec<u8> {
        let mut key = Vec::with_capacity(
            XA_KEY_PREFIX.len() + 4 + 1 + self.gtrid.len() + 1 + self.bqual.len(),
        );
        key.extend_from_slice(XA_KEY_PREFIX);
        key.extend_from_slice(&self.format_id.to_be_bytes());
        key.push(self.gtrid.len() as u8);
        key.extend_from_slice(&self.gtrid);
        key.push(self.bqual.len() as u8);
        key.extend_from_slice(&self.bqual);
        key
    }

    /// Decode an internal LSM storage key back into an [`XaXid`].
    pub fn decode_key(key: &[u8]) -> Option<Self> {
        let rest = key.strip_prefix(XA_KEY_PREFIX)?;
        if rest.len() < 6 {
            return None;
        }
        let format_id = i32::from_be_bytes(rest[0..4].try_into().ok()?);
        let gtrid_len = rest[4] as usize;
        if rest.len() < 5 + gtrid_len + 1 {
            return None;
        }
        let gtrid = rest[5..5 + gtrid_len].to_vec();
        let bqual_len = rest[5 + gtrid_len] as usize;
        let bqual_start = 5 + gtrid_len + 1;
        if rest.len() != bqual_start + bqual_len {
            return None;
        }
        let bqual = rest[bqual_start..].to_vec();
        Some(Self {
            gtrid,
            bqual,
            format_id,
        })
    }

    /// Concatenated `gtrid || bqual` bytes, as reported in `XA RECOVER`.
    pub fn data_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.gtrid.len() + self.bqual.len());
        out.extend_from_slice(&self.gtrid);
        out.extend_from_slice(&self.bqual);
        out
    }

    /// Hex-encoded `0x...` representation for `XA RECOVER CONVERT XID`.
    pub fn data_hex(&self) -> String {
        let bytes = self.data_bytes();
        let mut out = String::with_capacity(2 + bytes.len() * 2);
        out.push_str("0x");
        for b in bytes {
            use std::fmt::Write;
            let _ = write!(&mut out, "{b:02X}");
        }
        out
    }
}

/// Durable payload persisted via Raft on `XA PREPARE`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedXaRecord {
    pub xid: XaXid,
    pub changes: Vec<RowChange>,
    #[serde(default)]
    pub tables: Vec<(crate::executor::encoding::TableId, u64)>,
}

impl PreparedXaRecord {
    pub fn encode(&self) -> Vec<u8> {
        bincode::serialize(self).expect("PreparedXaRecord serialization cannot fail")
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        bincode::deserialize(bytes).ok()
    }
}

/// Lifecycle phase of an XA branch tracked in [`XaRegistry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XaBranchState {
    Active,
    Idle,
    Prepared,
}

impl XaBranchState {
    pub fn mysql_name(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Idle => "IDLE",
            Self::Prepared => "PREPARED",
        }
    }
}

/// In-memory entry for an active, idle, or prepared XA transaction branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XaBranch {
    pub xid: XaXid,
    pub state: XaBranchState,
    /// Owning connection while `Active` or `Idle`; `None` once detached on `XA PREPARE`.
    pub owner_conn: Option<u32>,
    /// Live local `txn_id` holding row locks and detached MDL (`None` for records
    /// recovered from LSM storage after a crash/restart).
    pub txn_id: Option<u64>,
    /// Buffered row changes persisted on `XA PREPARE` (applied atomically on `XA COMMIT`).
    pub prepared_changes: Vec<RowChange>,
    /// Table schema versions at `XA PREPARE` time.
    pub prepared_tables: Vec<(crate::executor::encoding::TableId, u64)>,
    /// True while `handle_xa_prepare` is proposing to Raft and detaching MDL,
    /// preventing concurrent sessions from finishing the branch before detach completes.
    pub preparing: bool,
    /// True while `apply_storage_put` already persisted `xa:<xid>` during `preparing`.
    pub prepare_applied: bool,
    /// True while a session is currently proposing `XA COMMIT` or `XA ROLLBACK`
    /// for this prepared branch, preventing concurrent double-finish.
    pub finishing: bool,
}

/// MySQL 8.0 XA errors with exact codes and SQLSTATEs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum XaError {
    /// 1397 (`XAE04`): `XAER_NOTA: Unknown XID`
    UnknownXid,
    /// 1398 (`XAE05`): `XAER_INVAL: Invalid arguments (or unsupported command)`
    InvalidArgs,
    /// 1399 (`XAE07`): `XAER_RMFAIL: The command cannot be executed when global transaction is in the  <STATE> state`
    RmFail(&'static str),
    /// 1400 (`XAE09`): `XAER_OUTSIDE: Some work is done outside global transaction`
    Outside,
    /// 1440 (`XAE08`): `XAER_DUPID: The XID already exists`
    DupId,
    /// 1614 (`XA102`): `XA_RBDEADLOCK: Transaction branch was rolled back: deadlock was detected`
    RbDeadlock,
}

impl XaError {
    pub fn code(&self) -> u16 {
        match self {
            Self::UnknownXid => 1397,
            Self::InvalidArgs => 1398,
            Self::RmFail(_) => 1399,
            Self::Outside => 1400,
            Self::DupId => 1440,
            Self::RbDeadlock => 1614,
        }
    }

    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::UnknownXid => "XAE04",
            Self::InvalidArgs => "XAE05",
            Self::RmFail(_) => "XAE07",
            Self::Outside => "XAE09",
            Self::DupId => "XAE08",
            Self::RbDeadlock => "XA102",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::UnknownXid => "XAER_NOTA: Unknown XID".to_string(),
            Self::InvalidArgs => {
                "XAER_INVAL: Invalid arguments (or unsupported command)".to_string()
            }
            Self::RmFail(state) => format!(
                "XAER_RMFAIL: The command cannot be executed when global transaction is in the  {state} state"
            ),
            Self::Outside => {
                "XAER_OUTSIDE: Some work is done outside global transaction".to_string()
            }
            Self::DupId => "XAER_DUPID: The XID already exists".to_string(),
            Self::RbDeadlock => {
                "XA_RBDEADLOCK: Transaction branch was rolled back: deadlock was detected"
                    .to_string()
            }
        }
    }
}

/// Node-wide registry of active, idle, and prepared XA transaction branches.
#[derive(Debug, Default)]
pub struct XaRegistry {
    branches: Mutex<HashMap<XaXid, XaBranch>>,
}

impl XaRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a new `ACTIVE` XA branch on `conn_id` with `txn_id`.
    /// Refuses duplicate `(gtrid, bqual)` with [`XaError::DupId`] (matching MySQL 8.0).
    pub fn start(&self, xid: XaXid, conn_id: u32, txn_id: u64) -> Result<(), XaError> {
        let mut map = self.branches.lock();
        if map
            .values()
            .any(|b| b.xid.gtrid == xid.gtrid && b.xid.bqual == xid.bqual)
        {
            return Err(XaError::DupId);
        }
        map.insert(
            xid.clone(),
            XaBranch {
                xid,
                state: XaBranchState::Active,
                owner_conn: Some(conn_id),
                txn_id: Some(txn_id),
                prepared_changes: Vec::new(),
                prepared_tables: Vec::new(),
                preparing: false,
                prepare_applied: false,
                finishing: false,
            },
        );
        Ok(())
    }

    /// Transition an `ACTIVE` branch owned by `conn_id` to `IDLE`.
    pub fn end(&self, xid: &XaXid, conn_id: u32) -> Result<(), XaError> {
        let mut map = self.branches.lock();
        let Some(branch) = map.get_mut(xid) else {
            return Err(XaError::UnknownXid);
        };
        if branch.owner_conn != Some(conn_id) {
            return Err(XaError::UnknownXid);
        }
        match branch.state {
            XaBranchState::Active => {
                branch.state = XaBranchState::Idle;
                Ok(())
            }
            other => Err(XaError::RmFail(other.mysql_name())),
        }
    }

    /// Mark `xid` as `preparing` (in-flight `XA PREPARE`) on `conn_id` so
    /// concurrent sessions cannot observe or finish it before MDL detaches.
    pub fn begin_prepare(&self, xid: &XaXid, conn_id: u32) -> Result<Option<u64>, XaError> {
        let mut map = self.branches.lock();
        let Some(branch) = map.get_mut(xid) else {
            return Err(XaError::UnknownXid);
        };
        if branch.owner_conn != Some(conn_id) {
            return Err(XaError::UnknownXid);
        }
        if branch.preparing {
            return Err(XaError::RmFail("IDLE"));
        }
        match branch.state {
            XaBranchState::Idle => {
                branch.preparing = true;
                branch.prepare_applied = false;
                Ok(branch.txn_id)
            }
            other => Err(XaError::RmFail(other.mysql_name())),
        }
    }

    /// Clear `preparing` after a failed `propose_changes` in `XA PREPARE`.
    /// Returns `true` if Raft had actually applied `xa:<xid>` (ambiguous commit)
    /// so the caller must finish detaching locks and clear session state.
    pub fn abort_prepare(&self, xid: &XaXid) -> bool {
        let mut map = self.branches.lock();
        if let Some(branch) = map.get_mut(xid) {
            branch.preparing = false;
            return branch.prepare_applied;
        }
        false
    }

    /// Expose the branch as detached `PREPARED` ONLY after Raft persistence AND
    /// `MdlSession::detach_owner` + `LockManager::unbind_session` have completed.
    pub fn finish_prepare(
        &self,
        xid: &XaXid,
        changes: Vec<RowChange>,
        tables: Vec<(crate::executor::encoding::TableId, u64)>,
    ) {
        let mut map = self.branches.lock();
        if let Some(branch) = map.get_mut(xid) {
            branch.state = XaBranchState::Prepared;
            branch.owner_conn = None;
            branch.preparing = false;
            branch.prepare_applied = true;
            branch.prepared_changes = changes;
            branch.prepared_tables = tables;
        }
    }

    /// Inspect `xid` for `XA COMMIT [ONE PHASE]` or `XA ROLLBACK` and reserve
    /// exclusive finishing rights on the branch to prevent concurrent
    /// double-apply or commit-after-rollback races.
    pub fn begin_finish(
        &self,
        xid: &XaXid,
        conn_id: u32,
        one_phase: bool,
        is_commit: bool,
    ) -> Result<XaBranch, XaError> {
        let mut map = self.branches.lock();
        let Some(branch) = map.get_mut(xid) else {
            return Err(XaError::UnknownXid);
        };
        if branch.preparing || branch.finishing {
            return Err(XaError::RmFail(branch.state.mysql_name()));
        }
        match branch.state {
            XaBranchState::Active => {
                if branch.owner_conn == Some(conn_id) {
                    Err(XaError::RmFail("ACTIVE"))
                } else {
                    Err(XaError::UnknownXid)
                }
            }
            XaBranchState::Idle => {
                if branch.owner_conn != Some(conn_id) {
                    return Err(XaError::UnknownXid);
                }
                if is_commit && !one_phase {
                    return Err(XaError::RmFail("IDLE"));
                }
                branch.finishing = true;
                Ok(branch.clone())
            }
            XaBranchState::Prepared => {
                if is_commit && one_phase {
                    return Err(XaError::InvalidArgs);
                }
                branch.finishing = true;
                Ok(branch.clone())
            }
        }
    }

    /// Release the in-flight finish reservation if `XA COMMIT` / `XA ROLLBACK`
    /// fails before removing the branch.
    pub fn abort_finish(&self, xid: &XaXid) {
        let mut map = self.branches.lock();
        if let Some(branch) = map.get_mut(xid) {
            branch.finishing = false;
        }
    }

    /// Remove a branch after its commit or rollback succeeds.
    pub fn remove(&self, xid: &XaXid) -> Option<XaBranch> {
        self.branches.lock().remove(xid)
    }

    /// Return all `PREPARED` XIDs in deterministic order (`XA RECOVER`).
    pub fn recover_list(&self) -> Vec<XaXid> {
        let map = self.branches.lock();
        let mut xids: Vec<XaXid> = map
            .values()
            .filter(|b| b.state == XaBranchState::Prepared && !b.preparing)
            .map(|b| b.xid.clone())
            .collect();
        xids.sort();
        xids
    }

    /// Remove all `Active`/`Idle` branches and detach live `txn_id`s from
    /// `Prepared` branches on leader step-down (`TransactionManager::abort_all`),
    /// returning every `txn_id` whose row locks and MDL must be released.
    pub fn abort_all_on_stepdown(&self) -> Vec<u64> {
        let mut map = self.branches.lock();
        let mut to_release = Vec::new();
        map.retain(|_, b| {
            if b.state == XaBranchState::Prepared && !b.preparing {
                if let Some(tid) = b.txn_id.take() {
                    to_release.push(tid);
                }
                b.finishing = false;
                true
            } else {
                if let Some(tid) = b.txn_id.take() {
                    to_release.push(tid);
                }
                false
            }
        });
        to_release
    }

    /// Remove any un-prepared (`Active` or `Idle`) branch owned by `conn_id`
    /// when that session disconnects or resets. Leaves `Prepared` branches intact.
    pub fn cleanup_connection(&self, conn_id: u32) -> Vec<(XaXid, Option<u64>)> {
        let mut map = self.branches.lock();
        let to_remove: Vec<XaXid> = map
            .values()
            .filter(|b| b.state != XaBranchState::Prepared && b.owner_conn == Some(conn_id))
            .map(|b| b.xid.clone())
            .collect();
        let mut out = Vec::with_capacity(to_remove.len());
        for xid in to_remove {
            if let Some(b) = map.remove(&xid) {
                out.push((b.xid, b.txn_id));
            }
        }
        out
    }

    /// Sync a Raft-applied `xa:<xid>` put into memory (keeps followers warm
    /// without exposing an in-flight leader prepare before `detach_owner` runs).
    pub fn apply_storage_put(&self, record: PreparedXaRecord) {
        let mut map = self.branches.lock();
        match map.get_mut(&record.xid) {
            Some(existing) if existing.preparing => {
                // Leader's own Raft apply firing while `handle_xa_prepare` is
                // still detaching MDL: record the payload and mark applied, but
                // do NOT expose `Prepared` until `finish_prepare` completes!
                existing.prepare_applied = true;
                existing.prepared_changes = record.changes;
                existing.prepared_tables = record.tables;
            }
            Some(existing) if existing.state == XaBranchState::Prepared => {
                existing.prepared_changes = record.changes;
                existing.prepared_tables = record.tables;
            }
            Some(existing) => {
                existing.state = XaBranchState::Prepared;
                existing.owner_conn = None;
                existing.preparing = false;
                existing.prepare_applied = true;
                existing.prepared_changes = record.changes;
                existing.prepared_tables = record.tables;
            }
            None => {
                map.insert(
                    record.xid.clone(),
                    XaBranch {
                        xid: record.xid,
                        state: XaBranchState::Prepared,
                        owner_conn: None,
                        txn_id: None,
                        prepared_changes: record.changes,
                        prepared_tables: record.tables,
                        preparing: false,
                        prepare_applied: true,
                        finishing: false,
                    },
                );
            }
        }
    }

    /// Sync a Raft-applied `xa:<xid>` delete into memory.
    pub fn apply_storage_delete(&self, xid: &XaXid) {
        let mut map = self.branches.lock();
        if map
            .get(xid)
            .is_some_and(|b| b.state == XaBranchState::Prepared && !b.finishing)
        {
            map.remove(xid);
        }
    }

    /// Replace all `Prepared` branches from a full LSM storage scan (startup or
    /// snapshot install).
    pub fn replace_recovered(&self, records: Vec<PreparedXaRecord>) {
        let mut map = self.branches.lock();
        map.retain(|_, b| b.state != XaBranchState::Prepared);
        for rec in records {
            map.insert(
                rec.xid.clone(),
                XaBranch {
                    xid: rec.xid,
                    state: XaBranchState::Prepared,
                    owner_conn: None,
                    txn_id: None,
                    prepared_changes: rec.changes,
                    prepared_tables: rec.tables,
                    preparing: false,
                    prepare_applied: true,
                    finishing: false,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xid_key_roundtrip_and_hex() {
        let xid = XaXid {
            gtrid: b"testa".to_vec(),
            bqual: b" 0@P`".to_vec(),
            format_id: 11,
        };
        let key = xid.encode_key();
        assert!(key.starts_with(XA_KEY_PREFIX));
        assert!(key.as_slice() < XA_KEY_END);
        assert_eq!(XaXid::decode_key(&key), Some(xid.clone()));
        assert_eq!(xid.data_bytes(), b"testa 0@P`");
        assert_eq!(xid.data_hex(), "0x74657374612030405060");
    }

    #[test]
    fn registry_lifecycle_and_dupid() {
        let reg = XaRegistry::new();
        let x1 = XaXid {
            gtrid: b"g1".to_vec(),
            bqual: b"b1".to_vec(),
            format_id: 1,
        };
        let x1_diff_fmt = XaXid {
            gtrid: b"g1".to_vec(),
            bqual: b"b1".to_vec(),
            format_id: 99,
        };
        reg.start(x1.clone(), 10, 100).unwrap();
        assert_eq!(reg.start(x1.clone(), 11, 101), Err(XaError::DupId));
        assert_eq!(reg.start(x1_diff_fmt, 11, 101), Err(XaError::DupId));
        assert_eq!(reg.begin_prepare(&x1, 10), Err(XaError::RmFail("ACTIVE")));
        reg.end(&x1, 10).unwrap();
        assert_eq!(reg.begin_prepare(&x1, 10), Ok(Some(100)));
        reg.finish_prepare(&x1, Vec::new(), Vec::new());
        // Disconnect of conn 10 must NOT drop prepared XA
        assert!(reg.cleanup_connection(10).is_empty());
        assert_eq!(reg.recover_list(), vec![x1.clone()]);
        // Another conn 20 can commit/rollback; concurrent finisher is blocked
        let b = reg.begin_finish(&x1, 20, false, true).unwrap();
        assert_eq!(b.txn_id, Some(100));
        assert_eq!(
            reg.begin_finish(&x1, 21, false, true),
            Err(XaError::RmFail("PREPARED"))
        );
        reg.abort_finish(&x1);
        assert_eq!(
            reg.begin_finish(&x1, 20, true, true),
            Err(XaError::InvalidArgs)
        );
        reg.remove(&x1);
        assert_eq!(
            reg.begin_finish(&x1, 20, false, true),
            Err(XaError::UnknownXid)
        );
    }
}
