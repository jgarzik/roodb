//! Operational metrics for Raft consensus, replication, apply, and WAL.
//!
//! Exposed through `SHOW STATUS` / `performance_schema` as `Roodb_raft_*` and
//! `Roodb_wal_*` status variables so commit latency, replication health,
//! checkpoint lag, and WAL pressure can be attributed to individual stages.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Update `slot` with `value` if `value` is strictly greater.
#[inline]
pub fn record_max(slot: &AtomicU64, value: u64) {
    slot.fetch_max(value, Ordering::Relaxed);
}

/// Lock-free latency accumulator tracking sample count, total microseconds,
/// and maximum observed microseconds.
#[derive(Debug, Default)]
pub struct LatencyMetric {
    count: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LatencySnapshot {
    pub count: u64,
    pub total_us: u64,
    pub max_us: u64,
}

impl LatencyMetric {
    #[inline]
    pub fn record_us(&self, us: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.total_us.fetch_add(us, Ordering::Relaxed);
        record_max(&self.max_us, us);
    }

    #[inline]
    pub fn record(&self, elapsed: Duration) {
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        self.record_us(us);
    }

    pub fn snapshot(&self) -> LatencySnapshot {
        LatencySnapshot {
            count: self.count.load(Ordering::Relaxed),
            total_us: self.total_us.load(Ordering::Relaxed),
            max_us: self.max_us.load(Ordering::Relaxed),
        }
    }
}

/// Shared Raft consensus, replication, snapshot, leadership, and apply metrics.
#[derive(Debug, Default)]
pub struct RaftMetrics {
    pub pending_proposal_bytes: AtomicU64,
    pub proposals_rejected: AtomicU64,

    pub repl_rpcs: AtomicU64,
    pub repl_bytes: AtomicU64,
    pub repl_inflight_bytes: AtomicU64,
    pub repl_retries: AtomicU64,
    pub repl_timeouts: AtomicU64,
    pub repl_rtt: LatencyMetric,

    pub apply_entries: AtomicU64,
    pub apply_batches: AtomicU64,
    pub apply_validate_us: AtomicU64,
    pub apply_storage_us: AtomicU64,
    pub apply_total: LatencyMetric,

    pub snapshot_sent_bytes: AtomicU64,
    pub snapshot_recv_bytes: AtomicU64,
    pub snapshot_sent_count: AtomicU64,
    pub snapshot_recv_count: AtomicU64,
    pub snapshot_stalls: AtomicU64,
    pub snapshot_us_total: AtomicU64,

    pub leader_changes: AtomicU64,
    pub leader_ready_us_last: AtomicU64,

    pub checkpoints_completed: AtomicU64,
    pub purges_completed: AtomicU64,
}

/// Point-in-time snapshot of [`RaftMetrics`] combined with live Raft positions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RaftTelemetry {
    pub term: u64,
    pub proposed_index: u64,
    pub committed_index: u64,
    pub applied_index: u64,
    pub checkpoint_index: u64,
    pub purged_index: u64,
    pub uncheckpointed_bytes: u64,
    pub retained_bytes: u64,

    pub pending_proposal_bytes: u64,
    pub proposals_rejected: u64,

    pub repl_rpcs: u64,
    pub repl_bytes: u64,
    pub repl_inflight_bytes: u64,
    pub repl_retries: u64,
    pub repl_timeouts: u64,
    pub repl_rtt: LatencySnapshot,

    pub apply_entries: u64,
    pub apply_batches: u64,
    pub apply_validate_us: u64,
    pub apply_storage_us: u64,
    pub apply_total: LatencySnapshot,

    pub snapshot_sent_bytes: u64,
    pub snapshot_recv_bytes: u64,
    pub snapshot_sent_count: u64,
    pub snapshot_recv_count: u64,
    pub snapshot_stalls: u64,
    pub snapshot_us_total: u64,

    pub leader_changes: u64,
    pub leader_ready_us_last: u64,

    pub checkpoints_completed: u64,
    pub purges_completed: u64,
}

/// RAII guard that adds `bytes` to an atomic gauge on creation and subtracts
/// them on drop, even on early return or cancellation.
pub struct ByteGaugeGuard<'a> {
    gauge: &'a AtomicU64,
    bytes: u64,
}

impl<'a> ByteGaugeGuard<'a> {
    pub fn new(gauge: &'a AtomicU64, bytes: u64) -> Self {
        gauge.fetch_add(bytes, Ordering::Relaxed);
        Self { gauge, bytes }
    }
}

impl Drop for ByteGaugeGuard<'_> {
    fn drop(&mut self) {
        self.gauge.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl RaftMetrics {
    pub fn snapshot(&self) -> RaftTelemetry {
        RaftTelemetry {
            pending_proposal_bytes: self.pending_proposal_bytes.load(Ordering::Relaxed),
            proposals_rejected: self.proposals_rejected.load(Ordering::Relaxed),
            repl_rpcs: self.repl_rpcs.load(Ordering::Relaxed),
            repl_bytes: self.repl_bytes.load(Ordering::Relaxed),
            repl_inflight_bytes: self.repl_inflight_bytes.load(Ordering::Relaxed),
            repl_retries: self.repl_retries.load(Ordering::Relaxed),
            repl_timeouts: self.repl_timeouts.load(Ordering::Relaxed),
            repl_rtt: self.repl_rtt.snapshot(),
            apply_entries: self.apply_entries.load(Ordering::Relaxed),
            apply_batches: self.apply_batches.load(Ordering::Relaxed),
            apply_validate_us: self.apply_validate_us.load(Ordering::Relaxed),
            apply_storage_us: self.apply_storage_us.load(Ordering::Relaxed),
            apply_total: self.apply_total.snapshot(),
            snapshot_sent_bytes: self.snapshot_sent_bytes.load(Ordering::Relaxed),
            snapshot_recv_bytes: self.snapshot_recv_bytes.load(Ordering::Relaxed),
            snapshot_sent_count: self.snapshot_sent_count.load(Ordering::Relaxed),
            snapshot_recv_count: self.snapshot_recv_count.load(Ordering::Relaxed),
            snapshot_stalls: self.snapshot_stalls.load(Ordering::Relaxed),
            snapshot_us_total: self.snapshot_us_total.load(Ordering::Relaxed),
            leader_changes: self.leader_changes.load(Ordering::Relaxed),
            leader_ready_us_last: self.leader_ready_us_last.load(Ordering::Relaxed),
            checkpoints_completed: self.checkpoints_completed.load(Ordering::Relaxed),
            purges_completed: self.purges_completed.load(Ordering::Relaxed),
            ..Default::default()
        }
    }
}
