//! AUTO_INCREMENT counters: one per table, as in MySQL.
//!
//! The next value of each table is held in memory on the primary, where
//! inserts take values from it. A value once handed out is not handed out
//! again, whether or not its insert commits. What is stored (and so
//! replicated, and there after a restart) is the counter as committed rows
//! left it: every inserted row of such a table carries the counter's value
//! after it (`RowChange::auto_inc`), and applying the row raises the stored
//! counter to that. The memory copy is loaded from the stored one the first
//! time a table is inserted into, and dropped when the table is dropped or
//! the node becomes primary.

use std::collections::HashMap;

use parking_lot::Mutex;

use crate::executor::encoding::TableId;
use crate::storage::{StorageEngine, StorageResult};

/// Where a table's counter is stored: the next value, eight bytes,
/// little-endian. A key of its own, outside every table's rows.
pub fn storage_key(table: TableId) -> Vec<u8> {
    let mut key = b"autoinc:".to_vec();
    key.extend_from_slice(&table.0.to_be_bytes());
    key
}

/// A stored counter's value. Anything malformed counts as no counter.
pub fn decode(stored: &[u8]) -> Option<u64> {
    stored.try_into().ok().map(u64::from_le_bytes)
}

/// Returned when a table's AUTO_INCREMENT column type has no remaining values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoIncExhausted;

/// The next AUTO_INCREMENT value of each table inserted into so far.
///
/// Stored as `u128` so allocating or observing `u64::MAX` on a `BIGINT UNSIGNED`
/// column advances the counter to `u64::MAX + 1` and cleanly triggers error 1467
/// on the next generated insert rather than wrapping or repeating `u64::MAX`.
#[derive(Debug, Default)]
pub struct AutoIncrement {
    next: Mutex<HashMap<TableId, u128>>,
}

impl AutoIncrement {
    pub fn new() -> Self {
        Self::default()
    }

    /// Run `with` on the table's counter, loading it from `storage` first
    /// if this is the table's first use.
    async fn with_counter<T>(
        &self,
        storage: &dyn StorageEngine,
        table: TableId,
        with: impl Fn(&mut u128) -> T,
    ) -> StorageResult<T> {
        loop {
            if let Some(counter) = self.next.lock().get_mut(&table) {
                return Ok(with(counter));
            }
            let stored = storage
                .get(&storage_key(table))
                .await?
                .and_then(|stored| decode(&stored))
                .unwrap_or(1);
            self.next
                .lock()
                .entry(table)
                .or_insert(u128::from(stored.max(1)));
        }
    }

    /// Take the table's next value with default step (1, 1) and `u64::MAX` ceiling.
    pub async fn take(&self, storage: &dyn StorageEngine, table: TableId) -> StorageResult<u64> {
        self.with_counter(storage, table, |counter| {
            let value = (*counter).min(u128::from(u64::MAX)) as u64;
            *counter = counter.saturating_add(1);
            value
        })
        .await
    }

    /// Take the next AUTO_INCREMENT value honouring MySQL's
    /// `auto_increment_increment`, `auto_increment_offset`, and the column
    /// type's maximum representable value (`max_value`).
    ///
    /// Returns `Ok(Err(AutoIncExhausted))` (mapped to MySQL error 1467) when the
    /// next stepped value exceeds `max_value`.
    pub async fn take_with_step(
        &self,
        storage: &dyn StorageEngine,
        table: TableId,
        increment: u64,
        offset: u64,
        max_value: u64,
    ) -> StorageResult<Result<u64, AutoIncExhausted>> {
        let inc = u128::from(increment.max(1));
        let raw_off = u128::from(offset.max(1));
        // MySQL 8.0: when auto_increment_offset > auto_increment_increment,
        // auto_increment_offset is ignored (effective offset = 1).
        let eff_off = if raw_off > inc { 1 } else { raw_off };
        let max_u128 = u128::from(max_value);

        self.with_counter(storage, table, |counter| {
            let cur = *counter;
            let candidate = if inc == 1 {
                cur
            } else if cur <= eff_off {
                eff_off
            } else {
                let diff = cur - eff_off;
                let steps = diff.div_ceil(inc);
                eff_off + steps * inc
            };
            if candidate > max_u128 {
                if max_value == u64::MAX {
                    return Err(AutoIncExhausted);
                }
                *counter = max_u128 + 1;
                return Ok(max_value);
            }
            let allocated = candidate as u64;
            *counter = candidate + 1;
            Ok(allocated)
        })
        .await
    }

    /// A row was given `value` explicitly: the counter moves past it.
    pub async fn observe(
        &self,
        storage: &dyn StorageEngine,
        table: TableId,
        value: u64,
    ) -> StorageResult<()> {
        self.with_counter(storage, table, |counter| {
            *counter = (*counter).max(u128::from(value) + 1);
        })
        .await
    }

    /// A committed row put the stored counter at `next`: a counter held in
    /// memory is not left behind it. (It is behind only on a node that has
    /// just become primary and loaded the counter before it had applied
    /// everything the previous primary committed.)
    pub fn raise(&self, table: TableId, next: u64) {
        if let Some(counter) = self.next.lock().get_mut(&table) {
            *counter = (*counter).max(u128::from(next));
        }
    }

    /// Explicitly set the table's next AUTO_INCREMENT value (for `CREATE TABLE
    /// ... AUTO_INCREMENT=n` and `ALTER TABLE ... AUTO_INCREMENT=n`, where the
    /// caller has already clamped `next` to `max(n, max_existing + 1)`).
    pub fn set(&self, table: TableId, next: u64) {
        self.next.lock().insert(table, u128::from(next.max(1)));
    }

    /// Read the table's current next AUTO_INCREMENT value without advancing it
    /// (returns `None` if no counter has been persisted or loaded yet).
    pub async fn peek(
        &self,
        storage: &dyn StorageEngine,
        table: TableId,
    ) -> StorageResult<Option<u64>> {
        if let Some(&counter) = self.next.lock().get(&table) {
            return Ok(Some(counter.min(u128::from(u64::MAX)) as u64));
        }
        Ok(storage
            .get(&storage_key(table))
            .await?
            .and_then(|stored| decode(&stored)))
    }

    /// Forget the table's counter: the table is gone, and one created under
    /// its name starts from what is stored for it (nothing: 1).
    pub fn forget(&self, table: TableId) {
        self.next.lock().remove(&table);
    }

    /// Forget every counter. For a node that has just become primary: the
    /// stored counters are what the previous primary's commits left.
    pub fn forget_all(&self) {
        self.next.lock().clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::testing::engine_with;

    #[tokio::test]
    async fn increment_offset_and_bounds() {
        let storage = engine_with(vec![]).await;
        let ai = AutoIncrement::new();
        let t = TableId(1);

        // increment = 5, offset = 3 -> 3, 8, 13
        assert_eq!(
            ai.take_with_step(storage.as_ref(), t, 5, 3, 127)
                .await
                .unwrap(),
            Ok(3)
        );
        assert_eq!(
            ai.take_with_step(storage.as_ref(), t, 5, 3, 127)
                .await
                .unwrap(),
            Ok(8)
        );
        assert_eq!(
            ai.take_with_step(storage.as_ref(), t, 5, 3, 127)
                .await
                .unwrap(),
            Ok(13)
        );

        // offset > increment -> ignored (effective offset = 1): next >= 14 with 1 + 5k is 16
        assert_eq!(
            ai.take_with_step(storage.as_ref(), t, 5, 10, 127)
                .await
                .unwrap(),
            Ok(16)
        );

        // Exhaustion at TINYINT max (127): MySQL 8.0 InnoDB clamps narrow integer
        // AUTO_INCREMENT types to max_value (leading to 1062 duplicate PK on single-column PK),
        // reserving 1467 (AutoIncExhausted) for BIGINT UNSIGNED (u64::MAX).
        ai.observe(storage.as_ref(), t, 126).await.unwrap();
        assert_eq!(
            ai.take_with_step(storage.as_ref(), t, 1, 1, 127)
                .await
                .unwrap(),
            Ok(127)
        );
        assert_eq!(
            ai.take_with_step(storage.as_ref(), t, 1, 1, 127)
                .await
                .unwrap(),
            Ok(127)
        );
    }

    #[tokio::test]
    async fn bigint_unsigned_max_and_exhaustion() {
        let storage = engine_with(vec![]).await;
        let ai = AutoIncrement::new();
        let t = TableId(2);

        // Values above i64::MAX up to u64::MAX
        let high = (i64::MAX as u64) + 10;
        ai.observe(storage.as_ref(), t, high).await.unwrap();
        assert_eq!(
            ai.take_with_step(storage.as_ref(), t, 1, 1, u64::MAX)
                .await
                .unwrap(),
            Ok(high + 1)
        );

        // Observe u64::MAX - 1 -> allocates u64::MAX, then next call returns AutoIncExhausted
        ai.observe(storage.as_ref(), t, u64::MAX - 1).await.unwrap();
        assert_eq!(
            ai.take_with_step(storage.as_ref(), t, 1, 1, u64::MAX)
                .await
                .unwrap(),
            Ok(u64::MAX)
        );
        assert_eq!(
            ai.take_with_step(storage.as_ref(), t, 1, 1, u64::MAX)
                .await
                .unwrap(),
            Err(AutoIncExhausted)
        );
    }
}
