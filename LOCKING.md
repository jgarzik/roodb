# RooDB Locking Architecture

This document describes the synchronization primitives and locking conventions used in RooDB.

## Design Philosophy

RooDB uses a **Raft-as-WAL** architecture that naturally minimizes lock contention:
- Writes are buffered in session memory until COMMIT
- On COMMIT, changes are proposed to Raft and appended to the on-disk Raft log
- Storage writes only occur in `apply()` after Raft consensus, one atomic batch per log entry
- This means DML operations (INSERT/UPDATE/DELETE) don't hold database locks during execution

Transactions lock the rows they change, so that writers wait for each other
instead of colliding at commit (see Row locks below). Those are logical
locks between transactions, held across statements; everything else in this
document is about short-lived synchronization inside the server. Rows of
temporary tables never leave the session that owns them.

## Synchronization Primitives

### Lock Types Used

| Type | Library | Use Case |
|------|---------|----------|
| `RwLock` | parking_lot | Sync contexts (catalog, txn state, raft caches, memtables, manifest) |
| `Mutex` | tokio::sync | Async contexts where lock is held across await (flush, compaction, manifest write) |
| `Mutex` | parking_lot | Short sync critical sections (block cache shards, Raft log index) |
| `Notify`, channels | tokio::sync | Waking background tasks; handing work to the log writer |
| `Atomic*` | std::sync::atomic | Counters and flags |

### Why parking_lot?

- No lock poisoning (panics don't leave locks in invalid state)
- Better performance than std::sync
- Simpler API (no `.unwrap()` needed)

### Why tokio::sync::Mutex for flush, compaction and the manifest?

`flush_lock`, `compaction_lock` and `manifest_io` are held across `await` points (file I/O). Using `parking_lot::Mutex` would block the async runtime. `tokio::sync::Mutex` is designed for this use case.

## Module Locking Inventory

### Server (`src/server/`, `src/sql/privileges.rs`)

| Component | Type | Purpose |
|-----------|------|---------|
| `next_conn_id` | AtomicU32 | Connection ID allocation |
| `AclStore::generation` | AtomicU64 | Lock-free L1-shared generation counter checked by every session on each statement to detect ACL changes |
| `AclStore::snapshot` | parking_lot::RwLock<Arc<AclSnapshot>> | Immutable in-memory snapshot of users, grants, and roles; read only on login, role changes, or generation bumps; replaced on Raft apply of auth system-table changesets and `FLUSH PRIVILEGES` |

No locks held during connection spawn. In `LsmStateMachine::apply`, `AclStore::reload_from_storage` completes before acquiring `Catalog`'s write lock (never nested with `Catalog` and never held across an `await`).

### Query engine (`src/server/query/`, `src/server/temp_store.rs`)

| Component | Type | Purpose |
|-----------|------|---------|
| `catalog` | parking_lot::RwLock | Schema access for planning |
| `SessionStorage::temp` | parking_lot::RwLock | One session's temporary table definitions, layouts, and rows |
| `SessionStorage::has_temp` | AtomicBool | Lets sessions without temporary tables skip the lock |
| `SessionStorage::schema_version` | AtomicU64 | Invalidates prepared-statement cached plans on session temp DDL |
| session user variables | parking_lot::RwLock | `@variables` and live session sysvar slots |
| session write set | parking_lot::Mutex (`SharedWriteSet`) | A session's uncommitted changes. Its statements' executors lock it briefly; a READ UNCOMMITTED reader of another session locks it to look a key or range up |
| `Connections::open` | parking_lot::Mutex | Open connections, with their interrupts, activity and write sets |

A write set lock is a leaf, never held across an `await`, and never two at
once: a READ UNCOMMITTED read looks through its own, then each other
session's, one at a time. `Connections::open` is released before any write
set is locked (the list of write sets is copied out).

`SessionStorage::temp` is never held across an `await`: reads of shared
storage happen before or after it is taken.

**Critical pattern:** Catalog lock is acquired in a closure and dropped before any `await`:
```rust
let plan_result = (|| {
    let catalog_guard = self.catalog.read();
    // ... planning ...
})();  // Guard dropped here, before await
self.execute_plan(physical).await
```

### Catalog (`src/catalog/`)

| Component | Type | Purpose |
|-----------|------|---------|
| `Catalog` | parking_lot::RwLock | Tables/indexes HashMap |

Always acquired alone (never nested with other locks).

### Transaction (`src/txn/`)

| Component | Type | Purpose |
|-----------|------|---------|
| `next_txn_id` | AtomicU64 | Transaction ID generation |
| `active_transactions` | parking_lot::RwLock | Active txn tracking |
| `timeout_config` | parking_lot::RwLock | Timeout settings |
| `is_leader` | AtomicBool | Raft leader status |
| `LockManager::state` | parking_lot::Mutex | Row lock table, and the wait-for graph of both lock tables |
| `MetadataLocks::state` | parking_lot::Mutex | Metadata lock table |
| `MetadataLocks::gates` | parking_lot::RwLock | Each name's gate (fast side); read to find one, written to add or drop one |
| `MetadataLocks::sessions` | parking_lot::Mutex | The sessions that may hold fast-side locks |
| `SessionState::held` | parking_lot::Mutex | One session's fast-side locks; taken by the session, and by whoever closes a gate (and by `detach_owner` on `XA PREPARE`) |
| `XaRegistry::branches` | parking_lot::Mutex | Node-wide active, idle, and Raft-persisted prepared XA branches (`xa:*` keys); leaf lock, never held across `.await` |

`FLUSH TABLE[S] WITH READ LOCK` reuses `MetadataLocks` in the reserved `\0global` namespace: writers, DDL, `LOCK TABLES ... WRITE`, and write commits take `MdlMode::SharedWrite` on the lock-free `NameGate` fast path, while FTWRL takes `MdlMode::SharedReadOnly` under `owner::global_read_lock(connection_id)` (reporting `"Waiting for global read lock"` in `SHOW PROCESSLIST`). `XA PREPARE` promotes fast-side MDL via `MdlSession::detach_owner` (strict lock order: `MetadataLocks::state` then `SessionState::held`) so row locks and MDL survive client disconnect until `XA COMMIT`/`XA ROLLBACK`.

Multiple RwLocks but NEVER nested - each acquired/released independently.
The two lock tables are the exception, in one fixed order (see Metadata
locks below).

### Storage (`src/storage/lsm/`)

| Component | Type | Purpose |
|-----------|------|---------|
| `memtable` | parking_lot::RwLock | The active memtable. Writers insert under the read lock; rotation takes the write lock |
| memtable contents | parking_lot::RwLock over a BTreeMap of each key's versions, + AtomicUsize size | In-memory KV store |
| `write_order` | parking_lot::Mutex | A write takes its sequence, is applied to the memtable and published as the visible sequence under it, so writes are published in sequence order |
| `visible`, `horizon_checked_at` | AtomicU64 | The visible sequence; when the horizon was last worked out for memtable pruning |
| `fences` | parking_lot::RwLock + AtomicBool `has_fences` | Ranges forgotten or replaced, with the sequence they were at; read after each snapshot read (only when `has_fences`), written to add one or prune those below the horizon |
| `SnapshotRegistry` stripes | parking_lot::Mutex each (32) | Sequences open snapshots read at, counted; a leaf, one stripe at a time |
| `SnapshotRegistry` `gc_floor`, `settled` | AtomicU64 (`fetch_max`) | The floor no snapshot may register below; the newest horizon handed out |
| `tombstone_compactions` | AtomicU64 | Counter for `SHOW STATUS` |
| `imm_memtables` | parking_lot::RwLock | Frozen memtables waiting to be written out, oldest first |
| `manifest` | parking_lot::RwLock | Which tables exist at which level (in memory) |
| `manifest_io` | tokio::sync::Mutex | Held while the manifest is changed and written, so changes reach disk in order |
| `flush_lock` | tokio::sync::Mutex | Memtables reach disk one at a time, oldest first |
| `compaction_lock` | tokio::sync::Mutex | One compaction at a time |
| `reader_cache` | parking_lot::RwLock | An open reader for every table in the manifest |
| block cache shards | parking_lot::Mutex each | LRU of SSTable blocks, split into shards to spread contention |
| `work`, `compact_work`, `flushed` | tokio::sync::Notify | Wake the flush task, the compaction task, and stalled writers |
| `background_error` | parking_lot::Mutex | Last failure of a background task, reported to stalled writers |
| `dir_lock` | parking_lot::Mutex over a locked file | Exclusive lock on the data directory (`LOCK`); read-only format pre-checks run before acquiring it, and `storage/migration.rs` holds it continuously across pre-migration Raft log replay (`open_for_migration_replay` / `close_returning_lock`) and atomic migration steps |
| `stopping`, `closed` | AtomicBool | Shutdown flags |

Lock order where more than one is held: `flush_lock` or `compaction_lock` →
`manifest_io` → `manifest` (briefly). `memtable` is taken before
`imm_memtables`. A write holds `write_order` → `fences` (write, only for a
batch that forgets a range) → `memtable` (read) → the memtable's own lock.
Replacing everything (`replace_all`) swaps the memtables under `manifest`
(write) → `memtable` / `imm_memtables` (write), and raises the visible
sequence afterwards under `write_order` alone. The registry stripes and
`fences` are otherwise taken alone.

**Critical pattern:** A write batch is atomic with respect to rotation.

`write_batch()` applies every write of a batch while holding the `memtable`
read lock; rotation needs the write lock. A batch therefore lands in one
memtable, and a flush can never capture half of it. The Raft state machine
relies on this: each log entry is one batch that includes the applied
position, so what is on disk is always an exact prefix of the log.

A range forgotten by a batch (`WriteOp::ForgetRange`) is one of its writes
and stays with that memtable: the memtable's flush lists the range in the
manifest in the same manifest change as its table, so the range is on disk
exactly when the rest of the batch is. Each memtable guards its list of
forgotten ranges with a lock of its own (`parking_lot::RwLock`, a leaf: held
only while the range's entries are removed from that memtable, or while a
scan reads the memtable together with the list).

**Critical pattern:** Atomic memtable snapshots prevent rotation races:

Both `get()` and `scan()` must read the active memtable and the frozen
memtables under the memtable lock, so an entry cannot be missed while it moves
from one to the other:
```rust
let (memtable_snapshot, imm_snapshot) = {
    let mem_guard = self.memtable.read();
    let memtable_snapshot = Arc::clone(&*mem_guard);
    let imm_snapshot: Vec<Arc<Memtable>> = self.imm_memtables.read().clone();
    (memtable_snapshot, imm_snapshot)
};
// Use snapshots outside lock for actual reads
```

**Critical pattern:** A frozen memtable leaves `imm_memtables` only after its
table is on disk and in the manifest. Until then its entries stay readable
from memory; there is no moment when they are in neither place.

**Critical pattern:** Replacing everything (installing a snapshot) holds
`flush_lock` and `compaction_lock` for its whole length, so that no flush or
compaction adds tables of the old contents to the new manifest, and empties
the memtables inside the same manifest change that swaps the tables, under
the manifest write lock: a reader takes its view under that lock too, and
sees the old tables with the old memory or the new tables with none.

**Critical pattern:** Flush and compaction do their I/O without the manifest lock.

Each picks its work under a brief `manifest` read lock, reads and writes files
with only its own tokio mutex held, and then makes one manifest change under
`manifest_io`: the new manifest is written and synced first, the in-memory
manifest is swapped second, and input files are deleted last. A crash at any
point leaves either the old state or the new one; leftovers are removed when
the directory is next opened.

Flush and compaction run in separate background tasks with separate locks, so
a long compaction never holds up a flush that writers are waiting for. Writers
stall (without holding any lock) while four frozen memtables are waiting.

### I/O (`src/io/`)

| Component | Type | Purpose |
|-----------|------|---------|
| uring reactor channel | std::sync::mpsc | Requests from tasks to a reactor thread; no lock held across I/O |
| posix `Shared::queues` | parking_lot::Mutex + Condvar | Worker pool request queues |

Each io_uring ring is owned by one reactor thread and is never shared, so it
needs no lock. Neither backend holds a lock while a request is in the kernel.

### Raft (`src/raft/`)

| Component | Type | Purpose |
|-----------|------|---------|
| `LogStore` `mem` | parking_lot::Mutex | Index of log entries, recent entries, vote, purge and commit points |
| `LogStore` command channel | tokio mpsc (unbounded) | Appends and other log changes, handed to the single writer task |
| `WriterShared::files` | parking_lot::Mutex | Open segment files, for reading entries back |
| `WriterShared::written` | parking_lot::Mutex | How far the log has reached disk (segment, offset) |
| `WriterShared::failed` | parking_lot::Mutex | First write error; once set the log refuses further work |
| `preparing_spare` | AtomicBool | Only one task prepares the spare segment |
| `cached_last_applied` | parking_lot::RwLock | Last applied log ID |
| `cached_membership` | parking_lot::RwLock | Cluster membership |
| `catalog` | parking_lot::RwLock | Schema updates in apply() |
| `nodes` | parking_lot::RwLock | Peer addresses |

**Critical pattern:** One task writes the log.

Appends do not write. They record the entry in `mem`, send it to the writer
task, and return; the writer drains everything queued, writes it with one
request (plus a flush with `--durability fsync`) and then reports each append
as complete. No lock is held while the write is in the kernel, and commits
that arrive together share the write. Nothing in the log store is locked
across an `await`.

**Critical pattern:** The state machine is driven by one task.

OpenRaft applies entries, builds snapshots and installs them from a single
task, so the state machine needs no lock of its own for ordering. The cached
position is updated after the storage batch that carries it has been written.

**Critical pattern:** Async work (storage scans) done before catalog lock:
```rust
// Scan storage first (no lock)
let table_defs = scan_system_tables().await;

// Then acquire lock for update (no await after this)
let mut catalog = self.catalog.write();
// ... update catalog ...
```

### Row locks (`src/txn/lock.rs`)

`LockManager` is the table of row locks that transactions hold on each
other's behalf: shared and exclusive record locks on row keys, gap locks on
open key intervals, and insert intentions that wait for gap locks. Requests
on a record are granted in arrival order; a request that would close a cycle
of waiting sessions ends the lightest wait on it (deadlock; see below), and
a wait can time out.
Everything a transaction holds is released together when it ends.

The whole table is guarded by one `parking_lot::Mutex`, held only to inspect
or change the table, never while a requester waits: a waiter parks on a
oneshot channel outside the mutex. No other lock is taken while it is held.
The locks exist only in memory on the node that granted them; they are not
replicated. Only the primary of a cluster grants any: a secondary refuses
statements that would lock. When a node stops being the primary, every open
transaction on it is rolled back and its locks released
(`TransactionManager::abort_all`); a session finds out when it next commits.

The lock manager belongs to the `TransactionManager`, which releases a
transaction's locks when it commits or rolls back, whichever path ends it.
`UPDATE`, `DELETE` and `INSERT` take record locks through the executor's
`TransactionContext` and then read the row as it stands (`get_current`),
not through the statement's snapshot. A deadlock is reported as error 1213
and the transaction rolled back; a timed-out wait (`innodb_lock_wait_timeout`)
as error 1205, failing the statement only. A wait (row or metadata lock)
also ends when the connection's work is interrupted (`KILL`, a client
cancel or disconnect, raced through `cancel::interrupted`): the request
leaves the queue and the statement fails with 1317.

Under REPEATABLE READ a statement also locks the gaps it read: a table scan
takes one gap lock over the table's whole key range before it reads; a
primary-key lookup that finds no row locks the gap between the neighbouring
rows (`MvccStorage::gap_around`, built on the storage engine's `next_key` /
`prev_key`) and gives back the record lock it took to look. Under READ
COMMITTED there are no gap locks, and a scanned row that does not match is
unlocked at once (`unlock_record`).

A statement that locks a range also locks the keys in it that other
transactions hold record locks on (`LockManager::others_locked_in`): a row
being inserted is not stored yet, and waiting on its key is how the reader
waits for it. An insert (or an `UPDATE` that changes the primary key) locks
its key, then checks the gap, and if the gap is locked gives the key back
before it waits (`TransactionContext::lock_for_insert`): the gap's holder
may want that key, and comes first.

`SELECT ... FOR UPDATE` / `FOR SHARE` attach a per-scan 2-byte `Copy`
`ScanLock { mode, wait }` during SQL resolution onto each `ResolvedTableRef`
in the locking clause's own query block (supporting subqueries, derived
tables, views, `UNION` branches, and mixed `FOR UPDATE OF a FOR SHARE OF b`
clauses without over-locking unrelated blocks). The `ScanLock` flows through
`LogicalPlan::Scan` → `PhysicalPlan::{TableScan, PointGet, MultiGet, RangeScan,
MultiRange}` into the scan executors (`TableScan`, `RangeScan`, `MultiRange`,
`PointGet`, `MultiGet`, `SecondaryIndexScanner`), which lock through
`TransactionContext::open_row_stream` / `open_multi_range_stream` /
`locked_read` / `locked_multi_get`: gap first, then each row, each read as it
stands after it is locked. In a `SERIALIZABLE` transaction, `QueryEngine`
applies a default `ScanLock::SHARED_WAIT` fallback in `begin_statement` to
any unlocked read scan, except on a secondary, which takes no locks.
`MultiGet` (and `UPDATE` / `DELETE` with `IN (...)` via
`locked_multi_get_dml`) sorts and deduplicates storage keys before taking
row locks in ascending key order, preventing cyclic lock-order deadlocks
between concurrent transactions specifying keys in different orders.
`NOWAIT` and `SKIP LOCKED` use `try_lock_record`, which never waits. A
locking read outside a transaction runs in an implicit one that ends,
releasing its locks, when the result has been sent.

**Secondary index locking.** Gap locks are indexed in `LockManager` by
`(table_id, index_id)` in a per-index augmented interval tree (`src/txn/gap_tree.rs`),
so each index's gap range is isolated to its own key space.
- *Locking reads through a secondary index* (`SecondaryIndexScanner`,
  `src/executor/index_scan.rs`) follow InnoDB's lock order: **secondary index
  gap → secondary index entry → clustered row** (never covering-only). Clustered
  rows within a fetch batch are locked in ascending clustered-key order. If a
  clustered row is missing, skipped (`SKIP LOCKED`), stale (its indexed columns
  moved under a concurrent update), or rejected by a residual predicate under
  `READ COMMITTED`, freshly acquired record locks on that entry/row are released
  at once; on `NOWAIT` / timeout / deadlock, freshly acquired batch locks are
  released before returning the error.
- *DML writers* (`INSERT`, `INSERT ... SELECT`, `CTAS`, `LOAD DATA`, `UPDATE`,
  `DELETE`, `ODKU`, `REPLACE`, `MultiUpdate`, `MultiDelete`) all route through
  the compile-time-sealed `RowMutator` choke point (`src/executor/row_mutator.rs`,
  holding the private `DmlWriteProof` token required by
  `TransactionContext::add_dml_change` and `index_maint::maintain_indexes`).
  For secondary-index writes, `RowMutator` calls `lock_and_check_indexes`
  (`src/executor/index_maint.rs`) in ascending
  `index_id` order for every maintained secondary index (`Public` and
  `WriteOnly`, unique and non-unique) whose index entry is newly inserted or
  moved. Each entry acquires an exclusive record lock on the full secondary
  index key (`[t][tid][idx_id][parts...][clustered_suffix]`) while checking
  insert-intention against gap locks (`insert_blocked` / `lock_insert`,
  releasing freshly taken record locks before waiting on a gap). Public
  `UNIQUE` indexes with non-`NULL` values additionally lock the index prefix
  before the full entry (`new_prefix < new_idx_key`, matching scan order) to
  serialize concurrent duplicate checks. Every freshly acquired lock is
  released if a duplicate check or lock wait fails.
- *Multi-table `UPDATE` / `DELETE`* (`src/executor/multi_dml.rs`) run their
  driving join with InnoDB `S`-locks on non-target joined tables under
  `REPEATABLE READ` (snapshot reads under `READ COMMITTED`), and acquire
  `X`-locks on matched target rows in `MultiUpdate` / `MultiDelete` before
  calling `RowMutator` to fire triggers and mutate rows.
- *Foreign key row locking and cascades* (`src/executor/constraints.rs`,
  `FkRuntimeHost`): child `INSERT`/`UPDATE` acquires InnoDB `S`-locks on
  referenced parent keys (batching multi-row exact-PK inserts via sorted
  `MultiGet` prefetch in ascending key order to prevent lock-order deadlocks)
  and releases freshly taken `S`-locks if the parent row is missing (`1452`).
  Parent `DELETE`/`UPDATE` acquires `S`-locks on matching child rows for
  `RESTRICT`/`NO ACTION` (`1451`) and `X`-locks on matching child rows before
  recursing through `RowMutator` for `CASCADE`/`SET NULL` (up to depth 15,
  suppressing child triggers on cascades and truncating the statement's write
  set mark on error).
- Because locking reads acquire `(secondary index → clustered row)` while
  primary-key DML acquires `(clustered row → secondary index)`, opposite-order
  concurrent access can form a cycle in `LockManager`'s wait-for graph and is
  resolved immediately as deadlock error 1213.
- `innodb_deadlock_detect` OFF (`LockManager::set_detect_deadlocks`, global)
  skips `resolve_deadlock` for row lock requests: a cycle then ends when a
  wait in it reaches `innodb_lock_wait_timeout` (1205). Metadata lock
  requests still look for cycles through row waits, as MySQL's metadata
  lock subsystem does regardless of the InnoDB setting.

### Metadata locks (`src/txn/mdl.rs`)

`MetadataLocks` is the table of locks that transactions hold on table
names, so that a table is not changed or dropped under a statement that is
using it.

**Who takes them** (`server/query/engine.rs`). A statement's plan comes
with the names of the stored tables and the views it uses, which the
resolver noted as it looked them up (`Resolver::used_tables`). Once the
statement's transaction is known, each is locked shared through the
session's `MdlSession`, for the transaction that owns the statement's row
locks (the open transaction, or the implicit one of an autocommit write or
locking read), or, for a plain autocommit read, which has no transaction,
for the session (`lock_owner`: an ID out of the way of transaction IDs).
Each is then compared with what it was when the plan was made
(`Catalog::object_stamp`: a table's ID and the version of its definition, a
digest of a view's query): a schema change may have got in between planning
and locking, and then the statement is planned again, keeping the locks it
has, so that the same schema change cannot get in twice (a statement of a
routine's body fails with error 1412 instead, as
does a statement planned again `MAX_REPLANS` times). A transaction's locks go when it
ends (`end_session_transaction`); everything else the session holds goes at
the end of each statement a client sent (`end_of_statement`), and all of it
when the session does.

A schema change first commits the session's open transaction, then takes
(`begin_schema_change`, in sorted order) each table or view it creates,
changes or drops exclusively, and that table's database, as the name
`(database, "")`, shared; `CREATE` and `DROP DATABASE` take the database
exclusively, and `DROP DATABASE` every table and view in it. These locks
are the statement's and go when it ends. A session's own temporary tables
are not locked: nobody else can name them.

The locks are this node's. Statements that write, lock or change the
schema run on the primary only; a query on another node is not held back
by a schema change, which reaches that node through the log, and keeps the
table layout it started with.

- **What is locked** is a name, `TableName { database, table }`, not a
  table: a name nothing is stored under yet can be locked (`CREATE TABLE`,
  the new name of a `RENAME`). The same table name in two databases is two
  locks. Names are compared exactly as given.
- **Modes** (`MdlMode`), MySQL's metadata lock types: `Metadata` (`SH`)
  for a statement that reads a table's definition alone (`SHOW CREATE
  TABLE`, `SHOW INDEX`: `PhysicalPlan::reads_definition_only`); `Shared`
  (`SR`) for one that reads its rows; `SharedWrite` (`SW`) for one that
  writes them or reads them `FOR UPDATE` (a read `FOR SHARE`
  takes `Shared`, as in MySQL); `SharedReadOnly` (`SRO`) for `LOCK
  TABLES ... READ`; `SharedNoWrite` (`SNW`) for a `LOCK=SHARED` rebuild;
  `SharedNoReadWrite` (`SNRW`) for `LOCK TABLES ... WRITE`; `Exclusive`
  (`X`) for a schema change. Which may be held together is MySQL's matrix
  (`MdlMode::compatible`): `Metadata` with all but `Exclusive`; `Shared`
  with all but `SNRW` and `X`; `SharedWrite` with `SH`, `SR`, `SW`; `SRO`
  with `SH`, `SR`, `SRO`, `SNW`; `SNW` with `SH`, `SR`, `SRO`; `SNRW` with
  `SH` alone; `Exclusive` with nothing held by another owner. An owner
  holding two modes holds the weakest that covers both
  (`MdlMode::combine`: `SW` and `SRO` come to `SNRW`). The owner is a
  transaction ID, the same one that owns row locks.
- **Re-entrant.** An owner that holds a name in a mode that covers the
  request is not made to wait. An owner that holds it shared and asks for
  exclusive is upgrading: it waits for the other holders only, not for
  requests queued before its own (they are waiting for it).
- **Fair to writers.** Requests on a name are granted in arrival order, and
  a request is not let past an earlier one it conflicts with. A waiting
  exclusive request therefore holds back shared requests that arrive after
  it, although they are compatible with what is held: a stream of readers
  cannot starve a schema change.
- **Several names at once** (`lock_all`, for `RENAME a TO b`, `DROP TABLE
  a, b`) are taken in sorted order whatever order they are given in, so two
  such statements cannot each hold what the other waits for. If one name
  cannot be had, what the call took is given back and an upgrade it made is
  undone; what the owner held before is untouched.
- **The fast side.** A shared lock on a name nobody is changing does not
  go through the lock table. Each name has a gate (`NameGate`): one atomic
  word, a count of shared holders and a closed bit. A session takes its
  shared locks through its `MdlSession`: while the gate is open, the count
  goes up by one and the lock is noted in the session's own list, under the
  session's own mutex; no shared mutex is taken. A session remembers the
  gates of the names it has locked (a bounded number), so locking a table
  again needs no lookup and touches nothing shared but the gate's word.
  The fast side takes `Metadata`, `Shared` and `SharedWrite`. The first
  request on a name for anything stronger (`MdlMode::closes_gate`: `SRO`,
  `SNW`, `SNRW`, `X`, each in conflict with something taken there; called
  exclusive here for short) closes its gate, asks every session what it holds on that gate, and enters those
  locks in the lock table under their owners, where they stay until they
  are released. From then on shared requests for the name queue in the
  table like any other, behind the exclusive one. So whenever a request
  waits, the table names everyone it waits for, and the wait-for graph
  below is complete. When the table has nothing left on the name, the gate
  opens. Gates nobody uses are dropped when a schema change releases its
  locks.
- **One session, several owners.** A session can hold locks for more than
  one owner at a time: a statement and the statement it runs (a trigger's
  body, a routine's), or a statement planned a second time under a new
  implicit transaction. A session that holds a name for one of its owners
  is given it shared for another at once (`lock_shared_beside`), without
  queueing behind a schema change that is itself waiting for the session.
  Owners that carry the connection's identity (a statement's, the user
  locks', the table locks': `owner::same_connection`) never wait for each
  other, as one MySQL session's tickets do not: a schema change made under
  `LOCK TABLES ... WRITE` is not held back by the table lock itself.
- **Table locks** (`LOCK TABLES`, `server/query/engine/lock_tables.rs`)
  are held by the session's table-lock owner (`owner::table_locks`: bit 60
  with the connection ID): `SharedReadOnly` for `READ`, `SharedNoReadWrite`
  for `WRITE`, taken in one `lock_all` (with `LOCK TABLES ... WRITE`
  transitively prelocking `ON DELETE/UPDATE CASCADE | SET NULL` child tables
  in `SNRW` and `RESTRICT`/`NO ACTION` parents/children in `SR`, and
  views/triggers transitively prelocking tables accessed by stored functions
  they invoke, matching MySQL 8.0). Similarly, DML MDL acquisition (`QueryEngine::lock_used`)
  acquires `Shared` on referenced FK parents and `SharedWrite` (or `Shared`)
  on referencing FK children in sorted `BTreeMap` order alongside the
  statement's own tables, and DDL (`schema_change_names`) acquires `Exclusive`
  on FK-linked parent/child tables in sorted order. The end of a statement keeps table locks
  (`release_all_but` with the transaction and table-lock owners); `UNLOCK
  TABLES`, `START TRANSACTION`, another `LOCK TABLES`, a reset and the
  session's drop release them. The session's list of what it locked
  (`Session::locked_tables`) is what statements are checked against; the
  metadata locks are what other sessions meet. A node that stops leading
  disconnects sessions holding table or user locks
  (`MetadataLocks::connections_holding_session_locks`).
- **Ending.** `release_all(owner)` releases everything the owner holds and
  abandons a request it is waiting for. A wait can time out
  (`MdlError::Timeout`), and a request whose future is dropped while it
  waits leaves the queue; either lets through those that waited behind it.

**Deadlocks across both lock tables.** A transaction can hold a row lock and
wait for a metadata lock while another holds the metadata lock and waits
for the row. There is one wait-for graph for both kinds of lock, and it
lives in the row lock manager: before a metadata request joins its queue,
the wait is recorded there (`LockManager::begin_outside_wait`: owner, and
the owners it waits for), and whenever the metadata lock table changes, the
waits of the requests still queued on the names that changed are brought up
to date in one step (`LockManager::update_outside_waits`). The search for a
cycle (`find_cycle`) follows row waits and these recorded waits alike, and
runs under the row lock mutex whichever kind of lock is being asked for.

Its nodes are sessions, not owners: a session's transaction (tied to it by
`bind_session` when it begins, `TransactionManager::begin_for`), its
statement owner and its user-lock owner (`lock::owner`) are one node, since
while any of them waits the session does nothing for the others. A cycle
can run through a session's user lock and its transaction's table lock.

The victim (`resolve_deadlock`) is chosen by MySQL's weights for metadata
lock waits (`lock::weight`): a row wait or a shared/shared-write table wait
25, a user lock 50, a schema change or table lock (`SharedReadOnly`,
`SharedNoWrite`, `SharedNoReadWrite`, `Exclusive`: MySQL's `SU` and up) 100; the
lightest wait on the cycle loses, the requester on a tie. If the requester
loses, it is refused as before (`MdlError::Deadlock`, `LockError::Deadlock`).
Otherwise the victim's wait is ended there and then, under the row lock
mutex alone: a row waiter is taken out of the queue and told
`Err(Deadlock)` on its channel; a metadata waiter is told on the channel it
gave `begin_outside_wait`, and takes its request out of the metadata queue
itself. The search then runs again (another cycle may remain), and the
requester waits.

**Mutex order.** The metadata lock table is guarded by one
`parking_lot::Mutex`, the row lock table by another. The order is metadata
lock mutex first, then row lock mutex: `MetadataLocks` calls the two hooks
above with its own mutex held, so that the recorded waits change in the same
order as the table they describe, and a granted requester is told only after
the row lock manager has heard. The row lock manager never calls into
`MetadataLocks`, so the reverse order does not occur. Neither mutex is held
while a requester waits (it parks on a oneshot channel), and no other lock
is taken under either.

**User-level locks** (`GET_LOCK`, `executor/user_lock.rs`) are exclusive
locks in this table on names of their own namespace (`USER_LOCK_DATABASE`,
a database name no database can have), owned by the session
(`MdlSession::get_user_lock`; owner bit 61 with the connection ID, so
`IS_USED_LOCK` reads the holder from the table) rather than a transaction:
statement and transaction releases never touch them. The session counts
how often it took each name (`user_locks`, its own mutex, never held while
it comes to the table) and releases the name in the table
(`release_one`) when the count reaches zero; `RELEASE_ALL_LOCKS`,
`COM_RESET_CONNECTION` and the session's drop release them all. Their
waits go through `acquire` like any other, so the row lock manager sees
them in its deadlock search, and they show as `User lock`. Expressions
reach the session through the connection's `Interrupt` (a weak reference,
`cancel::user_locks`); the stored-routine evaluator, which cannot await,
waits through `cancel::block_on` (the connection thread's worker is handed
over for the wait).

Closing a gate happens under the metadata lock mutex and takes, in turn,
`gates` (to find the gate), `sessions`, and each session's `held`. A session
takes its own `held` only to change its fast-side list and takes nothing
else while it holds it; it comes to the lock table (to queue, or to release
what was moved there) only after letting go of it. What the list of sessions
holds of a session is its lock list alone (`SessionState`), which has no
destructor: a session's release (`MdlSession`'s drop) is run only by the
session's owner, never by a closer that happens to hold the last reference
while it has the lock table.

## Lock Ordering Rules

1. **Never hold sync locks across await** (except tokio::sync::Mutex)
2. **Catalog acquired alone** - no other locks held when catalog is locked, and never the catalog itself a second time: a second read lock behind a waiting writer is never granted. A function called while the catalog is held for reading is given the guard's catalog (`&Catalog`), not the lock
3. **Independent subsystem locks** - txn, storage, raft don't hold each other's locks
4. **No circular dependencies** - call graph naturally orders acquisitions
5. **Metadata lock mutex before row lock mutex** - the one place two locks nest inside `src/txn/`; never the reverse

## Atomic Ordering Guidelines

| Use Case | Ordering |
|----------|----------|
| Transaction/row ID allocation | SeqCst |
| Connection ID allocation | Relaxed (uniqueness only, no ordering requirement) |
| Approximate size tracking | Relaxed |
| Leader flag | SeqCst |
| Closed/shutdown flags | SeqCst |

## Row ID Generation

Row IDs come from one counter for the cluster (`src/storage/row_id.rs`). Only
the primary hands them out:

- **`GLOBAL_ROW_ID_GEN: RowIdGenerator`** — the counter (`fetch_add`) plus a `limit`: the end of the range reserved so far
- **`next_row_id()`** / **`allocate_row_id_batch(count)`** — never block and never wait on Raft

Ranges are reserved through Raft (`Command::ReserveRowIds`) ahead of use, and
every node follows the reserved bound as it applies the log. An ID may be
handed out beyond the recorded reservation, but a commit that uses one waits
until a reservation covering it has been applied. After a restart, and on a
node that becomes primary, the counter resumes above everything reserved: an
ID that reached storage is never issued again, and IDs ascend in the order
rows were inserted, whichever node inserted them (a table without a primary
key reads back in insertion order).

## Adding New Locks

When adding a new lock:

1. **Prefer parking_lot** for sync contexts
2. **Use tokio::sync::Mutex** only if lock must be held across await
3. **Document the lock** in this file
4. **Never nest** with existing locks unless absolutely necessary
5. **Keep critical sections short** - do work outside the lock when possible
6. **Follow the closure pattern** for catalog access to ensure guard is dropped
