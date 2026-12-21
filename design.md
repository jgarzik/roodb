# RooDB Architecture

Distributed SQL database in Rust. TLS-only networking, Raft consensus, MVCC transactions, Volcano executor, LSM storage.

## Process, Thread, and Task Model

**Single process** - the `roodb` binary. No `fork()`, no child processes. Single failure domain.

**Thread Pools**:
```
┌─────────────────────────────────────┐
│  Tokio Runtime                      │
│                                     │
│  ┌─────────────────────────────┐    │
│  │ Worker Pool (~1 per core)   │    │
│  │ - all async tasks           │    │
│  │ - network I/O               │    │
│  │ - io_uring completions      │    │
│  │ - CPU work (parse/plan/exec)│    │
│  └─────────────────────────────┘    │
│                                     │
│  ┌─────────────────────────────┐    │
│  │ I/O threads                 │    │
│  │ - io_uring reactors (Linux) │    │
│  │ - or posix worker pool      │    │
│  └─────────────────────────────┘    │
└─────────────────────────────────────┘
```

**Tasks vs Threads**: Tasks are lightweight async coroutines (green threads), not OS threads. Thousands of connections share a handful of OS threads. Each connection is one task.

**Connection threads** (`server/conn_threads.rs`): connections are served on threads of their own, one per core by default (`--connection-threads`), each running an async runtime with its own I/O event loop. A new connection goes to the thread with the fewest open connections and stays there. With one runtime for everything there is one event loop, and for short requests it hands work to the runtime's threads almost one at a time: a few cores were busy however many clients were connected (point selects: about 0.4 million a second at 64 clients, against 1.5 million with a loop per thread). Raft, the storage engine's background work and the accept loop stay on the main runtime; file I/O goes to the I/O engine's own threads from wherever it is asked for. Connections that share a thread take turns between awaits: a statement that computes for long delays the others on its thread, not those on other threads.

**Yielding Behavior**:

| Phase | Yields? | Notes |
|-------|---------|-------|
| Network read/write | Yes | Async I/O |
| Storage read/write | Yes | Async I/O (io_uring reactors or posix worker pool) |
| Parse SQL | No | Synchronous CPU |
| Resolve/TypeCheck | No | Synchronous CPU |
| Plan (logical/physical) | No | Synchronous CPU |
| Filter/Project per batch | Cooperative | Yields via `yield_checkpoint()` every 1024 rows / ~2 ms |
| Sort/Aggregate | Cooperative | In-memory; yields between input batches |

**Implication**: CPU-heavy scans and operators yield cooperatively at batch boundaries (and check `Interrupt` for `KILL`/disconnect), bounding tail latency for concurrent short queries on the same connection thread.

**Shared State** (via `Arc<>`):
- `StorageEngine` - LSM storage backend (its reads are the `StorageRead` trait, which a `Snapshot` from `StorageEngine::snapshot` also gives, as of one sequence)
- `Catalog` - schema metadata (wrapped in `RwLock`)
- `TransactionManager` - MVCC coordination
- `RaftNode` - consensus and replication

**Metadata locks**: a statement locks the tables and views it uses against change until its transaction ends, and a schema change waits for those locks and commits the session's open transaction first (`txn/mdl.rs`; LOCKING.md says who takes what, and how the common case costs one atomic step). A plan is run only if, once its tables are locked, each is still what it was when the plan was made (`Catalog::object_stamp`); otherwise the statement is planned again, with those locks kept. The rows a statement commits go to the log with the version of each table's definition they were made against (`ChangeSet::tables`), and are applied only if the table is still at that version.

**Statement failures**: a statement that fails is reported to the client and the session goes on (`QueryEngine::handle_statement`, the one entry both protocols use for a client's statement); only a failure of the connection itself (I/O, framing, TLS, login) ends it. `handle_query` underneath returns a statement's failure to its caller, which a procedure running the statements of its body needs.

**Per-Connection State**:
- `Session` - user, current database (none until one is selected, on the MySQL protocol), transaction state, isolation level
- `PacketReader`/`PacketWriter` - protocol framing
- Connection ID (atomic counter)

## I/O Patterns

**Abstraction**: one `IoEngine`, backend chosen at startup (see `io/` below)

| Backend | Where | Features |
|---------|-------|----------|
| `uring` | Linux (default) | io_uring reactors, batched submission, registered files, O_DIRECT |
| `posix` | Everywhere | worker pool, positional I/O, direct I/O where available |

**Alignment Requirements**:
- All buffers: 4KB aligned via `AlignedBuffer`
- All offsets: 4KB aligned
- Round-up: `(size + 4095) & !4095`

**Key Trait**:
```rust
pub trait AsyncIO: Send + Sync {
    async fn read_at(&self, buf: &mut AlignedBuffer, offset: u64) -> IoResult<usize>;
    async fn write_at(&self, buf: &AlignedBuffer, offset: u64) -> IoResult<usize>;
    async fn sync(&self) -> IoResult<()>;
}
```

## Query Execution Flow

```
protocol front-end (RooDbConnection / TdsConnection)
 → QueryEngine::handle_query() / execute_prepared()  [src/server/query/engine.rs]
 → Parser::parse_one()           [sqlparser crate, MySql dialect]
 → Resolver::resolve()           [name resolution, column indices]
 → TypeChecker::check()          [type validation]
 → LogicalPlanBuilder::build()   [relational algebra tree]
 → Optimizer::optimize()         [predicate pushdown, filter merge]
 → PhysicalPlanner::plan()       [algorithm selection]
 → ExecutorEngine::build()       [construct executor tree]
 → executor.open() / .next() / .close()  [Volcano iteration]
 → ResponseSink (rows, OK, errors) → protocol encoder  [RooDbSink / TdsSink]
```

**Catalog Lock**: Held during planning phase only. Released before executor I/O.

**Statement start**: every statement that is not a schema change gets its
transaction and executor context from `QueryEngine::begin_statement`,
whichever path it comes by (a client's statement, a prepared statement,
`LOAD DATA`, the source of `CREATE TEMPORARY TABLE ... AS`, a statement of a
procedure or trigger body): the open transaction if there is one (its own
changes visible, its locks taken for it), else an implicit transaction for a
statement that writes or locks, else a plain read that takes no locks.
`FOR UPDATE` / `FOR SHARE` locks are carried per-scan as a 2-byte `Copy`
`ScanLock` on `LogicalPlan::Scan` / read `PhysicalPlan` nodes (computed per
query block during resolution), while `SERIALIZABLE` supplies a fallback
`FOR SHARE` lock mode for unlocked scans. `UNION` queries are unified into
`ResolvedQuery` and execute through the standard single-plan pipeline.
A statement nested in an autocommit statement (a trigger body) runs in
that statement's implicit transaction.

**Write set** (`txn/write_set.rs`): a session's uncommitted changes, kept
in the order made, each linked to the change before it of the same key,
with an index from each key to its latest change. The session owns it
(`Arc<Mutex<WriteSet>>`, never locked across an await) and every
`TransactionContext` of its statements shares it. A context records where
its statement began (a `Mark`, the number of changes before it). Operators
that read rows for the statement see the write set as of that mark, never
the statement's own changes (so an `UPDATE` does not meet the rows it
moved); operators that change rows (`TransactionContext::current`) see it
whole, so that their duplicate checks see what the statement wrote so far.
A statement that fails is undone by truncating to its mark
(`QueryEngine::abandon_statement`), which leaves earlier statements'
changes in place. Under autocommit the statement that opened the implicit
transaction commits the whole write set, its triggers' changes included,
as one Raft proposal when it ends (`end_implicit_txn`); in a transaction,
`COMMIT` does. `DROP TEMPORARY TABLE` forgets the table's changes
(`forget_range`); `ALTER TABLE`, `CREATE`/`DROP INDEX` and `TRUNCATE` on a
temporary table commit first, as in MySQL.

---

## Module Reference

### `catalog/`

Schema metadata cache. The catalog is an in-memory cache of schema metadata, rebuilt from system tables on startup.

**System Tables** (stored in LSM, replicated via Raft):
- The system tables are the tables of the database `mysql` (`catalog/system_tables.rs`), alongside live read-only virtual `mysql.*` compatibility tables (`mysql.user`, `mysql.db`, `mysql.tables_priv`, `mysql.server_cost`, `mysql.engine_cost`, `mysql.general_log`, `mysql.slow_log`, `mysql.help_category`) and `information_schema` views (`catalog/info_schema.rs`, backed live by `Catalog` and `AclStore`). Every other database is a row of `mysql.databases`.
- A table, view, routine or trigger belongs to a database. The catalog, the plans and the executors name a table by `TableName { database, table }` (`catalog/name.rs`), never by one string: a dot in either part is part of that name. The resolver turns a name as written into a `TableName` (`Resolver::canonical`): the session's current database for a name without one (error 1046 if there is none), error 1049 for a database that does not exist. A view's query is resolved in the view's database; a procedure's or trigger's body is run with the session's database set to its own for the duration.
- `mysql.tables` - one record per table, keyed by its database and name: its `TableDef` whole (`catalog/store.rs`, versioned under `DATA_FORMAT_VERSION = 1`), including columns (with stable monotonic `ColumnDef::id`, `ColumnTypeMeta` for unsigned/signed, `MEDIUMINT`, `YEAR`, `BINARY`/`VARBINARY` length, display width, `ZEROFILL`, and exact `TextKind`/`BlobKind`/`TemporalKind`/`fixed_char` subtypes, `ColumnDef::enum_set` (`EnumSetDef`) for typed `ENUM(...)`/`SET(...)` member lists, `default_is_expr`, `on_update_current_timestamp`, and `generated` (`GeneratedColumnDef`) for `VIRTUAL`/`STORED` generated columns), typed ID-bound `foreign_keys` (`ForeignKeyDef` with `ForeignKeyTarget::Bound { table_id, column_ids }` or `Unbound { table_name, column_names }` for `foreign_key_checks = 0` forward references, indexed in `Catalog::referencing_fks` and `Catalog::unbound_fks`), `check_constraints` (`CheckConstraintDef` with `column_ids`, `expr_sql`, `enforced`), and per-table indexes (`TableDef::indexes` with stable monotonic `IndexId`: `ROWS = 0` for `PRIMARY`, `>= 1` never reused for secondary indexes, `IndexPart` referencing `column_id` with direction/prefix length, visibility, comment, and `IndexState`). Index names are scoped per table (case-insensitively), and `TableDef::clustered_key()` resolves clustered storage order as `PRIMARY`, else the first `Public` non-prefixed `NOT NULL` `UNIQUE` index, else a hidden row ID. A change to a table replaces that one record, so it is applied whole or not at all; the state machine brings the catalog up to date from the record as each log entry is applied, with nothing else to read and nothing that can fail. Definitions are validated before they are proposed (`Catalog::validate_table`). A replacement must be the next version (`TableDef::version`) of the record that is stored, and a drop must carry the stored record's ID; otherwise the change is refused. So two statements that each read a table and changed it cannot silently undo one another, and since the check reads what is stored and not the in-memory catalog, every node decides the same.
- Every system table's rows are keyed by what they describe (an account by name and host, a view by its name, ...) and carry the version header every stored row has, from initialisation on. `catalog/store.rs` is the one place that builds their keys and reads them; a second row with the same key is refused when it is applied.
- `mysql.databases` - databases
- `mysql.views` (including optional explicit `columns` JSON list), `mysql.procedures` (stored procedures and functions), `mysql.triggers`, `mysql.events`, `mysql.tablespaces`
- `mysql.table_statistics`, `mysql.index_statistics` - optimizer statistics
- `mysql.time_zone`, `mysql.time_zone_name`, `mysql.time_zone_transition`, `mysql.time_zone_transition_type`, `mysql.time_zone_leap_second` - MySQL time-zone system tables (with `LOCK TABLES` rule 1428)
- `mysql.users`, `mysql.grants`, `mysql.roles`, `mysql.role_grants` - accounts and privileges
- Internal non-catalog Raft-replicated metadata keys: `stats:<tid>` (live table statistics) and `xa:<encoded_xid>` (`PreparedXaRecord` payloads persisted on `XA PREPARE` and atomically deleted on `XA COMMIT`/`XA ROLLBACK`, reloaded into `XaRegistry` on startup and snapshot install)

The system tables are the only durable copy of the schema. A schema statement
writes rows to them through Raft; the catalog changes when those rows are
applied (on every node), and is rebuilt in full from them at startup. Stored
functions resolve directly against the live catalog via `StoredFunctionHost`
and `ExecExpr::StoredFunction` (no per-session variable copy).

Temporary tables are the exception: both their definitions (including row
layouts and indexes) and their rows live exclusively in the owning session's
`SessionStorage` (`server/temp_store.rs`), never in the shared `Catalog`,
the Raft log, or the LSM. Because they never touch the shared catalog, two
sessions can use the same temporary table name simultaneously, a temporary
table can shadow a permanent table of the same name for its session (and
unshadow it when dropped), `SHOW TABLES` never lists temporary tables, and
Raft snapshot installs (`rebuild_catalog_from_system_tables`) never disturb
live sessions' temporary tables. `Resolver`, `PhysicalPlanner` (via
`SchemaView`), and `ExecutorEngine` consult the session's `SessionStorage`
overlay before the shared `Catalog`; stored views ignore the overlay so
they always resolve against permanent tables. Temporary rows have one
version: a session's snapshot (`SessionStorage::snapshot`) reads a
snapshot of the shared engine with the session's temporary rows over it as
they are now. Triggers and views cannot be
created on temporary tables, nor triggers on system tables.

**Types**:
- `DataType`: Boolean, TinyInt, SmallInt, Int, BigInt, BigIntUnsigned, Float, Double, Decimal, Varchar(n), Text, Blob, Bit(n) (n = 1..64, held as a u64), Timestamp, Json, Geometry
- `ColumnDef`: name, data_type, nullable, default, `default_is_expr`, `on_update_current_timestamp`, `generated` (`Option<GeneratedColumnDef>`), auto_increment, collation (`CollationId`)
- AUTO_INCREMENT (`txn/auto_inc.rs`): one `u128` counter per table so `BIGINT UNSIGNED` max (`u64::MAX`) can be allocated once before raising error 1467 on exhaustion. The primary holds each table's next value in memory and inserts allocate via `take_with_step` honoring `auto_increment_increment`, `auto_increment_offset`, and the column's `ColumnTypeMeta::auto_increment_max`. Every inserted row of such a table carries the counter's value after it (`RowChange::auto_inc`); applying the row raises the stored counter (key `autoinc:<table>`) to that, so the counter is replicated and there after a restart. The memory copy is loaded from the stored one on first use, and dropped when the table is dropped or the node becomes primary.
- `TableDef`: name, columns, constraints (`PrimaryKey`, `Unique`), `foreign_keys` (`ForeignKeyDef`), `check_constraints` (`CheckConstraintDef`), indexes, default_collation (`CollationId`)
- `Constraint`: PrimaryKey, Unique (typed `ForeignKeyDef` and `CheckConstraintDef` live directly on `TableDef` and are validated/compiled/enforced via `executor/constraints.rs` and `RowMutator`'s required `TableConstraints` + `FkRuntimeHost`)

### `collation/`

Pure-Rust character set and collation engine (zero external runtime dependencies):
- `CharsetId` (`utf8mb4`, `utf8mb3`, `latin1`, `ascii`, `binary`, `utf16`, `utf32`, `ucs2`, `koi8r`, `latin2`, `cp1251`, `cp1250`, `latin5`, `cp866`, `filename`) and `Copy` `CollationId` covering MySQL 8.0's default `utf8mb4_0900_ai_ci` (ID 255, `NO PAD`), `utf8mb4_0900_as_ci`, `utf8mb4_0900_as_cs`, `utf8mb4_bin`, `utf8mb4_general_ci`, `utf8mb4_unicode_ci`, `utf8mb3_*`/`utf8_*`, `latin1_*` (including `latin1_danish_ci`, `latin1_german1_ci`, `latin1_german2_ci`), `ascii_*`, `binary`, `utf16_*`/`utf32_*`/`ucs2_*`, and `koi8r`/`latin2`/`cp1251`/`cp1250`/`latin5`/`cp866`/`filename` variants (`PAD SPACE` and `NO PAD`). Wire SQL decoding (`CharsetId::decode_wire_sql`) decodes non-UTF-8 `latin1` (CP1252) and `binary` client bytes safely according to session `character_set_client`.
- Embedded compact UCA 9.0.0 DUCET table (`uca_ducet.bin`, generated by `scripts/gen_collation_tables.py` from Unicode 9.0.0 `allkeys.txt`), powering multi-level comparison, `WEIGHT_STRING`, order-preserving `sort_key` encoding, collation-aware `LIKE`, and `like_prefix_bounds`.
- MySQL coercibility model (`Coercibility` levels 0–6, `derive_collation`, `derive_comparison_collation`, ER 1267/1271) enforced in the resolver and propagated to plans, `Datum` comparisons (`Datum` intentionally omits `Ord`/`PartialOrd` so string ordering always takes an explicit `CollationId`), key encoding, and all operators (`Sort`, `HashAggregate`, `HashDistinct`, `HashJoin`, `Union`, `Window`, `IN` sets).

**Operations**:
- `get_table()`, `create_table()`, `drop_table()`, `get_column_index()`
- `with_system_tables()`: Bootstrap with system table definitions
- Rebuilt from the system tables by the Raft state machine (`rebuild_catalog_from_system_tables()` in `raft/lsm_storage.rs`) at startup, and updated there as entries are applied

### `executor/`

Volcano-style query execution. Each operator implements iterator protocol.

**Row changes** (`raft/changes.rs`): what a statement proposes and the log carries is a list of row changes: a key, a value, what to do. A change names no table: its table is the ID its key begins with. The state machine tells the system's own tables by their fixed IDs, and looks a table's name up in the catalog only to word a message.

**Keys** (`encoding.rs`): every table has a number, its ID, given once when it is created (`Command::AllocIds`, one counter for the cluster; the system tables have fixed IDs below 1024, and a session's temporary tables take IDs from a range of their own that never leaves the process). A table's keys are `t`, the table ID, an index ID (0 for the rows themselves), then the key values: so a table's rows are together, a renamed table keeps them, and a table created under a dropped table's name has none of the old one's. The `AUTO_INCREMENT` counter is stored under the table's ID too.

**Values in keys** (`key.rs`): storage compares keys as bytes, so each value of a key is written as bytes that sort as the values do: a presence byte (`NULL` first), then integers big-endian with the sign bit flipped, floats by their bits arranged to sort, decimals as sign, magnitude and digits (the same bytes whatever the scale), strings and bytes escaped and terminated so that no value's bytes begin another's. A part can be descending (bytes inverted), a prefix of the value, and strings pass through their column's `CollationId::sort_key`. A value looked up by key is first put in the key column's type (`for_lookup`): `2.5` against an integer key is no key at all for `=`, and the next whole key for a range bound.

**Rows by column ID** (`rowcodec.rs`): every row, of a user's table or a system table, is stored this way. A column has a numeric ID (`ColumnDef::id`, from the table's `next_column_id`) that it keeps for as long as it exists and that no later column of the table is given, and a stored row holds its values beside their columns' IDs: a format byte (`0x01`), the number of values, then for each value its column's ID and the value (type tag and payload, `encoding.rs`, with a tag of its own for a geometry). The catalog keeps, beside each table's definition, how the table is stored (`TableLayout`: the table's ID, `pk_key_parts`, and `RowShape`, worked out once per definition); the executor builder hands it to every executor that reads or writes the table, and `catalog/store.rs` has the system tables' own. `ALTER TABLE` adds, drops, moves and renames columns, and widens a type the stored values already fit, by changing the definition alone (`TableDef::alter_*`, `DataType::values_fit`); secondary-index collation changes rebuild affected secondary indexes online (`LOCK=NONE`), while PK or type-converting changes rebuild the table under a fresh `TableId` and switch atomically via Raft. The count and the IDs are varints (a `u32`, seven bits a byte, shortest form); values are in ascending order of ID, so a row has one encoding. A row is read against the table's columns as they are now (`RowShape`, built once per table definition), in one pass over the values and the columns: a value whose ID the table no longer has is passed over (dropped column), a value goes to wherever its column now stands (reordered columns), and a column the row holds nothing for reads as that column's `missing` value: `NULL`, or the default the column was added with when the table already had rows. So that the absence of a value never means two things, a column whose `missing` is `NULL` stores a `NULL` as nothing at all, and a column whose `missing` is not `NULL` stores every value, a `NULL` as a value with the NULL tag; a column's `missing` therefore stays as it was set unless the table's rows are rewritten. `decode_columns` reads chosen columns, steps over unrequested values without building them, and exits early once past the highest requested column ID (or immediately after the header for empty projections). Scan operators use `SelectiveDecoder` (`Full` / `ProjectedOnly` / `FilterBeforeDecode`), decoding only filter columns into a reused sparse scratch `Row` and skipping remaining columns for non-matching rows. A value comes back in the type it was stored with; changing a column's type where values must be converted rewrites the rows. Bytes that are not a row (cut short, bytes left over, IDs not ascending, unknown tag or format) are an error.

**Trait**:
```rust
pub trait Executor: Send {
    async fn open(&mut self) -> ExecutorResult<()>;
    async fn next(&mut self) -> ExecutorResult<Option<Row>>;
    async fn next_batch(&mut self, max_rows: usize) -> ExecutorResult<Vec<Row>>;
    async fn close(&mut self) -> ExecutorResult<()>;
    fn take_changes(&mut self) -> Vec<RowChange>;  // DML row changes (default: empty)
}
```
Scans and streaming operators (`TableScan`, `RangeScan`, `MultiGet`, `MultiRange`, `Filter`, `Project`, `Limit`, `HashJoin`, `HashAggregate`, `HashDistinct`, `Sort`, `Union`, `Window`, `Materialize`, `QueryEngine`) pull rows in chunks via `next_batch` (default `BATCH_SIZE = 1024`), amortizing async dispatch and yielding cooperatively between batches.

**Operators**:

| Operator | Algorithm | Notes |
|----------|-----------|-------|
| `TableScan` | Bounded streaming scan | Pushed-down filter, `SelectiveDecoder`, MVCC visibility |
| `PointGet` | PK equality lookup | O(log n) direct key access, optional `remaining_filter` |
| `MultiGet` | Batched PK lookup | Sorted/deduped 4096-key chunks, `multi_get_visible` / sorted `locked_multi_get` |
| `RangeScan` | Bounded PK range | Streaming start/end keys, inclusive flags, `SelectiveDecoder` |
| `MultiRange` | Disjoint PK ranges | Single-snapshot `open_multi_range_stream`, `SelectiveDecoder` |
| `Empty` | Zero-row short-circuit | Emitted for proven-FALSE predicates (`Impossible WHERE`) |
| `Filter` | Predicate evaluation | Loop until match or exhausted |
| `Project` | Expression evaluation | Transforms columns |
| `NestedLoopJoin` | Nested loop | Materializes right side (fallback) |
| `HashJoin` | Hash equi-join | O(n+m), builds hash on right side |
| `HashAggregate` | Hash grouping | In-memory HashMap |
| `HashDistinct` | Hash dedup | In-memory HashSet |
| `Sort` | In-memory sort | Materializes all rows |
| `Limit` | Row counting | Offset + limit support |
| `SingleRow` | Constant eval | Expressions with no FROM clause |
| `Insert` | DML | Routes every row through `RowMutator` (triggers, indexes, ODKU/REPLACE) |
| `Update` | DML | Scan + lock + `RowMutator` (`BEFORE`/`AFTER UPDATE` triggers, indexes) |
| `Delete` | DML | Scan + lock + `RowMutator` (`BEFORE`/`AFTER DELETE` triggers, indexes) |
| `MultiUpdate` | DML | Join-driven multi-target update via `RowMutator` (dedup per target alias) |
| `MultiDelete` | DML | Join-driven multi-target delete via `RowMutator` (dedup by `(TableId, key)`) |
| `CreateTable` | DDL | System table writes |
| `DropTable` | DDL | System table deletes |
| `CreateIndex` | DDL | Index metadata + backfill |
| `DropIndex` | DDL | Index metadata removal |
| `CreateUser` | Auth | `mysql.users` insert |
| `AlterUser` | Auth | `mysql.users` update |
| `DropUser` | Auth | `mysql.users` + `mysql.grants` delete |
| `Grant` | Auth | `mysql.grants` insert |
| `Revoke` | Auth | `mysql.grants` delete |
| `SetPassword` | Auth | `mysql.users` update |
| `ShowGrants` | Auth | `mysql.grants` query |

**Expression Eval** (`exec_expr.rs`, `eval.rs`): Plans are compiled once into thin `ExecExpr` trees (`CompiledPlan`), pre-building 3-tier `PreparedInSet` structures (`Single` / `SortedArray <= 32` / `HashSet > 32` with memory cap), compiling constant `REGEXP` patterns once, and reading `?` parameters directly from `&[Datum]` without cloning plans on prepared-statement execution. Iterative `AND`/`OR` short-circuiting prevents stack overflow on wide predicates.

**Expressions that wait**: evaluation is synchronous except for expressions
that may wait (`ExecExpr::contains_awaiting`): a correlated subquery, a call
of `SLEEP` / `GET_LOCK`, or a stored function call (`ExecExpr::StoredFunction`).
When the executor tree is built (`ExecutorEngine::build_compiled[_async]`),
uncorrelated subqueries are run once and replaced by their results,
correlated subqueries and stored function calls are bound to a `StatementEnv`
(the statement's engine: storage, catalog, temporary tables, transaction
context, variables, `StoredFunctionHost`, and parameters) as
`ExecExpr::Correlated` / `ExecExpr::StoredFunction`, and the root of every
expression that may wait is marked `ExecExpr::Awaits`. Operators evaluate with
the `eval!` macro, which checks only the root: unmarked expressions take the
synchronous `evaluate` as a plain call (an `async fn` wrapper cost 3.5% CPU
on scans), marked ones the boxed `evaluate_awaiting`, which mirrors `evaluate`
node for node (as lazily) and awaits only the parts that wait. A correlated
subquery runs inline on the statement's task for each row; `SLEEP` awaits
`cancel::sleep`, `GET_LOCK` awaits the metadata lock table
(`executor/user_lock.rs`), and `ExecExpr::StoredFunction` awaits
`StoredFunctionHost::call_stored_function` (backed by `EngineTriggerHost` and
the shared typed `RoutineStmt` compound-program runner used by stored
procedures, stored functions, and compound triggers).
`SET @a = expr, ...` runs as the query `SELECT @a := expr, ...`, its result
set reported as an OK (`QueryEngine::rows_as_ok`).

**Accumulators**: Count, Sum, Avg, Min, Max

### `io/`

The block I/O layer. RooDB does its own file I/O instead of relying on the
kernel page cache: files are opened for direct I/O and every request goes
through one `IoEngine` created at startup.

**Architecture**:
```
        LSM (SSTables, compaction)            tasks on any thread
                    │  File::read_at / write_at / sync_data (+ Urgency)
           ┌────────▼────────┐
           │    IoEngine     │   backend chosen at startup (--io-backend)
           └───┬─────────┬───┘
     ┌─────────▼───┐ ┌───▼──────────┐
     │ uring       │ │ posix        │
     │ reactors    │ │ worker pool  │
     └─────────────┘ └──────────────┘
```

**Files**:
- `engine.rs` - `IoEngine`, `File`, `OpenOptions`, `Urgency`, `IoStats`
- `uring.rs` - io_uring backend (Linux)
- `posix.rs` - worker-pool backend (all platforms)
- `aligned_buffer.rs` - page-aligned buffers

**Backends**:

| Backend | Where | How |
|---------|-------|-----|
| `uring` | Linux, default | A few reactor threads, each owning one ring. Requests from all tasks are queued to a reactor, which submits everything pending with one system call. Files are registered in the ring; a write and its sync are linked into one request. `O_DIRECT`. |
| `posix` | Everywhere; fallback when io_uring is unavailable | Worker threads doing positional reads and writes. `O_DIRECT` on Linux, `F_NOCACHE` on macOS, buffered on Windows. |

`--io-backend auto` (the default) uses `uring` when the kernel will create a
ring and otherwise falls back to `posix` with a warning.

**Requests**:
- Buffers are passed by value and handed back on completion. A submitted
  request keeps its buffer and file alive until the kernel is finished, even if
  the caller stops waiting.
- Reads fill the buffer unless the file ends first; writes are complete or an
  error. Write lengths are rounded up to a page and zero padded.
- Offsets and lengths are multiples of 4 KiB.

**Urgency**:
```rust
pub enum Urgency {
    Critical,    // a commit is waiting: Raft log and vote
    Foreground,  // a client query is waiting
    Background,  // flush, compaction
}
```
More urgent requests are submitted first. Background requests are capped per
reactor so they cannot fill a ring.

### `init/`

Initialization module (`roodb_init` binary). Run before first server startup.

- Creates no databases: a new server has `mysql` and `information_schema` only
- Creates root user with SHA1(SHA1(password)) hash in `mysql.users`
- Grants ALL PRIVILEGES on `*.*` with GRANT OPTION in `mysql.grants`
- Writes schema version marker to storage
- Direct storage writes (bypasses Raft — pre-cluster bootstrap)
- Password via env: `ROODB_ROOT_PASSWORD` (direct) or `ROODB_ROOT_PASSWORD_FILE` (Docker secrets)
- `tls_files.rs` (`--generate-tls`): rcgen makes a CA (its key kept only in memory) and a server certificate it signs (ECDSA P-256, 10 years, serverAuth and clientAuth, so the same certificate serves Raft mTLS), written with `create_new`, the key first and mode 600 on Unix; a partial set already on disk is refused, and a failed write removes what that run wrote

### `planner/`

Query planning and optimization.

**Logical Plan** (`logical/mod.rs`):
```rust
pub enum LogicalPlan {
    Scan { table, columns, filter, scan_lock, .. },
    Filter { input, predicate },
    Project { input, expressions },
    Join { left, right, join_type, condition },
    Aggregate { input, group_by, aggregates },
    Window { input, window_funcs },
    Union { left, right, all },
    RecursiveCte { cte_name, anchor, recursive, union_all, columns },
    CteWorkTable { cte_name, columns },
    DerivedTable { input, alias },
    Sort { input, order_by },
    Limit { input, limit, offset },
    Distinct { input },
    Insert, Update, Delete, MultiUpdate, MultiDelete,
    CreateTable, DropTable, CreateIndex, DropIndex,
}
```

**Build Order** (SELECT):
1. FROM → `Scan` / `DerivedTable`
2. JOIN → nested `Join` nodes
3. WHERE → `Filter`
4. GROUP BY → `Aggregate`
5. HAVING → `Filter` (post-aggregate)
6. WINDOW → `Window` (over post-aggregate or scan output)
7. ORDER BY → `Sort` (before `Project` for non-aggregate queries)
8. LIMIT → `Limit` (pushed below `Project` when `!DISTINCT` so projections are not evaluated past `LIMIT` / `OFFSET`)
9. SELECT → `Project`
10. DISTINCT → `Distinct` (with post-distinct `LIMIT` when `DISTINCT` is set)

**Optimizer Rules**:
- `PredicateNormalize`: Iterative, stack-safe canonicalization (flattening and balanced-tree rebuild, `OR`-to-`IN` folding, `IN` intersection, bound tightening, and contradiction detection to `FALSE`) with purity and error-safety guards
- `PredicatePushdown`: Push filters toward scans, merge into scan filter (recursing into `Union`, `DerivedTable`, `Window`, `InsertSelect`, `CreateTableAs`)
- `FilterMerge`: Combine consecutive filters with AND

**Physical Plan** (`physical.rs`, `key_span.rs`): Multi-part `KeySpan` / `RangeSet` algebra with proof-based residual elimination and top-down `required_cols` projection pruning:
- Proven-FALSE predicate → `Empty`
- `Scan` with single PK equality → `PointGet` (with optional `remaining_filter`)
- `Scan` with sparse PK `IN` / `OR` set → `MultiGet` (dense contiguous sets merge into `RangeScan`)
- `Scan` with single PK range → `RangeScan`
- `Scan` with multiple disjoint PK ranges → `MultiRange`
- `Scan` (otherwise) → `TableScan`
- `Update` / `Delete` with PK equality or `IN` set → single-key `PointGet` or sorted-lock `MultiGet` DML fast path
- `Join` with equi-keys → `HashJoin` (extracted via `extract_equi_keys()`)
- `Join` (fallback) → `NestedLoopJoin`
- `Aggregate` → `HashAggregate`
- `Distinct` → `HashDistinct`

**Cost Model** (`cost.rs`): Estimates operator costs for plan selection.

**EXPLAIN** (`explain.rs`): Query plan visualization.

### `protocol/`

MySQL-compatible wire protocol (branded as RooDB, version `8.0.0-RooDB`).

**Connection Lifecycle**:
1. TCP accept
2. Send `HandshakeV10` (plaintext) with scramble + `CLIENT_SSL` capability
3. Receive `SslRequest` from client
4. TLS upgrade via `acceptor.accept()`
5. Receive `HandshakeResponse41` (over TLS)
6. Verify credentials (`mysql_native_password`)
7. Command loop: read packet → parse → dispatch → respond

**Packet Format**:
```
| Length (3B LE) | Seq (1B) | Payload (up to 16MB-1) |
```

**Commands**:
- `COM_QUERY` (0x03): Execute SQL
- `COM_QUIT` (0x01): Disconnect
- `COM_PING` (0x0e): Health check
- `COM_INIT_DB` (0x02): USE database
- `COM_RESET_CONNECTION` (0x1f): Reset session
- `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` / `COM_STMT_CLOSE`: Prepared statements
- `COM_PROCESS_KILL` (0x0c): `KILL CONNECTION id`

**Interruption**: each connection has an `Interrupt`
(`executor/cancel.rs`): reasons raised by the client's cancel (TDS
attention), by `KILL QUERY` / `KILL CONNECTION` from any session (through
the registry of open connections, `server/connections.rs`, keyed by the
connection ID both protocols share), and by the client going away. Both
protocols read requests on a task of their own, so a disconnect is seen
while a statement runs. The engine checks the interrupt between result
rows; `SLEEP` is a timer raced against the interrupt, reached through a
task-local set for the connection (`cancel::scope`, `cancel::sleep`), and
so is every wait for a row or metadata lock (`cancel::interrupted`, raced
in `LockManager::acquire` and `MetadataLocks::acquire`: an interrupted
request leaves the queue, letting through those behind it, and fails with
error 1317); a
killed connection's idle loop wakes on it and closes without sending the
statement's result.

**Process list**: each entry of the registry also holds the connection's
`Activity` (user, `ip:port` host, database, command, stage, statement text,
since when), which its `QueryEngine` updates as requests begin
(`handle_statement`, `execute_prepared`) and end (`end_of_statement`). A
wait records what it waits for in the connection's `Interrupt`
(`cancel::waiting`, a guard: metadata locks, user-level locks, `SLEEP`), and that shows as
the State in its place. `SHOW [FULL] PROCESSLIST` reads the registry
directly; `information_schema.PROCESSLIST` through the executor, which an
`ExecutorEngine` gets as a `ProcessList` (the registry, the viewer's
`AccountId`, and whether `PROCESS` or `SUPER` is held).

**Additional Files**:
- `prepared.rs` — Prepared statement lifecycle (prepare, execute, close)
- `metrics.rs` — Protocol-level metrics (packets, bytes, errors)
- `starttls.rs` — TLS upgrade handshake
- `types.rs` — Wire type encoding/decoding

**Result Encoding**:
1. Column count packet
2. Column definition packets
3. EOF packet (unless `CLIENT_DEPRECATE_EOF`)
4. Text row packets
5. Final EOF/OK packet

### `raft/`

Distributed consensus and replication via OpenRaft.

**Architecture**:
- SQL writes → RowChanges → Raft propose → Consensus → Apply to LSM
- Raft log IS the WAL (no separate WAL module)
- DDL = DML on system tables (replicated same path)

**Types** (`types.rs`):
```rust
pub type NodeId = u64;

pub enum Command {
    DataChange(ChangeSet),  // Row-level changes from SQL DML/DDL
    Noop,                    // Leader election
}

pub struct ChangeSet {
    pub changes: Vec<RowChange>,  // no transaction ID: rows carry none
}

pub struct RowChange {
    pub table: String,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,  // None = DELETE
    pub op: ChangeOp,            // Insert, Update, Delete
}
```

**RaftNode** (`node.rs`):
- `new()`: Create with optional storage engine integration
- `propose_changes()`: Submit SQL changes for replication
- `bootstrap_single_node()`: Auto-elect as leader
- `bootstrap_cluster()`: Initialize with member list
- `start_rpc_server()`: Handle AppendEntries, RequestVote, InstallSnapshot
- `is_leader()`: Check if this node can accept writes

**Storage**:
- `LogStore` (`log_store.rs`): the Raft log on disk, and the server's write-ahead log. Preallocated segment files under `raft/`, written with direct I/O. Log entries, the vote, truncations, the purge point and the commit point are checksummed records sealed inside page-aligned `RBLK` blocks so previously synced 4 KiB pages are never overwritten.
  - One writer task seals queued data up to `max_batch_bytes` (8 MiB default, always taking at least one oversized entry) into one page-aligned block with a single write and then completes the waiting appends: commits that arrive together share a write and, under the default `--durability fsync`, the flush too. Data appends pass through a byte-bounded admission semaphore (`queue_budget_bytes`, 32 MiB default) and a pending-proposal byte budget (64 MiB default) while consensus control traffic (votes, truncations, purges, leadership barriers) bypasses those caps. Cached WAL entries are stored as `Arc<Entry>` so log readers clone references outside the state mutex.
  - Recovery and read-only migration share a streaming bounded-window scanner (1 MiB read-ahead window) that verifies block and record checksums incrementally while keeping decoded entries within `cache_bytes`; uncached entries are decoded on demand with coalesced same-segment reads (up to 2 MiB). A torn final write at the frontier of the newest segment is zeroed cleanly in bounded chunks; interior corruption followed by later valid sealed blocks fails closed and preserves the segment untouched for operator inspection.
  - A spare segment is kept ready and purged segments are recycled. Directory sync errors propagate in `fsync` mode on platforms supporting directory fsync.
- `LsmRaftStorage` (`lsm_storage.rs`): the state machine. Applies committed entries to the LSM, rebuilds the catalog on apply, and keeps its own position (last applied, membership) in the LSM. Validation prefetches all point-lookup keys for a changeset in one `multi_get_versioned` batch (sharing that working set across expectations, OCC, duplicate checks, table-record validation, stats deltas, and auto-increment counters), and `apply` completes each entry's responder immediately after its atomic storage batch and in-memory caches are published.

- Cluster membership & retention: every node has an ID, kept in `NODE_ID` in its data directory. The first node is 1; a node started with `--join` asks a member to admit it (`JoinRequest` on the Raft port), the leader allocates the next ID through the log (`Command::AllocNodeId`), adds the node as a learner and promotes it when it has caught up. Peer addresses are part of the replicated membership; any member restarting with a new `--advertise-host` or `--raft-port` updates its recorded address via `UpdateAddress` (or locally via `ChangeMembers::SetNodes` when leading), and `membership_addr_sync_task` updates live peer address tables so existing replication/heartbeat connections switch immediately. Checkpoint triggering, replication-history retention, and hard disk protection are separated: checkpoints trigger by uncheckpointed bytes (`--log-budget-mb`), periodic interval (60 s), or hard disk cap; standalone nodes purge up to each checkpoint, while clustered nodes retain replication history by byte budget (`max(log_budget, 2 * segment_bytes)`) so large entries purge by bytes rather than entry count and lagging followers catch up via snapshot once old history is purged; if WAL disk usage exceeds the hard cap (4x budget) and reclamation cannot free space, data proposals are rejected by admission control while consensus control traffic continues.
- Snapshots: a snapshot's position is what has been flushed, and its contents are a view of the table files at that moment (`StorageEngine::snapshot_view`), which costs nothing to take; a checkpoint is therefore a flush on a cluster node as on a single one. Only when another node needs the contents are they read, a chunk at a time, and streamed to it (`RaftNetworkConnection::send_snapshot`). Each row travels with the sequence it was written at (`SeqKeyValue`), and the receiver stores it at that sequence, so a row's version - which changesets are checked against - is the same on every node, however it got there. The receiver writes them straight into table files of their own (`StorageEngine::ingest`, the replacement as a whole at the snapshot's log index; an entry above it is refused, `StorageError::SequenceAhead`) and switches to them with one manifest change (`Inner::replace_all`), so it holds the old state or the new, never a mixture; snapshots of the engine from before are fenced off everything. If the manifest cannot be saved, the old manifest and the old memtables come back together (under the manifest lock) and the visible sequence is not raised, so the same snapshot can be installed again; the visible sequence is raised only once the new manifest is on disk. The contents are the sender's whole keyspace, the state machine's own records included.
- RPC: each peer has separate OpenRaft heartbeat and replication `RaftNetworkConnection` handles over persistent mTLS streams; a closed connection or address change reconnects automatically. Heartbeats and empty commit probes run on the fast tight-deadline path without background tasks. Data replication uses custom pipelined `RaftNetworkV2::stream_append`: multi-entry batches are split to 2 MiB (`MAX_REPL_BATCH_BYTES`) while single oversized transactions stay atomic up to `--max-tx-mb`, frames write in 64 KiB progress-checked chunks, in-flight bytes per peer are bounded to 16 MiB (`MAX_REPL_INFLIGHT_BYTES`), and reply deadlines adapt per peer using RFC 6298 SRTT/RTTVAR plus observed throughput. A snapshot travels on a dedicated connection. Incoming RPC frames enforce a hard size cap derived from `--max-tx-mb` before allocating. Every request carries expected target `NodeId` (`0` for discovery calls) and every reply carries answering `NodeId` and status.
- Roles: the leader is the primary; every other node is a read-only secondary. A single leadership coordinator per `RaftNode` publishes `LeadershipState` (`Secondary`, `BecomingPrimary`, `Primary`, `SteppingDown`), committing one `Command::Noop` barrier and advancing/reserving row IDs once per term before announcing write readiness. Subscribers (`RaftNode::watch_leadership`, including transaction management and DDL job recovery) consume the published role: a node that stops leading rolls back open transactions (`TransactionManager::abort_all`) and disconnects sessions holding table or user-level locks. Sessions refuse writes, DDL and locking reads with error 1290 unless the node leads.
- `Command::Seed`: the first entry of a new cluster's log carries what `roodb_init` wrote to storage before there was a log, so that the log accounts for everything in storage and a joining node receives it.

**Read Path**: Direct to local LSM (no Raft)
**Write Path**: SQL → Collect RowChanges → Raft propose → Apply to LSM

### `server/`

TCP server and connection management.

**RooDbServer** (`listener.rs`): the client address, the TLS acceptors for both protocols, the optional TDS address, the number of connection threads, and the `ServerContext` every connection shares.

- `bind()` binds the client listener (and the TDS listener, if enabled) and starts the connection threads, returning a `BoundServer`; once it returns, nothing that can fail in starting to serve is left.
- `BoundServer::serve_until(shutdown)` follows leadership (rolling transactions back when the node stops leading), then accepts on both listeners and hands each connection to a connection thread (`ConnectionThreads::serve`), which runs `handle_connection(...)` or `tds::connection::serve(...)`. When `shutdown` completes it returns; dropping the threads closes the connections still open.

**`handle_connection()`** (`handler.rs`):
1. STARTTLS handshake (plaintext → TLS)
2. Create `RooDbConnection`
3. Complete authentication
4. Enter command loop

**Session storage** (`temp_store.rs`): `SessionStorage` wraps the shared storage engine for one session. Keys of the session's temporary tables are served from an in-memory map (at most 256 MiB per session); every other key goes to the shared engine. The map is dropped when the session ends.

**Start-up and shutdown** (`startup.rs`): `run(settings, stop, status)` runs a whole server: it loads the certificates, opens storage, works out the node's identity, opens the log, starts Raft, binds the listeners (`RooDbServer::bind`), serves until `stop` completes or the node is removed from its cluster, then stops accepting, closes the sessions, shuts Raft down (closing the log), and flushes and closes storage. It reports `Lifecycle::Starting`, `Ready` (every listener bound, the node in its cluster), `Stopping` and `Stopped` (storage closed) to `status`, in that order. A start that fails part way shuts down what it started and returns a `RunError` whose kind (configuration, not initialised, TLS, storage, network, cluster) gives the exit code. `main.rs` passes SIGTERM and SIGINT (on Windows: Ctrl-C, Ctrl-Break, console close, system shutdown) as `stop` and logs the states; a second signal while stopping exits at once.

**Session** (`session.rs`):
- `current_txn`: Active transaction ID (None = autocommit)
- `autocommit`: Default true
- `isolation_level`: Default RepeatableRead
- `writes`: the write set (uncommitted changes), shared with its statements' executors
- Transaction control: BEGIN, COMMIT, ROLLBACK, SET AUTOCOMMIT

### `service.rs` (Windows only)

`roodb --service --config FILE`, as the installed service runs it. `service::run` hands the command line's settings to `service_main` (through a `OnceLock`) and starts the service control dispatcher. `service_main` registers a control handler that forwards Stop and Pre-shutdown to the server's stop request (a `Notify`), resolves the settings and starts the log, builds a Tokio runtime and runs `startup::run` on it. The lifecycle sink becomes service states: StartPending, Running (which alone accepts Stop and Pre-shutdown), StopPending and, after `run` returns and storage is closed, Stopped. A thread raises the checkpoint every 2 s while a start or stop is pending (wait hint 10 s), so a long log replay is not taken for a hang. A failed start ends Stopped with the `RunErrorKind` exit code as a service-specific exit code (2 also for a bad config file or log); the service control manager records it in the System event log (event 7024). Before reading the config, the service checks that only administrators could have written it (`check_config_trust`), and otherwise ends Stopped with exit code 8: any user may create folders in `%ProgramData%`, so a `RooDB` folder made there before the first install, or a junction made there, could hold anyone's config, certificates or database, which the installer keeps. The directory holding the config, opened without following a reparse point (`FILE_FLAG_OPEN_REPARSE_POINT`), must not be one, must be owned by SYSTEM, Administrators or TrustedInstaller, and its DACL (`GetSecurityInfo` on that handle; inheritable entries count, since they give rights over what is made inside later; unknown allowing ACE types count against) must grant write, add, delete, `WRITE_DAC` or `WRITE_OWNER` to nobody else but the service; the config file must be no reparse point and writable by nobody else (its owner may be any administrator who saved it). Then only administrators can have put anything in the directory, its subdirectories included. The installer does the same before it creates or re-permissions anything (`packaging/windows/check-state-dir.ps1`, run as SYSTEM, base64-encoded into the MSI so Windows Installer's formatted strings leave it alone): to leave no window between a check and the creation, the script itself creates the folder if absent, with its protected ACL from the first moment, then checks whatever is there, so a folder or junction someone slipped in first is refused. A panic is not caught: the process ends without a Stopped state, which counts as a crash.

### `sql/`

SQL parsing and semantic analysis.

**Parser** (`parser.rs`):
- Wraps `sqlparser` crate with `MySqlDialect`
- `parse_one()`: Single statement only
- Converts to internal AST types

**AST** (`ast.rs`):
- `Statement`: CreateTable, Insert, Select, Update, Delete, etc.
- `Expr`: Column, Literal, BinaryOp, UnaryOp, Function, IsNull, InList, Between
- `ResolvedExpr`: Expression with type information attached
- `ResolvedColumn`: Column with table name, index, data type, nullability

**Resolver** (`resolver.rs`):
- Validates table/column existence against Catalog
- Resolves column indices
- Builds `ResolvedStatement`

**TypeChecker** (`type_checker.rs`):
- Validates expression types
- Infers result types for operations

**Transaction statements** (`txn_stmt.rs`):
- A small grammar over its own tokens for MySQL's transaction statements
  (`BEGIN [WORK]`, `START TRANSACTION` modes, `COMMIT` / `ROLLBACK`
  `[WORK] [AND [NO] CHAIN] [[NO] RELEASE]`, savepoints (kept in
  `Session::savepoints` as marks in the write set, each with the trigger
  depth it was set at; `ROLLBACK TO` truncates the write set to its mark),
  `SET [GLOBAL |
  SESSION | LOCAL] TRANSACTION`), whose details the general parser drops
- `parse()` → `TxnStmt`, or `None` for any other statement; the engine
  runs the result (`QueryEngine::run_txn_stmt`) for client text, prepared
  statements and procedure bodies alike
- `parse_set_variables()`: a `SET` of the transaction variables only
  (`autocommit`, `transaction_isolation`, `transaction_read_only`,
  `completion_type`), each with its scope (`GLOBAL`, `SESSION`, or the
  next transaction for `SET @@transaction_isolation`); the engine checks
  every value before setting any (`QueryEngine::set_variables`). The
  GLOBAL values live in `TransactionManager::defaults` (`SessionDefaults`)
  and are what a session starts with, at login and reset

**Privileges and ACL** (`privileges.rs`, `acl_stmt.rs`, `server/query/engine/acl.rs`):
- Typed `StaticPrivs` / `DynamicPrivs` bitmasks (`u64`) across global (`*.*`), database (`db.*`), table (`db.tbl`), and routine (`PROCEDURE`/`FUNCTION db.name`) scopes
- Raft-synced `AclStore`: lock-free `AtomicU64` generation counter (Shared L1 state across cores on the hot path) + `RwLock<Arc<AclSnapshot>>` touched only on login, role changes, or auth DDL / `FLUSH PRIVILEGES` commits; per-session cached `EffectivePrivileges` gives instant cluster-wide revocation with zero locks on normal queries
- Unforgeable zero-sized `Authorized` proof token required at compile time before MDL acquisition and execution across all planned and unplanned paths (zero hardcoded `root` bypasses)
- Full MySQL 8.0 account & role lifecycle (`CREATE`/`ALTER`/`DROP`/`RENAME USER`, `SET PASSWORD`, `CREATE`/`DROP ROLE`, transitive cycle-safe role grants, `SET DEFAULT ROLE`, `SET ROLE`, `SHOW GRANTS [USING]`, `SHOW PRIVILEGES`), `HostPattern` specificity ranking, `DEFINER`/`INVOKER` security for views/routines/triggers, `SHOW`/`INFORMATION_SCHEMA` visibility filtering, and refusal of direct writes to built-in `mysql.*` system tables (error 3554)

### `storage/`

LSM-Tree storage engine.

**Architecture**:
```
┌─────────────┐
│  Memtable   │  Active (SkipMap, dynamic flush threshold)
├─────────────┤
│  Immutable  │  Pending flush
├─────────────┤
│    L0      │  Unsorted SSTables
├─────────────┤
│    L1+     │  Sorted, non-overlapping
└─────────────┘
```

**Versions**: every stored entry is one version of its key, tagged with a 64-bit sequence: the key, the sequence, and a value or a tombstone. Entries are ordered by key, and for one key newest (highest sequence) first. A write at the sequence a version already has replaces it; of versions with equal sequences in different memtables or tables, the newer source's wins.

**Sequences**: `write_batch_at(seq, batch)` stores a batch at `seq`, which may not be below the engine's visible sequence (`StorageError::SequenceBehind`); `write_batch`, `put` and `delete` store at the visible sequence itself, replacing what is there. A write takes its sequence, is applied to the memtable and published as the visible sequence under one short mutex (`write_order`), so writes are published in sequence order and a read at the visible sequence sees each batch whole. Reads of the engine see everything written; `snapshot()` gives a `Snapshot`, the same reads (`StorageRead`) as of the visible sequence, which stay as they are however the engine changes: each source drops the versions above its sequence and the merge keeps each key's newest of the rest. A neighbour search (`next_key` / `prev_key`) steps over keys with nothing visible at the sequence. `get_versioned` / `multi_get_versioned` give each live value with the sequence it was written at (a temporary row's is 0: it has one version). On open the visible sequence is the highest any table holds (each table's footer records its own). Raft's apply writes each entry's batch at the entry's log index, so the visible sequence is the last applied index and a sequence names the same state on every node; a snapshot install writes the incoming contents at the snapshot's index (Raft installs only a snapshot past what the node has committed, so past every sequence written there). Writes outside Raft (bootstrap rows, a single node's local `TRUNCATE` without Raft) use `write_batch`/`put` at the visible sequence, which a snapshot at that sequence does see.

**Snapshot registry** (`lsm/registry.rs`): a snapshot registers its sequence for as long as it, a clone of it, or a scan opened through it lives (`Pin`, counted per sequence in 32 lock stripes). The *horizon* is the oldest sequence registered, or the visible sequence if none is. Flush and compaction work it out when they start and keep every version above it, and of the rest each key's newest - the version a read at the horizon sees (`VersionGc`). Flush keeps tombstones; compaction drops one that is a key's newest at or below the horizon when no deeper table overlaps the output. A snapshot registering just as a horizon is worked out could be missed, so a horizon, once worked out, is published as a floor that only grows, and the registrations are looked at again; a snapshot that finds the floor above the sequence it registered starts again at the visible sequence. With `SeqCst` on both sides, either the second look sees the snapshot or the snapshot sees the floor. A snapshot held open keeps every version written since, as InnoDB's history list does; nothing cuts it short. `StorageEngine::status` reports the open snapshots and how many sequences of history the oldest holds back (`Roodb_snapshots`, `Roodb_history_length` in `SHOW STATUS`), with the tombstones in tables and the compactions run for them (`Roodb_tombstones`, `Roodb_tombstone_compactions`).

**Fences**: forgetting a range (and replacing everything, `Ingest::commit`) is not versioned: the keys' old versions go at once. A snapshot older than that would find the keys empty instead of as they were, so the change first puts up a fence, the range and the sequence of the change (a replacement takes the next sequence and fences the whole key space); a snapshot read below a fence's sequence that touches its range fails with `StorageError::SnapshotInvalidated` (a scan checks after every chunk). Reads check after reading, so a read that saw the change finds its fence. Reads elsewhere, and newer snapshots, are not affected. Fences live in memory only (no snapshot outlives a restart) and go once the horizon reaches them.

**Memtable** (`lsm/memtable.rs`):
- `parking_lot::RwLock<BTreeMap<key, versions>>`: a key's newest version inline, older ones newest first beside it; a batch is applied under the write lock, so readers see all of it or none
- A write that gives a key a new newest version lets go of that key's versions no snapshot reads: at or below the last horizon worked out, all but the newest (`SnapshotRegistry::settled`, the newest horizon returned, which every snapshot alive then or since is at or above). A write that leaves a key with 8 versions or more works the horizon out afresh, at most once per 8 sequences, so a key written over and over keeps a few versions while no snapshot is older, and every version since the oldest snapshot while one is
- Flush threshold: `total_cache_bytes / 2` (default 128MB budget → 64MB threshold)
- Atomic size tracking

**Writes**: `put`, `delete` and `write_batch` write to the active memtable under a shared lock held for the whole batch; freezing a memtable takes the lock exclusively. A frozen memtable, and therefore every table on disk, holds whole batches only. A batch is a list of `WriteOp`s (`Put`, `Delete`, `ForgetRange`) that take effect in the order listed. Keys are limited to 65,535 bytes and values to 1 GiB, checked before any of a batch is applied.

**Background work**: one task writes frozen memtables out (oldest first) and then compacts. The compaction task also clears away what forgotten ranges leave behind. Writers pause when four frozen memtables are waiting.

**SSTable** (`lsm/sstable.rs`), format 4. Every region is a whole number of 4 KiB pages:
```
| Data block 0   |  one page, or more for an oversized entry
| Data block 1   |
| ...            |
| Index          |  per block: offset, length, first sequence, first key; then the last key; CRC32
| Bloom filter   |
| Footer (4KB)   |  index and bloom location, counts, highest sequence, CRC32, magic "LSMT", version
```

**Block Format** (`lsm/block.rs`):
```
| Block Len (4B) | Num Entries (4B) | Entry... | Padding | CRC32 (4B) |
Entry: | Key Len (2B) | Val Len (4B) | Sequence (8B) | Key | Value |
```
- Tombstone: `Val Len = 0xFFFFFFFF`
- A block is one page unless a single entry needs more; the index records each block's length.
- A key's versions may run on from one block into the next. A lookup finds its block by key and sequence together (the index's first key and first sequence); a block that ends before the version asked for hands over to the next one, which then starts with it. The bloom filter holds each key once.
- A chunk of a scan (`scan_chunk`, `scan_chunk_reverse`) ends between keys, never between two versions of one key, so whichever version a read needs is in the chunk that has the key.

**Operations**:
- `get()`: Check memtable → immutables → SSTables (newest first)
- `put()`: Insert to memtable; a full memtable is frozen and handed to the background task
- `snapshot_view()`: the table files as they are at one moment, readable in chunks (live rows, each with its sequence) while the engine goes on changing; `ingest(seq)`: a complete replacement of the contents at sequence `seq`, each row at the sequence it comes with, written as table files and switched to atomically.
- `next_key()` / `prev_key()`: the nearest live key after or before a key, found by asking each memtable and table for its own nearest entry (one block read per table) instead of reading the range.
- `open_scan()` / `scan()`: Bounded streaming merge (`LsmScan`) pulling chunks of keys with per-SSTable bounded block lookahead (up to 1 MiB coalesced runs via `fetch_blocks`), re-capturing `ReadSources` per chunk so slow streaming scans never pin flushed memtables or retired SSTable handles.
- `multi_get()`: Single-snapshot batched lookup over sorted keys with per-SSTable bloom filtering and one coalesced `fetch_blocks` per SSTable.
- `open_multi_range_scan()`: Streams multiple sorted disjoint key ranges via `LsmMultiRangeScan`, releasing `ReadSources` between chunks.
- `write_batch()`: several writes as one unit, in order: all of a batch reaches disk or none of it. One of the writes can be `WriteOp::ForgetRange { start, end }`, which forgets every key in `[start, end)` for good; see Forgotten ranges below.
- `get_durable()`: like `get()` but from the tables and the manifest only, which is what a restart would find; writes still in memory, forgotten ranges among them, are not in it.

**Bloom Filters** (`lsm/bloom.rs`): Per-SSTable Bloom filters for accelerating point lookups, sized for the keys the table actually holds. Avoids reading SSTables that definitely don't contain a key.

**Block Cache** (`lsm/block_cache.rs`): LRU block cache with dynamic sizing, split into up to 16 shards with a lock each. Part of the unified memory budget (128MB default) shared with memtables. Starts at full budget, shrinks as memtable grows (minimum 4MB).

**Merge Iterator** (`lsm/merge_iter.rs`): Multi-way merge iterator for range scans across memtables and SSTables. Keeps one version per key: the highest sequence, and of equal sequences the newest source's.

**Memory Budget**: Unified 128MB default (`DEFAULT_TOTAL_CACHE_BYTES`) shared between block cache and memtables. Block cache dynamically rebalances as memtable pressure changes.

**Compaction** (`lsm/compaction.rs`):
- L0 trigger: 4 files
- Level size ratio: 10x
- L1 base: 10MB
- Deepest level: 6
- Process: pick a level over its limit → merge its files with the overlapping files one level down → write one or more bounded-size SSTables (splitting on user-key boundaries once an output table reaches `MAX_OUTPUT_TABLE_BYTES = 64 MiB` so all versions of a key remain in one SSTable) → atomically update manifest → delete inputs
- The merge reads its inputs and writes its output about 4 MiB at a time (`merged_chunk`, shared with the snapshot view), so a compaction's memory does not grow with its tables
- Every version above the snapshot horizon is kept; at or below it, each key's newest (see Snapshot registry)
- Tombstones are carried down and dropped only when at or below the horizon and no deeper table overlaps the output's key range
- What a forgotten range forgets of an input is left out of the output. When no level is over its limit, a table that may still hold such keys is compacted anyway: all of L0 into L1 if it is in L0, otherwise that table alone, rewritten in its own level (the last level included)
- Deletions: each table's manifest entry counts its versions, its tombstones and its highest sequence (`TableContents`, counted by the writer). When no level is over its limit and no table holds forgotten keys, a table with at least 1024 tombstones (`tombstone_compaction_trigger`) making up half or more of it, and wholly at or below the horizon (no snapshot reads under its tombstones), is compacted for that alone: all of L0 into L1 if it is in L0, otherwise the table merged into the next level, or rewritten in place on the last. Every such job drops tombstones or moves them a level down, so it ends; deletions do not pile up in front of the unique checks, gap searches and scans that step over them. A table a snapshot still reads under is picked once the horizon has passed it, at the next flush's check

**Manifest** (`lsm/manifest.rs`): JSON file recording the unified data-directory `format_version` (`DATA_FORMAT_VERSION`, mirrored in storage under `m:schema_version`), the per-file manifest layout `version` (`MANIFEST_VERSION = 4`), SSTable metadata per level, and forgotten ranges. Replaced atomically (temp file → fsync → rename → fsync directory). Both `LsmEngine::open` and `LogStore::open` perform read-only version pre-checks before creating `LOCK` or mutating any file so newer-format (and `--no-migrate` older-format) directories remain byte-for-byte untouched.

**Data-Directory Format Migration** (`storage/migration.rs`, `storage/schema_version.rs`):
- One unified `DATA_FORMAT_VERSION` (starting at `1`) covers every stored byte: file layouts, key encoding, row and row-header encoding, system-table rows, and Raft log records. Per-file versions (`MANIFEST_VERSION = 4`, `SSTABLE_VERSION = 4`, `LOG_FORMAT_VERSION = 1`) remain as single-file guards.
- Sequential `N -> N + 1` steps live in `MIGRATION_STEPS`, each paired with `OldFormatReaders` keeping format `N`'s SSTable and Raft log decoders separate from the current engine.
- Before transforming a step, committed unapplied Raft log entries are replayed via format `N`'s log reader into SSTables and flushed (`LsmEngine::open_for_migration_replay` + `LsmRaftStorage::apply_entries_for_migration`) while continuously holding the directory lock.
- Each step writes new SSTables beside the old ones (never overwriting old files in place), bumps `m:schema_version` when initialized, stages any log-format transition in `raft.next/`, and commits with a single atomic `MANIFEST` replacement (`MANIFEST.tmp` → fsync → rename → dir fsync). Retired `.sst` files and `raft.old/` are removed only after the switch; a crash at any boundary recovers cleanly on restart.
- `roodb` migrates automatically at startup (or refuses untouched when `--no-migrate` / `ROODB_NO_MIGRATE` / `no_migrate = true` is set); `roodb_init --migrate` runs the same migration offline without starting the server.

**Forgotten ranges** (`WriteOp::ForgetRange` in `StorageEngine::write_batch`): a key range `[start, end)` that the engine is told to forget, on the caller's promise that nothing is written there again. It is how a whole table's or index's rows can go without a delete marker per row. Raft changesets carry `ChangeSet.forget: Vec<Forget>` (`Forget::Table(TableId)`), validated at apply so a table's range is only forgotten when the same changeset drops or replaces its table record and writes nothing new under that ID. `DROP TABLE` and `DROP DATABASE` use `Forget::Table` so drop log entries are O(1) in row count and cover all indexes under `table_range(id)`. `TRUNCATE TABLE` likewise switches the table record to a fresh `TableId` (`ChangeOp::SwitchTable` / `CatalogOp::Switch`), forgets the old ID's range, and drops the old `AUTO_INCREMENT` counter in one Raft entry. Measured via `bench/drop_l0.py` (60 transient tables × 6,000 rows + 40,000 retained rows sharing L0 SSTables, 240 B pad): `DROP TABLE` avg 0.90 ms (p95 1.85 ms, max 2.28 ms) with retained point-select avg 0.08 ms (p95 0.08 ms).

Forgetting a range is a write of its batch, like the puts and deletes next to it, and obeys the same three rules. It is ordered: it forgets what was written to the range before it, the earlier writes of its own batch included, and nothing written after it (a later write to the range, even later in the same batch, is a new write and is read as usual; callers promise not to make one, but what happens is defined). It is visible when `write_batch` returns. And it is durable exactly when its batch is: with the flush that writes out the memtable holding the batch, never before and never after. That last rule is what the Raft state machine needs. Each log entry is one batch that also writes the position it was applied at, and after a crash the log is replayed from the position storage holds; so what is on disk must be the result of applying the log up to exactly that position. A range that reached disk ahead of its batch would have a replayed entry read rows as absent that were present the first time (a duplicate-key check, a version check), and the entry could be accepted or refused differently.
- *Memory*: the range goes to the active memtable, under the batch's lock. The memtable removes the entries it holds in the range, tombstones too, and keeps the range in a set of its own, in which ranges that overlap or touch are joined (`Memtable::forget_range`). Older frozen memtables are left as they are: each is flushed on its own, and what it holds was written before the range was forgotten.
- *Reads before the flush*: a range held by a memtable hides whatever lies below that memtable: older memtables and all tables. `get` stops at the first memtable that has the key or has forgotten it; `scan`, `next_key` and `prev_key` take from each source only what the memtables above it have not forgotten. The memtable's own entries are never hidden by its own ranges, since any it has there were written afterwards. `get_durable` and `snapshot_view` show what has been flushed, so until the flush they still show the range's keys, as they still show the old value of any key the batch overwrote.
- *Record*: the flush of the memtable adds its ranges to the manifest's `forgotten` list in the same replacement of the manifest that lists the memtable's table (or on their own, if the memtable held nothing else). Memtables are flushed oldest first, so by then everything written before the range is in listed tables. Each range gets the next number from `forgotten_seq`, a counter that never goes back, and the table gets the counter's value after its own memtable's ranges as its `filtered_seq`. The list is kept sorted and disjoint: a new range takes the place of listed ones where it overlaps them, and what is left of those on either side stays under its old number. Before the flush, nothing about the range is on disk: a crash leaves the directory as it was before the batch, at the earlier position, and the replay of the log applies the batch again. Applying a batch again on top of its own result (forgetting a range a second time) lists the range under a new number and changes nothing else.
- *Which tables a listed range applies to*: those with a `filtered_seq` below the range's number, and only those. Such a table was written (flushed, or picked for compaction) before the range was listed, so everything in it predates the range. A table numbered at or above the range holds nothing the range forgets: what the range forgot was left out when it was written, and any key of the range it does hold was written afterwards. This one comparison is what orders a listed range against all other writes, and what tells a table that was rewritten around a range (and still spans it) from one that has yet to be. Memtables are never subject to a listed range: whatever they hold was written after it.
- *Reads after the flush*: `get`, `get_durable`, `scan`, `next_key`, `prev_key` and snapshot views leave out what a listed range forgets of each table; `get` does not read a table the range applies to, and `next_key`/`prev_key` step over a range in one move per source. The check is a binary search of a list that is normally empty.
- *Flush and compaction*: a flush leaves nothing out (no listed range applies to a memtable). A compaction leaves out of its output what the ranges listed when it was picked forget of each input, and the output records the counter's value at that moment as its `filtered_seq`.
- *Space*: the compaction task (woken after a flush, and at startup if ranges are listed; `flush()` runs it before returning) takes tables that lie wholly inside a range that applies to them off the manifest and deletes their files, with no merge, then compacts the tables that may hold forgotten keys among others. Files are retired as compaction retires its inputs: unlisted durably first, then deleted; a file a snapshot view still holds open stays readable through that handle.
- *Retirement*: a range leaves the list once no listed table it applies to overlaps it. The compaction task checks this while holding the compaction lock, inside the change of the manifest that retires the ranges, so that a range listed by a flush at the last moment is judged against the tables as they are then. Memtables and flushes in progress do not matter: all that a range forgets is in listed tables from the moment the range is listed, and what a later flush lists was written after it. After that nothing is left for the range to hide, and the list stays short.
- *Snapshots*: a view shows what the ranges listed when it was taken left of the tables it holds. A view taken before a range was listed - before the range was forgotten, or before that was flushed - is unaffected: it goes on showing all of the range's keys from the files it holds. `ingest()` clears the list, and the memtables with the ranges they hold, when it commits: the incoming contents were produced by a view that had already left out what was forgotten and flushed before it, and anything forgotten after the view's position is forgotten again when the log is replayed from there. Ingested tables get `filtered_seq` 0. (`filtered_seq` counts ranges listed in the manifest; it is not a write sequence.)
- *Crash safety*: every state a crash can leave is one the engine starts from. Table written, manifest not replaced: the file is unlisted and startup deletes it; the range and the rest of its batch are not on disk. Manifest replaced: the range and its batch are durable together, and startup wakes the compaction task to carry on. Tables unlisted, files not yet deleted: startup deletes them.

**Crash safety**: a table is written and synced, then listed in the manifest, and only then is its source (a memtable, or the tables a compaction replaced) released. At startup, table files the manifest does not list are deleted, and a listed table that is missing or fails its checksums stops startup.

### `tls.rs`

TLS configuration (mandatory, no plaintext).

**TlsConfig**:
- `server_config`: rustls `ServerConfig` (no client auth)
- `client_config`: rustls `ClientConfig` (for Raft RPC)

**Loading**:
- `from_files()`: Async file read
- `from_pem()`: Parse cert chain + private key via `rustls_pemfile`

**Self-Signed Support**: Adds server cert as trusted root for client config

### `txn/`

MVCC transaction management.

**Transaction** (`transaction.rs`):
```rust
pub struct Transaction {
    pub txn_id: u64,
    pub state: TransactionState,  // Active, Committed, Aborted
    pub isolation_level: IsolationLevel,
    pub read_view: Option<ReadView>,
    pub is_read_only: bool,
}
```

**Isolation Levels**:
- `ReadUncommitted`: a plain read takes no snapshot and reads the latest committed rows, with every other session's write set over them and its own over those (`TransactionContext::reading_uncommitted`; the write sets come from `Connections::uncommitted_except`, each session's registered with its connection). DML and locking reads are as under `ReadCommitted` (`TransactionContext::current` drops the others). A commit drains its write set before its proposal is applied, so for a moment a reader may find a row in neither place and read it as committed before: never a value that did not exist
- `ReadCommitted`: Fresh snapshot per statement
- `RepeatableRead`: the default level. The transaction's first plain read of a table takes a snapshot (`Session::txn_view`, with the catalog version read just before it), after the statement's metadata locks are held, and every later plain read of the transaction goes through it (`QueryEngine::consistent_read`); `START TRANSACTION WITH CONSISTENT SNAPSHOT` takes it at once. DML and locking reads read the latest rows and take none. If the catalog has moved since, each table the read uses is checked: its record in `system.tables` as the snapshot holds it must be the catalog's (same ID and version: every schema change stores the next version) or store its rows as the catalog's does (`TableDef::stores_rows_as`: a change of names, defaults, constraints or index visibility only), or the read fails with 1412 (`SqlError::TableDefinitionChanged`). Plans that show the catalog (`PhysicalPlan::reads_catalog`: `SHOW CREATE TABLE`, `SHOW INDEX`, `CHECK`, `ANALYZE`, `EXPLAIN`) are not checked; a table with no record (system tables) is exempt. The snapshot is dropped when the transaction ends (`Session::end_transaction`)
- `Serializable`: in a transaction, a statement that only reads (`begin_statement` with `writes` false and no `FOR` clause of its own) reads `FOR SHARE` (`QueryEngine::serializable_lock`): every table it reads, rows and gaps, locked as a locking read locks them. Outside a transaction it reads as under `RepeatableRead`. A secondary takes no locks: there `keeps_snapshot` holds, and the transaction reads one snapshot
- `LOCK TABLES ... READ` on a secondary: the snapshot is taken at `LOCK TABLES` (`LockedTables::view`) and every plain read goes through it, at any level and outside transactions, until the locks end; `consistent_read` checks it as it checks a transaction's.

**Row locks** (`lock.rs`): `LockManager` holds the locks transactions take on rows: shared/exclusive record locks, gap locks, insert intentions, with FIFO granting, deadlock detection and wait timeouts. It lives in the `TransactionManager`, which releases a transaction's locks when it ends. `UPDATE`, `DELETE` and `INSERT` lock the rows they touch and then read them as they stand now (`MvccStorage::get_current`), so writers wait for each other. Under REPEATABLE READ they also lock the gaps they read (the whole table for a scan; the gap around a missing key for a lookup), which keeps other transactions from inserting there. `SELECT ... FOR UPDATE` / `FOR SHARE` lock the same way where the scan executors read the tables. The version check when a changeset is applied remains as a backstop for rows changed without a lock. The locks are local to the node and are not replicated: they protect changes that are still buffered in a session.

**TransactionManager** (`manager.rs`):
- Monotonic `txn_id` allocation. Transaction IDs are local to the node: they name the owners of row locks and nothing else; no stored row and no changeset carries one
- Active transaction tracking (idle timeouts, rolling everything back when leadership is lost)
- Leader check for writes

**Rows and versions**: a row is stored as its encoding alone, with no header; an index entry is its key with an empty value. A deleted row is a storage tombstone (`WriteOp::Delete`), which reads as absent and which flush and compaction drop once no snapshot can read past it. A row's *version*, which a changeset may require to be unchanged when it is applied (`KeyExpectation::LiveVersion`, `RowChange` versions checked at apply), is the sequence it was written at - its Raft log index, the same on every node (`StorageRead::get_versioned`). Temporary rows have one version, 0.

**Statement snapshots**: `begin_statement` gives every statement a `ReadView` carrying a storage `Snapshot` (`StorageEngine::snapshot` of the session's `SessionStorage`, so temporary rows show as they are now), held until the statement's executors and any stream of its rows are done. Every `MvccStorage` read that takes a view reads through its snapshot (`ReadView::reader`), or the latest contents for a view without one (executor unit tests); `MvccStorage` adds nothing to what storage returns. Locking reads (`FOR UPDATE` / `FOR SHARE`, gap searches) and the rows DML locks are read from the latest contents (`MvccStorage::get_current`, `inner()`), as InnoDB reads them. A snapshot read crossing a fence (a table dropped or truncated, or a snapshot installed, since it began - on a secondary, where applying the log takes no metadata locks) fails with 1412 (`StorageError::SnapshotInvalidated`).

**MvccStorage** (`mvcc_storage.rs`): reads through a `ReadView`'s snapshot (`get`, `multi_get`, scans, and `get_with_version` / `multi_get_with_versions` / `open_scan_with_versions` with each row's version: a versioned scan reads each chunk's rows again with `multi_get_versioned` through the same view), current reads (`get_current`, `multi_get_current`), the gap around a missing key (`gap_around`: the nearest live rows), and AUTO_INCREMENT counters.

**ReadView** (`read_view.rs`): the snapshot a statement reads, or none (the latest contents). Old versions are kept and reclaimed by storage itself (see Snapshot registry): there is no undo log and no purge task; a rollback discards the session's buffered changes, which never reached storage.

**TimeoutConfig** (`mod.rs`):
- `idle_in_transaction_timeout`: 10 minutes (600s) — kills idle transactions
- `statement_timeout`: disabled by default — per-statement deadline
- `lock_timeout`: disabled by default — max wait for row locks

---

## Key Constants

| Constant | Value | Location |
|----------|-------|----------|
| Memory budget | 128 MB (default) | `storage/lsm/engine.rs` |
| Memtable flush threshold | `total_cache_bytes / 2` (default 64 MB) | `storage/lsm/engine.rs` |
| Block cache minimum | 4 MB | `storage/lsm/engine.rs` |
| Block cache size | Dynamic (budget minus memtable usage) | `storage/lsm/engine.rs` |
| SSTable block size | 4 KB | `storage/lsm/block.rs` |
| L0 compaction trigger | 4 files | `storage/lsm/compaction.rs` |
| Tombstone compaction trigger | 1024 tombstones, half the table | `storage/lsm/compaction.rs` |
| Level size ratio | 10x | `storage/lsm/compaction.rs` |
| Max compaction output SSTable | 64 MiB (split on user-key boundary) | `storage/lsm/compaction.rs` |
| io_uring queue depth | 64 | `io/uring.rs` |
| Max packet size | 16 MB - 1 | `protocol/roodb/packet.rs` |
| Page alignment | 4 KB | `io/traits.rs` |
| Raft election timeout | 150-300 ms | `raft/node.rs` |
| Raft heartbeat interval | 50 ms | `raft/node.rs` |
| Idle-in-transaction timeout | 10 min | `txn/mod.rs` |
