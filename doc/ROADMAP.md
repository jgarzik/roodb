# RooDB Roadmap

Work that remains, in the order it will be done. Finished items are deleted
from this file, not ticked off: when the file is empty, the work is done.
Git history records what was finished and when.

The goal the phases serve: behave like MySQL, to the point of passing the
MySQL test suite, on a storage and replication core built for modern
multi-core machines.

| Code | Phase |
|------|-------|
| IDX | Indexes, table identity, ALTER TABLE, databases |
| TXN | Transaction semantics |
| COL | Character sets and collations |
| FKC | Foreign keys and CHECK |
| ACL | Accounts and authorization |
| MIG | Data directory format versions and migration |
| MTS | MySQL test suite |
| OPT | Deep CPU and adaptive performance |

---

## IDX — Indexes, table identity, ALTER TABLE, databases

`CREATE INDEX` records metadata only; a `UNIQUE` constraint other than the
primary key is not enforced; `ALTER TABLE` corrupts rows; a database is
only a label. Old data directories are re-initialised: every stored format
below changes.

**Design**

- *Identity.* Tables and indexes have numeric IDs that are never
  reused (`Command::AllocIds`, one replicated counter; IDs below 1024 are
  the system's). Columns and indexes are numbered within their table.
  Every table has a schema version, raised by every change to it.
- *Keys.* `[t][table_id][index_id][columns...]`, no names. Index 0 is the
  row itself, keyed by the primary key (or, lacking one, by the first
  `UNIQUE NOT NULL` index, or a hidden row ID). Every other index entry is
  `[columns][primary key]` with nothing stored under it, unique or not.
  All types are encoded so that bytes sort as values do, descending columns
  inverted, strings through their column's collation (binary only, until
  COL).
- *Uniqueness.* The index columns' prefix is locked, then read as it stands
  now for a live entry; `NULL`s never conflict. Checked by the statement
  under its lock and again when the change is applied.
- *Rows.* Values are stored by column ID. Adding, dropping, renaming and
  reordering columns, and renaming tables, change metadata only; a column
  added later reads as the default it was added with.
- *Catalog.* One record per table (columns, indexes and their states,
  options), in system tables with real primary keys, under database `mysql`;
  `information_schema` is answered from memory. The catalog is updated as
  each log entry is applied, by code that cannot fail: everything is
  validated before it is proposed.
- *Metadata locks.* A statement holds a shared lock on each table it names
  until its transaction ends; a change of schema holds it exclusively.
  Changesets carry the schema versions they were built against, and are
  refused if those have moved. DDL commits the open transaction first.
- *Online changes.* A new index is first maintained by writers without
  being enforced or used, then back-filled in batches through the log by a
  job the primary runs (each batch conditional on the rows it read), then
  checked (unique) and made public. The job's record is replicated: a new
  primary carries on; a client that goes away cancels its job, which is
  rolled back. A change of primary key, or of a column's type where values
  must be converted, builds the table again under a new ID the same way
  and switches.
- *Dropping.* Dropping a table, index or database, and `TRUNCATE`, change
  metadata in one log entry. The data is a key range the storage engine is
  told to forget: it is filtered from reads, snapshots and compaction, and
  its files are removed.
- *Locking.* A statement that finds rows through an index locks the index
  entries it read and the gaps between them, then the rows, as InnoDB does.
- *Planner.* Chooses among the primary key and the indexes by cost, from
  statistics `ANALYZE TABLE` stores: equalities on a key prefix plus a
  range, `IN` lists, index-only reads, order from an index. `UPDATE` and
  `DELETE` use the same paths.

**Steps, in order** (each is deleted when done)

- **A — Version guard, forgotten ranges, `DROP`, `TRUNCATE`**
  - Compare `m:schema_version` at startup and refuse mismatches naming both
    versions (bumped on each IDX format change).
  - Forgotten key ranges (`WriteOp::ForgetRange`) carried through Raft
    changesets and validated at apply; `DROP TABLE` and `DROP DATABASE`
    forget all table/index ranges in one log entry; measure shared-L0 drops.
  - `TRUNCATE TABLE` as a resolved schema change under a new `TableId`
    (`CatalogOp::Switch` + forget old ID + drop old counter, implicit commit,
    exclusive MDL, `DROP` privilege, `AUTO_INCREMENT` reset).
- **B — Table/index catalog model and session temporary tables**
  - System tables identified by ID (`< 1024`), not database name `mysql`, so
    user tables in `mysql` (the TDS default database) work normally and DDL
    on system tables returns 3554.
  - Per-table `IndexDef` with monotonic IDs (`0` = clustered) inside
    `TableRecord`, clustered-key choice (PK → first non-prefixed
    `UNIQUE NOT NULL` → hidden row ID), deleting global `Catalog.indexes`.
  - Session-local temporary tables (session name map + local IDs shadowing
    permanent tables, invisible to other sessions and `SHOW TABLES`, never
    wiped by snapshot install / catalog rebuild).
- **C — Index DDL, planned `ALTER TABLE`, `RENAME TABLE`, `SHOW`**
  - `KEY`/`INDEX`/`UNIQUE` in `CREATE TABLE` with MySQL naming, `ASC`/`DESC`,
    prefix `col(n)`, `VISIBLE`/`INVISIBLE`, `COMMENT`, and MySQL error codes.
  - `ALTER TABLE` resolved, planned, and executed with `ALTER` privilege
    checks, `ADD`/`DROP`/`RENAME INDEX`, `DROP COLUMN` trimming/dropping
    affected indexes, `AUTO_INCREMENT=n`, `CREATE`/`DROP INDEX ... ON t`,
    and `ALGORITHM`/`LOCK` validation (1235 on rebuilds until H).
  - Atomic multi-pair `RENAME TABLE` (`CatalogOp::Rename`, sorted exclusive
    MDL, cross-database, swap chains, views, triggers).
  - `SHOW INDEX` (15 columns) and `SHOW CREATE TABLE` from the catalog.
- **D — Index maintenance, gap-lock index, `UNIQUE`**
  - Central `executor/index_maint.rs` helper wired into all DML writers;
    refuse `CREATE INDEX`/`ADD UNIQUE` on non-empty tables (1235) until H.
  - `CHECK TABLE` verifying secondary indexes against rows in both directions.
  - Per-index augmented interval tree for gap locks (`O(log N + k)` lookup).
  - `UNIQUE` enforced via prefix next-key locks at statement time and again
    deterministically at Raft apply, with MySQL 1062 text.
  - Inserts into PK tables take no generated row ID.
- **E — Reading through indexes and index hints**
  - `KeySchema` for every public visible index (`PointGet`, `MultiGet`,
    `RangeScan`, `MultiRange`, `LIKE 'prefix%'`, `IS [NOT] NULL`),
    placeholder-aware `KeySpan` bounds, batched MVCC secondary index scans,
    covering index-only scans, and `USE`/`FORCE`/`IGNORE INDEX` hints.
- **F — Index/gap locking and DML through indexes**
  - Secondary index locking reads (lock order: index entry → row) and
    insert-intention locks on every index gap; `UPDATE`/`DELETE` via all
    index access paths.
- **G — `REPLACE`, `ON DUPLICATE KEY UPDATE`, `LOAD DATA INFILE`**
  - Planned `REPLACE` and locked-current-read `ODKU` across PK and every
    `UNIQUE` index; full `LOAD DATA INFILE` parser and chunked executor under
    `--secure-file-priv` (default `NULL` → 1290), deleting regex handlers.
- **H — Replicated schema-change job runner (online DDL and rebuilds)**
  - `mysql.schema_jobs`, primary-driven runner, `ChangeSet.expect`,
    `Forget::Index`, cancel and failover resume.
  - Online `CREATE INDEX` / `ADD INDEX`/`UNIQUE` (`LOCK=NONE`, `WriteOnly`
    double-write + backfill) on populated tables.
  - Table rebuild under a new `TableId` (`ADD`/`DROP PRIMARY KEY`, drop key
    column, non-fitting type change, add `AUTO_INCREMENT`, drop promoted
    clustered `UNIQUE`, `ALGORITHM=COPY`) under `LOCK=SHARED` (concurrent
    reads allowed, writers wait), removing 1235 rebuild refusals.
- **I — Statistics and cost model**
  - Live per-table row count and data size maintained at apply; `ANALYZE TABLE`
    per-index distinct-prefix cardinality (`mysql.index_statistics`);
    algorithm-aware `CostEstimator` for `SELECT` and DML.
- **J — `EXPLAIN`, reverse scans, `ORDER BY`/`LIMIT`, `MIN`/`MAX`**
  - Traditional MySQL `EXPLAIN` columns + `EXPLAIN FORMAT=TREE`, LSM/MVCC
    reverse streaming scans, index-ordered `ORDER BY`/`LIMIT` elimination,
    bounded top-K heap (`BinaryHeap`), single-seek `MIN`/`MAX`.
- **K — Temporary-table indexes and `CREATE TEMPORARY TABLE` extensions**
  - Indexes, `UNIQUE`, `ALTER`, and `RENAME` on temporary tables;
    `CREATE TEMPORARY TABLE ... AS SELECT` and `LIKE`.
- **L — Virtual `information_schema` and close-out**
  - Virtual planner source for `SCHEMATA`, `TABLES`, `COLUMNS`, `STATISTICS`,
    `TABLE_CONSTRAINTS`, `KEY_COLUMN_USAGE`, `ENGINES`, `VIEWS`, `ROUTINES`,
    `TRIGGERS` (deleting the text handler); `db.table` support for
    `CHECK TABLE` and remaining text-handled statements.

## TXN — Transaction semantics

- Removal of the markers deleted rows and index entries leave behind, once
  no reader can need them (first: unique checks and gap searches read past
  them, and slow down as they pile up); old row versions kept for readers
  and removed likewise.
- `REPEATABLE READ`: one snapshot for the whole transaction. Today every
  statement takes a new one.
- `INSERT ... SELECT` takes locks and waits for them.
- Savepoints; `COMMIT WORK`, `AND CHAIN`.
- `SERIALIZABLE`.
- `LOCK TABLES`, `GET_LOCK`.

## COL — Character sets and collations

Strings compare as raw bytes everywhere. MySQL's default collation
(`utf8mb4_0900_ai_ci`) ignores case and accents.

- Collations behind the hooks IDX and QEX leave in key encoding and
  `ExecExpr` / canonical membership keys: `utf8mb4_0900_ai_ci` as the
  default, `utf8mb4_bin`, the `general_ci` family; used by comparison,
  `IN`, `ORDER BY`, `GROUP BY`, `DISTINCT`, `LIKE` (including prefix
  bounds) and keys alike.
- `CHARACTER SET` / `COLLATE` on columns, tables, databases and
  expressions; `PAD SPACE` and `NO PAD`.
- Changing a column's collation rebuilds the indexes on it, online.

## FKC — Foreign keys and CHECK

Both are stored and never enforced.

- `FOREIGN KEY`: checked on insert, update and delete of either side
  (batching multi-row checks with QEX's `MultiGet` where helpful);
  `RESTRICT`, `CASCADE`, `SET NULL`, `NO ACTION`; references kept by table
  and column ID; the indexes MySQL requires on both sides;
  `foreign_key_checks`.
- `CHECK` constraints, with MySQL's error codes.

## ACL — Accounts and authorization

Only `root` can log in, and `root` bypasses every check.

- `CREATE USER`, `ALTER USER`, `DROP USER`, `SET PASSWORD`, `SHOW GRANTS`,
  roles; `mysql_native_password`; account statements commit implicitly.
- The privilege model: database-level grants that do not depend on the
  session's current database, the full set of MySQL privileges, `SUPER` in
  place of the name `root`.
  - `KILL` of another user's connection: `CONNECTION_ADMIN` or `SUPER`
    (now the name `root`).
- Enforcement at one choke point for planned statements, and in every
  statement handled outside the planner (ALTER, views, procedures,
  functions, triggers, databases, `LOAD DATA`, `SET GLOBAL`).
  - Tables read by a subquery inside an expression (`WHERE x IN (SELECT
    ...)`, the select list) are not checked: only those of `FROM`, joins,
    derived tables and source queries are.
  - `DROP INDEX` of an index that does not exist is checked against the
    session's database; with index names per table (IDX) it names its
    table.
  - A statement handled outside the planner that changes the schema
    takes its metadata locks before anything checks who is asking:
    privileges are to be checked first, so that an account without them
    cannot hold a table against others.
  - System tables are written through SQL statements only.
  - `LOAD DATA INFILE` needs the `FILE` privilege.
  - Locking reads need `SELECT` and one of `UPDATE`, `DELETE`,
    `LOCK TABLES`.
  - `SHOW` output filtered by what the account may see.
  - Definer and invoker rights for views, procedures and triggers.
- admin.md: the User Management and Privilege System sections describe the
  intended interface; rewrite them from what works.

## MIG — Data directory format versions and migration

A data directory written by an earlier build cannot be opened. `MANIFEST`
(version 2), table files (version 3) and log segments (version 1) carry a
version and are refused on a mismatch, with a message that says to delete
the directory. The schema version marker (`m:schema_version`, 1) is written
by `roodb_init` and never compared. Row values, the MVCC row header, row
keys, system-table rows and the bincode records in the Raft log carry no
version at all.

Must be finished before the first Windows installer release, so that no
upgrade ever needs a dump and reload.

- One data-directory format number, recorded in `MANIFEST` and bumped by
  any change to what is stored: file formats, key layout, row and row-header
  encoding, system-table rows, log records. The per-file versions stay as
  checks of the single files. A written rule in CONTRIBUTING.md: a commit
  that changes stored bytes bumps the number and adds the migration step.
- Check at start, in `LsmEngine::open` and `LogStore::open`, before
  anything is written: equal runs; older is migrated; newer is refused with
  a message that names both versions and the build needed. The schema
  version marker is compared the same way. No message tells the operator to
  delete data.
- Migration steps: one function per format number, from N to N+1, run in
  sequence. A step writes new files beside the old ones and switches with
  one atomic `MANIFEST` replacement, so that a crash during migration
  leaves the old directory or the new one, never a mixture. The log is
  replayed into table files by the old reader before its format changes.
- Readers for old formats: each step keeps the decoder for the format it
  migrates from (table file, log segment, row, system-table row), apart
  from the current one.
- Where it runs: the server migrates at start by default and logs each
  step; `--no-migrate` (config key of the same name) makes it refuse
  instead, for operators who take a backup first. `roodb_init --migrate`
  does the same without starting the server.
- Tests: data directories written by each released format, kept in
  `tests/fixtures/` as archives with the script that made them; each is
  opened, migrated and read back, on both I/O backends. A crash at every
  step of a migration, then a restart. A directory from a newer format is
  refused and left untouched.
- CI: a job that builds the latest release tag, writes data with it, and
  opens that data with the current build.
- admin.md (Data Directory Layout, a new Upgrading section,
  Troubleshooting), design.md (storage format), CONTRIBUTING.md.
- Windows installer release follow-ups (unblocked once MIG lands; see issue
  #19):
  - Installed Windows service refuses a newer-format data directory and
    leaves it untouched.
  - First `v*` tag drafting the first release with the MSI, and CI upgrade
    test from the latest released MSI once a release exists.
  - Authenticode signing (Azure Artifact Signing) on tags: both programs
    and the MSI, verified with `signtool verify /pa` (needs owner setup of
    the Azure side and repository secrets).

## MTS — MySQL test suite

Run the MySQL test suite shipped with Debian and Ubuntu and fix what it
finds. Known already, from an audit of SQL.md against a running server:

**Wrong results**
- `JOIN ... USING` and `NATURAL JOIN` return a cross join.
- `UNION DISTINCT` drops its right-hand side.
- `WHERE int_col = '1'` matches nothing where the column is not the
  primary key.
- A decimal inserted into an integer column is stored as 0.
- No range or length checks on any type, strict mode or not.
- Any statement containing `@@` is answered as a system-variable query.
- `GROUP_CONCAT` ignores `ORDER BY` and `DISTINCT`; `JSON_OBJECTAGG` returns
  nulls; `PERCENT_RANK`, `CUME_DIST`, `NTH_VALUE` return NULL; a running
  `SUM() OVER (ORDER BY ...)` returns the partition total.
- A column that is neither grouped nor aggregated returns garbage, or fails
  with an index out of bounds.

**Statements**
- `AUTO_INCREMENT`: `TRUNCATE` does not reset the counter; the
  `AUTO_INCREMENT=n` table option (CREATE and ALTER) is ignored and
  `SHOW CREATE TABLE` does not show the counter; no error 1467 when the
  column's type runs out; `auto_increment_increment` and
  `auto_increment_offset` are not honoured; unsigned columns above
  `BIGINT`'s positive range. Check `REPLACE` and `LOAD DATA` draw from the
  table's counter. An insert into a table with a primary key still takes
  (and wastes) a generated row ID per row.
- `REPLACE` never replaces, and is parsed with a regular expression.
- `UPDATE` and `DELETE` triggers never fire; `BEFORE INSERT` runs after the
  insert; `INSERT ... SELECT` fires nothing.
- `CREATE TEMPORARY TABLE ... AS SELECT` copies no rows.
- Two sessions cannot use the same temporary table name, and a temporary
  table cannot shadow an ordinary one.
- `CREATE TABLE ... LIKE`, and a foreign key to a missing table, create a
  table that cannot be used.
- A table can be created under the name of a view.
- `DEFAULT CURRENT_TIMESTAMP` makes inserts fail.
- `LOAD DATA` works for one-column tables only.

**Stored routines**
- Local variables are substituted as text, inside string literals too.
- `CONTINUE HANDLER` cannot set a local variable.
- `IF` in a function body returns NULL.

**Session and metadata**
- `SHOW WARNINGS` is always empty; `SHOW VARIABLES` and `SHOW PROCESSLIST`
  are empty: the ID `KILL` takes comes only from that session's
  `CONNECTION_ID()` or `@@SPID` (the registry of open connections,
  `server/connections.rs`, has what PROCESSLIST lists).
- `USER()` and `CURRENT_USER()` return an empty user name.
- `COUNT(*)` is labelled `COUNT(NULL)` in result headers.
- `SET` of an unknown variable is accepted silently.

**Protocol and interruption**
- `LOAD DATA LOCAL INFILE` (`0xFB` client file request and `local_infile`).
- `COM_STMT_SEND_LONG_DATA` is answered with an error, which breaks the
  exchange (it takes no reply); `COM_CHANGE_USER` is refused.
- An unknown command byte closes the connection without an error packet.
- `KILL` and a client that goes away during a lock wait still run until
  the wait ends (operator and DML loops are interrupted per batch in QEX).

## OPT — Deep CPU and adaptive performance

Deferred from issue #27 until MTS passes and real profiles justify each
item.

- Specialized typed expression opcodes / compact bytecode interpreter in
  `ExecExpr` (once COL and MTS freeze collation and coercion rules; no
  JIT).
- Columnar vectorized execution (`ColumnBatch`, selection bitmasks, SIMD)
  for analytical scans, filters and aggregates, preserving the scalar fast
  path for point queries.
- Dense bitmaps and Roaring bitmaps for large clustered integer `IN` sets.
- Automatic background statistics, column histograms and lightweight
  cost-model calibration.
- Correlated-subquery memoization and `EXISTS` semi-join rewrites (pull
  earlier only if an MTS test hits a timeout).
- Mid-query adaptive algorithm switching and moving connections to quieter
  connection threads between statements.

---

## Appendix — Unordered work

Not yet assigned to a phase.

- Reported by a reading of the code, not verified: two inserts of the same
  key into a memtable at once can both subtract the old entry's size, and
  the size counter wraps below zero, which would look like a full
  memtable. Write the test; fix if it fails.

**Performance** (what the performance pass left; every measurement needs
runs alternated on the same machine, which is shared)
- `oltp_read_write` at 64 clients did not clearly gain from connection
  threads (13k to 19k TPS between runs, against 17k to 18k before): find
  whether lock waits or commits waking sessions across threads cost there.
- Per statement, a point select costs the server about 7 µs of CPU, 3 µs
  of it in the kernel's socket path and about 9% in malloc/free:
  re-measure now that QEX has removed prepared-statement plan cloning.
- Reads from table files are about half the speed of reads from memory.
- Commit latency at one thread: the hops from session to Raft to log writer
  to I/O reactor. Registered buffers, reactor wake-up tuning; an own
  proposal batcher above Raft only if measurements call for it.
- `--durability fsync` at 16 and 64 threads.
- The lock manager is one mutex, and gap locks a linear list. With row
  locking, single-thread write throughput measured about the same to 10%
  lower than before it (runs alternated on a shared machine; reads
  unchanged): find what the lock path costs per statement.
- Compaction writes one output table however large; split the output
  into tables of bounded size.
- The posix backend on Windows uses buffered I/O.

- Seen once, in a full run of the tests and not in 25 repeats of the crash
  tests alone: a restarted server (`generated_ids_do_not_repeat_after_a_kill`)
  answered the harness's TCP probe, and the first real connection was then
  reset by the peer, with nothing in the server's log. Find what closed it.
- Cluster: a member of a cluster of several cannot change the address it
  advertises (only a node that is alone can); requests between nodes do not
  check that the node answering is the node that was meant; the first node
  keeps purging its whole log at each checkpoint after others have joined,
  so a secondary that is briefly behind may be sent the whole database
  where a few entries would do.

- **Prepared statements: `SELECT *` column metadata.**
  `handle_stmt_prepare()` derives result columns from the projections in the
  syntax tree only. `SELECT *` (and qualified wildcards) need the catalog to
  resolve column names and types, so `select_column_names()` returns `None`
  and `COM_STMT_PREPARE_OK` reports `num_columns = 0`. `mysql_async`
  tolerates this; the C client library may hang or misbehave. The fix is to
  run the resolver against the catalog at prepare time.
- Reads that are guaranteed current on a follower (linearizable or
  lease-based reads).
- Network I/O through io_uring.
