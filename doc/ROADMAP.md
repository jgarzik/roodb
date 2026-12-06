# RooDB Roadmap

Work that remains, in the order it will be done. Finished items are deleted
from this file, not ticked off: when the file is empty, the work is done.
Git history records what was finished and when.

The goal the phases serve: behave like MySQL, to the point of passing the
MySQL test suite, on a storage and replication core built for modern
multi-core machines.

| Code | Phase |
|------|-------|
| MTD | Multi-table DELETE and UPDATE |
| COL | Character sets and collations |
| FKC | Foreign keys and CHECK |
| ACL | Accounts and authorization |
| MIG | Data directory format versions and migration |
| MTS | MySQL test suite |
| OPT | Deep CPU and adaptive performance |

---

## MTD — Multi-table DELETE and UPDATE

`DELETE t1 FROM t1 JOIN t2 ON ...` and `UPDATE t1 JOIN t2 ...` work only
as a rewrite: one target table, the join's equality pairs turned into
`IN` subqueries, `WHERE` and `SET` seeing the target's columns alone. The
comma and `USING` forms (`DELETE t1 FROM t1, t2`, `DELETE FROM t1 USING
t1, t2`) fail with 1146.

- A join-driven DML path: the statement's tables joined as a `SELECT`
  would join them (any join, aliases, `WHERE` over every table), each
  target's matching rows found once however many join rows name them, then
  changed, with row locks, triggers, statement atomicity and table locks
  as for one table.
- `DELETE t1, t2 FROM ...`, `DELETE FROM t1, t2 USING ...` (several
  targets); `UPDATE t1, t2 SET t1.a = t2.b, t2.c = ...` (several targets,
  values from any joined table); MySQL's errors (1066 for a repeated name,
  1093 for a target read in a subquery, 1706 / 1288 where they apply).
- `ORDER BY` and `LIMIT` refused as MySQL refuses them for these forms.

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

- `CREATE USER`, `ALTER USER`, `DROP USER`, `RENAME USER`, `SET PASSWORD`,
  `SHOW GRANTS`, roles; `mysql_native_password`. Account statements commit
  implicitly, before and after, as `GRANT` and `REVOKE` do (add new ones
  to `commits_around`).
- The privilege model: database-level grants that do not depend on the
  session's current database, the full set of MySQL privileges, `SUPER` in
  place of the name `root`.
  - `KILL` of another user's connection: `CONNECTION_ADMIN` or `SUPER`
    (now the name `root`).
  - Seeing other users' connections in `SHOW PROCESSLIST`: `PROCESS`
    (now the name `root`).
  - `LOCK TABLES`: the `LOCK TABLES` privilege besides `SELECT` on each
    table (now `SELECT` alone).
  - A connection's owner is its account (`user@host`), not its user name,
    for `KILL` and the process list.
- Enforcement at one choke point for planned statements, and in every
  statement handled outside the planner (views, procedures, functions,
  triggers, `LOAD DATA`, `SET GLOBAL`).
  - Tables read by a subquery inside an expression (`WHERE x IN (SELECT
    ...)`, the select list) are not checked: only those of `FROM`, joins,
    derived tables and source queries are.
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
(version 4), table files (version 4) and log segments (version 1) carry a
version and are refused on a mismatch, with a message that says to delete
the directory. The schema version marker (`m:schema_version`) is written
by `roodb_init` and compared at startup (refusing mismatches). Row values, row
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
- `FOR UPDATE` / `FOR SHARE` count only on the outermost query: one in a
  subquery or derived table locks no rows (InnoDB locks that block's
  rows), and the outer query's clause is applied to every scan of the
  statement by table name. The clause belongs on the scans of its own
  query block, set when the plan is built.
- `JOIN ... USING` and `NATURAL JOIN` return a cross join.
- `UNION DISTINCT` drops its right-hand side.
- `IN (SELECT ...)` cannot refer to the outer query (error 1146), and over a
  `UNION` uses only its first `SELECT`.
- A decimal inserted into an integer column is stored as 0.
- A `DECIMAL(p,s)` value is shown without its trailing zeros (`100.55` in
  `DECIMAL(6,3)`; MySQL shows `100.550`).
- No range or length checks on any type, strict mode or not.
- Any statement containing `@@` is answered as a system-variable query.
- `CAST(X'6869' AS CHAR)` gives the text `0x6869`, not the string `hi`.
- `GROUP_CONCAT` ignores `ORDER BY` and `DISTINCT`; `JSON_OBJECTAGG` returns
  nulls; `PERCENT_RANK`, `CUME_DIST`, `NTH_VALUE` return NULL; a running
  `SUM() OVER (ORDER BY ...)` returns the partition total.
- A column that is neither grouped nor aggregated returns garbage, or fails
  with an index out of bounds.

**Statements**
- `AUTO_INCREMENT`: no error 1467 when the column's type runs out;
  `auto_increment_increment` and `auto_increment_offset` are not honoured;
  unsigned columns above `BIGINT`'s positive range.
- `UPDATE` and `DELETE` triggers never fire; `BEFORE INSERT` runs after the
  insert; `INSERT ... SELECT` fires nothing.
- A foreign key to a missing table creates a table that cannot be used.
- A table can be created under the name of a view.
- `KILL` takes a literal ID only: `KILL @id` is a syntax error.
- An integer display width (`INT(11)`) and `ZEROFILL` give no deprecation
  warning 1681; `ZEROFILL` is dropped (no zero padding).
- `UPDATE LOW_PRIORITY` is not parsed; a trigger that changes its own
  table is not refused (1442).
- A temporary table used twice in one query (`FROM tt a, tt b`, or in a
  subquery too) is allowed; MySQL refuses it (1137, Can't reopen table).
- `REPAIR TABLE` and `OPTIMIZE TABLE` are not parsed (InnoDB answers each
  with a result row: a note that it does not repair; recreate and analyze).
- The `mysql.time_zone*` tables do not exist, nor `LOCK TABLES`' rule for
  system tables (1428: one locked `WRITE` means all, and only those).
- Most native functions do not check their argument count (MySQL's 1582);
  only the user-lock functions and `SLEEP` are in the resolver's arity
  table.
- A table named twice in one `FROM` under one name (`FROM t, t`) is
  accepted (MySQL: 1066); holding table locks it is 1100.
- A write prepared in a `READ ONLY` transaction is refused (1792) when it
  is executed; MySQL refuses the `PREPARE`.
- `DEFAULT CURRENT_TIMESTAMP` makes inserts fail.
- Not parsed (found by implicit_commit.test): `SHOW KEYS`, `SHOW TRIGGERS`,
  `SHOW OPEN TABLES`, `SHOW ENGINE ...`, `SHOW CREATE DATABASE`,
  `SHOW CREATE TRIGGER`, `SHOW PRIVILEGES`, `SHOW PROFILE`, `SHOW EVENTS`,
  `ALTER VIEW`, `ALTER PROCEDURE`, `ALTER FUNCTION`, `RENAME USER`,
  `CACHE INDEX`, `LOAD INDEX INTO CACHE`, `HELP`, events, tablespaces.
  Those that change something commit implicitly in MySQL, before and
  after (`commits_around` in the engine).
- `INSERT ... SET a = ((1) IN (SELECT ...))`: a comparison stored into an
  integer column is a type error (1105); MySQL stores 0 or 1.

**Stored routines**
- Every error a procedure or trigger body raises is reported as 1105
  (`Procedure execution error: ...`, `Invalid operation: ...`), not with
  its own code.
- A `CONTINUE HANDLER` whose action is a `BEGIN ... END` block does not
  parse (`Multiple statements not supported`).
- Handlers take only `SQLSTATE 'xxxxx'`: not `SQLEXCEPTION`, `SQLWARNING`,
  `NOT FOUND`, an error code or a named condition; a condition's SQLSTATE is
  guessed from its message text; `LOOP`, `REPEAT`, `LEAVE`, `ITERATE`,
  labels, `SIGNAL` and `RESIGNAL` are missing (sp_trans BUG#14840).
- `DROP FUNCTION` of a missing function says `PROCEDURE ... does not
  exist`; a function's value is not converted to its return type.
- A procedure whose body is one schema statement without `BEGIN ... END`
  (`CREATE PROCEDURE p() CREATE INDEX ...`) fails to parse.
- `CALL` cannot be prepared (`Unsupported: Statement type: Call`); with it,
  offer `CLIENT_PS_MULTI_RESULTS`. A client without `CLIENT_MULTI_RESULTS`
  gets a procedure's `SELECT` silently dropped; MySQL refuses it (1312).
- No statement that can be prepared raises a warning, so a prepared
  statement's own warning count is untested.
- An error is not put in the diagnostics area: after a failed statement
  `SHOW WARNINGS` / `SHOW ERRORS` do not list it (after a refused
  `COM_STMT_PREPARE` they list the statement before's warnings); MySQL
  lists the error (`Error 1295 ...` after a refused prepare).
- `SHOW COUNT(*) ERRORS` sent as text has no handler; `SHOW WARNINGS
  LIMIT n` ignores the limit; `SHOW COUNT(*) WARNINGS` returns its count as
  a VARCHAR column (MySQL: BIGINT `@@session.warning_count`).
- In a procedure, `ORDER BY a` / `GROUP BY a` where `a` is a local becomes
  `ORDER BY 5`, read as a column position ("Unknown column '5'"); MySQL
  uses the local's value as a constant.
- Procedure bodies are still split and rewritten as text in places:
  `normalize_declare_stmts` splits on every `;` (inside string literals
  too) and rejoins with `"; "`; both FETCH regexes (engine.rs, parser.rs)
  ignore quotes, and the engine one escapes its carrier by doubling quotes
  only. Read the body with the tokenizer instead.
- `SELECT ... INTO @a, @b` with more than one variable fails to parse
  (1064 at the comma), both as a statement and in a `CREATE PROCEDURE`
  body (`SELECT a, COUNT(*) INTO @g, @c FROM t GROUP BY a`, `SELECT 6, 7
  INTO @'j 1', @`j 2``); MySQL accepts both.
- An account name that is a keyword followed by a space and a quoted host
  (`... user @'h'`) is read as a user variable `@'h'`.
- A procedure argument that is a subquery expression
  (`CALL p((1) IN (SELECT ...))`) is refused.
- `IF` in a function body returns NULL.
- A function body runs only `DECLARE`, `SET` of a variable, `RETURN` and
  `SELECT expr INTO var` of one expression, which reads no table (`SELECT
  f2 INTO v FROM t WHERE ...` gives NULL); anything else (`SET SESSION
  TRANSACTION`, DML) is skipped. Functions should run in the engine, as
  procedure bodies do.
- `LOCK TABLES` of a view or a table with triggers does not lock the
  tables of the stored functions they call (MySQL's prelocking).

**Session and metadata**
- Almost no statement raises a warning (MySQL's truncation and conversion
  warnings: 1265, 1292, 1366, ...), so `SHOW WARNINGS` is mostly empty;
  `SHOW VARIABLES` is empty.
- `USER()` and `CURRENT_USER()` return an empty user name.
- `COUNT(*)` is labelled `COUNT(NULL)` in result headers.
- A stored function call is labelled in capitals (`F1()` for `f1()`).
- An unaliased expression is labelled with its parsed form, not its text:
  `GET_LOCK('t',0)` for `GET_LOCK('t', 0)`, `CAST(2 AS CHAR(1))`.
- A duplicate key is named `db.table.key` in 1062's message; MySQL says
  `table.key`.
- An unknown column in `ORDER BY` is `Column 'x' not found`; MySQL says
  `Unknown column 'x' in 'order clause'`.
- `CREATE TABLE ... SELECT` gives `GET_LOCK` and the other user-lock
  functions `BIGINT NOT NULL` columns (MySQL: `int`, `bigint unsigned`,
  nullable).
- `INSERT ... SELECT` evaluates every source row before a duplicate key
  stops it (MySQL stops evaluating at the failing row).
- `SET` of an unknown variable is accepted silently.

**Protocol and interruption**
- `LOAD DATA LOCAL INFILE` (`0xFB` client file request and `local_infile`).
- `COM_STMT_SEND_LONG_DATA` is answered with an error, which breaks the
  exchange (it takes no reply); `COM_CHANGE_USER` is refused.
- An unknown command byte closes the connection without an error packet.
- `XA` transactions.
- `FLUSH TABLES WITH READ LOCK`.
- Trigger bodies see the `INSERT`'s `VALUES` evaluated a second time; a
  projection is evaluated past a `LIMIT` (up to a batch); `NOW()` is not
  fixed for a statement; every error of `DO` is reported as out of range.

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
- MySQL optimizer comment hints (`/*+ INDEX(...) */`, `/*+ NO_INDEX(...) */`).
- Correlated-subquery memoization and `EXISTS` semi-join rewrites (pull
  earlier only if an MTS test hits a timeout).
- Mid-query adaptive algorithm switching and moving connections to quieter
  connection threads between statements.
- Lock-free read path for storage: the engine's read state (memtables,
  manifest, readers) swapped atomically instead of read under locks, and
  a skip-list memtable in place of the `RwLock<BTreeMap>`; each kept only
  if measured faster (moved here from TXN: correctness first).

---

## Appendix — Unordered work

Not yet assigned to a phase.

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
- The lock manager is still one mutex (gap locks are now per-`(TableId, IndexId)`
  augmented interval trees with `O(log N + k)` insert-intention lookup and
  `O(g * log N)` release). With row locking, single-thread write throughput
  measured about the same to 10% lower than before it (runs alternated on a
  shared machine; reads unchanged): find what the lock path costs per statement.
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
- `FULLTEXT`, `SPATIAL`, and functional indexes (currently refused with MySQL
  error 1235).
