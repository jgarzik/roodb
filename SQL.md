# RooDB SQL Reference

RooDB speaks the MySQL dialect of SQL. This document describes what the
server accepts today and how it behaves, including where that differs from
MySQL. Operational topics (startup flags, durability, restart, the SQL
Server protocol endpoint) are in [admin.md](admin.md).

Statements marked *accepted, no effect* are parsed and acknowledged but do
nothing. The section [Limitations and differences from MySQL](#limitations-and-differences-from-mysql)
collects the behaviour most likely to surprise.

## Statements and names

- One statement per request. A request containing several statements
  separated by `;` is refused (`Multiple statements not supported`). The
  TDS endpoint splits batches itself, see [TDS driver shims](#tds-driver-shims).
- Comments: `-- text`, `# text`, `/* text */`. MySQL conditional comments
  `/*!NNNNN code */` are executed when `NNNNN` is at most `80045`, and
  `/*! code */` always.
- Database, table, view and trigger names are case-sensitive, as in MySQL
  on Linux. Column names are matched without regard to case. Function,
  procedure and keyword names are case-insensitive.
- Names may be quoted with backticks; a dot inside the quotes is part of
  the name (`` `a.b` `` is one name).
- A table, view, trigger, procedure or function belongs to a database and
  is named `database.name`, or `name` alone for one in the session's
  current database. See [Databases](#databases).
- Double-quoted text is a string literal, as in MySQL's default mode.

## Data Types

Every declared type is stored as one of the following.

| Stored type | Declared as | Notes |
|-------------|-------------|-------|
| `BOOLEAN` | `BOOLEAN`, `BOOL` | Returned as `1` / `0` |
| `TINYINT` | `TINYINT`, `TINYINT UNSIGNED` | |
| `SMALLINT` | `SMALLINT`, `INT2`, `YEAR`, and their `UNSIGNED` forms | |
| `INT` | `INT`, `INTEGER`, `MEDIUMINT`, `INT4`, and their `UNSIGNED` forms | |
| `BIGINT` | `BIGINT`, `INT8`, `SERIAL` | 64-bit signed |
| `BIGINT UNSIGNED` | `BIGINT UNSIGNED` | 64-bit unsigned |
| `FLOAT` | `FLOAT`, `FLOAT(p)` with p ≤ 24, `FLOAT(M,D)`, `REAL`, `FLOAT4` | |
| `DOUBLE` | `DOUBLE`, `DOUBLE(M,D)`, `DOUBLE PRECISION`, `FLOAT8`, `FLOAT(p)` with 25 ≤ p ≤ 53, `FIXED` | |
| `DECIMAL(p,s)` | `DECIMAL`, `NUMERIC`, `DEC` (and `UNSIGNED` forms) | Default `(10,0)`; p capped at 65, s at 30 |
| `VARCHAR(n)` | `VARCHAR(n)`, `CHAR(n)`, `CHARACTER VARYING(n)`, `NVARCHAR(n)` | `CHAR` defaults to 1 and may not exceed 255; `VARCHAR` without a length is 255; `VARCHAR(n)` with n > 65535 becomes `TEXT` |
| `TEXT` | `TEXT`, `TINYTEXT`, `MEDIUMTEXT`, `LONGTEXT`, `TEXT(n)`, `LONG`, `CLOB`, `NCHAR`, `ENUM(...)`, `SET(...)`, `TIME` | `ENUM(...)` and `SET(...)` persist typed member lists (`EnumSetDef`) with full 1-based index, 64-bit bitmask, canonical ordering, deduplication, and strict/non-strict error 1265 coercion (`I_S.COLUMNS` and `SHOW CREATE TABLE` report `enum(...)`/`set(...)`); `TIME` is stored as text |
| `BLOB` | `BLOB`, `TINYBLOB`, `MEDIUMBLOB`, `LONGBLOB`, `BLOB(n)`, `BINARY(n)`, `VARBINARY(n)`, `LONG BYTE` | |
| `BIT(m)` | `BIT`, `BIT(m)` | m = 1..64 (default 1; larger widths become 64); returned as bytes |
| `TIMESTAMP` | `TIMESTAMP`, `DATETIME`, `DATE` | One date-and-time type; fractional seconds are kept |
| `JSON` | `JSON` | |
| `GEOMETRY` | `GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON`, `GEOMETRYCOLLECTION` | Stored as WKB |

`DESCRIBE`, `SHOW [FULL] COLUMNS`, `SHOW CREATE TABLE`, and `INFORMATION_SCHEMA.COLUMNS` emit MySQL 8.0 canonical lowercase type names, including exact subtypes persisted in `ColumnTypeMeta` (`DATA_FORMAT_VERSION = 1`): `tinyint(1)` for `BOOL`/`BOOLEAN`, `char(n)` vs `varchar(n)`, `tinyblob`/`blob`/`mediumblob`/`longblob`, `tinytext`/`text`/`mediumtext`/`longtext`, `date`/`datetime`/`time`/`timestamp`, `binary(n)`/`varbinary(n)`, `mediumint`, `year`, signed/unsigned, display widths, `ZEROFILL` (which left-pads displayed integers with `'0'`), and `EnumSetDef` declared member lists for `enum(...)`/`set(...)`. Declaring integer display widths, `ZEROFILL`, or `FLOAT(M,D)`/`DOUBLE(M,D)` digits emits MySQL 8.0 deprecation warning 1681. `CHARACTER SET` and `COLLATE` (and the column-level `BINARY` shorthand) on string columns are stored, inherited from the table/database/server default (`utf8mb4_0900_ai_ci`), and enforced across comparisons, indexes, and operators.

**Strict and non-strict coercion:** writes (`INSERT`, `INSERT ... SELECT`,
`UPDATE`, multi-table DML, `LOAD DATA`, `ALTER TABLE` rebuilds) run through
the unified coercion engine (`executor/coerce.rs`), enforcing integer
signed/unsigned/24-bit bounds (1264), `DECIMAL(p,s)` rounding (Note 1265),
trailing-zero display, and overflow (1264), `VARCHAR`/`CHAR` length (1406 /
1265 / trailing-space Note 1265), `BINARY(n)` zero-padding and `VARBINARY(n)`
length, `YEAR`, `BIT(m)`, `FLOAT`/`DOUBLE`, and temporal validation (1292 /
1366). Under strict `sql_mode` (`STRICT_TRANS_TABLES` / `STRICT_ALL_TABLES`)
violations raise errors; under non-strict mode or `IGNORE` they clamp/truncate
and record warnings in the session diagnostics area.

Other type names (for example `UUID`, array types) are refused.

## DDL

### Databases

```
CREATE {DATABASE | SCHEMA} [IF NOT EXISTS] name [[DEFAULT] CHARACTER SET [=] cs] [[DEFAULT] COLLATE [=] col]
ALTER {DATABASE | SCHEMA} [name] [[DEFAULT] CHARACTER SET [=] cs] [[DEFAULT] COLLATE [=] col]
DROP {DATABASE | SCHEMA} [IF EXISTS] name
USE name
SHOW DATABASES
SHOW CREATE {DATABASE | SCHEMA} name
```

A new server has no databases but its own: `mysql`, which holds the
[system tables](#system-tables), and `information_schema`. Neither can be
dropped. Create the databases you need.

A database holds tables, views, triggers, procedures and functions. The
same name in two databases is two objects. `DROP DATABASE` drops everything
in the database with it, as one change: all of it goes or none of it.

A session's current database is the one the client named when it logged in,
or the one last selected with `USE`; `DATABASE()` reports it. A MySQL
session that named none has none (`DATABASE()` is `NULL`), and then a name
written without a database is an error (1046, `No database selected`); a
TDS session that named none starts in `mysql`, since that protocol has no
session without a database. Logging in to, selecting or naming a database
that does not exist is error 1049 (`Unknown database`).

A view's query, a procedure's body and a trigger's body are read in the
database the view, procedure or trigger belongs to, whatever the current
database of the session that uses it.

`CREATE DATABASE` of an existing name is error 1007, `DROP DATABASE` of a
missing one 1008. Database default character set and collation are persisted
in `mysql.databases`, inherited by newly created tables, and shown by
`SHOW CREATE DATABASE` and `information_schema.SCHEMATA`.

### CREATE TABLE

```
CREATE TABLE [IF NOT EXISTS] name (
    column_name type [NOT NULL | NULL] [DEFAULT value] [AUTO_INCREMENT]
        [PRIMARY KEY | KEY | UNIQUE [KEY]],
    ...
    [[CONSTRAINT name] PRIMARY KEY (key_part, ...) [index_option ...]]
    [{INDEX | KEY} [index_name] (key_part, ...) [index_option ...]]
    [[CONSTRAINT name] UNIQUE [INDEX | KEY] [index_name] (key_part, ...) [index_option ...]]
    [[CONSTRAINT name] FOREIGN KEY (column, ...) REFERENCES table (column, ...)]
    [[CONSTRAINT name] CHECK (expression)]
)

key_part: column_name [(prefix_len)] [ASC | DESC]
index_option: VISIBLE | INVISIBLE | COMMENT 'string' | USING {BTREE | HASH}

CREATE TABLE name [(column definitions)] AS SELECT ...
```

Unnamed secondary indexes take MySQL's default name (`col`, `col_2`, `col_3`, …).
Naming a secondary index `PRIMARY` is refused (error 1280), as are duplicate
column names (1060), duplicate index names on a table (1061), multiple primary
keys (1068), more than 64 keys per table (1069), more than 16 parts per key
(1070), keys exceeding 3072 bytes (1071), missing key columns (1072), invalid
prefix lengths (1089), unprefixed `TEXT`/`BLOB` keys (1170), invisible primary
keys (3522), and `FULLTEXT`, `SPATIAL`, or functional indexes (1235).
Table `DEFAULT CHARSET=` and `COLLATE=` options are stored, inherited by
string columns without an explicit collation, and shown by `SHOW CREATE TABLE`.
`ENGINE=` and `COMMENT=` table options and column `COMMENT` are accepted and
ignored; `AUTO_INCREMENT=n` sets the table's initial `AUTO_INCREMENT` counter
(persisted and replicated).
`CREATE TABLE ... AS SELECT` creates the table from the query's columns and
copies the rows. With `IF NOT EXISTS` and a table that is already there, nothing
is done: the query's rows are not stored.

**Constraints and column options:**

| Item | Behaviour |
|------|-----------|
| `PRIMARY KEY` | Enforced. One or more columns; the columns become `NOT NULL`. A duplicate key is error 1062. Rows are stored and looked up by primary key. |
| No primary key | Allowed. Rows get a hidden internal identifier; duplicates are permitted. |
| `NOT NULL` | Enforced for a single-row `INSERT` (error 1048). In a multi-row `INSERT`, in `INSERT IGNORE` and in `UPDATE`, a `NULL` is replaced by the column default or the type's zero value (`0`, `''`) instead of being refused. |
| `DEFAULT value` / `DEFAULT (expr)` | Literal defaults, `DEFAULT CURRENT_TIMESTAMP` (honouring `SET timestamp` and statement-fixed time), and parenthesized `DEFAULT (expr)` expressions (rejecting column references with 3770 and subqueries with 3763) are evaluated when a column is omitted and for the `DEFAULT` keyword in `VALUES`. |
| `AUTO_INCREMENT` | When the column is omitted, `NULL` or `0` (unless `NO_AUTO_VALUE_ON_ZERO` is set in `sql_mode`), the table's next number is generated according to `auto_increment_increment` and `auto_increment_offset` (default `1`, `1`). Each table counts for itself, from 1 (or the `AUTO_INCREMENT=n` table option), up to the column type's maximum (including `BIGINT UNSIGNED` up to `u64::MAX`), returning MySQL error 1467 when exhausted. `ALTER TABLE ... AUTO_INCREMENT=n` sets the counter to `max(n, max_existing + 1)`. A value given explicitly moves the counter past it. A number once generated is not generated again, also when its insert is rolled back or ignored. `TRUNCATE TABLE` resets the counter to 1. The counter survives restarts and is the same on every node of a cluster. `LAST_INSERT_ID()` is the first number the session's last generating statement produced. |
| `UNIQUE` (table-level and column-level) | Enforced via per-table secondary indexes (`NULL` values never conflict; returns MySQL error 1062 `Duplicate entry '...' for key 'table.index'`), at both statement time (with prefix locking) and Raft apply |
| `FOREIGN KEY` (table-level) | Enforced on `INSERT`, `UPDATE`, `DELETE`, `REPLACE`, `INSERT ... ON DUPLICATE KEY UPDATE`, `LOAD DATA`, `ALTER TABLE`, `DROP TABLE` (3730), and `TRUNCATE TABLE` (1701). Supports `ON DELETE`/`ON UPDATE` `RESTRICT`, `NO ACTION`, `CASCADE`, `SET NULL` (recursive cascades up to depth 15; `SET DEFAULT` refused with 1215), self-referencing and composite keys, `MATCH SIMPLE`/`FULL`/`PARTIAL`, and `@@foreign_key_checks` (forward-referenced parents created under `foreign_key_checks = 0` re-bind automatically when the parent table is created). Requires an existing index on the referenced parent columns (1822), auto-creates a supporting child index if absent, protects supporting indexes from `DROP INDEX`/`DROP PRIMARY KEY` (1553), and tracks parent table/column renames and `ALGORITHM=COPY` table rebuilds by ID. Inline column-level `REFERENCES` is parsed and ignored, matching MySQL 8.0. Not supported on temporary tables (1215). |
| `CHECK` (table-level and column-level) | Enforced on all writes (`INSERT`, `UPDATE`, `REPLACE`, `ODKU`, `LOAD DATA`, multi-table DML, temporary tables, and `CREATE TABLE ... LIKE`), evaluated after `BEFORE` triggers using SQL three-valued logic (`TRUE` and `NULL` pass; `FALSE` fails with 3819; `IGNORE` skips the row). Supports `[NOT] ENFORCED`, `ALTER TABLE ... ALTER CHECK ... [NOT] ENFORCED`, `ALTER TABLE ... DROP CHECK`, and MySQL 8.0 validation error codes (3812–3823, 3940, 3959). |
| `KEY` / `INDEX` / `UNIQUE KEY` inside `CREATE TABLE` | Recorded as per-table secondary indexes (including prefix lengths, `ASC`/`DESC`, `VISIBLE`/`INVISIBLE`, `COMMENT`). |
| Generated columns (`GENERATED ALWAYS AS (expr) [VIRTUAL \| STORED]`) | Validated and evaluated on `INSERT`, `UPDATE`, `REPLACE`, `INSERT ... ON DUPLICATE KEY UPDATE`, `LOAD DATA`, `CREATE TABLE ... AS SELECT`, and `ALTER TABLE` table rebuilds (with chained generated columns evaluated in column order); unquoted `DEFAULT` is accepted in `INSERT VALUES`, `INSERT SET`, `UPDATE`, multi-table `UPDATE`, and `ON DUPLICATE KEY UPDATE`. Enforces MySQL 8.0 errors 1111 (aggregates), 1221 (`DEFAULT`/`AUTO_INCREMENT`/`ON UPDATE`/`SERIAL DEFAULT VALUE` conflict), 3102 (subqueries/`NAME_CONST`), 3105 (non-`DEFAULT` write to generated column), 3106 (flipping `VIRTUAL` ↔ `STORED`, or `PRIMARY KEY` on `VIRTUAL`), 3107 (self/forward generated reference), 3108 (`ALTER TABLE ... DROP COLUMN` referenced by a generated column), 3109 (`AUTO_INCREMENT` reference), 3763 (named disallowed functions with canonical MySQL names), and 3765 (user/system variables). Reported in `SHOW [FULL] COLUMNS`, `DESCRIBE`, `SHOW CREATE TABLE`, and `INFORMATION_SCHEMA.COLUMNS` (`EXTRA` and `GENERATION_EXPRESSION`). Secondary indexes on generated columns are not yet supported. |
| `ON UPDATE CURRENT_TIMESTAMP` | Persisted and evaluated automatically on `UPDATE`, multi-table `UPDATE`, and `INSERT ... ON DUPLICATE KEY UPDATE` whenever the column is not explicitly assigned in the update. |

`CREATE TABLE ... LIKE` copies columns, indexes, and `CHECK` constraints (not
`FOREIGN KEY` constraints, matching MySQL 8.0).

### ALTER TABLE

```
ALTER TABLE name operation [, operation ...]
```

| Operation | |
|-----------|---|
| `ADD [COLUMN] column_definition [FIRST \| AFTER column]` | Rows already there read the column as its `DEFAULT`; as the type's own default (`0`, empty) if it has none and is `NOT NULL`; otherwise as `NULL` |
| `DROP [COLUMN] name` | Secondary indexes lose the column (and are dropped if no columns remain); dropping a primary key or composite secondary index column on a populated table triggers a table rebuild; columns used in a `FOREIGN KEY` fail with 1828/1829; single-column `CHECK` constraints on the dropped column are auto-dropped while multi-column `CHECK` constraints fail with 3959 |
| `MODIFY [COLUMN] name type [options] [FIRST \| AFTER column]` | Metadata-only when values already fit and collation is unchanged; changing a string column's collation rebuilds affected secondary indexes online (`LOCK=NONE`) or rebuilds the table for PK columns; other type changes rebuild the table; FK column type/nullability compatibility is enforced (1830, 3780) |
| `CHANGE [COLUMN] old new type [options] [FIRST \| AFTER column]` | Same rebuild and FK compatibility rules as `MODIFY COLUMN` |
| `RENAME COLUMN old TO new` | Foreign keys and indexes follow automatically by column ID; fails with 3959 if any `CHECK` constraint references the column |
| `ALTER [COLUMN] name SET DEFAULT value` / `DROP DEFAULT` | |
| `[DEFAULT] CHARACTER SET [=] cs [[DEFAULT] COLLATE [=] col]` / `[DEFAULT] COLLATE [=] col` | Updates the table's default collation (metadata-only; existing columns keep their collation) |
| `CONVERT TO CHARACTER SET [=] cs [COLLATE [=] col]` | Updates the table's default collation and converts all string columns, rebuilding affected secondary indexes online (or the table if a PK column changed) |
| `ADD [CONSTRAINT name] {PRIMARY KEY \| UNIQUE \| FOREIGN KEY \| CHECK} ...`, `ADD {INDEX \| KEY} [name] (col[(len)] [ASC \| DESC], ...) [VISIBLE \| INVISIBLE] [COMMENT '...']` | Validated and recorded on the table (`ADD PRIMARY KEY` rebuilds the table; secondary indexes and auto-created FK child indexes on populated permanent tables backfill online; `ADD CHECK` and `ADD FOREIGN KEY` validate existing rows) |
| `DROP PRIMARY KEY`, `DROP FOREIGN KEY name`, `DROP CHECK name`, `DROP {INDEX \| KEY} name`, `DROP CONSTRAINT name` | `DROP PRIMARY KEY` rebuilds the table; dropping an index required by a foreign key fails with 1553; missing `DROP CHECK` returns 3821, missing `DROP CONSTRAINT` returns 3940 |
| `ALTER {CHECK \| CONSTRAINT} name [NOT] ENFORCED` | Toggles `CHECK` enforcement (enforcing scans existing rows for 3819; missing returns 3821) |
| `RENAME {INDEX \| KEY} old TO new` | Renames a secondary index (1176 if missing, 1061 if duplicate, 1280 for `PRIMARY`) |
| `ALTER INDEX name {VISIBLE \| INVISIBLE}` | Toggles secondary index visibility (3522 for `PRIMARY INVISIBLE`, 1176 if missing) |
| `AUTO_INCREMENT [=] n` | Sets the next counter value to `max(n, max_existing + 1)` (persisted and replicated) |
| `RENAME TO new_name` | Requires `ALTER` + `DROP` on the old table and `CREATE` + `INSERT` on the new table |
| `ALGORITHM={DEFAULT \| INSTANT \| INPLACE \| COPY}`, `LOCK={DEFAULT \| NONE \| SHARED \| EXCLUSIVE}` | Validated (1845/1846 for incompatible combinations; `ALGORITHM=COPY` rebuilds the table under `LOCK=SHARED` by default) |
| `COMMENT [=] '...'` | Persists the table comment (enforcing the 2048-character MySQL limit: error 1628 in strict mode, warning and truncation otherwise) |
| `ORDER BY col [ASC \| DESC], ...` | Validates column names (1054) and physically reorders rows on keyless tables via full table rebuild |
| `DISABLE KEYS`, `ENABLE KEYS`, `FORCE`, `PACK_KEYS`, `ROW_FORMAT`, `STATS_PERSISTENT`, `STATS_AUTO_RECALC`, `STATS_SAMPLE_PAGES`, `DELAY_KEY_WRITE`, `CHECKSUM`, `COMPRESSION`, `KEY_BLOCK_SIZE`, `AVG_ROW_LENGTH`, `MAX_ROWS`, `MIN_ROWS`, `INSERT_METHOD` | Accepted, no effect |

Adding, dropping, moving and renaming columns change the table's definition
and no stored row, whatever the table's size: each column has a number, and
a row holds its values beside their columns' numbers. A dropped column's
values are simply passed over from then on, and a column added later under
the same name is a new column that has none of them. The table keeps its
rows, its indexes and its `AUTO_INCREMENT` counter through every form here,
`RENAME TO` included.

Changing a column's type to one that every stored value already fits (a wider
integer such as `INT` to `BIGINT`, a longer string such as `VARCHAR(10)` to
`VARCHAR(20)` or `TEXT`, `FLOAT` to `DOUBLE`, or a `DECIMAL` with more digits
before the point) is metadata-only.

Schema changes that require rewriting rows or re-keying the clustered table
(`ADD PRIMARY KEY`, `DROP PRIMARY KEY`, dropping a primary key or composite
secondary index column on a populated table, non-fitting column type changes,
adding `AUTO_INCREMENT` to a column, or explicit `ALGORITHM=COPY`) run as a
table rebuild under a fresh internal `TableId` with `LOCK=SHARED` (concurrent
reads continue while DML writers wait). Every row is converted (enforcing strict
range/length/NULL checks when strict `sql_mode` is enabled), all indexes and
`UNIQUE` constraints are rebuilt and verified, and the table switches atomically
via Raft while forgetting the old range. On any error, duplicate key (1062), or
`KILL`, the staged table is forgotten and the original table stays untouched.

Other forms (`ENGINE=`, partitioning) are refused.

### RENAME TABLE

```
RENAME TABLE old1 TO new1 [, old2 TO new2 ...]
```

Pairs are evaluated left-to-right and committed atomically in a single Raft
entry under exclusive metadata locks on all source and target names, supporting
atomic swaps (`RENAME TABLE a TO tmp, b TO a, tmp TO b`), cross-database
renames, and views. Triggers on a table move with it on same-database renames;
cross-database renames of tables with triggers are refused with error 1435.
Requires `ALTER` and `DROP` on each source table and `CREATE` and `INSERT` on
each target table. Errors: 1146 (missing source), 1050 (target exists), 1049
(unknown target database), 3554 (system table or system database).

### DROP TABLE, TRUNCATE

```
DROP [TEMPORARY] {TABLE | TABLES} [IF EXISTS] name [, name ...]
TRUNCATE [TABLE] name
```

`DROP TABLE` removes the table, its rows, its index entries and its
triggers. `TRUNCATE` is a schema change (requires `DROP` privilege, commits
an open transaction, takes an exclusive metadata lock, switches the table
to a fresh internal ID, forgets the old range in one log entry, and resets
`AUTO_INCREMENT` without firing triggers; on a view it returns error 1146).

### Indexes

```
CREATE [UNIQUE] INDEX name ON table (column[(len)] [ASC | DESC], ...) [VISIBLE | INVISIBLE] [COMMENT '...'] [ALGORITHM=...] [LOCK=...]
DROP INDEX name [ON table] [ALGORITHM=...] [LOCK=...]
```

Secondary indexes are scoped per table and stored with the table definition
(shown by `SHOW INDEX` and `SHOW CREATE TABLE`), and are maintained on every
row insert, update, and delete (`INSERT`, `INSERT ... SELECT`, `REPLACE`,
`LOAD DATA INFILE`, `CREATE TABLE ... SELECT`, `UPDATE`,
`ON DUPLICATE KEY UPDATE`, `DELETE`, and triggers). Prefix lengths (`col(10)`),
`ASC`/`DESC`, `VISIBLE`/`INVISIBLE`, `COMMENT`, and `ALGORITHM`/`LOCK` are
parsed and validated (`PRIMARY KEY` prefix lengths and `DESC`, `FULLTEXT`, and
`SPATIAL` indexes are refused with error 1235). Creating or adding indexes on
populated permanent tables runs online (`LOCK=NONE`): new indexes enter
`WriteOnly` so concurrent DML double-writes them while a replicated backfill
job populates existing rows in batches before promoting to `Public` (or rolling
back and forgetting the index range on duplicate key / cancellation).
Creating a duplicate index name on the same table fails with error 1061;
dropping an index that does not exist fails with error 1091 (or 1146 if the
target table in `ON table` does not exist) and forgets the index's key range
atomically. A table's indexes stay with it through `ALTER TABLE`, including
`RENAME TO`.

### Views

```
CREATE [OR REPLACE] VIEW name [(column_list)] AS select_statement
ALTER VIEW name [(column_list)] AS select_statement
DROP VIEW [IF EXISTS] name [, name ...]
```

A view stores its query text and optional explicit column list (`mysql.views`) and is expanded when used in
`FROM`; it survives restarts. Views can be queried, joined, and defined on
other views. Simple single-table views (no `DISTINCT`, `GROUP BY`, `HAVING`,
aggregates, windows, `UNION`, joins, or `LIMIT`) are updatable in `INSERT`,
`UPDATE`, and `DELETE` (preserving the view's column order/aliases and
`DEFINER`/`INVOKER` security, plus the view's `WHERE` predicate on `UPDATE`
and `DELETE`); updating or deleting through a
non-updatable view or derived table returns error 1288, inserting into a
non-insertable view returns error 1471, and writing to a computed view column
returns error 1348. Explicit column lists validate duplicate names (error 1060)
and column count parity (error 1353). The query is only
checked for syntax at creation, so a view on a
missing table is created and fails when used. A view cannot be defined on a
temporary table (error 1352). Dropping a missing view returns error 1051 (or
`Note 1051` with `IF EXISTS`). `SHOW CREATE VIEW [db.]view` (including
`DEFINER` and `SQL SECURITY DEFINER|INVOKER`), `SHOW CREATE TABLE [db.]view`,
`DESCRIBE [db.]view`, `EXPLAIN [db.]view`, and `SHOW [FULL] COLUMNS FROM
[db.]view` report the view definition and columns. Views appear in `SHOW [FULL]
TABLES`.

### Temporary tables

```
CREATE TEMPORARY TABLE [IF NOT EXISTS] name (...)
CREATE TEMPORARY TABLE [IF NOT EXISTS] name [(col_defs...)] AS SELECT ...
CREATE TEMPORARY TABLE [IF NOT EXISTS] name LIKE existing_table
DROP [TEMPORARY] TABLE name
```

- Definitions and rows live only in the memory of the session that created
  the table. They are never written to disk, entered in the shared catalog,
  or replicated, and are gone when the session disconnects (or resets its
  connection).
- A session may hold at most 256 MiB of temporary-table rows.
- A procedure body or a prepared statement creates the same session-owned
  temporary table as a statement sent by the client.
- Temporary tables are completely isolated per session: two sessions may
  create temporary tables with the same name simultaneously, a temporary
  table may shadow a permanent table of the same name for its session
  (unshadowing it when dropped), and `SHOW TABLES` never lists temporary
  tables. To every other session the temporary table does not exist.
- Temporary tables take part in transactions like other tables (`ROLLBACK`
  discards uncommitted changes to them), and primary keys, secondary indexes,
  and `UNIQUE` constraints are enforced and maintained locally in memory.
- Triggers and views cannot be created on temporary tables.
- `CREATE INDEX`, `DROP INDEX`, `CHECK TABLE`, and `ALTER TABLE` (including
  index builds/drops, table rebuilds, and `ALTER TABLE tmp RENAME TO tmp2`)
  work on temporary tables for the owning session only. `DROP TABLE IF EXISTS`
  naming another session's temporary table succeeds and does nothing.
- Dropping a temporary table inside a transaction discards the
  transaction's uncommitted changes to it.
- As in MySQL, `ALTER TABLE`, `CREATE INDEX`, `DROP INDEX` and
  `TRUNCATE TABLE` on a temporary table commit the open transaction first;
  `CREATE TEMPORARY TABLE` and `DROP TEMPORARY TABLE` do not.
- `CREATE [TEMPORARY] TABLE ... AS SELECT` copies rows from the query (with
  primary key, `UNIQUE`, secondary indexes, and `AUTO_INCREMENT` enforced).
- `CREATE [TEMPORARY] TABLE ... LIKE existing_table` copies columns,
  constraints, and all `Public` indexes (from either permanent or temporary
  tables; `LIKE` on a view returns error 1347).

### Triggers

```
CREATE TRIGGER name {BEFORE | AFTER} {INSERT | UPDATE | DELETE} ON table
    FOR EACH ROW statement
DROP TRIGGER [IF EXISTS] name
```

Triggers are stored in `mysql.triggers` and survive restarts. A trigger
belongs to its table's database and is named within it (`DROP TRIGGER
[db.]name`); creating a second trigger of a name the database already has
is refused. Its body runs in that database.
The table must exist, and cannot be a `mysql.*` table or a temporary table.

All six timing/event combinations (`BEFORE`/`AFTER` `INSERT`, `UPDATE`,
`DELETE`) fire at the row-mutation point across every DML path
(`INSERT ... VALUES`, `INSERT ... SELECT`, `REPLACE`, `ON DUPLICATE KEY
UPDATE`, `LOAD DATA`, single- and multi-table `UPDATE`, and single- and
multi-table `DELETE`):

- Single-statement and compound `BEGIN ... END` trigger bodies are parsed via
  the shared `RoutineStmt` compound-program parser, supporting `DECLARE` locals,
  named conditions, cursors, `CONTINUE`/`EXIT` handlers, `IF`/`ELSEIF`/`ELSE`,
  `CASE`, `WHILE`, `LOOP`, `REPEAT`, `LEAVE`, `ITERATE`, labels, `SIGNAL` /
  `RESIGNAL`, `SELECT ... INTO`, nested `CALL`, and DML.
- `BEFORE INSERT` and `BEFORE UPDATE` triggers may modify `NEW.col` (`SET
  NEW.col = expr`), before `NOT NULL` validation, index maintenance, and
  storage writes. `OLD.col` is available in `UPDATE` and `DELETE` triggers.
  Writing `OLD.col` or `NEW.col` in an `AFTER` trigger fails with error 1362;
  referencing `NEW` in a `DELETE` trigger or `OLD` in an `INSERT` trigger
  fails with error 1363.
- Trigger bodies run under the trigger's `DEFINER` privileges, with exact
  MySQL error-code propagation, trigger-local savepoints (error 1305 for
  unknown/outer savepoints), and error 1442 if a trigger attempts to write a
  table already used by the invoking statement.
- A trigger's changes are part of the statement that fired it: if the trigger
  fails, the statement rolls back atomically. Under autocommit the statement
  and its triggers commit together; inside a transaction they commit or roll
  back with it. Explicit or implicit commits inside a trigger are refused
  with error 1422 (temporary tables and trigger-local savepoints are allowed).
  `SHOW TRIGGERS` and `SHOW CREATE TRIGGER` inspect triggers (as does
  `mysql.triggers`).

### Stored procedures

```
CREATE [DEFINER = user] PROCEDURE name ([{IN | OUT | INOUT}] param type, ...)
  [characteristic ...] {BEGIN statements END | single_statement}
DROP PROCEDURE [IF EXISTS] name
CALL name[(arguments)]
SHOW PROCEDURE STATUS [LIKE 'pattern']
SHOW CREATE PROCEDURE name
```

Procedures are stored in `mysql.procedures`, are visible to every session
and survive restarts. A procedure belongs to a database (`CALL db.p()`, or
`CALL p()` for one in the current database), and its body runs in that
database. Procedures and functions share a per-database namespace in
`mysql.procedures`, so creating a routine whose name already exists in the
database returns error 1304, and calling or dropping one that does not returns
1305 (`PROCEDURE db.name does not exist`). `OUT` and
`INOUT` arguments accept user variables (`@v`) or caller routine locals;
`IN` arguments are evaluated through the full SQL pipeline (supporting
subqueries such as `CALL p((1) IN (SELECT ...))`). Single-statement bodies
include DML, `SELECT`, `SET`, and DDL (`CREATE PROCEDURE p() CREATE INDEX ...`).
`CALL` can be prepared via both binary `COM_STMT_PREPARE`/`COM_STMT_EXECUTE`
and SQL `PREPARE`/`EXECUTE USING` (preserving `@var` references for `OUT`/
`INOUT` parameters). Errors raised inside a procedure body propagate with
their exact MySQL error code and SQLSTATE (never wrapped into 1105).

Statements supported inside a body:

| Statement | Notes |
|-----------|-------|
| `DECLARE var [, ...] type [DEFAULT expr]` | Lexical block scoping; values coerced to declared MySQL type |
| `DECLARE cond CONDITION FOR {errno \| SQLSTATE 'xxxxx'}` | Named conditions for handlers and `SIGNAL`/`RESIGNAL` |
| `SET var = expr`, `SET @uservar = expr`, `SET @@sysvar = expr` | Accepts `=` and `:=`; multi-assignment supported |
| `IF ... THEN ... [ELSEIF ...] [ELSE ...] END IF` | |
| `CASE ... WHEN ... THEN ... [ELSE ...] END CASE` | Simple and searched forms (error 1339 if unmatched without `ELSE`) |
| `[label:] WHILE cond DO ... END WHILE [label]` | Stops with 1456 after 100,000 iterations |
| `[label:] LOOP ... END LOOP [label]`, `[label:] REPEAT ... UNTIL cond END REPEAT [label]` | Supports `LEAVE label` and `ITERATE label` (compile-time label validation: 1308/1309/1310) |
| `SIGNAL {SQLSTATE 'xxxxx' \| cond} [SET item = expr, ...]`, `RESIGNAL [...]` | Custom SQLSTATE, `MYSQL_ERRNO`, `MESSAGE_TEXT`; 1645 outside active handler |
| `SELECT ... INTO var [, var ...]` | Exact MySQL row/column checks: 1222 (count), 1172 (>1 row), 1327 (undeclared), 1329 / `NOT FOUND` on 0 rows without clobbering targets |
| `SELECT ...` / `SHOW ...` | Result sets are sent with full column headers (`*` expanded) before `CALL`'s trailing OK; the server advertises `CLIENT_MULTI_RESULTS` and `CLIENT_PS_MULTI_RESULTS`, returning error 1312 if the client lacks the required capability |
| `INSERT`, `UPDATE`, `DELETE`, DDL, transaction statements | |
| `CALL other_procedure(...)` | Nested calls up to recursion limit (1456); `OUT`/`INOUT` back-propagation |
| `DECLARE name CURSOR FOR select`, `OPEN`, `FETCH name INTO vars`, `CLOSE` | Materializes on `OPEN`; supports `CLOSE` + re-`OPEN` and enforces 1324/1325/1326/1328/1329 |
| `DECLARE {CONTINUE \| EXIT} HANDLER FOR cond [, ...] {statement \| BEGIN ... END}` | Supports numeric errno, `SQLSTATE`, named `CONDITION`, `NOT FOUND`, `SQLWARNING` (fires on `SIGNAL SQLSTATE '01...'`), `SQLEXCEPTION` with exact MySQL precedence (errno > SQLSTATE/named > class); `EXIT` unwinds its declaring block; handled conditions leave no warning |

Routine locals and parameters are bound natively inside `Resolver` (never via
string substitution), shadowing unqualified table columns while evaluating as
typed constants in `ORDER BY local` / `GROUP BY local` (never column ordinals)
and preserving the local's identifier name as the default `SELECT` header.

### Stored functions

```
CREATE [DEFINER = user] FUNCTION name (param type, ...) RETURNS type
  [characteristic ...] {BEGIN statements END | statement}
DROP FUNCTION [IF EXISTS] name
SHOW FUNCTION STATUS [LIKE 'pattern']
SHOW CREATE FUNCTION name
```

Functions are stored in `mysql.procedures`, resolved directly from the live
catalog via the async `StoredFunctionHost` (`ExecExpr::StoredFunction`), and
callable in any SQL expression (`f()` in the current database or `db.f()` in
another):

- Supports full compound `RoutineStmt` bodies (`BEGIN ... END`, `DECLARE`
  locals/conditions/cursors/handlers, `IF`/`CASE`/`WHILE`/`LOOP`/`REPEAT`/
  `LEAVE`/`ITERATE`/labels, `SIGNAL`/`RESIGNAL`, `SELECT ... INTO`, nested
  `CALL`, table reads, and DML).
- Parameter values and `RETURN` values are coerced to their declared MySQL
  types (`VARCHAR(n)`, `CHAR(n) [CHARSET ...]`, `DECIMAL(p,s)`, signed/unsigned
  integers, etc.); reaching the end of a function without `RETURN` raises 1321.
- Under autocommit on the primary, `SELECT f()` opens an implicit transaction
  so DML inside `f()` commits atomically via Raft (or rolls back on error).
- Enforces `EXECUTE` privilege, `SQL SECURITY {DEFINER | INVOKER}`, error 1415
  (result sets forbidden), error 1422 (explicit/implicit commit forbidden),
  error 1442 (cannot modify a table already used by the invoking statement),
  and error 1305 (`FUNCTION db.name does not exist`) on `DROP FUNCTION`.

## DML

### SELECT

```
[WITH [RECURSIVE] name [(column, ...)] AS (select) [, ...]]
SELECT [DISTINCT] select_list
[FROM table_reference [, table_reference ...]]
[WHERE condition]
[GROUP BY {expr | position}, ...]
[HAVING condition]
[WINDOW window_name AS (window_spec) [, ...]]
[ORDER BY {expr | alias | position} [ASC | DESC], ...]
[LIMIT count [OFFSET skip] | LIMIT skip, count]
[FOR UPDATE | FOR SHARE]
```

**select_list:** `*`, `table.*`, `expr [[AS] alias]`, ...

**table_reference:** `table [[AS] alias]`, a view, a derived table
`(select) AS alias` (the alias is required), or a join.

**Joins:**

- `[INNER] JOIN table ON condition`, `STRAIGHT_JOIN ... ON` (treated as inner)
- `LEFT [OUTER] JOIN table ON condition`
- `RIGHT [OUTER] JOIN table ON condition`
- `FULL [OUTER] JOIN table ON condition`
- `CROSS JOIN table`, comma-separated tables, parenthesized comma-joins (`FROM (t1, t2) JOIN t3 ...`), and right-associative nested joins (`FROM t1 JOIN (t2 JOIN t3 ON ...) ON ...`)

Equality joins are executed as hash joins, others as nested loops. `NULL`
join keys never match. `JOIN ... USING (col, ...)` and `NATURAL [LEFT | RIGHT]
JOIN` join on the matching columns and deduplicate/coalesce the join columns
in `SELECT *` and unqualified column references (preferring the right table
on `RIGHT JOIN`, the left table otherwise). Duplicate unaliased table names
in a `FROM` / `JOIN` clause return error 1066.

**Subqueries and row constructors:** scalar subqueries, `[NOT] IN (select)`,
`[NOT] EXISTS (select)`, and quantified `expr op {ANY | SOME | ALL} (select)`
comparisons (with exact SQL three-valued `NULL` semantics across all comparison
operators) in the select list and in `WHERE`; derived tables in `FROM`.
Scalar, `IN` / `NOT IN` (including `NULL IN () -> FALSE` and `NULL NOT IN () ->
TRUE`), `ANY`/`SOME`/`ALL`, and `EXISTS` subqueries may all be correlated
(refer to the outer query) and may wrap `UNION`/`INTERSECT`/`EXCEPT` queries.
A correlated subquery runs for each outer row, in the statement's transaction:
it sees the transaction's own changes and the session's temporary tables. A
scalar subquery returning more than one row is error 1242. Row constructors
(`(a, b)` and `ROW(a, b)`) work in tuple comparisons (`=`, `<>`, `<=>`, `<`,
`<=`, `>`, `>=`), multi-column `IN` lists, and multi-column tuple `IN (SELECT ...)`
subqueries with MySQL lexicographic and 3VL `NULL` semantics (arity mismatch
returns error 1241).

**Set operations:** `UNION`, `INTERSECT`, and `EXCEPT` (each with `DISTINCT`
or `ALL`, defaulting to `DISTINCT`) are unified into the typed `ResolvedQuery`
pipeline (`SetOpKind`) and work anywhere a query is allowed: top-level
statements, derived tables, CTEs, views, `INSERT ... SELECT`,
`CREATE TABLE ... SELECT`, and `IN` / `EXISTS` / scalar subqueries.
`INTERSECT` binds tighter than `UNION` and `EXCEPT`; same-precedence chains
associate left-to-right, parenthesized branches support per-branch `ORDER BY` /
`LIMIT` / locking clauses, and a trailing `ORDER BY` (by column name, alias,
expression, or ordinal; table qualifiers return error 1250) and `LIMIT` /
`OFFSET` apply to the combined result. `INTERSECT` and `EXCEPT` implement
collation-aware multiset `NULL = NULL` semantics. Mismatched branch column
counts return error 1222.

**Common table expressions:** non-recursive `WITH name [(c1, ...)] AS (...)`
and recursive `WITH RECURSIVE name [(c1, ...)] AS (anchor UNION [ALL] recursive)`
CTEs, one or several, where later CTEs may reference earlier ones. Column-list
arity mismatches return error 1353; recursive iteration depth is bounded by
`@@SESSION.cte_max_recursion_depth` (default `1000`, raising error 3636 when
exceeded).

**Grouping:** `GROUP BY` expressions or select-list positions; `GROUP BY ... WITH ROLLUP` (with exact multi-level `DISTINCT` aggregates and `GROUPING(expr, ...)` bitmasks, error 3580 for non-grouped arguments); `HAVING` may use aggregates or select-list aliases (including non-aggregate `HAVING` filters). Aggregates directly inside `WHERE` or `GROUP BY` are refused with MySQL error 1111.
`ONLY_FULL_GROUP_BY` is enforced by default (MySQL errors 1140 for ungrouped
mixed aggregates and 1055 for non-grouped columns not functionally dependent on
a `PRIMARY KEY`, `UNIQUE NOT NULL` index, or top-level `WHERE col = literal`
constant; `ANY_VALUE(...)` suppresses it). When `ONLY_FULL_GROUP_BY` is
disabled (or a column is functionally dependent), non-grouped columns capture
the first row's value deterministically.

**Other notes:**

- `SELECT` without `FROM`, and `FROM DUAL`, evaluate expressions once.
- `ORDER BY` sorts `NULL` first ascending; `NULLS FIRST` / `NULLS LAST` are
  parsed and ignored.
- `FOR UPDATE` and `FOR SHARE` (or `LOCK IN SHARE MODE`) attach per-scan
  `ScanLock` metadata to the scans of their own query block (including
  subqueries, derived tables, views, and `UNION` branches) without over-locking
  other query blocks: see [How transactions behave](#how-transactions-behave).
  Multiple locking clauses in one `SELECT` (such as `FOR UPDATE OF a FOR SHARE
  OF b`) are supported. `OF name` limits the locking to the table named, as the
  query names it (its alias, if it has one); a name the query does not have is
  error 3568. Several names may be given (`OF a, b`). `NOWAIT` and
  `SKIP LOCKED` are supported.
- Without `DISTINCT`, `LIMIT` / `OFFSET` are applied before evaluating
  `SELECT`-list projection expressions so side-effecting expressions (such as
  `@n := @n + 1` or `SLEEP()`) are never evaluated for rows skipped by `OFFSET`
  or past `LIMIT`.
- `SQL_CALC_FOUND_ROWS` is accepted and ignored. `FOUND_ROWS()` returns the
  number of rows the previous `SELECT` returned.
- Table index hints (`{USE | FORCE | IGNORE} {INDEX | KEY} [FOR {JOIN | ORDER BY | GROUP BY}] (index_list)`)
  are supported on `SELECT` table references (`PRIMARY` names the primary key;
  `USE INDEX ()` disables index access and forces a table scan; unknown or
  `INVISIBLE` index names fail with error 1176; empty `FORCE INDEX ()` or
  `IGNORE INDEX ()` fails with error 1064). Optimizer comment hints
  (`/*+ ... */`) are not yet supported.
- `SELECT ... INTO @var1, @var2, ...` (including quoted `@'...'` / `` @`...` ``
  and `GROUP BY` queries) works both at top level and inside stored routines,
  enforcing MySQL errors 1222 (column/target count mismatch), 1172 (>1 row),
  1327 (undeclared target), and warning 1329 / `NOT FOUND` on 0 rows without
  modifying targets.
- `SELECT ... INTO OUTFILE 'path' [CHARACTER SET cs] [{FIELDS | COLUMNS} ...] [LINES ...]`
  exports query results, enforcing the `FILE` privilege, `--secure-file-priv`
  (error 1290), and `O_EXCL` creation (error 1086 if the file exists).
  `INTO DUMPFILE` is not supported.
- Queries can use the primary key and any `VISIBLE` secondary index for
  point lookups, `IN` lists, ranges (`=`, `<=>`, `<`, `<=`, `>`, `>=`,
  `BETWEEN`), `LIKE 'prefix%'`, `IS NULL` / `IS NOT NULL`, covering
  index-only scans (`Using index` in `EXPLAIN`), forward and reverse
  index-ordered `ORDER BY`/`LIMIT` elimination (`Backward index scan`), and
  single-seek ungrouped `MIN(col)` / `MAX(col)` (`Select tables optimized
  away`). Non-indexed `ORDER BY ... LIMIT` queries use a bounded top-K heap.

### INSERT

```
INSERT [IGNORE] [INTO] table [(column, ...)] VALUES (expr | DEFAULT, ...) [, (...)]
    [AS row_alias [(col_alias, ...)]]
    [ON DUPLICATE KEY UPDATE column = expr, ...]
INSERT [IGNORE] [INTO] table SET column = expr, ...
    [ON DUPLICATE KEY UPDATE column = expr, ...]
INSERT [IGNORE] [INTO] table [(column, ...)] SELECT ...
    [ON DUPLICATE KEY UPDATE column = expr, ...]
```

- A multi-row `INSERT` is all-or-nothing.
- `INSERT IGNORE` skips rows that conflict on the primary key or any `UNIQUE`
  secondary index.
- `ON DUPLICATE KEY UPDATE` applies to conflicts on the `PRIMARY KEY` and every
  `UNIQUE` secondary index (checked in index order: `PRIMARY` first, then
  secondary `UNIQUE` indexes by creation order) across `INSERT ... VALUES`,
  `INSERT ... SET`, and `INSERT ... SELECT`. Update expressions may reference
  existing columns, proposed values via `VALUES(col)` or MySQL 8.0 row/column
  aliases (`AS new` / `AS new(c1, ...)`), and update primary-key or indexed
  columns. Affected-row counts follow MySQL (`1` per inserted row, `2` per
  changed row, `0` per matched unchanged row); `LAST_INSERT_ID()` is preserved
  on updates and honours `LAST_INSERT_ID(expr)`.
- Omitted columns take their default, or `NULL`.

### REPLACE

```
REPLACE [INTO] [db.]table [(column, ...)] VALUES (expr | DEFAULT, ...) [, (...)]
REPLACE [INTO] [db.]table SET column = expr [, ...]
REPLACE [INTO] [db.]table [(column, ...)] SELECT ...
```

- Planned and executed through the normal DML pipeline with full primary-key and
  secondary-index maintenance.
- If a new row conflicts with one or more existing rows on the `PRIMARY KEY` or
  any `UNIQUE` secondary index, every conflicting row (and all of its secondary
  index entries) is locked and deleted before inserting the new row.
- Affected-row count follows MySQL (`1` for a pure insert; `1 + deleted` when
  existing rows are replaced).
- `AUTO_INCREMENT` draws from the table's counter and updates `LAST_INSERT_ID()`.
- Requires both `INSERT` and `DELETE` privileges on the target table (plus
  `SELECT` on source tables for `REPLACE ... SELECT`).

### UPDATE

```
UPDATE [LOW_PRIORITY] [IGNORE] table [[AS] alias] [index_hint ...]
    SET column = expr [, ...] [WHERE condition] [ORDER BY ...] [LIMIT count]

UPDATE [LOW_PRIORITY] [IGNORE] table_references
    SET target.column = expr [, ...] [WHERE condition]
```

Single-table `UPDATE` supports table aliases, simple single-table updatable
views, subqueries, primary-key updates, and primary/secondary index scans
(honouring `USE`/`FORCE`/`IGNORE INDEX` hints) for point, `IN`, range, prefix
`LIKE`, `IS [NOT] NULL`, and index-ordered `ORDER BY` scans (forward or
reverse), locking secondary index gaps and entries before clustered rows.

Multi-table `UPDATE` joins `table_references` (comma joins, `INNER`/`LEFT`/
`RIGHT`/`CROSS`/`NATURAL` joins, `ON`/`USING`, derived tables, and
simple updatable views), updates one or more target tables with expressions
referencing any joined table, deduplicates target updates per target alias,
maintains all secondary indexes, and fires `BEFORE`/`AFTER UPDATE` triggers.
Non-target joined tables take InnoDB `S`-locks under `REPEATABLE READ` (and
snapshot reads under `READ COMMITTED`). MySQL errors are enforced: `ORDER BY`
/ `LIMIT` on multi-table `UPDATE` (1221), duplicate table/alias (1066),
target table referenced directly in a subquery (1093), non-updatable target
view or derived table (1288), and primary-key updates on a base table
referenced under multiple target aliases (1706). `SET col = DEFAULT` is not
yet supported.

### DELETE

```
DELETE [LOW_PRIORITY] [QUICK] [IGNORE] FROM table [[AS] alias] [index_hint ...]
    [WHERE condition] [ORDER BY ...] [LIMIT count]

DELETE [LOW_PRIORITY] [QUICK] [IGNORE] tbl_name[.*] [, tbl_name[.*] ...]
    FROM table_references [WHERE condition]

DELETE [LOW_PRIORITY] [QUICK] [IGNORE] FROM tbl_name[.*] [, tbl_name[.*] ...]
    USING table_references [WHERE condition]
```

Single-table `DELETE` supports simple single-table updatable views,
subqueries, and primary/secondary index scans (honouring `USE`/`FORCE`/
`IGNORE INDEX` hints) for narrowed predicates and index-ordered `ORDER BY`
scans (forward or reverse).

Multi-table `DELETE` supports both `DELETE t1, t2 FROM ...` and `DELETE FROM
t1, t2 USING ...` (with optional `.*` suffixes), joins `table_references`
arbitrarily (including outer joins, self-joins, keyless tables, and simple
updatable views), deduplicates matched target rows, maintains secondary
indexes, fires `BEFORE`/`AFTER DELETE` triggers, and enforces MySQL errors
1066, 1093, 1109, 1221 (`ORDER BY`/`LIMIT`), and 1288.

### LOAD DATA

```
LOAD DATA [LOW_PRIORITY | CONCURRENT] INFILE 'path'
    [REPLACE | IGNORE]
    INTO TABLE [db.]table
    [CHARACTER SET charset_name]
    [{FIELDS | COLUMNS}
        [TERMINATED BY 'string']
        [[OPTIONALLY] ENCLOSED BY 'char']
        [ESCAPED BY 'char']]
    [LINES
        [STARTING BY 'string']
        [TERMINATED BY 'string']]
    [IGNORE n {LINES | ROWS}]
    [(col_name_or_@var, ...)]
    [SET col_name = {expr | DEFAULT}, ...]
```

- Server-side `LOAD DATA INFILE` is governed by `--secure-file-priv`
  (`ROODB_SECURE_FILE_PRIV` / `secure_file_priv` in `roodb.toml`; inspectable
  via `SELECT @@secure_file_priv`). By default it is `NULL`, which refuses
  `LOAD DATA INFILE` with error 1290. Setting it to a directory confines loads
  to canonical paths inside that directory; setting it to `""` allows any path.
- Streams records in bounded chunks, maintains all secondary indexes and
  `UNIQUE` constraints (`ERROR` / `REPLACE` / `IGNORE`), draws `AUTO_INCREMENT`
  from the table counter, emits MySQL warnings (`1261`, `1262`, `1263`, `1264`,
  `1366`) and OK info (`Records: N  Deleted: M  Skipped: S  Warnings: W`), and
  requires `INSERT` (plus `DELETE` for `REPLACE`) privileges.
- `LOAD DATA LOCAL INFILE` (`0xFB` client file transfer) is supported and
  matches MySQL 8.0 defaults: `@@GLOBAL.local_infile` defaults to `OFF`
  (refused with error 3948), can be enabled dynamically via
  `SET GLOBAL local_infile = ON`, requires the client to negotiate
  `CLIENT_LOCAL_FILES` (else error 1148), and requires `INSERT` (plus `DELETE`
  for `REPLACE`) without requiring `FILE`.

### Other statements

| Statement | Behaviour |
|-----------|-----------|
| `DO expr` | Evaluates and discards |
| `ANALYZE [NO_WRITE_TO_BINLOG \| LOCAL] TABLE t1 [, t2, ...]` | Computes table row/data size and per-index distinct-prefix cardinalities in `mysql.table_statistics` and `mysql.index_statistics` (used by `SHOW INDEX` and cost-based planning) for one or more tables in a single Raft batch; returns MySQL status rows (or `Error`/`Operation failed` rows for missing tables) |
| `CHECK TABLE [db.]t [, ...]` | Verifies every public secondary index against table rows in both directions (missing entries, orphan entries, non-empty payloads, duplicate `UNIQUE` prefixes); returns `OK` or `Corrupt` (and `Operation failed` on missing tables) |
| `CHECKSUM TABLE t` | Returns a fixed `OK` status row |
| `FLUSH ...` | Commits implicitly, enforces `LOCK TABLES` rules (1099/1100/1192), and requires `RELOAD` / `SUPER` (or the matching `FLUSH_TABLES` / `FLUSH_STATUS` / `FLUSH_OPTIMIZER_COSTS` / `FLUSH_USER_RESOURCES` dynamic privilege). `FLUSH PRIVILEGES` reloads `AclStore`. `FLUSH TABLE[S] WITH READ LOCK` acquires the global read lock (blocking concurrent writes, DDL, `LOCK TABLES ... WRITE`, and write commits in `"Waiting for global read lock"`, refusing self-writes/DDL with 1223 and calls under `LOCK TABLES` with 1192) until `UNLOCK TABLES` or disconnect |
| `RESET {QUERY CACHE \| PERSIST \| MASTER \| SLAVE \| REPLICA}` | Requires `RELOAD` privilege; accepted for compatibility |
| `ALTER CLUSTER REMOVE NODE id` | Takes a node out of the cluster. On the primary; requires `SUPER`. The node stops by itself. See [admin.md](admin.md#deployment-modes) |
| `ALTER CLUSTER SET PRIMARY id` | Hands the primary role to another voting node; returns when that node is the primary. On the primary; requires `SUPER`. Open transactions on the old primary are rolled back. If another node was elected instead (possible when the request reaches the chosen node late), the statement fails naming the node that leads now: repeat it there |
| `LOCK TABLE[S] t [[AS] alias] {READ [LOCAL] \| [LOW_PRIORITY] WRITE} [, ...]` | As MySQL's (see [Table locks](#table-locks)), including `mysql.time_zone*` system-table locking rule 1428 |
| `UNLOCK TABLE[S]` | Gives up the session's table locks and global read lock (`FLUSH TABLES WITH READ LOCK`), committing the open transaction if table locks were held |
| `KILL [CONNECTION \| QUERY] expr` | Accepts any integer expression (literals, `@var`, `CONNECTION_ID()`, arithmetic). `KILL QUERY` stops the statement the connection is running (error 1317, or `SLEEP` returns `1`). `KILL` and `KILL CONNECTION` end the connection, rolling back its transaction. A user may kill connections owned by their own `user@host` account; killing others requires `CONNECTION_ADMIN` or `SUPER`. Unknown `id` is error 1094, another account's 1095 |
| `XA {START\|BEGIN\|END\|PREPARE\|COMMIT [ONE PHASE]\|ROLLBACK\|RECOVER [CONVERT XID]}` | Full MySQL 8.0 XA state machine (1397/1398/1399/1400/1440). `XA PREPARE` persists the branch's changeset via Raft (`xa:*` keys) and detaches its locks so it survives both client disconnect and server restart; `XA COMMIT` atomically applies the changes and deletes the prepared marker in a single Raft proposal |
| `REPAIR TABLE`, `OPTIMIZE TABLE`, `CACHE INDEX`, `LOAD INDEX INTO CACHE`, `HELP` | InnoDB-compatible responses (`REPAIR`/`CACHE`/`LOAD INDEX` note rows; `OPTIMIZE` recreate + analyze + `OK`; `HELP` result set) with MySQL implicit-commit semantics |
| `CREATE/ALTER/DROP EVENT`, `SHOW EVENTS`, `SHOW CREATE EVENT`, `CREATE/DROP TABLESPACE`, `ALTER VIEW/PROCEDURE/FUNCTION` | Raft-persisted catalog metadata (`event_scheduler` defaults to `OFF`), implicit commits, and `SHOW TRIGGERS`/`SHOW CREATE TRIGGER`/`SHOW OPEN TABLES`/`SHOW ENGINE`/`SHOW PROFILE[S]`/`SHOW MASTER\|SLAVE\|BINLOG` metadata queries |
| `HANDLER` | Not supported |

### Table locks

`LOCK TABLES` behaves as in MySQL 8.0:

- **What it does first.** It commits the open transaction and gives up
  the table locks the session held. Then it locks every table named, or
  none (a missing table is 1146, an alias given twice 1066; a temporary
  table may be named, once - twice is 1137 - and needs no lock). In a read-only session
  (`transaction_read_only`), `WRITE` is 1792.
- **What others may do.** `READ` lets other sessions read the table, lock
  it `READ` and read it `FOR SHARE`. Writers, `FOR UPDATE`, `LOCK TABLES
  ... WRITE` and schema changes wait (up to `lock_wait_timeout`, then
  1205). `WRITE` lets others read only the definition (`SHOW CREATE
  TABLE`, `SHOW COLUMNS`).
- **What the session may do.** A statement may use only the tables locked,
  under the name each was locked as (its alias, if it has one); each lock
  serves one use in a statement. A table used twice needs a second lock
  under an alias: `LOCK TABLES t WRITE, t AS x READ` allows `INSERT INTO
  t SELECT ... FROM t AS x`. Anything else is 1100 "Table 'x' was not
  locked with LOCK TABLES". A table locked `READ` cannot be written or read
  `FOR UPDATE`: 1099. All 1100 errors come before any 1099. `WITH` queries,
  derived tables, temporary tables and `information_schema` need no lock.
- **Views, triggers, and stored functions.** A view's lock brings a lock on
  each table it reads (`WRITE` if the view is locked `WRITE`, for the tables
  its query joins, through the views it joins; a table it reads only in a
  subquery, and every table of a grouped or `DISTINCT` view, is locked `READ`),
  plus any tables read or written by stored functions invoked by the view (or
  nested views). A table locked `WRITE` brings locks on the tables its triggers
  and any stored functions they call use: `WRITE` where written, `READ` where
  only read. Statements under `LOCK TABLES` that directly call stored functions
  verify that every table those functions access is locked (1100 / 1099).
- **Schema changes.** Under `WRITE` a table can be altered, truncated,
  indexed, renamed (the lock moves to the new name) and dropped (its lock
  goes; the name stays locked to others until `UNLOCK TABLES`). Dropping
  the last locked table ends table locks, as `UNLOCK TABLES` would (the
  tables a locked view reads count; the view itself does not). Under
  `READ` these are 1099. `FLUSH TABLES` needs every locked table `WRITE`,
  `FLUSH TABLE t` needs `t` locked `WRITE` (1099, or 1100 if not locked;
  a temporary table too). Creating a table is 1100, `CREATE TABLE ...
  SELECT` included (a temporary one may be). A trigger is created or
  dropped only on a table locked `WRITE` (1100, 1099). Creating or
  dropping views, routines or databases, and `FLUSH TABLES WITH READ
  LOCK`, are 1192. Account statements and `FLUSH PRIVILEGES` are 1100 for
  `user`. A stored function's body, as a procedure's, may not lock or
  unlock tables (1314).
- **How locks end.** `UNLOCK TABLES` gives them up and commits the open
  transaction, but only if locks were held. Starting a transaction (`BEGIN`,
  `START TRANSACTION`), another `LOCK TABLES`, `COM_RESET_CONNECTION` and
  disconnecting also end them. `COMMIT` and `ROLLBACK` do not.
- **Syntax.** `READ LOCAL` is `READ`. `LOW_PRIORITY WRITE` is `WRITE`, with
  warning 1287. Neither statement can be prepared (1295) or be in a stored
  routine (1314).
- **Clusters.** On a secondary, `WRITE` is 1290. `READ` keeps nothing from
  the primary's writes; instead the session reads one snapshot, taken at
  `LOCK TABLES`, until `UNLOCK TABLES`. When a primary stops leading, the
  sessions on it holding table locks or `GET_LOCK` locks are disconnected.
- **Privileges.** `SELECT` on each table named (the `LOCK TABLES`
  privilege is not separate).

## Expressions & Operators

### Operators

| Category | Operators |
|----------|-----------|
| Arithmetic | `+` `-` `*` `/` `DIV` `%` `MOD`, unary `-` `+` |
| Comparison | `=` `!=` `<>` `<` `<=` `>` `>=` `<=>` |
| Logical | `AND` `&&` `OR` `\|\|` `XOR` `NOT` `!` |
| Bitwise | `&` `\|` `^` `~` `<<` `>>` |
| Pattern | `[NOT] LIKE` (with `ESCAPE`), `[NOT] REGEXP`, `[NOT] RLIKE` |
| Assignment | `@var := expr` |

`||` is logical OR by default, or string concatenation when `PIPES_AS_CONCAT`
(or `ANSI`) is set in `sql_mode`. `/` performs exact `DECIMAL` division on
exact numeric operands (scale `dividend_scale + @@div_precision_increment`,
default increment `4`, half-away-from-zero rounding) and floating-point
division when either operand is `FLOAT`/`DOUBLE`. Division or modulo by zero
yields `NULL`. Integer arithmetic that overflows 64 bits is an error (1690).

### Other expressions

| Expression | Description |
|------------|-------------|
| `IS [NOT] NULL` | Null test |
| `IS [NOT] TRUE`, `IS [NOT] FALSE`, `IS [NOT] UNKNOWN` | Truth tests |
| `[NOT] IN (value, ...)`, `[NOT] IN (select)` | Membership |
| `[NOT] BETWEEN x AND y` | Inclusive range |
| `[NOT] EXISTS (select)`, `(select)` | Subqueries |
| `CASE WHEN c THEN r ... [ELSE r] END`, `CASE x WHEN v THEN r ... END` | |
| `CAST(expr AS type)`, `CONVERT(expr, type)` | Types: `SIGNED`, `UNSIGNED`, `CHAR[(n)]`, `BINARY`, `DECIMAL(p,s)`, `DOUBLE`, `FLOAT`, `DATE`, `DATETIME`, `TIME`, `JSON` |
| `CONVERT(expr USING charset)`, `expr COLLATE name`, `_charset'text'` | Real charset/collation conversion, explicit collation override (coercibility 0), and charset introducer (coercibility 4); incompatible mixes return MySQL error 1267/1271 |
| `BINARY expr` | Cast to binary |
| `expr + INTERVAL n unit`, `expr - INTERVAL n unit` | Units: `MICROSECOND`, `SECOND`, `MINUTE`, `HOUR`, `DAY`, `WEEK`, `MONTH`, `QUARTER`, `YEAR` |
| `EXTRACT(unit FROM expr)` | Single units only |
| `SUBSTRING(s FROM p [FOR n])`, `TRIM([LEADING \| TRAILING \| BOTH] [x FROM] s)` | Standard forms |
| `json -> 'path'`, `json ->> 'path'` | `JSON_EXTRACT`, and `JSON_UNQUOTE(JSON_EXTRACT(...))` |
| `@name` | User variable; `NULL` if never set |

Not supported: compound interval units (`DAY_HOUR`, `HOUR_MINUTE`, ...).

### Comparison rules

- **Strings compare according to their resolved collation** (default
  `utf8mb4_0900_ai_ci`: UCA 9.0.0 accent-insensitive, case-insensitive,
  `NO PAD`), in `=`, `<=>`, `<`, `BETWEEN`, `IN`, `LIKE`, `CASE`, `ORDER BY`,
  `GROUP BY`, `DISTINCT`, `JOIN`, `UNION`, `WINDOW`, `MIN`/`MAX`, `COUNT(DISTINCT)`,
  and string comparison functions (`STRCMP`, `GREATEST`, `LEAST`, `FIELD`,
  `FIND_IN_SET`, `LOCATE`, `INSTR`, `NULLIF`). Supported charsets are
  `utf8mb4` (`utf8mb4_0900_ai_ci`, `utf8mb4_0900_as_ci`, `utf8mb4_0900_as_cs`,
  `utf8mb4_bin`, `utf8mb4_general_ci`, `utf8mb4_unicode_ci`), `utf8mb3`/`utf8`,
  `latin1` (including `latin1_swedish_ci`, `latin1_general_ci`, `latin1_general_cs`,
  `latin1_bin`, `latin1_danish_ci`, `latin1_german1_ci`, `latin1_german2_ci`),
  `ascii`, `binary`, `utf16`, `utf32`, `ucs2`, `koi8r`, `latin2`, `cp1251`
  (including `cp1251_general_cs`), `cp1250`, `latin5`, `cp866`, and `filename`
  (with exact `NO PAD` vs `PAD SPACE` trailing-space semantics). `BLOB` / `BINARY` / `VARBINARY` columns always
  compare byte-wise (`binary`). Incompatible collation mixes raise MySQL
  error 1267 or 1271.
- **A number is not converted for comparison with a string**:
  `1 = '1'` is false and `WHERE int_column = '1'` matches nothing. Compare
  like with like, or `CAST`. (Arithmetic does convert: `1 + '1'` is `2`.)
- A value compared with a single-column primary key is put in the key's
  type first, as MySQL does: `WHERE int_pk = 1.0` and `WHERE int_pk = '1'`
  find row 1, `WHERE int_pk > 2.5` starts at 3. Keys of every type
  (`DOUBLE`, `DECIMAL`, `TIMESTAMP`, ...) are stored in the order of their
  values, so ranges on them work.
- `LIKE`: `%` matches any run of characters, `_` one character; `\` or the
  `ESCAPE` character quotes them.

### NULL semantics

- Arithmetic and comparison with `NULL` give `NULL`; `<=>` treats two
  `NULL`s as equal.
- `FALSE AND NULL` is `FALSE`, `TRUE AND NULL` is `NULL`; `TRUE OR NULL` is
  `TRUE`, `FALSE OR NULL` is `NULL`.
- `x IN (...)` is `NULL` when `x` is `NULL`, or when nothing matches and the
  list contains `NULL`. `BETWEEN` with a `NULL` operand is `NULL`.
- Aggregates ignore `NULL`s; `COUNT(*)` counts rows. `NULL`s form one group
  in `GROUP BY` and are equal for `DISTINCT`.

## Literals

| Type | Syntax |
|------|--------|
| Null | `NULL` |
| Boolean | `TRUE` `FALSE` |
| Integer | `123` `-456` |
| Decimal / float | `1.5` `.5` `1e10` `1.5e-2` |
| String | `'text'` `"text"`; `''` or `\'` for a quote; adjacent literals concatenate |
| Hexadecimal | `X'41'` `0x41` (a byte string; a number in arithmetic) |
| Bit | `b'101'`, `0b101` |
| Date and time | `DATE '2024-01-02'`, `TIME '03:04:05'`, `TIMESTAMP '2024-01-02 03:04:05'`, or plain strings in those formats |

`N'text'` is not accepted.

## Functions

Calling a name that is neither listed here nor a stored function is an
error (`unknown function`). Descriptions are given where the behaviour is
not the MySQL function of the same name in the obvious way.

### Control flow and NULL handling

`IF(c, a, b)`, `IFNULL(a, b)`, `NULLIF(a, b)`, `COALESCE(a, ...)`,
`ISNULL(a)`, `GREATEST(a, ...)`, `LEAST(a, ...)`

`IF`, `CASE`, `IFNULL` and `COALESCE` evaluate only the arguments they
need: `COALESCE` stops at the first that is not `NULL`.

### String

| Functions | |
|-----------|---|
| `CONCAT`, `CONCAT_WS` | `CONCAT` is `NULL` if any argument is `NULL` |
| `LENGTH` / `LEN` / `OCTET_LENGTH`, `CHAR_LENGTH` / `CHARACTER_LENGTH`, `BIT_LENGTH` | Bytes, characters, bits |
| `UPPER` / `UCASE`, `LOWER` / `LCASE` | |
| `SUBSTRING` / `SUBSTR` / `MID`, `SUBSTRING_INDEX`, `LEFT`, `RIGHT` | |
| `TRIM`, `LTRIM`, `RTRIM`, `LPAD`, `RPAD`, `SPACE`, `REPEAT`, `REVERSE` | |
| `REPLACE`, `INSERT` | |
| `LOCATE` / `POSITION`, `INSTR`, `FIELD`, `ELT`, `FIND_IN_SET`, `MAKE_SET`, `EXPORT_SET` | |
| `STRCMP`, `REGEXP(s, pattern)`, `REGEXP_LIKE`, `REGEXP_INSTR`, `REGEXP_SUBSTR`, `REGEXP_REPLACE` | Full MySQL 8.0 regex family (flags `c`/`i`/`m`/`n`/`u`, 1-based Unicode positions, `\1`..`\9` backreferences, errors 1210/3685) |
| `ASCII` / `ORD`, `CHAR`, `HEX`, `UNHEX`, `BIN`, `OCT`, `CONV` | |
| `FORMAT`, `QUOTE`, `WEIGHT_STRING`, `CHARSET`, `COLLATION`, `COERCIBILITY` | `WEIGHT_STRING` returns collation sort-key weights; `CHARSET`/`COLLATION`/`COERCIBILITY` inspect expression collation attributes |
| `TO_BASE64`, `FROM_BASE64` | |

### Numeric

`ABS`, `SIGN`, `MOD`, `CEIL` / `CEILING`, `FLOOR`, `ROUND`, `TRUNCATE`,
`POW` / `POWER`, `SQRT`, `EXP`, `LN`, `LOG`, `LOG2`, `LOG10`, `PI`,
`RADIANS`, `DEGREES`, `SIN`, `COS`, `TAN`, `COT`, `ASIN`, `ACOS`, `ATAN` /
`ATAN2`, `RAND`, `CRC32`, `BIT_COUNT`

### Date and time

| Functions | |
|-----------|---|
| `NOW` / `CURRENT_TIMESTAMP` / `LOCALTIME` / `LOCALTIMESTAMP`, `CURDATE` / `CURRENT_DATE`, `CURTIME` / `CURRENT_TIME`, `SYSDATE` | Current date and time (`NOW()` and relatives are fixed once at statement start and honour `SET timestamp`; `SYSDATE()` reads the live wall clock on each evaluation) |
| `UTC_DATE`, `UTC_TIME`, `UTC_TIMESTAMP`, `UNIX_TIMESTAMP`, `FROM_UNIXTIME` | |
| `DATE`, `TIME`, `TIMESTAMP`, `YEAR`, `QUARTER`, `MONTH`, `DAY` / `DAYOFMONTH`, `HOUR`, `MINUTE`, `SECOND`, `MICROSECOND` | Parts & 1-/2-arg `TIMESTAMP(expr [, expr2])` |
| `DAYOFWEEK`, `DAYOFYEAR`, `WEEKDAY`, `DAYNAME`, `MONTHNAME`, `WEEK`, `WEEKOFYEAR`, `YEARWEEK`, `LAST_DAY` | |
| `DATE_ADD` / `ADDDATE`, `DATE_SUB` / `SUBDATE`, `ADDTIME`, `SUBTIME`, `TIMESTAMPADD` | With `INTERVAL n unit` |
| `DATEDIFF`, `TIMEDIFF`, `TIMESTAMPDIFF`, `PERIOD_ADD`, `PERIOD_DIFF` | |
| `DATE_FORMAT`, `TIME_FORMAT`, `STR_TO_DATE`, `GET_FORMAT` | |
| `TO_DAYS`, `FROM_DAYS`, `TO_SECONDS`, `SEC_TO_TIME`, `TIME_TO_SEC`, `MAKEDATE`, `MAKETIME`, `CONVERT_TZ` | |

### JSON

`JSON_ARRAY`, `JSON_OBJECT`, `JSON_QUOTE`, `JSON_UNQUOTE`, `JSON_EXTRACT`,
`JSON_VALUE` (including `RETURNING <type> [CHARSET cs] [ON EMPTY|ERROR]` and
errors 3141/3143), `JSON_KEYS`, `JSON_TYPE`, `JSON_VALID`, `JSON_LENGTH`,
`JSON_DEPTH`, `JSON_PRETTY`, `JSON_STORAGE_SIZE`, `JSON_STORAGE_FREE`,
`JSON_SET`, `JSON_INSERT`, `JSON_REPLACE`, `JSON_REMOVE`,
`JSON_ARRAY_APPEND`, `JSON_ARRAY_INSERT`, `JSON_MERGE_PRESERVE`,
`JSON_MERGE_PATCH`, `JSON_CONTAINS`, `JSON_CONTAINS_PATH`, `JSON_SEARCH`,
`JSON_OVERLAPS`, `JSON_SCHEMA_VALID`, `JSON_SCHEMA_VALIDATION_REPORT` (enforces
error 3853 for non-object schemas and checks the schema's `type`). JSON values
display in canonical MySQL 8.0 format (`", "` / `": "` spacing, object keys
sorted by `(byte_len, byte_order)`), compare against SQL scalars in `=` / `IN`
expressions, auto-wrap non-arrays for `$[0]`, and enforce strict MySQL 8.0
validation errors: 3140 (invalid JSON text or non-string scalar into `JSON`
column), 3141 (invalid JSON text argument), 3143 (invalid path), 3144 (binary
charset), 3146 (invalid scalar argument type), 3151 (object key > 65535 bytes),
3152 (`JSON` column indexing only via generated columns), 3154 (invalid
`one`/`all` mode), and 3156 (invalid JSON-to-integer coercion). `CAST(temporal
AS JSON)` and `CAST(x'...' AS JSON)` produce JSON string / base64-opaque
values.

### Hashing, encryption, compression

`MD5`, `SHA` / `SHA1`, `SHA2`, `AES_ENCRYPT`, `AES_DECRYPT`,
`RANDOM_BYTES`, `COMPRESS`, `UNCOMPRESS`, `UNCOMPRESSED_LENGTH`

### Network and identifiers

`INET_ATON`, `INET_NTOA`, `INET6_ATON`, `INET6_NTOA`, `IS_IPV4`, `IS_IPV6`,
`UUID`, `UUID_SHORT`

### Spatial

`ST_GeomFromText` / `ST_GeometryFromText`, `ST_GeometryFromWKB`,
`ST_PointFromWKB`, `ST_LineStringFromWKB`, `ST_PolyFromWKB` /
`ST_PolygonFromWKB`, `ST_X`, `ST_Y`, `ST_NumPoints`, `ST_Length`,
`ST_Area`, `POINT(x, y)`. There is no `ST_AsText` or `ST_Distance`.

### Session and information

| Function | |
|----------|---|
| `DATABASE()` / `SCHEMA()` | Selected database |
| `USER()`, `CURRENT_USER()`, `CURRENT_ROLE()`, `SESSION_USER()`, `SYSTEM_USER()` | |
| `VERSION()` | `8.0.0-RooDB` |
| `CONNECTION_ID()` | |
| `LAST_INSERT_ID()` | First `AUTO_INCREMENT` value generated by the session's last statement that generated one |
| `ROW_COUNT()` | Rows affected by the previous statement |
| `FOUND_ROWS()` | Rows returned by the previous `SELECT` |
| `SLEEP(n)` | Waits `n` seconds (fractions allowed) and returns `0`; returns `1` if interrupted first: `KILL QUERY`, `KILL`, the client disconnecting, or a TDS client's cancel or query timeout. `NULL` or negative is error 1210 |
| `BENCHMARK(n, expr)` | Returns `0` |
| `GET_LOCK(name, timeout)`, `RELEASE_LOCK`, `RELEASE_ALL_LOCKS`, `IS_FREE_LOCK`, `IS_USED_LOCK` | User-level locks, as MySQL's: exclusive, owned by the connection, kept across `COMMIT` and `ROLLBACK`, released by `RELEASE_LOCK` (once per `GET_LOCK` of the name), `RELEASE_ALL_LOCKS` (returns how many), `COM_RESET_CONNECTION` or disconnect. `GET_LOCK` waits for a name another connection holds (State `User lock`) up to `timeout` seconds (rounded; NULL is 0, negative for ever): 1 if taken, 0 at the timeout; 3058 if the wait would close a cycle of waits, 1317 if killed. Names ignore letter case; bytes (a hex literal) name a lock if they are UTF-8 text; empty, NULL or not text is 3057, over 64 characters 4163; a wrong number of arguments is 1582 (as for `SLEEP`). Locks of one node only |

### Aggregate

| Function | |
|----------|---|
| `COUNT(*)`, `COUNT([DISTINCT] expr)` | |
| `SUM([DISTINCT] expr)`, `AVG([DISTINCT] expr)` | |
| `MIN(expr)`, `MAX(expr)` | |
| `GROUP_CONCAT([DISTINCT] expr [, expr ...] [ORDER BY expr [ASC \| DESC], ...] [SEPARATOR 'sep'])` | Multi-arg concatenation (skipping rows where any arg is `NULL`), collation-aware `ORDER BY`, `DISTINCT`, custom separator |
| `BIT_AND`, `BIT_OR`, `BIT_XOR` | |
| `STD` / `STDDEV` / `STDDEV_SAMP`, `STDDEV_POP`, `VARIANCE` / `VAR_POP`, `VAR_SAMP` | `STD` and `STDDEV` compute the sample deviation |
| `ANY_VALUE(expr)` | |
| `GROUPING(expr [, expr ...])` | Returns a bitmask identifying super-aggregate `NULL`s produced by `GROUP BY ... WITH ROLLUP`; arguments not in `GROUP BY` fail with MySQL error 3580 |
| `JSON_ARRAYAGG(expr)`, `JSON_OBJECTAGG(key, value)` | Returns `NULL` on empty input; `JSON_OBJECTAGG` rejects `NULL` keys with MySQL error 3158 (`SQLSTATE 22032`) |

### Window

```
function(...) OVER (
    [PARTITION BY expr, ...]
    [ORDER BY expr [ASC | DESC], ...]
    [{ROWS | RANGE} {frame_start | BETWEEN frame_start AND frame_end}]
)
```

`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST`, `NTILE(n)`,
`LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE(expr, n)`, and the
aggregates `SUM`, `COUNT`, `AVG`, `MIN`, `MAX`, `STD`, `STDDEV`, `STDDEV_POP`,
`STDDEV_SAMP`, `VARIANCE`, `VAR_POP`, `VAR_SAMP`. Window functions may appear at
the top level of the `SELECT` list, nested inside scalar expressions (such as
`ROUND(PERCENT_RANK() OVER (...), 4)` or `v - AVG(v) OVER (...)`), and over
post-aggregate expressions.

Frame bounds support `UNBOUNDED PRECEDING`, `n PRECEDING`, `CURRENT ROW`,
`n FOLLOWING`, and `UNBOUNDED FOLLOWING` for both `ROWS` and numeric `RANGE`
frames (evaluated in O(N) time with prefix sums and monotonic deques). When no
explicit frame is specified, MySQL 8.0 defaults apply: `RANGE BETWEEN UNBOUNDED
PRECEDING AND CURRENT ROW` when `ORDER BY` is present (running totals with peer
inclusion), and the whole partition otherwise. Named windows
(`WINDOW w AS (...)`, `OVER w`, `OVER (w ORDER BY ...)`, and window inheritance
with cycle detection) are supported.

## Transaction Control

| Statement | Description |
|-----------|-------------|
| `BEGIN [WORK]`, `START TRANSACTION [mode [, mode] ...]` | Start a transaction. If one is open it is committed first. (Over the TDS endpoint transactions nest instead, as in T-SQL: see [TDS driver shims](#tds-driver-shims).) Modes: `READ ONLY`, `READ WRITE` (not both), `WITH CONSISTENT SNAPSHOT` (under `REPEATABLE READ` the transaction takes its snapshot at once rather than at its first read; at another level it is ignored, with warning 138, as in MySQL) |
| `COMMIT [WORK] [AND [NO] CHAIN] [[NO] RELEASE]` | Commit (without an open transaction, no effect). `AND CHAIN` opens a new transaction with the same isolation level and access mode; `RELEASE` closes the connection after the reply (not with `AND CHAIN`). Without either, `completion_type` decides: `NO_CHAIN` (0, the default), `CHAIN` (1) or `RELEASE` (2) |
| `ROLLBACK [WORK] [AND [NO] CHAIN] [[NO] RELEASE]` | Discard the transaction's changes; `AND CHAIN` and `RELEASE` as for `COMMIT` |
| `SET [scope] autocommit = value` | See below |
| `SET [scope] {transaction_isolation \| transaction_read_only \| completion_type} = value` | As MySQL's variables: see [SET](#set) |
| `SET [GLOBAL \| SESSION \| LOCAL] TRANSACTION characteristic [, characteristic]` | `ISOLATION LEVEL {READ UNCOMMITTED \| READ COMMITTED \| REPEATABLE READ \| SERIALIZABLE}`, `READ ONLY`, `READ WRITE` (each at most once). Without a scope, for the next transaction only: refused inside one (1568), and kept until a transaction ends by `COMMIT`, `ROLLBACK` or an implicit commit, or until a statement outside a transaction that uses a table has run (it is a transaction of its own); one refused before it used a table (1792, say), or that used none, leaves it, as in MySQL. A `SESSION` value set afterwards (by `SET SESSION TRANSACTION` or `SET SESSION transaction_isolation` / `transaction_read_only`) replaces it for that characteristic. `SESSION` for this session's next transactions, allowed inside one; `GLOBAL` (requires `SUPER` or `SYSTEM_VARIABLES_ADMIN`) for sessions that start later |

The same statements run in procedure bodies, and as prepared statements
but for `BEGIN`, `START TRANSACTION` and the savepoint statements, which
cannot be prepared (1295), as in MySQL.

A `READ ONLY` transaction (`START TRANSACTION READ ONLY`, or
`transaction_read_only` set for the session or the next transaction)
changes no table but the session's temporary ones, as in MySQL: `INSERT`,
`UPDATE`, `DELETE`, `REPLACE` and `LOAD DATA` into a lasting table, even
of no rows, and `SELECT ... FOR UPDATE` of one fail with error 1792
(SQLSTATE 25006); `FOR SHARE` reads are allowed. So do `CREATE TEMPORARY
TABLE` and `DROP TEMPORARY TABLE`. Any other schema change (to a temporary
table too: `DROP TABLE`, `ALTER TABLE`, `TRUNCATE TABLE`, `CREATE INDEX`),
views, `CREATE TABLE ... SELECT` and the account statements (`CREATE`,
`DROP`, `ALTER USER`, `SET PASSWORD`, `GRANT`, `REVOKE`) commit the open
transaction first and are then refused if the session is read-only. The
OK and EOF packets of a read-only transaction carry the
`SERVER_STATUS_IN_TRANS_READONLY` flag (0x2000).

| Savepoint statement | Effect |
|---------------------|--------|
| `SAVEPOINT name` | Remember where the transaction is. Outside a transaction it does nothing. Setting a name again moves it after the others. Names are not case-sensitive |
| `ROLLBACK [WORK] TO [SAVEPOINT] name` | Undo the changes made since the savepoint (temporary tables' rows too); the savepoint stays, those set after it go. Row locks, metadata locks and the transaction's snapshot are kept, as in InnoDB. A name that is not set: error 1305 (42000) |
| `RELEASE SAVEPOINT name` | Forget the savepoint and those set after it; the changes stay. 1305 if it is not set |

`COMMIT`, `ROLLBACK` and implicit commits drop every savepoint. A
procedure's savepoints are its caller's; a trigger's are its own: those it
sets are gone when it ends, and it cannot roll back to one set outside it
(as a stored function's in MySQL).

### How transactions behave

- **Writes are buffered until `COMMIT`.** Other sessions never see
  uncommitted changes. `COMMIT` applies all of a transaction's changes
  atomically, or none.
- **A statement is atomic.** A statement that fails leaves nothing behind,
  including what its triggers did. Inside a transaction the statements
  before it keep their changes, and the transaction stays open (a deadlock
  rolls back the whole transaction).
- **Reads see a snapshot.** A statement reads the database as it was
  when it began: what other sessions commit while it runs, however long,
  does not show (rows changed or deleted meanwhile show as they were).
  - Under `REPEATABLE READ` (the default) a transaction's plain reads all
    see one snapshot, as with InnoDB: its first plain read of a table
    (a temporary one too) takes it, or `START TRANSACTION WITH CONSISTENT
    SNAPSHOT` does. Rows other sessions commit after it do not show, and a
    row read twice reads the same. The transaction's own changes show over
    the snapshot, so a row it has changed shows as it changed it, even if
    another session committed a change to it after the snapshot. A
    statement that reads no table (`SELECT 1`) takes no snapshot.
  - Statements that change rows, and locking reads (`FOR UPDATE`, `FOR
    SHARE`), work on rows as they are now and take no snapshot.
  - Under `SERIALIZABLE`, inside a transaction (`BEGIN`, or autocommit
    off; `READ ONLY` too) every plain read is a locking read `FOR SHARE`,
    as in InnoDB: it reads the rows as they are now and locks them, and
    the gaps around them, against other sessions' changes until the
    transaction ends, in subqueries and views too (not in `UPDATE`,
    `DELETE` or `INSERT ... SELECT`). Outside a transaction a read is as
    under `REPEATABLE READ` and locks nothing. On a secondary, which
    takes no locks, a `SERIALIZABLE` transaction reads one snapshot, as
    under `REPEATABLE READ`.
  - Under `READ COMMITTED` every statement takes a snapshot of its own: a
    row read twice in one transaction can differ, and new rows can appear.
  - Under `READ UNCOMMITTED` a plain read takes no snapshot: it reads the
    rows as they are, with what other sessions have changed and not yet
    committed (inserted, updated, deleted; also through indexes), and its
    own changes over those. Another session's rollback takes its changes
    away again. Changes and locking reads are as under `READ COMMITTED`.
  - A table whose definition has changed since the transaction's snapshot
    was taken (`ALTER TABLE`, `TRUNCATE`, `CREATE INDEX`, or a table
    created since) cannot be read through it: error 1412, as in InnoDB.
    A change of names or defaults only (`RENAME COLUMN`, `ALTER COLUMN
    ... SET DEFAULT`, `RENAME INDEX`, index visibility, constraints) does
    not count. `SHOW CREATE TABLE`, `SHOW INDEX`, `CHECK TABLE`, `ANALYZE
    TABLE` and `EXPLAIN` show the definition as it is now.
    The transaction stays open, and may still change the table. (A table
    the transaction has already used cannot be changed meanwhile: the
    schema change waits for the transaction to end.)
  - On a secondary, a statement reading a table that the
  primary drops or truncates meanwhile (or while the secondary installs a
  snapshot of the primary) fails with error 1412 rather than read it
  half gone.
- **Writers lock rows and wait for each other.** `UPDATE` and `DELETE` take
  an exclusive lock on each row they examine; `INSERT` into a table with a
  primary key locks the new row's key. A statement that needs a row locked
  by another transaction waits until that transaction commits or rolls
  back, then works on the row as it then stands (so `v = v + 1` from two
  sessions adds two). Locks are held until the transaction ends. A plain
  `SELECT` takes no locks and never waits.
  - Rows are locked as they are scanned: an `UPDATE` or `DELETE` that
    cannot find its rows by primary key examines, and locks, every row of
    the table.
  - A statement that reads a range also waits for rows other transactions
    are inserting into it, and for an `UPDATE` that moves a row into it by
    changing its primary key. A deadlock inside a stored procedure or
    trigger is a deadlock like any other: error 1213, transaction rolled
    back.
  - **What was read stays as it was** (`REPEATABLE READ`, the default).
    Besides the rows, the statement locks the gaps it read against
    inserts: a scan locks the whole table, so no row can be added until
    the transaction ends; a primary-key lookup that finds nothing locks
    the gap between the neighbouring rows, so the missing row (or any
    other in that gap) cannot be inserted by someone else. (A deleted
    row is no neighbour: the gap reaches to the live rows around it.)
    Gap locks never
    make another reader of the same gap wait; they only make inserts wait.
  - Under `READ COMMITTED` there are no gap locks, and a row that was
    examined but did not match the `WHERE` is unlocked again at once.
  - **Locking reads.** `SELECT ... FOR UPDATE` locks the rows it reads
    exclusively, `FOR SHARE` in shared mode (other `FOR SHARE` readers do
    not wait; writers do). A locking read waits for rows another
    transaction has locked and returns the latest committed rows, not the
    statement's snapshot; it locks the range it read like `UPDATE` does.
    With `NOWAIT` it fails at once (error 3572) instead of waiting; with
    `SKIP LOCKED` it leaves locked rows out of the result. Rows are locked
    where the tables are read: rows that a `WHERE` on a non-key column
    rejects may be locked too. Outside a transaction the locks last only
    until the statement returns. The same holds for a locking read in a
    stored procedure's body.
  - A `UNION` reads in the open transaction like any other query: it sees
    the transaction's own uncommitted rows.
  - Table locks (`LOCK TABLES`): see below.
- **A duplicate key is reported by the statement.** An `INSERT` whose
  primary key already exists fails with error 1062 when it runs. If the
  existing row belongs to a transaction that has not finished, the insert
  waits to see whether it commits.
- **Deadlock.** If sessions wait for each other in a cycle (through rows,
  tables or `GET_LOCK` names), one wait is ended, chosen as MySQL chooses
  among metadata lock waits: the lightest loses, a wait for a row or a
  table's data being lighter than one for a user lock (`GET_LOCK`), which
  is lighter than a schema change's; on a tie, the request that would
  close the cycle. Its statement fails with error 1213 (SQLSTATE 40001)
  and its whole transaction is rolled back (a `GET_LOCK` fails with 3058
  instead, and nothing is rolled back); the others wait on. Retry it.
  With `SET GLOBAL innodb_deadlock_detect = OFF` (requires `SUPER` or `SYSTEM_VARIABLES_ADMIN`; `ON` is the
  default) a request for a row lock does not look for a cycle: the waits
  in it end by the lock wait timeout. Cycles through tables and `GET_LOCK`
  names are still found, as in MySQL.
- **Lock wait timeout.** A statement that waits longer than
  `innodb_lock_wait_timeout` seconds (default 50; `SET [SESSION | GLOBAL]
  innodb_lock_wait_timeout = n`; the global form needs `SUPER` or `SYSTEM_VARIABLES_ADMIN`) fails with
  error 1205. Only that statement
  fails; the transaction stays open.
- **A lock wait can be interrupted.** `KILL QUERY`, `KILL`, the client
  disconnecting, or a TDS client's cancel ends a statement waiting for a
  row or metadata lock at once, with error 1317 (as for `KILL QUERY`, only
  the statement is undone and the transaction stays open).
- **Tables stay as they are under a transaction.** Every statement locks
  the tables and views it uses against change (a shared metadata lock),
  for its transaction, or for itself if it runs in none. A statement that
  changes the schema (`CREATE`, `ALTER`, `DROP` of a table, index, view,
  trigger or database) waits until every transaction that has used the
  table has ended, and while it waits, statements that come to the table
  after it wait behind it. Such a wait is bounded by `lock_wait_timeout`
  seconds (default 31536000, a year, as in MySQL; `SET [SESSION | GLOBAL]
  lock_wait_timeout = n`), after which the waiting statement fails with
  error 1205. A cycle of waits that goes through a table and a row is a
  deadlock like any other (error 1213). In a cluster these locks are held
  on the primary; a query on another node reads the table as that node has
  it.
- **A schema change commits.** A statement that changes the schema
  (the above, and `CREATE`/`DROP` of a procedure or function) first commits
  the session's open transaction, as in MySQL, and is not itself part of a
  transaction: it cannot be rolled back. Among the statements on
  temporary tables, `CREATE TEMPORARY TABLE`, `DROP TEMPORARY TABLE` and
  changes to rows do not commit the open transaction; `ALTER TABLE`,
  `CREATE INDEX`, `DROP INDEX` and `TRUNCATE TABLE` do. `CREATE TABLE ...
  SELECT`, the account statements, `CHECK TABLE`, `ANALYZE TABLE` and
  `FLUSH` commit the open transaction too, and then their own work, as
  with autocommit (also in a procedure body).
- **A conflict can still be found at `COMMIT`** when a transaction changes
  a row it did not lock at the time, which today means a row it inserted
  itself. The commit then fails with error 1213 and
  the transaction is rolled back.
- **A transaction sees its own writes.** Every statement sees the rows the
  transaction's earlier statements inserted, changed or deleted. While a
  statement runs it does not see its own changes: an `UPDATE` that moves a
  row does not meet it again.
- **In a cluster, only the primary writes.** On any other node a session
  is read-only: `SELECT` works (from that node's own state, which may be a
  little behind the primary), and every statement that writes or locks,
  DDL and `SELECT ... FOR UPDATE` included, fails with error 1290. If the
  primary changes while a transaction is open, the transaction is rolled
  back and its `COMMIT` fails with error 3101. See
  [admin.md](admin.md#deployment-modes).
- **A session that ends takes its transaction with it.** When a client
  disconnects, the connection fails, is killed (`KILL`) or is reset, the
  open transaction is rolled back and the session's temporary tables are
  dropped. A statement still running when its client disconnects is
  stopped where `KILL QUERY` would stop it.
- **DDL is not transactional.** `CREATE`, `DROP` and `ALTER` take effect
  immediately and are not undone by `ROLLBACK` (see "A schema change
  commits" above).
- **`autocommit`.** By default each statement commits on its own. After
  `SET autocommit = 0` every statement runs in a transaction: the first
  statement opens one, it lasts until `COMMIT` or `ROLLBACK`, and the next
  statement opens another. `SET autocommit = 1` commits the open
  transaction. `@@autocommit` reports the session's setting,
  `@@global.autocommit` what sessions start with. Values: `0`, `1`, `ON`,
  `OFF` (any case) or an expression giving one; others are error 1231, a
  fraction 1232. Not in a trigger (1445).

## Users and Privileges

Accounts, roles, and grants are stored in Raft-replicated system tables
(`mysql.users`, `mysql.grants`, `mysql.roles`, `mysql.role_grants`) and cached
in an in-memory `AclStore` reloaded automatically on every Raft commit that
touches them. The `root@%` account created by `roodb_init` holds
`ALL PRIVILEGES ON *.* WITH GRANT OPTION` plus all administrative privileges;
there is no hardcoded `root` bypass in authorization checks.

| Statement | Behaviour |
|-----------|-----------|
| `CREATE USER [IF NOT EXISTS] 'u'@'h' [IDENTIFIED [WITH mysql_native_password] BY 'pw'] [ACCOUNT {LOCK \| UNLOCK}] [PASSWORD EXPIRE [NEVER \| DEFAULT]]` | Creates one or more accounts (default host `'%'`). Unknown auth plugin is 1524; duplicate without `IF NOT EXISTS` is 1396. Commits implicitly |
| `ALTER USER [IF EXISTS] 'u'@'h' ...` | Updates password, lock state, or expiry. Missing account without `IF EXISTS` is 1396. Commits implicitly |
| `DROP USER [IF EXISTS] 'u'@'h' [, ...]` | Deletes accounts and all their grants and role memberships. Commits implicitly |
| `RENAME USER 'old'@'h1' TO 'new'@'h2' [, ...]` | Atomically renames accounts and moves their grants and role memberships. Commits implicitly |
| `SET PASSWORD [FOR 'u'@'h'] = 'pw'` | Updates password hash and clears `password_expired`. Commits implicitly |
| `CREATE ROLE [IF NOT EXISTS] 'r'[@'h'] [, ...]` | Creates role accounts (default host `'%'`). Commits implicitly |
| `DROP ROLE [IF EXISTS] 'r'[@'h'] [, ...]` | Drops role accounts and cleans up grants/memberships. Commits implicitly |
| `GRANT priv [, ...] ON {*.* \| db.* \| db.tbl \| [PROCEDURE \| FUNCTION] db.name} TO 'u'@'h' [, ...] [WITH GRANT OPTION]` | Grants global, database, table, or routine privileges (full static + dynamic set). Commits implicitly |
| `GRANT 'r1' [, ...] TO 'u'@'h' [, ...] [WITH ADMIN OPTION]` | Grants roles to users or other roles (transitive, cycle-safe). Commits implicitly |
| `REVOKE priv [, ...] ON object FROM 'u'@'h' [, ...]` / `REVOKE ALL [PRIVILEGES], GRANT OPTION FROM ...` | Revokes privileges; changes take effect immediately on open connections. Commits implicitly |
| `REVOKE 'r1' [, ...] FROM 'u'@'h' [, ...]` | Revokes role memberships. Commits implicitly |
| `SET DEFAULT ROLE {NONE \| ALL \| role [, ...]} TO 'u'@'h' [, ...]` | Sets default roles activated on login (default `NONE`). Commits implicitly |
| `SET ROLE {DEFAULT \| NONE \| ALL \| ALL EXCEPT role [, ...] \| role [, ...]}` | Sets active roles for the current session; ungranted role is 3530 |
| `SHOW GRANTS [FOR 'u'@'h' [USING role [, ...]]]` | Lists effective grants for self or (with `SELECT` on `mysql.grants` / `SUPER`) another account |
| `SHOW PRIVILEGES` | Lists supported privileges, contexts, and descriptions |

Authorization runs at a compile-time choke point (`Authorized`) before metadata
locks are acquired on all planned and unplanned statements (views, procedures,
functions, triggers, `LOAD DATA INFILE`, `SET GLOBAL`, `LOCK TABLES`,
`ALTER CLUSTER`, subqueries, `UNION`, and routine/trigger bodies):

- Database-level grants apply independently of the session's current database;
  `USE db` and initial handshake DB require a privilege on `db` (error 1044).
- Locking reads (`SELECT ... FOR UPDATE` / `FOR SHARE`) require `SELECT` plus
  at least one of `UPDATE`, `DELETE`, or `LOCK TABLES`.
- `LOCK TABLES` requires database-level `LOCK TABLES` (1044) and table `SELECT`
  (1142); `LOAD DATA INFILE` requires global `FILE` plus `INSERT` (and `DELETE`
  for `REPLACE`).
- Views, stored procedures, stored functions, and triggers enforce `DEFINER`
  and `SQL SECURITY {DEFINER | INVOKER}` (errors 1449 for missing definer,
  1356 for invalid view rights, 1370 for missing `EXECUTE`).
- `SHOW` statements and `INFORMATION_SCHEMA` metadata tables filter results to
  objects visible to the caller's effective privileges.
- `COM_CHANGE_USER` re-authenticates and resets session state on MySQL
  connections. See [admin.md](admin.md#user-management) for full details.

## SHOW, DESCRIBE, EXPLAIN

| Statement | Result |
|-----------|--------|
| `SHOW DATABASES`, `SHOW SCHEMAS` | Database names |
| `SHOW CLUSTER MEMBERS` | The nodes of the cluster: `Node_id`, `Address` (of its Raft port), `Role` (`PRIMARY`, `SECONDARY`, or `LEARNER` for a node still being brought up to date). Works on any node |
| `SHOW [FULL] TABLES [{FROM \| IN} db]` | All tables and views in the current or named database (and virtual tables for `information_schema`); `SHOW FULL TABLES` adds `Table_type` (`BASE TABLE`, `VIEW`, or `SYSTEM VIEW`) |
| `SHOW TABLE STATUS [{FROM \| IN} db] [LIKE 'pattern']` | 18-column MySQL table status with live committed `Rows`, `Avg_row_length`, `Data_length`, `Index_length`, and `Auto_increment` maintained at Raft apply |
| `SHOW CREATE {DATABASE \| SCHEMA} name` | Reconstructed `CREATE DATABASE` statement with `DEFAULT CHARACTER SET` and `COLLATE` |
| `SHOW CREATE TABLE [db.]name` | Reconstructed `CREATE [TEMPORARY] TABLE` (columns with non-default charset/collation, keys, prefixes, `DESC`, `VISIBLE`/`INVISIBLE`, `COMMENT`, `DEFAULT CHARSET=... COLLATE=...`, live `AUTO_INCREMENT=n`), or the view definition |
| `SHOW CREATE VIEW [db.]name` | 4-column MySQL 8.0 output (`View`, `Create View` with `DEFINER` and `SQL SECURITY DEFINER\|INVOKER`, `character_set_client`, `collation_connection`; error 1347 if `name` is a base table) |
| `DESCRIBE [db.]t [col \| 'pat']`, `DESC [db.]t [col \| 'pat']`, `EXPLAIN [db.]t [col \| 'pat']`, `SHOW [FULL] {COLUMNS \| FIELDS} {FROM \| IN} [db.]t [{FROM \| IN} db] [LIKE 'pat']` | 6 columns (`Field`, `Type`, `Null`, `Key`, `Default`, `Extra`), or 9 columns with `FULL` (adds real `Collation` — `NULL` for non-string columns — plus `Privileges`, `Comment`); supports base tables, temporary tables, views, and `information_schema` virtual tables, with `LIKE`/column filtering; `DESC`/`DESCRIBE`/`EXPLAIN` followed by a DML/query statement or `FORMAT=...` passes through to query `EXPLAIN` |
| `SHOW [EXTENDED] {INDEX \| INDEXES \| KEYS} {FROM \| IN} [db.]t [{FROM \| IN} db]` | Full 15-column MySQL index metadata (`Table`, `Non_unique`, `Key_name`, `Seq_in_index`, `Column_name`, `Collation`, `Cardinality`, `Sub_part`, `Packed`, `Null`, `Index_type`, `Comment`, `Index_comment`, `Visible`, `Expression`), `PRIMARY` first then secondary indexes |
| `SHOW PROCEDURE STATUS`, `SHOW FUNCTION STATUS` `[LIKE 'pattern']` | (`SHOW PROCEDURE CODE` / `SHOW FUNCTION CODE` return error 1289 `ER_FEATURE_DISABLED`, matching MySQL 8.0 release builds) |
| `SHOW CREATE PROCEDURE [db.]name`, `SHOW CREATE FUNCTION [db.]name` | Reconstructed `CREATE PROCEDURE` / `CREATE FUNCTION` DDL |
| `SHOW WARNINGS [LIMIT [off,] n]`, `SHOW ERRORS [LIMIT [off,] n]`, `SHOW COUNT(*) WARNINGS`, `SHOW COUNT(*) ERRORS` | Unified session `DiagnosticsArea` recording warnings, notes, and errors from the previous non-diagnostic statement (including failed queries and failed `COM_STMT_PREPARE` 1295), capped by `max_error_count` while `@@warning_count` / `@@error_count` and typed `BIGINT` `SHOW COUNT(*)` report exact totals. Diagnostic statements leave the diagnostics area untouched and cannot be prepared (1295) |
| `SHOW ENGINES` | Supported storage engine (`RooDB`) |
| `SHOW CHARACTER SET [LIKE 'pattern']`, `SHOW CHARSET [LIKE 'pattern']` | Supported character sets (`utf8mb4`, `utf8mb3`, `latin1`, `ascii`, `binary`, `utf16`, `utf16le`, `utf32`, `ucs2`, `koi8r`, `latin2`, `cp1251`, `cp1250`, `latin5`, `cp866`, `filename`) with default collation and maxlen |
| `SHOW COLLATION [LIKE 'pattern']` | All supported collations with charset, MySQL ID, default flag, sortlen, and `PAD SPACE` / `NO PAD` attribute |
| `SHOW [GLOBAL \| SESSION] VARIABLES [LIKE 'pattern']`, `SHOW [GLOBAL \| SESSION] STATUS [LIKE 'pattern']` | `VARIABLES` lists all registered typed system variables at the requested scope; `STATUS` reports live lock, storage, session `Questions`, and `Sort_*` (`Sort_scan`, `Sort_rows`, `Sort_range`, `Sort_merge_passes`) counters (resettable per session via `FLUSH STATUS`) |
| `SHOW [FULL] PROCESSLIST` | One row per open connection, both protocols: `Id`, `User`, `Host` (`ip:port`), `db`, `Command` (`Query`, `Execute`, `Sleep`, `Connect` before login), `Time` (seconds in it), `State`, `Info` (the statement, without the `;` it was sent with, passwords shown as `<secret>`; its first 100 characters without `FULL`). `State` names a wait as MySQL does (`Waiting for table metadata lock`, `User lock`, `User sleep`); otherwise the statement's stage: `updating` (`UPDATE`, `DELETE`, also while waiting for a row lock), `update` (`INSERT`, `REPLACE`), `init` (`SHOW PROCESSLIST`), `executing`; empty while idle. Shows connections owned by the caller's `user@host` account, or all connections with `PROCESS` or `SUPER`. Also `information_schema.PROCESSLIST` |
| `SHOW GRANTS [FOR 'u'@'h' [USING role [, ...]]]` | Effective `GRANT` statements for the current or named account |
| `SHOW PRIVILEGES` | Supported privileges, contexts, and descriptions |
| `EXPLAIN [FORMAT={TRADITIONAL \| TREE \| JSON}] statement` | MySQL 12-column traditional plan (`id`, `select_type`, `table`, `partitions`, `type`, `possible_keys`, `key`, `key_len`, `ref`, `rows`, `filtered`, `Extra`), single-column `FORMAT=TREE` operator tree with costs and row estimates, or pretty-printed `FORMAT=JSON` (`query_block`) |

`SHOW DATABASES`, `SHOW [FULL] TABLES`, `SHOW TABLE STATUS`, `DESCRIBE` /
`SHOW COLUMNS`, `SHOW PROCEDURE/FUNCTION STATUS`, and
`SHOW CREATE PROCEDURE/FUNCTION` filter output by the caller's effective
privileges.

Not supported: `SHOW PLUGINS`.

### `information_schema` and `performance_schema`

`information_schema` is served through the real SQL planner and executor
from live catalog and statistics state (supporting arbitrary `SELECT`
projections, `WHERE`, `JOIN`, `GROUP BY`, `ORDER BY`, `LIMIT`, `USE
information_schema`, `SHOW [FULL] TABLES FROM information_schema`, and
`DESCRIBE information_schema.<table>`). Available virtual tables:

- `SCHEMATA`, `TABLES`, `COLUMNS`, `STATISTICS`
- `CHARACTER_SETS`, `COLLATIONS`, `COLLATION_CHARACTER_SET_APPLICABILITY`
- `TABLE_CONSTRAINTS`, `KEY_COLUMN_USAGE`, `REFERENTIAL_CONSTRAINTS`, `CHECK_CONSTRAINTS`
- `ENGINES`, `VIEWS`, `VIEW_TABLE_USAGE`, `ROUTINES`, `TRIGGERS`, `EVENTS`, `PLUGINS`
- `USER_PRIVILEGES`, `SCHEMA_PRIVILEGES`, `TABLE_PRIVILEGES`, `COLUMN_PRIVILEGES`, `INNODB_TRX`
- `PROCESSLIST` (the open connections, as `SHOW FULL PROCESSLIST` lists them)

Creating tables in `information_schema` is refused (error 1044).

`performance_schema` serves `global_variables`, `session_variables`,
`global_status`, and `session_status` through the real SQL planner and executor
from live system-variable and status-counter snapshots (supporting `SELECT`,
`WHERE`, `JOIN`, `GROUP BY`, `ORDER BY`, `LIMIT`, and `DESCRIBE
performance_schema.<table>`). Other `performance_schema.*` tables return an
empty result set for client compatibility.

## Variables

### User variables

```
SET @name = expr [, @name2 = expr2 ...]
SELECT @name, @name := expr
```

Per session; an unset variable is `NULL`. A name that needs quoting is
quoted with backquotes, single quotes or double quotes (`` @`c d` ``,
`@'c d'`, `@"c d"`), wherever a plain `@name` may stand; names ignore
case, and `@a`, `` @`A` `` and `@'a'` are one variable. Assigning with `:=`
inside expressions emits MySQL deprecation warning `1287` (`SET @name = expr`
does not). `SET` evaluates its
expressions in order, each seeing the assignments before it, as a query
does (subqueries read in the session's transaction); an expression that
fails fails the statement with its error, and later assignments are not
made.

### SET

| Statement | Behaviour |
|-----------|-----------|
| `SET autocommit = ...` | See [Transaction Control](#transaction-control) |
| `SET [SESSION] TRANSACTION ISOLATION LEVEL ...` | See [Transaction Control](#transaction-control) |
| `SET {GLOBAL \| SESSION \| LOCAL} var = value`, `SET @@[global. \| session. \| local.]var = value` for `autocommit`, `transaction_isolation`, `transaction_read_only`, `completion_type`, `foreign_key_checks` | As in MySQL. `SESSION` (also `LOCAL` and no scope) for the session; `GLOBAL` (requires `SUPER` or `SYSTEM_VARIABLES_ADMIN`, else 1227) for sessions that start later and after a reset. `SET @@transaction_isolation` and `SET @@transaction_read_only` without a scope are for the next transaction only, as `SET TRANSACTION` is (1568 inside one). A scope keyword holds for the assignments after it. Values: `transaction_isolation` `'READ-UNCOMMITTED'`, `'READ-COMMITTED'`, `'REPEATABLE-READ'`, `'SERIALIZABLE'` or 0–3; `transaction_read_only` and `foreign_key_checks` `ON`/`OFF`/0/1; `completion_type` `NO_CHAIN`/`CHAIN`/`RELEASE` or 0–2; `DEFAULT` (the GLOBAL value; at GLOBAL scope the server's default); an expression is evaluated. Every assignment is checked (value, 1568, 1227, 1445) before any is made: a value a variable does not take is error 1231, a fraction 1232. Mixed with other variables in one `SET`, these are set first and the others then run as a `SET` of their own |
| `SET [SESSION \| GLOBAL] sql_mode = '...'` | Parsed into typed `SqlMode` bitflags (supports composite modes `ANSI`, `TRADITIONAL`, `DEFAULT`, and `''`; unknown modes return error 1231). Enforces `STRICT_TRANS_TABLES`, `STRICT_ALL_TABLES`, `ONLY_FULL_GROUP_BY`, `NO_UNSIGNED_SUBTRACTION`, `ERROR_FOR_DIVISION_BY_ZERO`, `NO_ZERO_DATE`, `NO_ZERO_IN_DATE`, `NO_AUTO_VALUE_ON_ZERO`, `PIPES_AS_CONCAT`, and `HIGH_NOT_PRECEDENCE`; invalidates cached prepared plans when changed |
| `SET GLOBAL activate_all_roles_on_login = {ON \| OFF \| 0 \| 1}` | Controls whether all granted roles are activated automatically on login (default `OFF`; requires `SUPER` or `SYSTEM_VARIABLES_ADMIN`) |
| `SET NAMES {charset \| DEFAULT} [COLLATE collation]`, `SET {CHARACTER SET \| CHARSET} {charset \| DEFAULT}` | Updates session `character_set_client`, `character_set_results`, and `collation_connection` (affecting string literal collation and prepared-statement cache); unknown charset is error 1115, unknown collation 1273, mismatched charset/collation 1253 |
| `SET [SESSION \| @@] {collation_connection \| character_set_client \| character_set_connection \| character_set_results} = value` | Updates the session's character set / collation variable |
| Any other registered system variable (`auto_increment_increment`, `auto_increment_offset`, `max_error_count`, `timestamp`, etc.) | Validated against the typed `SysVar` registry: unknown variables return error 1193, scope mismatches return 1228/1229, read-only variables return 1238, bad values/types return 1231/1232, and `GLOBAL` changes require `SUPER` or `SYSTEM_VARIABLES_ADMIN` (1227) |

### System variables

System variables (`@@name`, `@@global.name`, `@@session.name`, `@@local.name`)
are backed by a typed registry (`sql/sysvar.rs`) and resolve both in pure
`SELECT @@var` queries and inside arbitrary SQL expressions (`WHERE`,
arithmetic, comparisons, and cached prepared statements observing live `SET
GLOBAL` updates). Unknown variables return MySQL error 1193.

| Variable | Value |
|----------|-------|
| `version` | `8.0.0-RooDB` |
| `version_comment` | `RooDB` |
| `sql_mode` | Session value; initially `ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION` |
| `autocommit`, `transaction_isolation`, `transaction_read_only`, `completion_type`, `foreign_key_checks` | Session value; with `@@global.`, what sessions start with. `transaction_isolation` shows the session's level, not one `SET TRANSACTION` gave the next transaction alone, as in MySQL. `foreign_key_checks` defaults to `1` (`ON`) |
| `auto_increment_increment`, `auto_increment_offset` | Session/global step and offset for `AUTO_INCREMENT` allocation (default `1`, `1`; range `1..=65535`) |
| `warning_count`, `error_count`, `max_error_count` | Session diagnostics totals (read-only `warning_count`/`error_count`) and stored diagnostic cap (`max_error_count`, default `1024`) |
| `timestamp` | Session epoch override used by `NOW()`, `CURRENT_TIMESTAMP`, `CURDATE()`, `CURTIME()`, `UNIX_TIMESTAMP()`, and `DEFAULT CURRENT_TIMESTAMP` |
| `innodb_lock_wait_timeout` | Session value, seconds; initially 50 |
| `innodb_deadlock_detect` | Global only (`@@session.` is 1238, a session `SET` 1229); `1` unless set `OFF` |
| `lock_wait_timeout` | Session value, seconds; initially 31536000 |
| `max_allowed_packet` | `67108864` |
| `character_set_client`, `character_set_connection`, `character_set_results` | Session values; initially `utf8mb4` |
| `collation_connection` | Session value; initially `utf8mb4_0900_ai_ci` |
| `character_set_database`, `collation_database` | Current database's default charset/collation (or server default if no database is selected) |
| `character_set_server`, `collation_server` | `utf8mb4` / `utf8mb4_0900_ai_ci` |
| `time_zone` | `SYSTEM` |
| `system_time_zone` | `UTC` |
| `default_storage_engine`, `storage_engine` | `RooDB` (reflected dynamically in `SHOW CREATE TABLE`, `SHOW TABLE STATUS`, `SHOW ENGINES`, `I_S.TABLES`, and `I_S.ENGINES` when changed via `SET`) |
| `lower_case_table_names` | `0` |
| `have_ssl`, `have_openssl` | `YES` |
| `wait_timeout`, `interactive_timeout` | `28800` |
| `net_write_timeout` | `60` |
| `net_read_timeout` | `30` |
| `socket` | `/tmp/roodb.sock` |

## Prepared Statements

### Protocol level

- `COM_STMT_PREPARE` — parse the statement, return a statement id and
  parameter count
- `COM_STMT_EXECUTE` — bind `?` parameters and execute
- `COM_STMT_CLOSE` — release the statement
- `COM_STMT_RESET` — accepted
- `COM_RESET_CONNECTION` — rolls back, drops temporary tables and prepared
  statements, resets session settings

`SELECT`, `INSERT`, `UPDATE` and `DELETE` can be prepared with parameters,
as can `COMMIT`, `ROLLBACK` and `SET`, whose parameters go in as
literals (a `SET` whose parameters do not match its placeholders is error
1295). As in MySQL, some statements cannot be prepared at all, by either
protocol (error 1295): `BEGIN` and `START TRANSACTION` in every form,
`SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `RELEASE SAVEPOINT`, `LOCK TABLES`, `UNLOCK TABLES`, and the diagnostic statements `SHOW
WARNINGS`, `SHOW ERRORS` and `SHOW COUNT(*) WARNINGS|ERRORS` (with or
without `LIMIT`). Other statements that the server handles outside
its planner (`SHOW`, `USE`, `CALL`, and the like) should be
sent as plain queries. The plan is cached per statement and rebuilt when
the schema changes.

### SQL level

```
PREPARE name FROM {'statement text' | @var}
EXECUTE name [USING @var, ...]
{DEALLOCATE | DROP} PREPARE name
```

The statement is a string literal, read as MySQL reads it (doubled
quotes and backslash escapes undone), or the value of a user variable.
Each `?` placeholder (not one inside a string or a comment) is replaced,
in order, by the value of the corresponding user variable.

A statement's name is one word, plain or backquoted, and ignores case.
The `USING` list names only user variables (`@a`, `` @`a` ``, `@'a'`);
anything else is error 1064. Executing or deallocating a name not
prepared is error 1243.

## System Tables

Schema and accounts are stored in `mysql.*` tables, which can be queried
with `SELECT`:

| Table | Columns |
|-------|---------|
| `mysql.tables` | `database_name`, `table_name`, `definition` (the table's columns, constraints and indexes, encoded: read them with `DESCRIBE`, `SHOW CREATE TABLE` and `SHOW INDEX`) |
| `mysql.views` | `database_name`, `view_name`, `query_sql`, `definer_user`, `definer_host`, `sql_security` |
| `mysql.triggers` | `database_name`, `trigger_name`, `table_name`, `create_sql`, `definer_user`, `definer_host` |
| `mysql.procedures` | `database_name`, `procedure_name`, `params_json`, `body_sql`, `returns_type` (set for functions), `definer_user`, `definer_host`, `sql_security` |
| `mysql.databases` | `database_name`, `default_collation` (the databases that were created; the system's own are not listed) |
| `mysql.table_statistics` | `database_name`, `table_name`, `row_count`, `data_size`, `last_analyzed` |
| `mysql.index_statistics` | `table_id`, `index_id`, `prefix_len`, `n_diff`, `sample_rows`, `updated_at` |
| `mysql.users` | `username`, `host`, `password_hash`, `auth_plugin`, `account_locked`, `password_expired`, `is_role`, `default_roles` |
| `mysql.grants` | `grantee`, `grantee_host`, `grantee_type`, `privilege`, `object_type`, `database_name`, `table_name`, `with_grant_option`, `granted_by`, `granted_at` |
| `mysql.roles` | `role_name`, `role_host`, `created_at` |
| `mysql.role_grants` | `grantee_user`, `grantee_host`, `role_user`, `role_host`, `with_admin_option`, `granted_at` |

In addition, RooDB exposes read-only MySQL 8.0 virtual compatibility tables in
`mysql` backed live by `AclStore` and `Catalog`: `mysql.user`, `mysql.db`,
`mysql.tables_priv`, `mysql.server_cost`, `mysql.engine_cost`,
`mysql.general_log`, `mysql.slow_log`, and `mysql.help_category` (supporting
`SELECT`, `DESCRIBE`, `SHOW CREATE TABLE`, and `SHOW INDEX`). Temporary tables
are not listed in `mysql.tables`. Built-in and virtual `mysql.*` system
tables require `SELECT` to read, and direct writes (`INSERT`, `UPDATE`,
`DELETE`, `TRUNCATE`, `LOAD DATA`) are refused with error 3554 even for `SUPER`
accounts; modify them through SQL DDL and account-management statements only.

## TDS driver shims

The server can also accept SQL Server (TDS) clients on a second port; see
[admin.md](admin.md#sql-server-protocol-tds). The SQL dialect on that port
is the one described here; T-SQL is not translated. Only what drivers send
by themselves is understood in addition:

| Sent by the driver | Handling |
|--------------------|----------|
| Several statements in one batch | Split at top-level `;` and run in order (a `CREATE PROCEDURE` / `FUNCTION` / `TRIGGER` is not split) |
| `BEGIN TRAN[SACTION] [name]` | `BEGIN` |
| `COMMIT [TRAN[SACTION] [name] \| WORK]` | `COMMIT` |
| `ROLLBACK [TRAN[SACTION] \| WORK]` | `ROLLBACK` |
| `SAVE TRAN[SACTION] name` | `SAVEPOINT name`, as T-SQL has it: names are case-sensitive, a name may be set more than once (the latest is the one rolled back to), and outside a transaction it is error 628. Names may be `[bracketed]`; a variable (`@name`) is refused. The driver API's save request (`TM_SAVE_XACT`) does the same |
| `ROLLBACK TRAN[SACTION] name` | Back to the latest savepoint of that name, which stays, the transaction staying open; error 6401 if there is none. If `name` is the one the outermost `BEGIN TRAN name` (or the driver's begin request) gave the transaction, the whole transaction is rolled back, as in SQL Server. With no transaction open it does nothing, as `ROLLBACK TRAN` does. The driver API's named rollback does the same |
| `IF @@TRANCOUNT > 0 statement` | Runs the statement only inside a transaction |
| Nested `BEGIN TRAN` | Adds a level (`@@TRANCOUNT` counts them). An inner `COMMIT` only closes its level; the outermost commits. `ROLLBACK` at any level undoes the whole transaction |
| `SET IMPLICIT_TRANSACTIONS {ON \| OFF}` | `SET autocommit = 0` / `1` |
| `SET TRANSACTION ISOLATION LEVEL SNAPSHOT` | `REPEATABLE READ` |
| `SET ANSI_DEFAULTS`, `ANSI_NULLS`, `ANSI_NULL_DFLT_ON`, `ANSI_NULL_DFLT_OFF`, `ANSI_PADDING`, `ANSI_WARNINGS`, `ARITHABORT`, `ARITHIGNORE`, `CONCAT_NULL_YIELDS_NULL`, `CURSOR_CLOSE_ON_COMMIT`, `DATEFIRST`, `DATEFORMAT`, `DEADLOCK_PRIORITY`, `LANGUAGE`, `LOCK_TIMEOUT`, `NOCOUNT`, `NO_BROWSETABLE`, `NUMERIC_ROUNDABORT`, `QUERY_GOVERNOR_COST_LIMIT`, `QUOTED_IDENTIFIER`, `TEXTSIZE`, `XACT_ABORT` | Accepted, no effect |
| `SET FMTONLY OFF`, `SET NOEXEC OFF`, `SET ROWCOUNT 0` | Accepted; turning these on is refused |
| `@@SPID`, `@@TRANCOUNT`, `@@MAX_PRECISION`, `@@SERVERNAME`, `@@LANGUAGE`, `@@MICROSOFTVERSION`, `@@VERSION` | Replaced by a value |
| `DB_NAME()`, `SUSER_SNAME()`, `SUSER_NAME()`, `ORIGINAL_LOGIN()`, `SCHEMA_NAME()`, `SERVERPROPERTY('name')` | Replaced by a value (`NULL` for an unknown property) |

## Limits

| Limit | Value |
|-------|-------|
| Key of a row (encoded primary key plus the table prefix) | 65,535 bytes |
| One row | 1 GiB |
| Temporary-table rows per session | 256 MiB |
| `WHILE` iterations in a stored procedure | 100,000 |
| Statements per request | 1 |
| `BIT` width | 64 |
| `DECIMAL` precision / scale | 65 / 30 |

A statement that would store a row beyond the key or row limit fails with
an error ("Key too large" / "Value too large") and changes nothing.

## Errors

Errors carry a MySQL error number and an SQLSTATE. The ones the server
returns most often:

| Code | SQLSTATE | Meaning |
|------|----------|---------|
| 1044 | 42000 | Access denied to database |
| 1045 | 28000 | Access denied (login) |
| 1142 | 42000 | Command denied to user for table |
| 1227 | 42000 | Access denied; specific global privilege required |
| 1356 | HY000 | View references invalid table(s) or definer/invoker lacks rights |
| 1370 | 42000 | Command denied to user for routine |
| 1396 | HY000 | Account/role operation failed (`CREATE`/`ALTER`/`DROP`/`RENAME USER` or `ROLE`) |
| 1410 | 42000 | Not allowed to create a user with `GRANT` |
| 1449 | HY000 | User specified as `DEFINER` does not exist |
| 1524 | HY000 | Authentication plugin is not loaded |
| 3523 | HY000 | Unknown authorization ID in `SET DEFAULT ROLE` |
| 3530 | HY000 | Role is not granted to account (`SET ROLE`) |
| 3554 | HY000 | Access to data dictionary / built-in system table is rejected |
| 1048 | 23000 | Column cannot be `NULL` |
| 1007 | HY000 | `CREATE DATABASE` of a database that exists |
| 1008 | HY000 | `DROP DATABASE` of a database that does not exist |
| 1046 | 3D000 | A name without a database, and no database selected |
| 1049 | 42000 | Unknown database |
| 1050 | 42S01 | Table already exists |
| 1051 | 42S02 | `DROP TABLE` of an unknown table |
| 1052 | 23000 | Ambiguous column reference |
| 1054 | 42S22 | Unknown column (including unknown table qualifier) |
| 1056 | 42000 | Cannot group on window function |
| 1059 | 42000 | Identifier name exceeds 64 characters |
| 1061 | 42000 | An index of that name exists |
| 1167 | 42000 | Storage engine cannot index `CHAR(0)` / `VARCHAR(0)` column |
| 1250 | 42000 | Table qualifier from one of the `SELECT`s used in global set-op `ORDER BY` |
| 1303 | 2F003 | Nested `CREATE PROCEDURE`/`FUNCTION`/`TRIGGER`/`EVENT` inside stored routine |
| 1304 | 42000 | A procedure or function of that name exists in the database |
| 1305 | 42000 | No such procedure |
| 1351 | HY000 | View's `SELECT` contains a user or system variable |
| 3589 | HY000 | Window `RANGE INTERVAL` frame bound requires temporal `ORDER BY` expression |
| 1062 | 23000 | Duplicate primary key |
| 1091 | 42000 | No such index to drop |
| 1064 | 42000 | Syntax error |
| 1065 | HY000 | Empty query |
| 1105 | HY000 | General error. Used for unsupported statements and expressions, and most errors in views, procedures, functions and triggers |
| 1115 | 42000 | Unknown character set |
| 1136 | 21S01 | Column count does not match value count |
| 1205 | HY000 | Lock wait timeout exceeded |
| 1213 | 40001 | Deadlock, or a conflict found at `COMMIT`; the transaction was rolled back |
| 1146 | 42S02 | Table does not exist |
| 1222 | 21000 | `UNION` branches have different numbers of columns |
| 1253 | 42000 | Collation is not valid for character set |
| 1264, 1690 | 22003 | Numeric value out of range. 1690 is also reported for errors raised while a result is being returned, such as an unknown function |
| 1267, 1271 | HY000 | Illegal mix of collations |
| 1273 | HY000 | Unknown collation |
| 1292 | 22007 | Truncated incorrect value |
| 1290 | HY000 | The node is a secondary of its cluster: it is read-only |
| 1295 | HY000 | Statement cannot be prepared, or cannot be prepared with parameters |
| 3101 | 40000 | The transaction was rolled back because its node stopped being the primary; start it again on the primary |
| 3568 | HY000 | `FOR UPDATE OF` / `FOR SHARE OF` names a table the query does not have |
| 3572 | HY000 | A row was locked and the statement said `NOWAIT` |
| 1568 | HY000 | Isolation level changed inside a transaction |
| 1063, 1074, 1425, 1427 | 42000 | Invalid column type specification |

Several conditions that have a dedicated code in MySQL (unknown procedure,
unknown function, duplicate view or procedure) are reported as 1105.

## Limitations and differences from MySQL

**Data integrity**

- `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY`, and `CHECK` constraints are all
  enforced with MySQL 8.0 error codes (`1451`, `1452`, `1553`, `1701`,
  `1822`–`1830`, `3730`, `3734`, `3780`, `3812`–`3823`, `3940`, `3959`).
- Strict and non-strict type coercion enforces signed/unsigned integer bounds,
  `MEDIUMINT`, `DECIMAL(p,s)` precision/scale, `VARCHAR`/`CHAR`/`BINARY`/
  `VARBINARY` lengths, `YEAR`, `BIT(m)`, `ENUM`/`SET` member lists (1-based
  index, 64-bit bitmask, canonical order, error `1265`), and temporal validation.
- Secondary indexes are maintained on writes, verified by `CHECK TABLE`,
  enforce `UNIQUE` constraints, and accelerate `SELECT`, `UPDATE`, and `DELETE`
  point, `IN`, range, composite, `DESC`, prefix, `LIKE 'prefix%'`, and
  `IS [NOT] NULL` predicates (including covering index-only `SELECT` scans).
- A row whose encoded primary key is larger than 65,535 bytes is refused
  (MySQL limits key length per index instead).

**Transactions**

- Row, index, and gap locks are taken by `UPDATE`, `DELETE`, `INSERT ... VALUES`,
  `INSERT ... SELECT` (and so by `REPLACE` and `LOAD DATA`, which insert that
  way) and by locking reads.
- `XA` transactions (`START`, `END`, `PREPARE`, `COMMIT [ONE PHASE]`,
  `ROLLBACK`, `RECOVER`) persist prepared branches through Raft.
- DDL (including `TRUNCATE`) is not transactional (as in MySQL, it commits
  the open transaction).

**Queries**

- `NULLS FIRST/LAST` is parsed and ignored. `ONLY_FULL_GROUP_BY` is enforced
  by default (1055/1140). Optimizer comment hints (`/*+ ... */`) are not yet
  supported; table index hints (`USE`/`FORCE`/`IGNORE INDEX`) are enforced.
- `/` uses exact `DECIMAL` arithmetic (honoring `@@div_precision_increment`)
  on exact numeric operands and floating-point on `FLOAT`/`DOUBLE`; division by
  zero gives `NULL`.
- One statement per request.

**Schema objects and names**

- Simple single-table views are updatable in `INSERT` / `UPDATE` / `DELETE`
  (non-insertable views return 1471, computed columns 1348, non-updatable
  `UPDATE`/`DELETE` views 1288); view definitions are not validated against the
  catalog when created.
- No partitioning, `FULLTEXT`, `SPATIAL`, or functional indexes (or secondary
  indexes on generated columns).

**Administration through SQL**

- System variables are validated against the typed `SysVar` registry
  (`SET` rejects unknown variables with error 1193, scope mismatches with
  1228/1229, and read-only variables with 1238); `SHOW STATUS` reports
  session statement and sort counters (`Questions`, `Sort_scan`, `Sort_rows`,
  `Sort_range`, `Sort_merge_passes`, reset via `FLUSH STATUS`), lock counts
  (`Innodb_row_lock_current_waits`, `Roodb_row_locks`, `Roodb_gap_locks`,
  `Roodb_metadata_locks`, `Roodb_metadata_lock_waits`), storage counters
  (`Roodb_snapshots`, `Roodb_history_length`, `Roodb_tombstones`,
  `Roodb_tombstone_compactions`), and open connections (`Threads_connected`).
- `LOAD DATA LOCAL INFILE` (`0xFB` client transfer) defaults to `local_infile = OFF`
  (error 3948) and can be enabled dynamically via `SET GLOBAL local_infile = ON`;
  server-side `LOAD DATA INFILE` requires `--secure-file-priv` (default `NULL`
  refuses loads with error 1290).
- Binary prepared statements support `COM_STMT_PREPARE` catalog-resolved
  column metadata (including `SELECT *`), `COM_STMT_SEND_LONG_DATA` (no reply
  packet), and unknown command bytes return error 1047 without closing the
  connection.
