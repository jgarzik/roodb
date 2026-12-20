#!/usr/bin/env python3
"""
Official MySQL Test Suite runner for RooDB.

Runs either:
1. Curated subsets of the official MySQL test suite (TIERS, preferring trimmed
   extracts in tests/mysql_compat/mtr_t/ and baselines in mtr_r/), OR
2. Official Ubuntu mysql-testsuite-8.0 suites directly (--suite main,innodb,...)
   compared against MySQL's own /usr/lib/mysql-test/r/*.result files.

Runs tests in parallel across a pool of lightweight RooDB workers, checks
outcomes against a versioned baseline/xfail manifest (failing on regressions
and warning on newly passing XPASS tests), and reports executed pass rates.

Usage:
    python3 tests/mysql_compat/run_mtr_tests.py                     # curated tiers (parallel)
    python3 tests/mysql_compat/run_mtr_tests.py --profile fast      # use target/fast binaries
    python3 tests/mysql_compat/run_mtr_tests.py --tier=1,2          # specific tiers
    python3 tests/mysql_compat/run_mtr_tests.py --filter=func_op    # filter by name
    python3 tests/mysql_compat/run_mtr_tests.py --suite main        # official main suite (1444 tests)
    python3 tests/mysql_compat/run_mtr_tests.py --suite main,innodb # multiple official suites
    python3 tests/mysql_compat/run_mtr_tests.py --list-suites       # list installed Ubuntu suites
    python3 tests/mysql_compat/run_mtr_tests.py --update-baseline   # refresh baseline manifest
"""

import argparse
import glob
import json
import os
from pathlib import Path
import sys
import time
from typing import Dict, List, Tuple

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from harness import (  # noqa: E402
    MYSQL_TEST_DIR,
    PROJECT_ROOT,
    TestCase,
    TestOutcome,
    default_jobs,
    evaluate_baseline,
    load_baseline,
    run_parallel_suite,
    save_baseline,
)

MYSQL_TEST_T = os.path.join(MYSQL_TEST_DIR, "t")
MYSQL_TEST_R = os.path.join(MYSQL_TEST_DIR, "r")
MYSQL_SUITES_DIR = os.path.join(MYSQL_TEST_DIR, "suite")

# Our recorded results and baseline manifest for curated MySQL tests
MTR_RESULTS_DIR = os.path.join(SCRIPT_DIR, "mtr_r")
DEFAULT_CURATED_BASELINE = os.path.join(SCRIPT_DIR, "mtr_baseline.json")
DEFAULT_REJECT_DIR = os.path.join(PROJECT_ROOT, "target", "mtr-rejects", "mtr")

# Curated tests known to wait on lock/deadlock timers: schedule first so they
# overlap with the fast tests instead of creating a straggler tail.
SLOW_TEST_BOOST = {
    "deadlock_detect": 10_000_000,
    "lock_multi": 5_000_000,
    "user_lock": 3_000_000,
    "foreign_key": 2_000_000,
    "innodb_foreign_key": 2_000_000,
    "temp_table_savepoint": 1_000_000,
    "implicit_commit": 800_000,
}

# ---------------------------------------------------------------------------
# Test tiers — curated lists of official MySQL tests ranked by difficulty.
# ---------------------------------------------------------------------------

TIERS = {
    1: [
        "func_op",         # 36 lines — arithmetic, bit ops
        "bool",            # 62 lines — boolean/NULL logic
        "type_uint",       # 18 lines — unsigned int basics
        "compare",         # 155 lines — comparisons, BETWEEN, IN, LIKE
        "comments",        # 103 lines — SQL comment syntax
        "func_equal",      # 73 lines — <=> null-safe equal
    ],
    2: [
        "null",            # 324 lines — NULL semantics
        "case",            # 396 lines — CASE/WHEN
        "type_varchar",    # 176 lines — VARCHAR behavior
        "type_ranges",     # 173 lines — all basic data types
        "func_isnull",     # 170 lines — ISNULL() function
        "limit",           # 448 lines — LIMIT/OFFSET
        "type_binary",     # 198 lines — binary/varbinary
        "bigint",          # 502 lines — bigint arithmetic
    ],
    3: [
        "type_decimal",    # 617 lines — decimal precision
        "type_float",      # 504 lines — float precision
        "func_like",       # 396 lines — LIKE operator
        "func_test",       # 483 lines — comparison functions
        "func_math",       # 1271 lines — math functions
        "delete",          # 1026 lines — DELETE variants
        "cast",            # 1148 lines — CAST/CONVERT
        "type_year",       # year type
        "type_blob",       # blob handling
        "type_enum",       # enum type
    ],
    4: [
        "insert",          # 1077 lines — INSERT variants (has --source)
        "update",          # 780 lines — UPDATE variants (has --source)
        "func_str",        # 2630 lines — string functions (many includes)
        "func_concat",     # 153 lines — CONCAT (has includes)
        "func_if",         # 301 lines — IF function (has includes)
    ],
    5: [
        "alias",           # 220 lines — SELECT/table aliases
        "truncate",        # 180 lines — TRUNCATE TABLE
        "func_in_none",    # 216 lines — IN/NOT IN
        "select_found",    # 239 lines — SELECT with LIMIT patterns
        "distinct",        # 990 lines — SELECT DISTINCT
        "having",          # 989 lines — HAVING clause
    ],
    6: [
        "func_system",     # 91 lines — system functions (DATABASE, USER, VERSION)
        "replace",         # 47 lines — REPLACE INTO
        "func_regexp",     # 205 lines — REGEXP/RLIKE
        "func_group",      # 1506 lines — aggregate functions (COUNT/SUM/AVG/MIN/MAX)
        "union",           # 2818 lines — UNION/UNION ALL
    ],
    7: [
        "ansi",                    # 28 lines — ANSI SQL mode basics
        "binary_to_hex",           # 93 lines — HEX/UNHEX conversions
        "count_distinct",          # 269 lines — COUNT(DISTINCT)
        "date_formats",            # 332 lines — DATE_FORMAT/STR_TO_DATE
        "create_if_not_exists",    # 80 lines — IF NOT EXISTS
        "constraints",             # 564 lines — NOT NULL/CHECK/DEFAULT
    ],
    8: [
        "subselect",               # 84 lines — scalar subqueries
        "drop",                    # 305 lines — DROP TABLE
        "auto_increment",          # 442 lines — AUTO_INCREMENT
        "type_timestamp",          # 522 lines — TIMESTAMP type
        "key",                     # 670 lines — indexes and keys
        "join",                    # 2132 lines — JOIN types
    ],
    9: [
        "select_all",              # 11 lines — basic SELECT (adapted)
        "overflow",                # 15 lines — identifier overflow
        "type_uint",               # 18 lines — unsigned int types
        "bool",                    # 62 lines — boolean expressions
        "negation_elimination",    # 107 lines — NOT/negation in WHERE clauses
        "func_sapdb",              # 180 lines — SAP DB compatible functions
        "order_by_sortkey",        # 142 lines — ORDER BY with various sort keys
    ],
    10: [
        "func_misc",              # misc functions (INET_ATON, FORMAT, COALESCE, etc.)
        "single_delete_update",   # single-table DELETE/UPDATE with ORDER BY, LIMIT
        "insert_select",          # INSERT ... SELECT
    ],
    11: [
        "truncate_coverage",      # TRUNCATE TABLE edge cases
        "func_group_innodb",      # GROUP BY aggregate functions (InnoDB)
        "type_set",               # SET data type
        "varbinary",              # VARBINARY/BINARY types
    ],
    12: [
        "order_by_limit",         # ORDER BY with LIMIT edge cases
        "insert_update",          # INSERT with UNIQUE constraints (ODKU skipped)
        "type_date",              # DATE type operations
        "type_time",              # TIME type operations
    ],
    13: [
        "multi_update",           # UPDATE with multiple tables / JOINs
        "type_datetime",          # DATETIME type operations
        "func_time",              # time functions (DATE_ADD, EXTRACT, etc.)
        "func_set",               # SET operations (INTERVAL, FIND_IN_SET, etc.)
    ],
    14: [
        "expressions",            # complex expressions (CASE, COALESCE, IF, NULLIF, etc.)
        "parser_precedence",      # operator precedence (boolean, bitwise, arithmetic)
        "select_where",           # WHERE clause patterns (comparisons, IN, BETWEEN, LIKE)
        "group_by",               # GROUP BY with aggregates, HAVING, ORDER BY
    ],
    15: [
        "ctype_utf8",             # UTF-8 string operations (LOCATE, INSERT, TRIM, etc.)
        "lowercase_table",        # case-insensitive table/column names
        "partition_not_windows",  # long identifiers (CREATE/DROP DATABASE)
        "olap",                   # GROUP BY WITH ROLLUP
    ],
    16: [
        "derived",                # derived tables / subqueries in FROM
        "join_nested",            # nested JOINs (standard compliant forms)
        "temp_table",             # basic SQL operations (from temp_table.test)
        "lowercase_table2",       # case-insensitive table/column names (extended)
    ],
    17: [
        "ctype_latin1",           # character type tests with latin1 (string funcs, HEX, LIKE)
        "type_newdecimal",        # DECIMAL precision/scale tests (IN, CASE, ROUND, MOD)
        "join_outer",             # LEFT/RIGHT JOIN tests (IS NULL, multi-table, aggregates)
        "variables",              # SET/SELECT user variable tests (@var basics)
    ],
    18: [
        "type_bit",               # BIT column type (storage, queries, JOINs, GROUP BY)
        "null_key",               # NULL key behavior (joins, <=> operator, IS NULL)
        "group_min_max",          # GROUP BY with MIN/MAX aggregates
        "func_bitwise",           # integer bitwise operations (&, |, ^, ~, <<, >>)
    ],
    19: [
        "alter_table",            # ALTER TABLE (ADD/DROP/MODIFY/CHANGE COLUMN, RENAME, etc.)
        "view",                   # CREATE/ALTER/DROP VIEW, view-on-view, joins with views
        "trigger",                # CREATE/DROP TRIGGER, BEFORE/AFTER INSERT triggers
        "explain",                # EXPLAIN SELECT (table scan, join, subquery, union)
    ],
    20: [
        "lpad",                   # LPAD() string padding function
        "rpad",                   # RPAD() string padding function
    ],
    21: [
        "func_date_add",              # DATE_ADD/DATE_SUB/ADDDATE functions
        "type_nchar",                 # NCHAR/NVARCHAR type synonyms
        "truth_value_transform",      # IS TRUE / IS FALSE / IS UNKNOWN
        "ctype_ascii",                # ASCII character comparisons and ordering
    ],
    22: [
        "round",                              # string-to-integer rounding during INSERT
        "sum_distinct",                       # SUM(DISTINCT), AVG(DISTINCT) aggregate edge cases
        "implicit_char_to_num_conversion",    # string comparison with numeric columns in WHERE
        "subquery_exists",                    # INSERT/UPDATE/DELETE with subqueries and JOINs
    ],
    23: [
        "key_primary",                        # primary key lookups with CHAR type
        "temporal_literal",                   # DATE, TIME, TIMESTAMP literal syntax
        "bug28940878",                        # DATE comparison edge cases and BETWEEN
        "func_default",                       # DEFAULT() keyword in INSERT VALUES
    ],
    24: [
        "empty_table",                        # empty table edge cases (COUNT, SELECT *, LIMIT 0)
        "count_distinct2",                    # COUNT(DISTINCT) with NULLs and multiple columns
        "multi_update_innodb",                # multi-table UPDATE edge cases
        "filesort_merge",                     # INSERT...SELECT, complex WHERE with OR, COUNT
    ],
    25: [
        "delete_where",                       # DELETE with complex WHERE (subquery, IS NULL, expressions)
        "update_expr",                        # UPDATE with expressions (arithmetic, string, CASE, subquery)
        "replace_into",                       # REPLACE INTO with key conflicts and defaults
        "create_table_select",                # CREATE TABLE ... SELECT (CTAS)
    ],
    26: [
        "decimal_arithmetic",                 # exact decimal literal arithmetic (0.7+0.1=0.8)
        "key_diff",                           # self-join with different-length CHAR keys
        "bulk_replace",                       # REPLACE INTO with unique constraints and bulk inserts
        "join_outer_innodb",                  # LEFT JOIN with NULLs, aggregates, multi-table
    ],
    27: [
        "func_op",                            # arithmetic operators, bit ops, operator precedence
        "null_expr",                          # NULL in COALESCE, NULLIF, IFNULL, arithmetic, aggregates
        "cross_join",                         # CROSS JOIN, NATURAL JOIN, JOIN...USING
    ],
    28: [
        "type_coercion",                      # implicit type coercion (string/int/decimal/date)
        "select_limit_order",                 # LIMIT/OFFSET, ORDER BY expressions/NULLs/CASE
        "insert_boundary",                    # INSERT edge cases, type boundaries, multi-row
    ],
    29: [
        "subquery_scalar",                    # scalar subqueries in SELECT, WHERE, HAVING, ORDER BY
        "subquery_in",                        # IN/NOT IN subqueries, NULLs, empty results
        "subquery_nested",                    # nested subqueries (subquery inside subquery)
        "subquery_compare",                   # subqueries with comparison operators (=, <, >, <=, >=, <>)
    ],
    30: [
        "select_expressions",                 # complex SELECT: CASE, COALESCE, arithmetic with subqueries
        "dml_subquery",                       # INSERT...SELECT, UPDATE, DELETE with subqueries
    ],
    31: [
        "subquery_derived_join",              # subqueries as derived tables in JOINs
        "subquery_union",                     # UNION combined with subqueries in WHERE/FROM
        "aggregate_expressions",              # complex aggregate expressions (SUM(CASE...), etc.)
        "subquery_where_complex",             # complex WHERE patterns with multiple subqueries
    ],
    32: [
        "exists_antijoin",                    # EXISTS/NOT EXISTS anti-join and semi-join patterns
        "dml_subquery_where",                 # UPDATE/DELETE with subqueries in WHERE clauses
        "join_chain_3way",                    # complex 3+ table JOIN chains
        "union_order_limit",                  # UNION with ORDER BY and LIMIT
    ],
    33: [
        "string_func_edge",                   # string function edge cases (NULL, empty, boundary)
        "date_func_patterns",                 # date functions (YEAR, DATEDIFF, DATE_ADD, etc.)
        "insert_edge_cases",                  # INSERT edge cases (multi-row, DEFAULT, boundary)
    ],
    34: [
        "multi_column_orderby",               # multi-column ORDER BY with mixed ASC/DESC, NULLs
        "having_complex",                     # HAVING with complex expressions and subqueries
        "aggregate_subquery_mix",             # mixed subquery + aggregate patterns
    ],
    35: [
        "func_new_scalar",                    # FROM_DAYS, SUBSTRING_INDEX, MAKE_SET, TIMESTAMPDIFF/ADD
        "group_concat_basic",                 # GROUP_CONCAT with SEPARATOR, DISTINCT, NULLs
        "any_value_agg",                      # ANY_VALUE aggregate function
        "multi_table_delete",                 # DELETE t1 FROM t1 JOIN t2 ON cond
    ],
    36: [
        "func_utc_datetime",                  # UTC_DATE, UTC_TIME, UTC_TIMESTAMP
        "func_addtime_subtime",               # ADDTIME/SUBTIME for datetime and time
        "func_convert_tz",                    # CONVERT_TZ timezone conversion
        "func_weekofyear_toseconds",          # WEEKOFYEAR, TO_SECONDS
    ],
    37: [
        "func_hash",                          # MD5, SHA1, SHA, SHA2 hash functions
        "func_base64",                        # TO_BASE64, FROM_BASE64
        "func_crypto",                        # RANDOM_BYTES, AES_ENCRYPT/DECRYPT
        "func_compress",                      # COMPRESS, UNCOMPRESS, UNCOMPRESSED_LENGTH
        "func_quote_export",                  # QUOTE, EXPORT_SET
        "func_network",                       # IS_IPV4, IS_IPV6
        "func_uuid",                          # UUID, UUID_SHORT, BENCHMARK
    ],
    38: [
        "union_multiway",                     # 3+ way UNION ALL/DISTINCT
        "session_functions",                  # CONNECTION_ID, USER, DATABASE, LAST_INSERT_ID, ROW_COUNT, FOUND_ROWS
    ],
    39: [
        "json_create",                        # JSON_ARRAY, JSON_OBJECT, JSON_QUOTE, JSON_UNQUOTE, JSON_TYPE, JSON_VALID
        "json_extract",                       # JSON_EXTRACT, JSON_VALUE, JSON_KEYS, JSON_LENGTH, JSON_DEPTH, JSON column
        "json_modify",                        # JSON_SET/INSERT/REPLACE/REMOVE, MERGE, CONTAINS, SEARCH, OVERLAPS, SCHEMA
        "json_aggregate",                     # JSON_ARRAYAGG, combined JSON operations
    ],
    40: [
        "insert_odku",                        # INSERT ON DUPLICATE KEY UPDATE
        "update_join",                        # UPDATE t1 JOIN t2 ON cond SET t1.b = val
    ],
    41: [
        "cte_basic",                          # WITH ... AS common table expressions
        "window_basic",                       # ROW_NUMBER, RANK, DENSE_RANK, SUM/COUNT/AVG/MIN/MAX OVER, LEAD, LAG
    ],
    42: [
        "correlated_subquery",                # Correlated EXISTS, NOT EXISTS, scalar subqueries
        "tuple_in_union_sub",                 # Multi-column IN, UNION in IN subquery, JSON arrow WHERE
        "window_aggregate",                   # Window functions over GROUP BY aggregate results
        "interval_hex_set",                   # INTERVAL +/-, hex=int comparison, SET defaults
        "real_world_patterns",                # ORM pagination, JOINs, CTEs+Windows, JSON CRUD, correlated subqueries
    ],
    43: [
        "sp_basic",                           # stored procedure CREATE/DROP/CALL, params, control flow, DML
        "sp_cursor",                          # stored procedure cursors (DECLARE, OPEN, FETCH, CLOSE)
        "sp_show",                            # SHOW PROCEDURE STATUS, SHOW CREATE PROCEDURE
        "sp_fib",                             # recursive procedure with cursors (Fibonacci)
        "sp_nested",                          # nested CALL, multi-var DECLARE, single-stmt bodies
    ],
    44: [
        "consistent_snapshot",                # START TRANSACTION WITH CONSISTENT SNAPSHOT, AND CHAIN
        "trans_read_only",                    # transaction_read_only, SET TRANSACTION and implicit commit
        "lock_tables_lost_commit",            # disconnect under LOCK TABLES commits
        "commit",                             # isolation level across chains, completion_type, read-only
        "user_lock",                          # GET_LOCK, RELEASE_LOCK, IS_USED_LOCK, waits, deadlocks
        "innodb_consistent",                  # INSERT/REPLACE ... SELECT read the source without locks
        "temp_table_savepoint",               # savepoints and rollback over temporary tables
        "lock",                               # LOCK TABLES: modes, aliases, 1099/1100, DDL under locks
        "implicit_commit",                    # which statements commit the open transaction
        "sp_trans",                           # transactions, DDL and cursors in procedures
        "lock_multi",                         # LOCK TABLES READ/WRITE/READ LOCAL against other sessions
        "deadlock_detect",                    # innodb_deadlock_detect OFF (timeouts) and ON (1213)
    ],
    45: [
        "check_constraints",                  # CHECK constraints: DDL/DML, ENFORCED/NOT ENFORCED, I_S
        "foreign_key",                        # FOREIGN KEY constraints: DDL/DML, cascades, FKC=0, LOCK TABLES
        "innodb_foreign_key",                 # InnoDB FK: duplicate names, cascades, FKC=0 rebind, S-locks
    ],
    46: [
        "mts_strict_mode",                    # sql_mode bitflags, ColumnTypeMeta, strict/non-strict coercion, ZEROFILL, 1681
        "mts_diagnostics_sysvars",            # DiagnosticsArea, SHOW WARNINGS/ERRORS, typed SysVar, @@var exprs, lossless DO
        "mts_autoinc_group_by",               # AUTO_INCREMENT bounds/step/unsigned, DEFAULT CURRENT_TIMESTAMP, ONLY_FULL_GROUP_BY
    ],
    47: [
        "mts_locking_reads",                  # per-scan ScanLock: subquery isolation, FOR UPDATE/SHARE OF, NOWAIT/SKIP LOCKED, views, 3568
        "mts_union_subquery",                 # unified ResolvedQuery: mixed UNION/ALL, derived/CTE/view/IN/EXISTS/scalar UNION, correlated IN 3VL
        "mts_window_agg",                     # GROUP_CONCAT(DISTINCT/ORDER BY), JSON_OBJECTAGG(k,v)+3158, ROWS/RANGE window frames, PERCENT_RANK/CUME_DIST/NTH_VALUE, statement NOW()/LIMIT
    ],
    48: [
        "mts_stored_routines",                # typed RoutineStmt procedures: lossless errors, handlers/precedence, loops/labels, locals in ORDER/GROUP BY, subquery CALL, prepared CALL
        "mts_stored_functions",               # async StoredFunctionHost: compound functions, return coercion, autocommit DML, 1422/1442/1321, DROP FUNCTION 1305, LOCK TABLES prelocking
        "mts_select_into_signal",             # multi-var SELECT...INTO (1172/1222/1327/1329), SIGNAL/RESIGNAL (1644/1645), compound triggers with IF/DECLARE/SIGNAL/SET NEW
    ],
    49: [
        "mts_statements_metadata",            # MTS Pillar 4: projection headers, COUNT(*), view collision 1050, temp reopen 1137, arity 1582, READ ONLY PREPARE 1792, admin DDL, Events/Tablespaces, time_zone 1428
        "mts_xa_ftwrl",                       # MTS Pillar 5: FLUSH TABLES WITH READ LOCK (1192/1223/concurrent write & commit wait) + XA full lifecycle & cross-session recovery
    ],
    50: [
        "mts_official_suite_wave1",           # Official MTR wave 1: honest capability/compat SysVars, 0b/BINARY/POSITION/{oj}/multi-ANALYZE/ALTER/HAVING/bounded RPAD, WITH ROLLUP+GROUPING(), typed ENUM/SET v11, updatable-view INSERT, EXPLAIN FORMAT=JSON, 3-part col, POINT(), typed error codes
    ],
    51: [
        "mts_official_suite_wave2",           # Official MTR wave 2: cp1252/UTF-8 wire SQL decoding, INSERT self-col defaults, UPPER/LOWER coercion, named WINDOW+inheritance+STD/VARIANCE, /*!40100 SET*/, CREATE SCHEMA, paren comma-joins & atomic NestedJoin, Tuple ops, ANY/SOME/ALL 3VL, CTE aliases & WITH RECURSIVE (3636), virtual mysql.*/I_S tables, 26 SysVars, lowercase SHOW types & ER_NO_SUCH_TABLE, latin1_danish/german1/german2 & utf16/utf32/ucs2
    ],
    52: [
        "mts_official_suite_wave3",           # Official MTR wave 3: schema v12 column subtypes (BLOB/TEXT/CHAR/DATE/DATETIME/TIME), 4-col SHOW CREATE VIEW, uppercase I_S headers, ANSI/PIPES_AS_CONCAT, REPEAT(BINARY), TZ UNIX_TIMESTAMP/FROM_UNIXTIME, INTERSECT/EXCEPT ALL|DISTINCT, REGEXP_*, TIMESTAMP(d,t), ROW()/tuple IN (SELECT ...), non-strict ALTER NOT NULL + no-op ALTER opts + '$' checks, 1052/1054/1056/1059/1167/1250/1303/1351/3589 + RESET, koi8r/latin2/cp1251/cp1250/latin5/cp866/filename, 21 SysVars + dynamic read_only/super_read_only + 12 dynamic privs, virtual mysql.tables_priv + SHOW CREATE/INDEX + 3554
    ],
    53: [
        "mts_official_suite_wave4",           # Official MTR wave 4: Note 1050/Warning 1681/3702/1301/1292, Unknown table 1051, raw-case @@GLOBAL headers, SHOW TABLES/COLUMNS LIKE & EXPLAIN table, SP ROW_COUNT(), schema v13 DEFAULT (expr)/ON UPDATE CURRENT_TIMESTAMP/view column lists & DESCRIBE view/GENERATED ALWAYS AS VIRTUAL|STORED (1221/3102/3105/3106/3107/3109), bool-num compare, exact DECIMAL `/` + div_precision_increment, nested comma-joins, WINDOW RANGE decimal, temporal 1525, DROP INDEX `PRIMARY`, utf16le + 12 collations, 15 compat SysVars, deterministic GROUP BY
    ],
    54: [
        "mts_official_suite_wave5",           # Official MTR wave 5: SHOW STATUS Questions/Sort_* + FLUSH STATUS, HIGH_NOT_PRECEDENCE, Warning 1287 on expression :=, DROP VIEW 1051 + SHOW CREATE VIEW DEFINER/SQL SECURITY, gcol 3763/3765/3102/1111/1221/3106/3108 + unquoted DEFAULT in DML + SERIAL DEFAULT VALUE + column CHARSET, JSON 3140/3144 coercion + CAST temporal/binary AS JSON + JSON_SCHEMA_* 3853 + JSON_VALUE 3141/3143/RETURNING, quoted charsets, paren JOIN (t3), SHOW PROCEDURE|FUNCTION CODE 1289
    ],
    55: [
        "mts_official_suite_wave6",           # Official MTR wave 6: @@default_storage_engine reflection, SHOW CREATE TABLE fidelity (DEFAULT NULL/JSON/compact keys/canonical gcol), CHARSET=binary promotion, virtual mysql.* in I_S, canonical MySQL 8.0 JSON formatting/key order/scalar cmp/arrow precedence/3140/3141/3143/3144/3146/3151/3152/3154/3156/[0] auto-wrap, gcol BEFORE trigger lifecycle & FK 3104/3733 & 3106 STORED wording, ALTER ADD COLUMN KEY, INSERT...SELECT...ODKU, computed view columns in UPDATE/DELETE
    ],
    56: [
        "mts_official_suite_wave7",           # Official MTR wave 7: multi-col COUNT(DISTINCT), unknown function 1305, bare ALTER TABLE RENAME, virtual performance_schema.{global,session}_{variables,status}, COUNT(@@var)/@var, 1109/1054/1064/1231/1232/1298/1621/1708 SysVar & SQL semantics + honest SysVars, MDL upgrade beside LOCK TABLES WRITE, FK ON UPDATE/DELETE detail, DROP TRIGGER 1360, CHAR ASCII/UNICODE & NUMERIC UNSIGNED, CONVERT USING utf8 Warning 3719, 4 I_S tables, JSON binary path 3144 & JSON_VALUE 1064
    ],
}


def discover_installed_suites() -> Dict[str, Tuple[str, str]]:
    """Map suite name -> (t_dir, r_dir) for all installed Ubuntu mysql-test suites."""
    suites: Dict[str, Tuple[str, str]] = {}
    if os.path.isdir(MYSQL_TEST_T) and os.path.isdir(MYSQL_TEST_R):
        suites["main"] = (MYSQL_TEST_T, MYSQL_TEST_R)
    root = Path(MYSQL_SUITES_DIR)
    for directory in sorted(root.rglob("t")):
        if directory.is_dir() and any(directory.glob("*.test")):
            name = directory.parent.relative_to(root).as_posix()
            suites[name] = (str(directory), str(directory.parent / "r"))
    # Some NDB suites keep their tests and expectations side by side.
    for directory in sorted(root.glob("*")):
        if directory.is_dir() and any(directory.glob("*.test")):
            suites[directory.name] = (str(directory), str(directory))
    return suites


def build_curated_cases(selected_tiers: List[int], filter_str: str, timeout: int) -> List[TestCase]:
    """Build TestCase objects for curated TIERS (deduplicating repeated names)."""
    cases: List[TestCase] = []
    seen = set()
    for tier in selected_tiers:
        for name in TIERS.get(tier, []):
            if filter_str and filter_str not in name:
                continue
            if name in seen:
                continue
            seen.add(name)
            custom_test_file = os.path.join(SCRIPT_DIR, "mtr_t", f"{name}.test")
            official_test_file = os.path.join(MYSQL_TEST_T, f"{name}.test")
            test_file = custom_test_file if os.path.exists(custom_test_file) else official_test_file
            result_file = os.path.join(MTR_RESULTS_DIR, f"{name}.result")
            size = os.path.getsize(test_file) if os.path.exists(test_file) else 0
            cases.append(
                TestCase(
                    test_id=name,
                    display_name=f"T{tier} {name}",
                    test_file=test_file,
                    result_file=result_file,
                    basedir=MYSQL_TEST_DIR,
                    preamble="--let $DEFAULT_ENGINE = RooDB\n",
                    timeout=timeout,
                    inline_reset=True,
                    size_hint=size + SLOW_TEST_BOOST.get(name, 0),
                )
            )
    return cases


def build_official_suite_cases(
    suite_names: List[str], filter_str: str, timeout: int, limit: int
) -> List[TestCase]:
    """Build TestCase objects directly from installed /usr/lib/mysql-test suites."""
    installed = discover_installed_suites()
    if suite_names == ["all"]:
        chosen = sorted(installed.keys())
    else:
        missing = [s for s in suite_names if s not in installed]
        if missing:
            raise RuntimeError(
                f"Unknown or uninstalled MySQL test suite(s): {', '.join(missing)}. "
                f"Run --list-suites to see installed suites."
            )
        chosen = suite_names

    cases: List[TestCase] = []
    for suite in chosen:
        t_dir, r_dir = installed[suite]
        for test_file in sorted(glob.glob(os.path.join(t_dir, "*.test"))):
            stem = os.path.splitext(os.path.basename(test_file))[0]
            test_id = f"{suite}/{stem}" if suite != "main" else stem
            if filter_str and filter_str not in test_id:
                continue
            result_file = os.path.join(r_dir, f"{stem}.result")
            size = os.path.getsize(test_file) if os.path.exists(test_file) else 0
            cases.append(
                TestCase(
                    test_id=test_id,
                    display_name=test_id,
                    test_file=test_file,
                    result_file=result_file,
                    basedir=MYSQL_TEST_DIR,
                    preamble="--let $DEFAULT_ENGINE = RooDB\n",
                    timeout=timeout,
                    inline_reset=True,
                    size_hint=size,
                )
            )
            if limit > 0 and len(cases) >= limit:
                return cases
    return cases


def write_json_report(
    path: str,
    suite_label: str,
    resolved_profile: str,
    workers: int,
    elapsed: float,
    outcomes: List[TestOutcome],
    baseline_diff,
    metadata=None,
) -> None:
    counts = {"pass": 0, "mismatch": 0, "error": 0, "skip": 0, "recorded": 0}
    for o in outcomes:
        counts[o.status] = counts.get(o.status, 0) + 1
    executed = counts["pass"] + counts["mismatch"] + counts["error"]
    payload = {
        **(metadata or {}),
        "suite": suite_label,
        "profile": resolved_profile,
        "workers": workers,
        "elapsed_s": round(elapsed, 2),
        "total": len(outcomes),
        "cases": {
            o.test.test_id: {
                "status": o.reason or o.status, "detail": o.detail,
                "duration_s": round(o.duration, 3), "reject": o.reject_path,
            } for o in sorted(outcomes, key=lambda o: o.test.test_id)
        },
        "executed": executed,
        "counts": counts,
        "pass_pct": round((100.0 * counts["pass"] / executed) if executed else 0.0, 2),
        "regressions": [o.test.test_id for o in baseline_diff.regressions] if baseline_diff else [],
        "xpass": [o.test.test_id for o in baseline_diff.xpass] if baseline_diff else [],
        "xfail": [o.test.test_id for o in baseline_diff.xfail] if baseline_diff else [],
        "slowest": [
            {"test_id": o.test.test_id, "duration_s": round(o.duration, 3), "status": o.status}
            for o in sorted(outcomes, key=lambda x: x.duration, reverse=True)[:15]
        ],
    }
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
        f.write("\n")


def main():
    parser = argparse.ArgumentParser(description="Run official MySQL tests against RooDB")
    parser.add_argument("--record", action="store_true", help="Record baseline .result files")
    parser.add_argument("--filter", type=str, default="", help="Only run tests matching substring")
    parser.add_argument("--tier", type=str, default="", help="Comma-separated curated tier numbers (e.g. 1,2)")
    parser.add_argument(
        "--suite", type=str, default="",
        help="Run official /usr/lib/mysql-test suite(s) directly (e.g. main, main,innodb, or all)",
    )
    parser.add_argument("--list", action="store_true", help="List selected tests without running")
    parser.add_argument("--list-suites", action="store_true", help="List installed official Ubuntu MySQL suites")
    parser.add_argument("--limit", type=int, default=0, help="Cap number of official suite tests (0 = all)")
    parser.add_argument(
        "--jobs", "-j", type=int, default=default_jobs(),
        help=f"Parallel RooDB worker servers (default: {default_jobs()})",
    )
    parser.add_argument(
        "--profile", choices=["auto", "fast", "release"], default="auto",
        help="Cargo build profile to run (default: auto)",
    )
    parser.add_argument(
        "--timeout", type=int, default=0,
        help="Per-test timeout in seconds (default: 60 curated, 30 official suite)",
    )
    parser.add_argument(
        "--port", type=int, default=None,
        help="Explicit port for single-worker runs (default: dynamic free ports)",
    )
    parser.add_argument(
        "--baseline", type=str, default="",
        help=f"Path to baseline/xfail manifest JSON (default for curated: {DEFAULT_CURATED_BASELINE})",
    )
    parser.add_argument(
        "--no-baseline", action="store_true",
        help="Ignore baseline/xfail manifest (fail on any mismatch or error)",
    )
    parser.add_argument(
        "--update-baseline", action="store_true",
        help="Update the baseline/xfail manifest JSON from this run's results",
    )
    parser.add_argument(
        "--force-baseline", action="store_true",
        help="Allow --update-baseline even on a filtered/subsetted run",
    )
    parser.add_argument(
        "--reject-dir", type=str, default=DEFAULT_REJECT_DIR,
        help=f"Directory for .reject diff files (default: {DEFAULT_REJECT_DIR})",
    )
    parser.add_argument(
        "--json-report", type=str, default="",
        help="Optional path to write a JSON summary report",
    )
    parser.add_argument(
        "--quiet", "-q", action="store_true",
        help="Only print failures, regressions, XPASSes, and summary",
    )
    args = parser.parse_args()

    if args.suite and args.record:
        parser.error("cannot record over upstream MySQL expectations")
    if args.list_suites:
        installed = discover_installed_suites()
        if not installed:
            print(f"No MySQL test suites found under {MYSQL_TEST_DIR}")
            return 1
        total_files = 0
        for name, (t_dir, _) in installed.items():
            count = len(glob.glob(os.path.join(t_dir, "*.test")))
            total_files += count
            print(f"  {name:30s}  {count:5d} tests")
        print(f"\nTotal: {len(installed)} suites, {total_files} tests")
        return 0

    official_mode = bool(args.suite)
    timeout = args.timeout if args.timeout > 0 else (30 if official_mode else 60)

    if official_mode:
        suite_names = [s.strip() for s in args.suite.split(",") if s.strip()]
        suite_label = f"official:{','.join(suite_names)}"
        try:
            cases = build_official_suite_cases(suite_names, args.filter, timeout, args.limit)
        except RuntimeError as e:
            print(f"ERROR: {e}", file=sys.stderr)
            return 1
        baseline_path = args.baseline
    else:
        selected_tiers = [int(t) for t in args.tier.split(",")] if args.tier else sorted(TIERS.keys())
        suite_label = "curated" if not args.tier else f"curated:tier={args.tier}"
        cases = build_curated_cases(selected_tiers, args.filter, timeout)
        baseline_path = "" if args.no_baseline else (args.baseline or DEFAULT_CURATED_BASELINE)

    if not cases:
        print("No tests selected.")
        return 1

    if args.list:
        baseline = load_baseline(baseline_path) if baseline_path else {}
        for c in cases:
            exists = "ok" if os.path.exists(c.test_file) else "MISSING"
            has_res = "recorded" if os.path.exists(c.result_file) else "no result"
            exp = baseline.get(c.test_id, "-")
            print(f"  {c.display_name:38s}  [{exists}] [{has_res}] [baseline:{exp}]")
        print(f"\nTotal: {len(cases)} tests")
        return 0

    if args.update_baseline:
        if not baseline_path:
            print("ERROR: --update-baseline requires --baseline <path> in --suite mode.", file=sys.stderr)
            return 1
        if (args.filter or args.tier or args.limit) and not args.force_baseline:
            print(
                "ERROR: refusing to overwrite baseline from a subsetted run "
                "(--filter/--tier/--limit). Pass --force-baseline to override.",
                file=sys.stderr,
            )
            return 1

    os.makedirs(MTR_RESULTS_DIR, exist_ok=True)

    baseline = {} if (args.no_baseline or args.record or not baseline_path) else load_baseline(baseline_path)
    if baseline_path and not baseline and not (args.update_baseline or args.record):
        parser.error(f"empty or missing baseline: {baseline_path}")
    if baseline and not (args.filter or args.tier or args.limit):
        missing = set(baseline) - {case.test_id for case in cases}
        if missing:
            parser.error(f"tests disappeared from selection: {sorted(missing)}")
    disabled = []
    if official_mode:
        from conformance import upstream_disabled
        reasons = upstream_disabled()
        # Keep running cases already covered by regression baselines.
        disabled = [
            TestOutcome(c, "skip", reasons[c.test_id], 0, reason="disabled")
            for c in cases if c.test_id in reasons and c.test_id not in baseline
        ]
        omitted = {o.test.test_id for o in disabled}
        cases = [c for c in cases if c.test_id not in omitted]
    effective_workers = max(1, min(args.jobs, len(cases)))

    symbols = {
        "pass": "\033[32m[PASS]\033[0m",
        "mismatch": "\033[33m[MISMATCH]\033[0m",
        "error": "\033[31m[ERROR]\033[0m",
        "skip": "\033[90m[SKIP]\033[0m",
        "recorded": "\033[36m[RECORD]\033[0m",
    }

    def on_result(outcome: TestOutcome) -> None:
        exp = baseline.get(outcome.test.test_id)
        is_xfail = outcome.status in ("mismatch", "error") and exp == "xfail"
        is_xpass = outcome.status == "pass" and exp == "xfail"

        if args.quiet:
            if outcome.status in ("pass", "recorded", "skip") and not is_xpass:
                return
            if is_xfail:
                return

        if is_xpass:
            tag = "\033[36m[XPASS]\033[0m"
        elif is_xfail:
            tag = "\033[90m[XFAIL]\033[0m"
        else:
            tag = symbols[outcome.status]

        print(f"  {tag}  {outcome.test.display_name} ({outcome.duration:.2f}s)")
        if outcome.detail and outcome.status in ("mismatch", "error") and not is_xfail:
            for line in outcome.detail.split("\n"):
                line = line.strip()
                if line and not line.startswith("WARNING:"):
                    print(f"           {line[:120]}")
                    break

    t0 = time.monotonic()
    print(f"Running {len(cases)} MySQL tests ({suite_label}) across {effective_workers} worker(s)...")

    try:
        outcomes, resolved_profile = run_parallel_suite(
            cases,
            jobs=effective_workers,
            profile=args.profile,
            record=args.record,
            reject_dir=args.reject_dir,
            explicit_port=args.port,
            init_mtr_db=official_mode,
            on_result=on_result,
        )
    except RuntimeError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1

    outcomes.extend(disabled)
    elapsed = time.monotonic() - t0
    counts = {"pass": 0, "mismatch": 0, "error": 0, "skip": 0, "recorded": 0}
    for o in outcomes:
        counts[o.status] = counts.get(o.status, 0) + 1

    executed = counts["pass"] + counts["mismatch"] + counts["error"]
    pass_pct = (100.0 * counts["pass"] / executed) if executed else 0.0

    diff = evaluate_baseline(outcomes, baseline) if baseline else None

    if args.update_baseline:
        if diff and diff.regressions:
            print("Refusing to replace passing results with failures or skips.")
            return 1
        save_baseline(baseline_path, outcomes, suite_label)
        print(f"\nUpdated baseline manifest: {baseline_path}")

    if args.json_report:
        write_json_report(
            args.json_report, suite_label, resolved_profile, effective_workers, elapsed, outcomes, diff
        )

    print(f"\n{'='*64}")
    print(
        f"MySQL Test Results ({suite_label}, {resolved_profile}, "
        f"{effective_workers}w, {elapsed:.2f}s): {len(outcomes)} total"
    )
    if counts["recorded"]:
        print(f"  Recorded:    {counts['recorded']}")
    print(f"  Passed:      {counts['pass']}/{executed} ({pass_pct:.1f}%)")
    print(f"  Mismatch:    {counts['mismatch']}")
    print(f"  Error:       {counts['error']}")
    if counts["skip"]:
        print(f"  Skip:        {counts['skip']}")
    if diff is not None:
        print(f"  XFail:       {len(diff.xfail)} (expected)")
        print(f"  XPass:       {len(diff.xpass)} (newly passing)")
        print(f"  Regressions: {len(diff.regressions) + len(diff.unexpected_new_failures)}")
    print(f"{'='*64}")

    if args.update_baseline:
        return 0

    if diff is not None:
        if diff.xpass:
            print(f"\nWARNING: {len(diff.xpass)} test(s) newly passed (XPASS) — run with --update-baseline to lock in:")
            for o in sorted(diff.xpass, key=lambda x: x.test.test_id):
                print(f"  [XPASS] {o.test.display_name}")
        bad = diff.regressions + diff.unexpected_new_failures
        if bad:
            print(f"\nREGRESSIONS / UNEXPECTED FAILURES ({len(bad)}):")
            for o in sorted(bad, key=lambda x: x.test.test_id):
                kind = "REGRESSION" if o in diff.regressions else "NEW FAILURE"
                print(f"  [{kind}] {o.test.display_name} [{o.status}]")
            return 1
        return 0

    # No baseline active: strict pass/fail (unless recording)
    if args.record:
        return 0 if counts["error"] == 0 else 1
    return 0 if (counts["error"] == 0 and counts["mismatch"] == 0) else 1


if __name__ == "__main__":
    sys.exit(main())
