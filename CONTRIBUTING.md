# Contributing to RooDB

How to build, test, debug and find your way around the code. For internals
see [design.md](design.md) and [LOCKING.md](LOCKING.md); for running a server
see [admin.md](admin.md); for the supported SQL see [SQL.md](SQL.md).

## Build and check

For everyday commits and multi-commit phases, use the unified test-gate runner (`scripts/test-gate.py`), which auto-sizes concurrency conservatively (~50% of cores) and prints per-stage timings:

```bash
# Per-commit light gate: fmt, clippy, --profile fast Rust tests + custom mysqltest
python3 scripts/test-gate.py light
python3 scripts/test-gate.py light --changed            # auto-target changed modules
python3 scripts/test-gate.py light --filter roodb_suite::ddl

# Per-phase heavy gate (complementary to CI): fmt, clippy, fast bins, custom/curated/official-main MySQL/MTR
# (skips Rust/posix cargo test passes already run by CI; pass --include-ci to run them locally too)
python3 scripts/test-gate.py heavy

# Pre-push release gate: full LTO --release build + tests + posix I/O + MySQL/MTR
python3 scripts/test-gate.py release

# Full upstream qualification in an isolated environment (see mtesting.md)
nice python3 scripts/test-gate.py conformance

# Diagnose an individual suite
python3 scripts/test-gate.py mtr-sweep --suite main
```

Pass `--jobs N` (or set `ROODB_TEST_JOBS` / `ROODB_MTR_JOBS` / `ROODB_TEST_MAX_SERVERS`) to override concurrency, and `--dry-run` to preview commands.

The underlying cargo commands remain:

```bash
cargo build --release
cargo clippy --all-targets
cargo fmt --check
cargo test --release
```

A change is ready to push when all checks pass with no warnings.

While iterating, test with the `fast` profile instead of `--release`:
`cargo test --profile fast ...`. It is release with the same optimisation
and runtime behaviour (no debug assertions, no overflow checks), but without
the single-codegen-unit fat LTO link across every test binary, so a rebuild
after an edit takes seconds instead of minutes. Its build lives in `target/fast`.
Shipping binaries (`cargo build --release`, containers, Windows MSI, and the
`odbc-sqlcmd` CI job) use `release` with full fat LTO.

CI
(`.github/workflows/ci.yml`) runs `cargo fmt --check` and
`cargo clippy --all-targets -- -D warnings` (test code included) on Linux,
builds the fat-LTO release binaries (`cargo build --release`) on Linux, macOS
and Windows, and runs `cargo test --profile fast` on all three platforms
(avoiding concurrent 3+ GB fat-LTO links across 11 test binaries on 7 GB
runners). Linux uses io_uring by default, so CI runs the tests once more there
with `ROODB_IO_BACKEND=posix`.
A further Linux job starts the fat-LTO release server with a TDS port and
connects to it with `sqlcmd` over Microsoft ODBC Driver 18, on both TDS
transports.

`.github/workflows/windows-installer.yml` builds the Windows MSI from
`packaging/windows/roodb.wxs` with WiX (pinned version, with its Util
extension), a second MSI of a lower version from the same binaries, and the
`suite` test binary. Then, on a fresh runner each, it runs the installer
scenarios of `tests/roodb_suite/windows_installer.rs` (`cfg(windows)`,
`#[ignore]`d, run by name; they install and remove the real MSI and drive
the real service, so never run them on a machine you care about):

| Scenario | Proves |
|----------|--------|
| `fresh_install` | installed files, `PATH`, product entry, ACLs and service SID; service registered stopped and on demand; `roodb_init --generate-tls`; start, verified-TLS login, write; loopback-only listeners; stop, start, read; uninstall keeps data, certificates, config and logs; reinstall reads the same rows |
| `upgrade` | lower version installed, initialised, set to start automatically, running, config edited; newer MSI over it: one product entry, start type and config kept, service running again, same rows |
| `downgrade_refused` | the lower MSI does not replace the newer one |
| `failed_starts` | start before initialisation (exit code 3, reason in the log), with an unknown config key (exit code 2), with the config folder owned by another account or writable by Users (exit code 8): the service ends Stopped |
| `squatted_state_refused` | a `%ProgramData%\RooDB` made beforehand by another account, or as a junction, makes the installation fail without touching it or the junction's target |

Each check prints a `PASS:` line to the job log. Every run uploads
`roodb-msi` (the MSI and its `.sha256`), `installer-scenarios` (the lower
MSI and `suite.exe`) and, per scenario, `diagnostics-<scenario>`: msiexec
verbose logs, `sc` output (`qc`, `queryex`, `qfailure`, `showsid`), System
and Application events since the start, `icacls`, directory listings, the
uninstall registry entries, `netstat`, `roodb.toml` and the server's log
files (never keys or passwords). Read them with `gh run view --log-failed`
and `gh run download <run-id> -n diagnostics-<scenario>`.

On a `v*` tag (pushed by the owner), the same workflow runs, and once every
scenario has passed, a last job checks the tag is `v` plus the `Cargo.toml`
version and uploads `roodb-<version>-x64.msi` and its `.sha256` to a
**draft** GitHub release marked as an unsigned prerelease, for the owner to
review and publish. The first such tag and release-upgrade follow-ups are
tracked under `REL` in `doc/ROADMAP.md`.

On Linux, before pushing Windows changes, run
`cargo clippy --target x86_64-pc-windows-gnu --all-targets -- -D warnings`
(needs the `x86_64-pc-windows-gnu` Rust target and `gcc-mingw-w64-x86-64`):
it type-checks `src/service.rs`, the scenarios and every `cfg(windows)` path.
CI builds the MSVC target. Check the `.wxs` is well-formed XML; the MSI is
only built on the runner.

Every commit also updates the documentation it affects, so that no document
goes stale.

## Source layout

```
src/
├── main.rs        # roodb server binary: flags, signals; runs server::startup
├── bin/roodb_init.rs  # roodb_init: first-time initialisation and offline migration (--migrate)
├── catalog/       # Schema catalog (tables, columns, system tables)
├── collation/     # Character sets, UCA 9.0.0 & simple collations, sort keys, coercibility
├── config.rs      # Settings from flags, environment and the TOML config file
├── executor/      # Volcano-style query executor
├── init/          # Initialisation logic used by roodb_init
├── io/            # Direct file I/O: io_uring and posix backends, AlignedBuffer
├── logging.rs     # The log: standard output, or a file rotated daily
├── planner/       # Logical plan, optimizer, physical plan, EXPLAIN
├── protocol/      # Wire protocols: roodb/ (MySQL-compatible) and tds/ (SQL Server)
├── raft/          # Raft consensus (OpenRaft), on-disk log, apply to storage
├── service.rs     # Windows only: roodb --service under the service control manager
├── server/        # Listeners, authentication, session, query engine (server/query/)
├── sql/           # Parsing, name resolution, type checking, privileges
├── storage/       # LSM storage engine (storage/lsm/)
├── tls.rs         # TLS configuration
└── txn/           # Transactions: read views, row/metadata locks, write sets
```

[design.md](design.md) has a per-module reference.

### Where to start reading

| Item | File | Role |
|------|------|------|
| `startup::run()` | `src/server/startup.rs` | A whole server from start to clean stop, with its lifecycle states |
| `RooDbServer` | `src/server/listener.rs` | Bind the listeners, accept loop for both |
| `ServerContext` | `src/server/context.rs` | Shared state handed to every connection |
| `handle_connection()` | `src/server/handler.rs` | A RooDB (MySQL-compatible) protocol connection |
| `tds::connection::serve()` | `src/protocol/tds/connection.rs` | A TDS connection |
| `QueryEngine` | `src/server/query/engine.rs` | Session state and statement execution for one client |
| `ResponseSink` | `src/server/query/sink.rs` | How the engine reports results; implemented by `RooDbSink` and `TdsSink` |
| `server::auth` | `src/server/auth.rs` | Authentication shared by both protocols |
| `ExecutorEngine` | `src/executor/engine.rs` | Builds the executor tree from a physical plan |
| `LsmEngine` | `src/storage/lsm/engine.rs` | LSM storage backend |
| `Catalog` | `src/catalog/mod.rs` | Schema metadata |

### Path of a statement

Both protocols are thin front-ends over `QueryEngine`. They differ only in
framing, login and result encoding; SQL behaviour lives in the engine.

```
protocol front-end (RooDbConnection / TdsConnection)
  → QueryEngine::handle_query() / execute_prepared()   src/server/query/engine.rs
  → Parser::parse_one()                                src/sql/parser.rs
  → Resolver::resolve()                                src/sql/resolver.rs
  → TypeChecker::check()                               src/sql/typecheck.rs
  → LogicalPlanBuilder::build()                        src/planner/logical/builder.rs
  → Optimizer::optimize()                              src/planner/optimizer.rs
  → PhysicalPlanner::plan()                            src/planner/physical.rs
  → ExecutorEngine::build()                            src/executor/engine.rs
  → executor.open() / .next() / .close()
  → ResponseSink (rows, OK, errors) → protocol encoder
```

### Things that are easy to get wrong

- All network communication is TLS, for clients and for Raft. There is no
  plaintext path.
- File I/O is direct I/O and needs 4 KiB-aligned buffers: use
  `AlignedBuffer::page()` or `AlignedBuffer::pages(n)` (`src/io/aligned_buffer.rs`).
- io_uring exists only on Linux; that code is behind
  `#[cfg(target_os = "linux")]`. The backend is chosen when the process
  starts (`--io-backend auto|uring|posix`, or `ROODB_IO_BACKEND`); `auto`
  falls back to the posix worker pool when io_uring is unavailable. Code must
  work on both backends.
- `#[allow(dead_code)]` is not used in this code base.
- **On-disk format changes:** any commit that changes stored bytes — file
  layouts (`MANIFEST`, SSTables, Raft log segments), key encoding, row or
  row-header encoding, system-table rows, or Raft log records — **must** bump
  `DATA_FORMAT_VERSION` in `src/storage/schema_version.rs`, append a sequential
  `N -> N + 1` `MigrationStep` to `MIGRATION_STEPS` in
  `src/storage/migration.rs` (keeping format `N`'s readers in
  `OldFormatReaders` apart from the current engine), and add a committed
  fixture archive and generator update under `tests/fixtures/` with round-trip
  and crash-recovery tests. Never add an error message that tells an operator
  to delete a data directory.

## Tests

Each file directly under `tests/` is one test binary.

| Binary | What it covers |
|--------|----------------|
| `suite` (`tests/suite.rs`, `tests/roodb_suite/`) | Server-level integration tests, described below |
| `sql_tests`, `planner_tests`, `executor_tests` | SQL layer, planner and executor as libraries |
| `storage_tests`, `lsm_durability` | Storage engine; what the LSM keeps across a crash and reopen |
| `io_engine` | The block I/O engine, on every backend the platform has |
| `raft_log_store` | The on-disk Raft log, including recovery |

Unit tests live beside the code in `src/`. `tests/test_utils/` holds shared
helpers (certificates, server processes), and `tests/fixtures/` holds committed
on-disk format archives (with their generator scripts) opened and verified by
`roodb_suite::migration`.

### The `suite` binary

```bash
cargo test --release --test suite                    # all of it
cargo test --release --test suite roodb_suite::ddl   # one category
cargo test --release test_name                       # one test, any binary
cargo test --profile fast --test suite roodb_suite::ddl  # same, quick rebuilds
```

- `ddl/`, `dml/`, `queries/`, `types/`, `errors/`, `edge_cases/`, `prepared/`,
  `auth/`: SQL tests through the `mysql_async` client. They share one server:
  the first test starts a single `roodb` process (after `roodb_init`) with
  both listeners enabled, and every test connects to it. A new server has no
  databases of its own to work in, so the harness creates one, `test`
  (`test_utils::create_test_database`), and connections start in it. Tests
  therefore use table names of their own. A test that needs a differently configured server
  cannot use the shared one.
- `tds/`: the same server through the `tiberius` client. Every scenario runs
  over both transports, TDS 7.x and TDS 8.0. `tds/raw.rs` is a small
  hand-written TDS client for sending exact bytes (malformed requests, status
  bits, attention signals).
- `protocol_tests.rs`: packet encoding, handshake, authentication and result
  sets of the RooDB protocol.
- `crash.rs`: starts its own server process on its own data directory, kills
  it without warning and checks that acknowledged work is still there.
- `restart.rs`: data written before a restart is usable after it.
- `migration.rs`: opens committed data-directory fixtures from `tests/fixtures/`
  on both I/O backends, verifies full SQL readback and offline
  `roodb_init --migrate`, and verifies newer-format refusal leaves directories
  untouched.
- `cluster_binary.rs`: clusters of real server processes, formed by nodes
  joining a running server: replication, read-only secondaries, failover,
  catching up by log and by snapshot, removing a node.
- `locking.rs`: row locking between connections, each test on a server of
  its own.
- `kill.rs`: `KILL`, `COM_PROCESS_KILL` (through a small hand-written
  RooDB-protocol client over TLS) and clients that disconnect in the middle
  of a statement, on both protocols, against the shared server.
- `raft_cluster.rs`, `cluster/`: Raft behaviour (bootstrap, election, log
  replication, follower reads), using `RaftNode` instances inside the test
  process, including three-node clusters.

The `roodb` binary starts as a single-node Raft cluster, and further nodes
join it with `--join` (see [admin.md](admin.md#deployment-modes)).

Always use an optimised build (`--release`, or `--profile fast`) for the
Raft cluster tests: they are timing sensitive.

The I/O backend used by tests follows `ROODB_IO_BACKEND`. To exercise the
fallback backend on Linux:

```bash
ROODB_IO_BACKEND=posix cargo test --release
```

### MySQL compatibility tests

`tests/mysql_compat/` holds Python runners that drive a live server with the
`mysqltest` client from the MySQL 8.0 test suite. See
[mtesting.md](mtesting.md).

## Debugging

- Logging uses `tracing`; the server reads the filter from `--log-level` or
  `RUST_LOG`, for example `RUST_LOG=roodb=debug` (`src/logging.rs`).
- `scripts/perf-profile.sh` runs the integration tests under `samply` and
  writes a profile to `profiles/`; `scripts/analyze-profile.sh` extracts the
  hot spots from one (`scripts/analyze-profile.sh [profile.json.gz]`).
  `scripts/perf-profile.sh --help` lists its options.
- [admin.md](admin.md#troubleshooting) covers start-up and connection
  problems.

## Benchmarks

`bench/run.sh` is the unified benchmark runner against RooDB and MySQL 8.0
in Docker, writing one JSON result file under `bench/results/`. It invokes
modular `bench/oltp.py` (sysbench OLTP workloads: `oltp_point_select`,
`oltp_read_only`, `oltp_read_write`, `oltp_write_only`) and
`bench/predicates.py` (equivalent `OR` vs `IN`,
constant `IN` lists of 1–100,000 values, sparse vs dense PK membership,
overlapping ranges, wide-row selective filters, binary prepared statements,
NULL/coercion edge cases, and concurrent pathological queries with p99
point-select tail latency). Pass `--suite=all|oltp|predicates` to select
suites. It needs `sysbench`, `openssl`, `python3`, `python3-mysqldb` and,
for the MySQL side, `docker`. `bench/compare.sh a.json b.json` compares
both OLTP and predicate results between two JSON files and needs `jq`. The
server's data directory for a run is created under `$TMPDIR` (default
`/tmp`) and removed afterwards; the tests put their data there too, so
point `TMPDIR` at a volume with room.

```bash
bench/run.sh --table-size=100000 --duration=30
```

Run all workloads rather than a single one, and compare before against after
and RooDB against MySQL.

## Documentation map

| File | Contents |
|------|----------|
| [README.md](README.md) | What RooDB is; quick start |
| [SQL.md](SQL.md) | Supported SQL |
| [admin.md](admin.md) | Configuration, deployment, users and privileges, backup, troubleshooting |
| [design.md](design.md) | Architecture and per-module reference |
| [LOCKING.md](LOCKING.md) | Locks, lock ordering, atomics |
| [mtesting.md](mtesting.md) | MySQL test suite integration and status |
| [doc/ROADMAP.md](doc/ROADMAP.md) | Work that remains, in order; finished items are deleted from it |
