# RooDB

Rust SQL database: two wire protocols (MySQL-compatible, TDS) over one query engine, LSM storage, Raft log.

Read on demand: `CONTRIBUTING.md` (layout, key types, query flow, tests, debugging), `design.md` (internals), `LOCKING.md`, `admin.md` (flags, deployment), `SQL.md` (supported SQL), `doc/ROADMAP.md` (remaining work, in order).

## Before every commit (non-negotiable)

All four must pass with ZERO warnings:

```bash
cargo build --release
cargo clippy --all-targets
cargo fmt --check
cargo test --release
```

- `#[allow(dead_code)]` is banned.
- No commit may leave a document stale. In the same commit, update every doc the change affects: `SQL.md` whenever supported SQL changes; likewise `design.md`, `admin.md`, `LOCKING.md`, `README.md`, `CONTRIBUTING.md`, `CLAUDE.md`.
- `doc/ROADMAP.md` is the plan. Phases have three-letter codes and are listed in the order they are done. When an item is finished, delete it from the file in the same commit; add newly found work to it. The file is empty when the work is done.

## Invariants

- TLS only: no plaintext network path, for clients or Raft.
- Both protocols (`src/protocol/roodb/`, `src/protocol/tds/`) are thin front-ends over `QueryEngine` (`src/server/query/`), differing only in framing, login and result encoding. SQL behaviour belongs in the engine.
- File I/O is direct I/O: buffers must be 4 KiB-aligned (`AlignedBuffer::page()` / `AlignedBuffer::pages(n)`).
- io_uring code is Linux-only (`#[cfg(target_os = "linux")]`). The backend is chosen at run time (`--io-backend auto|uring|posix`, `ROODB_IO_BACKEND`; `auto` falls back to posix), so everything must work on both. CI runs the tests a second time with `ROODB_IO_BACKEND=posix`.

## Tests

- Server-level integration tests all build into one test binary, `suite` (`tests/suite.rs`, `tests/roodb_suite/`). Most share one server process: use unique table names.
- Use `--release` for Raft cluster tests (timing sensitive).
- `tests/roodb_suite/windows_installer.rs` installs and removes the real MSI and service: `#[ignore]`d, run only by `.github/workflows/windows-installer.yml` on disposable runners. Never run it locally.

## Windows

- `src/service.rs` (`cfg(windows)`) runs `server::startup::run` under the service control manager; the installer is `packaging/windows/roodb.wxs`. Keep Windows code thin: behaviour belongs in the platform-neutral code.
- Windows exists only on CI runners. Before pushing, type-check every `cfg(windows)` path: `cargo clippy --target x86_64-pc-windows-gnu --all-targets -- -D warnings`.

## Debugging

Put debug/diagnostic/test logic in a wrapper script `/tmp/<name>.sh`; update and re-run that same script rather than issuing ad hoc commands, to minimise prompts.

## Benchmarking

- Always run ALL workloads; never filter to one. Run the full A/B comparison every time.
- Command: `bench/run.sh --table-size=100000 --duration=30`
- Afterwards show a comparison table of ALL workloads: before vs after, RooDB vs MySQL.
- Use `bench/compare.sh` against a baseline when one is available.
