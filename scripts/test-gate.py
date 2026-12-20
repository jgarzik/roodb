#!/usr/bin/env python3
"""Unified test-gate runner for RooDB (light, heavy, release, mtr-sweep).

Aligns local validation for both humans and coding agents with bounded host
resource usage (no RUSTFLAGS/linker overrides, conservative auto-sized
concurrency, lightweight test-server footprints):

  light     Per-commit quick gate (target <= 1-2 min):
            fmt, clippy, --profile fast Rust unit + integration tests
            (or --changed / --filter targeted subset), plus custom mysqltest.

  heavy     Per-phase local gate complementary to CI (skips Rust/posix tests
            already run by .github/workflows/ci.yml unless --include-ci is set):
            fmt, clippy, --profile fast bin build, parallel custom mysqltest,
            parallel curated MTR, and official mysql-testsuite-8.0 main
            regression gate.

  release   Pre-push / CI parity gate:
            fmt, clippy, full LTO --release build + cargo test, posix I/O
            subset, and parallel MySQL/MTR checks on target/release binaries.

  mtr-sweep Parallel sweep of official Ubuntu mysql-testsuite-8.0 suites
            (--suite main, main,innodb, all) for diagnosis.

  conformance  Require every applicable upstream case to pass in isolation.

External SQL suites are registered in EXTERNAL_SUITES so future standard
Ubuntu SQL test suites can plug directly into `heavy` / `--extra-suites`.
"""

import argparse
from dataclasses import dataclass
import os
import subprocess
import sys
import time
from typing import Callable, Dict, List, Optional, Sequence, Tuple

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, ".."))
MYSQLTEST_BIN = "/usr/lib/mysql-test/bin/mysqltest"
MYSQL_COMPAT_DIR = os.path.join(PROJECT_ROOT, "tests", "mysql_compat")

# Rust integration test binaries and `suite` modules that exercise the file
# I/O backend directly (used by the heavy gate's ROODB_IO_BACKEND=posix pass;
# CI still runs the entire suite under posix).
POSIX_IO_BINARIES = [
    "io_engine",
    "storage_tests",
    "lsm_durability",
    "raft_log_store",
]
POSIX_IO_SUITE_FILTERS = [
    "roodb_suite::crash",
    "roodb_suite::restart",
    "roodb_suite::cluster_binary",
    "roodb_suite::lifecycle",
    "roodb_suite::migration",
]


def default_rust_jobs() -> int:
    """Conservative default concurrency for Rust test threads / server pool."""
    env_val = os.environ.get("ROODB_TEST_JOBS")
    if env_val:
        try:
            parsed = int(env_val)
            if parsed > 0:
                return parsed
        except ValueError:
            pass
    cpus = os.cpu_count() or 4
    return max(4, min(cpus // 2, 12))


def default_mtr_jobs() -> int:
    """Conservative default worker count for parallel MySQL/MTR servers."""
    env_val = os.environ.get("ROODB_MTR_JOBS")
    if env_val:
        try:
            parsed = int(env_val)
            if parsed > 0:
                return parsed
        except ValueError:
            pass
    cpus = os.cpu_count() or 4
    return max(2, min(cpus // 2, 10))


def resolve_jobs(explicit_jobs: Optional[int]) -> Tuple[int, int]:
    """Return (rust_jobs, mtr_jobs), honoring explicit --jobs over env defaults."""
    if explicit_jobs is not None:
        if explicit_jobs < 1:
            raise ValueError("--jobs must be >= 1")
        return explicit_jobs, explicit_jobs
    return default_rust_jobs(), default_mtr_jobs()


def cargo_profile_args(profile: str) -> List[str]:
    if profile == "release":
        return ["--release"]
    return ["--profile", profile]


@dataclass
class ExternalSuite:
    """Pluggable external SQL test suite definition."""
    name: str
    description: str
    is_available: Callable[[], bool]
    unavailable_hint: str
    build_cmd: Callable[[str, int, bool], List[str]]


def _mysqltest_available() -> bool:
    return os.path.exists(MYSQLTEST_BIN)


# Suite registry: add future standard-found-in-Ubuntu SQL test suites here.
EXTERNAL_SUITES: Dict[str, ExternalSuite] = {
    "mysql-custom": ExternalSuite(
        name="mysql-custom",
        description="23 custom MySQL compatibility tests (tests/mysql_compat/t/)",
        is_available=_mysqltest_available,
        unavailable_hint="install mysql-testsuite-8.0 (missing /usr/lib/mysql-test/bin/mysqltest)",
        build_cmd=lambda profile, jobs, quiet: [
            sys.executable,
            os.path.join(MYSQL_COMPAT_DIR, "run_mysql_tests.py"),
            "--profile", profile,
            "--jobs", str(jobs),
            *(["--quiet"] if quiet else []),
        ],
    ),
    "mtr-curated": ExternalSuite(
        name="mtr-curated",
        description="Curated official MySQL tests with baseline regression check",
        is_available=_mysqltest_available,
        unavailable_hint="install mysql-testsuite-8.0 (missing /usr/lib/mysql-test/bin/mysqltest)",
        build_cmd=lambda profile, jobs, quiet: [
            sys.executable,
            os.path.join(MYSQL_COMPAT_DIR, "run_mtr_tests.py"),
            "--profile", profile,
            "--jobs", str(jobs),
            *(["--quiet"] if quiet else []),
        ],
    ),
}


@dataclass
class Stage:
    name: str
    cmd: List[str]
    env_overrides: Optional[Dict[str, str]] = None
    skip_reason: Optional[str] = None


@dataclass
class StageResult:
    name: str
    status: str  # PASS, FAIL, SKIP
    duration: float
    returncode: int = 0
    note: str = ""


def detect_changed_targets() -> Tuple[List[str], List[str]]:
    """Map uncommitted + branch-modified files to targeted test binaries & suite filters.

    Returns (test_binaries, suite_filters). Empty lists mean fall back to full suite.
    """
    try:
        out = subprocess.check_output(
            ["git", "status", "--porcelain"],
            cwd=PROJECT_ROOT, text=True, stderr=subprocess.DEVNULL,
        )
    except Exception:
        return [], []

    paths = []
    for line in out.splitlines():
        if len(line) >= 4:
            p = line[3:].strip()
            if " -> " in p:
                p = p.split(" -> ", 1)[1]
            paths.append(p)

    if not paths:
        return [], []

    bins = set()
    suite_filters = set()
    for p in paths:
        if p.startswith("src/io/"):
            bins.add("io_engine")
        elif p.startswith("src/storage/"):
            bins.update(["storage_tests", "lsm_durability"])
            suite_filters.update(["roodb_suite::crash", "roodb_suite::restart"])
        elif p.startswith("src/raft/"):
            bins.add("raft_log_store")
            suite_filters.update(["roodb_suite::raft_cluster", "roodb_suite::cluster_binary"])
        elif p.startswith("src/sql/"):
            bins.add("sql_tests")
            suite_filters.update(["roodb_suite::ddl", "roodb_suite::dml", "roodb_suite::queries"])
        elif p.startswith("src/planner/"):
            bins.add("planner_tests")
            suite_filters.add("roodb_suite::queries")
        elif p.startswith("src/executor/"):
            bins.add("executor_tests")
            suite_filters.update(["roodb_suite::dml", "roodb_suite::queries", "roodb_suite::types"])
        elif p.startswith("src/txn/"):
            suite_filters.update([
                "roodb_suite::transactions",
                "roodb_suite::locking",
                "roodb_suite::lock_tables",
                "roodb_suite::metadata_locks",
                "roodb_suite::snapshots",
            ])
        elif p.startswith("src/protocol/tds/"):
            suite_filters.add("roodb_suite::tds")
        elif p.startswith("src/protocol/"):
            suite_filters.update(["roodb_suite::protocol_tests", "roodb_suite::auth"])
        elif p.startswith("src/config.rs") or p.startswith("src/main.rs") or p.startswith("src/server/startup.rs"):
            suite_filters.update(["roodb_suite::config_file", "roodb_suite::lifecycle"])
        elif p.startswith("tests/roodb_suite/"):
            rel = p[len("tests/roodb_suite/"):]
            mod = rel.split("/", 1)[0].removesuffix(".rs")
            if mod not in ("mod", "harness"):
                suite_filters.add(f"roodb_suite::{mod}")
        elif p.startswith("tests/") and p.endswith(".rs"):
            stem = os.path.splitext(os.path.basename(p))[0]
            if stem != "suite":
                bins.add(stem)

    return sorted(bins), sorted(suite_filters)


def make_external_stage(suite_name: str, profile: str, jobs: int, quiet: bool) -> Stage:
    if suite_name.startswith("mtr-official:"):
        official_suites = suite_name.split(":", 1)[1]
        if not _mysqltest_available():
            return Stage(
                name=suite_name,
                cmd=[],
                skip_reason="install mysql-testsuite-8.0 (missing /usr/lib/mysql-test/bin/mysqltest)",
            )
        cmd = [
            sys.executable,
            os.path.join(MYSQL_COMPAT_DIR, "run_mtr_tests.py"),
            "--suite", official_suites,
            "--profile", profile,
            "--jobs", str(jobs),
            *(["--quiet"] if quiet else []),
        ]
        if "," not in official_suites:
            baseline_path = os.path.join(
                MYSQL_COMPAT_DIR, f"mtr_official_{official_suites}_baseline.json"
            )
            if os.path.exists(baseline_path):
                cmd.extend(["--baseline", baseline_path])
        return Stage(name=suite_name, cmd=cmd)

    if suite_name not in EXTERNAL_SUITES:
        raise ValueError(
            f"Unknown external suite '{suite_name}'. Available: {', '.join(sorted(EXTERNAL_SUITES))}, "
            "or mtr-official:<suite[,suite...]>"
        )
    spec = EXTERNAL_SUITES[suite_name]
    if not spec.is_available():
        return Stage(name=spec.name, cmd=[], skip_reason=spec.unavailable_hint)
    return Stage(name=spec.name, cmd=spec.build_cmd(profile, jobs, quiet))


def run_stages(stages: Sequence[Stage], fail_fast: bool, dry_run: bool = False) -> Tuple[List[StageResult], int]:
    results: List[StageResult] = []
    overall_rc = 0

    for idx, stage in enumerate(stages, start=1):
        prefix = f"[{idx}/{len(stages)}] {stage.name}"
        if stage.skip_reason:
            print(f"\n==> {prefix} [SKIP: {stage.skip_reason}]")
            results.append(StageResult(stage.name, "SKIP", 0.0, note=stage.skip_reason))
            continue

        env_desc = ""
        if stage.env_overrides:
            env_desc = " ".join(f"{k}={v}" for k, v in stage.env_overrides.items()) + " "
        cmd_str = env_desc + " ".join(stage.cmd)
        print(f"\n==> {prefix}")
        print(f"    $ {cmd_str}", flush=True)

        if dry_run:
            results.append(StageResult(stage.name, "PASS", 0.0, note="dry-run"))
            continue

        env = os.environ.copy()
        if stage.env_overrides:
            env.update(stage.env_overrides)

        t0 = time.monotonic()
        proc = subprocess.run(stage.cmd, cwd=PROJECT_ROOT, env=env)
        elapsed = time.monotonic() - t0

        if proc.returncode == 0:
            results.append(StageResult(stage.name, "PASS", elapsed, 0))
        else:
            results.append(StageResult(stage.name, "FAIL", elapsed, proc.returncode))
            overall_rc = proc.returncode or 1
            if fail_fast:
                break

    return results, overall_rc


def print_summary(gate: str, results: Sequence[StageResult], total_elapsed: float) -> None:
    print(f"\n{'='*68}")
    print(f"RooDB Test Gate Summary: {gate} (total {total_elapsed:.2f}s)")
    print(f"{'-'*68}")
    for r in results:
        color = {"PASS": "\033[32m", "FAIL": "\033[31m", "SKIP": "\033[90m"}[r.status]
        note = f"  ({r.note})" if r.note else ""
        print(f"  {color}{r.status:4s}\033[0m  {r.name:36s}  {r.duration:7.2f}s{note}")
    print(f"{'='*68}")


def build_light_stages(args) -> List[Stage]:
    rust_jobs, mtr_jobs = resolve_jobs(args.jobs)
    test_env = {"ROODB_TEST_MAX_SERVERS": str(rust_jobs)}
    prof = cargo_profile_args("fast")
    libtest_args = ["--", f"--test-threads={rust_jobs}", "--quiet"]

    stages = [
        Stage("test harness", [sys.executable, "-B", os.path.join(MYSQL_COMPAT_DIR, "test_conformance.py")]),
        Stage("cargo fmt", ["cargo", "fmt", "--check"]),
        Stage("cargo clippy", ["cargo", "clippy", "--all-targets", "--", "-D", "warnings"]),
    ]

    needs_test_bins = False
    if args.filter:
        stages.append(
            Stage(
                f"cargo test (fast, filter={args.filter})",
                ["cargo", "test", *prof, args.filter, *libtest_args],
                env_overrides=test_env,
            )
        )
        needs_test_bins = True
    elif args.changed:
        bins, suite_filters = detect_changed_targets()
        stages.append(
            Stage(
                "cargo test (fast, lib)",
                ["cargo", "test", *prof, "--lib", *libtest_args],
                env_overrides=test_env,
            )
        )
        if not bins and not suite_filters:
            stages.append(
                Stage(
                    "cargo test (fast, integration)",
                    ["cargo", "test", *prof, "--tests", *libtest_args],
                    env_overrides=test_env,
                )
            )
        else:
            if bins:
                bin_args = []
                for b in bins:
                    bin_args.extend(["--test", b])
                stages.append(
                    Stage(
                        f"cargo test (fast, bins: {','.join(bins)})",
                        ["cargo", "test", *prof, *bin_args, *libtest_args],
                        env_overrides=test_env,
                    )
                )
            if suite_filters:
                stages.append(
                    Stage(
                        f"cargo test (fast, suite: {len(suite_filters)} mod(s))",
                        ["cargo", "test", *prof, "--test", "suite", "--", f"--test-threads={rust_jobs}", "--quiet", *suite_filters],
                        env_overrides=test_env,
                    )
                )
            else:
                needs_test_bins = True
    else:
        stages.append(
            Stage(
                "cargo test (fast, all)",
                ["cargo", "test", *prof, *libtest_args],
                env_overrides=test_env,
            )
        )

    if not args.skip_compat:
        if needs_test_bins:
            # Ensure roodb/roodb_init binaries are fresh without splitting
            # Cargo's dev-dependency feature cache.
            stages.append(
                Stage(
                    "cargo build (fast, test bins)",
                    ["cargo", "test", *prof, "--test", "suite", "--no-run"],
                )
            )
        stages.append(make_external_stage("mysql-custom", "fast", mtr_jobs, quiet=True))

    return stages


def build_heavy_or_release_stages(args, profile: str) -> List[Stage]:
    rust_jobs, mtr_jobs = resolve_jobs(args.jobs)
    test_env = {"ROODB_TEST_MAX_SERVERS": str(rust_jobs)}
    posix_env = {**test_env, "ROODB_IO_BACKEND": "posix"}
    prof = cargo_profile_args(profile)
    libtest_args = ["--", f"--test-threads={rust_jobs}", "--quiet"]
    include_ci = (profile == "release") or getattr(args, "include_ci", False)

    stages = [
        Stage("test harness", [sys.executable, "-B", os.path.join(MYSQL_COMPAT_DIR, "test_conformance.py")]),
        Stage("cargo fmt", ["cargo", "fmt", "--check"]),
        Stage("cargo clippy", ["cargo", "clippy", "--all-targets", "--", "-D", "warnings"]),
    ]

    if include_ci:
        # Note: `cargo test` compiles `roodb` and `roodb_init` via `suite`'s
        # CARGO_BIN_EXE_* dependency in the same feature graph, avoiding a second
        # full compilation of all crates.
        stages.append(
            Stage(
                f"cargo test ({profile}, all)",
                ["cargo", "test", *prof, *libtest_args],
                env_overrides=test_env,
            )
        )

        posix_bin_args = []
        for b in POSIX_IO_BINARIES:
            posix_bin_args.extend(["--test", b])
        stages.append(
            Stage(
                f"cargo test ({profile}, posix I/O libs)",
                ["cargo", "test", *prof, *posix_bin_args, *libtest_args],
                env_overrides=posix_env,
            )
        )
        stages.append(
            Stage(
                f"cargo test ({profile}, posix I/O suite)",
                [
                    "cargo", "test", *prof, "--test", "suite",
                    "--", f"--test-threads={rust_jobs}", "--quiet", *POSIX_IO_SUITE_FILTERS,
                ],
                env_overrides=posix_env,
            )
        )
    elif not args.skip_compat or args.extra_suites:
        # CI (.github/workflows/ci.yml) already runs `cargo test --profile fast`
        # and `ROODB_IO_BACKEND=posix cargo test --profile fast`. Build only the
        # server binaries locally so MySQL/MTR suites (not run in CI) can execute.
        stages.append(
            Stage(
                f"cargo build ({profile}, bins)",
                ["cargo", "build", *prof, "--bins"],
            )
        )

    if not args.skip_compat:
        stages.append(make_external_stage("mysql-custom", profile, mtr_jobs, quiet=True))
        stages.append(make_external_stage("mtr-curated", profile, mtr_jobs, quiet=True))
        if not include_ci:
            for suite_key in ("main", "gcol", "json", "sys_vars", "funcs_1"):
                stage_name = f"mtr-official:{suite_key}"
                if stage_name not in args.extra_suites:
                    baseline_path = os.path.join(
                        MYSQL_COMPAT_DIR, f"mtr_official_{suite_key}_baseline.json"
                    )
                    if os.path.exists(baseline_path):
                        stages.append(
                            make_external_stage(stage_name, profile, mtr_jobs, quiet=True)
                        )

    for extra in args.extra_suites:
        stages.append(make_external_stage(extra, profile, mtr_jobs, quiet=True))

    return stages


def build_mtr_sweep_stages(args) -> List[Stage]:
    _, mtr_jobs = resolve_jobs(args.jobs)
    prof = cargo_profile_args(args.profile)
    stages: List[Stage] = []

    if not args.no_build:
        stages.append(
            Stage(
                f"cargo build ({args.profile}, test bins)",
                ["cargo", "test", *prof, "--test", "suite", "--no-run"],
            )
        )

    if not _mysqltest_available():
        stages.append(
            Stage(
                f"mtr-sweep ({args.suite})",
                [],
                skip_reason="install mysql-testsuite-8.0 (missing /usr/lib/mysql-test/bin/mysqltest)",
            )
        )
        return stages

    cmd = [
        sys.executable,
        os.path.join(MYSQL_COMPAT_DIR, "run_mtr_tests.py"),
        "--suite", args.suite,
        "--profile", args.profile,
        "--jobs", str(mtr_jobs),
        "--timeout", str(args.timeout),
    ]
    if args.filter:
        cmd.extend(["--filter", args.filter])
    if args.limit > 0:
        cmd.extend(["--limit", str(args.limit)])
    if args.baseline:
        cmd.extend(["--baseline", args.baseline])
    if args.update_baseline:
        cmd.append("--update-baseline")
    if args.force_baseline:
        cmd.append("--force-baseline")
    if args.json_report:
        cmd.extend(["--json-report", args.json_report])
    if args.quiet:
        cmd.append("--quiet")

    stages.append(Stage(f"mtr-sweep ({args.suite})", cmd))
    return stages


def add_common_flags(subparser: argparse.ArgumentParser, default_fail_fast: bool) -> None:
    subparser.add_argument(
        "--jobs", "-j", type=int, default=None,
        help=(
            f"Override concurrency for Rust tests and MTR workers "
            f"(defaults: Rust={default_rust_jobs()}, MTR={default_mtr_jobs()})"
        ),
    )
    subparser.add_argument(
        "--fail-fast", dest="fail_fast", action="store_true", default=default_fail_fast,
        help="Stop immediately on the first failing stage",
    )
    subparser.add_argument(
        "--no-fail-fast", dest="fail_fast", action="store_false",
        help="Run all stages even if an earlier stage fails",
    )
    subparser.add_argument(
        "--dry-run", action="store_true",
        help="Print the stages and commands that would run without executing them",
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Unified RooDB test-gate runner (light, heavy, release, mtr-sweep)"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_light = sub.add_parser("light", help="Per-commit fast gate (fmt, clippy, fast cargo test, custom compat)")
    add_common_flags(p_light, default_fail_fast=True)
    p_light.add_argument("--filter", type=str, default="", help="Filter Rust tests by name/module")
    p_light.add_argument(
        "--changed", action="store_true",
        help="Auto-target Rust integration tests from git status (always runs lib unit tests)",
    )
    p_light.add_argument("--skip-compat", action="store_true", help="Skip custom mysqltest smoke tests")

    p_heavy = sub.add_parser(
        "heavy",
        help="Local gate complementary to CI (fmt, clippy, fast bins, MySQL/MTR + official main; skips CI Rust/posix tests unless --include-ci)",
    )
    add_common_flags(p_heavy, default_fail_fast=True)
    p_heavy.add_argument(
        "--include-ci", action="store_true",
        help="Also run full Rust and posix I/O cargo tests that GitHub Actions CI already runs",
    )
    p_heavy.add_argument("--skip-compat", action="store_true", help="Skip MySQL/MTR compat stages")
    p_heavy.add_argument(
        "--extra-suite", dest="extra_suites", action="append", default=[],
        help="Additional registered external suite to run (e.g. mtr-official:main)",
    )

    p_release = sub.add_parser("release", help="Pre-push gate (full LTO --release build + tests + MySQL/MTR)")
    add_common_flags(p_release, default_fail_fast=True)
    p_release.add_argument("--skip-compat", action="store_true", help="Skip MySQL/MTR compat stages")
    p_release.add_argument(
        "--extra-suite", dest="extra_suites", action="append", default=[],
        help="Additional registered external suite to run (e.g. mtr-official:main)",
    )

    p_sweep = sub.add_parser("mtr-sweep", help="Parallel sweep of official Ubuntu mysql-testsuite-8.0 suites")
    add_common_flags(p_sweep, default_fail_fast=True)
    p_sweep.add_argument("--suite", type=str, default="main", help="Suite(s) to sweep: main, innodb, all, ... (default: main)")
    p_sweep.add_argument("--profile", choices=["fast", "release"], default="fast", help="Build profile (default: fast)")
    p_sweep.add_argument("--no-build", action="store_true", help="Skip building roodb/roodb_init before sweeping")
    p_sweep.add_argument("--filter", type=str, default="", help="Only run tests matching substring")
    p_sweep.add_argument("--limit", type=int, default=0, help="Cap number of tests (0 = all)")
    p_sweep.add_argument("--timeout", type=int, default=30, help="Per-test timeout in seconds (default: 30)")
    p_sweep.add_argument("--baseline", type=str, default="", help="Optional baseline/xfail manifest JSON path")
    p_sweep.add_argument("--update-baseline", action="store_true", help="Update the baseline manifest from this sweep")
    p_sweep.add_argument("--force-baseline", action="store_true", help="Allow --update-baseline on filtered/limited runs")
    p_sweep.add_argument("--json-report", type=str, default="", help="Write machine-readable JSON summary report")
    p_sweep.add_argument("--quiet", "-q", action="store_true", default=True, help="Only print failures/XPASS/summary")
    p_sweep.add_argument("--verbose", "-v", dest="quiet", action="store_false", help="Print every test outcome")

    strict = sub.add_parser("conformance", help="Require 100% applicable MySQL tests")
    add_common_flags(strict, default_fail_fast=True)
    strict.add_argument("--suite", nargs="+", default=["all"],
                        help="Official suites to qualify (default: all)")
    strict.add_argument("--profile", choices=["fast", "release"], default="fast")
    strict.add_argument("--timeout", type=int, default=60)
    strict.add_argument("--json-report", default=os.path.join(PROJECT_ROOT, "target/conformance.json"))

    args = parser.parse_args()

    try:
        if args.command == "light":
            stages = build_light_stages(args)
        elif args.command == "heavy":
            stages = build_heavy_or_release_stages(args, "fast")
        elif args.command == "release":
            stages = build_heavy_or_release_stages(args, "release")
        elif args.command == "conformance":
            rust_jobs, workers = resolve_jobs(args.jobs)
            stages = [
                Stage("build", ["cargo", "build", "--bins", "--locked",
                                *cargo_profile_args(args.profile), "-j", str(rust_jobs)]),
                Stage("conformance", [
                    sys.executable, os.path.join(MYSQL_COMPAT_DIR, "conformance.py"),
                    "--suite", *args.suite,
                    "--profile", args.profile, "--jobs", str(workers),
                    "--timeout", str(args.timeout), "--json-report", args.json_report,
                ]),
            ]
        elif args.command == "mtr-sweep":
            stages = build_mtr_sweep_stages(args)
        else:
            parser.error(f"Unknown command: {args.command}")
            return 2
    except ValueError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 2

    t0 = time.monotonic()
    results, rc = run_stages(stages, fail_fast=args.fail_fast, dry_run=args.dry_run)
    total = time.monotonic() - t0
    print_summary(args.command, results, total)
    return rc


if __name__ == "__main__":
    sys.exit(main())
