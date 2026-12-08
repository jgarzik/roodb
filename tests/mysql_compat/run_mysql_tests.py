#!/usr/bin/env python3
"""
MySQL compatibility test harness for RooDB.

Runs custom smoke tests (tests/mysql_compat/t/*.test) or official MySQL suite
tests against a parallel pool of lightweight RooDB workers.

Usage:
    python3 tests/mysql_compat/run_mysql_tests.py                # run custom tests (parallel)
    python3 tests/mysql_compat/run_mysql_tests.py --profile fast # use target/fast binaries
    python3 tests/mysql_compat/run_mysql_tests.py --jobs 4       # override worker count
    python3 tests/mysql_compat/run_mysql_tests.py --mysql-tests  # run official main suite
    python3 tests/mysql_compat/run_mysql_tests.py --record       # record expected results
"""

import argparse
import glob
import os
import sys
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from harness import (  # noqa: E402
    MYSQL_TEST_DIR,
    PROJECT_ROOT,
    TestCase,
    TestOutcome,
    default_jobs,
    run_parallel_suite,
)

DEFAULT_REJECT_DIR = os.path.join(PROJECT_ROOT, "target", "mtr-rejects", "custom")


def find_custom_tests():
    """Find all .test files in t/ directory."""
    test_dir = os.path.join(SCRIPT_DIR, "t")
    return sorted(glob.glob(os.path.join(test_dir, "*.test")))


def find_mysql_suite_tests():
    """Find MySQL test suite .test files."""
    suite_dir = os.path.join(MYSQL_TEST_DIR, "suite", "main", "t")
    if not os.path.exists(suite_dir):
        suite_dir = os.path.join(MYSQL_TEST_DIR, "t")
    if not os.path.exists(suite_dir):
        return []
    return sorted(glob.glob(os.path.join(suite_dir, "*.test")))


def main():
    parser = argparse.ArgumentParser(description="MySQL compatibility test harness for RooDB")
    parser.add_argument(
        "--mysql-tests", action="store_true",
        help="Run MySQL test suite tests instead of custom tests",
    )
    parser.add_argument(
        "--record", action="store_true",
        help="Record expected results (first run)",
    )
    parser.add_argument(
        "--filter", type=str, default="",
        help="Only run tests matching this substring",
    )
    parser.add_argument(
        "--port", type=int, default=None,
        help="Explicit port for single-worker runs (default: dynamic free ports)",
    )
    parser.add_argument(
        "--jobs", "-j", type=int, default=default_jobs(),
        help=f"Parallel RooDB worker servers (default: {default_jobs()})",
    )
    parser.add_argument(
        "--profile", choices=["auto", "fast", "release"], default="auto",
        help="Cargo build profile to run (default: auto)",
    )
    parser.add_argument(
        "--timeout", type=int, default=30,
        help="Per-test timeout in seconds (default: 30)",
    )
    parser.add_argument(
        "--reject-dir", type=str, default=DEFAULT_REJECT_DIR,
        help=f"Directory for .reject diff files (default: {DEFAULT_REJECT_DIR})",
    )
    parser.add_argument(
        "--quiet", "-q", action="store_true",
        help="Only print failures and summary",
    )
    args = parser.parse_args()

    if args.mysql_tests:
        test_files = find_mysql_suite_tests()
        result_dir = os.path.join(MYSQL_TEST_DIR, "r")
    else:
        test_files = find_custom_tests()
        result_dir = os.path.join(SCRIPT_DIR, "r")

    if args.filter:
        test_files = [t for t in test_files if args.filter in os.path.basename(t)]

    if not test_files:
        print("No test files found!")
        return 1

    cases = []
    for test_file in test_files:
        test_name = os.path.splitext(os.path.basename(test_file))[0]
        result_file = os.path.join(result_dir, f"{test_name}.result")
        size = os.path.getsize(test_file) if os.path.exists(test_file) else 0
        cases.append(
            TestCase(
                test_id=test_name,
                display_name=test_name,
                test_file=test_file,
                result_file=result_file,
                basedir=MYSQL_TEST_DIR,
                preamble="",
                timeout=args.timeout,
                inline_reset=True,
                size_hint=size,
            )
        )

    symbols = {
        "pass": "\033[32m[PASS]\033[0m",
        "mismatch": "\033[33m[MISMATCH]\033[0m",
        "error": "\033[31m[ERROR]\033[0m",
        "skip": "\033[90m[SKIP]\033[0m",
        "recorded": "\033[36m[RECORD]\033[0m",
    }

    def on_result(outcome: TestOutcome) -> None:
        if args.quiet and outcome.status in ("pass", "recorded"):
            return
        print(f"  {symbols[outcome.status]} {outcome.test.display_name} ({outcome.duration:.2f}s)")
        if outcome.detail and outcome.status in ("mismatch", "error"):
            for line in outcome.detail.split("\n"):
                line = line.strip()
                if line and not line.startswith("WARNING:"):
                    print(f"         {line[:120]}")
                    break

    t0 = time.monotonic()
    effective_workers = max(1, min(args.jobs, len(cases)))
    print(f"Running {len(cases)} tests across {effective_workers} worker(s)...")

    try:
        outcomes, resolved_profile = run_parallel_suite(
            cases,
            jobs=effective_workers,
            profile=args.profile,
            record=args.record,
            reject_dir=args.reject_dir,
            explicit_port=args.port,
            on_result=on_result,
        )
    except RuntimeError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1

    elapsed = time.monotonic() - t0
    counts = {"pass": 0, "mismatch": 0, "error": 0, "skip": 0, "recorded": 0}
    for o in outcomes:
        counts[o.status] += 1

    print(f"\n{'='*60}")
    print(f"MySQL Compat Results ({resolved_profile}, {effective_workers}w, {elapsed:.2f}s): {len(outcomes)} total")
    if counts["recorded"]:
        print(f"  Recorded:  {counts['recorded']}")
    print(f"  Passed:    {counts['pass']}")
    print(f"  Mismatch:  {counts['mismatch']}")
    print(f"  Error:     {counts['error']}")
    if counts["skip"]:
        print(f"  Skip:      {counts['skip']}")
    print(f"{'='*60}")

    return 0 if (counts["error"] == 0 and counts["mismatch"] == 0) else 1


if __name__ == "__main__":
    sys.exit(main())
