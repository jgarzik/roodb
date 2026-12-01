#!/usr/bin/env python3
"""
Modular sysbench OLTP benchmark suite for RooDB vs MySQL.

Invoked by bench/run.sh (master runner) or runnable standalone against
already-running RooDB / MySQL servers.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from typing import Any, Dict, List, Optional

ALL_WORKLOADS = [
    "oltp_point_select",
    "oltp_read_only",
    "oltp_read_write",
    "oltp_write_only",
]


def _match_float(pattern: str, text: str) -> float:
    m = re.search(pattern, text, re.MULTILINE)
    if not m:
        return 0.0
    try:
        return float(m.group(1))
    except ValueError:
        return 0.0


def _match_int(pattern: str, text: str) -> int:
    m = re.search(pattern, text, re.MULTILINE)
    if not m:
        return 0
    try:
        return int(m.group(1))
    except ValueError:
        return 0


def parse_sysbench(output: str) -> Dict[str, Any]:
    """Parse sysbench summary metrics from stdout/stderr text."""
    return {
        "tps": _match_float(
            r"transactions:\s+\d+\s+\(([0-9.]+)\s+per sec\.", output
        ),
        "qps": _match_float(
            r"queries:\s+\d+\s+\(([0-9.]+)\s+per sec\.", output
        ),
        "latency_avg_ms": _match_float(r"^\s+avg:\s+([0-9.]+)", output),
        "latency_p95_ms": _match_float(
            r"95th percentile:\s+([0-9.]+)", output
        ),
        "latency_p99_ms": _match_float(
            r"99th percentile:\s+([0-9.]+)", output
        ),
        "latency_min_ms": _match_float(r"^\s+min:\s+([0-9.]+)", output),
        "latency_max_ms": _match_float(r"^\s+max:\s+([0-9.]+)", output),
        "transactions": _match_int(
            r"transactions:\s+(\d+)\s+\([0-9.]+\s+per sec\.", output
        ),
        "errors": _match_int(r"ignored errors:\s+(\d+)", output),
    }


def pid_alive(pid_str: str) -> bool:
    if not pid_str:
        return True
    try:
        pid = int(pid_str)
    except ValueError:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def run_sysbench(
    target: str,
    workload: str,
    phase: str,
    args: argparse.Namespace,
    timeout_secs: int,
) -> subprocess.CompletedProcess[str]:
    port = args.mysql_port if target == "mysql" else args.roodb_port
    # Don't pass --mysql-ssl=on; RooDB advertises CLIENT_SSL and libmysqlclient
    # auto-upgrades. Explicit --mysql-ssl=on triggers SSL_CTX_set_default_verify_paths
    # which fails with self-signed certs in some sysbench builds.
    cmd = [
        "sysbench",
        workload,
        "--mysql-host=127.0.0.1",
        f"--mysql-port={port}",
        "--mysql-user=root",
        f"--mysql-password={args.password}",
        f"--mysql-db={args.db}",
        f"--table-size={args.table_size}",
        f"--tables={args.tables}",
        f"--threads={args.threads}",
        f"--time={args.duration}",
        phase,
    ]
    return subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=timeout_secs,
        check=False,
    )


def run_benchmark(
    target: str,
    workload: str,
    args: argparse.Namespace,
    timeout_secs: int,
) -> Dict[str, Any]:
    print(f"--- {target}: {workload} prepare ---", file=sys.stderr)
    try:
        prep = run_sysbench(target, workload, "prepare", args, timeout_secs)
    except subprocess.TimeoutExpired:
        print(f"ERROR: {target} {workload} prepare timed out", file=sys.stderr)
        return {"error": "prepare failed"}
    if prep.returncode != 0:
        print(f"ERROR: {target} {workload} prepare failed", file=sys.stderr)
        print(f"sysbench output: {prep.stdout}", file=sys.stderr)
        return {"error": "prepare failed"}

    print(f"--- {target}: {workload} run ---", file=sys.stderr)
    try:
        run_res = run_sysbench(target, workload, "run", args, timeout_secs)
    except subprocess.TimeoutExpired:
        print(f"ERROR: {target} {workload} run timed out", file=sys.stderr)
        try:
            run_sysbench(target, workload, "cleanup", args, timeout_secs)
        except subprocess.TimeoutExpired:
            pass
        return {"error": "run failed"}
    if run_res.returncode != 0:
        print(f"ERROR: {target} {workload} run failed", file=sys.stderr)
        print(f"sysbench output: {run_res.stdout}", file=sys.stderr)
        try:
            run_sysbench(target, workload, "cleanup", args, timeout_secs)
        except subprocess.TimeoutExpired:
            pass
        return {"error": "run failed"}

    print(f"--- {target}: {workload} cleanup ---", file=sys.stderr)
    try:
        run_sysbench(target, workload, "cleanup", args, timeout_secs)
    except subprocess.TimeoutExpired:
        pass

    return parse_sysbench(run_res.stdout)


def _fmt_metric(data: Optional[Dict[str, Any]], key: str) -> str:
    if data is None:
        return "-"
    val = data.get(key)
    if val is None:
        return "n/a"
    return str(val)


def print_comparison(
    workload: str,
    mysql_res: Optional[Dict[str, Any]],
    roodb_res: Optional[Dict[str, Any]],
) -> None:
    print()
    print(f"===== {workload} =====")
    print(f"{'':<20} {'MySQL':>12} {'RooDB':>12}")
    print(f"{'---':<20} {'---':>12} {'---':>12}")
    for label, key in (
        ("TPS", "tps"),
        ("Avg Latency (ms)", "latency_avg_ms"),
        ("P95 Latency (ms)", "latency_p95_ms"),
        ("Errors", "errors"),
    ):
        print(
            f"{label:<20} {_fmt_metric(mysql_res, key):>12} "
            f"{_fmt_metric(roodb_res, key):>12}"
        )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Modular sysbench OLTP benchmark suite for RooDB vs MySQL."
    )
    p.add_argument(
        "--workload",
        default="all",
        help="oltp_point_select|oltp_read_only|oltp_read_write|oltp_write_only|all (default: all)",
    )
    p.add_argument(
        "--table-size", type=int, default=10000, help="rows per table (default: 10000)"
    )
    p.add_argument(
        "--tables", type=int, default=1, help="number of tables (default: 1)"
    )
    p.add_argument(
        "--threads", type=int, default=1, help="concurrent threads (default: 1)"
    )
    p.add_argument(
        "--duration", type=int, default=60, help="seconds (default: 60)"
    )
    p.add_argument(
        "--mysql-port",
        type=int,
        default=int(os.environ.get("MYSQL_PORT", "3316")),
        help="MySQL port (default: 3316)",
    )
    p.add_argument(
        "--roodb-port",
        type=int,
        default=int(os.environ.get("ROODB_PORT", "3317")),
        help="RooDB port (default: 3317)",
    )
    p.add_argument(
        "--roodb-pid",
        default=os.environ.get("ROODB_PID", ""),
        help="RooDB server PID for liveness checks",
    )
    p.add_argument(
        "--password",
        default=os.environ.get("BENCH_PASSWORD", "benchpass"),
        help="DB password (default: benchpass)",
    )
    p.add_argument(
        "--db",
        default=os.environ.get("BENCH_DB", "sbtest"),
        help="DB name (default: sbtest)",
    )
    p.add_argument("--roodb-only", action="store_true", help="skip MySQL")
    p.add_argument("--mysql-only", action="store_true", help="skip RooDB")
    p.add_argument(
        "--json-out", default="", help="write workloads JSON object to FILE"
    )
    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if shutil.which("sysbench") is None:
        print("ERROR: sysbench not found. Please install it.", file=sys.stderr)
        return 1

    timeout_secs = int(os.environ.get("SYSBENCH_TIMEOUT", "300"))
    run_mysql = not args.roodb_only
    run_roodb = not args.mysql_only
    workloads = ALL_WORKLOADS if args.workload == "all" else [args.workload]

    results: Dict[str, Dict[str, Any]] = {}
    for wl in workloads:
        print()
        print("========================================")
        print(f"  OLTP Workload: {wl}")
        print("========================================")

        mysql_res: Optional[Dict[str, Any]] = None
        roodb_res: Optional[Dict[str, Any]] = None

        if run_mysql:
            print()
            print(f">>> MySQL: {wl}")
            mysql_res = run_benchmark("mysql", wl, args, timeout_secs)

        if run_roodb:
            if pid_alive(args.roodb_pid):
                print()
                print(f">>> RooDB: {wl}")
                roodb_res = run_benchmark("roodb", wl, args, timeout_secs)
            else:
                print()
                print(f">>> RooDB: {wl} (SKIPPED - server not running)")
                roodb_res = {"error": "server crashed"}

        print_comparison(wl, mysql_res, roodb_res)

        wl_entry: Dict[str, Any] = {}
        if mysql_res is not None:
            wl_entry["mysql"] = mysql_res
        if roodb_res is not None:
            wl_entry["roodb"] = roodb_res
        results[wl] = wl_entry

    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(results, f, indent=2)
            f.write("\n")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
