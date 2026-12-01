#!/usr/bin/env python3
"""
Measure a run of DROP TABLE statements on tables sharing L0 files with
long-lived data in RooDB.

Starts an isolated release RooDB server under TMPDIR, populates a retained
table plus N transient tables (interleaved so their rows share L0 tables),
drops the transient tables one by one, and reports drop latencies and
post-drop point-select latency on the retained table.
"""

from __future__ import annotations

import argparse
import os
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time

try:
    import MySQLdb
except ImportError:
    print(
        "ERROR: python3-mysqldb (MySQLdb) not found. Please install python3-mysqldb.",
        file=sys.stderr,
    )
    raise SystemExit(1)


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} did not open within {timeout}s")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Measure DROP TABLE latency with shared L0 SSTables."
    )
    parser.add_argument("--tables", type=int, default=20)
    parser.add_argument("--rows-per-table", type=int, default=2000)
    parser.add_argument("--retained-rows", type=int, default=5000)
    parser.add_argument("--pad-bytes", type=int, default=200)
    args = parser.parse_args()

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    roodb_bin = os.path.join(repo_root, "target", "release", "roodb")
    init_bin = os.path.join(repo_root, "target", "release", "roodb_init")
    if not (os.path.exists(roodb_bin) and os.path.exists(init_bin)):
        print("ERROR: build release binaries first (`cargo build --release`)", file=sys.stderr)
        return 1

    base_tmp = os.environ.get("TMPDIR", os.path.expanduser("~/tmp"))
    os.makedirs(base_tmp, exist_ok=True)
    tmpdir = tempfile.mkdtemp(prefix="roodb-drop-l0-", dir=base_tmp)
    proc = None
    try:
        data_dir = os.path.join(tmpdir, "data")
        cert_dir = os.path.join(tmpdir, "certs")
        os.makedirs(cert_dir, exist_ok=True)

        env = os.environ.copy()
        env["ROODB_ROOT_PASSWORD"] = "benchpass"
        subprocess.run(
            [
                init_bin,
                "--data-dir",
                data_dir,
                "--generate-tls",
                "--cert-path",
                os.path.join(cert_dir, "server.crt"),
                "--key-path",
                os.path.join(cert_dir, "server.key"),
                "--raft-ca-cert-path",
                os.path.join(cert_dir, "ca.crt"),
            ],
            env=env,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )

        port = find_free_port()
        raft_port = find_free_port()
        proc = subprocess.Popen(
            [
                roodb_bin,
                "--port",
                str(port),
                "--raft-port",
                str(raft_port),
                "--data-dir",
                data_dir,
                "--cert-path",
                os.path.join(cert_dir, "server.crt"),
                "--key-path",
                os.path.join(cert_dir, "server.key"),
                "--raft-ca-cert-path",
                os.path.join(cert_dir, "ca.crt"),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        wait_port(port)

        conn = None
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            try:
                conn = MySQLdb.connect(
                    host="127.0.0.1",
                    port=port,
                    user="root",
                    passwd="benchpass",
                    autocommit=True,
                )
                break
            except MySQLdb.Error:
                time.sleep(0.1)
        if conn is None:
            raise RuntimeError("could not connect to RooDB")

        cur = conn.cursor()
        cur.execute("CREATE DATABASE drop_bench")
        cur.execute("USE drop_bench")
        cur.execute("CREATE TABLE retained (id INT PRIMARY KEY, pad VARCHAR(255))")

        pad = "a" * args.pad_bytes
        batch = 200
        for start in range(1, args.retained_rows + 1, batch):
            end = min(start + batch, args.retained_rows + 1)
            vals = ",".join(f"({i},'{pad}')" for i in range(start, end))
            cur.execute(f"INSERT INTO retained VALUES {vals}")

        for t in range(args.tables):
            cur.execute(
                f"CREATE TABLE drop_{t} (id INT PRIMARY KEY, pad VARCHAR(255))"
            )
            for start in range(1, args.rows_per_table + 1, batch):
                end = min(start + batch, args.rows_per_table + 1)
                vals = ",".join(f"({i},'{pad}')" for i in range(start, end))
                cur.execute(f"INSERT INTO drop_{t} VALUES {vals}")

        ssts_before = len(
            [f for f in os.listdir(data_dir) if f.endswith(".sst")]
        )

        # Measure DROP TABLE latencies across all transient tables.
        drop_ms = []
        for t in range(args.tables):
            t0 = time.perf_counter()
            cur.execute(f"DROP TABLE drop_{t}")
            drop_ms.append((time.perf_counter() - t0) * 1000.0)

        ssts_after = len(
            [f for f in os.listdir(data_dir) if f.endswith(".sst")]
        )

        # Measure retained point-selects immediately after the drop burst.
        read_ms = []
        for i in range(1, 201):
            row_id = (i * 23) % args.retained_rows + 1
            t0 = time.perf_counter()
            cur.execute(f"SELECT pad FROM retained WHERE id = {row_id}")
            cur.fetchall()
            read_ms.append((time.perf_counter() - t0) * 1000.0)

        cur.execute("SELECT COUNT(*) FROM retained")
        retained_count = cur.fetchone()[0]
        assert retained_count == args.retained_rows, retained_count

        drop_ms.sort()
        read_ms.sort()
        p95_drop = drop_ms[int(0.95 * (len(drop_ms) - 1))]
        p95_read = read_ms[int(0.95 * (len(read_ms) - 1))]
        print(
            f"tables={args.tables} rows_per_table={args.rows_per_table} "
            f"retained={args.retained_rows} sst_before={ssts_before} sst_after={ssts_after}"
        )
        print(
            f"DROP TABLE ms: avg={statistics.mean(drop_ms):.2f} "
            f"p50={statistics.median(drop_ms):.2f} p95={p95_drop:.2f} "
            f"max={max(drop_ms):.2f}"
        )
        print(
            f"retained point-select ms (200 queries): avg={statistics.mean(read_ms):.2f} "
            f"p50={statistics.median(read_ms):.2f} p95={p95_read:.2f} "
            f"max={max(read_ms):.2f}"
        )
        conn.close()
        return 0
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
