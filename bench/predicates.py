#!/usr/bin/env python3
"""
Comparative predicate, access-path, prepared-statement, and concurrency
benchmark suite for RooDB vs MySQL 8.0.

Covers all QEX Step 8 scenarios:
  1. Equivalent OR vs IN normalization
  2. Constant IN lists across scales (1, 10, 100, 1_000, 10_000, 100_000)
  3. Sparse vs dense PK membership (MultiGet vs RangeScan)
  4. Overlapping & disjoint PK ranges (MultiRange)
  5. Wide-row selective filters (filter-before-decode)
  6. Binary prepared statements (COM_STMT_PREPARE / COM_STMT_EXECUTE)
  7. NULL and type-coercion / contradiction edge cases
  8. Concurrent pathological scan + point-select tail latency (p99)

Reports planning time (EXPLAIN), execution latency (avg/p50/p95/p99),
matched-row parity checks, memory usage, I/O counters, and RooDB-vs-MySQL
deltas in JSON and human-readable table form.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import socket
import ssl
import statistics
import struct
import subprocess
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

try:
    import MySQLdb
except ImportError:
    print(
        "ERROR: python3-mysqldb (MySQLdb) not found. Please install python3-mysqldb.",
        file=sys.stderr,
    )
    raise SystemExit(1)


# ─── Pure-Python MySQL Binary Protocol Client (COM_STMT_PREPARE/EXECUTE) ────

CLIENT_LONG_PASSWORD = 0x00000001
CLIENT_PROTOCOL_41 = 0x00000200
CLIENT_SSL = 0x00000800
CLIENT_SECURE_CONNECTION = 0x00008000
CLIENT_CONNECT_WITH_DB = 0x00000008
CLIENT_PLUGIN_AUTH = 0x00080000

COM_QUIT = 0x01
COM_STMT_PREPARE = 0x16
COM_STMT_EXECUTE = 0x17
COM_STMT_CLOSE = 0x19

MYSQL_TYPE_LONGLONG = 0x08


def _sha1(data: bytes) -> bytes:
    return hashlib.sha1(data).digest()


def _native_password_auth(password: str, scramble: bytes) -> bytes:
    if not password:
        return b""
    pw = password.encode("utf-8")
    stage1 = _sha1(pw)
    stage2 = _sha1(stage1)
    h = _sha1(scramble[:20] + stage2)
    return bytes(a ^ b for a, b in zip(stage1, h))


def _read_lenenc_int(buf: bytes, pos: int) -> Tuple[int, int]:
    first = buf[pos]
    if first < 0xFB:
        return first, pos + 1
    if first == 0xFC:
        return struct.unpack_from("<H", buf, pos + 1)[0], pos + 3
    if first == 0xFD:
        b0, b1, b2 = buf[pos + 1 : pos + 4]
        return b0 | (b1 << 8) | (b2 << 16), pos + 4
    if first == 0xFE:
        return struct.unpack_from("<Q", buf, pos + 1)[0], pos + 9
    raise RuntimeError(f"Unexpected length-encoded int prefix: {first:#x}")


class BinaryPreparedClient:
    """Minimal MySQL TLS client for COM_STMT_PREPARE / COM_STMT_EXECUTE."""

    def __init__(self, host: str, port: int, user: str, password: str, db: str):
        raw = socket.create_connection((host, port), timeout=30.0)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock: socket.socket = raw
        self._handshake(user, password, db)

    def _recv_exact(self, n: int) -> bytes:
        chunks = []
        rem = n
        while rem > 0:
            chunk = self.sock.recv(rem)
            if not chunk:
                raise EOFError("Connection closed unexpectedly")
            chunks.append(chunk)
            rem -= len(chunk)
        return b"".join(chunks)

    def _read_packet(self) -> Tuple[int, bytes]:
        header = self._recv_exact(4)
        length = header[0] | (header[1] << 8) | (header[2] << 16)
        seq = header[3]
        payload = self._recv_exact(length) if length > 0 else b""
        return seq, payload

    def _write_packet(self, seq: int, payload: bytes) -> None:
        n = len(payload)
        header = bytes([n & 0xFF, (n >> 8) & 0xFF, (n >> 16) & 0xFF, seq & 0xFF])
        self.sock.sendall(header + payload)

    def _handshake(self, user: str, password: str, db: str) -> None:
        _, p = self._read_packet()
        if p[0] == 0xFF:
            raise RuntimeError(f"Server handshake error: {p[3:].decode('utf-8', 'replace')}")
        pos = 1
        end = p.index(0, pos)
        pos = end + 1  # skip server_version
        pos += 4  # skip connection_id
        part1 = p[pos : pos + 8]
        pos += 9  # 8 bytes + filler
        cap_low = struct.unpack_from("<H", p, pos)[0]
        pos += 2
        cap_high = 0
        auth_len = 0
        if pos < len(p):
            pos += 1  # charset
            pos += 2  # status
            cap_high = struct.unpack_from("<H", p, pos)[0]
            pos += 2
            auth_len = p[pos]
            pos += 1
            pos += 10  # reserved
        server_caps = cap_low | (cap_high << 16)
        part2_len = max(13, auth_len - 8) if auth_len else 13
        part2 = p[pos : pos + part2_len]
        scramble = part1 + part2[:12]

        client_caps = (
            CLIENT_LONG_PASSWORD
            | CLIENT_PROTOCOL_41
            | CLIENT_SECURE_CONNECTION
            | CLIENT_CONNECT_WITH_DB
            | CLIENT_PLUGIN_AUTH
        )
        seq = 1
        if server_caps & CLIENT_SSL:
            client_caps |= CLIENT_SSL
            ssl_req = struct.pack("<IIB", client_caps, 16 * 1024 * 1024, 33) + b"\x00" * 23
            self._write_packet(seq, ssl_req)
            seq += 1
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            self.sock = ctx.wrap_socket(self.sock, server_hostname="localhost")

        auth_resp = _native_password_auth(password, scramble)
        resp = (
            struct.pack("<IIB", client_caps, 16 * 1024 * 1024, 33)
            + b"\x00" * 23
            + user.encode("utf-8")
            + b"\x00"
            + bytes([len(auth_resp)])
            + auth_resp
            + db.encode("utf-8")
            + b"\x00"
            + b"mysql_native_password\x00"
        )
        self._write_packet(seq, resp)
        rseq, r = self._read_packet()
        if r[0] == 0xFE:
            # AuthSwitchRequest
            name_end = r.index(0, 1)
            new_scramble = r[name_end + 1 : name_end + 21]
            switch_resp = _native_password_auth(password, new_scramble)
            self._write_packet(rseq + 1, switch_resp)
            _, r = self._read_packet()
        if r[0] != 0x00:
            raise RuntimeError(f"Auth failed: {r[3:].decode('utf-8', 'replace')}")

    def prepare(self, sql: str) -> Tuple[int, int, int]:
        self._write_packet(0, bytes([COM_STMT_PREPARE]) + sql.encode("utf-8"))
        _, p = self._read_packet()
        if p[0] != 0x00:
            raise RuntimeError(f"COM_STMT_PREPARE error: {p[3:].decode('utf-8', 'replace')}")
        stmt_id, num_cols, num_params = struct.unpack_from("<IHH", p, 1)
        if num_params > 0:
            for _ in range(num_params):
                self._read_packet()
            self._read_packet()  # EOF
        if num_cols > 0:
            for _ in range(num_cols):
                self._read_packet()
            self._read_packet()  # EOF
        return stmt_id, num_cols, num_params

    def execute_ints(self, stmt_id: int, params: List[int]) -> Tuple[int, Optional[int]]:
        """Execute a prepared statement with signed 64-bit integer params.

        Returns (row_count, first_col_int_if_scalar_count).
        """
        buf = bytearray()
        buf.append(COM_STMT_EXECUTE)
        buf.extend(struct.pack("<IBI", stmt_id, 0, 1))
        if params:
            null_bitmap_len = (len(params) + 7) // 8
            buf.extend(b"\x00" * null_bitmap_len)
            buf.append(1)  # new_params_bound_flag
            for _ in params:
                buf.append(MYSQL_TYPE_LONGLONG)
                buf.append(0)
            for v in params:
                buf.extend(struct.pack("<q", v))
        self._write_packet(0, bytes(buf))

        _, p = self._read_packet()
        if p[0] == 0xFF:
            raise RuntimeError(f"COM_STMT_EXECUTE error: {p[3:].decode('utf-8', 'replace')}")
        if p[0] == 0x00:
            return 0, None
        num_cols, _ = _read_lenenc_int(p, 0)
        col_types = []
        for _ in range(num_cols):
            _, col_pkt = self._read_packet()
            # ColumnDefinition41: 6 lenenc strings, then 0x0c, charset(2), len(4), type(1)
            pos = 0
            for _ in range(6):
                slen, pos = _read_lenenc_int(col_pkt, pos)
                pos += slen
            col_types.append(col_pkt[pos + 7])
        self._read_packet()  # EOF after columns

        rows = 0
        first_scalar: Optional[int] = None
        null_len = (num_cols + 7 + 2) // 8
        while True:
            _, rp = self._read_packet()
            if rp[0] == 0xFE and len(rp) < 9:
                break
            if rp[0] == 0xFF:
                raise RuntimeError(f"Row stream error: {rp[3:].decode('utf-8', 'replace')}")
            rows += 1
            if rows == 1 and num_cols == 1 and rp[0] == 0x00:
                is_null = (rp[1] & (1 << 2)) != 0
                if not is_null:
                    off = 1 + null_len
                    ct = col_types[0]
                    if ct == MYSQL_TYPE_LONGLONG and len(rp) >= off + 8:
                        first_scalar = struct.unpack_from("<q", rp, off)[0]
                    elif ct == 0x03 and len(rp) >= off + 4:  # LONG
                        first_scalar = struct.unpack_from("<i", rp, off)[0]
        return rows, first_scalar

    def close_stmt(self, stmt_id: int) -> None:
        self._write_packet(0, bytes([COM_STMT_CLOSE]) + struct.pack("<I", stmt_id))

    def close(self) -> None:
        try:
            self._write_packet(0, bytes([COM_QUIT]))
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


# ─── Process / Server Telemetry Helpers ─────────────────────────────────────

def read_proc_memory(pid: Optional[int]) -> Dict[str, Optional[int]]:
    if not pid:
        return {"rss_kb": None, "vm_hwm_kb": None}
    rss_kb = None
    vm_hwm_kb = None
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss_kb = int(line.split()[1])
                elif line.startswith("VmHWM:"):
                    vm_hwm_kb = int(line.split()[1])
    except OSError:
        pass
    return {"rss_kb": rss_kb, "vm_hwm_kb": vm_hwm_kb}


def read_proc_io(pid: Optional[int]) -> Dict[str, Optional[int]]:
    if not pid:
        return {"rchar": None, "read_bytes": None, "syscr": None}
    out: Dict[str, Optional[int]] = {"rchar": None, "read_bytes": None, "syscr": None}
    try:
        with open(f"/proc/{pid}/io", "r", encoding="utf-8") as f:
            for line in f:
                key, _, val = line.partition(":")
                key = key.strip()
                if key in out:
                    out[key] = int(val.strip())
    except OSError:
        pass
    return out


def read_docker_mem_kb(container: Optional[str]) -> Optional[int]:
    if not container:
        return None
    try:
        out = subprocess.check_output(
            ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", container],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=5,
        ).strip()
        # Format: "384.2MiB / 31.2GiB"
        used = out.split("/")[0].strip()
        for suffix, mult in [("GiB", 1024 * 1024), ("MiB", 1024), ("KiB", 1), ("GB", 1000 * 1000), ("MB", 1000), ("kB", 1)]:
            if used.endswith(suffix):
                return int(float(used[: -len(suffix)]) * mult)
    except Exception:
        pass
    return None


def read_mysql_status(conn: Any) -> Dict[str, int]:
    res: Dict[str, int] = {}
    try:
        cur = conn.cursor()
        cur.execute(
            "SHOW GLOBAL STATUS WHERE Variable_name IN "
            "('Innodb_data_read', 'Handler_read_key', 'Handler_read_next', 'Handler_read_rnd_next')"
        )
        for name, val in cur.fetchall():
            try:
                res[name] = int(val)
            except (ValueError, TypeError):
                pass
        cur.close()
    except Exception:
        pass
    return res


def percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = (len(s) - 1) * (pct / 100.0)
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (idx - lo)


def summarize_latencies(samples_ms: List[float]) -> Dict[str, float]:
    return {
        "avg_ms": round(statistics.mean(samples_ms), 3) if samples_ms else 0.0,
        "p50_ms": round(percentile(samples_ms, 50), 3),
        "p95_ms": round(percentile(samples_ms, 95), 3),
        "p99_ms": round(percentile(samples_ms, 99), 3),
        "min_ms": round(min(samples_ms), 3) if samples_ms else 0.0,
        "max_ms": round(max(samples_ms), 3) if samples_ms else 0.0,
    }


# ─── Schema Setup ───────────────────────────────────────────────────────────

def connect_db(host: str, port: int, password: str, db: str) -> Any:
    return MySQLdb.connect(
        host=host,
        port=port,
        user="root",
        passwd=password,
        db=db,
        autocommit=True,
    )


def setup_tables(conn: Any, pk_rows: int, wide_rows: int, label: str) -> None:
    cur = conn.cursor()
    print(f"--- {label}: preparing bench_pk ({pk_rows} rows) & bench_wide ({wide_rows} rows) ---", file=sys.stderr)
    cur.execute("DROP TABLE IF EXISTS bench_pk")
    cur.execute("DROP TABLE IF EXISTS bench_wide")

    cur.execute(
        """
        CREATE TABLE bench_pk (
            id INT NOT NULL PRIMARY KEY,
            k INT NOT NULL,
            c VARCHAR(120) NOT NULL,
            pad VARCHAR(60) NOT NULL
        )
        """
    )

    batch_size = 500
    c_val = "x" * 100
    pad_val = "p" * 40
    for start in range(1, pk_rows + 1, batch_size):
        end = min(start + batch_size - 1, pk_rows)
        vals = ",".join(f"({i},{i * 7 % 100000},'{c_val}','{pad_val}')" for i in range(start, end + 1))
        cur.execute(f"INSERT INTO bench_pk (id, k, c, pad) VALUES {vals}")

    wide_cols = ", ".join(f"c{j} VARCHAR(255) NOT NULL" for j in range(1, 17))
    cur.execute(
        f"""
        CREATE TABLE bench_wide (
            id INT NOT NULL PRIMARY KEY,
            status INT NOT NULL,
            {wide_cols},
            payload_tail VARCHAR(255) NOT NULL
        )
        """
    )

    # 16 * 200B = ~3.2 KB per row; 1% of rows match status = 42
    wide_payload = "w" * 200
    tail_payload = "t" * 120
    wide_batch = 100
    cols_tuple_prefix = ",".join(f"'{wide_payload}'" for _ in range(16))
    for start in range(1, wide_rows + 1, wide_batch):
        end = min(start + wide_batch - 1, wide_rows)
        vals = ",".join(
            f"({i},{42 if i % 100 == 0 else (i % 100)},{cols_tuple_prefix},'{tail_payload}_{i}')"
            for i in range(start, end + 1)
        )
        cur.execute(f"INSERT INTO bench_wide VALUES {vals}")
    cur.close()


def cleanup_tables(conn: Any) -> None:
    try:
        cur = conn.cursor()
        cur.execute("DROP TABLE IF EXISTS bench_pk")
        cur.execute("DROP TABLE IF EXISTS bench_wide")
        cur.close()
    except Exception:
        pass


# ─── Scenario Runners ───────────────────────────────────────────────────────

def run_explain(cur: Any, sql: str) -> Tuple[float, str]:
    t0 = time.perf_counter()
    cur.execute(f"EXPLAIN {sql}")
    rows = cur.fetchall()
    dt_ms = (time.perf_counter() - t0) * 1000.0
    if not rows:
        return dt_ms, ""
    # MySQL EXPLAIN columns: id(0), select_type(1), table(2), partitions(3), type(4),
    # possible_keys(5), key(6), key_len(7), ref(8), rows(9), filtered(10), Extra(11)
    parts = []
    for r in rows:
        if len(r) >= 12:
            parts.append(f"type={r[4]} key={r[6]} extra={r[11]}")
        else:
            parts.append(" ".join(str(x) for x in r))
    return dt_ms, "; ".join(parts)


def run_sql_scenario(
    conn: Any,
    sql: str,
    iterations: int,
    warmup: int,
    is_scalar_count: bool,
    pid: Optional[int],
    is_mysql: bool,
) -> Dict[str, Any]:
    cur = conn.cursor()

    # Measure planning time via EXPLAIN (median of 3)
    plan_times = []
    explain_summary = ""
    for _ in range(3):
        dt, summary = run_explain(cur, sql)
        plan_times.append(dt)
        explain_summary = summary

    # Warmup
    for _ in range(warmup):
        cur.execute(sql)
        cur.fetchall()

    io_before = read_proc_io(pid)
    status_before = read_mysql_status(conn) if is_mysql else {}

    samples_ms: List[float] = []
    matched = 0
    for _ in range(iterations):
        t0 = time.perf_counter()
        cur.execute(sql)
        rows = cur.fetchall()
        dt_ms = (time.perf_counter() - t0) * 1000.0
        samples_ms.append(dt_ms)
        if is_scalar_count and rows:
            matched = int(rows[0][0])
        else:
            matched = len(rows)

    io_after = read_proc_io(pid)
    status_after = read_mysql_status(conn) if is_mysql else {}
    cur.close()

    res: Dict[str, Any] = {
        "plan_ms": round(statistics.median(plan_times), 3),
        "iterations": iterations,
        "rows_matched": matched,
        "explain": explain_summary,
        **summarize_latencies(samples_ms),
    }

    if pid and io_before["rchar"] is not None and io_after["rchar"] is not None:
        res["io"] = {
            "rchar_delta": io_after["rchar"] - io_before["rchar"],
            "read_bytes_delta": (io_after["read_bytes"] or 0) - (io_before["read_bytes"] or 0),
            "syscr_delta": (io_after["syscr"] or 0) - (io_before["syscr"] or 0),
        }
    elif is_mysql and status_before and status_after:
        res["io"] = {
            "innodb_data_read_delta": status_after.get("Innodb_data_read", 0)
            - status_before.get("Innodb_data_read", 0),
            "handler_read_key_delta": status_after.get("Handler_read_key", 0)
            - status_before.get("Handler_read_key", 0),
            "handler_read_rnd_next_delta": status_after.get("Handler_read_rnd_next", 0)
            - status_before.get("Handler_read_rnd_next", 0),
        }
    return res


def run_prepared_scenario(
    host: str,
    port: int,
    password: str,
    db: str,
    sql: str,
    param_sets: List[List[int]],
    iterations: int,
    is_scalar_count: bool,
) -> Dict[str, Any]:
    client = BinaryPreparedClient(host, port, "root", password, db)
    try:
        t0 = time.perf_counter()
        stmt_id, _, _ = client.prepare(sql)
        prep_ms = (time.perf_counter() - t0) * 1000.0

        # Warmup
        for p in param_sets[: min(3, len(param_sets))]:
            client.execute_ints(stmt_id, p)

        samples_ms: List[float] = []
        matched = 0
        for i in range(iterations):
            params = param_sets[i % len(param_sets)]
            t0 = time.perf_counter()
            row_count, scalar = client.execute_ints(stmt_id, params)
            dt_ms = (time.perf_counter() - t0) * 1000.0
            samples_ms.append(dt_ms)
            matched = scalar if (is_scalar_count and scalar is not None) else row_count

        client.close_stmt(stmt_id)
        return {
            "plan_ms": round(prep_ms, 3),
            "iterations": iterations,
            "rows_matched": matched,
            "explain": "binary COM_STMT_PREPARE/EXECUTE",
            **summarize_latencies(samples_ms),
        }
    finally:
        client.close()


def run_concurrent_scenario(
    host: str,
    port: int,
    password: str,
    db: str,
    pk_rows: int,
    duration_sec: float,
) -> Dict[str, Any]:
    """Run a background heavy scan + 10k-IN query while measuring point-select p99."""
    stop_event = threading.Event()
    heavy_queries = [0]
    heavy_errors: List[str] = []

    large_in = ",".join(str(i * 3) for i in range(1, 10001))
    heavy_sql_1 = "SELECT COUNT(*) FROM bench_wide WHERE status = 42"
    heavy_sql_2 = f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({large_in})"

    def heavy_worker() -> None:
        try:
            conn = connect_db(host, port, password, db)
            cur = conn.cursor()
            idx = 0
            while not stop_event.is_set():
                cur.execute(heavy_sql_1 if idx % 2 == 0 else heavy_sql_2)
                cur.fetchall()
                heavy_queries[0] += 1
                idx += 1
            cur.close()
            conn.close()
        except Exception as exc:
            heavy_errors.append(str(exc))

    bg = threading.Thread(target=heavy_worker, daemon=True)
    bg.start()

    # Give background worker a tiny head start so it is actively running
    time.sleep(0.05)

    fg_conn = connect_db(host, port, password, db)
    fg_cur = fg_conn.cursor()
    samples_ms: List[float] = []
    matched = 0
    deadline = time.perf_counter() + duration_sec
    i = 0
    while time.perf_counter() < deadline:
        target_id = (i * 97) % pk_rows + 1
        t0 = time.perf_counter()
        fg_cur.execute(f"SELECT id, k FROM bench_pk WHERE id = {target_id}")
        rows = fg_cur.fetchall()
        samples_ms.append((time.perf_counter() - t0) * 1000.0)
        matched = len(rows)
        i += 1

    stop_event.set()
    bg.join(timeout=15.0)
    fg_cur.close()
    fg_conn.close()

    return {
        "plan_ms": 0.0,
        "iterations": len(samples_ms),
        "rows_matched": matched,
        "heavy_queries_completed": heavy_queries[0],
        "heavy_errors": heavy_errors,
        "explain": "concurrent heavy scan + 10k-IN vs point-select",
        **summarize_latencies(samples_ms),
    }


def build_scenarios(pk_rows: int) -> List[Tuple[str, str, int, int, bool]]:
    """Return list of (name, sql, iterations, warmup, is_scalar_count)."""
    # 1. Equivalent OR vs IN (100 distinct sparse PKs)
    step100 = max(1, pk_rows // 100)
    keys100 = [1 + i * step100 for i in range(100)]
    or_100 = " OR ".join(f"id = {k}" for k in keys100)
    in_100 = ",".join(str(k) for k in keys100)

    # 2. Constant IN lists across scales: 1, 10, 100, 1_000, 10_000, 100_000
    def make_in_list(n: int) -> str:
        # Spread across [1 .. max(pk_rows, n * 2)] with stride 2 so half hit / half miss
        # and keys are sparse (not a single contiguous range).
        return ",".join(str(1 + i * 2) for i in range(n))

    # 3. Sparse vs dense PK membership (1,000 keys)
    sparse_step = max(2, pk_rows // 1000)
    sparse_1000 = ",".join(str(1 + i * sparse_step) for i in range(1000))
    dense_start = min(1001, max(1, pk_rows - 1000))
    dense_1000 = ",".join(str(dense_start + i) for i in range(1000))

    # 4. Overlapping & disjoint PK ranges -> merges to 3 disjoint spans
    r1_end = min(pk_rows, 500)
    r2_end = min(pk_rows, 800)
    r3_start = min(pk_rows, 2000)
    r3_end = min(pk_rows, 2500)
    r4_start = min(pk_rows, 2400)
    r4_end = min(pk_rows, 3000)
    r5_start = min(pk_rows, 5000)
    r5_end = min(pk_rows, 5500)
    overlap_sql = (
        f"SELECT COUNT(*) FROM bench_pk WHERE "
        f"(id BETWEEN 100 AND {r1_end}) OR "
        f"(id BETWEEN 300 AND {r2_end}) OR "
        f"(id BETWEEN {r3_start} AND {r3_end}) OR "
        f"(id BETWEEN {r4_start} AND {r4_end}) OR "
        f"(id BETWEEN {r5_start} AND {r5_end})"
    )

    return [
        ("or_equiv_100", f"SELECT COUNT(*) FROM bench_pk WHERE {or_100}", 20, 3, True),
        ("in_equiv_100", f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({in_100})", 20, 3, True),
        ("in_const_1", f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({make_in_list(1)})", 30, 5, True),
        ("in_const_10", f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({make_in_list(10)})", 30, 5, True),
        ("in_const_100", f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({make_in_list(100)})", 20, 3, True),
        ("in_const_1000", f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({make_in_list(1000)})", 10, 2, True),
        ("in_const_10000", f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({make_in_list(10000)})", 5, 1, True),
        ("in_const_100000", f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({make_in_list(100000)})", 3, 1, True),
        ("pk_sparse_1000", f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({sparse_1000})", 15, 2, True),
        ("pk_dense_1000", f"SELECT COUNT(*) FROM bench_pk WHERE id IN ({dense_1000})", 15, 2, True),
        ("pk_overlapping_ranges", overlap_sql, 20, 3, True),
        ("wide_row_selective_filter", "SELECT id, payload_tail FROM bench_wide WHERE status = 42", 10, 2, False),
        ("edge_in_with_null", "SELECT COUNT(*) FROM bench_pk WHERE id IN (1, 2, 3, NULL)", 20, 3, True),
        ("edge_not_in_with_null", "SELECT COUNT(*) FROM bench_pk WHERE id NOT IN (1, 2, 3, NULL)", 10, 2, True),
        ("edge_fractional_pk", "SELECT COUNT(*) FROM bench_pk WHERE id = 2.5", 20, 3, True),
        ("edge_contradiction_empty", "SELECT COUNT(*) FROM bench_pk WHERE id = 1 AND id = 2", 30, 5, True),
    ]


def run_target_suite(
    label: str,
    host: str,
    port: int,
    password: str,
    db: str,
    pk_rows: int,
    wide_rows: int,
    concurrent_duration: float,
    pid: Optional[int],
    docker_container: Optional[str],
) -> Dict[str, Any]:
    is_mysql = label == "mysql"
    conn = connect_db(host, port, password, db)
    results: Dict[str, Any] = {}
    mem_before = read_proc_memory(pid) if pid else {"rss_kb": read_docker_mem_kb(docker_container), "vm_hwm_kb": None}
    try:
        setup_tables(conn, pk_rows, wide_rows, label)

        scenarios = build_scenarios(pk_rows)
        for name, sql, iters, warmup, is_count in scenarios:
            print(f"  [{label}] {name}...", file=sys.stderr)
            try:
                results[name] = run_sql_scenario(conn, sql, iters, warmup, is_count, pid, is_mysql)
            except Exception as exc:
                results[name] = {"error": str(exc)}

        # Binary prepared statements (COM_STMT_PREPARE / COM_STMT_EXECUTE)
        prep_specs = [
            (
                "prepared_point_get",
                "SELECT id, k FROM bench_pk WHERE id = ?",
                [[(i * 13) % pk_rows + 1] for i in range(50)],
                50,
                False,
            ),
            (
                "prepared_in_10",
                "SELECT COUNT(*) FROM bench_pk WHERE id IN (?,?,?,?,?,?,?,?,?,?)",
                [[((i * 10 + j) % pk_rows) + 1 for j in range(10)] for i in range(30)],
                30,
                True,
            ),
            (
                "prepared_wide_filter",
                "SELECT id, payload_tail FROM bench_wide WHERE status = ?",
                [[42]],
                10,
                False,
            ),
        ]
        for name, sql, psets, iters, is_count in prep_specs:
            print(f"  [{label}] {name}...", file=sys.stderr)
            try:
                results[name] = run_prepared_scenario(host, port, password, db, sql, psets, iters, is_count)
            except Exception as exc:
                results[name] = {"error": str(exc)}

        # Concurrent pathological query + point-select tail latency
        print(f"  [{label}] concurrent_pathological_p99...", file=sys.stderr)
        try:
            results["concurrent_pathological_p99"] = run_concurrent_scenario(
                host, port, password, db, pk_rows, concurrent_duration
            )
        except Exception as exc:
            results["concurrent_pathological_p99"] = {"error": str(exc)}

        mem_after = read_proc_memory(pid) if pid else {"rss_kb": read_docker_mem_kb(docker_container), "vm_hwm_kb": None}
        results["_telemetry"] = {
            "memory_before": mem_before,
            "memory_after": mem_after,
        }
    finally:
        cleanup_tables(conn)
        conn.close()
    return results


def merge_and_print(
    mysql_res: Optional[Dict[str, Any]],
    roodb_res: Optional[Dict[str, Any]],
) -> Tuple[Dict[str, Any], int]:
    all_keys: List[str] = []
    for src in (mysql_res, roodb_res):
        if src:
            for k in src.keys():
                if k != "_telemetry" and k not in all_keys:
                    all_keys.append(k)

    merged: Dict[str, Any] = {}
    mismatches = 0

    print("")
    print("======================================================================================================")
    print("  Predicate & Access-Path Benchmark Results (ms; lower is faster)")
    print("======================================================================================================")
    print(
        f"{'Scenario':<28} {'MySQL avg':>10} {'RooDB avg':>10} {'Ratio':>8} "
        f"{'MySQL p95':>10} {'RooDB p95':>10} {'R plan':>8} {'Rows M/R':>12}"
    )
    print("-" * 102)

    for name in all_keys:
        entry: Dict[str, Any] = {}
        m = mysql_res.get(name) if mysql_res else None
        r = roodb_res.get(name) if roodb_res else None
        if m is not None:
            entry["mysql"] = m
        if r is not None:
            entry["roodb"] = r

        m_avg = m.get("avg_ms") if m and "error" not in m else None
        r_avg = r.get("avg_ms") if r and "error" not in r else None
        m_p95 = m.get("p95_ms") if m and "error" not in m else None
        r_p95 = r.get("p95_ms") if r and "error" not in r else None
        r_plan = r.get("plan_ms") if r and "error" not in r else None
        m_rows = m.get("rows_matched") if m and "error" not in m else None
        r_rows = r.get("rows_matched") if r and "error" not in r else None

        ratio_str = "-"
        if m_avg is not None and r_avg is not None and r_avg > 0:
            speedup = m_avg / r_avg
            entry["roodb_vs_mysql_speedup"] = round(speedup, 3)
            ratio_str = f"{speedup:.2f}x"

        rows_str = f"{m_rows if m_rows is not None else '-'}/{r_rows if r_rows is not None else '-'}"
        if m_rows is not None and r_rows is not None and m_rows != r_rows:
            rows_str += " !!"
            entry["row_mismatch"] = True
            mismatches += 1

        print(
            f"{name:<28} "
            f"{(f'{m_avg:.3f}' if m_avg is not None else 'ERR/-'):>10} "
            f"{(f'{r_avg:.3f}' if r_avg is not None else 'ERR/-'):>10} "
            f"{ratio_str:>8} "
            f"{(f'{m_p95:.3f}' if m_p95 is not None else '-'):>10} "
            f"{(f'{r_p95:.3f}' if r_p95 is not None else '-'):>10} "
            f"{(f'{r_plan:.3f}' if r_plan is not None else '-'):>8} "
            f"{rows_str:>12}"
        )
        merged[name] = entry

    telemetry: Dict[str, Any] = {}
    if mysql_res and "_telemetry" in mysql_res:
        telemetry["mysql"] = mysql_res["_telemetry"]
    if roodb_res and "_telemetry" in roodb_res:
        telemetry["roodb"] = roodb_res["_telemetry"]
    if telemetry:
        merged["_telemetry"] = telemetry
        r_mem = telemetry.get("roodb", {}).get("memory_after", {})
        m_mem = telemetry.get("mysql", {}).get("memory_after", {})
        print("-" * 102)
        print(
            f"Memory: RooDB RSS={r_mem.get('rss_kb')} KiB (Peak VmHWM={r_mem.get('vm_hwm_kb')} KiB) | "
            f"MySQL Mem={m_mem.get('rss_kb')} KiB"
        )

    if mismatches > 0:
        print(f"WARNING: {mismatches} scenario(s) had row-count mismatches between RooDB and MySQL!", file=sys.stderr)

    return merged, mismatches


def main() -> int:
    ap = argparse.ArgumentParser(description="RooDB vs MySQL predicate benchmark suite")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--mysql-port", type=int, default=3316)
    ap.add_argument("--roodb-port", type=int, default=3317)
    ap.add_argument("--roodb-pid", type=int, default=None)
    ap.add_argument("--mysql-container", default="roodb-bench-mysql")
    ap.add_argument("--password", default="benchpass")
    ap.add_argument("--db", default="sbtest")
    ap.add_argument("--pk-rows", type=int, default=10000)
    ap.add_argument("--wide-rows", type=int, default=4000)
    ap.add_argument("--concurrent-duration", type=float, default=3.0)
    ap.add_argument("--roodb-only", action="store_true")
    ap.add_argument("--mysql-only", action="store_true")
    ap.add_argument("--json-out", default="")
    args = ap.parse_args()

    mysql_res = None
    roodb_res = None

    if not args.roodb_only:
        mysql_res = run_target_suite(
            "mysql",
            args.host,
            args.mysql_port,
            args.password,
            args.db,
            args.pk_rows,
            args.wide_rows,
            args.concurrent_duration,
            None,
            args.mysql_container,
        )

    if not args.mysql_only:
        roodb_res = run_target_suite(
            "roodb",
            args.host,
            args.roodb_port,
            args.password,
            args.db,
            args.pk_rows,
            args.wide_rows,
            args.concurrent_duration,
            args.roodb_pid,
            None,
        )

    merged, mismatches = merge_and_print(mysql_res, roodb_res)

    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(merged, f, indent=2)
            f.write("\n")

    return 1 if mismatches > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
