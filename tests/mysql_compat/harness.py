#!/usr/bin/env python3
"""Shared parallel worker-pool harness for MySQL / MTR compatibility runners.

Manages:
- Binary resolution across Cargo profiles (fast, release, or auto).
- Single shared ECDSA P-256 TLS certificate set per run.
- Dynamic non-colliding port-pair allocation (client port + Raft port + 1000).
- A pool of N lightweight RooDB worker servers initialized and started in parallel.
- Fast inline `test` database reset (eliminating a second `mysqltest` spawn per
  test) with automatic recovery if a test crashes a worker or leaves `test` gone.
- Versioned baseline/xfail evaluation (fail on regressions, warn on XPASS).
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import json
import os
import queue
import re
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, "..", ".."))
MYSQLTEST_BIN = "/usr/lib/mysql-test/bin/mysqltest"
MYSQL_TEST_DIR = "/usr/lib/mysql-test"

HOST = "127.0.0.1"
USER = "root"
PASSWORD = ""

# Lightweight per-worker RooDB resource settings so N parallel servers do not
# thrash host CPU, threads, disk, or RAM.
WORKER_SERVER_ENV = {
    "ROODB_WORKER_THREADS": "2",
    "ROODB_CONNECTION_THREADS": "2",
    "ROODB_CACHE_MB": "16",
    "ROODB_LOG_SEGMENT_MB": "1",
    "ROODB_LOG_BUDGET_MB": "4",
}

# Inline mysqltest preamble that resets the `test` database inside the same
# mysqltest session, avoiding a second process spawn + TLS handshake per test.
INLINE_RESET_PREAMBLE = (
    "--disable_query_log\n"
    "--disable_result_log\n"
    "--disable_warnings\n"
    "DROP DATABASE IF EXISTS test;\n"
    "CREATE DATABASE test;\n"
    "USE test;\n"
    "--enable_warnings\n"
    "--enable_result_log\n"
    "--enable_query_log\n"
)


def default_jobs(max_cap: int = 10) -> int:
    """Conservative auto-sized worker count (~50% of cores, capped)."""
    env_jobs = os.environ.get("ROODB_MTR_JOBS")
    if env_jobs:
        try:
            parsed = int(env_jobs)
            if parsed > 0:
                return parsed
        except ValueError:
            pass
    cpus = os.cpu_count() or 4
    return max(2, min(cpus // 2, max_cap))


def resolve_binaries(profile: str = "auto") -> Tuple[str, str, str]:
    """Return (roodb_bin, roodb_init_bin, resolved_profile).

    When profile == 'auto', prefers whichever of `fast` or `release` exists
    (picking the most recently modified `roodb` binary if both exist).
    """
    candidates = ["fast", "release"] if profile == "auto" else [profile]
    found = []
    for prof in candidates:
        roodb = os.path.join(PROJECT_ROOT, "target", prof, "roodb")
        init = os.path.join(PROJECT_ROOT, "target", prof, "roodb_init")
        if os.path.exists(roodb) and os.path.exists(init):
            found.append((os.path.getmtime(roodb), roodb, init, prof))
    if not found:
        if profile == "auto":
            raise RuntimeError(
                "roodb binaries not found under target/fast or target/release. "
                "Run 'cargo build --profile fast' or 'cargo build --release' first."
            )
        build_flag = "--release" if profile == "release" else f"--profile {profile}"
        raise RuntimeError(
            f"roodb binaries not found under target/{profile}. "
            f"Run 'cargo build {build_flag}' first."
        )
    found.sort(reverse=True)
    _, roodb, init, resolved = found[0]
    return roodb, init, resolved


class PortAllocator:
    """Thread-safe allocator for free (client_port, client_port + 1000) pairs.

    Uses ports 15000-19999 (below both the OS ephemeral range and Rust's
    ServerProcess range 20000-28999) so concurrent runs do not collide.
    """

    def __init__(self, first: int = 15000, count: int = 4000):
        self._first = first
        self._count = count
        self._offset = (os.getpid() * 37) % count
        self._taken = set()
        self._lock = threading.Lock()

    def alloc_pair(self) -> int:
        with self._lock:
            for step in range(self._count):
                port = self._first + (self._offset + step) % self._count
                raft_port = port + 1000
                if port in self._taken or raft_port in self._taken:
                    continue
                if self._is_free(port) and self._is_free(raft_port):
                    self._taken.add(port)
                    self._taken.add(raft_port)
                    self._offset = (self._offset + step + 1) % self._count
                    return port
        raise RuntimeError("no free (client, raft) port pair available")

    @staticmethod
    def _is_free(port: int) -> bool:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.bind((HOST, port))
            return True
        except OSError:
            return False
        finally:
            s.close()


class TlsCerts:
    """Generate a single fast ECDSA P-256 CA + server certificate set."""

    def __init__(self, tmpdir: str):
        self.tmpdir = tmpdir
        self.ca_cert = os.path.join(tmpdir, "ca.crt")
        self.ca_key = os.path.join(tmpdir, "ca.key")
        self.server_cert = os.path.join(tmpdir, "server.crt")
        self.server_key = os.path.join(tmpdir, "server.key")

    def generate(self) -> None:
        subprocess.run(
            [
                "openssl", "req", "-x509",
                "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
                "-keyout", self.ca_key, "-out", self.ca_cert,
                "-days", "1", "-nodes", "-subj", "/CN=RooDB Test CA",
            ],
            check=True, capture_output=True,
        )
        server_csr = os.path.join(self.tmpdir, "server.csr")
        subprocess.run(
            [
                "openssl", "req",
                "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
                "-keyout", self.server_key, "-out", server_csr,
                "-nodes", "-subj", "/CN=localhost",
            ],
            check=True, capture_output=True,
        )
        ext_file = os.path.join(self.tmpdir, "ext.cnf")
        with open(ext_file, "w", encoding="utf-8") as f:
            f.write(
                "[v3_ext]\n"
                "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
                "basicConstraints=CA:FALSE\n"
            )
        subprocess.run(
            [
                "openssl", "x509", "-req", "-in", server_csr,
                "-CA", self.ca_cert, "-CAkey", self.ca_key,
                "-CAcreateserial", "-out", self.server_cert,
                "-days", "1", "-extfile", ext_file, "-extensions", "v3_ext",
            ],
            check=True, capture_output=True,
        )


class _UnixToTcpBridge:
    """Raw byte-forwarding AF_UNIX -> TCP loopback bridge for one worker.

    Upstream mysqltest 8.0 ignores `--protocol=tcp` on the 2nd+ `connect
    (name, localhost, ...)` statement and falls back to AF_UNIX. Bridging a
    per-worker Unix socket to the worker's TCP port lets every `localhost`
    connection succeed with end-to-end TLS intact and without rewriting
    `localhost` to `127.0.0.1` in test files (which would alter connect-log
    output).
    """

    def __init__(self, sock_path: str, target_host: str, target_port: int):
        self.sock_path = sock_path
        self.target_host = target_host
        self.target_port = target_port
        self._srv: Optional[socket.socket] = None
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if os.path.exists(self.sock_path):
            try:
                os.unlink(self.sock_path)
            except OSError:
                pass
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(self.sock_path)
        srv.listen(64)
        srv.settimeout(0.25)
        self._srv = srv
        self._stop.clear()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _accept_loop(self) -> None:
        srv = self._srv
        if srv is None:
            return
        while not self._stop.is_set():
            try:
                cli, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(cli,), daemon=True).start()

    def _handle_client(self, cli: socket.socket) -> None:
        try:
            upstream = socket.create_connection((self.target_host, self.target_port), timeout=5.0)
        except OSError:
            cli.close()
            return
        try:
            upstream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

        def pump(src: socket.socket, dst: socket.socket) -> None:
            try:
                while True:
                    data = src.recv(65536)
                    if not data:
                        break
                    dst.sendall(data)
            except OSError:
                pass
            finally:
                try:
                    dst.shutdown(socket.SHUT_WR)
                except OSError:
                    pass

        t1 = threading.Thread(target=pump, args=(cli, upstream), daemon=True)
        t2 = threading.Thread(target=pump, args=(upstream, cli), daemon=True)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        cli.close()
        upstream.close()

    def stop(self) -> None:
        self._stop.set()
        if self._srv is not None:
            try:
                self._srv.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self._srv.close()
            except OSError:
                pass
            self._srv = None
        if self._thread is not None:
            self._thread.join(timeout=1.0)
            self._thread = None
        if os.path.exists(self.sock_path):
            try:
                os.unlink(self.sock_path)
            except OSError:
                pass


class RooDbWorker:
    """One isolated RooDB server instance owned by a single test worker thread."""

    def __init__(
        self,
        worker_id: int,
        root_tmpdir: str,
        certs: TlsCerts,
        roodb_bin: str,
        roodb_init_bin: str,
        port_allocator: PortAllocator,
        explicit_port: Optional[int] = None,
        init_mtr_db: bool = False,
    ):
        self.worker_id = worker_id
        self.root_tmpdir = root_tmpdir
        self.worker_dir = os.path.join(root_tmpdir, f"worker_{worker_id}")
        self.log_dir = os.path.join(self.worker_dir, "logs")
        self.vardir = os.path.join(self.worker_dir, "var")
        self.tmp_dir = os.path.join(self.vardir, "tmp")
        # Keep Unix socket path short (<108-byte sun_path limit on Linux/macOS).
        self.sock_path = os.path.join(root_tmpdir, f"w{worker_id}.sock")
        self._sock_bridge: Optional[_UnixToTcpBridge] = None
        os.makedirs(self.log_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)
        if init_mtr_db:
            self._stage_fixtures()
        self.certs = certs
        self.roodb_bin = roodb_bin
        self.roodb_init_bin = roodb_init_bin
        self.port_allocator = port_allocator
        self.port = explicit_port if explicit_port is not None else port_allocator.alloc_pair()
        self.init_mtr_db = init_mtr_db
        self.process: Optional[subprocess.Popen] = None
        self._log_fh = None
        self._generation = 0
        self.data_dir = ""
        self._needs_external_reset = False
        self._extra_args: List[str] = []

    def _stage_fixtures(self) -> None:
        # LOAD DATA must resolve inside --secure-file-priv. Avoid hard links
        # so a test cannot change the upstream files or another worker.
        source = os.path.join(MYSQL_TEST_DIR, "std_data")
        target = os.path.join(self.vardir, "std_data")
        os.makedirs(target, exist_ok=True)
        with os.scandir(source) as entries:
            for entry in entries:
                dest = os.path.join(target, entry.name)
                if entry.is_file(follow_symlinks=False):
                    if entry.stat().st_size <= 2 * 1024 * 1024:
                        shutil.copy2(entry.path, dest)
                elif entry.is_dir(follow_symlinks=False) and entry.name == "funcs_1":
                    shutil.copytree(entry.path, dest)

    def start(self) -> None:
        self._generation += 1
        if self.init_mtr_db:
            # Match MySQL MTR's two-level datadir layout (<vardir>/mysqld.1/data)
            # so datadir-relative paths like '../../tmp/t1.dat' land inside vardir.
            self.data_dir = os.path.join(self.vardir, "mysqld.1", f"data_{self._generation}")
        else:
            self.data_dir = os.path.join(self.worker_dir, f"data_{self._generation}")
        os.makedirs(self.data_dir, exist_ok=True)

        init_env = os.environ.copy()
        init_env["ROODB_ROOT_PASSWORD"] = PASSWORD
        init_res = subprocess.run(
            [self.roodb_init_bin, "--data-dir", self.data_dir],
            env=init_env, capture_output=True, text=True,
        )
        if init_res.returncode != 0:
            raise RuntimeError(f"roodb_init failed (worker {self.worker_id}): {init_res.stderr}")

        srv_env = os.environ.copy()
        for k, v in WORKER_SERVER_ENV.items():
            srv_env.setdefault(k, v)
        if self.init_mtr_db:
            # Match upstream mysql-test-run.pl default server timezone (GMT-3 / +03:00).
            srv_env["TZ"] = "GMT-3"

        log_path = os.path.join(self.worker_dir, f"server_{self._generation}.log")
        self._log_fh = open(log_path, "ab")
        cmd = [
            self.roodb_bin,
            "--bind", HOST,
            "--port", str(self.port),
            "--data-dir", self.data_dir,
            "--cert-path", self.certs.server_cert,
            "--key-path", self.certs.server_key,
            "--raft-ca-cert-path", self.certs.ca_cert,
        ]
        if self.init_mtr_db:
            cmd.extend(["--secure-file-priv", self.vardir])
        if self._extra_args:
            cmd.extend(self._extra_args)
        self.process = subprocess.Popen(
            cmd, stdout=self._log_fh, stderr=self._log_fh, env=srv_env,
        )
        self._wait_ready(log_path)
        if self._sock_bridge is None:
            self._sock_bridge = _UnixToTcpBridge(self.sock_path, HOST, self.port)
            self._sock_bridge.start()
        self.ensure_test_db()
        if self.init_mtr_db:
            self.ensure_mtr_db()
        self._needs_external_reset = False

    def _wait_ready(self, log_path: str, timeout: float = 20.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process and self.process.poll() is not None:
                tail = self._read_log_tail(log_path)
                raise RuntimeError(
                    f"RooDB worker {self.worker_id} exited early (rc={self.process.returncode}):\n{tail}"
                )
            try:
                sock = socket.create_connection((HOST, self.port), timeout=0.5)
                sock.close()
                return
            except OSError:
                time.sleep(0.02)
        tail = self._read_log_tail(log_path)
        raise RuntimeError(f"RooDB worker {self.worker_id} did not start within {timeout}s:\n{tail}")

    @staticmethod
    def _read_log_tail(log_path: str, max_bytes: int = 2000) -> str:
        try:
            with open(log_path, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - max_bytes))
                return f.read().decode("utf-8", errors="replace")
        except OSError:
            return ""

    def ensure_test_db(self) -> None:
        """Create/reset the `test` database via a standalone mysqltest call."""
        cmd = [
            MYSQLTEST_BIN,
            "--protocol=tcp",
            f"--host={HOST}",
            f"--port={self.port}",
            f"--user={USER}",
            f"--password={PASSWORD}",
            "--ssl-mode=VERIFY_CA",
            f"--ssl-ca={self.certs.ca_cert}",
        ]
        reset_sql = "DROP DATABASE IF EXISTS test;\nCREATE DATABASE test;\n"
        if self.init_mtr_db:
            # Official MTR tests frequently mutate GLOBAL sysvars and abort
            # before their cleanup lines; reset defaults so the next test on
            # this worker starts in a clean, deterministic state.
            reset_sql = (
                "SET GLOBAL autocommit = DEFAULT;\n"
                "SET GLOBAL sql_mode = DEFAULT;\n"
                "SET GLOBAL transaction_isolation = DEFAULT;\n"
                "SET GLOBAL transaction_read_only = DEFAULT;\n"
                "SET GLOBAL completion_type = DEFAULT;\n"
                "SET GLOBAL foreign_key_checks = DEFAULT;\n"
                "SET GLOBAL auto_increment_increment = DEFAULT;\n"
                "SET GLOBAL auto_increment_offset = DEFAULT;\n"
                "SET GLOBAL max_error_count = DEFAULT;\n"
                "SET GLOBAL innodb_deadlock_detect = DEFAULT;\n"
                "SET GLOBAL innodb_lock_wait_timeout = DEFAULT;\n"
                "SET GLOBAL lock_wait_timeout = DEFAULT;\n"
                "SET GLOBAL local_infile = DEFAULT;\n"
                "SET GLOBAL character_set_client = DEFAULT;\n"
                "SET GLOBAL character_set_connection = DEFAULT;\n"
                "SET GLOBAL character_set_results = DEFAULT;\n"
                "SET GLOBAL collation_connection = DEFAULT;\n"
                "SET GLOBAL time_zone = DEFAULT;\n"
                "SET GLOBAL group_concat_max_len = DEFAULT;\n"
                "SET GLOBAL div_precision_increment = DEFAULT;\n"
                "SET GLOBAL optimizer_switch = DEFAULT;\n"
                "SET GLOBAL innodb_stats_transient_sample_pages = DEFAULT;\n"
                "SET GLOBAL low_priority_updates = DEFAULT;\n"
                "SET GLOBAL read_only = DEFAULT;\n"
                "SET GLOBAL super_read_only = DEFAULT;\n"
                "SET GLOBAL optimizer_trace = DEFAULT;\n"
                "SET GLOBAL end_markers_in_json = DEFAULT;\n"
                "SET GLOBAL session_track_system_variables = DEFAULT;\n"
                "SET GLOBAL expire_logs_days = DEFAULT;\n"
                "SET GLOBAL thread_cache_size = DEFAULT;\n"
                "SET GLOBAL new = DEFAULT;\n"
                "SET GLOBAL log_error_services = DEFAULT;\n"
                "SET GLOBAL connection_memory_limit = DEFAULT;\n"
                "SET GLOBAL max_heap_table_size = DEFAULT;\n"
                "SET GLOBAL cte_max_recursion_depth = DEFAULT;\n"
                "SET GLOBAL character_set_server = DEFAULT;\n"
                "SET GLOBAL collation_server = DEFAULT;\n"
                "SET GLOBAL character_set_filesystem = DEFAULT;\n"
                "SET GLOBAL default_storage_engine = 'InnoDB';\n"
                "DROP DATABASE IF EXISTS test;\n"
                "CREATE DATABASE test;\n"
                "SHOW DATABASES;\n"
            )
        res = subprocess.run(
            cmd,
            input=reset_sql,
            capture_output=True, text=True, timeout=15,
        )
        if res.returncode != 0:
            raise RuntimeError(
                f"failed to initialize test DB on worker {self.worker_id} "
                f"(port {self.port}): {res.stderr.strip() or res.stdout.strip()}"
            )
        if self.init_mtr_db:
            keep = {"information_schema", "mysql", "performance_schema", "sys", "mtr", "test"}
            stray = []
            in_dbs = False
            for line in res.stdout.splitlines():
                stripped = line.strip()
                if stripped == "Database":
                    in_dbs = True
                    continue
                if in_dbs and stripped and stripped not in keep:
                    stray.append(stripped)
            if stray:
                drop_sql = "".join(
                    f"DROP DATABASE IF EXISTS `{db.replace('`', '``')}`;\n"
                    for db in stray
                )
                subprocess.run(
                    cmd,
                    input=drop_sql,
                    capture_output=True, text=True, timeout=15,
                )

    def ensure_mtr_db(self) -> None:
        """Seed the `mtr` helper schema used by official MySQL MTR suites."""
        cmd = [
            MYSQLTEST_BIN,
            "--protocol=tcp",
            f"--host={HOST}",
            f"--port={self.port}",
            f"--user={USER}",
            f"--password={PASSWORD}",
            "--ssl-mode=VERIFY_CA",
            f"--ssl-ca={self.certs.ca_cert}",
        ]
        mtr_sql = (
            "CREATE DATABASE IF NOT EXISTS performance_schema;\n"
            "CREATE DATABASE IF NOT EXISTS sys;\n"
            "CREATE DATABASE IF NOT EXISTS mtr;\n"
            "USE mtr;\n"
            "CREATE TABLE IF NOT EXISTS test_suppressions (pattern VARCHAR(255) NOT NULL);\n"
            "CREATE TABLE IF NOT EXISTS global_suppressions (pattern VARCHAR(255) NOT NULL);\n"
            "CREATE TABLE IF NOT EXISTS test_ignored_global_suppressions (pattern VARCHAR(255) NOT NULL);\n"
            "CREATE TABLE IF NOT EXISTS asserted_test_suppressions (message TEXT NOT NULL);\n"
            "DROP PROCEDURE IF EXISTS add_suppression;\n"
            "DROP PROCEDURE IF EXISTS force_restart;\n"
            "DROP PROCEDURE IF EXISTS check_testcase;\n"
            "DROP PROCEDURE IF EXISTS check_warnings;\n"
            "delimiter //;\n"
            "CREATE PROCEDURE add_suppression(pattern VARCHAR(255))\n"
            "BEGIN\n"
            "  INSERT INTO mtr.test_suppressions (pattern) VALUES (pattern);\n"
            "END//\n"
            "CREATE PROCEDURE force_restart()\n"
            "BEGIN\n"
            "  SELECT 1 INTO @mtr_force_restart;\n"
            "END//\n"
            "CREATE PROCEDURE check_testcase()\n"
            "BEGIN\n"
            "  SELECT 1 INTO @mtr_check_testcase;\n"
            "END//\n"
            "CREATE PROCEDURE check_warnings(OUT result INT)\n"
            "BEGIN\n"
            "  SET result = 0;\n"
            "END//\n"
            "delimiter ;//\n"
        )
        res = subprocess.run(
            cmd,
            input=mtr_sql,
            capture_output=True, text=True, timeout=15,
        )
        if res.returncode != 0:
            raise RuntimeError(
                f"failed to initialize mtr DB on worker {self.worker_id} "
                f"(port {self.port}): {res.stderr.strip() or res.stdout.strip()}"
            )

    def reset_tmp_dir(self) -> None:
        """Clear per-worker $MYSQL_TMP_DIR between tests to avoid cross-test file leaks."""
        if os.path.isdir(self.tmp_dir):
            shutil.rmtree(self.tmp_dir, ignore_errors=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

    def is_alive(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def ensure_healthy(self, extra_args: Optional[List[str]] = None) -> None:
        """Restart the worker if it died, its startup flags changed, or reset fails."""
        desired = list(extra_args) if extra_args else []
        if desired != self._extra_args:
            self._extra_args = desired
            self._restart()
            return
        if not self.is_alive():
            self._restart()
        elif self._needs_external_reset:
            try:
                self.ensure_test_db()
                self._needs_external_reset = False
            except (RuntimeError, subprocess.TimeoutExpired):
                self._restart()

    def _restart(self) -> None:
        self.stop()
        # Clean old data dir to keep temp disk usage small across restarts
        if self.data_dir and os.path.isdir(self.data_dir):
            shutil.rmtree(self.data_dir, ignore_errors=True)
        self.start()

    def mark_dirty(self) -> None:
        self._needs_external_reset = True

    def stop(self) -> None:
        if self._sock_bridge is not None:
            self._sock_bridge.stop()
            self._sock_bridge = None
        if self.process is not None:
            if self.process.poll() is None:
                try:
                    self.process.send_signal(signal.SIGTERM)
                    self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait()
                except ProcessLookupError:
                    pass
            self.process = None
        if self._log_fh is not None:
            try:
                self._log_fh.close()
            except OSError:
                pass
            self._log_fh = None


# Dynamic RooDB sysvars that can be safely honored from official `*-master.opt`
# files via `SET GLOBAL`/`SET SESSION` before running the test (and reset via
# `worker.mark_dirty()` afterwards). Unsupported mysqld-only startup flags are
# left untouched rather than stubbed.
_MASTER_OPT_DYNAMIC_INT_VARS = {
    "innodb_lock_wait_timeout": ("innodb_lock_wait_timeout", True),
    "lock_wait_timeout": ("lock_wait_timeout", True),
    "max_heap_table_size": ("max_heap_table_size", True),
    "cte_max_recursion_depth": ("cte_max_recursion_depth", True),
    "div_precision_increment": ("div_precision_increment", True),
    "group_concat_max_len": ("group_concat_max_len", True),
    "max_error_count": ("max_error_count", True),
    "auto_increment_increment": ("auto_increment_increment", True),
    "auto_increment_offset": ("auto_increment_offset", True),
}
_MASTER_OPT_DYNAMIC_BOOL_VARS = {
    "local_infile": ("local_infile", False),
}
_MASTER_OPT_DYNAMIC_STR_VARS = {
    "sql_mode": ("sql_mode", True),
    "default_time_zone": ("time_zone", True),
    "time_zone": ("time_zone", True),
    "character_set_server": ("character_set_server", True),
    "collation_server": ("collation_server", True),
    "character_set_filesystem": ("character_set_filesystem", True),
    "default_storage_engine": ("default_storage_engine", True),
}


def _posix_tz_to_mysql_offset(tz: str) -> Optional[str]:
    """Translate POSIX `TZ` strings used by MySQL `--timezone=...` (such as
    `GMT+10`, `GMT-5:30`, `UTC`, `+02:00`) to a MySQL `time_zone` offset.
    Note POSIX signs are inverted relative to UTC offsets: `GMT+10` = `-10:00`."""
    raw = tz.strip()
    if raw.upper() in ("UTC", "GMT", "GMT0", "UTC0", "UCT"):
        return "+00:00"
    m = re.match(r"^(?:GMT|UTC)([+-])(\d{1,2})(?::(\d{2}))?$", raw, re.IGNORECASE)
    if m:
        sign = "-" if m.group(1) == "+" else "+"
        hh = int(m.group(2))
        mm = int(m.group(3) or "0")
        if 0 <= hh <= 14 and 0 <= mm < 60:
            return f"{sign}{hh:02d}:{mm:02d}"
        return None
    m2 = re.match(r"^([+-])(\d{1,2}):(\d{2})$", raw)
    if m2:
        hh = int(m2.group(2))
        mm = int(m2.group(3))
        if 0 <= hh <= 14 and 0 <= mm < 60:
            return f"{m2.group(1)}{hh:02d}:{mm:02d}"
    return None


def _read_opt_files(test_file: str) -> str:
    """Read suite-level `suite.opt` and per-test `<stem>-master.opt` if present."""
    if not test_file.endswith(".test"):
        return ""
    parts: List[str] = []
    for opt_file in (
        os.path.join(os.path.dirname(test_file), "suite.opt"),
        test_file[:-5] + "-master.opt",
    ):
        if os.path.exists(opt_file):
            try:
                with open(opt_file, "r", encoding="latin-1") as f:
                    parts.append(f.read())
            except OSError:
                pass
    return "\n".join(parts)


def _parse_master_opt_server_flags(test_file: str) -> List[str]:
    """Return supported RooDB CLI startup flags declared in `suite.opt` / `<stem>-master.opt`."""
    raw = _read_opt_files(test_file)
    if not raw:
        return []

    flags: List[str] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        for tok in line.split():
            if not tok.startswith("--"):
                continue
            body = tok[2:]
            if body.startswith("loose-"):
                body = body[6:]
            if body == "sysdate-is-now" or body == "sysdate_is_now":
                if "--sysdate-is-now" not in flags:
                    flags.append("--sysdate-is-now")
    return flags


def _parse_master_opt_sql(test_file: str) -> str:
    """Return silent `SET GLOBAL`/`SET SESSION` preamble lines for any
    supported dynamic sysvars declared in `suite.opt` / `<stem>-master.opt`."""
    raw = _read_opt_files(test_file)
    if not raw:
        return ""

    stmts: List[str] = []
    deferred_stmts: List[str] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        for tok in line.split():
            if not tok.startswith("--"):
                continue
            body = tok[2:]
            if body.startswith("loose-"):
                body = body[6:]
            if "=" not in body:
                key_norm = body.lower().replace("-", "_")
                if key_norm in _MASTER_OPT_DYNAMIC_BOOL_VARS:
                    var_name, set_session = _MASTER_OPT_DYNAMIC_BOOL_VARS[key_norm]
                    stmts.append(f"SET GLOBAL {var_name} = ON;")
                    if set_session:
                        stmts.append(f"SET SESSION {var_name} = ON;")
                continue
            key, val = body.split("=", 1)
            key_norm = key.lower().replace("-", "_")
            val = val.strip().strip('"').strip("'")
            if not val or "$" in val:
                continue
            if key_norm == "timezone":
                offset = _posix_tz_to_mysql_offset(val)
                if offset is not None:
                    stmts.append(f"SET GLOBAL time_zone = '{offset}';")
                    stmts.append(f"SET SESSION time_zone = '{offset}';")
                continue
            if key_norm in _MASTER_OPT_DYNAMIC_BOOL_VARS:
                var_name, set_session = _MASTER_OPT_DYNAMIC_BOOL_VARS[key_norm]
                low = val.lower()
                if low in ("1", "true", "on"):
                    bval = "ON"
                elif low in ("0", "false", "off"):
                    bval = "OFF"
                else:
                    continue
                stmts.append(f"SET GLOBAL {var_name} = {bval};")
                if set_session:
                    stmts.append(f"SET SESSION {var_name} = {bval};")
            elif key_norm in _MASTER_OPT_DYNAMIC_INT_VARS:
                var_name, set_session = _MASTER_OPT_DYNAMIC_INT_VARS[key_norm]
                if val.isdigit():
                    stmts.append(f"SET GLOBAL {var_name} = {val};")
                    if set_session:
                        stmts.append(f"SET SESSION {var_name} = {val};")
            elif key_norm in _MASTER_OPT_DYNAMIC_STR_VARS:
                var_name, set_session = _MASTER_OPT_DYNAMIC_STR_VARS[key_norm]
                # `--character-set-server=utf16,latin1` passes a fallback list
                if key_norm == "character_set_server" and "," in val:
                    val = val.split(",", 1)[0]
                esc = val.replace("\\", "\\\\").replace("'", "''")
                # Apply `collation_server` after `character_set_server` so setting
                # the charset doesn't overwrite an explicit `--collation-server`.
                target = deferred_stmts if var_name == "collation_server" else stmts
                target.append(f"SET GLOBAL {var_name} = '{esc}';")
                if set_session:
                    target.append(f"SET SESSION {var_name} = '{esc}';")
    stmts.extend(deferred_stmts)
    if not stmts:
        return ""
    return (
        "--disable_query_log\n"
        "--disable_result_log\n"
        "--disable_warnings\n"
        + "\n".join(stmts)
        + "\n"
        "--enable_warnings\n"
        "--enable_result_log\n"
        "--enable_query_log\n"
    )


@dataclass
class TestCase:
    """Description of one mysqltest case to execute."""
    test_id: str          # Unique key (e.g. "func_op" or "innodb/alter_table")
    display_name: str     # Human label for output
    test_file: str        # Source .test file path
    result_file: str      # Expected .result file path
    basedir: str = MYSQL_TEST_DIR
    preamble: str = "--let $DEFAULT_ENGINE = RooDB\n"
    timeout: int = 60
    inline_reset: bool = True
    size_hint: int = 0    # Used for longest-first scheduling


@dataclass
class TestOutcome:
    test: TestCase
    status: str           # 'pass', 'mismatch', 'error', 'skip', 'recorded'
    detail: str
    duration: float
    reject_path: Optional[str] = None
    reason: str = ""


def run_test_on_worker(
    worker: RooDbWorker,
    case: TestCase,
    record: bool = False,
    reject_dir: Optional[str] = None,
) -> TestOutcome:
    """Execute one mysqltest case against `worker`."""
    t0 = time.monotonic()

    if not os.path.exists(case.test_file):
        return TestOutcome(case, "error", case.test_file, 0.0, reason="missing_test")
    if not record and not os.path.exists(case.result_file):
        return TestOutcome(case, "error", case.result_file, 0.0, reason="missing_result")

    extra_flags = _parse_master_opt_server_flags(case.test_file) if worker.init_mtr_db else []
    worker.ensure_healthy(extra_args=extra_flags)
    worker.reset_tmp_dir()

    # Keep the original test path so mysqltest resolves suite-relative
    # includes and reports the original line numbers.
    safe_stem = case.test_id.replace("/", "__")
    setup_file = os.path.join(worker.log_dir, "setup.inc")

    opt_preamble = _parse_master_opt_sql(case.test_file) if worker.init_mtr_db else ""

    prefix = ""
    if case.inline_reset:
        prefix += INLINE_RESET_PREAMBLE
    else:
        worker.ensure_test_db()
    if opt_preamble:
        prefix += opt_preamble
        # Ensure global sysvars modified by -master.opt are reset before the next test.
        worker.mark_dirty()
    if case.preamble:
        prefix += case.preamble

    with open(setup_file, "w", encoding="latin-1") as f:
        f.write(prefix)

    # Remove stale reject file from any earlier run in this worker log_dir
    result_stem = os.path.splitext(os.path.basename(case.result_file))[0]
    worker_reject = os.path.join(worker.log_dir, f"{result_stem}.reject")
    worker_reject_alt = os.path.join(worker.log_dir, f"{safe_stem}.reject")
    for rp in (worker_reject, worker_reject_alt):
        if os.path.exists(rp):
            os.remove(rp)

    basedir = case.basedir if case.basedir.endswith("/") else case.basedir + "/"
    cmd = [
        MYSQLTEST_BIN,
        "--protocol=tcp",
        f"--host={HOST}",
        f"--port={worker.port}",
        f"--socket={worker.sock_path}",
        f"--user={USER}",
        f"--password={PASSWORD}",
        "--ssl-mode=VERIFY_CA",
        f"--ssl-ca={worker.certs.ca_cert}",
        "--database=test",
        f"--basedir={basedir}",
        f"--logdir={worker.log_dir}",
        f"--tmpdir={worker.tmp_dir}",
        f"--result-file={case.result_file}",
        f"--include={setup_file}",
        f"--test-file={case.test_file}",
    ]
    if record:
        cmd.append("--record")

    test_env = os.environ.copy()
    test_env["MYSQLTEST_VARDIR"] = worker.vardir
    test_env["MYSQL_TMP_DIR"] = worker.tmp_dir
    test_env["MYSQL_TEST_DIR"] = MYSQL_TEST_DIR
    test_env["MASTER_MYPORT"] = str(worker.port)
    test_env["MASTER_MYSOCK"] = worker.sock_path
    test_env["MYSQL_UNIX_PORT"] = worker.sock_path
    test_env["MYSQL_TCP_PORT"] = str(worker.port)
    test_env["MYSQL_HOST"] = HOST
    test_env["BIG_TEST"] = "1"
    mysql_bin = shutil.which("mysql")
    if mysql_bin:
        test_env["MYSQL"] = (
            f"{mysql_bin} --protocol=tcp --host={HOST} --port={worker.port} "
            f"--user={USER} --ssl-mode=VERIFY_CA --ssl-ca={worker.certs.ca_cert}"
        )
    mysqldump_bin = shutil.which("mysqldump")
    if mysqldump_bin:
        test_env["MYSQL_DUMP"] = (
            f"{mysqldump_bin} --protocol=tcp --host={HOST} --port={worker.port} "
            f"--user={USER} --ssl-mode=VERIFY_CA --ssl-ca={worker.certs.ca_cert}"
        )

    try:
        res = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="latin-1",
            errors="replace",
            timeout=case.timeout,
            env=test_env,
            cwd=MYSQL_TEST_DIR if os.path.isdir(MYSQL_TEST_DIR) else None,
        )
    except subprocess.TimeoutExpired:
        worker.mark_dirty()
        # A timed-out test may hold locks or leave runaway queries; restart cleanly.
        worker.stop()
        return TestOutcome(
            case, "error", f"timeout after {case.timeout}s",
            time.monotonic() - t0, reason="timeout",
        )
    except Exception as e:
        worker.mark_dirty()
        return TestOutcome(case, "error", str(e), time.monotonic() - t0)

    elapsed = time.monotonic() - t0

    if not worker.is_alive():
        log = worker._read_log_tail(worker._log_fh.name)
        return TestOutcome(case, "error", log, elapsed, reason="server_exit")
    if res.returncode == 0:
        if record:
            return TestOutcome(case, "recorded", f"→ {case.result_file}", elapsed)
        return TestOutcome(case, "pass", "", elapsed)

    # Non-zero exit: ensure the `test` DB is clean before the next test on this worker.
    worker.mark_dirty()

    saved_reject = None
    actual_reject = (
        worker_reject
        if os.path.exists(worker_reject)
        else (worker_reject_alt if os.path.exists(worker_reject_alt) else None)
    )
    if res.returncode == 1 and actual_reject and reject_dir:
        os.makedirs(reject_dir, exist_ok=True)
        saved_reject = os.path.join(reject_dir, f"{safe_stem}.reject")
        shutil.copy2(actual_reject, saved_reject)

    detail = (res.stderr.strip() or res.stdout.strip())
    if res.returncode == 1:
        reason = "mismatch" if actual_reject else "test_error"
        return TestOutcome(case, "mismatch", detail[:2000], elapsed,
                           reject_path=saved_reject, reason=reason)
    if res.returncode == 62:
        # mysqltest exits 62 when a test self-skips via `--skip` (e.g.
        # have_debug.inc, have_archive_plugin.inc, big_test.inc).
        return TestOutcome(case, "skip", detail[:800], elapsed)
    return TestOutcome(case, "error", f"exit {res.returncode}: {detail[:800]}", elapsed)


def run_isolated(worker, case, reject_dir):
    """Share only TLS credentials and a reserved port across successive cases."""
    with tempfile.TemporaryDirectory(dir=worker.root_tmpdir) as work:
        fresh = RooDbWorker(
            worker.worker_id, work, worker.certs, worker.roodb_bin,
            worker.roodb_init_bin, worker.port_allocator, worker.port, True,
        )
        try:
            return run_test_on_worker(fresh, case, reject_dir=reject_dir)
        finally:
            fresh.stop()


def run_parallel_suite(
    cases: Sequence[TestCase],
    *,
    jobs: int,
    profile: str = "auto",
    record: bool = False,
    reject_dir: Optional[str] = None,
    explicit_port: Optional[int] = None,
    init_mtr_db: bool = False,
    isolated: bool = False,
    on_result: Optional[Callable[[TestOutcome], None]] = None,
) -> Tuple[List[TestOutcome], str]:
    """Run `cases` across `min(jobs, len(cases))` parallel RooDB workers.

    Returns (outcomes_in_completion_or_input_order, resolved_profile).
    """
    if not cases:
        return [], profile

    if record and init_mtr_db:
        raise ValueError("official tests cannot record expectations")
    if not os.path.exists(MYSQLTEST_BIN):
        raise RuntimeError(
            f"mysqltest not found at {MYSQLTEST_BIN}. "
            "Install: sudo apt-get install mysql-testsuite-8.0"
        )

    roodb_bin, roodb_init_bin, resolved_profile = resolve_binaries(profile)
    num_workers = max(1, min(jobs, len(cases)))

    # Schedule largest / slowest-known tests first so tail latency stays flat.
    scheduled = sorted(cases, key=lambda c: c.size_hint, reverse=True)
    work_q: "queue.Queue[Optional[TestCase]]" = queue.Queue()
    for c in scheduled:
        work_q.put(c)

    outcomes: List[TestOutcome] = []
    outcomes_lock = threading.Lock()
    port_allocator = PortAllocator()

    with tempfile.TemporaryDirectory(prefix="roodb_mtr_pool_") as tmpdir:
        certs = TlsCerts(tmpdir)
        certs.generate()

        workers = [
            RooDbWorker(
                worker_id=i,
                root_tmpdir=tmpdir,
                certs=certs,
                roodb_bin=roodb_bin,
                roodb_init_bin=roodb_init_bin,
                port_allocator=port_allocator,
                explicit_port=explicit_port if (i == 0 and num_workers == 1) else None,
                init_mtr_db=init_mtr_db,
            )
            for i in range(num_workers)
        ]

        try:
            # Start all workers in parallel
            with ThreadPoolExecutor(max_workers=num_workers) as boot_pool:
                futs = [boot_pool.submit(w.start) for w in workers if not isolated]
                for f in as_completed(futs):
                    f.result()

            def worker_loop(worker: RooDbWorker) -> None:
                while True:
                    try:
                        case = work_q.get_nowait()
                    except queue.Empty:
                        return
                    if case is None:
                        return
                    if isolated:
                        try:
                            outcome = run_isolated(worker, case, reject_dir)
                        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                            outcome = TestOutcome(
                                case, "error", str(exc), 0, reason="harness_error"
                            )
                    else:
                        outcome = run_test_on_worker(
                            worker, case, record=record, reject_dir=reject_dir
                        )
                    with outcomes_lock:
                        outcomes.append(outcome)
                        if on_result is not None:
                            on_result(outcome)

            with ThreadPoolExecutor(max_workers=num_workers) as run_pool:
                futs = [run_pool.submit(worker_loop, w) for w in workers]
                for f in as_completed(futs):
                    f.result()
        finally:
            # Stop all workers in parallel so teardown is instant
            with ThreadPoolExecutor(max_workers=num_workers) as stop_pool:
                list(stop_pool.map(lambda w: w.stop(), workers))

    return outcomes, resolved_profile


def load_baseline(path: str) -> Dict[str, str]:
    """Load a baseline manifest mapping test_id -> 'pass' | 'xfail'."""
    if not path or not os.path.exists(path):
        return {}
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    return dict(data.get("tests", {}))


def save_baseline(path: str, outcomes: Iterable[TestOutcome], suite_label: str) -> None:
    """Write a sorted baseline manifest from current outcomes."""
    tests: Dict[str, str] = {}
    for o in outcomes:
        if o.status == "pass":
            tests[o.test.test_id] = "pass"
        elif o.status in ("mismatch", "error"):
            tests[o.test.test_id] = "xfail"
    passed = sum(1 for v in tests.values() if v == "pass")
    total = len(tests)
    payload = {
        "suite": suite_label,
        "summary": {
            "total": total,
            "pass": passed,
            "xfail": total - passed,
            "pass_pct": round((100.0 * passed / total) if total else 0.0, 2),
        },
        "tests": dict(sorted(tests.items())),
    }
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
        f.write("\n")


@dataclass
class BaselineDiff:
    regressions: List[TestOutcome]
    xpass: List[TestOutcome]
    xfail: List[TestOutcome]
    unexpected_new_failures: List[TestOutcome]


def evaluate_baseline(
    outcomes: Sequence[TestOutcome],
    baseline: Dict[str, str],
) -> BaselineDiff:
    """Classify outcomes against a baseline manifest.

    - Previously 'pass', now failing -> regression (gate fails).
    - Previously 'xfail', now failing -> xfail (allowed).
    - Previously 'xfail', now passing -> xpass (warn only, gate passes).
    - Not in baseline and failing -> unexpected_new_failures (gate fails).
    """
    regressions: List[TestOutcome] = []
    xpass: List[TestOutcome] = []
    xfail: List[TestOutcome] = []
    unexpected_new_failures: List[TestOutcome] = []

    for o in outcomes:
        expected = baseline.get(o.test.test_id)
        if o.status == "recorded":
            continue
        if o.status == "skip":
            if expected == "pass":
                regressions.append(o)
            continue
        if o.status == "pass":
            if expected == "xfail":
                xpass.append(o)
        else:
            if expected == "xfail":
                xfail.append(o)
            elif expected == "pass":
                regressions.append(o)
            else:
                unexpected_new_failures.append(o)

    return BaselineDiff(
        regressions=regressions,
        xpass=xpass,
        xfail=xfail,
        unexpected_new_failures=unexpected_new_failures,
    )
