#!/usr/bin/env python3
"""Generate a deterministic format-v1 RooDB data-directory fixture archive.

Creates `tests/fixtures/format_v1.tar.gz` by running `roodb_init` and `roodb`
in a temporary directory, populating a representative schema (tables, primary
and secondary indexes, AUTO_INCREMENT, ENUM/SET, DECIMAL, JSON, generated
columns, CHECK & FOREIGN KEY constraints, views with explicit column lists,
stored procedures, stored functions, triggers, and INSERT/UPDATE/DELETE
history), stopping cleanly so all memtables flush into SSTables, and packing
the resulting data directory deterministically.

Usage:
    python3 tests/fixtures/make_format_v1_fixture.py [--profile auto|fast|release]
"""

import argparse
import gzip
import io
import os
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, "..", ".."))
DEFAULT_OUTPUT = os.path.join(SCRIPT_DIR, "format_v1.tar.gz")
ROOT_PASSWORD = "fixture_secret"

FIXTURE_SQL = """\
CREATE DATABASE mig_fixture CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE mig_fixture;

CREATE TABLE users (
    id INT AUTO_INCREMENT PRIMARY KEY,
    name VARCHAR(64) NOT NULL,
    status ENUM('active', 'pending', 'disabled') NOT NULL DEFAULT 'active',
    roles SET('read', 'write', 'admin') NOT NULL DEFAULT 'read',
    balance DECIMAL(10, 2) NOT NULL DEFAULT 0.00,
    meta JSON,
    tag VARCHAR(80) GENERATED ALWAYS AS (CONCAT(name, ':', status)) STORED,
    KEY idx_users_name (name),
    CONSTRAINT chk_users_balance CHECK (balance >= 0)
);

CREATE TABLE orders (
    id INT PRIMARY KEY,
    user_id INT NOT NULL,
    amount DECIMAL(10, 2) NOT NULL,
    KEY idx_orders_user (user_id),
    CONSTRAINT fk_orders_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);

CREATE TABLE audit_log (
    id INT AUTO_INCREMENT PRIMARY KEY,
    who VARCHAR(64) NOT NULL
);

CREATE TRIGGER users_after_insert
AFTER INSERT ON users
FOR EACH ROW
INSERT INTO audit_log (who) VALUES (NEW.name);

CREATE VIEW active_users (uid, uname, bal) AS
SELECT id, name, balance FROM users WHERE status = 'active';

DELIMITER //
CREATE PROCEDURE count_orders()
BEGIN
    SELECT COUNT(*) AS order_count, SUM(amount) AS total_amount FROM orders;
END//

CREATE FUNCTION double_val(x INT) RETURNS INT DETERMINISTIC
BEGIN
    RETURN x * 2;
END//
DELIMITER ;

INSERT INTO users (name, status, roles, balance, meta) VALUES
    ('alice', 'active', 'read,write', 125.50, '{"tier":"gold","visits":3}'),
    ('bob', 'pending', 'read', 40.00, '{"tier":"silver"}'),
    ('carol', 'active', 'read,admin', 250.75, '{"tier":"platinum"}'),
    ('dave', 'disabled', 'read', 10.00, NULL);

INSERT INTO orders (id, user_id, amount) VALUES
    (101, 1, 25.50),
    (102, 1, 100.00),
    (103, 3, 75.25),
    (104, 4, 5.00);

UPDATE users SET balance = balance + 10.00 WHERE name = 'alice';
DELETE FROM users WHERE name = 'dave';
"""


def resolve_binaries(profile: str):
    candidates = ["fast", "release"] if profile == "auto" else [profile]
    found = []
    for prof in candidates:
        roodb = os.path.join(PROJECT_ROOT, "target", prof, "roodb")
        init = os.path.join(PROJECT_ROOT, "target", prof, "roodb_init")
        if os.path.exists(roodb) and os.path.exists(init):
            found.append((os.path.getmtime(roodb), roodb, init))
    if not found:
        raise RuntimeError(
            "roodb / roodb_init binaries not found under target/fast or target/release; "
            "run 'cargo build --profile fast --bins' first"
        )
    found.sort(reverse=True)
    _, roodb, init = found[0]
    return roodb, init


def alloc_port_pair() -> int:
    for port in range(17500, 19500):
        raft_port = port + 1000
        sockets = []
        try:
            for p in (port, raft_port):
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.bind(("127.0.0.1", p))
                sockets.append(s)
            return port
        except OSError:
            continue
        finally:
            for s in sockets:
                s.close()
    raise RuntimeError("could not allocate free port pair")


def wait_for_port(port: int, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"server did not listen on 127.0.0.1:{port} within {timeout}s")


def pack_deterministic_tar_gz(data_dir: str, output_path: str) -> None:
    entries = []
    for root, dirs, files in os.walk(data_dir):
        dirs.sort()
        files.sort()
        for fname in files:
            # Exclude process lock and preallocated spare log segments to keep
            # the committed fixture compact and deterministic.
            if fname in ("LOCK", "spare.seg", "spare.tmp"):
                continue
            full = os.path.join(root, fname)
            rel = os.path.relpath(full, data_dir).replace(os.sep, "/")
            entries.append((rel, full))
    entries.sort(key=lambda pair: pair[0])

    raw_tar = io.BytesIO()
    with tarfile.open(fileobj=raw_tar, mode="w", format=tarfile.USTAR_FORMAT) as tf:
        for rel, full in entries:
            data = open(full, "rb").read()
            info = tarfile.TarInfo(name=rel)
            info.size = len(data)
            info.mtime = 0
            info.mode = 0o644
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            tf.addfile(info, io.BytesIO(data))

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "wb") as raw_out:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_out, mtime=0) as gz:
            gz.write(raw_tar.getvalue())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["auto", "fast", "release"], default="auto")
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    roodb_bin, init_bin = resolve_binaries(args.profile)
    port = alloc_port_pair()

    with tempfile.TemporaryDirectory(prefix="roodb_fixture_v1_") as tmp:
        data_dir = os.path.join(tmp, "data")
        cert_dir = os.path.join(tmp, "certs")
        ca_cert = os.path.join(cert_dir, "ca.crt")
        srv_cert = os.path.join(cert_dir, "server.crt")
        srv_key = os.path.join(cert_dir, "server.key")

        init_env = os.environ.copy()
        init_env["ROODB_ROOT_PASSWORD"] = ROOT_PASSWORD
        subprocess.run(
            [
                init_bin,
                "--data-dir", data_dir,
                "--generate-tls",
                "--cert-path", srv_cert,
                "--key-path", srv_key,
                "--raft-ca-cert-path", ca_cert,
            ],
            env=init_env,
            check=True,
        )

        srv = subprocess.Popen(
            [
                roodb_bin,
                "--bind", "127.0.0.1",
                "--port", str(port),
                "--raft-port", str(port + 1000),
                "--data-dir", data_dir,
                "--cert-path", srv_cert,
                "--key-path", srv_key,
                "--raft-ca-cert-path", ca_cert,
                "--log-segment-mb", "1",
                "--cache-mb", "16",
                "--worker-threads", "2",
                "--connection-threads", "2",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            wait_for_port(port)
            # Brief settle for single-node Raft leader election.
            time.sleep(0.3)

            mysql_env = os.environ.copy()
            mysql_env["MYSQL_PWD"] = ROOT_PASSWORD
            subprocess.run(
                [
                    "mysql",
                    "-h", "127.0.0.1",
                    "-P", str(port),
                    "-u", "root",
                    "--ssl-mode=VERIFY_CA",
                    f"--ssl-ca={ca_cert}",
                ],
                input=FIXTURE_SQL.encode("utf-8"),
                env=mysql_env,
                check=True,
            )
        finally:
            srv.send_signal(signal.SIGTERM)
            try:
                srv.wait(timeout=30)
            except subprocess.TimeoutExpired:
                srv.kill()
                srv.wait()
        if srv.returncode != 0:
            err = srv.stderr.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"roodb exited with code {srv.returncode}: {err}")

        pack_deterministic_tar_gz(data_dir, args.output)
        size = os.path.getsize(args.output)
        print(f"Wrote {args.output} ({size} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
