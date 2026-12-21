# RooDB Administrator's Guide

## Quick Start (Single Node)

```bash
# 1. Initialize the database and generate TLS certificates in ./certs
#    (first time only)
ROODB_ROOT_PASSWORD=changeme ./roodb_init --data-dir ./data --generate-tls

# 2. Start server (it reads ./certs/server.crt, server.key and ca.crt)
./roodb

# 3. Connect via MySQL client, and create a database to work in
mysql -h 127.0.0.1 -P 3307 -u root -p --ssl-mode=REQUIRED -e "CREATE DATABASE app"
mysql -h 127.0.0.1 -P 3307 -u root -p --ssl-mode=REQUIRED app
```

## Server Configuration

### Command Line Arguments

```
./roodb --port PORT --data-dir PATH --cert-path PATH --key-path PATH --raft-ca-cert-path PATH
```

| Argument | Environment | Default | Description |
|----------|-------------|---------|-------------|
| `--bind` | `ROODB_BIND` | 0.0.0.0 | Address to listen on (client, TDS and Raft ports) |
| `--port` | `ROODB_PORT` | 3307 | Client connection port |
| `--tds-port` | `ROODB_TDS_PORT` | (off) | Also accept SQL Server protocol (TDS) clients on this port |
| `--data-dir` | `ROODB_DATA_DIR` | ./data | Data directory path |
| `--io-backend` | `ROODB_IO_BACKEND` | auto | File I/O backend: `auto`, `uring` or `posix` (see I/O Backend) |
| `--durability` | `ROODB_DURABILITY` | fsync | When a commit is acknowledged: `fsync` or `os` (see Durability) |
| `--cert-path` | `ROODB_CERT_PATH` | ./certs/server.crt | TLS certificate |
| `--key-path` | `ROODB_KEY_PATH` | ./certs/server.key | TLS private key |
| `--raft-ca-cert-path` | `ROODB_CA_CERT_PATH` | ./certs/ca.crt | CA certificate for Raft mTLS |
| `--raft-port` | `ROODB_RAFT_PORT` | port + 1000 | Port for traffic between the nodes of a cluster |
| `--advertise-host` | `ROODB_ADVERTISE_HOST` | the bind address | Host name or address at which other nodes reach this one. Needed when binding to 0.0.0.0 |
| `--log-budget-mb` | `ROODB_LOG_BUDGET_MB` | 256 | How much log may accumulate before memory is written out to table files and the log shortened. Bounds the log's disk use and the replay work of a restart |
| `--connection-threads` | `ROODB_CONNECTION_THREADS` | 0 | Threads that serve client connections; 0 means one per core. Each connection is served on one of them, the least busy when it connects |
| `--worker-threads` | `ROODB_WORKER_THREADS` | 0 | Async runtime worker threads; 0 means one per core |
| `--cache-mb` | `ROODB_CACHE_MB` | 128 | Unified LSM memory budget in MiB shared between the block cache and memtables (minimum 8 MiB) |
| `--log-segment-mb` | `ROODB_LOG_SEGMENT_MB` | 64 | Size of the files the log is kept in; the log is shortened a whole file at a time. Applies to files created from then on |
| `--max-tx-mb` | `ROODB_MAX_TX_MB` | 64 | Maximum encoded size (in MiB) accepted for a single transaction proposal (1–1024 MiB) |
| `--join` | `ROODB_JOIN` | (none) | `host:raft-port` of a member of the cluster to join (several, comma-separated). For a node starting on an empty data directory |
| `--config` | `ROODB_CONFIG` | (none) | Config file (see Config File) |
| `--service` | | off | Windows only: run under the service control manager, as the installed `RooDB` service does. Needs `--config`; not for a console |
| `--log-file` | `ROODB_LOG_FILE` | (standard output) | Log to this file, rotated daily (see Logging) |
| `--log-keep-days` | `ROODB_LOG_KEEP_DAYS` | 14 | How many daily log files to keep |
| `--log-level` | `RUST_LOG` | error | What to log: `error`, `warn`, `info`, `debug`, `trace`, or per-module directives such as `roodb=debug,info` |
| `--secure-file-priv` | `ROODB_SECURE_FILE_PRIV` | (unset / `NULL`) | Directory `LOAD DATA INFILE` is restricted to. Unset (`NULL`) disables `LOAD DATA INFILE` (error 1290); `""` allows any readable path |
| `--ddl-backfill-batch-size` | `ROODB_DDL_BACKFILL_BATCH_SIZE` | 256 | Number of clustered rows processed per online DDL backfill batch |
| `--no-migrate` | `ROODB_NO_MIGRATE` | false | Refuse to start if the data directory uses an older on-disk format instead of migrating it automatically (`no_migrate` in TOML) |
| `--sysdate-is-now` | `ROODB_SYSDATE_IS_NOW` | false | Make `SYSDATE()` behave identically to `NOW()` (honoring statement start time and `SET TIMESTAMP`) instead of wall-clock time at invocation (`sysdate_is_now` in TOML) |

### Config File

Every setting above can also be given in a TOML file named by `--config` (or `ROODB_CONFIG`). The key is the flag's name with `_` for `-`: `--data-dir` is `data_dir`. A flag beats its environment variable, which beats the file, which beats the default. Both `roodb` and `roodb_init` read the same file; `roodb_init` uses the keys it needs and accepts the rest.

```toml
# /etc/roodb/roodb.toml
bind = "127.0.0.1"
port = 3307
data_dir = "data"                 # relative to this file: /etc/roodb/data
cert_path = "certs/server.crt"
key_path = "certs/server.key"
raft_ca_cert_path = "certs/ca.crt"
durability = "fsync"
# join = ["node1.example:4307"]   # a list, not a comma-separated string
```

- Relative paths in the file are relative to the file's directory, so a server started from any working directory finds them. Relative paths in flags and environment variables are relative to the working directory, as always.
- An unknown key, or a value of the wrong type, is an error: the program exits with its configuration-error code (`roodb` 2, `roodb_init` 4) and names the key.
- Without `--config` nothing changes: flags, environment and defaults decide.

### Logging

By default the server logs errors to standard output. `--log-level` (or `RUST_LOG`, or `log_level` in the config file) chooses what is logged; `info` reports start-up, each lifecycle state and shutdown.

With `--log-file` the log goes to that file instead, rotated at midnight UTC: `--log-file /var/log/roodb/roodb.log` writes `/var/log/roodb/roodb.2026-11-30.log`, then the next day's file, and deletes the oldest beyond `--log-keep-days`. The directory is created if missing. A panic is logged to the file as well as to standard error. A log file that cannot be opened, or a level that cannot be parsed, stops the server with the configuration-error exit code (2).

### TLS Requirements

RooDB requires TLS for all connections. There is no plaintext mode. The server performs a STARTTLS handshake: initial connection is plaintext only long enough to negotiate TLS upgrade.

The server reads three PEM files: its certificate (`--cert-path`), its private key (`--key-path`) and the CA certificate the nodes of a cluster trust (`--raft-ca-cert-path`). All three must exist, even for a single node.

**Generated certificates:** `roodb_init --generate-tls` writes the three at the configured paths (by default `./certs/ca.crt`, `server.crt`, `server.key`):

- a CA certificate ("RooDB generated CA"), and a server certificate signed by it for `localhost`, `127.0.0.1` and `::1`, plus every `--tls-san` name or address (repeat the flag, or separate with commas): give the names clients use to reach the server remotely;
- ECDSA P-256 keys; both certificates are valid for 10 years;
- the CA's private key is not kept, so nothing on disk can issue further certificates. A cluster, whose nodes need certificates from one CA, uses its own CA (see Raft mTLS below);
- the key file is readable by its owner only (mode 600 on Unix; on Windows it takes its directory's permissions);
- existing files are never replaced: if all three exist nothing is done; if only some exist, nothing is written and `roodb_init` exits with code 5.

Clients that verify the server (`--ssl-mode=VERIFY_CA` or `VERIFY_IDENTITY` with `--ssl-ca=certs/ca.crt`) trust the CA certificate.

**Your own certificates:** any PEM certificate and key work. For production, use certificates from a trusted CA or your organization's PKI.

### Raft mTLS (Inter-Node Authentication)

RooDB enforces mutual TLS (mTLS) for Raft inter-node communication. Each cluster node must present a certificate signed by a trusted CA. This prevents unauthorized nodes from joining the cluster.

**Certificate model:**
- Single CA signs all node certificates
- Each node trusts the CA and verifies peer certificates
- Client port (3307): standard TLS (no client cert required)
- Raft port (4307): mTLS (client cert required, verified against CA)

**Generate CA and node certificates for production:**

```bash
# 1. Generate CA key and certificate
openssl genrsa -out ca.key 4096
openssl req -new -x509 -key ca.key -out ca.crt -days 365 -subj "/CN=RooDB CA"

# 2. Generate node key and CSR
openssl genrsa -out node1.key 4096
openssl req -new -key node1.key -out node1.csr -subj "/CN=roodb-node1"

# 3. Sign node certificate with CA
openssl x509 -req -in node1.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out node1.crt -days 365 -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1")

# Repeat steps 2-3 for node2, node3, etc.
```

**Starting nodes with mTLS:**
```bash
# Each node uses its own cert/key, same CA
./roodb --port 3307 --data-dir ./data1 --cert-path ./node1.crt --key-path ./node1.key --raft-ca-cert-path ./ca.crt
./roodb --port 3308 --data-dir ./data2 --cert-path ./node2.crt --key-path ./node2.key --raft-ca-cert-path ./ca.crt
./roodb --port 3309 --data-dir ./data3 --cert-path ./node3.crt --key-path ./node3.key --raft-ca-cert-path ./ca.crt
```

**Testing mTLS rejection:**
A node with a certificate signed by a different CA will be rejected by the cluster. This protects against rogue nodes attempting to join.

### Port Configuration

| Port | Purpose |
|------|---------|
| 3307 (default) | Client connections (MySQL protocol over TLS) |
| 4307 (port + 1000) | Raft RPC (inter-node replication) |
| `--tds-port` (off by default) | SQL Server protocol (TDS) clients, always encrypted |

### Environment Variables

| Variable | Description |
|----------|-------------|
| `ROODB_ROOT_PASSWORD` | Set root password on first boot |
| `ROODB_ROOT_PASSWORD_FILE` | Read password from file (Docker secrets) |
| `ROODB_BIND` | Listen address (same as `--bind`) |
| `ROODB_PORT`, `ROODB_DATA_DIR` | Same as `--port`, `--data-dir` |
| `ROODB_CERT_PATH`, `ROODB_KEY_PATH`, `ROODB_CA_CERT_PATH` | Same as `--cert-path`, `--key-path`, `--raft-ca-cert-path` |
| `ROODB_TDS_PORT` | Enable the TDS listener on this port (same as `--tds-port`) |
| `ROODB_IO_BACKEND` | File I/O backend: `auto` (default), `uring` or `posix` (same as `--io-backend`) |
| `ROODB_DURABILITY` | When a commit is acknowledged: `fsync` (default) or `os` (same as `--durability`) |
| `ROODB_CONFIG` | Config file (same as `--config`) |
| `ROODB_NO_MIGRATE` | Refuse automatic format migration on startup (same as `--no-migrate`) |

Priority: `ROODB_ROOT_PASSWORD` takes precedence over `ROODB_ROOT_PASSWORD_FILE`.

### I/O Backend

RooDB does its own file I/O with direct I/O and picks a backend when it starts:

| `--io-backend` | Behaviour |
|----------------|-----------|
| `auto` (default) | io_uring if the kernel allows it, otherwise `posix` (a warning is logged) |
| `uring` | io_uring; startup fails if the kernel refuses it |
| `posix` | Worker threads doing positional reads and writes; works everywhere |

io_uring is unavailable on non-Linux hosts, on old kernels, and in containers
whose seccomp profile blocks it (recent Docker releases block it by default). `roodb_init`
accepts the same flag. The backend in use is logged at startup.

### Durability

Every commit is appended to the Raft log before it is acknowledged. `--durability` chooses how far that append must have got:

| `--durability` | A commit is acknowledged when... | Survives |
|----------------|----------------------------------|----------|
| `fsync` (default) | its log write has been flushed to stable storage | the server crashing, power loss, or a kernel crash |
| `os` | its log write has completed | the server crashing or being killed |

With `os`, a power failure can lose the last commits that were still in the drive's volatile cache. With `fsync`, commits that arrive together share one flush, so the cost per commit falls as load rises. Raft votes are flushed in both modes.

### Stopping and Exit Codes

SIGTERM or SIGINT (Ctrl-C) stops the server in order: it stops accepting connections, closes the open sessions (their uncommitted transactions are rolled back), shuts Raft down, writes memory out to table files and closes storage. On Windows, Ctrl-C, Ctrl-Break, closing the console window and the system shutting down do the same. A second request while it is stopping exits at once; nothing acknowledged is lost, since every commit is in the log, but the next start replays it.

| Exit code | Meaning |
|-----------|---------|
| `0` | Stopped in order |
| `1` | Stopped by a second stop request, or failed in some other way |
| `2` | Configuration error (conflicting ports, `--join` on a directory that already holds a database, ...) |
| `3` | The data directory holds no database: run `roodb_init` first |
| `4` | A certificate or key could not be loaded |
| `5` | The data directory or log could not be opened, read or closed |
| `6` | A port could not be bound (in use, or not permitted) |
| `7` | The node could not form, join or rejoin its cluster |
| `8` | Windows service only: the config file or its folder could have been written by someone other than an administrator (see Windows) |

The reason is logged and printed to standard error. Run as the Windows service, the same code is the service-specific exit code (`sc query RooDB` shows it), and a configuration error also covers a config file or log file the service cannot use.

## SQL Server Protocol (TDS)

RooDB can accept clients that speak TDS, the SQL Server wire protocol, on
a second port. It is off unless `--tds-port` (or `ROODB_TDS_PORT`) is set:

```
./roodb --port 3307 --tds-port 1433 --data-dir ./data --cert-path ./certs/server.crt --key-path ./certs/server.key
```

The TDS port must differ from the client port and the Raft port. Accounts,
databases and data are the same as on the main port. A TDS login that names
no database starts in `mysql`.

### Transports and encryption

Both TDS transports are accepted on the one port, and both are always
encrypted with the server certificate:

| Client setting | Transport | Notes |
|----------------|-----------|-------|
| `Encrypt=Strict` | TDS 8.0: TLS first (TLS 1.2 or 1.3, ALPN `tds/8.0`) | Nothing is sent in cleartext. Microsoft drivers require a certificate they can validate in this mode. |
| `Encrypt=True` / `Mandatory` | TDS 7.x: PRELOGIN in cleartext, then TLS 1.2 for the whole session | PRELOGIN carries driver version and flags only, never credentials or SQL. |
| `Encrypt=False` / `Optional` | TDS 7.x | The server still requires encryption for the whole session. |
| No encryption support | refused | The client is told encryption is required and disconnected before login. |

Login-only encryption is not offered. The server reports TDS 7.4 and
product version 16.0 to clients on either transport.

### What works

- SQL authentication (user name and password). Windows/SSPI and Entra
  (federated) authentication are refused.
- SQL batches, including several statements per batch.
- Parameterised statements: `sp_executesql`, `sp_prepare`, `sp_execute`,
  `sp_prepexec`, `sp_unprepare`. Parameter values are bound as typed
  values.
- Transactions through SQL or through the driver's transaction API,
  savepoints included (`SqlTransaction.Save(name)`, `Rollback(name)`).
- Query cancellation (attention signal) and connection-pool reset.

### SQL dialect

The SQL accepted is RooDB's own (MySQL dialect), exactly as on the main
port; see [SQL.md](SQL.md). T-SQL is not translated. Only the statements
drivers issue by themselves are understood in addition:

- `BEGIN TRAN`, `COMMIT TRAN`, `ROLLBACK TRAN`, nested as in T-SQL (only
  the outermost `COMMIT` commits), `IF @@TRANCOUNT > 0 ...`,
  `SET IMPLICIT_TRANSACTIONS ON|OFF`; `SAVE TRAN name` and `ROLLBACK TRAN
  name` (see [SQL.md](SQL.md#tds-driver-shims))
- connect-time session options such as `SET ANSI_NULLS ON`,
  `SET QUOTED_IDENTIFIER ON`, `SET NOCOUNT ON`, which are accepted without
  effect (double quotes still delimit strings, as in MySQL)
- probes: `@@SPID`, `@@TRANCOUNT`, `@@VERSION`, `DB_NAME()`,
  `SUSER_SNAME()`, `SERVERPROPERTY('...')`
- `USE [name]`, with T-SQL's bracket quoting (as .NET's
  `SqlConnection.ChangeDatabase` sends it); brackets are not understood
  anywhere else

### Limitations

- Savepoint names held in variables (`SAVE TRAN @name`) are refused.
- No MARS (multiple active result sets), bulk load, or table-valued,
  XML and `sql_variant` parameters.
- No SQL Server catalog views (`sys.*`), so tools that browse the catalog,
  such as the SSMS object explorer, will not work.
- Cancellation takes effect between result rows, and ends a `SLEEP` or a
  wait for a lock at once; a statement that works for a long time before returning its first
  row otherwise finishes that work first.
- Tested with the `tiberius` client on both transports, and in CI with
  Microsoft ODBC Driver 18 for SQL Server through `sqlcmd` (connect,
  batches, DDL, DML, transactions) on both transports. Microsoft's JDBC
  driver (13.6) and .NET `Microsoft.Data.SqlClient` (7.1) have been checked
  by hand, not in CI, on both transports: statements and update counts,
  typed and prepared parameters, result types, several result sets,
  transactions, errors, pooled connection reset, and (.NET)
  `ChangeDatabase`.

### Type mapping

| RooDB type | Sent as |
|------------|---------|
| BOOLEAN, BIT(1) | bit |
| TINYINT, SMALLINT | smallint |
| INT / BIGINT | int / bigint |
| BIGINT UNSIGNED | decimal(20,0) |
| FLOAT / DOUBLE | real / float |
| VARCHAR(n ≤ 4000) | nvarchar(4000) |
| longer VARCHAR, TEXT, JSON | nvarchar(max) |
| BLOB, GEOMETRY | varbinary(max) |
| BIT(n) | binary(8) |
| TIMESTAMP / DATETIME | datetime2(3) |
| DECIMAL(p ≤ 38, s) | decimal(p,s) |

Column types of expressions are settled from the first row, so a computed
column may be reported with the type of its values rather than the type
listed here.

## Data Directory Layout

```
data/
├── *.sst              # LSM table files (per-file format version in footer)
├── MANIFEST           # Unified format_version, per-file version, live tables by level, forgotten ranges
├── LOCK               # Held while a server or offline migration has the directory open
├── NODE_ID            # This node's ID in its cluster
└── raft/
    ├── log-*.seg      # The Raft log (the write-ahead log), in fixed-size segments
    └── spare.seg      # A prepared segment waiting to be used
```

**Important:** Back up the entire data directory as a unit. `MANIFEST` records the unified on-disk `format_version` (mirrored in storage under `m:schema_version`) and lists which table files are live; the server refuses to start if `MANIFEST` is missing while table files are present, or if a file it lists is missing or damaged. The log in `raft/` holds every commit that has not yet been flushed into a table file.

## Upgrading

RooDB versions the entire data directory with a single format number (`DATA_FORMAT_VERSION`, currently `1`), recorded as `format_version` in `MANIFEST` and mirrored in storage under `m:schema_version`. Individual file headers (`MANIFEST`, `*.sst`, and `raft/log-*.seg`) also retain their own per-file layout versions as integrity guards. Upgrading to a newer RooDB release never requires a dump and reload.

### How Format Versioning Works

When `roodb` or `roodb_init` opens a data directory, it inspects `MANIFEST` (and `raft/log-*.seg` headers when opening the Raft log) **read-only** before creating `LOCK` or modifying any file:

| Stored format vs. binary | `roodb` (default) | `roodb --no-migrate` | `roodb_init` | `roodb_init --migrate` |
|--------------------------|-------------------|----------------------|--------------|------------------------|
| Equal | Runs normally | Runs normally | Idempotent exit `0` | Idempotent exit `0` |
| Older | Migrates sequentially `N -> N + 1` at startup, logging each step at `info` level, then starts | Refuses (exit `5`), directory untouched | Refuses (exit `3`), directory untouched | Migrates sequentially `N -> N + 1` offline (exit `0`), does not start server |
| Newer | Refuses (exit `5`), directory untouched | Refuses (exit `5`), directory untouched | Refuses (exit `3`), directory untouched | Refuses (exit `3`), directory untouched |
| Empty / uninitialized | Refuses (exit `3`, not initialized) | Refuses (exit `3`, not initialized) | Initializes new DB (requires root password) | Refuses (exit `3`, not initialized), directory untouched |

No error message ever instructs an operator to delete a data directory.

### Single-Node Upgrade

**Automatic migration at startup (default):** stop the old server cleanly, back up the data directory, replace the binaries, and start the new `roodb` (use `--log-level info` to see each migration step logged):

```bash
# 1. Stop cleanly and take a consistent backup
pkill -TERM roodb
cp -r ./data ./backup/data-pre-upgrade

# 2. Start the new binary (migrates automatically if format_version changed)
./roodb --data-dir ./data --log-level info
```

**Guarded / offline migration (recommended for production):** set `no_migrate = true` in `roodb.toml` (or pass `--no-migrate` / `ROODB_NO_MIGRATE=true`) so an upgraded binary never mutates a data directory until you explicitly migrate it after taking a backup:

```bash
# 1. Stop cleanly and back up
pkill -TERM roodb
cp -r ./data ./backup/data-pre-upgrade

# 2. Migrate offline without starting the server (no ROODB_ROOT_PASSWORD required)
./roodb_init --data-dir ./data --migrate

# 3. Start the upgraded server (still protected by --no-migrate)
./roodb --data-dir ./data --no-migrate
```

**Containers:** run `roodb_init --data-dir /data --migrate` as a pre-upgrade job (or let `roodb` migrate automatically on startup):

```bash
docker run --rm -v ./data:/data roodb roodb_init --data-dir /data --migrate
```

### Multi-Node Cluster Upgrade

Raft seed and snapshot installation validate that `m:schema_version` matches the receiving node's `DATA_FORMAT_VERSION`, preventing mixed-format snapshots from corrupting a cluster. When upgrading across a release that bumps `DATA_FORMAT_VERSION`:

1. Take a backup of the cluster (at least one stopped member's full data directory).
2. Stop the cluster members cleanly (`SIGTERM`), upgrade the `roodb` and `roodb_init` binaries on every node, and migrate each node (either via `roodb_init --migrate` offline or automatically on startup).
3. Start all nodes back up and verify cluster health with `SHOW CLUSTER MEMBERS`.

For releases that keep the same `DATA_FORMAT_VERSION`, nodes can be upgraded one at a time (secondaries first, then primary) with no migration step required.

### Crash Safety and Recovery

Each migration step `N -> N + 1` is designed so a crash or power failure at any point leaves either the old format or the new format whole on disk, never a mixture:

1. **Pre-migration Raft log replay:** while holding `LOCK`, any committed Raft log entries not yet flushed to table files are replayed using format `N`'s log reader and flushed into SSTables before any format transform runs.
2. **Write beside old files:** new SSTables are allocated fresh sequence numbers and written and fsynced beside the existing `.sst` files (old files are never overwritten in place). If the step changes the Raft log format, a checkpointed new-format log directory is staged in `raft.next/`.
3. **Single atomic commit:** `MANIFEST` is replaced atomically (`MANIFEST.tmp` → fsync → `rename` → directory fsync) with the new `format_version` and table list.
4. **Post-switch cleanup:** retired `.sst` files and any `raft.old/` directory are removed only after `MANIFEST` is durable.

If the process stops before the `MANIFEST` rename, restarting cleans up unreferenced new files and re-runs step `N -> N + 1`. If it stops after the `MANIFEST` rename, restarting finishes any pending `raft.next/` swap and leftover cleanup and continues from `N + 1`.

### Downgrades and Newer-Format Refusal

RooDB does not downgrade a migrated data directory in place. If you start an older binary against a directory already written or migrated by a newer `DATA_FORMAT_VERSION`, both `roodb` (exit `5`) and `roodb_init` (exit `3`) fail immediately before acquiring `LOCK` or modifying any file, reporting both the stored version and the version the binary supports. To roll back to an older RooDB release after a format bump, restore the backup taken before upgrading.

## Deployment Modes

### Single Node

Single-node deployment is production-ready and fully supported via CLI:

```bash
./roodb --port 3307 --data-dir ./data --cert-path ./certs/server.crt --key-path ./certs/server.key
```

The server automatically bootstraps as a single-node Raft cluster, electing itself as leader. All reads and writes are processed locally.

**Use single-node when:**
- Development and testing
- Small deployments where HA is not required
- Simplicity is preferred over fault tolerance

### Multi-Node Cluster

A cluster is a first node, started as above, and further nodes that join it.
A joining node starts with an **empty data directory** (no `roodb_init`) and
the address of the Raft port of any member:

```bash
# first node: initialised with roodb_init, then started as a single node
./roodb --bind 10.0.0.1 --port 3307 --data-dir ./data ...

# second and third node, each on its own machine and empty data directory
./roodb --bind 10.0.0.2 --port 3307 --data-dir ./data --join 10.0.0.1:4307 ...
./roodb --bind 10.0.0.3 --port 3307 --data-dir ./data --join 10.0.0.1:4307 ...
```

The cluster gives the new node its node ID (kept in `NODE_ID` in the data
directory), sends it the data, and makes it a voting member once it has
caught up. From then on the node knows its cluster: on a restart it needs
no `--join`, and the option is ignored if given.

**Requirements:**
- 3 nodes tolerate the loss of 1; 5 tolerate 2.
- Every node needs a certificate signed by the same CA, and that CA's
  certificate (`--raft-ca-cert-path`): nodes authenticate each other with
  mutual TLS.
- Every node must be able to reach every other node's Raft port
  (`--raft-port`, by default the client port + 1000) at the address the node
  advertises: its `--bind` address, or `--advertise-host` when it binds to
  `0.0.0.0` or sits behind another name. A node that would advertise
  `0.0.0.0` is not allowed to join, and a first node that does is told to be
  restarted with `--advertise-host` before it admits anyone. Any member
  (whether alone or in a multi-node cluster) can change its advertised host
  or Raft port by restarting with the new `--advertise-host` or `--raft-port`:
  it updates its recorded address with the cluster automatically before
  serving (refusing unspecified addresses or addresses already owned by
  another member).

**Primary and secondaries:**
- The node that leads the cluster is the **primary**: it takes all writes.
  The others are **secondaries**: they apply what the primary commits and
  answer reads from their own state, which can be slightly behind. A
  secondary refuses anything that writes or locks with error 1290, the
  error of a read-only MySQL server. (A `SERIALIZABLE` transaction there
  takes no locks: it reads one snapshot, as `REPEATABLE READ` does.) This is the single-primary model of
  MySQL Group Replication; point writers at the primary.
- When the primary fails or is cut off, the remaining nodes elect a new one
  (150-300 ms election timeout, 50 ms heartbeat), provided a majority of the
  nodes is still up. Nothing that was acknowledged is lost. Transactions
  that were open on the old primary are rolled back.
- A node that was down restarts on its data directory with no special
  options, follows the current primary and catches up.
- A node that has been away for longer than the log reaches back, or that
  joins late, is sent a copy of the data instead: read from the sender's
  table files a piece at a time while the sender goes on working, and
  switched to on the receiver in one step once it has all arrived.

**Operating a cluster:**

```sql
-- on any node: who is in the cluster, and which node is the primary
SHOW CLUSTER MEMBERS;
-- Node_id  Address         Role
-- 1        10.0.0.1:4307   PRIMARY
-- 2        10.0.0.2:4307   SECONDARY
-- 3        10.0.0.3:4307   SECONDARY

-- on the primary, with SUPER: take node 3 out of the cluster
ALTER CLUSTER REMOVE NODE 3;

-- on the primary, with SUPER: make node 2 the primary (before maintenance on
-- this node, say)
ALTER CLUSTER SET PRIMARY 2;
```

`ALTER CLUSTER SET PRIMARY` returns when the named node is the primary (it
accepts writes a moment later, once it has taken the role up: until then a
write gets error 1290, as on any secondary). The
role is handed over by asking that node to stand for election; if the request
reaches it late, another node may be elected instead. The statement then
fails and names the node that leads now: repeat it on that node.

A node that has lost its data directory must be removed (`ALTER CLUSTER
REMOVE NODE`) before a new node may join at its address: the cluster will not
hand the old node's place to a node that has none of what the old one had.

A removed node is told, and stops; one that was down at the time finds out
when it is started, and refuses to run. Its data directory is of no further use
to the cluster: to bring the machine back, empty the directory and start
the node with `--join` again (it gets a new node ID). Remove a failed node
that is not coming back, so that it no longer counts towards the majority
the cluster needs.

## Windows

RooDB for Windows is an x64 MSI installer, `roodb-<version>-x64.msi` (Windows 10 / Server 2016 or later, 64-bit). It installs the programs and a Windows service, and prepares a place for the database; it never creates a database, a password or a certificate. You do that, once, after installing.

### What the installer does

| Item | Where | On upgrade | On uninstall |
|------|-------|------------|--------------|
| `roodb.exe`, `roodb_init.exe`, `LICENSE.txt` | `%ProgramFiles%\RooDB`, added to the system `PATH` | replaced | removed |
| Service `RooDB` | runs `roodb.exe --service --config "%ProgramData%\RooDB\roodb.toml"` as `NT SERVICE\RooDB` | stopped, replaced; the start type you set is kept, and an automatically started service is started again | stopped and removed |
| Configuration `roodb.toml` | `%ProgramData%\RooDB` | kept as you left it | **kept** |
| Database, certificates, logs | `%ProgramData%\RooDB\data`, `certs`, `logs` | kept | **kept** |

The service is installed **stopped**, set to start **manually**: nothing runs until you have initialised the database and started it. It runs as a virtual account with no rights beyond its own directories; it is restarted automatically if it crashes, but not after a start that fails (that needs you to fix something first). `%ProgramData%\RooDB` and everything created in it is accessible to SYSTEM, Administrators and the service only (the service can only read `certs`).

Because any user may create folders in `%ProgramData%`, someone without administrator rights could make `%ProgramData%\RooDB` before RooDB is first installed, as a folder holding a configuration, certificates or a database of their own, or as a junction to a folder of their choosing. So:

- the installer refuses to install (the msiexec log says why) if `%ProgramData%\RooDB` already exists and is a link or junction, is not owned by SYSTEM, Administrators or TrustedInstaller, or lets anyone else write to it. A folder an earlier installation made passes, so upgrades and reinstalls are not affected;
- the service refuses to start (exit code 8) unless the folder holding its configuration is a real folder owned by SYSTEM, Administrators or TrustedInstaller that nobody but those and the service may write to, and the configuration file is a real file nobody else may write.

If you made the folder yourself, check what is in it, then make Administrators its owner (`icacls "%ProgramData%\RooDB" /setowner *S-1-5-32-544`) and remove any write access for other users.

The installer adds **no firewall rule**, and the configuration it writes listens on `127.0.0.1` only. The package contains no password, key or certificate.

### Install

Double-click the MSI, or unattended, from an elevated prompt:

```powershell
msiexec /i roodb-0.8.0-x64.msi /qn /l*v install.log
```

Before installing, check the file against the published checksum:

```powershell
(Get-FileHash .\roodb-0.8.0-x64.msi -Algorithm SHA256).Hash   # compare with roodb-0.8.0-x64.msi.sha256
```

Releases are currently **not code-signed**; Windows SmartScreen may warn about an unknown publisher. Verify the checksum instead.

### Initialise (once)

From an elevated PowerShell (Administrator), so that the files are made inside the protected directory:

```powershell
$env:ROODB_ROOT_PASSWORD = 'choose-a-strong-password'
roodb_init --config "$env:ProgramData\RooDB\roodb.toml" --generate-tls
Remove-Item Env:\ROODB_ROOT_PASSWORD
```

This creates the database in `data` and a CA certificate, server certificate and key in `certs` (see TLS Requirements). To use your own certificates instead, put them at the paths named in `roodb.toml` (`certs\server.crt`, `server.key`, `ca.crt`) and leave out `--generate-tls`. Running `roodb_init` again does nothing to an initialised database or to existing certificates.

### Start, stop, status

```powershell
Start-Service RooDB          # or: sc.exe start RooDB
Stop-Service RooDB           # stops in order: no committed data is lost
Get-Service RooDB
sc.exe queryex RooDB         # state, and the exit code after a failure
Set-Service RooDB -StartupType Automatic    # start with Windows
```

The service reports *Running* only once it accepts clients, and *Stopped* only once the database is closed. At system shutdown it is stopped the same way.

Connect from this machine:

```powershell
mysql -h 127.0.0.1 -P 3307 -u root -p --ssl-mode=VERIFY_CA --ssl-ca="$env:ProgramData\RooDB\certs\ca.crt"
```

### Configure

Edit `%ProgramData%\RooDB\roodb.toml` as an Administrator (the keys are in Config File), then restart the service. Relative paths in it are relative to `%ProgramData%\RooDB`.

**Remote clients.** By default only this machine can connect. To accept others:

1. set `bind = "0.0.0.0"` (or one of the machine's addresses) in `roodb.toml`;
2. make the certificate valid for the name clients use: with generated certificates, delete the three files in `certs` and run `roodb_init --config ... --generate-tls --tls-san db.example.com` again (clients then need the new `ca.crt`);
3. allow the port through the firewall yourself, for example `New-NetFirewallRule -DisplayName RooDB -Direction Inbound -Protocol TCP -LocalPort 3307 -Action Allow`;
4. restart the service.

### Logs and failures

The service logs to `%ProgramData%\RooDB\logs\roodb.<date>.log`, one file per day (UTC), keeping 14 (`log_keep_days`); `log_level` sets the detail.

If the service does not start, `sc.exe queryex RooDB` shows `SERVICE_EXIT_CODE` (see Stopping and Exit Codes: 3 means not initialised, 4 a certificate problem, 6 a port in use, 2 a configuration problem, and 8, for the service only, that `roodb.toml` or its folder could have been written by someone other than an administrator: see above), and the System event log has an entry from the Service Control Manager. The reason is in the log file, except when `roodb.toml` itself cannot be read or parsed: then run the server in a console to see the message,

```powershell
roodb --config "$env:ProgramData\RooDB\roodb.toml"
```

and stop it with Ctrl-C.

### Upgrade

Back up `%ProgramData%\RooDB\data` before upgrading (see [Backup and Recovery](#backup-and-recovery) and [Upgrading](#upgrading)), then install the newer MSI as above. The service is stopped, the programs replaced, and the service started again if it starts automatically; the configuration, database, certificates and logs are kept. When the upgraded service starts on an older on-disk format, it migrates the data directory automatically unless `no_migrate = true` is set in `roodb.toml` — in which case run an offline migration from an elevated PowerShell before starting the service:

```powershell
roodb_init --config "$env:ProgramData\RooDB\roodb.toml" --migrate
Start-Service RooDB
```

Installing an older MSI over a newer one is refused: uninstall first (your data stays), and note that an older binary will refuse a data directory migrated to a newer format version without modifying it.

### Uninstall

From Settings → Apps, or `msiexec /x roodb-0.8.0-x64.msi /qn`. This stops and removes the service, the programs and the `PATH` entry. **Your configuration, database, certificates and logs in `%ProgramData%\RooDB` are kept**, so that installing again picks them up as they were. To remove them too, after uninstalling, from an elevated prompt:

```powershell
Remove-Item -Recurse -Force "$env:ProgramData\RooDB"   # deletes the database
```

## First-Time Initialization

Database initialization is handled by the separate `roodb_init` binary. The server (`roodb`) requires an initialized database and will exit with an error if the database has not been initialized.

### roodb_init Usage

```
roodb_init [--config FILE] [--data-dir PATH] [--generate-tls [--tls-san NAME]...] [--migrate]
```

| Argument | Environment | Default | Description |
|----------|-------------|---------|-------------|
| `--data-dir` | `ROODB_DATA_DIR` | ./data | Data directory path |
| `--io-backend` | `ROODB_IO_BACKEND` | auto | File I/O backend |
| `--config` | `ROODB_CONFIG` | (none) | Config file shared with `roodb` (see Config File) |
| `--generate-tls` | | off | Also write the TLS files at the configured `--cert-path`, `--key-path` and `--raft-ca-cert-path`, unless they exist (see TLS Requirements) |
| `--tls-san` | | (none) | A further host name or address for the generated server certificate |
| `--migrate` | | off | Migrate an existing data directory to the current on-disk format offline without starting `roodb` (conflicts with `--generate-tls`; does not require `ROODB_ROOT_PASSWORD`; idempotent if already current; refuses uninitialized or newer-format directories untouched) |

**Exit codes:**
- `0` - Success (initialized, already initialized, or migrated — idempotent)
- `2` - No password configured (initialization mode only)
- `3` - Storage or migration error (including uninitialized directory with `--migrate`, or newer/unmigrated format)
- `4` - Configuration error (the config file cannot be read, or has an unknown key or a bad value)
- `5` - TLS files could not be generated (some exist and some do not, a bad `--tls-san`, or a file cannot be written)

### Password Configuration

Set the root password via environment variable:

| Variable | Description |
|----------|-------------|
| `ROODB_ROOT_PASSWORD` | Set root password directly |
| `ROODB_ROOT_PASSWORD_FILE` | Read password from file (Docker secrets) |

Priority: `ROODB_ROOT_PASSWORD` takes precedence over `ROODB_ROOT_PASSWORD_FILE`.

### Examples

**Bare metal:**
```bash
ROODB_ROOT_PASSWORD=mysecretpassword ./roodb_init --data-dir ./data --generate-tls
./roodb --port 3307 --data-dir ./data --cert-path ./certs/server.crt --key-path ./certs/server.key --raft-ca-cert-path ./certs/ca.crt
```

**Container deployment:**
```bash
# Initialize (run once or as idempotent entrypoint)
docker run -e ROODB_ROOT_PASSWORD=mysecretpassword -v ./data:/data roodb roodb_init --data-dir /data

# Start server
docker run -v ./data:/data roodb roodb --port 3307 --data-dir /data --cert-path /certs/server.crt --key-path /certs/server.key
```

**Docker secrets:**
```bash
docker run -e ROODB_ROOT_PASSWORD_FILE=/run/secrets/db_password \
    -v /path/to/secrets:/run/secrets:ro \
    -v ./data:/data roodb roodb_init --data-dir /data
```

### What Gets Initialized

When `roodb_init` runs on an empty data directory:

1. Creates root user (`root@%`) with the configured password
2. Grants `ALL PRIVILEGES ON *.*` with `GRANT OPTION` (including all dynamic administrative privileges) to root
3. Writes the unified on-disk format version (`DATA_FORMAT_VERSION`) in `MANIFEST` (`format_version`) and storage (`m:schema_version`)

Running plain `roodb_init` (without `--migrate`) on an already-initialized current-format directory exits `0` without changes; on an older or newer format directory it exits `3` without modifying the directory.

System tables (`mysql.tables`, `mysql.users`, etc.) are created by the catalog at server startup, not by initialization.

No databases are created. A new server has `mysql` (the system tables) and `information_schema`; create the ones you need (`CREATE DATABASE app`) before clients log in to them: a login that names a database that does not exist is refused (error 1049).

## User Management

Accounts and roles follow MySQL 8.0 semantics and are stored in Raft-replicated
system tables (`mysql.users`, `mysql.grants`, `mysql.roles`, `mysql.role_grants`).
Changes commit implicitly (before and after) and take effect immediately across
all open connections on the primary and secondaries without reconnecting.

All accounts use `mysql_native_password` authentication over mandatory TLS
(unknown plugins are refused with error 1524). Login failures (unknown user,
wrong password, locked account, expired password) uniformly return error 1045
(SQL Server 18456 on TDS) to prevent account enumeration.

### Creating, Modifying, Renaming, and Removing Users

```sql
CREATE USER [IF NOT EXISTS] 'username'@'host'
    [IDENTIFIED [WITH mysql_native_password] BY 'password']
    [ACCOUNT {LOCK | UNLOCK}]
    [PASSWORD EXPIRE [NEVER | DEFAULT]];

ALTER USER [IF EXISTS] 'username'@'host'
    [IDENTIFIED [WITH mysql_native_password] BY 'new_password']
    [ACCOUNT {LOCK | UNLOCK}]
    [PASSWORD EXPIRE [NEVER | DEFAULT]];

SET PASSWORD [FOR 'username'@'host'] = 'new_password';

RENAME USER 'old_user'@'host' TO 'new_user'@'host';

DROP USER [IF EXISTS] 'username'@'host';
```

Host patterns are matched using MySQL specificity ranking (exact match >
`localhost` > longest literal prefix with `%`/`_` wildcards > `%`):

- `%` — matches any host (default when `@host` is omitted)
- `localhost` — local loopback connections
- `192.168.%` — wildcard prefix matching
- `192.168.1.100` — exact IP

Examples:
```sql
-- User accessible from any host
CREATE USER 'app_user'@'%' IDENTIFIED BY 'app_password';

-- Local connections only
CREATE USER 'local_admin'@'localhost' IDENTIFIED BY 'admin_pass';

-- Lock or expire an account; reset with ALTER USER or SET PASSWORD
ALTER USER 'app_user'@'%' ACCOUNT LOCK;
ALTER USER 'app_user'@'%' ACCOUNT UNLOCK;
ALTER USER 'app_user'@'%' PASSWORD EXPIRE;
SET PASSWORD FOR 'app_user'@'%' = 'rotated_password';

-- Rename transfers the account's grants and role memberships
RENAME USER 'app_user'@'%' TO 'svc_app'@'%';

DROP USER IF EXISTS 'svc_app'@'%';
```

Session identity functions `USER()`, `CURRENT_USER()`, and `CURRENT_ROLE()`
report the authenticated client identity, matched account, and active roles.
MySQL clients may also re-authenticate on an existing connection via
`COM_CHANGE_USER`.

### Roles

Roles are accounts (`'role_name'@'host'`, defaulting to `'%'`) that can be
granted privileges and assigned to users or other roles (transitive role graphs
are resolved safely even in the presence of cycles):

```sql
CREATE ROLE [IF NOT EXISTS] 'app_read', 'app_write';
GRANT SELECT ON mydb.* TO 'app_read';
GRANT INSERT, UPDATE, DELETE ON mydb.* TO 'app_write';
GRANT 'app_read' TO 'app_write';

-- Assign roles to users (optional WITH ADMIN OPTION allows delegation)
GRANT 'app_write' TO 'alice'@'%' WITH ADMIN OPTION;

-- Activate roles by default on login (default: NONE)
SET DEFAULT ROLE 'app_write' TO 'alice'@'%';
SET DEFAULT ROLE ALL TO 'alice'@'%';

-- Activate or deactivate roles within a session
SET ROLE 'app_write';
SET ROLE ALL;
SET ROLE ALL EXCEPT 'app_read';
SET ROLE DEFAULT;
SET ROLE NONE;

-- Globally activate all granted roles on login (default: OFF; requires SUPER or SYSTEM_VARIABLES_ADMIN)
SET GLOBAL activate_all_roles_on_login = ON;

REVOKE 'app_write' FROM 'alice'@'%';
DROP ROLE [IF EXISTS] 'app_read', 'app_write';
```

## Privilege System

RooDB enforces privileges at every statement entry point (before acquiring
metadata locks, so unauthorized requests never block active transactions) with
no hardcoded `root` bypasses: `root@%` holds `ALL PRIVILEGES` with `GRANT OPTION`
and all administrative privileges created by `roodb_init`. Direct writes
(`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `LOAD DATA`) to built-in `mysql.*`
system tables are refused with error 3554 even for `SUPER` accounts.

### Privilege Levels

| Level | Syntax | Description |
|-------|--------|-------------|
| Global | `*.*` | All databases, tables, and routines; administrative privileges |
| Database | `db_name.*` | All objects in `db_name` (evaluated independently of session DB) |
| Table | `db_name.table_name` | Specific table or view |
| Routine | `PROCEDURE db.name` / `FUNCTION db.name` | Specific stored procedure or function (`EXECUTE`, `ALTER ROUTINE`, `GRANT OPTION`) |

### Privilege Types

- **Object privileges:** `ALL [PRIVILEGES]`, `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`, `ALTER`, `INDEX`, `CREATE VIEW`, `SHOW VIEW`, `CREATE ROUTINE`, `ALTER ROUTINE`, `EXECUTE`, `TRIGGER`, `CREATE TEMPORARY TABLES`, `LOCK TABLES`, `GRANT OPTION`
- **Global / administrative privileges:** `CREATE USER`, `SHOW DATABASES`, `PROCESS`, `RELOAD`, `FILE`, `SUPER`, and all 21 MySQL 8.0 dynamic privileges (`BACKUP_ADMIN`, `BINLOG_ADMIN`, `CONNECTION_ADMIN`, `ENCRYPTION_KEY_ADMIN`, `FLUSH_OPTIMIZER_COSTS`, `FLUSH_STATUS`, `FLUSH_TABLES`, `FLUSH_USER_RESOURCES`, `GROUP_REPLICATION_ADMIN`, `PERSIST_RO_VARIABLES_ADMIN`, `REPLICATION_SLAVE_ADMIN`, `RESOURCE_GROUP_ADMIN`, `RESOURCE_GROUP_USER`, `ROLE_ADMIN`, `SERVICE_CONNECTION_ADMIN`, `SESSION_VARIABLES_ADMIN`, `SET_USER_ID`, `SHOW_ROUTINE`, `SYSTEM_USER`, `SYSTEM_VARIABLES_ADMIN`, `XA_RECOVER_ADMIN`)

Key enforcement rules:
- **Locking reads** (`SELECT ... FOR UPDATE` / `FOR SHARE`) require `SELECT` plus at least one of `UPDATE`, `DELETE`, or `LOCK TABLES`.
- **`LOCK TABLES`** requires database-level `LOCK TABLES` (1044) and table-level `SELECT` (1142).
- **`LOAD DATA INFILE`** requires global `FILE` plus `INSERT` (and `DELETE` for `REPLACE`).
- **`KILL`** allows killing connections owned by the caller's `user@host` account; killing others requires `CONNECTION_ADMIN` or `SUPER`.
- **`SHOW [FULL] PROCESSLIST`** and `information_schema.PROCESSLIST` list the caller's connections unless `PROCESS` or `SUPER` is held.
- **`SHOW` and `INFORMATION_SCHEMA`** (`SCHEMATA`, `TABLES`, `COLUMNS`, `VIEWS`, `ROUTINES`, `TRIGGERS`, `STATISTICS`, `TABLE_CONSTRAINTS`, `KEY_COLUMN_USAGE`, `REFERENTIAL_CONSTRAINTS`, `CHECK_CONSTRAINTS`) filter results to objects the caller holds privileges on.
- **`DEFINER` / `INVOKER` security:** views, stored procedures, stored functions, and triggers record their `DEFINER` and `SQL SECURITY {DEFINER | INVOKER}` and evaluate rights accordingly (returning 1449 if a definer was dropped or 1356 if a view's definer/invoker lacks underlying table access). Specifying another account as `DEFINER` requires `SUPER` or `SET_USER_ID`.

### Granting, Revoking, and Inspecting Privileges

```sql
-- Full admin access
GRANT ALL PRIVILEGES ON *.* TO 'admin'@'%' WITH GRANT OPTION;

-- Read-only access to a database
GRANT SELECT ON mydb.* TO 'reader'@'%';

-- Application access to a specific table or stored procedure
GRANT SELECT, INSERT, UPDATE, DELETE ON mydb.orders TO 'app'@'%';
GRANT EXECUTE ON PROCEDURE mydb.process_order TO 'app'@'%';

-- Revoke specific or all privileges (takes effect immediately on live sessions)
REVOKE DELETE ON mydb.orders FROM 'app'@'%';
REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'app'@'%';

-- Inspect grants and supported privileges
SHOW GRANTS;
SHOW GRANTS FOR 'alice'@'%';
SHOW GRANTS FOR 'alice'@'%' USING 'app_write';
SHOW PRIVILEGES;

-- Reload in-memory ACL cache from storage (requires RELOAD or SUPER)
FLUSH PRIVILEGES;
```

## Security Recommendations

### TLS Certificates

1. Use CA-signed certificates in production
2. Rotate certificates before expiration
3. Store private keys with restricted permissions (600)
4. For clusters, each node must use a certificate signed by the shared CA
5. Protect the CA private key carefully; it can authorize new cluster members

### Network Security

1. **Firewall rules:** Restrict client port (3307) to application servers
2. **Raft port:** Restrict RPC port (4307) to cluster members only
3. **No plaintext:** RooDB enforces TLS; there is no way to disable it

### Principle of Least Privilege

1. Create separate users for each application
2. Grant only necessary privileges
3. Use database-level grants instead of global (`*.*`) when possible
4. Avoid granting `GRANT OPTION` unless necessary

### Password Management

1. Use strong passwords (12+ characters, mixed case, numbers, symbols)
2. Use `ROODB_ROOT_PASSWORD_FILE` with Docker secrets for container deployments
3. Rotate passwords periodically via `ALTER USER`

## Monitoring

### Health Checks

MySQL clients can use `COM_PING` for health checks. The server responds with OK if operational.

```bash
mysqladmin -h 127.0.0.1 -P 3307 -u root -p ping
```

### System Variables and Status Counters

Query system variables and live status counters (reset session counters with `FLUSH STATUS`):

```sql
SELECT @@version;                    -- 8.0.0-RooDB
SELECT @@max_allowed_packet;         -- 16777216
SELECT @@transaction_isolation;      -- REPEATABLE-READ
SELECT @@autocommit;                 -- 1
SHOW STATUS LIKE 'Roodb_%';          -- lock, storage, Raft, and WAL counters
SHOW STATUS LIKE 'Roodb_raft_%';     -- consensus, replication, apply, snapshot counters
SHOW STATUS LIKE 'Roodb_wal_%';      -- WAL queue, group commit, latency, recovery counters
SHOW SESSION STATUS LIKE 'Sort_%';   -- per-session sort counters (plus Questions)
```

### System Tables

Query system tables for metadata (read-only, managed by SQL commands):

| Table | Contents |
|-------|----------|
| `mysql.tables` | Table definitions: one encoded record per table (columns, constraints, indexes). Read them with `DESCRIBE`, `SHOW CREATE TABLE`, `SHOW INDEX` |
| `mysql.databases` | Databases |
| `mysql.views` | View definitions |
| `mysql.procedures` | Stored procedures and functions |
| `mysql.triggers` | Trigger definitions |
| `mysql.events` | Scheduled event definitions |
| `mysql.tablespaces` | Tablespace definitions |
| `mysql.table_statistics` | Optimizer statistics |
| `mysql.users` | User accounts |
| `mysql.grants` | Privileges |
| `mysql.roles` | Role definitions |
| `mysql.role_grants` | Role-to-user assignments |

**Lock monitoring:** `SHOW STATUS LIKE 'Innodb_row_lock_current_waits'` reports how many statements are waiting for a row lock right now; `Roodb_row_locks` and `Roodb_gap_locks` report how many locks are held. `innodb_lock_wait_timeout` (seconds, default 50) bounds a wait; set it per session, or with `SET GLOBAL` for sessions that connect afterwards. A schema change (`ALTER TABLE`, `DROP TABLE`, ...) waits for every transaction that has used its table, and holds back statements that come to the table after it: a transaction left open keeps a schema change, and then everyone behind it, waiting. `Roodb_metadata_lock_waits` reports how many statements wait for such a lock, `Roodb_metadata_locks` how many are held around a schema change (the ordinary lock of a statement on a table nobody is changing is not counted). `lock_wait_timeout` (seconds, default a year) bounds that wait, set the same two ways.

**History monitoring:** a statement reads the database as it was when it began, and a `REPEATABLE READ` transaction (the default level) as it was at its first read, so storage keeps the old versions of rows for as long as the oldest running statement or open transaction may read them. `Roodb_snapshots` reports how many snapshots are open, `Roodb_history_length` how many commits' worth of history the oldest of them holds back (0 when none is open); a long-running statement, or a transaction left open after it has read (an idle `BEGIN` session, or one with autocommit off), makes it grow, and the history is reclaimed by flushes and compactions once it ends. Deleted rows leave tombstones until compaction can drop them; `Roodb_tombstones` counts those in tables, and `Roodb_tombstone_compactions` the compactions run because a table was mostly tombstones. A session that holds others up can be ended with `KILL id`, which rolls back its transaction and releases its locks (`id` from `SHOW PROCESSLIST`, which lists every connection with what it runs and waits for, e.g. `Waiting for table metadata lock`; or from that session's `CONNECTION_ID()` or `@@SPID` over TDS).

**Session counters:** `SHOW STATUS` also reports per-session `Questions` (client statements executed, excluding inner statements inside stored routines/triggers), `Sort_scan`, `Sort_rows`, `Sort_range`, `Sort_merge_passes`, and global `Threads_connected`. `FLUSH STATUS` resets the current session's `Questions` and `Sort_*` counters.

**Raft and WAL monitoring:** `SHOW STATUS LIKE 'Roodb_raft_%'` and
`SHOW STATUS LIKE 'Roodb_wal_%'` (also visible in
`performance_schema.global_status`) expose per-stage consensus and WAL
telemetry: log positions (`Roodb_raft_proposed_index`, `committed_index`,
`applied_index`, `checkpoint_index`, `purged_index`), uncheckpointed and
retained bytes, pending proposal bytes, replication RPC counts/bytes/in-flight
bytes/retries/timeouts/RTT, state-machine apply validation and storage times,
snapshot transfer counters and stalls, leadership transitions, WAL queue and
cache depth, group-commit batch maxes and wait times, write/fsync latency
totals and peaks, and startup recovery stats.

## Backup and Recovery

### Backup Strategy

RooDB uses filesystem-level backups. The data directory contains all state:

```bash
# Stop the server: SIGTERM shuts it down in order (see Stopping and Exit Codes)
pkill -TERM roodb

# Copy entire data directory
cp -r ./data ./backup/data-$(date +%Y%m%d)

# Restart server on the same directory
./roodb
```

Copy the directory only while the server is stopped. A copy taken from a
running server is not a consistent backup: table files, `MANIFEST` and the log
change independently while it runs.

**Critical files** (see the data directory layout above):
- `MANIFEST` - which table files are live; must match the `*.sst` files
- `*.sst` - flushed data
- `raft/` - the log: every commit not yet flushed into a table file, plus the Raft vote and log position

### Restart and crash recovery

The server restarts on an existing data directory without `roodb_init`. After
a clean stop, a crash or `kill -9`, it replays the part of the log that had
not yet been flushed and then starts accepting connections; nothing that was
acknowledged to a client is lost (subject to the `--durability` mode for power
loss). A second server cannot open a directory that is in use: `LOCK` is held
while one is running.

### Single Node Recovery

1. Stop server (if running)
2. Remove or rename corrupted data directory
3. Restore data directory from backup
4. Start server

```bash
pkill roodb
mv ./data ./data.corrupted
cp -r ./backup/data-20240115 ./data
./roodb
```

### Cluster Failover

Raft handles node failures automatically:

**Leader failure:**
- Remaining nodes detect missing heartbeats (50ms interval)
- Election triggered after timeout (150-300ms)
- New leader elected if quorum exists
- Clients reconnect and retry to new leader

**Follower failure:**
- Cluster continues operating normally
- When follower rejoins, it catches up via Raft log replay
- No manual intervention required

**Quorum requirements:**
| Cluster Size | Quorum | Failures Tolerated |
|--------------|--------|-------------------|
| 3 nodes | 2 | 1 |
| 5 nodes | 3 | 2 |
| 7 nodes | 4 | 3 |

### Disaster Recovery

**Total cluster loss:**

1. Restore single node from most recent backup
2. Start as single-node cluster
3. Verify data integrity
4. (Optional) Rebuild multi-node cluster

```bash
# Restore from backup
cp -r ./backup/data-20240115 ./data

# Start single node
./roodb

# Verify data
mysql -h 127.0.0.1 -P 3307 -u root -p -e "SELECT COUNT(*) FROM mydb.mytable"
```

## Troubleshooting

### Connection Issues

| Error | Cause | Solution |
|-------|-------|----------|
| Connection refused | Server not running or wrong port | Check server process, verify port |
| SSL connection error | TLS required but client not using SSL | Add `--ssl-mode=REQUIRED` to mysql client |
| Access denied | Wrong username/password/host | Verify credentials and host pattern |

### Server Won't Start

| Error | Cause | Solution |
|-------|-------|----------|
| "ROODB_ROOT_PASSWORD required" | First boot without password env var | Set ROODB_ROOT_PASSWORD environment variable |
| "Failed to load certificate" | Missing or invalid TLS certificate | Generate certificate or check path |
| "Address already in use" | Port conflict | Check for other processes on port 3307 |

### Cluster Issues

| Symptom | Cause | Solution |
|---------|-------|----------|
| Error 1290 on a write | The statement was sent to a secondary | Send writes to the primary: `SHOW CLUSTER MEMBERS` on any node names it |
| Error 3101 on `COMMIT` | The primary changed while the transaction was open | Run the transaction again on the current primary |
| Every node refuses writes; `SHOW CLUSTER MEMBERS` shows no `PRIMARY` | Fewer than a majority of the members are up or can reach each other, so none can be elected | Bring nodes back or restore the network. If nodes are gone for good, the cluster cannot recover by itself: restore from a backup |
| A node started with `--join` waits and then fails with "could not join the cluster" | The member it was pointed at is unreachable, or the cluster has no primary to admit it | Check the address (the member's Raft port, not its client port), the firewall, and that the cluster has a primary |
| A node joins but never leaves `LEARNER`, or the others log that it is unreachable | The others cannot reach it at the address it advertises (shown by `SHOW CLUSTER MEMBERS`) | Start it with `--advertise-host` set to a name or address the other nodes can reach |
| Nodes log TLS errors about each other's certificates | The nodes' certificates are not all signed by the CA given with `--raft-ca-cert-path` | Issue every node's certificate from the same CA |
| The primary died right after nodes joined, and no node takes over | The joiners were still `LEARNER`: a node is given a vote only once it has received the data, and until then the cluster has no more voters than before | Wait for a joiner to show as `SECONDARY` before counting on it; here, restart the old primary |
| A node refuses to start: "this node has been removed from its cluster" | It was removed with `ALTER CLUSTER REMOVE NODE` | Empty its data directory and start it with `--join` |
| A node that was away for long takes a while to accept reads again | It is being sent a copy of the data, because the log no longer reaches back far enough | Wait; `SHOW CLUSTER MEMBERS` shows it as a member throughout |

### Data Issues

| Symptom | Cause | Solution |
|---------|-------|----------|
| Server refuses to start: format version is newer than supported by this build | A newer RooDB release wrote or migrated this data directory | Upgrade to a RooDB build that supports the reported format version (the data directory was left untouched) |
| Server refuses to start: format version is older and migration is disabled (`--no-migrate`) | `--no-migrate` / `no_migrate = true` prevented automatic migration | Back up the data directory, then run `roodb_init --migrate` or start `roodb` without `--no-migrate` |
| Server refuses to start: table file or `MANIFEST` missing or damaged | Files removed or corrupted outside the server | Restore the whole data directory from backup |
| Server refuses to start: data directory in use | Another server holds `LOCK` | Stop the other server |
| Slow queries | Pending compaction | Wait for background compaction |

## Connection Examples

### MySQL CLI

```bash
mysql -h 127.0.0.1 -P 3307 -u root -p --ssl-mode=REQUIRED
```

### mysql_async (Rust)

```rust
let opts: Opts = OptsBuilder::default()
    .ip_or_hostname("127.0.0.1")
    .tcp_port(3307)
    .user(Some("root"))
    .pass(Some("password"))
    .ssl_opts(SslOpts::default())
    .into();
```

### JDBC

```
jdbc:mysql://127.0.0.1:3307/mydb?user=root&password=secret&useSSL=true
```

### Python (mysql-connector)

```python
import mysql.connector

conn = mysql.connector.connect(
    host="127.0.0.1",
    port=3307,
    user="root",
    password="secret",
    ssl_disabled=False
)
```
