#!/usr/bin/env bash
#
# RooDB vs MySQL unified benchmark suite (OLTP + predicate/access-path)
#
# Usage: bench/run.sh [OPTIONS]
#   --suite=SUITE          all|oltp|predicates (default: all)
#   --workload=WORKLOAD    oltp_point_select|oltp_read_only|oltp_read_write|oltp_write_only|all (default: all)
#   --table-size=N         rows per OLTP table (default: 10000)
#   --predicate-rows=N     rows for predicate PK table (default: --table-size)
#   --tables=N             number of OLTP tables (default: 1)
#   --threads=N            concurrent sysbench threads (default: 1)
#   --duration=N           seconds per OLTP workload (default: 60)
#   --roodb-only           skip MySQL
#   --mysql-only           skip RooDB
#   --skip-build           skip cargo build
#   --output=FILE          custom JSON output path

set -euo pipefail

# ─── Constants ────────────────────────────────────────────────────────────────
MYSQL_PORT=3316
MYSQL_CONTAINER="roodb-bench-mysql"
MYSQL_IMAGE="mysql:8.0"
ROODB_PORT=3317
BENCH_PASSWORD="benchpass"
BENCH_DB="sbtest"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# ─── Defaults ─────────────────────────────────────────────────────────────────
SUITE="all"
WORKLOAD="all"
TABLE_SIZE=10000
PREDICATE_ROWS=""
TABLES=1
THREADS=1
DURATION=60
RUN_MYSQL=true
RUN_ROODB=true
SKIP_BUILD=false
OUTPUT_FILE=""

# ─── Parse args ───────────────────────────────────────────────────────────────
for arg in "$@"; do
    case "$arg" in
        --suite=*)          SUITE="${arg#*=}" ;;
        --workload=*)       WORKLOAD="${arg#*=}" ;;
        --table-size=*)     TABLE_SIZE="${arg#*=}" ;;
        --predicate-rows=*) PREDICATE_ROWS="${arg#*=}" ;;
        --tables=*)         TABLES="${arg#*=}" ;;
        --threads=*)        THREADS="${arg#*=}" ;;
        --duration=*)       DURATION="${arg#*=}" ;;
        --roodb-only)       RUN_MYSQL=false ;;
        --mysql-only)       RUN_ROODB=false ;;
        --skip-build)       SKIP_BUILD=true ;;
        --output=*)         OUTPUT_FILE="${arg#*=}" ;;
        --help|-h)
            sed -n '3,16p' "$0"
            exit 0
            ;;
        *) echo "Unknown option: $arg"; exit 1 ;;
    esac
done

case "$SUITE" in
    all|oltp|predicates) ;;
    *) echo "Unknown --suite value: $SUITE (expected all|oltp|predicates)" >&2; exit 1 ;;
esac

if [ -z "$PREDICATE_ROWS" ]; then
    PREDICATE_ROWS="$TABLE_SIZE"
fi

# ─── Prereqs ──────────────────────────────────────────────────────────────────
check_prereq() {
    if ! command -v "$1" &>/dev/null; then
        echo "ERROR: $1 not found. Please install it."
        exit 1
    fi
}

check_prereq openssl
check_prereq python3
if [ "$SUITE" = "all" ] || [ "$SUITE" = "oltp" ]; then
    check_prereq sysbench
fi
if [ "$RUN_ROODB" = true ] && [ "$SKIP_BUILD" = false ]; then
    check_prereq cargo
fi
if [ "$RUN_MYSQL" = true ]; then
    check_prereq docker
fi

# ─── Temp dirs & cleanup ─────────────────────────────────────────────────────
TMPDIR_ROODB=""
ROODB_PID=""

cleanup() {
    echo ""
    echo "=== Cleaning up ==="
    if [ -n "$ROODB_PID" ] && kill -0 "$ROODB_PID" 2>/dev/null; then
        echo "Stopping RooDB (pid $ROODB_PID)"
        kill "$ROODB_PID" 2>/dev/null || true
        wait "$ROODB_PID" 2>/dev/null || true
    fi
    if [ "$RUN_MYSQL" = true ]; then
        docker rm -f "$MYSQL_CONTAINER" &>/dev/null || true
    fi
    if [ -n "$TMPDIR_ROODB" ] && [ -d "$TMPDIR_ROODB" ]; then
        rm -rf "$TMPDIR_ROODB"
    fi
}
trap cleanup EXIT

TMPDIR_ROODB="$(mktemp -d "${TMPDIR:-/tmp}/roodb-bench-XXXX")"

# ─── Build RooDB ──────────────────────────────────────────────────────────────
if [ "$RUN_ROODB" = true ] && [ "$SKIP_BUILD" = false ]; then
    echo "=== Building RooDB (release) ==="
    (cd "$PROJECT_DIR" && cargo build --release)
fi

ROODB_BIN="$PROJECT_DIR/target/release/roodb"
ROODB_INIT_BIN="$PROJECT_DIR/target/release/roodb_init"

# ─── Generate TLS certs ──────────────────────────────────────────────────────
generate_certs() {
    local dir="$1"
    mkdir -p "$dir"
    openssl req -x509 -newkey rsa:2048 -keyout "$dir/ca.key" -out "$dir/ca.crt" \
        -days 1 -nodes -subj "/CN=RooDB Bench CA" 2>/dev/null
    openssl req -newkey rsa:2048 -keyout "$dir/server.key" -out "$dir/server.csr" \
        -nodes -subj "/CN=localhost" 2>/dev/null
    openssl x509 -req -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" \
        -CAcreateserial -out "$dir/server.crt" -days 1 \
        -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1") 2>/dev/null
    rm -f "$dir/server.csr" "$dir/ca.srl"
}

# ─── Wait for TCP port ───────────────────────────────────────────────────────
wait_for_port() {
    local host="$1" port="$2" label="$3" timeout="${4:-30}"
    local elapsed=0
    echo -n "Waiting for $label on port $port..."
    while ! (echo >/dev/tcp/"$host"/"$port") 2>/dev/null; do
        sleep 0.5
        elapsed=$((elapsed + 1))
        if [ "$elapsed" -ge "$((timeout * 2))" ]; then
            echo " TIMEOUT"
            echo "ERROR: $label did not become ready within ${timeout}s"
            return 1
        fi
    done
    echo " ready"
}

# ─── Wait for MySQL to accept queries ────────────────────────────────────────
wait_for_mysql() {
    local host="$1" port="$2" timeout="${3:-60}"
    echo -n "Waiting for MySQL to accept queries on port $port..."
    for i in $(seq 1 "$timeout"); do
        if mysql -h "$host" -P "$port" -u root -p"$BENCH_PASSWORD" -e "SELECT 1" &>/dev/null; then
            echo " ready (${i}s)"
            return 0
        fi
        sleep 1
    done
    echo " TIMEOUT"
    echo "ERROR: MySQL did not become ready within ${timeout}s"
    return 1
}

# ─── Start RooDB ──────────────────────────────────────────────────────────────
start_roodb() {
    local data_dir="$TMPDIR_ROODB/data"
    local cert_dir="$TMPDIR_ROODB/certs"

    generate_certs "$cert_dir"

    echo "=== Initializing RooDB ==="
    ROODB_ROOT_PASSWORD="$BENCH_PASSWORD" "$ROODB_INIT_BIN" --data-dir "$data_dir"

    echo "=== Starting RooDB on port $ROODB_PORT ==="
    "$ROODB_BIN" \
        --port "$ROODB_PORT" \
        --data-dir "$data_dir" \
        --cert-path "$cert_dir/server.crt" \
        --key-path "$cert_dir/server.key" \
        --raft-ca-cert-path "$cert_dir/ca.crt" &
    ROODB_PID=$!

    wait_for_port 127.0.0.1 "$ROODB_PORT" "RooDB"

    echo -n "Creating database $BENCH_DB..."
    for i in $(seq 1 60); do
        if mysql -h 127.0.0.1 -P "$ROODB_PORT" -u root -p"$BENCH_PASSWORD" \
            -e "CREATE DATABASE IF NOT EXISTS $BENCH_DB" &>/dev/null; then
            echo " done"
            return 0
        fi
        sleep 1
    done
    echo " FAILED"
    return 1
}

# ─── Start MySQL ──────────────────────────────────────────────────────────────
start_mysql() {
    echo "=== Starting MySQL ($MYSQL_IMAGE) on port $MYSQL_PORT ==="
    docker rm -f "$MYSQL_CONTAINER" &>/dev/null || true
    docker run -d --name "$MYSQL_CONTAINER" \
        -e MYSQL_ROOT_PASSWORD="$BENCH_PASSWORD" \
        -e MYSQL_DATABASE="$BENCH_DB" \
        -p "$MYSQL_PORT:3306" \
        "$MYSQL_IMAGE" \
        --default-authentication-plugin=mysql_native_password >/dev/null

    wait_for_mysql 127.0.0.1 "$MYSQL_PORT" 60
}

# ─── Main ─────────────────────────────────────────────────────────────────────
echo "========================================"
echo "  RooDB Unified Benchmark Suite"
echo "========================================"
echo "Suite:          $SUITE"
echo "Workloads:      $WORKLOAD"
echo "Table size:     $TABLE_SIZE"
echo "Predicate rows: $PREDICATE_ROWS"
echo "Tables:         $TABLES"
echo "Threads:        $THREADS"
echo "Duration:       ${DURATION}s"
echo "MySQL:          $RUN_MYSQL"
echo "RooDB:          $RUN_ROODB"
echo ""

if [ "$RUN_ROODB" = true ]; then
    start_roodb
fi
if [ "$RUN_MYSQL" = true ]; then
    start_mysql
fi

GIT_COMMIT=$(cd "$PROJECT_DIR" && git rev-parse --short HEAD 2>/dev/null || echo "unknown")
GIT_BRANCH=$(cd "$PROJECT_DIR" && git rev-parse --abbrev-ref HEAD 2>/dev/null || echo "unknown")
TIMESTAMP=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

TARGET_FLAGS=()
if [ "$RUN_MYSQL" = false ]; then
    TARGET_FLAGS+=("--roodb-only")
fi
if [ "$RUN_ROODB" = false ]; then
    TARGET_FLAGS+=("--mysql-only")
fi

OLTP_JSON="$TMPDIR_ROODB/oltp.json"
PRED_JSON="$TMPDIR_ROODB/predicates.json"

if [ "$SUITE" = "all" ] || [ "$SUITE" = "oltp" ]; then
    python3 "$SCRIPT_DIR/oltp.py" \
        --workload="$WORKLOAD" \
        --table-size="$TABLE_SIZE" \
        --tables="$TABLES" \
        --threads="$THREADS" \
        --duration="$DURATION" \
        --mysql-port="$MYSQL_PORT" \
        --roodb-port="$ROODB_PORT" \
        --roodb-pid="$ROODB_PID" \
        --password="$BENCH_PASSWORD" \
        --db="$BENCH_DB" \
        --json-out="$OLTP_JSON" \
        "${TARGET_FLAGS[@]}"
fi

if [ "$SUITE" = "all" ] || [ "$SUITE" = "predicates" ]; then
    PRED_ARGS=(
        "--mysql-port=$MYSQL_PORT"
        "--roodb-port=$ROODB_PORT"
        "--mysql-container=$MYSQL_CONTAINER"
        "--password=$BENCH_PASSWORD"
        "--db=$BENCH_DB"
        "--pk-rows=$PREDICATE_ROWS"
        "--json-out=$PRED_JSON"
    )
    if [ -n "$ROODB_PID" ]; then
        PRED_ARGS+=("--roodb-pid=$ROODB_PID")
    fi
    python3 "$SCRIPT_DIR/predicates.py" "${PRED_ARGS[@]}" "${TARGET_FLAGS[@]}"
fi

# ─── Write unified JSON output ────────────────────────────────────────────────
if [ -z "$OUTPUT_FILE" ]; then
    OUTPUT_FILE="$SCRIPT_DIR/results/$(date +%Y%m%d_%H%M%S)_${GIT_COMMIT}.json"
fi

mkdir -p "$(dirname "$OUTPUT_FILE")"

python3 - "$OUTPUT_FILE" "$TIMESTAMP" "$GIT_COMMIT" "$GIT_BRANCH" \
    "$TABLE_SIZE" "$PREDICATE_ROWS" "$TABLES" "$THREADS" "$DURATION" "$SUITE" \
    "$OLTP_JSON" "$PRED_JSON" <<'PYEOF'
import json, os, sys

(
    out_file,
    timestamp,
    git_commit,
    git_branch,
    table_size,
    pred_rows,
    tables,
    threads,
    duration,
    suite,
    oltp_path,
    pred_path,
) = sys.argv[1:]

doc = {
    "timestamp": timestamp,
    "git_commit": git_commit,
    "git_branch": git_branch,
    "config": {
        "suite": suite,
        "table_size": int(table_size),
        "predicate_rows": int(pred_rows),
        "tables": int(tables),
        "threads": int(threads),
        "duration": int(duration),
    },
    "workloads": {},
}

if os.path.exists(oltp_path):
    with open(oltp_path, "r", encoding="utf-8") as f:
        doc["workloads"] = json.load(f)

if os.path.exists(pred_path):
    with open(pred_path, "r", encoding="utf-8") as f:
        doc["predicates"] = json.load(f)

with open(out_file, "w", encoding="utf-8") as f:
    json.dump(doc, f, indent=2)
    f.write("\n")
PYEOF

echo ""
echo "========================================"
echo "Results saved to: $OUTPUT_FILE"
echo "========================================"
