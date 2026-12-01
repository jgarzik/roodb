#!/usr/bin/env bash
#
# Modular sysbench OLTP benchmark suite for RooDB vs MySQL.
#
# Invoked by bench/run.sh (master runner) or runnable standalone against
# already-running RooDB / MySQL servers.
#
# Usage: bench/oltp.sh [OPTIONS]
#   --workload=WORKLOAD    oltp_point_select|oltp_read_only|oltp_read_write|oltp_write_only|all (default: all)
#   --table-size=N         rows per table (default: 10000)
#   --tables=N             number of tables (default: 1)
#   --threads=N            concurrent threads (default: 1)
#   --duration=N           seconds (default: 60)
#   --mysql-port=PORT      MySQL port (default: 3316)
#   --roodb-port=PORT      RooDB port (default: 3317)
#   --roodb-pid=PID        RooDB server PID for liveness checks
#   --password=PASS        DB password (default: benchpass)
#   --db=DB                DB name (default: sbtest)
#   --roodb-only           skip MySQL
#   --mysql-only           skip RooDB
#   --json-out=FILE        write workloads JSON object to FILE

set -euo pipefail

MYSQL_PORT="${MYSQL_PORT:-3316}"
ROODB_PORT="${ROODB_PORT:-3317}"
ROODB_PID="${ROODB_PID:-}"
BENCH_PASSWORD="${BENCH_PASSWORD:-benchpass}"
BENCH_DB="${BENCH_DB:-sbtest}"
SYSBENCH_TIMEOUT="${SYSBENCH_TIMEOUT:-300}"

WORKLOAD="all"
TABLE_SIZE=10000
TABLES=1
THREADS=1
DURATION=60
RUN_MYSQL=true
RUN_ROODB=true
JSON_OUT=""

for arg in "$@"; do
    case "$arg" in
        --workload=*)    WORKLOAD="${arg#*=}" ;;
        --table-size=*)  TABLE_SIZE="${arg#*=}" ;;
        --tables=*)      TABLES="${arg#*=}" ;;
        --threads=*)     THREADS="${arg#*=}" ;;
        --duration=*)    DURATION="${arg#*=}" ;;
        --mysql-port=*)  MYSQL_PORT="${arg#*=}" ;;
        --roodb-port=*)  ROODB_PORT="${arg#*=}" ;;
        --roodb-pid=*)   ROODB_PID="${arg#*=}" ;;
        --password=*)    BENCH_PASSWORD="${arg#*=}" ;;
        --db=*)          BENCH_DB="${arg#*=}" ;;
        --roodb-only)    RUN_MYSQL=false ;;
        --mysql-only)    RUN_ROODB=false ;;
        --json-out=*)    JSON_OUT="${arg#*=}" ;;
        --help|-h)
            sed -n '3,20p' "$0"
            exit 0
            ;;
        *) echo "Unknown option for oltp.sh: $arg" >&2; exit 1 ;;
    esac
done

ALL_WORKLOADS="oltp_point_select oltp_read_only oltp_read_write oltp_write_only"
if [ "$WORKLOAD" = "all" ]; then
    WORKLOADS="$ALL_WORKLOADS"
else
    WORKLOADS="$WORKLOAD"
fi

if ! command -v sysbench &>/dev/null; then
    echo "ERROR: sysbench not found. Please install it." >&2
    exit 1
fi

parse_sysbench() {
    local output="$1"
    local tps qps avg p95 p99 lat_min lat_max transactions errors

    # Use "per sec" to get the summary lines, not the "queries performed" subsection
    tps=$(echo "$output" | grep "transactions:.*per sec" | awk '{print $3}' | tr -d '(')
    qps=$(echo "$output" | grep "queries:.*per sec" | awk '{print $3}' | tr -d '(')
    avg=$(echo "$output" | grep "avg:" | awk '{print $2}')
    p95=$(echo "$output" | grep "95th percentile:" | awk '{print $3}')
    p99=$(echo "$output" | grep "99th percentile:" | awk '{print $3}')
    lat_min=$(echo "$output" | grep -E "^\s+min:" | awk '{print $2}')
    lat_max=$(echo "$output" | grep -E "^\s+max:" | awk '{print $2}')
    transactions=$(echo "$output" | grep "transactions:.*per sec" | awk '{print $2}')
    errors=$(echo "$output" | grep "ignored errors:" | awk '{print $3}')

    tps="${tps:-0}"
    qps="${qps:-0}"
    avg="${avg:-0}"
    p95="${p95:-0}"
    p99="${p99:-0}"
    lat_min="${lat_min:-0}"
    lat_max="${lat_max:-0}"
    transactions="${transactions:-0}"
    errors="${errors:-0}"

    cat <<EOF
{
  "tps": $tps,
  "qps": $qps,
  "latency_avg_ms": $avg,
  "latency_p95_ms": $p95,
  "latency_p99_ms": $p99,
  "latency_min_ms": $lat_min,
  "latency_max_ms": $lat_max,
  "transactions": $transactions,
  "errors": $errors
}
EOF
}

run_sysbench() {
    local target="$1"    # mysql or roodb
    local workload="$2"
    local phase="$3"     # prepare, run, or cleanup
    local port host_args

    if [ "$target" = "mysql" ]; then
        port="$MYSQL_PORT"
    else
        port="$ROODB_PORT"
    fi
    # Don't pass --mysql-ssl=on; RooDB advertises CLIENT_SSL and libmysqlclient
    # auto-upgrades. Explicit --mysql-ssl=on triggers SSL_CTX_set_default_verify_paths
    # which fails with self-signed certs in some sysbench builds.
    host_args="--mysql-host=127.0.0.1 --mysql-port=$port --mysql-user=root --mysql-password=$BENCH_PASSWORD --mysql-db=$BENCH_DB"

    timeout "$SYSBENCH_TIMEOUT" sysbench "$workload" \
        $host_args \
        --table-size="$TABLE_SIZE" \
        --tables="$TABLES" \
        --threads="$THREADS" \
        --time="$DURATION" \
        "$phase" 2>&1
}

run_benchmark() {
    local target="$1"
    local workload="$2"

    echo "--- $target: $workload prepare ---" >&2
    local prep_output
    if ! prep_output=$(run_sysbench "$target" "$workload" prepare); then
        echo "ERROR: $target $workload prepare failed" >&2
        echo "sysbench output: $prep_output" >&2
        echo '{"error": "prepare failed"}'
        return 0
    fi

    echo "--- $target: $workload run ---" >&2
    local output
    if ! output=$(run_sysbench "$target" "$workload" run); then
        echo "ERROR: $target $workload run failed" >&2
        echo "sysbench output: $output" >&2
        run_sysbench "$target" "$workload" cleanup >/dev/null 2>&1 || true
        echo '{"error": "run failed"}'
        return 0
    fi

    echo "--- $target: $workload cleanup ---" >&2
    run_sysbench "$target" "$workload" cleanup >/dev/null 2>&1 || true

    parse_sysbench "$output"
}

print_comparison() {
    local workload="$1" mysql_json="$2" roodb_json="$3"

    echo ""
    echo "===== $workload ====="
    printf "%-20s %12s %12s\n" "" "MySQL" "RooDB"
    printf "%-20s %12s %12s\n" "---" "---" "---"

    if [ -n "$mysql_json" ] && [ -n "$roodb_json" ]; then
        local m_tps r_tps m_avg r_avg m_p95 r_p95 m_err r_err
        m_tps=$(echo "$mysql_json" | grep -o '"tps": [0-9.]*' | awk '{print $2}')
        r_tps=$(echo "$roodb_json" | grep -o '"tps": [0-9.]*' | awk '{print $2}')
        m_avg=$(echo "$mysql_json" | grep -o '"latency_avg_ms": [0-9.]*' | awk '{print $2}')
        r_avg=$(echo "$roodb_json" | grep -o '"latency_avg_ms": [0-9.]*' | awk '{print $2}')
        m_p95=$(echo "$mysql_json" | grep -o '"latency_p95_ms": [0-9.]*' | awk '{print $2}')
        r_p95=$(echo "$roodb_json" | grep -o '"latency_p95_ms": [0-9.]*' | awk '{print $2}')
        m_err=$(echo "$mysql_json" | grep -o '"errors": [0-9]*' | awk '{print $2}')
        r_err=$(echo "$roodb_json" | grep -o '"errors": [0-9]*' | awk '{print $2}')

        printf "%-20s %12s %12s\n" "TPS" "${m_tps:-n/a}" "${r_tps:-n/a}"
        printf "%-20s %12s %12s\n" "Avg Latency (ms)" "${m_avg:-n/a}" "${r_avg:-n/a}"
        printf "%-20s %12s %12s\n" "P95 Latency (ms)" "${m_p95:-n/a}" "${r_p95:-n/a}"
        printf "%-20s %12s %12s\n" "Errors" "${m_err:-n/a}" "${r_err:-n/a}"
    elif [ -n "$mysql_json" ]; then
        local m_tps m_avg m_p95 m_err
        m_tps=$(echo "$mysql_json" | grep -o '"tps": [0-9.]*' | awk '{print $2}')
        m_avg=$(echo "$mysql_json" | grep -o '"latency_avg_ms": [0-9.]*' | awk '{print $2}')
        m_p95=$(echo "$mysql_json" | grep -o '"latency_p95_ms": [0-9.]*' | awk '{print $2}')
        m_err=$(echo "$mysql_json" | grep -o '"errors": [0-9]*' | awk '{print $2}')
        printf "%-20s %12s %12s\n" "TPS" "${m_tps:-n/a}" "-"
        printf "%-20s %12s %12s\n" "Avg Latency (ms)" "${m_avg:-n/a}" "-"
        printf "%-20s %12s %12s\n" "P95 Latency (ms)" "${m_p95:-n/a}" "-"
        printf "%-20s %12s %12s\n" "Errors" "${m_err:-n/a}" "-"
    elif [ -n "$roodb_json" ]; then
        local r_tps r_avg r_p95 r_err
        r_tps=$(echo "$roodb_json" | grep -o '"tps": [0-9.]*' | awk '{print $2}')
        r_avg=$(echo "$roodb_json" | grep -o '"latency_avg_ms": [0-9.]*' | awk '{print $2}')
        r_p95=$(echo "$roodb_json" | grep -o '"latency_p95_ms": [0-9.]*' | awk '{print $2}')
        r_err=$(echo "$roodb_json" | grep -o '"errors": [0-9]*' | awk '{print $2}')
        printf "%-20s %12s %12s\n" "TPS" "-" "${r_tps:-n/a}"
        printf "%-20s %12s %12s\n" "Avg Latency (ms)" "-" "${r_avg:-n/a}"
        printf "%-20s %12s %12s\n" "P95 Latency (ms)" "-" "${r_p95:-n/a}"
        printf "%-20s %12s %12s\n" "Errors" "-" "${r_err:-n/a}"
    fi
}

JSON_WORKLOADS=""

for wl in $WORKLOADS; do
    echo ""
    echo "========================================"
    echo "  OLTP Workload: $wl"
    echo "========================================"

    mysql_result=""
    roodb_result=""

    if [ "$RUN_MYSQL" = true ]; then
        echo ""
        echo ">>> MySQL: $wl"
        mysql_result=$(run_benchmark mysql "$wl")
    fi

    if [ "$RUN_ROODB" = true ]; then
        if [ -z "$ROODB_PID" ] || kill -0 "$ROODB_PID" 2>/dev/null; then
            echo ""
            echo ">>> RooDB: $wl"
            roodb_result=$(run_benchmark roodb "$wl")
        else
            echo ""
            echo ">>> RooDB: $wl (SKIPPED - server not running)"
            roodb_result='{"error": "server crashed"}'
        fi
    fi

    print_comparison "$wl" "$mysql_result" "$roodb_result"

    wl_json="\"$wl\": {"
    if [ -n "$mysql_result" ]; then
        wl_json+="\"mysql\": $mysql_result"
        if [ -n "$roodb_result" ]; then
            wl_json+=", "
        fi
    fi
    if [ -n "$roodb_result" ]; then
        wl_json+="\"roodb\": $roodb_result"
    fi
    wl_json+="}"

    if [ -n "$JSON_WORKLOADS" ]; then
        JSON_WORKLOADS+=", $wl_json"
    else
        JSON_WORKLOADS="$wl_json"
    fi
done

if [ -n "$JSON_OUT" ]; then
    printf '{\n  %s\n}\n' "$JSON_WORKLOADS" > "$JSON_OUT"
fi
