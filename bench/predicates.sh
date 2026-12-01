#!/usr/bin/env bash
#
# Modular predicate, access-path, prepared-statement, and concurrency
# benchmark runner for RooDB vs MySQL.
#
# Wraps bench/predicates.py (requires python3 and python3-mysqldb).
# Invoked by bench/run.sh or runnable standalone against running servers.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

if ! command -v python3 &>/dev/null; then
    echo "ERROR: python3 not found. Please install python3 and python3-mysqldb." >&2
    exit 1
fi

if ! python3 -c "import MySQLdb" &>/dev/null; then
    echo "ERROR: python3-mysqldb (MySQLdb) not found. Please install python3-mysqldb." >&2
    exit 1
fi

exec python3 "$SCRIPT_DIR/predicates.py" "$@"
