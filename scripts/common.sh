#!/usr/bin/env bash
# Shared helpers for every pipeline script: strict mode, logging, paths, psql.
set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PROJECT_ROOT="${PROJECT_ROOT:-$(cd "$SCRIPT_DIR/.." && pwd)}"
export DATA_DIR="${DATA_DIR:-$PROJECT_ROOT/data}"
LOG_DIR="${LOG_DIR:-$PROJECT_ROOT/logs}"
SQL_DIR="$PROJECT_ROOT/sql"
mkdir -p "$LOG_DIR"

# Warehouse connection uses standard libpq env vars (set in .env / Airflow env)
export PGHOST="${PGHOST:-localhost}"
export PGPORT="${PGPORT:-5432}"
export PGUSER="${PGUSER:-etl}"
export PGDATABASE="${PGDATABASE:-warehouse}"
PSQL=(psql -X -q --no-psqlrc -v ON_ERROR_STOP=1)

log() {  # log LEVEL message...
    local level="$1"; shift
    printf '%s [%-5s] [%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$level" \
        "$(basename "$0")" "$*" | tee -a "$LOG_DIR/pipeline.log" >&2
}
die() { log ERROR "$*"; exit 1; }

validate_ds() {
    [[ "${1:-}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] && date -d "$1" +%F >/dev/null 2>&1 \
        || die "Invalid or missing ds '${1:-}' (expected YYYY-MM-DD)"
}

trap 'log ERROR "command failed (exit $?) at line $LINENO: $BASH_COMMAND"' ERR
