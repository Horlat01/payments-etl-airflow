#!/usr/bin/env bash
# Run one SQL file against the warehouse with the logical date bound as :ds.
# Extra psql -v pairs can be appended: run_sql.sh file.sql 2026-11-01 expected_rows=1500
source "$(dirname "$0")/common.sh"

FILE="${1:-}"; DS="${2:-}"; shift 2 || true
[[ -f "$FILE" ]] || FILE="$SQL_DIR/$FILE"
[[ -f "$FILE" ]] || die "SQL file not found: ${1:-}"
validate_ds "$DS"

VARS=(-v ds="$DS")
for kv in "$@"; do VARS+=(-v "$kv"); done

START=$(date +%s)
"${PSQL[@]}" "${VARS[@]}" -f "$FILE"
log INFO "ran $(basename "$FILE") for $DS in $(( $(date +%s) - START ))s"
