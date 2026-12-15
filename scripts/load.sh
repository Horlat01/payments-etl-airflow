#!/usr/bin/env bash
# Load: bulk-copy the clean batch into staging, upsert into core.fact_transactions,
# and write an audit row with the batch's data-quality metrics.
# Usage: load.sh YYYY-MM-DD
source "$(dirname "$0")/common.sh"

DS="${1:-}"; validate_ds "$DS"
CLEAN="$DATA_DIR/processed/$DS/transactions_clean.csv"
REPORT="$DATA_DIR/processed/$DS/dq_report.json"

[[ -f "$CLEAN"  ]] || die "clean file missing: $CLEAN (did transform run?)"
[[ -f "$REPORT" ]] || die "DQ report missing: $REPORT"
grep -q '"status": "passed"' "$REPORT" || die "DQ report for $DS is not 'passed'; refusing to load"

ROWS=$(( $(wc -l < "$CLEAN") - 1 ))
log INFO "loading $ROWS rows for $DS into staging"

"${PSQL[@]}" -v ds="$DS" <<SQL
DELETE FROM staging.transactions WHERE batch_date = :'ds';
\copy staging.transactions FROM '$CLEAN' WITH (FORMAT csv, HEADER true)
SQL

STAGED=$("${PSQL[@]}" -At -v ds="$DS" -c "SELECT COUNT(*) FROM staging.transactions WHERE batch_date = '$DS'")
[[ "$STAGED" == "$ROWS" ]] || die "staging count $STAGED != file rows $ROWS"

log INFO "upserting into core.fact_transactions"
"${PSQL[@]}" -v ds="$DS" -f "$SQL_DIR/load/upsert_fact_transactions.sql"

# audit trail: compact JSON report goes into a JSONB column
DETAILS=$(tr -d '\n' < "$REPORT")
"${PSQL[@]}" -v ds="$DS" -v details="$DETAILS" <<'SQL'
INSERT INTO audit.pipeline_runs (ds, step, status, rows_in, rows_valid, rows_rejected, reject_rate, details)
SELECT :'ds', 'load', 'success',
       (j->>'rows_in')::int, (j->>'rows_valid')::int, (j->>'rows_rejected')::int,
       (j->>'reject_rate')::numeric, j
FROM (SELECT (:'details')::jsonb AS j) s;
SQL
log INFO "load complete for $DS"
