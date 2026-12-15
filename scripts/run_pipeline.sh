#!/usr/bin/env bash
# Run the full pipeline locally WITHOUT Airflow, the same steps in the same order
# the DAG runs. Supports a single day or a backfill range.
#
#   ./scripts/run_pipeline.sh 2026-11-01                # one day
#   ./scripts/run_pipeline.sh 2026-11-01 2026-11-14     # backfill
#   INIT=1 ./scripts/run_pipeline.sh 2026-11-01         # (re)initialise warehouse first
#   SIMULATE_SOURCE=0 ...                               # use files already in landing/
source "$(dirname "$0")/common.sh"

START="${1:-}"; END="${2:-$START}"
validate_ds "$START"; validate_ds "$END"
SIMULATE_SOURCE="${SIMULATE_SOURCE:-1}"
PY="${PYTHON:-python3}"
cd "$PROJECT_ROOT"

[[ "${INIT:-0}" == "1" ]] && bash scripts/init_warehouse.sh

d="$START"
while [[ "$d" < "$END" || "$d" == "$END" ]]; do
    log INFO "========== pipeline run for $d =========="
    T0=$(date +%s)
    [[ "$SIMULATE_SOURCE" == "1" ]] && "$PY" -m etl.simulate_source --ds "$d" >/dev/null
    bash scripts/extract.sh "$d"
    "$PY" -m etl.transform --ds "$d"
    bash scripts/load.sh "$d"
    for m in mart_daily_kpis mart_channel_daily mart_merchant_daily mart_fraud_alerts; do
        bash scripts/run_sql.sh "marts/$m.sql" "$d"
    done
    EXPECTED=$(( $(wc -l < "$DATA_DIR/processed/$d/transactions_clean.csv") - 1 ))
    bash scripts/run_sql.sh dq/post_load_checks.sql "$d" "expected_rows=$EXPECTED"
    bash scripts/cleanup.sh "$d"
    log INFO "========== $d done in $(( $(date +%s) - T0 ))s =========="
    d=$(date -d "$d + 1 day" +%F)
done
