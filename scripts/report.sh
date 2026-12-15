#!/usr/bin/env bash
# Print a quick health report from the marts (handy after a run or backfill).
source "$(dirname "$0")/common.sh"
DAYS="${1:-7}"

echo; echo "=== Daily KPIs (last $DAYS days) ==="
"${PSQL[@]}" -P pager=off -v days="$DAYS" <<'SQL'
SELECT txn_date, total_txns, ROUND(success_rate*100,2) AS success_pct,
       TO_CHAR(tpv_ngn, 'FM999,999,999') AS tpv_ngn,
       TO_CHAR(fee_revenue_ngn, 'FM999,999') AS revenue_ngn,
       active_customers, high_risk_txns
FROM mart.daily_kpis
ORDER BY txn_date DESC LIMIT :days;
SQL

echo "=== Channel failure rate (whole period) ==="
"${PSQL[@]}" -P pager=off <<'SQL'
SELECT channel, SUM(total_txns) AS txns,
       ROUND(100.0*SUM(failed_txns)/SUM(total_txns),2) AS failure_pct
FROM mart.channel_daily GROUP BY channel ORDER BY failure_pct DESC;
SQL

echo "=== Fraud alerts by rule ==="
"${PSQL[@]}" -P pager=off <<'SQL'
SELECT rule_name, COUNT(*) AS alerts, TO_CHAR(SUM(amount_ngn),'FM999,999,999') AS value_ngn
FROM mart.fraud_alerts GROUP BY rule_name ORDER BY alerts DESC;
SQL

echo "=== Pipeline audit (last $DAYS runs) ==="
"${PSQL[@]}" -P pager=off -v days="$DAYS" <<'SQL'
SELECT ds, step, status, rows_in, rows_valid, rows_rejected,
       ROUND(reject_rate*100,2) AS reject_pct,
       details->'reject_reasons' AS reject_reasons
FROM audit.pipeline_runs ORDER BY run_id DESC LIMIT :days;
SQL
