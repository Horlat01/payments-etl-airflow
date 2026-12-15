-- Idempotent upsert of one day's clean batch from staging into the fact table.
-- Re-running the same ds never creates duplicates (ON CONFLICT on txn_id), and
-- late-arriving records for earlier dates land in the right txn_date partition.
-- Usage: psql -v ds=2026-11-01 -f upsert_fact_transactions.sql
BEGIN;

INSERT INTO core.fact_transactions AS f
      (txn_id, customer_id, merchant_id, txn_ts, txn_date, txn_type, channel,
       amount_ngn, fee_ngn, status, risk_score, is_high_risk, batch_date)
SELECT txn_id, customer_id, NULLIF(merchant_id, ''), txn_ts, txn_date, txn_type, channel,
       amount_ngn, fee_ngn, status, risk_score, is_high_risk = 1, batch_date
FROM staging.transactions
WHERE batch_date = :'ds'
ON CONFLICT (txn_id) DO UPDATE SET
    status       = EXCLUDED.status,          -- e.g. a later file reverses a payment
    fee_ngn      = EXCLUDED.fee_ngn,
    risk_score   = EXCLUDED.risk_score,
    is_high_risk = EXCLUDED.is_high_risk,
    updated_at   = now()
WHERE (f.status, f.fee_ngn, f.risk_score) IS DISTINCT FROM
      (EXCLUDED.status, EXCLUDED.fee_ngn, EXCLUDED.risk_score);

COMMIT;
