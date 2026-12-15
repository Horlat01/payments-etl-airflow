-- Rules-based fraud alerting on this batch. Three rules:
--   R1 high_risk_score : gateway risk score >= 85
--   R2 new_account_big_ticket : account < 14 days old and amount > N100k
--   R3 velocity : >= 5 transactions by one customer within 60 minutes (window function)
-- ON CONFLICT keeps reruns idempotent.
INSERT INTO mart.fraud_alerts (txn_date, txn_id, customer_id, rule_name, rule_detail, amount_ngn)
SELECT f.txn_date, f.txn_id, f.customer_id, 'high_risk_score',
       'risk_score=' || f.risk_score, f.amount_ngn
FROM core.fact_transactions f
WHERE f.batch_date = :'ds' AND f.is_high_risk
ON CONFLICT (txn_id, rule_name) DO NOTHING;

INSERT INTO mart.fraud_alerts (txn_date, txn_id, customer_id, rule_name, rule_detail, amount_ngn)
SELECT f.txn_date, f.txn_id, f.customer_id, 'new_account_big_ticket',
       'account_age_days=' || (f.txn_date - c.signup_date::date), f.amount_ngn
FROM core.fact_transactions f
JOIN core.dim_customer c USING (customer_id)
WHERE f.batch_date = :'ds'
  AND f.amount_ngn > 100000
  AND f.txn_date - c.signup_date::date < 14
ON CONFLICT (txn_id, rule_name) DO NOTHING;

WITH windowed AS (
    SELECT f.*,
           COUNT(*) OVER (PARTITION BY customer_id ORDER BY txn_ts
                          RANGE BETWEEN INTERVAL '60 minutes' PRECEDING AND CURRENT ROW) AS txns_last_hour
    FROM core.fact_transactions f
    WHERE f.txn_date BETWEEN (:'ds')::date - 1 AND (:'ds')::date
)
INSERT INTO mart.fraud_alerts (txn_date, txn_id, customer_id, rule_name, rule_detail, amount_ngn)
SELECT txn_date, txn_id, customer_id, 'velocity',
       txns_last_hour || ' txns in 60 min', amount_ngn
FROM windowed
WHERE batch_date = :'ds' AND txns_last_hour >= 5
ON CONFLICT (txn_id, rule_name) DO NOTHING;
