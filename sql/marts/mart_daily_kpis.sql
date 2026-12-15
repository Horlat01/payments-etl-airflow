-- Rebuild daily KPIs for every txn_date touched by this batch (ds + late arrivals).
BEGIN;
CREATE TEMP TABLE affected_dates ON COMMIT DROP AS
SELECT DISTINCT txn_date FROM core.fact_transactions WHERE batch_date = :'ds';

DELETE FROM mart.daily_kpis WHERE txn_date IN (SELECT txn_date FROM affected_dates);

INSERT INTO mart.daily_kpis
      (txn_date, total_txns, successful_txns, success_rate, tpv_ngn, fee_revenue_ngn,
       avg_ticket_ngn, active_customers, new_customers_transacting, high_risk_txns)
SELECT
    f.txn_date,
    COUNT(*),
    COUNT(*) FILTER (WHERE f.status = 'Successful'),
    ROUND(COUNT(*) FILTER (WHERE f.status = 'Successful')::numeric / COUNT(*), 4),
    COALESCE(SUM(f.amount_ngn) FILTER (WHERE f.status = 'Successful'), 0),
    SUM(f.fee_ngn),
    ROUND(AVG(f.amount_ngn) FILTER (WHERE f.status = 'Successful'), 2),
    COUNT(DISTINCT f.customer_id),
    COUNT(DISTINCT f.customer_id) FILTER (WHERE f.txn_date - c.signup_date::date < 30),
    COUNT(*) FILTER (WHERE f.is_high_risk)
FROM core.fact_transactions f
JOIN core.dim_customer c USING (customer_id)
WHERE f.txn_date IN (SELECT txn_date FROM affected_dates)
GROUP BY f.txn_date;
COMMIT;
