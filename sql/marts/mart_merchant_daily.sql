-- Merchant GMV per day with rank inside its category.
BEGIN;
CREATE TEMP TABLE affected_dates ON COMMIT DROP AS
SELECT DISTINCT txn_date FROM core.fact_transactions WHERE batch_date = :'ds';

DELETE FROM mart.merchant_daily WHERE txn_date IN (SELECT txn_date FROM affected_dates);

INSERT INTO mart.merchant_daily
      (txn_date, merchant_id, merchant_name, category, txns, gmv_ngn, unique_customers, rank_in_category)
SELECT
    f.txn_date, m.merchant_id, m.merchant_name, m.category,
    COUNT(*),
    SUM(f.amount_ngn),
    COUNT(DISTINCT f.customer_id),
    RANK() OVER (PARTITION BY f.txn_date, m.category ORDER BY SUM(f.amount_ngn) DESC)
FROM core.fact_transactions f
JOIN core.dim_merchant m USING (merchant_id)
WHERE f.status = 'Successful'
  AND f.txn_date IN (SELECT txn_date FROM affected_dates)
GROUP BY f.txn_date, m.merchant_id, m.merchant_name, m.category;
COMMIT;
