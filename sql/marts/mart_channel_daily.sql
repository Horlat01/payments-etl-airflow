-- Channel reliability per day: failure rate and share of traffic (window function).
BEGIN;
CREATE TEMP TABLE affected_dates ON COMMIT DROP AS
SELECT DISTINCT txn_date FROM core.fact_transactions WHERE batch_date = :'ds';

DELETE FROM mart.channel_daily WHERE txn_date IN (SELECT txn_date FROM affected_dates);

INSERT INTO mart.channel_daily
      (txn_date, channel, total_txns, failed_txns, failure_rate, tpv_ngn, share_of_txns)
SELECT
    txn_date,
    channel,
    COUNT(*),
    COUNT(*) FILTER (WHERE status = 'Failed'),
    ROUND(COUNT(*) FILTER (WHERE status = 'Failed')::numeric / COUNT(*), 4),
    COALESCE(SUM(amount_ngn) FILTER (WHERE status = 'Successful'), 0),
    ROUND(COUNT(*)::numeric / SUM(COUNT(*)) OVER (PARTITION BY txn_date), 4)
FROM core.fact_transactions
WHERE txn_date IN (SELECT txn_date FROM affected_dates)
GROUP BY txn_date, channel;
COMMIT;
