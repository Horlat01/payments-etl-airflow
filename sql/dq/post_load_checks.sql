-- Post-load data-quality assertions. Any failure RAISEs, which makes psql exit
-- non-zero (ON_ERROR_STOP) and fails the Airflow task.
-- psql variables can't be referenced inside $$ blocks, so pass ds via a GUC.
SELECT set_config('etl.ds', :'ds', false);
SELECT set_config('etl.expected_rows', :'expected_rows', false);

DO $$
DECLARE
    v_ds        date    := current_setting('etl.ds')::date;
    v_expected  int     := current_setting('etl.expected_rows')::int;
    v_loaded    int;
    v_orphans   int;
    v_fact_tpv  numeric;
    v_mart_tpv  numeric;
    v_bad_rate  int;
BEGIN
    -- 1. reconciliation: every clean row from the file is in the fact table
    SELECT COUNT(*) INTO v_loaded FROM core.fact_transactions WHERE batch_date = v_ds;
    IF v_loaded < v_expected THEN
        RAISE EXCEPTION 'DQ FAIL reconciliation: expected % rows for batch %, found %', v_expected, v_ds, v_loaded;
    END IF;

    -- 2. referential integrity on the optional merchant key
    SELECT COUNT(*) INTO v_orphans
    FROM core.fact_transactions f LEFT JOIN core.dim_merchant m USING (merchant_id)
    WHERE f.batch_date = v_ds AND f.merchant_id IS NOT NULL AND m.merchant_id IS NULL;
    IF v_orphans > 0 THEN
        RAISE EXCEPTION 'DQ FAIL orphan merchants: % rows', v_orphans;
    END IF;

    -- 3. mart reconciles to fact (TPV for ds)
    SELECT COALESCE(SUM(amount_ngn), 0) INTO v_fact_tpv
    FROM core.fact_transactions WHERE txn_date = v_ds AND status = 'Successful';
    SELECT COALESCE(tpv_ngn, -1) INTO v_mart_tpv FROM mart.daily_kpis WHERE txn_date = v_ds;
    IF v_mart_tpv IS NULL OR abs(v_fact_tpv - v_mart_tpv) > 0.01 THEN
        RAISE EXCEPTION 'DQ FAIL mart reconciliation: fact TPV % vs mart TPV %', v_fact_tpv, v_mart_tpv;
    END IF;

    -- 4. sanity: success rate within plausible bounds
    SELECT COUNT(*) INTO v_bad_rate FROM mart.daily_kpis
    WHERE txn_date = v_ds AND (success_rate < 0.80 OR success_rate > 1);
    IF v_bad_rate > 0 THEN
        RAISE EXCEPTION 'DQ FAIL success rate out of bounds on %', v_ds;
    END IF;

    RAISE NOTICE 'DQ PASS for %: % rows, TPV %', v_ds, v_loaded, v_fact_tpv;
END $$;
