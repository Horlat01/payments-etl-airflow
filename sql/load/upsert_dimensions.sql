-- SCD Type 1 upsert of reference data from staging into core dimensions.
INSERT INTO core.dim_customer AS d
      (customer_id, signup_date, state, age, gender, kyc_tier, acquisition_channel, primary_device)
SELECT customer_id, signup_date, state, age, gender, kyc_tier, acquisition_channel, primary_device
FROM staging.customers
ON CONFLICT (customer_id) DO UPDATE SET
    state = EXCLUDED.state,
    kyc_tier = EXCLUDED.kyc_tier,
    primary_device = EXCLUDED.primary_device,
    updated_at = now()
WHERE (d.state, d.kyc_tier, d.primary_device)
      IS DISTINCT FROM (EXCLUDED.state, EXCLUDED.kyc_tier, EXCLUDED.primary_device);

INSERT INTO core.dim_merchant AS d (merchant_id, merchant_name, category, state, onboarded_date)
SELECT merchant_id, merchant_name, category, state, onboarded_date
FROM staging.merchants
ON CONFLICT (merchant_id) DO UPDATE SET
    merchant_name = EXCLUDED.merchant_name,
    category = EXCLUDED.category,
    state = EXCLUDED.state,
    updated_at = now()
WHERE (d.merchant_name, d.category, d.state)
      IS DISTINCT FROM (EXCLUDED.merchant_name, EXCLUDED.category, EXCLUDED.state);
