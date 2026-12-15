-- =====================================================================
-- Warehouse DDL (PostgreSQL). Idempotent: safe to run on every deploy.
--   staging  -> raw-ish landing tables, truncated each run
--   core     -> conformed dimensions + transaction fact (source of truth)
--   mart     -> aggregated, analyst-facing tables (dashboards read these)
--   audit    -> pipeline run log + data-quality metrics
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS audit;

-- ---------- staging
CREATE TABLE IF NOT EXISTS staging.transactions (
    txn_id        TEXT,
    customer_id   TEXT,
    merchant_id   TEXT,
    txn_ts        TIMESTAMP,
    txn_date      DATE,
    txn_type      TEXT,
    channel       TEXT,
    amount_ngn    NUMERIC(14,2),
    fee_ngn       NUMERIC(12,2),
    status        TEXT,
    risk_score    NUMERIC(5,1),
    is_high_risk  SMALLINT,
    batch_date    DATE
);

CREATE TABLE IF NOT EXISTS staging.customers (
    customer_id TEXT, signup_date TIMESTAMP, state TEXT, age INT, gender TEXT,
    kyc_tier INT, acquisition_channel TEXT, primary_device TEXT
);
CREATE TABLE IF NOT EXISTS staging.merchants (
    merchant_id TEXT, merchant_name TEXT, category TEXT, state TEXT, onboarded_date DATE
);

-- ---------- core dimensions
CREATE TABLE IF NOT EXISTS core.dim_customer (
    customer_id          TEXT PRIMARY KEY,
    signup_date          TIMESTAMP NOT NULL,
    state                TEXT,
    age                  INT,
    gender               TEXT,
    kyc_tier             INT CHECK (kyc_tier IN (1,2,3)),
    acquisition_channel  TEXT,
    primary_device       TEXT,
    updated_at           TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS core.dim_merchant (
    merchant_id     TEXT PRIMARY KEY,
    merchant_name   TEXT NOT NULL,
    category        TEXT NOT NULL,
    state           TEXT,
    onboarded_date  DATE,
    updated_at      TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS core.dim_date (
    date_key     DATE PRIMARY KEY,
    year         INT,
    month        INT,
    month_name   TEXT,
    day_of_week  INT,
    day_name     TEXT,
    is_weekend   BOOLEAN,
    is_month_end_week BOOLEAN
);

-- ---------- core fact
CREATE TABLE IF NOT EXISTS core.fact_transactions (
    txn_id        TEXT PRIMARY KEY,
    customer_id   TEXT NOT NULL REFERENCES core.dim_customer(customer_id),
    merchant_id   TEXT REFERENCES core.dim_merchant(merchant_id),
    txn_ts        TIMESTAMP NOT NULL,
    txn_date      DATE NOT NULL,
    txn_type      TEXT NOT NULL,
    channel       TEXT NOT NULL,
    amount_ngn    NUMERIC(14,2) NOT NULL CHECK (amount_ngn > 0),
    fee_ngn       NUMERIC(12,2) NOT NULL DEFAULT 0,
    status        TEXT NOT NULL CHECK (status IN ('Successful','Failed','Reversed')),
    risk_score    NUMERIC(5,1),
    is_high_risk  BOOLEAN NOT NULL DEFAULT FALSE,
    batch_date    DATE NOT NULL,           -- which file delivered it (lineage)
    loaded_at     TIMESTAMP NOT NULL DEFAULT now(),
    updated_at    TIMESTAMP NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_fact_txn_date     ON core.fact_transactions (txn_date);
CREATE INDEX IF NOT EXISTS ix_fact_customer_ts  ON core.fact_transactions (customer_id, txn_ts);
CREATE INDEX IF NOT EXISTS ix_fact_batch        ON core.fact_transactions (batch_date);

-- ---------- marts
CREATE TABLE IF NOT EXISTS mart.daily_kpis (
    txn_date            DATE PRIMARY KEY,
    total_txns          INT,
    successful_txns     INT,
    success_rate        NUMERIC(6,4),
    tpv_ngn             NUMERIC(16,2),
    fee_revenue_ngn     NUMERIC(14,2),
    avg_ticket_ngn      NUMERIC(12,2),
    active_customers    INT,
    new_customers_transacting INT,
    high_risk_txns      INT,
    refreshed_at        TIMESTAMP DEFAULT now()
);

CREATE TABLE IF NOT EXISTS mart.channel_daily (
    txn_date      DATE,
    channel       TEXT,
    total_txns    INT,
    failed_txns   INT,
    failure_rate  NUMERIC(6,4),
    tpv_ngn       NUMERIC(16,2),
    share_of_txns NUMERIC(6,4),
    refreshed_at  TIMESTAMP DEFAULT now(),
    PRIMARY KEY (txn_date, channel)
);

CREATE TABLE IF NOT EXISTS mart.merchant_daily (
    txn_date        DATE,
    merchant_id     TEXT,
    merchant_name   TEXT,
    category        TEXT,
    txns            INT,
    gmv_ngn         NUMERIC(16,2),
    unique_customers INT,
    rank_in_category INT,
    refreshed_at    TIMESTAMP DEFAULT now(),
    PRIMARY KEY (txn_date, merchant_id)
);

CREATE TABLE IF NOT EXISTS mart.fraud_alerts (
    alert_id      BIGSERIAL PRIMARY KEY,
    txn_date      DATE NOT NULL,
    txn_id        TEXT NOT NULL,
    customer_id   TEXT NOT NULL,
    rule_name     TEXT NOT NULL,
    rule_detail   TEXT,
    amount_ngn    NUMERIC(14,2),
    created_at    TIMESTAMP DEFAULT now(),
    UNIQUE (txn_id, rule_name)
);

-- ---------- audit
CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id          BIGSERIAL PRIMARY KEY,
    ds              DATE NOT NULL,
    step            TEXT NOT NULL,
    status          TEXT NOT NULL,
    rows_in         INT,
    rows_valid      INT,
    rows_rejected   INT,
    reject_rate     NUMERIC(7,5),
    details         JSONB,
    logged_at       TIMESTAMP NOT NULL DEFAULT now()
);
