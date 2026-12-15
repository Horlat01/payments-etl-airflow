# ⚙️ Payments ETL Pipeline — Airflow · Python · Bash · SQL

![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-pandas-3776AB?logo=python&logoColor=white)
![Bash](https://img.shields.io/badge/Bash-scripts-4EAA25?logo=gnubash&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Tests](https://img.shields.io/badge/tests-21%20passing-brightgreen)

A production-style daily batch pipeline for a Nigerian payments company. Each night the payment gateway drops a **messy settlement file**. The pipeline verifies it, cleans and validates it, quarantines bad rows, loads it idempotently into a **PostgreSQL star schema**, rebuilds analytics marts, raises **rules-based fraud alerts**, and reconciles everything before declaring success.

> I tested it end to end on a **45-day backfill (67,000+ transactions)** against PostgreSQL 16, including reruns, corrupt files and missing files. Sample output: [`docs/sample_report.txt`](docs/sample_report.txt)

---

## 🏗 Architecture

```mermaid
flowchart LR
    GW[(Payment gateway<br/>daily CSV + .md5)] -->|landing/| S{{wait_for_file<br/>PythonSensor}}
    S --> E[extract.sh<br/>checksum · schema · immutable raw/]
    E --> T[transform.py<br/>clean · dedupe · 12 row rules<br/>3 batch DQ gates]
    T -->|rejects/| Q[(quarantine<br/>+ reason)]
    T -->|processed/| L[load.sh<br/>psql bulk copy → staging<br/>UPSERT → core.fact]
    L --> M1[mart_daily_kpis]
    L --> M2[mart_channel_daily]
    L --> M3[mart_merchant_daily]
    L --> M4[mart_fraud_alerts]
    M1 & M2 & M3 & M4 --> DQ[post_load_checks.sql<br/>reconciliation]
    DQ --> P[publish_summary] --> C[cleanup.sh<br/>gzip · retention]
```

**Airflow DAG `payments_daily_etl`** — runs at 02:00 Lagos time, with `catchup=True` for backfills, 2 retries with exponential backoff, a failure-alert callback and a reschedule-mode sensor.

## 🧰 What each technology does

| Layer | Tech | Responsibility |
|---|---|---|
| Orchestration | **Apache Airflow** | Scheduling, dependencies, retries, sensors, task groups, XCom (passes the row count to the DQ step), backfills |
| File handling | **Bash** | Arrival check, MD5 verification, schema-drift guard, immutable raw zone, bulk load via `psql \copy`, retention and gzip, log rotation |
| Transformation | **Python (pandas)** | Standardises casing and whitespace, maps gateway status codes, converts kobo to naira, removes duplicates, runs 12 row-level rules, applies batch-level gates, writes a DQ report |
| Warehouse | **SQL (PostgreSQL)** | Star schema (`dim_customer`, `dim_merchant`, `dim_date`, `fact_transactions`), idempotent `UPSERT`, marts using window functions, fraud rules, `DO`-block assertions |
| Quality | **pytest + SQL** | 21 unit tests, plus post-load reconciliation in the database |
| Delivery | **Docker Compose, GitHub Actions** | Local Airflow stack. CI runs the tests and a real 3-day pipeline against a Postgres service container |

## ✅ Data-quality design

**Row level** (bad rows are quarantined to `rejects/<ds>/` with a reason):
`missing_customer_id` · `unknown_customer` · `bad_timestamp` · `timestamp_out_of_window` · `non_positive_amount` · `amount_above_limit` · `invalid_channel` · `invalid_txn_type` · `invalid_status` · `missing_merchant_for_payment` · `unknown_merchant` · duplicates

**Batch level** (the task fails and nothing loads): a minimum row count, a maximum reject rate of 5% and a maximum duplicate rate of 3%. All three are configurable in `.env`.

**Post-load** (`sql/dq/post_load_checks.sql`): the file-to-fact row reconciliation, orphan foreign keys, mart TPV equal to fact TPV, and a plausible success-rate range.

Every run writes a JSON DQ report into `audit.pipeline_runs` (JSONB) for trend monitoring. [Example](docs/sample_dq_report.json).

## 🔁 Idempotency & late data

- **Raw zone is immutable.** Re-delivery of a different file for the same day is refused unless `FORCE=1`.
- **`ON CONFLICT (txn_id) DO UPDATE`.** Reruns never duplicate rows, and a later file can update a payment's status (for example, a reversal).
- **Late-arriving records** (about 1% of rows timestamped the previous day) land in the correct `txn_date`. The marts rebuild **every date the batch touched**, not just `ds`.
- Tested: rerunning a day leaves fact rows, alerts and TPV totals unchanged.

## 🚨 Fraud rules (`mart.fraud_alerts`)
| Rule | Logic |
|---|---|
| `high_risk_score` | Gateway risk score ≥ 85 |
| `new_account_big_ticket` | Account < 14 days old **and** amount > ₦100k |
| `velocity` | ≥ 5 transactions by one customer within 60 minutes (`COUNT(*) OVER (... RANGE INTERVAL '60 minutes' PRECEDING)`) |

## 📊 Sample output (`make report`)
```
=== Channel failure rate (whole period) ===
 channel | txns  | failure_pct
 USSD    | 13855 |        8.29
 POS     | 14065 |        4.43
 Web     |  4287 |        3.94
 App     | 35096 |        2.55

=== Fraud alerts by rule ===
 velocity               |    225 | 3,746,170
 high_risk_score        |    178 | 12,165,040
 new_account_big_ticket |     70 | 11,052,390
```

## ▶️ Run it

### Option A — Full Airflow stack (Docker)
```bash
git clone https://github.com/<you>/payments-etl-airflow.git && cd payments-etl-airflow
cp .env.example .env
echo "AIRFLOW_UID=$(id -u)" >> .env      # Linux only: avoids file-permission issues
docker compose up airflow-init           # migrates Airflow DB, creates admin user, builds warehouse
docker compose up -d
```
Open **http://localhost:8080** (airflow / airflow) and unpause `payments_daily_etl`. It backfills from 1 Nov 2026. To query the warehouse, connect DBeaver or Power BI to `localhost:5432`, database `warehouse`, user and password `etl`.

### Option B — No Airflow (any machine with Postgres)
The DAG calls the same scripts, so you can run the whole pipeline from the shell:
```bash
export PGHOST=localhost PGUSER=etl PGPASSWORD=etl PGDATABASE=warehouse
pip install -r requirements-dev.txt
make test                                   # 21 unit tests
INIT=1 bash scripts/run_pipeline.sh 2026-11-01 2026-11-14   # 14-day backfill
make report
```

## 📁 Structure
```
├── dags/payments_daily_etl.py     # Airflow DAG (TaskFlow API + BashOperator + sensor + TaskGroup)
├── etl/
│   ├── simulate_source.py         # fake gateway: realistic dirty daily files + md5
│   ├── transform.py               # clean, validate, quarantine, DQ report
│   └── config.py                  # paths + DQ thresholds (env-overridable)
├── scripts/                       # Bash: extract, load, run_sql, init_warehouse, cleanup, run_pipeline, report
├── sql/
│   ├── ddl/                       # schemas, star schema, marts, audit, calendar
│   ├── load/                      # dimension + fact upserts
│   ├── marts/                     # KPIs, channels, merchants, fraud alerts
│   └── dq/post_load_checks.sql    # reconciliation assertions
├── tests/                         # pytest (transform rules, simulator, bash extract)
├── docker/ + docker-compose.yaml  # Airflow 2.10 + Postgres 16
└── .github/workflows/ci.yml       # tests + end-to-end run on every push
```

---
**Author:** _Abdullah Olatunji_ · [LinkedIn](https://linkedin.com/in/www.linkedin.com/in/abdullah-olatunji) · [Portfolio](https://horlat01.github.io)
