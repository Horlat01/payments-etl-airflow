"""
payments_daily_etl: daily batch ETL for NairaFlow gateway settlement files.

    simulate_gateway_drop ─► wait_for_file ─► extract (bash) ─► transform_validate (python)
        ─► load_warehouse (bash+psql) ─► [build_marts: kpis | channels | merchants | fraud]
        ─► post_load_dq (sql) ─► publish_summary (python) ─► cleanup (bash)

Design notes
- Every task is idempotent and keyed on the logical date {{ ds }}, so retries,
  reruns and backfills (catchup=True) are safe.
- Business logic lives in versioned scripts (scripts/, etl/, sql/), not in the DAG,
  so the exact same steps run locally via scripts/run_pipeline.sh and in CI tests.
- Data-quality gates fail fast: transform raises on bad batches, and
  post_load_checks.sql RAISEs on reconciliation errors.

Target: Apache Airflow 2.10.x (TaskFlow API).
"""
from __future__ import annotations

import json
import logging
import os
import sys
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup

PROJECT_ROOT = os.environ.get("PROJECT_ROOT", "/opt/airflow/project")
DATA_DIR = os.environ.get("DATA_DIR", f"{PROJECT_ROOT}/data")
SIMULATE_SOURCE = os.environ.get("SIMULATE_SOURCE", "true").lower() == "true"
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

log = logging.getLogger(__name__)


def notify_failure(context):
    """Failure callback. Swap the log line for Slack/Teams/email in production."""
    ti = context["task_instance"]
    log.error("ALERT: %s.%s failed for ds=%s (try %s). Log: %s",
              ti.dag_id, ti.task_id, context["ds"], ti.try_number, ti.log_url)


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": notify_failure,
}

BASH_ENV = {"PROJECT_ROOT": PROJECT_ROOT, "DATA_DIR": DATA_DIR}


def bash(task_id: str, cmd: str, **kw) -> BashOperator:
    # Trailing space stops Airflow treating a command ending in ".sh" as a Jinja template file.
    return BashOperator(task_id=task_id, bash_command=f"cd {PROJECT_ROOT} && {cmd} ",
                        env=BASH_ENV, append_env=True, **kw)


@dag(
    dag_id="payments_daily_etl",
    description="Gateway settlement file -> validated warehouse fact -> marts + fraud alerts",
    schedule="0 2 * * *",                       # 02:00 Lagos time, after the gateway's 01:00 drop
    start_date=pendulum.datetime(2026, 11, 1, tz="Africa/Lagos"),
    catchup=True,
    max_active_runs=1,                          # staging table is shared; keep runs serial
    default_args=default_args,
    dagrun_timeout=timedelta(hours=3),
    tags=["fintech", "payments", "etl", "data-quality"],
    doc_md=__doc__,
)
def payments_daily_etl():

    @task(task_id="simulate_gateway_drop")
    def simulate_gateway_drop(ds: str | None = None) -> str:
        """Dev/demo only: stands in for the payment gateway's SFTP drop."""
        if not SIMULATE_SOURCE:
            return "skipped (SIMULATE_SOURCE=false)"
        from etl.simulate_source import landing_path, write_landing
        if os.path.exists(landing_path(ds)) or os.path.exists(f"{DATA_DIR}/raw/{ds}"):
            return "already delivered"
        return write_landing(ds)

    def _file_arrived(ds: str, **_) -> bool:
        compact = ds.replace("-", "")
        landing = f"{DATA_DIR}/landing/gateway_txns_{compact}.csv"
        raw_dir = f"{DATA_DIR}/raw/{ds}"
        # arrived = file + checksum present, or already extracted on a previous run
        return (os.path.exists(landing) and os.path.exists(landing + ".md5")) or os.path.isdir(raw_dir)

    wait_for_file = PythonSensor(
        task_id="wait_for_file",
        python_callable=_file_arrived,
        op_kwargs={"ds": "{{ ds }}"},
        mode="reschedule",            # frees the worker slot between pokes
        poke_interval=5 * 60,
        timeout=4 * 60 * 60,
        soft_fail=False,
    )

    extract = bash("extract", "bash scripts/extract.sh {{ ds }}")

    @task(task_id="transform_validate")
    def transform_validate(ds: str | None = None) -> dict:
        from etl.transform import run
        report = run(ds)            # raises DataQualityError -> task fails, nothing loads
        log.info("DQ report: %s", json.dumps(report, indent=2))
        return {k: report[k] for k in ("rows_in", "rows_valid", "rows_rejected", "reject_rate",
                                       "late_arriving_rows", "tpv_successful_ngn")}

    load = bash("load_warehouse", "bash scripts/load.sh {{ ds }}")

    with TaskGroup("build_marts", tooltip="Rebuild marts for dates touched by this batch") as marts:
        for name in ("mart_daily_kpis", "mart_channel_daily", "mart_merchant_daily", "mart_fraud_alerts"):
            bash(name, f"bash scripts/run_sql.sh marts/{name}.sql {{{{ ds }}}}")

    post_load_dq = bash(
        "post_load_dq",
        "bash scripts/run_sql.sh dq/post_load_checks.sql {{ ds }} "
        "expected_rows={{ ti.xcom_pull(task_ids='transform_validate')['rows_valid'] }}",
    )

    @task(task_id="publish_summary")
    def publish_summary(metrics: dict, ds: str | None = None) -> str:
        """Post a run summary. Logged here; wire to Slack/email via an Airflow connection."""
        msg = (f"✅ payments_daily_etl {ds}: {metrics['rows_valid']:,} txns loaded, "
               f"{metrics['rows_rejected']} quarantined ({metrics['reject_rate']:.2%}), "
               f"{metrics['late_arriving_rows']} late-arriving, "
               f"TPV ₦{metrics['tpv_successful_ngn']:,.0f}")
        log.info(msg)
        return msg

    cleanup = bash("cleanup", "bash scripts/cleanup.sh {{ ds }}")

    metrics = transform_validate()
    simulate_gateway_drop() >> wait_for_file >> extract >> metrics >> load >> marts >> post_load_dq
    post_load_dq >> publish_summary(metrics) >> cleanup


payments_daily_etl()
