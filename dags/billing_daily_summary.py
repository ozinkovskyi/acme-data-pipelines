"""
Compute daily per-org billing rollups from the run table + Stripe webhook
events. Output: snowflake.warehouse.daily_billing_summary.

Runs at 04:00 UTC daily — late enough that yesterday's events are settled,
early enough to be ready for the 06:00 finance team standup.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.operators.python import PythonOperator


def alert_if_anomaly(**context) -> None:
    """If yesterday's revenue differs from 7-day rolling avg by >25%, alert finance."""
    from libs.alerts import maybe_alert_finance
    ds = context["ds"]
    maybe_alert_finance(ds)


default_args = {
    "owner": "finance-data",
    "retries": 1,
    "retry_delay": timedelta(minutes=30),
    "email": ["finance-data@acmeworkflow.example"],
    "email_on_failure": True,
}

with DAG(
    dag_id="billing_daily_summary",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 4 * * *",
    catchup=True,
    max_active_runs=1,
    tags=["acme", "billing", "daily"],
) as dag:
    rollup = SnowflakeOperator(
        task_id="rollup",
        snowflake_conn_id="snowflake_warehouse",
        sql="sql/billing_daily_rollup.sql",
        params={"ds": "{{ ds }}"},
    )

    anomaly_check = PythonOperator(
        task_id="anomaly_check",
        python_callable=alert_if_anomaly,
    )

    rollup >> anomaly_check
