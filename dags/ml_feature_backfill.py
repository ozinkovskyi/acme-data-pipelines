"""
On-demand backfill for the ML feature store. Triggered manually via the
Airflow UI with a date range parameter. Computes daily features across
the supplied range and writes them with `created_at = backfill_ts`.

Runs are partitioned per-day; failures of one day don't block others.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator


default_args = {
    "owner": "ml-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=30),
}


with DAG(
    dag_id="ml_feature_backfill",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,  # on-demand only
    catchup=False,
    params={
        "start_date": "2026-01-01",
        "end_date": "2026-01-07",
        "features": ["user_runs_last_7d", "user_pause_rate_last_30d"],
    },
    tags=["acme", "ml-features", "backfill"],
) as dag:
    @task
    def days_in_range(**context) -> list[str]:
        from datetime import date, timedelta as td
        start = date.fromisoformat(context["params"]["start_date"])
        end = date.fromisoformat(context["params"]["end_date"])
        out = []
        cur = start
        while cur <= end:
            out.append(cur.isoformat())
            cur += td(days=1)
        return out

    days = days_in_range()

    SnowflakeOperator.partial(
        task_id="backfill_day",
        snowflake_conn_id="snowflake_warehouse",
        sql="sql/feature_backfill.sql",
    ).expand(params=[{"ds": d} for d in days.output])
