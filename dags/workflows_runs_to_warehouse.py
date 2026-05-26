"""
Hourly export of finished workflow runs from the Acme Postgres replica
into Snowflake.warehouse.fact_runs. Idempotent via run_id natural key.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.operators.empty import EmptyOperator


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": True,
    "email": ["data-platform@acmeworkflow.example"],
}

with DAG(
    dag_id="workflows_runs_to_warehouse",
    description="Hourly export of acme run table -> snowflake.warehouse.fact_runs",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["acme", "warehouse", "hourly"],
) as dag:
    start = EmptyOperator(task_id="start")

    extract = PostgresOperator(
        task_id="extract_runs",
        postgres_conn_id="acme_postgres_replica",
        sql="sql/extract_runs.sql",
        params={"window_hours": 1},
    )

    load = SnowflakeOperator(
        task_id="load_into_snowflake",
        snowflake_conn_id="snowflake_warehouse",
        sql="sql/upsert_fact_runs.sql",
    )

    end = EmptyOperator(task_id="end")

    start >> extract >> load >> end
