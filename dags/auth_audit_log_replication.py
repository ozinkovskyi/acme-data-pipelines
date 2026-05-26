"""
Replicate auth-svc audit_log table (Postgres) into Snowflake every 15 minutes.
Security team's compliance audits depend on this lag being predictable.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator


default_args = {
    "owner": "security-data",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": True,
    "email": ["security@acmeworkflow.example"],
    "sla": timedelta(minutes=20),  # 15-min schedule + 5-min slack
}

with DAG(
    dag_id="auth_audit_log_replication",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["acme", "security", "compliance"],
) as dag:
    extract = PostgresOperator(
        task_id="extract_audit_log",
        postgres_conn_id="auth_svc_replica",
        sql="sql/extract_audit_log.sql",
        params={"window_minutes": 15},
    )

    load = SnowflakeOperator(
        task_id="load_audit_log",
        snowflake_conn_id="snowflake_warehouse",
        sql="sql/insert_audit_log.sql",
    )

    extract >> load
