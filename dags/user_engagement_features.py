"""
Daily user-engagement feature computation feeding the ML feature store.
Outputs:
  - snowflake.features.user_runs_last_7d
  - snowflake.features.user_pause_rate_last_30d
  - snowflake.features.user_distinct_workflows_last_90d
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator


default_args = {
    "owner": "growth-data",
    "retries": 2,
    "retry_delay": timedelta(minutes=15),
}

with DAG(
    dag_id="user_engagement_features",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["acme", "ml-features", "daily"],
) as dag:
    runs_7d = SnowflakeOperator(
        task_id="user_runs_last_7d",
        snowflake_conn_id="snowflake_warehouse",
        sql="sql/feat_user_runs_7d.sql",
    )

    pause_rate_30d = SnowflakeOperator(
        task_id="user_pause_rate_last_30d",
        snowflake_conn_id="snowflake_warehouse",
        sql="sql/feat_user_pause_rate_30d.sql",
    )

    distinct_workflows_90d = SnowflakeOperator(
        task_id="user_distinct_workflows_last_90d",
        snowflake_conn_id="snowflake_warehouse",
        sql="sql/feat_user_distinct_workflows_90d.sql",
    )

    [runs_7d, pause_rate_30d, distinct_workflows_90d]
