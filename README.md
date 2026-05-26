# acme-data-pipelines

Airflow DAGs for Acme analytics + ML feature backfill. Ingests from Postgres (read replica), transforms in dbt-style SQL, lands in Snowflake.

## DAGs

| DAG | Schedule | Owner |
|---|---|---|
| `workflows_runs_to_warehouse` | hourly | data-platform |
| `billing_daily_summary` | daily @ 04:00 | finance-data |
| `user_engagement_features` | daily @ 02:00 | growth-data |
| `auth_audit_log_replication` | every 15min | security-data |
| `ml_feature_backfill` | on-demand | ml-platform |

## Quickstart

```bash
poetry install
docker compose up -d airflow-webserver airflow-scheduler
open http://localhost:8080
```

## Docs

- [Pipeline patterns](./docs/patterns.md)
- [Backfilling](./docs/backfilling.md)
- [Data contracts](./docs/data-contracts.md)
