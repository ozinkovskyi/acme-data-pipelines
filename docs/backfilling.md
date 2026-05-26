# Backfilling

## Scheduled DAGs (catchup-enabled)

`billing_daily_summary` has `catchup=True` — if it's offline for 3 days then restarted, it will run the missed 3 days in chronological order. Use this for DAGs where each day is independent.

## DAGs that can't catchup

`workflows_runs_to_warehouse` has `catchup=False`. It uses a sliding window (`NOW() - INTERVAL 1 hour`), so catchup would re-extract the same data repeatedly. To backfill manually, use the on-demand backfill DAG approach.

## On-demand backfill DAG (`ml_feature_backfill`)

Used for feature recomputation when the SQL changes or when adding a new feature. Trigger from the Airflow UI:

1. DAGs → `ml_feature_backfill` → Trigger DAG w/ config
2. Provide JSON: `{"start_date": "2026-01-01", "end_date": "2026-02-01", "features": ["user_runs_last_7d"]}`
3. The dynamic task mapping expands one task per day; days run in parallel up to the pool concurrency limit

## Common mistake

Don't backfill **and** the scheduled DAG against the same dates at the same time. They'll both try to write to `features.*` and one will lose. Either:
- Pause the scheduled DAG before backfilling
- Backfill a date range that's strictly past the scheduled DAG's window
