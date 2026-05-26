# Pipeline patterns

## 1. Extract → Stage → Merge

The dominant pattern. Each DAG:

1. **Extract** from source (Postgres replica) into S3 staging
2. **Load** into Snowflake via `COPY INTO <stage>`
3. **Merge** the stage into the final fact table on the natural key

Why merge, not insert: Postgres replicas can occasionally repeat rows during replication catchup. The MERGE pattern handles that idempotently.

## 2. Daily features → Feature store

For ML features:

1. Compute the day's features in Snowflake (SQL)
2. Insert into `features.<feature_name>` with `(user_id, ds, value)` schema
3. The ML feature store (separate repo, [acme-ml-features](https://github.com/ozinkovskyi/acme-ml-features)) reads from `features.*` tables for serving

Backfills use the same SQL but with a parameterized `ds`. See `ml_feature_backfill.py`.

## 3. Time-windowed extracts

For hourly/15-min DAGs, extract uses a `WHERE completed_at >= NOW() - INTERVAL 'N'` rather than `WHERE completed_at BETWEEN <last_run_ts> AND <this_run_ts>`. This pattern is more robust to clock drift between Airflow and the source DB, at the cost of some duplicate work — the merge step de-duplicates.

## Anti-patterns

- **Don't COPY directly from source to destination without staging.** S3 stage is the audit trail.
- **Don't put business logic in Python; put it in SQL.** Easier to debug, runs in the warehouse where the data is, no per-row roundtrips.
- **Don't mark a task "success" before the data is queryable.** The MERGE step must be the last task in the chain — the readiness contract is "DAG green = data queryable".

## Migration to dbt for transformations (planned)

The SQL files under `dags/sql/` are growing. Migration target: dbt project under `transforms/`, with Airflow `DbtRunOperator` invoking it. Tracked in OPS-2055.
