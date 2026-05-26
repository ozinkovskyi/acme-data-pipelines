# Data contracts

## Producer (us) → Consumer (downstream) contract

For every warehouse table we produce, the contract is:

1. **Schema** — columns and types are documented in this repo + reflected in the actual table
2. **Freshness SLA** — how fresh consumers can assume the data is
3. **Backfill behavior** — does the producer overwrite history?

## Tables we produce

### `warehouse.fact_runs`

- Schema: `(run_id, workflow_id, org_id, status, triggered_by, started_at, completed_at, duration_ms, error_message, created_at, updated_at)`
- Freshness: ≤ 1h 15min from `completed_at`
- Backfill: never overwrites a successfully-loaded row's `created_at`; `updated_at` reflects last upsert

### `warehouse.daily_billing_summary`

- Schema: `(ds, org_id, run_count, paid_runs, gross_revenue_usd, net_revenue_usd)`
- Freshness: by 04:30 UTC for previous day (`ds`)
- Backfill: SQL is fully deterministic given input data; re-running same `ds` produces same row

### `features.user_runs_last_7d`

- Schema: `(user_id, ds, value, created_at)`
- Freshness: by 02:30 UTC for previous day
- Backfill: `created_at` reflects when the value was computed — important for audit ("when did the model see this?")

## Breaking schema changes

If you must change a column type or drop a column:

1. Announce in `#data-platform` 2 weeks ahead
2. Add new column alongside old one in the producer
3. Migrate consumers one at a time
4. Drop old column

The cost of getting this wrong is "the finance dashboard breaks at 6am on Monday morning". Worth the process.
