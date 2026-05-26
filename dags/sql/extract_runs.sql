-- Extract finished runs from the last {{ params.window_hours }} hours.
-- Lands in a staging table for Snowflake to ingest via COPY.
COPY (
    SELECT
        id            AS run_id,
        workflow_id,
        org_id,
        status,
        triggered_by,
        started_at,
        completed_at,
        duration_ms,
        error_message
    FROM workflows.runs
    WHERE completed_at >= NOW() - INTERVAL '{{ params.window_hours }} hour'
      AND status IN ('succeeded', 'failed')
) TO PROGRAM 'aws s3 cp - s3://acme-warehouse-stage/runs/{{ ts_nodash }}.csv'
WITH (FORMAT csv, HEADER true);
