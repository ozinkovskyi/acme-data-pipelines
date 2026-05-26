MERGE INTO warehouse.fact_runs target
USING (
    SELECT
        $1::string AS run_id,
        $2::string AS workflow_id,
        $3::string AS org_id,
        $4::string AS status,
        $5::string AS triggered_by,
        $6::timestamp_tz AS started_at,
        $7::timestamp_tz AS completed_at,
        $8::number AS duration_ms,
        $9::string AS error_message
    FROM @acme_stage/runs/{{ ts_nodash }}.csv
        (FILE_FORMAT => warehouse.csv_format)
) source ON target.run_id = source.run_id
WHEN MATCHED THEN UPDATE SET
    status = source.status,
    completed_at = source.completed_at,
    duration_ms = source.duration_ms,
    error_message = source.error_message,
    updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    run_id, workflow_id, org_id, status, triggered_by,
    started_at, completed_at, duration_ms, error_message, created_at
) VALUES (
    source.run_id, source.workflow_id, source.org_id, source.status, source.triggered_by,
    source.started_at, source.completed_at, source.duration_ms, source.error_message, CURRENT_TIMESTAMP()
);
