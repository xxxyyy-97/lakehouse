CREATE VIEW IF NOT EXISTS bi.v_watermark_metrics AS
SELECT object_name, kafka_partition, kafka_offset, updated_at
FROM metric.watermarks w final;


CREATE VIEW IF NOT EXISTS bi.v_pipeline_metrics AS
SELECT stream, kafka_partition, kafka_offset, batch_ts, lag_fresh, 
rows_cnt, dateDiff('second', batch_ts, now64(3)) AS data_age
FROM metric.pipeline p final;

CREATE VIEW IF NOT EXISTS bi.v_state_metrics AS
WITH (SELECT now64(3, 'UTC')) AS snap_ts
SELECT
    'lake.v_orders_scd2' AS stream,
    snap_ts AS ts,
    multiIf(is_current = 1 AND is_deleted = 1, 'удалён',
            is_current = 1, 'живой',
            'история') AS state,
    count() AS cnt,
    max(kafka_offset) as kafka_offset
FROM lake.v_orders_scd2
GROUP BY state
UNION ALL
SELECT
    'lake.v_payments_scd2',
    snap_ts,
    multiIf(is_current = 1 AND is_deleted = 1, 'удалён',
            is_current = 1, 'живой',
            'история') AS state,
    count(),
    max(kafka_offset)
FROM lake.v_payments_scd2
GROUP BY state;
