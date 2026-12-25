CREATE TABLE IF NOT EXISTS metric.state
(
    stream LowCardinality(String),  -- 'orders' / 'payments'
    ts     DateTime64(3, 'UTC'),    -- момент снапшота
    state  LowCardinality(String),  -- 'живой' / 'удалён' / 'история'
    cnt    Int64,
    kafka_offset    Int64
)
ENGINE = MergeTree
ORDER BY (stream, state);

CREATE MATERIALIZED VIEW IF NOT EXISTS metric.state_mv
REFRESH EVERY 1 MINUTE -- без append идет полная замена данных
TO metric.state AS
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
