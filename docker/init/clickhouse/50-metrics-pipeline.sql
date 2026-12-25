CREATE TABLE IF NOT EXISTS metric.pipeline
(
    stream          LowCardinality(String),  -- 'orders' / 'payments'
    kafka_partition Int32,
    kafka_offset    Int64,                    -- макс. смещение батча по партиции
    batch_ts        DateTime64(3, 'UTC'),     -- момент загрузки батча = ingest_ts
    lag_fresh       Float64,                  -- лаг самой свежей транзакции батча, сек
    lag_worst       Float64,                  -- лаг самой старой строки батча, сек
    rows_cnt        UInt64
)
ENGINE = ReplacingMergeTree(batch_ts)
ORDER BY (stream, kafka_partition);

CREATE MATERIALIZED VIEW IF NOT EXISTS metric.pipeline_orders_mv
TO metric.pipeline AS
SELECT
    'lake.orders_versions'      AS stream,
    ingest_ts                   AS batch_ts,
    kafka_partition,
    max(kafka_offset)           AS kafka_offset,
    toFloat64(min(ingest_ts - valid_from)) AS lag_fresh,
    toFloat64(max(ingest_ts - valid_from)) AS lag_worst,
    count()                     AS rows_cnt
FROM lake.orders_versions
GROUP BY stream, batch_ts, kafka_partition;

CREATE MATERIALIZED VIEW IF NOT EXISTS metric.pipeline_payments_mv
TO metric.pipeline AS
SELECT
    'lake.payments_versions'    AS stream,
    ingest_ts                   AS batch_ts,
    kafka_partition,
    max(kafka_offset)           AS kafka_offset,
    toFloat64(min(ingest_ts - valid_from)) AS lag_fresh,
    toFloat64(max(ingest_ts - valid_from)) AS lag_worst,
    count()                     AS rows_cnt
FROM lake.payments_versions
GROUP BY stream, batch_ts, kafka_partition;
