-- SCD2: таблица версий бизнес-атрибутов
CREATE TABLE IF NOT EXISTS lake.orders_versions
(
    id              Int64,
    customer_id     Nullable(Int64),
    amount          Nullable(Decimal(12,2)),
    status          Nullable(String),
    updated_at      Nullable(String),
    is_deleted      UInt8 DEFAULT 0,
    valid_from      DateTime64(3, 'UTC'),
    src_lsn         Nullable(Int64),
    src_xid         Nullable(Int64),
    kafka_partition Int32,
    kafka_offset    Int64,
    kafka_ts        DateTime64(3, 'UTC'),-- Nullable(Int64),   -- точка Kafka (из SMT)
    s3_ts           DateTime64(3, 'UTC'),-- Nullable(Int64),   -- точка Kafka (из SMT)
    s3_file         Nullable(String),
    ingest_ts       DateTime64(3, 'UTC') DEFAULT now64(3)   -- точка CH: момент вставки refresh'ем
)
ENGINE = ReplacingMergeTree(kafka_offset)
ORDER BY (id, valid_from);

CREATE MATERIALIZED VIEW IF NOT EXISTS lake.watermarks_orders_versions_mv
TO lake.watermarks AS
SELECT
    'lake.orders_versions' AS object_name,
    kafka_partition,
    max(kafka_offset) AS kafka_offset
FROM lake.orders_versions
GROUP BY kafka_partition;

-- SCD2 view: закрытые интервалы через lead(valid_from - 1ms)
CREATE VIEW IF NOT EXISTS lake.v_orders_scd2 AS
SELECT
    id,
    customer_id,
    amount,
    status,
    updated_at,
    valid_from,
    lead(valid_from - INTERVAL 1 MILLISECOND, 1, toDateTime64('2299-12-31 00:00:00', 3, 'UTC'))
        OVER (PARTITION BY id ORDER BY valid_from, kafka_offset) AS valid_to,
    valid_to = toDateTime64('2299-12-31 00:00:00', 3, 'UTC') AS is_current,
    is_deleted,
    src_lsn,
    src_xid,
    kafka_partition,
    kafka_offset,
    kafka_ts,
    s3_ts,
    s3_file,
    ingest_ts
FROM lake.orders_versions FINAL;

-- Автообновление: каждую минуту дописывает новые версии из CDC журнала

CREATE MATERIALIZED VIEW IF NOT EXISTS lake.orders_versions_mv
REFRESH EVERY 2 SECOND APPEND TO lake.orders_versions AS
SELECT
    h.id, h.customer_id, h.amount, h.status, h.updated_at,
    h.deleted AS is_deleted, h.commit_ts AS valid_from,
    h.src_lsn, h.src_xid, h.kafka_partition, h.kafka_offset,
    h.kafka_ts, h.s3_ts, h.s3_file, now64(3) AS ingest_ts
FROM lake.v_orders_hist AS h
LEFT JOIN
(
    SELECT kafka_partition, toNullable(kafka_offset) as kafka_offset
    FROM lake.watermarks FINAL
    WHERE object_name = 'lake.orders_versions'
) AS w ON h.kafka_partition = w.kafka_partition
WHERE h.kafka_offset > ifNull(w.kafka_offset, -1)
  AND h.op IN ('I', 'U', 'D', 'R')
ORDER BY h.id, h.kafka_offset;
