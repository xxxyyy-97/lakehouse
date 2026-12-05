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
    kafka_offset    Int64
)
ENGINE = ReplacingMergeTree(kafka_offset)
ORDER BY (id, valid_from);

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
    kafka_offset
FROM lake.orders_versions FINAL;

-- Автообновление: каждую минуту дописывает новые версии из CDC журнала
CREATE MATERIALIZED VIEW IF NOT EXISTS lake.orders_versions_mv
REFRESH EVERY 1 MINUTE APPEND TO lake.orders_versions AS
SELECT 
    id, 
    customer_id,
    amount,
    status,
    updated_at,
    deleted AS is_deleted, 
    commit_ts AS valid_from, 
    src_lsn,
    src_xid,
    kafka_partition,
    kafka_offset
FROM lake.v_orders_hist
WHERE op IN ('I', 'U', 'D', 'R')
ORDER BY id, kafka_offset;
