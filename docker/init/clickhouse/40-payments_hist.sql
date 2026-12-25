-- CDC журнал платежей
CREATE TABLE IF NOT EXISTS lake.payments_hist
(
    op_raw          String,
    src_lsn         Nullable(Int64),
    commit_ts_ms    Nullable(Int64),
    src_xid         Nullable(Int64),
    is_deleted      Nullable(String),
    kafka_partition Int32,
    kafka_offset    Int64,
    id              Int64,
    user_id         Nullable(Int64),
    amount          Nullable(Decimal(12,2)),
    currency        Nullable(String),
    status          Nullable(String),
    updated_at      Nullable(String),
    kafka_ts_ms     Nullable(Int64)
)
ENGINE = S3('http://minio:9000/warehouse/cdc/payments_hist/app.public.payments/partition=*/*.json', 'JSONEachRow')
SETTINGS use_hive_partitioning = 0;

-- View журнала (те же вычисляемые поля, что у orders)
CREATE VIEW IF NOT EXISTS lake.v_payments_hist AS
SELECT *,
    multiIf(op_raw='u','U',op_raw='d','D',op_raw='r','R','I') AS op,
    if(coalesce(is_deleted,'false')='true',1,0) AS deleted,
    fromUnixTimestamp64Milli(coalesce(commit_ts_ms,0)) AS commit_ts,
    fromUnixTimestamp64Milli(coalesce(kafka_ts_ms,0)) AS kafka_ts,
    `_time` s3_ts,
    `_file` s3_file
FROM lake.payments_hist;

-- SCD2: таблица версий
CREATE TABLE IF NOT EXISTS lake.payments_versions
(
    id              Int64,
    user_id         Nullable(Int64),
    amount          Nullable(Decimal(12,2)),
    currency        Nullable(String),
    status          Nullable(String),
    updated_at      Nullable(String),
    is_deleted      UInt8 DEFAULT 0,
    valid_from      DateTime64(3, 'UTC'),
    src_lsn         Nullable(Int64),
    src_xid         Nullable(Int64),
    kafka_partition Int32,
    kafka_offset    Int64,
    kafka_ts        DateTime64(3, 'UTC'),
    s3_ts           DateTime64(3, 'UTC'),
    s3_file         Nullable(String),
    ingest_ts       DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(kafka_offset)
ORDER BY (id, valid_from)
PARTITION BY toYYYYMM(valid_from);

-- Вода: пер-партиционная, та же общая таблица
CREATE MATERIALIZED VIEW IF NOT EXISTS metric.watermarks_payments_versions_mv
TO metric.watermarks AS
SELECT
    'lake.payments_versions' AS object_name,
    kafka_partition,
    max(kafka_offset) AS kafka_offset
FROM lake.payments_versions
GROUP BY kafka_partition;

-- SCD2 view
CREATE VIEW IF NOT EXISTS lake.v_payments_scd2 AS
SELECT
    id, user_id, amount, currency, status, updated_at, valid_from,
    lead(valid_from - INTERVAL 1 MILLISECOND, 1, toDateTime64('2299-12-31 00:00:00', 3, 'UTC'))
        OVER (PARTITION BY id ORDER BY valid_from, kafka_offset) AS valid_to,
    valid_to = toDateTime64('2299-12-31 00:00:00', 3, 'UTC') AS is_current,
    is_deleted, src_lsn, src_xid, kafka_partition, kafka_offset,
    kafka_ts, s3_ts, s3_file, ingest_ts
FROM lake.payments_versions FINAL;

-- Автообновление версий: каждые 2 секунды дописывает новые версии из CDC журнала
CREATE MATERIALIZED VIEW IF NOT EXISTS lake.payments_versions_mv
REFRESH EVERY 2 SECOND APPEND TO lake.payments_versions AS
SELECT
    h.id, h.user_id, h.amount, h.currency, h.status, h.updated_at,
    h.deleted AS is_deleted, h.commit_ts AS valid_from,
    h.src_lsn, h.src_xid, h.kafka_partition, h.kafka_offset,
    h.kafka_ts, h.s3_ts, h.s3_file, now64(3) AS ingest_ts
FROM lake.v_payments_hist AS h
LEFT JOIN
(
    SELECT kafka_partition, toNullable(kafka_offset) as kafka_offset
    FROM metric.watermarks FINAL
    WHERE object_name = 'lake.payments_versions'
) AS w ON h.kafka_partition = w.kafka_partition
WHERE h.kafka_offset > ifNull(w.kafka_offset, -1)
  AND h.op IN ('I', 'U', 'D', 'R')
ORDER BY h.id, h.kafka_offset;
