CREATE TABLE IF NOT EXISTS lake.orders_hist
(
    op_raw          String,
    src_lsn         Nullable(Int64),
    commit_ts_ms    Nullable(Int64),
    src_xid         Nullable(Int64),
    is_deleted      Nullable(String),
    kafka_partition Int32,
    kafka_offset    Int64,
    id              Int64,
    customer_id     Nullable(Int64),
    amount          Nullable(Decimal(12,2)),
    status          Nullable(String),
    updated_at      Nullable(String),
    kafka_ts_ms     Nullable(Int64)   -- время извлечения из Kafka sink-воркером (epoch ms)
)
ENGINE = S3('http://minio:9000/warehouse/cdc/orders_hist/app.public.orders/partition=*/*.json', 'JSONEachRow')
SETTINGS use_hive_partitioning = 0;
