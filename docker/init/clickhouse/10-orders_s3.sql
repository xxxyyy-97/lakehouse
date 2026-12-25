-- демо-таблица над Iceberg/Parquet (перенесено из clickhouse-init)
CREATE TABLE IF NOT EXISTS lake.orders_s3
(
    order_id   Int64,
    customer   String,
    order_date Date32,
    amount     Float64
)
ENGINE = S3('http://minio:9000/warehouse/demo/orders-*/data/*.parquet', 'Parquet');
