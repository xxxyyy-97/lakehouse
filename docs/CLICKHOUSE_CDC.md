path: ~/projects/s3/docs/CLICKHOUSE_CDC.md
descripton:
Чтение CDC журнала из MinIO через ClickHouse S3 engine.


----------

## Демо-таблица над Iceberg Parquet

```bash
cat docker/init/clickhouse/01-orders_s3.sql
```
```sql
-- демо-таблица над Iceberg/Parquet (перенесено из clickhouse-init)
CREATE TABLE IF NOT EXISTS lake.orders_s3
(
    order_id   Int64,
    customer   String,
    order_date Date32,
    amount     Float64
)
ENGINE = S3('http://minio:9000/warehouse/demo/orders-*/data/*.parquet', 'Parquet');
```

## Таблица CDC журнала

Создаётся вручную или через init-скрипт (если добавлен):

```sql
CREATE TABLE IF NOT EXISTS lake.orders_hist (...)
ENGINE = S3('http://minio:9000/warehouse/cdc/orders_hist/app.public.orders/partition=*/*.json',
            'JSONEachRow')
SETTINGS use_hive_partitioning = 0;
```

`use_hive_partitioning = 0` обязателен: путь содержит `partition=0`,
но это DefaultPartitioner от Confluent, а не hive-партиционирование.
Без этого setting ClickHouse требует колонку `partition` в схеме.

S3 engine не поддерживает MATERIALIZED/ALIAS колонки.
Вычисляемые поля (op, deleted, commit_ts) реализованы через VIEW:

## Views

```sql
CREATE VIEW lake.v_orders_hist AS
SELECT *,
    multiIf(op_raw='u','U',op_raw='d','D',op_raw='r','R','I') AS op,
    if(coalesce(is_deleted,'false')='true',1,0) AS deleted,
    fromUnixTimestamp64Milli(coalesce(commit_ts_ms,0)) AS commit_ts
FROM lake.orders_hist;

CREATE VIEW lake.v_orders_current AS
SELECT id, customer_id, amount, status, updated_at
FROM (
    SELECT *, row_number() OVER (PARTITION BY id
        ORDER BY src_lsn DESC NULLS LAST, kafka_offset DESC) AS rn
    FROM lake.v_orders_hist
) WHERE rn = 1 AND op != 'D';
```