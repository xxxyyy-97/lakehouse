path: ~/projects/lakehouse/docs/CLICKHOUSE_CDC.md
description:
Чтение CDC журнала из MinIO через ClickHouse S3 engine.
Таблицы и views создаются init-скриптами при старте ClickHouse.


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

## Таблица CDC журнала (S3 engine, JSONEachRow)

```bash
cat docker/init/clickhouse/02-orders_hist.sql
```
```sql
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
```

`use_hive_partitioning = 0` обязателен: путь содержит `partition=0`,
но это DefaultPartitioner от Confluent, а не hive-партиционирование.
Без этого setting ClickHouse требует колонку `partition` в схеме.

S3 engine не поддерживает MATERIALIZED/ALIAS колонки.
Вычисляемые поля (op, deleted, commit_ts) реализованы через VIEW.

## Views (v_orders_hist, v_orders_current)

```bash
cat docker/init/clickhouse/03-views.sql
```
```sql
CREATE VIEW IF NOT EXISTS lake.v_orders_hist AS
SELECT *,
    multiIf(op_raw='u','U',op_raw='d','D',op_raw='r','R','I') AS op,
    if(coalesce(is_deleted,'false')='true',1,0) AS deleted,
    fromUnixTimestamp64Milli(coalesce(commit_ts_ms,0)) AS commit_ts,
    fromUnixTimestamp64Milli(coalesce(kafka_ts_ms,0)) AS kafka_ts,
    `_time` s3_ts,
    `_file` s3_file
FROM lake.orders_hist;

CREATE VIEW IF NOT EXISTS lake.v_orders_current AS
SELECT id, customer_id, amount, status, updated_at
FROM (
    SELECT *, row_number() OVER (PARTITION BY id ORDER BY src_lsn DESC NULLS LAST, kafka_offset DESC) AS rn
    FROM lake.v_orders_hist
) WHERE rn = 1 AND op != 'D';
```

`v_orders_hist` — все записи журнала + вычисляемые op/deleted/commit_ts.

`v_orders_current` — последняя версия каждой строки без удалённых.
Запросы к журналу делай через views, а не напрямую к orders_hist.