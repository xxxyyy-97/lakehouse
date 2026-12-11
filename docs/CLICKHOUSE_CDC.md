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
ОШИБКА ВЫПОЛНЕНИЯ КОМАНДЫ: [cat docker/init/clickhouse/02-orders_hist.sql] → cat: docker/init/clickhouse/02-orders_hist.sql: No such file or directory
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
ОШИБКА ВЫПОЛНЕНИЯ КОМАНДЫ: [cat docker/init/clickhouse/03-views.sql] → cat: docker/init/clickhouse/03-views.sql: No such file or directory
```

`v_orders_hist` — все записи журнала + вычисляемые op/deleted/commit_ts.

`v_orders_current` — последняя версия каждой строки без удалённых.
Запросы к журналу делай через views, а не напрямую к orders_hist.