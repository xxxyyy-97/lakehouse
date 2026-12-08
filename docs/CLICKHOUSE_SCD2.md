path: ~/projects/lakehouse/docs/CLICKHOUSE_SCD2.md
description:
SCD Type 2 поверх CDC журнала. Таблица версий, view с valid_from/valid_to,
автообновление через refreshable materialized view.


----------

## DDL таблицы версий, view и MV

```bash
cat docker/init/clickhouse/04-scd2.sql
```
```sql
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
        kafka_offset,
        kafka_ts,
        s3_ts,
        s3_file,
        now64(3) AS ingest_ts
  FROM  lake.v_orders_hist
 WHERE  kafka_offset > (SELECT coalesce(max(kafka_offset), -1) FROM lake.orders_versions)
   AND  op IN ('I', 'U', 'D', 'R')
 ORDER  BY id, kafka_offset;
```

Цепочка автоматического обновления:
PG commit → Debezium → Kafka → S3 sink (≤2s) → orders_hist (S3 engine)
→ v_orders_hist (VIEW) → orders_versions_mv (REFRESH EVERY 2 SECOND APPEND)
→ orders_versions (ReplacingMergeTree) → v_orders_scd2 (VIEW FINAL + lead)

Максимальная задержка от коммита до SCD2: ~5 секунд.
Ручное вмешательство не требуется для первоначального создания объектов.

Интервалы закрытые `[valid_from, valid_to]` благодаря `lead(valid_from - 1ms)`.
BETWEEN работает без дублей на границах. Sentinel: 2299-12-31 (лимит DateTime64(3) в CH 25.8).

Запросы:
```sql
-- Текущее состояние
SELECT * FROM lake.v_orders_scd2 WHERE is_current = 1 AND is_deleted = 0;

-- Состояние на момент времени
SELECT * FROM lake.v_orders_scd2
WHERE toDateTime64('2026-12-05 13:00:00', 3, 'UTC') BETWEEN valid_from AND valid_to
  AND is_deleted = 0;
```
[SMOKE_TEST](static/SMOKE_TEST.md)