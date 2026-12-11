path: ~/projects/lakehouse/docs/CLICKHOUSE_SCD2.md
description:
SCD Type 2 поверх CDC журнала. Таблица версий, view с valid_from/valid_to,
автообновление через refreshable materialized view.


----------

## DDL таблицы версий, view и MV

```bash
cat docker/init/clickhouse/05-scd2.sql
```
```sql
ОШИБКА ВЫПОЛНЕНИЯ КОМАНДЫ: [cat docker/init/clickhouse/05-scd2.sql] → cat: docker/init/clickhouse/05-scd2.sql: No such file or directory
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
[SMOKE_TEST](SMOKE_TEST.md)