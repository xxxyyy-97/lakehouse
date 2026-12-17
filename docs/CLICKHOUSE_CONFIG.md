path: ~/projects/lakehouse/docs/CLICKHOUSE_CONFIG.md
description:
ClickHouse-часть CDC pipeline: чтение CDC-журнала из MinIO через S3 engine,
общая таблица водяных знаков, инкрементальная загрузка в таблицы версий
и SCD2-витрины для orders и payments. Плюс таблицы Iceberg engine,
читающие CDC-таблицы Iceberg sink'ов напрямую (05-iceberg-tables.sql),
рендер s3-конфига clickhouse-config-init'ом и обёртка ch-query
для docker exec. Все объекты создаются init-скриптами при старте
ClickHouse, ручное вмешательство не требуется.


----------

Единая цепочка автоматического обновления (симметрична для orders и payments):
PG commit → Debezium → Kafka → S3 sink (≤2s) → *_hist (S3 engine)
→ v_*_hist (VIEW) → *_versions_mv (REFRESH EVERY 2 SECOND APPEND)
→ *_versions (ReplacingMergeTree) → v_*_scd2 (VIEW FINAL + lead).

Максимальная задержка от коммита до SCD2: ~5 секунд.

Инкрементальность держится на водяных знаках (файл 02): MV загрузки берёт
из lake.watermarks per-partitionный max(kafka_offset) для своего object_name
и пропускает только записи сверх воды — h.kafka_offset > ifNull(w.kafka_offset, -1),
пустая вода = читать всё с нуля. Файлы выполняются по алфавиту: сначала вода (02),
потом обвязка объектов (03, 04).

Конфигурация и скрипты делятся на три части: шаблон S3-конфига,
который рендерится при старте (ниже), init-SQL и обёртка ch-query
для ручных запросов.

Параллельный путь (файл 05): Iceberg-таблицы CDC коннекторов
(demo.orders_cdc, demo.payments_cdc) читаются напрямую
Iceberg engine'ом — без S3 engine, MV и водяных знаков:
актуальный снапшот перечитывается на каждом запросе.

## Конфигурация контейнеров

Два контейнера:
- clickhouse-config-init (образ lakehouse/render:local, см.
  [BUILD](BUILD.md)) рендерит /etc/clickhouse/*.tpl в volume
  clickhouse-config-runtime (→ /etc/clickhouse-server/config.d)
  и завершается;
- clickhouse монтирует этот volume read-only и не стартует,
  пока init не завершился успешно (condition:
  service_completed_successfully в compose).

## clickhouse-config-init.sh

```bash
cat docker/scripts/clickhouse-config-init.sh
```
```bash
#!/bin/sh
set -eu

. /usr/local/bin/render.sh

for tpl in /templates/*.tpl; do
  out="/etc/clickhouse-server/config.d/$(basename "$tpl" .tpl)"
  echo "Rendering $tpl -> $out"
  render "$tpl" "$out"
done

ls -la /etc/clickhouse-server/config.d
```

Тот же шаблонизатор, что у Trino и Hue: `. /usr/local/bin/render.sh`
и перебор /templates/*.tpl (см. [BUILD](BUILD.md)).
Имя выходного файла = имя шаблона без .tpl.

## s3-minio.xml.tpl

```bash
cat docker/etc/clickhouse/s3-minio.xml.tpl
```
```bash
<clickhouse>
    <s3>
        <minio_local>
            <endpoint>http://minio:9000/warehouse/</endpoint>
            <access_key_id>${MINIO_ROOT_USER}</access_key_id>
            <secret_access_key>${MINIO_ROOT_PASSWORD}</secret_access_key>
            <region>us-east-1</region>
        </minio_local>
    </s3>
</clickhouse>
```

### Описание шаблона

| Файл | Тип | Назначение | Обновление |
| --- | --- | --- | --- |
| s3-minio.xml | конфиг ClickHouse (config.d) | named collection minio_local: endpoint бакета warehouse и креды MinIO для движков S3 | рендерится при каждом старте init-контейнера |

## Демо-таблица над Iceberg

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

### Описание orders_s3

| Объект | Тип | Назначение | Место в ETL | Обновление |
| --- | --- | --- | --- | --- |
| lake.orders_s3 | S3 engine, Parquet | демо-чтение Parquet-файлов Iceberg из MinIO напрямую ClickHouse-ом | озерный путь, вне CDC-цепочки | статичен; данные пишет Trino, не этот скрипт |

Единственный объект файла с CDC не связан: orders_s3 смотрит на те же Parquet-файлы
Iceberg-таблицы orders, которые пишет Trino (см. [TRINO_CONFIG](TRINO_CONFIG.md)).
Нужен для проверки интероперабельности озерного пути (Trino пишет —
ClickHouse читает тот же бакет) и тестов S3 engine.

## Общая таблица водяных знаков

```bash
cat docker/init/clickhouse/02-watermarks.sql
```
```sql
-- Единая вода для всех инкрементальных объектов
CREATE TABLE IF NOT EXISTS lake.watermarks
(
    object_name     LowCardinality(String),   -- целевой объект: 'orders_versions', ...
    kafka_partition Int32,
    kafka_offset    Int64,
    updated_at      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(kafka_offset)
ORDER BY (object_name, kafka_partition);
```

### Описание watermarks

| Объект | Тип | Назначение | Обновление |
| --- | --- | --- | --- |
| lake.watermarks | ReplacingMergeTree(kafka_offset), ORDER BY (object_name, kafka_partition) | единая вода для всех инкрементальных объектов: per-partitionный офсет последней учтённой записи | пишется MV-ами из файлов 03 и 04; читается MV загрузки каждого объекта через FINAL |

Строка keyed на пару (object_name, kafka_partition). ReplacingMergeTree(kafka_offset)
при коллизии ключа оставляет строку с большим kafka_offset — вода монотонна.
Таблица одна на все объекты: новый CDC-объект добавляет только свой MV-«сниматель»
воды со своим object_name.

## Обвязка загрузки orders

```bash
cat docker/init/clickhouse/03-orders_hist.sql
```
```sql
-- CDC журнал заказов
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

-- View журнала заказов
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

--Вода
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

-- Автообновление версий: каждые 2 секунды дописывает новые версии из CDC журнала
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
```

### Описание процесса

| Объект | Тип | Назначение | Место в ETL | Обновление |
| --- | --- | --- | --- | --- |
| lake.orders_hist | S3 engine, JSONEachRow | сырой CDC-журнал orders: NDJSON-объекты из MinIO | вход инкремента: Kafka → sink → MinIO → CH | пассивно: дописывает sink |
| lake.v_orders_hist | VIEW | вычисляемые поля над журналом: op (I/U/D/R), deleted, commit_ts, kafka_ts, s3_ts, s3_file | между журналом и MV загрузки | пересчёт на чтении |
| lake.v_orders_current | VIEW | последняя версия каждой строки (row_number по src_lsn DESC, kafka_offset DESC), op != 'D' | демо/отладочный слой, вне основной цепочки | пересчёт на чтении |
| lake.orders_versions | ReplacingMergeTree(kafka_offset), ORDER BY (id, valid_from) | таблица версий бизнес-атрибутов для SCD2 | приёмник MV загрузки | дописывается refresh'ем MV |
| lake.watermarks_orders_versions_mv | MV TO lake.watermarks | снимает воду: max(kafka_offset) по партициям orders_versions | после orders_versions | пишет при каждом refresh |
| lake.orders_versions_mv | MV REFRESH EVERY 2 SECOND APPEND | инкрементальная загрузка: записи журнала сверх воды, op IN ('I','U','D','R') | v_orders_hist → orders_versions | авто-refresh каждые 2 секунды |
| lake.v_orders_scd2 | VIEW | SCD2-витрина: FINAL + lead → valid_to, is_current, is_deleted | выходной слой ETL | пересчёт на чтении |

`use_hive_partitioning = 0` обязателен: путь содержит `partition=0`,
но это DefaultPartitioner от Confluent, а не hive-партиционирование.
Без этого setting ClickHouse требует колонку `partition` в схеме.

S3 engine не поддерживает MATERIALIZED/ALIAS колонки.
Вычисляемые поля (op, deleted, commit_ts) реализованы через VIEW.

Запросы к журналу делай через views, а не напрямую к orders_hist.

Схема журнала соответствует выходу sink-коннектора: после transforms
записи плоские, поля op_raw/src_lsn/commit_ts_ms/src_xid/is_deleted
добавлены rename-проходом, kafka_offset/partition — meta-проходом,
kafka_ts_ms — ts-проходом (см. [DEBEZIUM](DEBEZIUM.md)).

Механика SCD2:
- valid_from = commit_ts из Debezium, valid_to = lead(valid_from - 1ms):
  интервалы закрытые `[valid_from, valid_to]`, BETWEEN работает без дублей на границах;
- is_current = 1 у версии с sentinel-концом 2299-12-31
  (лимит DateTime64(3) в CH 25.8);
- DELETE не удаляет версии, а пишет надгробие is_deleted=1;
- ReplacingMergeTree(kafka_offset) + FINAL дают одну версию на (id, valid_from)
  при повторных refresh'ах.

Запросы:
```sql
-- Текущее состояние
SELECT * FROM lake.v_orders_scd2 WHERE is_current = 1 AND is_deleted = 0;

-- Состояние на момент времени
SELECT * FROM lake.v_orders_scd2
WHERE toDateTime64('2026-12-05 13:00:00', 3, 'UTC') BETWEEN valid_from AND valid_to
  AND is_deleted = 0;
```

## Обвязка загрузки payments

```bash
cat docker/init/clickhouse/04-payments_hist.sql
```
```sql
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
CREATE MATERIALIZED VIEW IF NOT EXISTS lake.watermarks_payments_versions_mv
TO lake.watermarks AS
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
    FROM lake.watermarks FINAL
    WHERE object_name = 'lake.payments_versions'
) AS w ON h.kafka_partition = w.kafka_partition
WHERE h.kafka_offset > ifNull(w.kafka_offset, -1)
  AND h.op IN ('I', 'U', 'D', 'R')
ORDER BY h.id, h.kafka_offset;
```

### Описание процесса

| Объект | Тип | Назначение | Место в ETL | Обновление |
| --- | --- | --- | --- | --- |
| lake.payments_hist | S3 engine, JSONEachRow | сырой CDC-журнал payments: NDJSON-объекты из MinIO | вход инкремента: Kafka → sink → MinIO → CH | пассивно: дописывает sink |
| lake.v_payments_hist | VIEW | те же вычисляемые поля, что у v_orders_hist | между журналом и MV загрузки | пересчёт на чтении |
| lake.payments_versions | ReplacingMergeTree(kafka_offset), ORDER BY (id, valid_from), PARTITION BY toYYYYMM(valid_from) | таблица версий бизнес-атрибутов для SCD2 | приёмник MV загрузки | дописывается refresh'ем MV |
| lake.watermarks_payments_versions_mv | MV TO lake.watermarks | снимает воду: object_name = 'lake.payments_versions' | после payments_versions | пишет при каждом refresh |
| lake.payments_versions_mv | MV REFRESH EVERY 2 SECOND APPEND | инкрементальная загрузка: записи журнала сверх per-partitionной воды, op IN ('I','U','D','R') | v_payments_hist → payments_versions | авто-refresh каждые 2 секунды |
| lake.v_payments_scd2 | VIEW | SCD2-витрина: FINAL + lead → valid_to, is_current, is_deleted | выходной слой ETL | пересчёт на чтении |

Ключевые отличия payments от orders:

- топик app.public.payments четырёхпартиционный, ключ — пара (id, user_id):
  и журнальный путь `partition=*`, и per-partitionная вода из файла 02 обязательны
  — у orders топик однопартиционный, и JOIN воды вырождается в одну строку;
- payments_versions партиционирована по месяцу valid_from:
  при росте объёма старые месяцы можно дропать без перезаливки;
- аналога v_orders_current нет — актуальное состояние читается
  через `v_payments_scd2 WHERE is_current = 1 AND is_deleted = 0`.

```sql
SELECT id, user_id, status, valid_from, valid_to, kafka_partition
FROM lake.v_payments_scd2
WHERE is_current = 1 AND is_deleted = 0
ORDER BY kafka_partition;
```

## Таблицы Iceberg engine над CDC-таблицами

```bash
cat docker/init/clickhouse/05-iceberg-tables.sql
```
```sql
CREATE TABLE lake.orders_parquet
ENGINE = Iceberg('http://minio:9000/warehouse/iceberg/demo/orders_cdc/');

CREATE TABLE lake.payments_parquet
ENGINE = Iceberg('http://minio:9000/warehouse/iceberg/demo/payments_cdc/');
```

### Описание orders_parquet и payments_parquet

| Объект | Тип | Назначение | Место в ETL | Обновление |
| --- | --- | --- | --- | --- |
| lake.orders_parquet | Iceberg engine | CDC-журнал orders: Iceberg-таблица demo.orders_cdc, читается по пути метаданных в MinIO | путь Trino/CH, вне SCD2-цепочки | данные — без REFRESH: снапшот перечитывается на каждом запросе |
| lake.payments_parquet | Iceberg engine | то же для demo.payments_cdc | то же | то же |

Креды в DDL не указываются: сервер берёт их из конфига
(S3-настройки в /etc/clickhouse-server/config.d, рендерит
clickhouse-config-init). Схема тоже не объявляется — типы
читаются из метаданных Iceberg-таблицы.

Отличие от lake.orders_s3 (S3 engine с glob data/*.parquet):
- glob-скан читает файлы мимо метаданных Iceberg: нет
  снапшотов, нет delete-файлов, схема прилипает к списку
  файлов. Для CDC-журнала коннектора это опасно: перезапись
  или компакция сломают картину (дубликаты, «живые» удалённые
  строки). orders_s3 безопасен лишь потому, что его таблица
  Trino append-only и вне CDC;
- Iceberg engine читает актуальный снапшот через metadata/:
  новые события видны на каждом запросе без REFRESH,
  латентность та же, что у Trino (insert 10–25 c, u/d до
  ~55 c, см. [DEBEZIUM](DEBEZIUM.md)).

SYSTEM REFRESH TABLE lake.orders_parquet нужен только после
эволюции схемы таблицы — данные он не затрагивает.

Типы на стенде: commit_ts_ms — Int64 (epoch ms), читаемое
время — toDateTime64(commit_ts_ms / 1000, 3); kafka_ts_ms —
сразу DateTime64; updated_at — varchar (колонка PG без
триггера, реальное время изменения — commit_ts_ms,
см. [DEBEZIUM](DEBEZIUM.md)).

## ch-query.sh — обёртка над clickhouse-client

```bash
cat docker/scripts/ch-query.sh
```
```bash
#!/bin/sh
set -eu

RAW=0
case "$1" in
  --raw|-r) RAW=1; shift ;;
esac

SQL="$*"

if [ "$RAW" -eq 0 ]; then
  case "$SQL" in
    *FORMAT\ *|*FORMAT\t*|*format\ *) ;;
    *) SQL="$SQL FORMAT PrettyCompact" ;;
  esac
fi

clickhouse-client \
  --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" \
  --multiquery \
  --query "$SQL"
```

## Использование ch-query

Скрипт смонтирован в контейнер clickhouse как `/usr/local/bin/ch-query`
(volumes сервиса clickhouse в compose). Креды берутся из
\$CLICKHOUSE_USER / \$CLICKHOUSE_PASSWORD (env контейнера).

**Один запрос (авто FORMAT PrettyCompact):**
```bash
docker exec -it clickhouse ch-query 'SELECT count() FROM lake.v_orders_hist'
```
**Несколько запросов (--raw отключает авто FORMAT):**
```bash
docker exec -it clickhouse ch-query --raw \
  "SELECT count() AS hist_rows FROM lake.v_orders_hist;
   SELECT count() AS scd2_rows FROM lake.v_orders_scd2;"
```
**Явный FORMAT (автоподстановка пропускается):**
```bash
docker exec -it clickhouse ch-query 'SELECT * FROM lake.v_orders_scd2 FORMAT Vertical'
```
SQL всегда в кавычках — иначе shell разобьёт на аргументы по пробелам.

## Healthcheck

Скрипт используется в healthcheck сервиса clickhouse:
```yaml
healthcheck:
  test: ["CMD-SHELL", "ch-query --raw 'SELECT 1'"]
```

> [!WARNING]
> Скрипт монтируется с хоста, а не копируется в образ: бит исполнения
> обязателен и в рабочей копии, и в git-индексе (иначе fresh clone
> в CI соберёт контейнер без исполняемого /usr/local/bin/ch-query).
> Все три команды — из директории docker/:
> ```bash
> chmod +x scripts/ch-query.sh
> git add scripts/ch-query.sh
> git update-index --chmod=+x scripts/ch-query.sh
> ```

Сквозная проверка этой цепочки: [SMOKE_TEST](SMOKE_TEST.md).