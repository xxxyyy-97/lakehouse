path: ~/projects/lakehouse/docs/TRINO_CONFIG.md
description:
Конфигурация и инициализация Trino: рендер каталогов
(hive с file-metastore на MinIO и iceberg с JDBC-каталогом на iceberg-db),
создание схемы iceberg.demo и демо-таблицы orders (Iceberg/Parquet).
Отдельно — hue-user-init: создание суперпользователя Hue.


----------

## Контейнеры

Три контейнера с разными образами и ролями:
- trino-config-init (образ lakehouse/render:local, см.
  [BUILD](BUILD.md)) рендерит /etc/trino/catalog/*.tpl в volume
  trino-catalog-runtime (→ /etc/trino/catalog) и завершается;
- trino монтирует volume read-only и не стартует, пока init
  не завершился (condition: service_completed_successfully);
  также ждёт iceberg-db (healthy) и minio (started);
- trino-init (образ trinodb/trino:latest) исполняет SQL из
  ./init/trino через trino CLI: сначала ждёт готовности сервера,
  затем выполняет файлы по алфавиту. Зависит от trino и
  minio-init (бакет warehouse должен существовать —
  [MINIO_CONFIG](MINIO_CONFIG.md)).

## trino-config-init.sh

```bash
cat docker/scripts/trino-config-init.sh
```
```bash
#!/bin/sh
set -eu

. /usr/local/bin/render.sh

rm -f /etc/trino/catalog/*.properties

for tpl in /templates/*.tpl; do
  out="/etc/trino/catalog/$(basename "$tpl" .tpl)"
  echo "Rendering $tpl -> $out"
  render "$tpl" "$out"
done

ls -la /etc/trino/catalog
```

Тот же шаблонизатор, что у ClickHouse и Hue: `. /usr/local/bin/render.sh`
(см. [BUILD](BUILD.md)). Отличие от clickhouse-config-init.sh —
строка rm -f /etc/trino/catalog/*.properties перед рендером:
volume trino-catalog-runtime персистентный, без очистки в нём
оставались бы каталоги от прошлого запуска, в том числе
переименованные/удалённые из репозитория. Источник истины —
репозиторий, volume — только рантайм.

## Каталог hive (file metastore)

```bash
cat docker/etc/trino/catalog/hive.properties.tpl
```
```bash
connector.name=hive
hive.metastore=file
hive.metastore.catalog.dir=s3://warehouse/_metastore/

fs.s3.enabled=true
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.aws-access-key=${MINIO_ROOT_USER}
s3.aws-secret-key=${MINIO_ROOT_PASSWORD}
s3.region=us-east-1
```

### Описание каталогов

| Каталог | connector | Metastore | Назначение |
| --- | --- | --- | --- |
| hive | hive | file: s3://warehouse/_metastore/ | классический каталог поверх MinIO; метаданные — файлы в бакете, внешняя БД не нужна |
| iceberg | iceberg | jdbc: iceberg-db (PostgreSQL) | основной каталог: Iceberg-таблицы с метаданными в iceberg-db и данными в warehouse |
| iceberg_hms (disabled) | iceberg | hive_metastore: thrift://impala-hms:9083 | резервный вариант с внешним HMS; в стенде контейнера impala-hms нет |

## Почему iceberg_hms отключён

Суффикс .disabled — часть механизма: glob /templates/*.tpl
не захватывает файл, рендер не происходит, каталог в Trino
не появляется. Файл намеренно оставлен в репозитории как
готовый вариант: чтобы включить, переименуй в .tpl и пересобери
конфиги (trino-config-init перезапустится при docker compose up).
Адрес impala-hms:9083 — от другого проекта; при включении
в стенде должен появиться контейнер с HMS на этом имени.

## Каталог iceberg (JDBC)

```bash
cat docker/etc/trino/catalog/iceberg.properties.tpl
```
```bash
connector.name=iceberg

iceberg.catalog.type=jdbc
iceberg.jdbc-catalog.driver-class=org.postgresql.Driver
iceberg.jdbc-catalog.connection-url=jdbc:postgresql://iceberg-db:5432/${TRINO_POSTGRES_DB}
iceberg.jdbc-catalog.connection-user=${TRINO_POSTGRES_USER}
iceberg.jdbc-catalog.connection-password=${TRINO_POSTGRES_PASSWORD}
iceberg.jdbc-catalog.default-warehouse-dir=s3://warehouse/
iceberg.jdbc-catalog.catalog-name=iceberg

iceberg.file-format=parquet

fs.s3.enabled=true
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.aws-access-key=${MINIO_ROOT_USER}
s3.aws-secret-key=${MINIO_ROOT_PASSWORD}
s3.region=us-east-1
```

Ключевые параметры:
- iceberg.catalog.type=jdbc — метаданные Iceberg хранятся
  в PostgreSQL (iceberg-db), а не в Hive Metastore:
  для dev-стенда это одна БД вместо отдельного HMS-сервиса;
- jdbc-catalog.default-warehouse-dir=s3://warehouse/ — данные
  Iceberg пишутся в бакет warehouse (создаёт minio-init,
  см. [MINIO_CONFIG](MINIO_CONFIG.md));
- iceberg.file-format=parquet — формат файлов таблиц;
- креды MinIO (${MINIO_ROOT_USER}/${MINIO_ROOT_PASSWORD})
  подставляются рендером из .env; Trino — единственный
  потребитель MinIO, у которого креды приходят через
  каталог-конфиг, а не через env контейнера.

Параллель с ClickHouse: lake.orders_s3 читает те же
Parquet-файлы по пути warehouse/demo/orders-*/data/*.parquet
([CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md)) — интероперабельность
озерного пути: Trino пишет, ClickHouse читает тот же бакет.

## trino-init.sh

```bash
cat docker/scripts/trino-init.sh
```
```bash
#!/bin/sh
set -eu

echo "Waiting for Trino..."
until trino --server http://trino:8080 --execute "SELECT 1" >/dev/null 2>&1; do
  sleep 3
done
echo "Trino is up."

for f in /scripts/sql/*.sql; do
  echo "=== $f ==="
  trino --server http://trino:8080 --file "$f"
done

echo "Trino init complete."
```

Двухфазный запуск: сначала until-цикл опрашивает сервер
(SELECT 1 через trino CLI — готовность координатора, не HTTP),
затем /scripts/sql/*.sql выполняются по алфавиту. Зависимость
от trino в compose — только condition: service_started
(healthcheck у trino нет), поэтому цикл ожидания в скрипте
обязателен.

## Схема iceberg.demo

```bash
cat docker/init/trino/01-iceberg-schema.sql
```
```sql
CREATE SCHEMA IF NOT EXISTS iceberg.demo
WITH (location = 's3://warehouse/demo');
```

CREATE SCHEMA ... WITH (location = 's3://warehouse/demo') —
таблицы схемы физически живут в этом префиксе бакета.
IF NOT EXISTS делает скрипт идемпотентным: повторный запуск
trino-init на живом стенде не падает.

## Демо-таблица orders

```bash
cat docker/init/trino/02-orders.sql
```
```sql
CREATE TABLE IF NOT EXISTS iceberg.demo.orders (
    order_id   BIGINT,
    customer   VARCHAR,
    order_date DATE,
    amount     DOUBLE
)
WITH (format = 'PARQUET');

INSERT INTO iceberg.demo.orders
SELECT * FROM (
    VALUES
        (1, 'alice', DATE '2026-11-22', 100.5),
        (2, 'bob',   DATE '2026-11-22', 55.0)
) AS t(order_id, customer, order_date, amount)
WHERE NOT EXISTS (SELECT 1 FROM iceberg.demo.orders LIMIT 1);
```

Идемпотентность таблицы — IF NOT EXISTS на CREATE и
WHERE NOT EXISTS на INSERT: сид вставляется только в пустую
таблицу. INSERT ... SELECT * FROM (VALUES ...) — трюк для
«INSERT только если пусто» одним стейтментом без хранимых
процедур (в Trino их нет).

Типы подобраны под чтение из ClickHouse:
BIGINT → Int64, DOUBLE → Float64, DATE → Date32
в lake.orders_s3 ([CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md)).
Схема orders (PG, CDC-путь) здесь не повторяется —
это независимая демо-таблица озерного пути.

Отдельный init-контейнер hue-user-init (образ gethue/hue)
создаёт суперпользователя Hue после готовности веб-сервера —
описание и cat: [HUE_CONFIG](HUE_CONFIG.md).