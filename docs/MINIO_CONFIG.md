path: ~/projects/lakehouse/docs/MINIO_CONFIG.md
description:
Инициализация MinIO: контейнер minio-init дожидается старта сервера,
создаёт бакет warehouse и кладёт в него README.txt.
Бакет warehouse — общий для озерного пути (Iceberg/Trino)
и CDC-журналов (S3 sink → ClickHouse).


----------

## Контейнер minio-init

В compose сервис minio-init использует образ bitnamilegacy/minio —
тот же, что у самого minio: mc уже входит в этот образ, ставить
ничего не нужно. Скрипт смонтирован с хоста
(./scripts/minio-init.sh → /scripts/init.sh) и запускается
entrypoint'ом /bin/sh — бит исполнения на файле не требуется,
в отличие от render.sh и ch-query.sh (см. [BUILD](BUILD.md),
[CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md)).

Креды берутся из environment сервиса (MINIO_ROOT_USER /
MINIO_ROOT_PASSWORD) — те же значения, что и у сервера minio.

Зависимости через minio-init:
- connect не стартует, пока minio-init не завершился успешно
  (condition: service_completed_successfully) — sink-коннекторы
  пишут в cdc/*, и бакет должен существовать к моменту их
  применения;
- trino-init тоже ждёт minio-init: создание Iceberg-таблицы
  orders (см. [TRINO_CONFIG](TRINO_CONFIG.md)) пишет в этот бакет.

## minio-init.sh

```bash
cat docker/scripts/minio-init.sh
```
```bash
#!/bin/sh
set -eu

MC=$(command -v mc || echo /opt/bitnami/minio/bin/mc)

until $MC alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"; do
  echo "Waiting for MinIO..."
  sleep 2
done

$MC mb --ignore-existing local/warehouse

echo "MinIO bucket for Iceberg/Parquet" > /tmp/README.txt
$MC cp /tmp/README.txt local/warehouse/README.txt

echo "MinIO bucket initialized."
```

### Что делает скрипт

| Шаг | Команда | Назначение |
| --- | --- | --- |
| ожидание сервера | mc alias set local ... (until-цикл) | MinIO может стартовать позже init-контейнера; алиас local создаётся при первом успешном ответе, до 2 секунд между попытками |
| бакет | mc mb --ignore-existing local/warehouse | создание бакета warehouse; --ignore-existing делает шаг идемпотентным — повторный прогон на живом volume не падает |
| маркер | mc cp README.txt | файл MinIO bucket for Iceberg/Parquet в корне бакета — видимая проверка, что запись работает, и не-пустой бакет в UI |

## Как используется бакет

Один бакет warehouse обслуживает три независимых потока:

- озерный путь: Iceberg-данные Trino (demo/orders-*/data/*.parquet,
  см. [TRINO_CONFIG](TRINO_CONFIG.md), [ICEBERG_CONFIG](ICEBERG_CONFIG.md))
  и чтение тех же Parquet-файлов ClickHouse'ом
  (lake.orders_s3, [CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md));
- CDC-журналы: NDJSON-объекты S3 sink-коннекторов в
  cdc/orders_hist/... и cdc/payments_hist/..., которые читают
  S3-таблицы ClickHouse ([CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md));
- Iceberg CDC: Parquet-данные и метаданные таблиц
  iceberg/demo/orders_cdc и iceberg/demo/payments_cdc —
  пишет Iceberg sink-коннектор ([DEBEZIUM](DEBEZIUM.md)),
  читают Trino (catalog iceberg) и ClickHouse
  (Iceberg engine, lake.*_parquet).

Endpoint http://minio:9000/warehouse/ фигурирует в четырёх
местах: s3-minio.xml.tpl (ClickHouse), catalog-шаблоны Trino
(s3.endpoint), манифесты S3 sink'ов (store.url +
s3.bucket.name) и манифесты Iceberg sink'ов
(iceberg.catalog.s3.endpoint) — везде docker-сеть, не localhost.

Креды MinIO раздаются разным потребителям по-разному:
sink-коннекторы (обе пары) и ClickHouse получают их через
env/config provider из .env; Trino — из переменных каталога,
отрендеренных trino-config-init ([BUILD](BUILD.md),
[TRINO_CONFIG](TRINO_CONFIG.md)).