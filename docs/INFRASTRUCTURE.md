path: ~/projects/lakehouse/docs/INFRASTRUCTURE.md
description:
Обзор стенда: как ходят данные, состав сервисов и init-контейнеров,
compose-файл, переменные окружения. Детали конфигурации каждого
сервиса — в отдельных документах (карта ссылок в конце).


----------

## Как ходят данные

Три независимых потребителя одного источника PostgreSQL.

CDC-путь (транзакционные витрины):
PG (logical replication) → Debezium source-коннекторы
→ Kafka topics app.public.orders (1 партиция) и app.public.payments (4 партиции)
→ S3 sink → MinIO (NDJSON-журналы cdc/orders_hist и cdc/payments_hist)
→ ClickHouse (S3 engine + refreshable MV)
→ SCD2-витрины v_orders_scd2 и v_payments_scd2.

Iceberg-путь (CDC в open table format):
те же Kafka topics → Iceberg sink-коннекторы (iceberg-orders-sink, iceberg-payments-sink)
→ Iceberg-таблицы demo.orders_cdc и demo.payments_cdc:
метаданные — JDBC catalog в iceberg-db, данные — Parquet в MinIO (префикс iceberg/ бакета warehouse)
→ чтение через Trino (catalog iceberg) и ClickHouse (Iceberg engine: lake.orders_parquet, lake.payments_parquet).
Append-only журнал: каждое событие — новая строка (r — снапшот, c — insert, u — update, d — delete).
См. [DEBEZIUM](DEBEZIUM.md), [ICEBERG_CONFIG](ICEBERG_CONFIG.md),
[CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md).

Озерный путь (аналитика):
тот же PG (init-снапшот) → Iceberg-таблица в MinIO
(JDBC catalog в iceberg-db) → запросы через Trino → UI в Hue.

Сеть: все сервисы в одной docker-сети lakehouse,
общаются по именам сервисов (kafka:9092, minio:9000,
iceberg-db:5432). Наружу торчат только UI и клиенты:
порты из таблицы ниже.

## Состав стенда

| Сервис | Образ | Порт на хосте | Назначение | Документ |
| --- | --- | --- | --- | --- |
| source | postgres:17 | 5433 | CDC-источник, БД app | [SOURCE_CONFIG](SOURCE_CONFIG.md) |
| kafka | confluentinc/cp-kafka:7.7.1 | 29092 | KRaft-брокер: orders — 1 партиция, payments — 4 | [DEBEZIUM](DEBEZIUM.md) |
| connect | lakehouse/connect:local | 8083 | Kafka Connect REST | [BUILD](BUILD.md), [DEBEZIUM](DEBEZIUM.md) |
| kafka-ui | ghcr.io/kafbat/kafka-ui:latest | 8085 | Web UI Kafka + Connect | — |
| minio | bitnamilegacy/minio | 9000,9001 | S3-хранилище | [MINIO_CONFIG](MINIO_CONFIG.md) |
| iceberg-db | postgres:17 | нет | JDBC Iceberg catalog + Hue metadata | [ICEBERG_CONFIG](ICEBERG_CONFIG.md) |
| trino | trinodb/trino:latest | 8080 | Trino | [TRINO_CONFIG](TRINO_CONFIG.md) |
| hue | gethue/hue:latest | 8888 | Hue | [HUE_CONFIG](HUE_CONFIG.md) |
| clickhouse | clickhouse/clickhouse-server:25.8 | 8123,9002 | ClickHouse | [CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md) |
| superset | lakehouse/superset:local | 8088 | BI-дашборды поверх ClickHouse | [SUPERSET_CONFIG](SUPERSET_CONFIG.md) |
| jikkou | streamthoughts/jikkou:latest | нет (tools profile) | GitOps-управление коннекторами | [JIKKOU_CONFIG](JIKKOU_CONFIG.md) |
| victoria-metrics | victoriametrics/victoria-metrics | 8428 | TSDB метрик | [MONITORING](MONITORING.md) |
| vmagent | victoriametrics/vmagent | 8429 | Скрейп метрик → VM | [MONITORING](MONITORING.md) |
| loki | grafana/loki | 3100 | Хранилище логов | [MONITORING](MONITORING.md) |
| cadvisor | gcr.io/cadvisor/cadvisor | 8081 | Метрики контейнеров | [MONITORING](MONITORING.md) |
| alloy | grafana/alloy | — | Сбор логов → Loki | [MONITORING](MONITORING.md) |
| grafana | grafana/grafana | 3000 | Дашборды и UI | [MONITORING](MONITORING.md) |

## Init-контейнеры (запускаются один раз)

| Сервис | Что делает | Документ |
| --- | --- | --- |
| minio-init | создание бакета warehouse | [MINIO_CONFIG](MINIO_CONFIG.md) |
| trino-config-init | рендеринг catalog/*.tpl в runtime-том (render.sh) | [TRINO_CONFIG](TRINO_CONFIG.md), [BUILD](BUILD.md) |
| clickhouse-config-init | рендеринг config.d/s3-minio.xml.tpl (render.sh) | [CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md), [BUILD](BUILD.md) |
| hue-config-init | рендеринг hue.ini.tpl (render.sh) | [HUE_CONFIG](HUE_CONFIG.md), [BUILD](BUILD.md) |
| trino-init | создание схемы iceberg и демо-таблицы orders | [TRINO_CONFIG](TRINO_CONFIG.md) |
| hue-user-init | создание суперпользователя Hue | [HUE_CONFIG](HUE_CONFIG.md) |
| superset-init | создание админа Superset и импорт дашборд-бандла | [SUPERSET_CONFIG](SUPERSET_CONFIG.md) |
| iceberg-db init | 01-iceberg-jdbc.sql, 02-hue-db | [ICEBERG_CONFIG](ICEBERG_CONFIG.md) |
| source init | роль debezium, таблицы orders/payments, grants | [SOURCE_CONFIG](SOURCE_CONFIG.md) |

## Шаблон переменных окружения

```bash
cat docker/.env.example
```
```bash
SOURCE_DB_USER=postgres
SOURCE_DB_PASSWORD=postgres
SOURCE_DB_NAME=app
SOURCE_DB_PORT=5433

SOURCE_DEBEZIUM_USER=debezium
SOURCE_DEBEZIUM_PASSWORD=dbz

MINIO_ROOT_USER=minio
MINIO_ROOT_PASSWORD=minio12345
MINIO_DEFAULT_BUCKETS=warehouse

TRINO_POSTGRES_DB=iceberg
TRINO_POSTGRES_USER=iceberg
TRINO_POSTGRES_PASSWORD=iceberg
TRINO_WAREHOUSE_SCHEME=s3

HUE_DB_USER=hue
HUE_DB_PASSWORD=hue
HUE_DB_NAME=hue

HUE_ADMIN_USER=admin
HUE_ADMIN_PASSWORD=admin12345
HUE_ADMIN_EMAIL=admin@example.com

CLICKHOUSE_USER=ch
CLICKHOUSE_PASSWORD=ch12345
CLICKHOUSE_DB=lake

KAFKA_CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk

# for change run: openssl rand -hex 32
HUE_SECRET_KEY=change-me-0123456789abcdef0123456789

# openssl rand -base64 42
SUPERSET_SECRET_KEY=nw62Wud/ByzOvhchAsSN0ECrc7uBpN9qXkA34JUIeFPpIoznxnzwQ602

SUPERSET_ADMIN_USER=admin
SUPERSET_ADMIN_PASSWORD=admin12345
SUPERSET_ADMIN_FIRST_NAME=firstname
SUPERSET_ADMIN_LAST_NAME=lastname
SUPERSET_ADMIN_EMAIL=email@example.com

GRAFANA_ADMIN_USER=admin
GRAFANA_ADMIN_PASSWORD=admin12345
```

## Переменные окружения

| Переменная | Кто читает | Назначение |
| --- | --- | --- |
| POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB | source, iceberg-db | суперпользователь и имя БД каждого PostgreSQL-контейнера; для iceberg-db совпадает с TRINO_POSTGRES_* (см. [ICEBERG_CONFIG](ICEBERG_CONFIG.md)) |
| SOURCE_DEBEZIUM_USER / SOURCE_DEBEZIUM_PASSWORD | source (init), connect | роль Debezium для logical replication ([SOURCE_CONFIG](SOURCE_CONFIG.md), [DEBEZIUM](DEBEZIUM.md)) |
| TRINO_POSTGRES_USER / TRINO_POSTGRES_PASSWORD / TRINO_POSTGRES_DB | iceberg-db, trino, connect | подключение iceberg-каталога: Trino и Iceberg sink-коннекторы; значения дублируются в env iceberg-db — см. NOTE в [ICEBERG_CONFIG](ICEBERG_CONFIG.md) |
| MINIO_ROOT_USER / MINIO_ROOT_PASSWORD | minio, minio-init, connect, trino, clickhouse | креды MinIO: бакет warehouse и доступ к S3 у всех потребителей ([MINIO_CONFIG](MINIO_CONFIG.md)) |
| HUE_DB_USER / HUE_DB_PASSWORD / HUE_DB_NAME | iceberg-db, hue | роль и база метаданных Hue ([HUE_CONFIG](HUE_CONFIG.md)) |
| HUE_SECRET_KEY | hue | ключ сессий в hue.ini ([HUE_CONFIG](HUE_CONFIG.md)) |
| HUE_ADMIN_USER / HUE_ADMIN_PASSWORD / HUE_ADMIN_EMAIL | hue-user-init | суперпользователь Hue ([HUE_CONFIG](HUE_CONFIG.md)) |
| CLICKHOUSE_USER / CLICKHOUSE_PASSWORD | clickhouse, ch-query, smoke-*, superset | креды ClickHouse ([CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md)) |
| SUPERSET_ADMIN_USER / SUPERSET_ADMIN_PASSWORD | superset-init, smoke-superset | админ Superset: создание при init и логин по API ([SUPERSET_CONFIG](SUPERSET_CONFIG.md), [SMOKE_TEST](SMOKE_TEST.md)) |
| SUPERSET_SECRET_KEY | superset | ключ сессий Superset ([SUPERSET_CONFIG](SUPERSET_CONFIG.md)) |
| GRAFANA_ADMIN_USER / GRAFANA_ADMIN_PASSWORD | grafana, smoke-monitoring | Админ Grafana: provisioning datasource'ов и проверка в smoke-тесте |

Значения в .env.example рабочие: CI стартует стенд на них без
правок (см. [SMOKE_TEST](SMOKE_TEST.md)) — годятся для локального
запуска, не для чего-то наружу.

> [!WARNING]
> Файл docker/.env содержит секреты.
> В репозитории хранится только .env.example.