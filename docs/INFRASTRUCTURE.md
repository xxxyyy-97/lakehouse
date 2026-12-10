path: ~/projects/lakehouse/docs/INFRASTRUCTURE.md
description:
в этом файле раскрыта инфраструктура проекта.


----------

## Как ходят данные

Два независимых потребителя одного источника.

CDC-путь (транзакционная витрина):
PG (logical replication) → Debezium (source-коннектор)
→ Kafka topic app.public.orders → S3 sink → MinIO
(NDJSON-журнал cdc/orders_hist) → ClickHouse
(S3 engine + refreshable MV) → SCD2-витрина v_orders_scd2.

Озерный путь (аналитика):
тот же PG (init-снапшот) → Iceberg-таблица в MinIO
(JDBC catalog в iceberg-db) → запросы через Trino → UI в Hue.

Сеть: все сервисы в одной docker-сети lakehouse,
общаются по именам сервисов (kafka:9092, minio:9000,
iceberg-db:5432). Наружу торчат только UI и клиенты:
порты из таблицы выше.

## Состав стенда

| Сервис | Образ | Порт на хосте | Назначение |
| --- | --- | --- | --- |
| source | postgres:17 | 5433 | CDC источник, БД app |
| kafka | confluentinc/cp-kafka:7.7.1 | 29092 | KRaft брокер, 1 партиция |
| connect | debezium/connect:3.0.0.Final + S3 plugin | 8083 | Kafka Connect REST |
| kafka-ui | ghcr.io/kafbat/kafka-ui:latest | 8085 | Web UI Kafka + Connect |
| minio | bitnamilegacy/minio | 9000,9001 | S3 хранилище |
| iceberg-db | postgres:17 | нет | JDBC Iceberg catalog + Hue metadata |
| trino | trinodb/trino:latest | 8080 | Trino |
| hue | gethue/hue:latest | 8888 | Hue |
| clickhouse | clickhouse/clickhouse-server:25.8 | 8123,9002 | ClickHouse |
| jikkou | streamthoughts/jikkou:latest | нет (tools profile) | GitOps управление коннекторами |

## Init-контейнеры (запускаются один раз)

| Сервис | Что делает |
| --- | --- |
| minio-init | создание бакета warehouse |
| trino-config-init | рендеринг catalog/*.tpl в runtime-том (envsubst) |
| clickhouse-config-init | рендеринг config.d/s3-minio.xml.tpl |
| hue-config-init | рендеринг hue.ini.tpl |
| trino-init | создание схемы iceberg и демо-таблицы orders |
| hue-user-init | создание суперпользователя Hue |

## Описание compose.yaml

```bash
cat docker/compose.yaml
```
```yaml
name: lakehouse

x-render-image: &render-image
  image: lakehouse/render:local
  build:
    context: .
    dockerfile: build/Dockerfile.render

services:
  source:
    image: postgres:17
    container_name: pg-source
    command:
      [
        "postgres",
        "-c",
        "wal_level=logical",
        "-c",
        "max_wal_senders=10",
        "-c",
        "max_replication_slots=10",
      ]
    environment:
      POSTGRES_USER: ${SOURCE_DB_USER}
      POSTGRES_PASSWORD: ${SOURCE_DB_PASSWORD}
      POSTGRES_DB: ${SOURCE_DB_NAME}
      SOURCE_DEBEZIUM_USER: ${SOURCE_DEBEZIUM_USER}
      SOURCE_DEBEZIUM_PASSWORD: ${SOURCE_DEBEZIUM_PASSWORD}
    ports: ["${SOURCE_DB_PORT}:5432"]
    volumes:
      - ./init/source:/docker-entrypoint-initdb.d
      - source-data:/var/lib/postgresql/data
    healthcheck:
      test:
        ["CMD-SHELL", "pg_isready -U ${SOURCE_DB_USER} -d ${SOURCE_DB_NAME}"]
      interval: 2s
      timeout: 5s
      retries: 10

  kafka:
    image: confluentinc/cp-kafka:7.7.1
    container_name: kafka
    ports: ["29092:29092"]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,PLAINTEXT_HOST://0.0.0.0:29092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
      KAFKA_NUM_PARTITIONS: 1
      KAFKA_LOG_DIRS: /var/lib/kafka/data
      CLUSTER_ID: ${KAFKA_CLUSTER_ID}
    volumes:
      - kafka-data:/var/lib/kafka/data
    healthcheck:
      test:
        [
          "CMD-SHELL",
          "kafka-broker-api-versions --bootstrap-server kafka:9092 >/dev/null 2>&1",
        ]
      interval: 2s
      timeout: 5s
      retries: 15
    restart: unless-stopped

  kafka-ui:
    # image: provectuslabs/kafka-ui:latest
    image: ghcr.io/kafbat/kafka-ui:latest
    container_name: kafka-ui
    depends_on: [kafka]
    ports: ["8085:8080"]
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      DYNAMIC_CONFIG_ENABLED: "true"
      KAFKA_CLUSTERS_0_KAFKACONNECT_0_NAME: connect
      KAFKA_CLUSTERS_0_KAFKACONNECT_0_ADDRESS: http://connect:8083
    restart: unless-stopped

  connect:
    build:
      context: ./build
      dockerfile: Dockerfile.connect
    container_name: connect
    depends_on:
      kafka:
        condition: service_healthy
      source:
        condition: service_healthy
      minio-init:
        condition: service_completed_successfully
    ports: ["8083:8083"]
    environment:
      BOOTSTRAP_SERVERS: kafka:9092
      GROUP_ID: connect-1
      CONFIG_STORAGE_TOPIC: _connect_configs
      OFFSET_STORAGE_TOPIC: _connect_offsets
      STATUS_STORAGE_TOPIC: _connect_status
      CONFIG_STORAGE_REPLICATION_FACTOR: 1
      OFFSET_STORAGE_REPLICATION_FACTOR: 1
      STATUS_STORAGE_REPLICATION_FACTOR: 1
      KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_KEY_CONVERTER_SCHEMAS_ENABLE: "true"
      CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "true"
      CONNECT_OFFSET_FLUSH_INTERVAL_MS: 10000
      CONNECT_PLUGIN_PATH: /kafka/connect
      KAFKA_HEAP_OPTS: "-Xms512m -Xmx1g"
      CONNECT_CONFIG_PROVIDERS: env
      CONNECT_CONFIG_PROVIDERS_ENV_CLASS: org.apache.kafka.common.config.provider.EnvVarConfigProvider
      SOURCE_DEBEZIUM_USER: ${SOURCE_DEBEZIUM_USER}
      SOURCE_DEBEZIUM_PASSWORD: ${SOURCE_DEBEZIUM_PASSWORD}
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
    healthcheck:
      test:
        [
          "CMD-SHELL",
          "curl -sf http://localhost:8083/connector-plugins >/dev/null",
        ]
      interval: 2s
      timeout: 5s
      retries: 15
    restart: unless-stopped

  minio:
    image: bitnamilegacy/minio
    container_name: minio
    user: root
    command: server /data --console-address ":9001"
    environment:
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
      MINIO_DEFAULT_BUCKETS: ${MINIO_DEFAULT_BUCKETS}
    ports:
      - "9000:9000"
      - "9001:9001"
    volumes:
      - minio-data:/data
    restart: unless-stopped

  hue-config-init:
    <<: *render-image
    container_name: hue-config-init
    env_file:
      - .env
    volumes:
      - ./etc/hue:/templates:ro
      - ./scripts/hue-config-init.sh:/scripts/init.sh:ro
      - hue-config-runtime:/usr/share/hue/desktop/conf
    entrypoint: ["/bin/sh", "/scripts/init.sh"]
    restart: "no"

  trino-config-init:
    <<: *render-image
    container_name: trino-config-init
    env_file:
      - .env
    volumes:
      - ./etc/trino/catalog:/templates:ro
      - ./scripts/trino-config-init.sh:/scripts/init.sh:ro
      - trino-catalog-runtime:/etc/trino/catalog
    entrypoint: ["/bin/sh", "/scripts/init.sh"]
    restart: "no"

  clickhouse-config-init:
    <<: *render-image
    container_name: clickhouse-config-init
    env_file:
      - .env
    volumes:
      - ./etc/clickhouse:/templates:ro
      - ./scripts/clickhouse-config-init.sh:/scripts/init.sh:ro
      - clickhouse-config-runtime:/etc/clickhouse-server/config.d
    entrypoint: ["/bin/sh", "/scripts/init.sh"]
    restart: "no"

  minio-init:
    image: bitnamilegacy/minio
    container_name: minio-init
    depends_on:
      - minio
    environment:
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
    volumes:
      - ./scripts/minio-init.sh:/scripts/init.sh:ro
    entrypoint: ["/bin/sh", "/scripts/init.sh"]
    restart: "no"

  # PostgreSQL нужен для JDBC Iceberg catalog в Trino
  iceberg-db:
    image: postgres:17
    container_name: iceberg-db
    environment:
      POSTGRES_DB: ${TRINO_POSTGRES_DB}
      POSTGRES_USER: ${TRINO_POSTGRES_USER}
      POSTGRES_PASSWORD: ${TRINO_POSTGRES_PASSWORD}
      HUE_DB_USER: ${HUE_DB_USER}
      HUE_DB_PASSWORD: ${HUE_DB_PASSWORD}
      HUE_DB_NAME: ${HUE_DB_NAME}
    volumes:
      - iceberg-db-data:/var/lib/postgresql/data
      - ./init/iceberg:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $$POSTGRES_USER -d $$POSTGRES_DB"]
      interval: 2s
      timeout: 5s
      retries: 20
    restart: unless-stopped

  trino:
    image: trinodb/trino:latest
    container_name: trino
    depends_on:
      iceberg-db:
        condition: service_healthy
      minio:
        condition: service_started
      trino-config-init:
        condition: service_completed_successfully
    ports:
      - "8080:8080"
    volumes:
      - trino-catalog-runtime:/etc/trino/catalog:ro
    restart: unless-stopped

  trino-init:
    image: trinodb/trino:latest
    container_name: trino-init
    depends_on:
      trino:
        condition: service_started
      minio-init:
        condition: service_completed_successfully
    volumes:
      - ./scripts/trino-init.sh:/scripts/init.sh:ro
      - ./init/trino:/scripts/sql:ro
    entrypoint: ["/bin/sh", "/scripts/init.sh"]
    restart: "no"

  hue:
    image: gethue/hue:latest
    container_name: hue
    depends_on:
      trino:
        condition: service_started
      hue-config-init:
        condition: service_completed_successfully
    ports:
      - "8888:8888"
    volumes:
      - hue-config-runtime:/usr/share/hue/desktop/conf
      - hue-data:/usr/share/hue
    restart: unless-stopped

  hue-user-init:
    image: gethue/hue:latest
    container_name: hue-user-init
    env_file:
      - .env
    environment:
      DJANGO_SUPERUSER_USERNAME: ${HUE_ADMIN_USER}
      DJANGO_SUPERUSER_PASSWORD: ${HUE_ADMIN_PASSWORD}
      DJANGO_SUPERUSER_EMAIL: ${HUE_ADMIN_EMAIL}
    volumes:
      - hue-config-runtime:/usr/share/hue/desktop/conf:ro
      - ./scripts/hue-user-init.sh:/scripts/init.sh:ro
    depends_on:
      hue:
        condition: service_started
    entrypoint: ["/bin/bash", "/scripts/init.sh"]
    restart: "no"

  clickhouse:
    image: clickhouse/clickhouse-server:25.8
    container_name: clickhouse
    environment:
      CLICKHOUSE_USER: ${CLICKHOUSE_USER}
      CLICKHOUSE_PASSWORD: ${CLICKHOUSE_PASSWORD}
      CLICKHOUSE_DB: ${CLICKHOUSE_DB}
      CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT: 1
      CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS: "1"
    ports:
      - "8123:8123" # HTTP (DBeaver, curl)
      - "9002:9000" # native TCP; хостовый 9000 занят MinIO!
    volumes:
      - clickhouse-data:/var/lib/clickhouse
      - clickhouse-config-runtime:/etc/clickhouse-server/config.d:ro
      - ./init/clickhouse:/docker-entrypoint-initdb.d:ro
      - ./scripts/ch-query.sh:/usr/local/bin/ch-query:ro
    depends_on:
      minio:
        condition: service_started
      clickhouse-config-init:
        condition: service_completed_successfully
    healthcheck:
      test: ["CMD-SHELL", "ch-query --raw 'SELECT 1'"]
      interval: 2s
      timeout: 5s
      retries: 20
    ulimits:
      nofile:
        soft: 262144
        hard: 262144
    restart: unless-stopped

  jikkou:
    image: streamthoughts/jikkou:latest
    container_name: jikkou
    profiles: ["tools"] # не стартует при обычном up -d
    depends_on:
      connect:
        condition: service_healthy
    environment:
      JIKKOUCONFIG: /etc/jikkou/contexts.json
    volumes:
      - ./jikkou/contexts.json:/etc/jikkou/contexts.json:ro
      - ./jikkou/application.conf:/work/application.conf:ro
      - ../connectors:/work/connectors:ro
    working_dir: /work

volumes:
  source-data:
  kafka-data:
  minio-data:
  iceberg-db-data:
  trino-catalog-runtime:
  hue-config-runtime:
  hue-data:
  clickhouse-data:
  clickhouse-config-runtime:
```

## Шаблон настроек ClickHouse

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

## Шаблон настроек Hue

```bash
cat docker/etc/hue/hue.ini.tpl
```
```bash
[desktop]
secret_key=${HUE_SECRET_KEY}
http_host=0.0.0.0
http_port=8888
time_zone=UTC
dev=true

[[database]]
engine=postgresql_psycopg2
host=iceberg-db
port=5432
user=${HUE_DB_USER}
password=${HUE_DB_PASSWORD}
name=${HUE_DB_NAME}

[notebook]
show_notebooks=true

[[interpreters]]

[[[trino]]]
name=Trino
interface=trino
options='{"url": "http://trino:8080"}'
```

## Шаблоны настроек Trino

```bash
awk 'FNR==1 {print "\n==>", FILENAME, "<==\n"} 1' 'docker/etc/trino/catalog/*'
```
```bash

==> docker/etc/trino/catalog/hive.properties.tpl <==

connector.name=hive
hive.metastore=file
hive.metastore.catalog.dir=s3://warehouse/_metastore/

fs.s3.enabled=true
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.aws-access-key=${MINIO_ROOT_USER}
s3.aws-secret-key=${MINIO_ROOT_PASSWORD}
s3.region=us-east-1

==> docker/etc/trino/catalog/iceberg.properties.tpl <==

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

==> docker/etc/trino/catalog/iceberg_hms.properties.tpl.disabled <==

connector.name=iceberg

iceberg.catalog.type=hive_metastore
hive.metastore.uri=thrift://impala-hms:9083

iceberg.file-format=parquet

fs.s3.enabled=true
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.aws-access-key=${MINIO_ROOT_USER}
s3.aws-secret-key=${MINIO_ROOT_PASSWORD}
s3.region=us-east-1
```

## Настройка метаданных iceberg

```bash
cat docker/init/iceberg/01-iceberg-jdbc.sql
```
```sql
CREATE TABLE IF NOT EXISTS iceberg_tables (
  catalog_name varchar(255) NOT NULL,
  table_namespace varchar(255) NOT NULL,
  table_name varchar(255) NOT NULL,
  metadata_location varchar(511),
  previous_metadata_location varchar(511),
  PRIMARY KEY (catalog_name, table_namespace, table_name)
);

CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
  catalog_name varchar(255) NOT NULL,
  namespace varchar(255) NOT NULL,
  property_key varchar(255) NOT NULL,
  property_value varchar(1000),
  PRIMARY KEY (catalog_name, namespace, property_key)
);
```

## Настройка БД для Hue

```bash
cat docker/init/iceberg/02-hue-db.sh
```
```bash
#!/bin/sh
set -e

psql -v ON_ERROR_STOP=1 \
     -v hue_user="$HUE_DB_USER" \
     -v hue_password="$HUE_DB_PASSWORD" \
     -v hue_db="$HUE_DB_NAME" \
     --username "$POSTGRES_USER" \
     --dbname "$POSTGRES_DB" \
     -f /docker-entrypoint-initdb.d/02-hue-db.sql.tpl

echo "Hue role and database created."
```

## Шаблон переменных окружения.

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
```

Переименуйте в .env и подставьте нужные значения

> [!WARNING]
> Файл docker/.env содержит секреты.
> В репозитории хранится только .env.example.