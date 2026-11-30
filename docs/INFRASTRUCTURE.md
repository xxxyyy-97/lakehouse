path: ~/projects/s3/docs/INFRASTRUCTURE.md
descripton:
в этом файле раскрыта инфраструктура проекта.


----------

## Состав стенда

| Сервис | Образ | Порт на хосте | Назначение |
| --- | --- | --- | --- |
| minio | bitnamilegacy/minio | 9000,9001 | S3 хранилище |
| iceberg-db | postgres:17 | нет | JDBC Iceberg catalog в Trino |
| trino | trinodb/trino:latest | 8080 | Trino |
| hue | gethue/hue:latest | 8888 | Hue |
| clickhouse | clickhouse/clickhouse-server:25.8 | 8123,9002 | ClickHouse |

## Описание compose.yaml

```bash
cat docker/compose.yaml
```
```yaml
name: s3-iceberg

services:
  minio:
    image: bitnamilegacy/minio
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

  minio-init:
    image: bitnamilegacy/minio
    depends_on:
      - minio
    environment:
      MINIO_ROOT_USER: ${MINIO_ROOT_USER}
      MINIO_ROOT_PASSWORD: ${MINIO_ROOT_PASSWORD}
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        set -eu
        MC=$$(command -v mc || echo /opt/bitnami/minio/bin/mc)

        until $$MC alias set local http://minio:9000 "$$MINIO_ROOT_USER" "$$MINIO_ROOT_PASSWORD"; do
          echo "Waiting for MinIO..."
          sleep 2
        done

        $$MC mb --ignore-existing local/warehouse

        echo "MinIO bucket for Iceberg/Parquet" > /tmp/README.txt
        $$MC cp /tmp/README.txt local/warehouse/README.txt

        echo "MinIO bucket initialized."
    restart: "no"

  # PostgreSQL нужен для JDBC Iceberg catalog в Trino
  iceberg-db:
    image: postgres:17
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
      interval: 5s
      timeout: 5s
      retries: 20
    restart: unless-stopped

  hue-config-init:
    image: alpine:3.20
    env_file:
      - .env
    volumes:
      - ./etc/hue:/templates:ro
      - hue-config-runtime:/usr/share/hue/desktop/conf
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        set -eu
        apk add --no-cache gettext > /dev/null
        rm -f /usr/share/hue/desktop/conf/hue.ini
        echo "Rendering hue.ini.tpl"
        envsubst < /templates/hue.ini.tpl > /usr/share/hue/desktop/conf/hue.ini
        ls -la /usr/share/hue/desktop/conf
    restart: "no"

  trino-config-init:
    image: alpine:3.20
    env_file:
      - .env
    volumes:
      - ./etc/trino/catalog:/templates:ro
      - trino-catalog-runtime:/etc/trino/catalog
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        set -eu
        apk add --no-cache gettext > /dev/null
        rm -f /etc/trino/catalog/*.properties
        for tpl in /templates/*.tpl; do
          out=/etc/trino/catalog/$$(basename "$$tpl" .tpl)
          echo "Rendering $$tpl -> $$out"
          envsubst < "$$tpl" > "$$out"
        done
        ls -la /etc/trino/catalog
    restart: "no"   

  trino:
    image: trinodb/trino:latest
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
    depends_on:
      trino:
        condition: service_started
      minio-init:
        condition: service_completed_successfully
    env_file:
      - .env
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        set -eu

        echo "Waiting for Trino..."
        until trino --server http://trino:8080 --execute "SELECT 1" >/dev/null 2>&1; do
          sleep 3
        done

        echo "Trino is up. Creating schema..."

        until trino --server http://trino:8080 --execute "CREATE SCHEMA IF NOT EXISTS iceberg.demo WITH (location = '$$TRINO_WAREHOUSE_SCHEME://warehouse/demo')"; do
          echo "Waiting for Iceberg catalog/schema..."
          sleep 3
        done

        echo "Creating table..."
        until trino --server http://trino:8080 --execute "CREATE TABLE IF NOT EXISTS iceberg.demo.orders (order_id BIGINT, customer VARCHAR, order_date DATE, amount DOUBLE) WITH (format = 'PARQUET')"; do
          sleep 3
        done

        echo "Inserting demo rows..."
        until trino --server http://trino:8080 --execute "INSERT INTO iceberg.demo.orders SELECT * FROM (VALUES (1, 'alice', DATE '2026-11-22', 100.5), (2, 'bob', DATE '2026-11-22', 55.0)) AS t(order_id, customer, order_date, amount) WHERE NOT EXISTS (SELECT 1 FROM iceberg.demo.orders LIMIT 1)"; do
          sleep 3
        done

        echo "Iceberg demo table ready."
    restart: "no"

  hue:
    image: gethue/hue:latest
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
    env_file:
      - .env
    environment:
      DJANGO_SUPERUSER_USERNAME: ${HUE_ADMIN_USER}
      DJANGO_SUPERUSER_PASSWORD: ${HUE_ADMIN_PASSWORD}
      DJANGO_SUPERUSER_EMAIL: ${HUE_ADMIN_EMAIL}
    volumes:
      - hue-config-runtime:/usr/share/hue/desktop/conf:ro
    depends_on:
      hue:
        condition: service_started
    entrypoint: ["/bin/bash", "-c"]
    command:
      - |
        set -eu
        echo "Waiting for Hue web (means migrations are done)..."
        until (exec 3<>/dev/tcp/hue/8888) 2>/dev/null; do sleep 2; done

        out=$$(/usr/share/hue/build/env/bin/hue createsuperuser --noinput 2>&1) && rc=0 || rc=$$?
        echo "$$out"
        if [ "$$rc" -ne 0 ] && ! echo "$$out" | grep -qi "already taken"; then
          exit "$$rc"
        fi
        echo "Hue admin ready."
    restart: "no"

  clickhouse-config-init:
    image: alpine:3.20
    env_file:
      - .env
    volumes:
      - ./etc/clickhouse:/templates:ro
      - clickhouse-config-runtime:/etc/clickhouse-server/config.d
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        set -eu
        apk add --no-cache gettext > /dev/null
        for tpl in /templates/*.tpl; do
          out=/etc/clickhouse-server/config.d/$$(basename "$$tpl" .tpl)
          echo "Rendering $$tpl -> $$out"
          envsubst < "$$tpl" > "$$out"
        done
        ls -la /etc/clickhouse-server/config.d
    restart: "no"

  clickhouse:
    image: clickhouse/clickhouse-server:25.8
    environment:
      CLICKHOUSE_USER: ${CLICKHOUSE_USER}
      CLICKHOUSE_PASSWORD: ${CLICKHOUSE_PASSWORD}
      CLICKHOUSE_DB: ${CLICKHOUSE_DB}
      CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT: 1
    ports:
      - "8123:8123"     # HTTP (DBeaver, curl)
      - "9002:9000"     # native TCP; хостовый 9000 занят MinIO!
    volumes:
      - clickhouse-data:/var/lib/clickhouse
      - clickhouse-config-runtime:/etc/clickhouse-server/config.d:ro
    depends_on:
      minio:
        condition: service_started
      clickhouse-config-init:
        condition: service_completed_successfully
    healthcheck:
      test: ["CMD-SHELL", "clickhouse-client --user \"$$CLICKHOUSE_USER\" --password \"$$CLICKHOUSE_PASSWORD\" --query 'SELECT 1'"]
      interval: 5s
      timeout: 5s
      retries: 20
    ulimits:
      nofile:
        soft: 262144
        hard: 262144
    restart: unless-stopped

  clickhouse-init:
    image: clickhouse/clickhouse-server:25.8
    env_file:
      - .env
    depends_on:
      clickhouse:
        condition: service_healthy
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        set -eu
        clickhouse-client --host clickhouse --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" --query "
          CREATE TABLE IF NOT EXISTS $${CLICKHOUSE_DB}.orders_s3
          (
              order_id   Int64,
              customer   String,
              order_date Date32,
              amount     Float64
          )
          ENGINE = S3('http://minio:9000/warehouse/demo/orders-*/data/*.parquet', 'Parquet')
        "
        echo "ClickHouse S3 demo table ready."
    restart: "no"

volumes:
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

==> docker/etc/trino/catalog/iceberg_hms.properties.tpl <==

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

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE ROLE "$HUE_DB_USER" LOGIN PASSWORD '$HUE_DB_PASSWORD';
    CREATE DATABASE "$HUE_DB_NAME" OWNER "$HUE_DB_USER";
EOSQL

echo "Hue role and database created."
```

> [!WARNING]
> Файл docker/.env содержит секреты.
> В репозитории хранится только .env.example.

## Шаблон переменных окружения. Переименуйте в .env и подставьте нужные значения

```bash
cat docker/.env.example
```
```bash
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

# for change run: openssl rand -hex 32
HUE_SECRET_KEY=change-me-0123456789abcdef0123456789

CLICKHOUSE_USER=ch
CLICKHOUSE_PASSWORD=ch12345
CLICKHOUSE_DB=lake
```