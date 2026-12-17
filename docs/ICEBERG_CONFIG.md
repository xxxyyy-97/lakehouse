path: ~/projects/lakehouse/docs/ICEBERG_CONFIG.md
description:
iceberg-db (PostgreSQL): хранилище метаданных — таблицы JDBC-каталога
Iceberg для Trino и Iceberg sink-коннекторов, отдельная база с ролью для Hue.
Конфигурации потребителей — [TRINO_CONFIG](TRINO_CONFIG.md), [DEBEZIUM](DEBEZIUM.md) (Iceberg sink'и) и [HUE_CONFIG](HUE_CONFIG.md).


----------

## Роль базы

iceberg-db — обычный PostgreSQL без своих конфигов и шаблонов
(docker/etc/iceberg нет): в стенде он не хранит данные, а служит
метастором для трёх потребителей:
- Iceberg JDBC-каталог Trino: собственные служебные таблицы
  каталога плюс ссылки на файлы Parquet в MinIO;
- Iceberg sink-коннекторы: пишут CDC-таблицы demo.orders_cdc
  и demo.payments_cdc через тот же JDBC-каталог (конфиг —
  в манифестах, см. [DEBEZIUM](DEBEZIUM.md));
- Hue: отдельная база для Django-метаданных (миграции выполняет
  сам контейнер hue, см. [HUE_CONFIG](HUE_CONFIG.md)).

Таблицы каталога Iceberg создаются init-скриптами заранее,
хотя JDBC-каталог умеет создавать их сам: явная инициализация
гарантирует одинаковый набор объектов при старте стенда.

## Таблицы JDBC-каталога Iceberg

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

### Описание объектов

| Объект | Тип | Назначение |
| --- | --- | --- |
| iceberg_tables | TABLE | реестр Iceberg-таблиц: ключ (catalog_name, table_namespace, table_name), metadata_location — путь к текущему файлу метаданных таблицы в MinIO |
| iceberg_namespace_properties | TABLE | свойства namespace'ов (у нас — iceberg.demo, см. [TRINO_CONFIG](TRINO_CONFIG.md)) |

Схема обеих таблиц — стандартная для JDBC-каталога Iceberg:
Trino при обращении к каталогу ожидает именно эти имена.
Скрипт выполняется entrypoint postgres напрямую (расширение .sql)
в базу POSTGRES_DB при первом старте на пустом volume
(как и у pg-source, повторный прогон — только через
docker compose down -v).

## Раннер БД Hue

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

## SQL-шаблон БД Hue

```bash
cat docker/init/iceberg/02-hue-db.sql.tpl
```
```bash
CREATE ROLE :"hue_user" LOGIN PASSWORD :'hue_password';
CREATE DATABASE :"hue_db" OWNER :"hue_user";
```

### Описание БД Hue

| Объект | Тип | Назначение |
| --- | --- | --- |
| HUE_DB_USER | ROLE LOGIN | владелец базы Hue; под ним контейнер hue выполняет миграции Django |
| HUE_DB_NAME | DATABASE | изолированная база метаданных Hue в общем инстансе iceberg-db |

Тот же паттерн «sh + sql.tpl», что и в pg-source
([SOURCE_CONFIG](SOURCE_CONFIG.md)): psql-переменные (:'var')
вместо подстановки, ON_ERROR_STOP=1 валит init при ошибке.
База создаётся с OWNER hue_user — у него полные права на свою
базу и никаких прав на таблицы Iceberg-каталога: потребители
изолированы.

> [!NOTE]
> Роль Trino (TRINO_POSTGRES_USER) в init-скриптах не создаётся:
> каталог Trino подключается к iceberg-db напрямую, предполагается,
> что TRINO_POSTGRES_* совпадает с POSTGRES_USER/POSTGRES_DB/POSTGRES_PASSWORD
> самого контейнера (суперюзер). Значения передаются в оба места
> из .env — при расхождении каталог Trino не подключится, ошибка
> видна в логах trino, а не iceberg-db.
>
> Переменные TRINO_POSTGRES_* пробрасываются и в контейнер
> connect: JDBC-каталог Iceberg sink'ов подключается к
> iceberg-db с теми же кредами (см. [DEBEZIUM](DEBEZIUM.md)).