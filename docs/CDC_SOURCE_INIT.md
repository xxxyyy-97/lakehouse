path: ~/projects/lakehouse/docs/CDC_SOURCE_INIT.md
description:
Init-скрипты источника CDC: роль debezium, таблица orders, publication.


----------

## Раннер создания роли

```bash
cat docker/init/source/01-role-debezium.sh
```
```bash
#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  -v debezium_db="$POSTGRES_DB" \
  -v debezium_user="$SOURCE_DEBEZIUM_USER" \
  -v debezium_password="$SOURCE_DEBEZIUM_PASSWORD" \
  -f /docker-entrypoint-initdb.d/01-role-debezium.sql.tpl
```

## SQL шаблон роли

```bash
cat docker/init/source/01-role-debezium.sql.tpl
```
```bash
CREATE ROLE :"debezium_user" WITH LOGIN PASSWORD :'debezium_password' REPLICATION;
GRANT CONNECT ON DATABASE :"debezium_db" TO :"debezium_user";
GRANT USAGE ON SCHEMA public TO :"debezium_user";
```

## Таблица orders + REPLICA IDENTITY FULL + publication

```bash
cat docker/init/source/02-table-orders.sql
```
```sql
CREATE TABLE public.orders (
    id          bigint PRIMARY KEY,
    customer_id bigint NOT NULL,
    amount      numeric(12,2) NOT NULL,
    status      text NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- обязательно: иначе в DELETE/UPDATE приедет только PK
ALTER TABLE public.orders REPLICA IDENTITY FULL;

-- publication создаём сами (publication.autocreate.mode=disabled)
CREATE PUBLICATION dbz_pub FOR TABLE public.orders;

INSERT INTO public.orders (id, customer_id, amount, status)
VALUES 
( 1, 100, 500.00, 'new'),
( 2, 100, 500.06, 'new'),
( 3, 200, 500.07, 'new'),
( 4, 200, 500.08, 'new'),
( 5, 300, 500.05, 'new'),
( 6, 300, 500.04, 'new'),
( 7, 444, 500.03, 'new'),
( 8, 555, 500.02, 'new'),
( 9, 666, 500.01, 'new'),
(10, 777, 250.50, 'new');
```

## Раннер GRANT SELECT

```bash
cat docker/init/source/03-grant-orders.sh
```
```bash
ОШИБКА ВЫПОЛНЕНИЯ КОМАНДЫ: [cat docker/init/source/03-grant-orders.sh] → cat: docker/init/source/03-grant-orders.sh: No such file or directory
```

## SQL шаблон GRANT

```bash
cat docker/init/source/03-grant-orders.sql.tpl
```
```bash
ОШИБКА ВЫПОЛНЕНИЯ КОМАНДЫ: [cat docker/init/source/03-grant-orders.sql.tpl] → cat: docker/init/source/03-grant-orders.sql.tpl: No such file or directory
```

Схема «sh + sql.tpl»: entrypoint postgres выполняет `.sh`,
который вызывает `psql -v ... -f .sql.tpl`.
Файлы `.sql.tpl` не имеют расширения `.sql`, поэтому entrypoint их игнорирует —
нет двойного выполнения.