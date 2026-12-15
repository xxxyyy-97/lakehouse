path: ~/projects/lakehouse/docs/SOURCE_CONFIG.md
description:
Инициализация CDC-источника: контейнер pg-source (postgres:17,
wal_level=logical). Init-скрипты создают роль debezium с правами
replication, таблицы orders и payments (payments — hash-партиционированная),
публикацию dbz_pub и grants. Данные Debezium снимает через logical
replication (см. [DEBEZIUM](DEBEZIUM.md)).


----------

## Как выполняются скрипты

Файлы из ./init/source смонтированы в /docker-entrypoint-initdb.d
и выполняются entrypoint postgres один раз — при первом старте
на пустом volume source-data (повторный прогон требует
docker compose down -v).

Схема «sh + sql.tpl»: entrypoint выполняет только файлы *.sh и *.sql
по алфавиту; файлы *.sql.tpl он игнорирует (нет расширения .sql),
их запускают sh-раннеры через psql -f. Так шаблон с паролем не
выполнится дважды: пароль в него подставляется psql-переменными
(:'var'), а не envsubst, и в файле остаётся psql-синтаксис.

Переменные SOURCE_DEBEZIUM_USER / SOURCE_DEBEZIUM_PASSWORD
передаются в контейнер через environment сервиса source в compose —
они нужны и init-скриптам, и sink/source-коннекторам
(секреты в манифестах берутся из env, см. [DEBEZIUM](DEBEZIUM.md)).

Нумерация с пропуском (02 → 04) сохранена от старой версии,
когда 03-м номером шли grants: теперь они 99-е, номер освободился.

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

## SQL-шаблон роли

```bash
cat docker/init/source/01-role-debezium.sql.tpl
```
```bash
CREATE ROLE :"debezium_user" WITH LOGIN PASSWORD :'debezium_password' REPLICATION;
GRANT CONNECT ON DATABASE :"debezium_db" TO :"debezium_user";
GRANT USAGE ON SCHEMA public TO :"debezium_user";
```

### Описание роли

| Объект | Тип | Назначение |
| --- | --- | --- |
| SOURCE_DEBEZIUM_USER | ROLE WITH LOGIN PASSWORD REPLICATION | учётка для Debezium: replication-право обязателен для pgoutput, CONNECT и USAGE на public — база и схема читаются source-коннекторами |

set -e + ON_ERROR_STOP=1: любая ошибка инициализации валит
контейнер, стенд не стартует в полурабочем состоянии.

## Таблица orders + publication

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

### Описание orders

| Объект | Тип | Назначение |
| --- | --- | --- |
| public.orders | TABLE (id PK) | источник CDC-сценария orders; 10 seed-строк |
| REPLICA IDENTITY FULL | table setting | в UPDATE/DELETE реплицируется вся строка, а не только PK — иначе SCD2 в ClickHouse не получит старые значения |
| dbz_pub | PUBLICATION | публикация для logical replication; создаётся здесь, а не коннектором — в манифестах publication.autocreate.mode: disabled |

INSERT-сид в init-скрипте — это и есть «снапшот» orders:
snapshot.mode: initial у source-коннектора снимает таблицу целиком,
и в ClickHouse появляется версия с kafka_offset=0 (smoke-checks
ждёт именно его, см. [SMOKE_TEST](SMOKE_TEST.md)).

## Таблица payments (hash-партиционированная)

```bash
cat docker/init/source/04-table-payments.sql
```
```sql
-- Партиционированные платежи: HASH по user_id, 4 партиции
CREATE TABLE public.payments (
    id          bigint NOT NULL,
    user_id     bigint NOT NULL,
    amount      numeric(12,2) NOT NULL,
    currency    text NOT NULL DEFAULT 'RUB',
    status      text NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, user_id)
) PARTITION BY HASH (user_id);

CREATE TABLE public.payments_p0 PARTITION OF public.payments FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE public.payments_p1 PARTITION OF public.payments FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE public.payments_p2 PARTITION OF public.payments FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE public.payments_p3 PARTITION OF public.payments FOR VALUES WITH (MODULUS 4, REMAINDER 3);

-- REPLICA IDENTITY на родителе партициями НЕ наследуется — ставим на каждую
ALTER TABLE public.payments    REPLICA IDENTITY FULL;
ALTER TABLE public.payments_p0 REPLICA IDENTITY FULL;
ALTER TABLE public.payments_p1 REPLICA IDENTITY FULL;
ALTER TABLE public.payments_p2 REPLICA IDENTITY FULL;
ALTER TABLE public.payments_p3 REPLICA IDENTITY FULL;

-- Родитель + root-роутинг: без этого Debezium плодит топик на каждую партицию
ALTER PUBLICATION dbz_pub ADD TABLE public.payments;
ALTER PUBLICATION dbz_pub SET (publish_via_partition_root = true);

INSERT INTO public.payments(id, user_id, amount, status)
VALUES
(22, 100, 10.00,  'new'),
(31, 100, 0.50,   'new'),
(56, 200, 100,    'new'),
(58, 200, 158.60, 'new'),
(65, 300, 120.00, 'new'),
(66, 300, 160.00, 'new'),
(72, 400, 140.00, 'new'),
(81, 400, 190.00, 'new');
```

### Описание payments

| Объект | Тип | Назначение |
| --- | --- | --- |
| public.payments | TABLE PARTITION BY HASH (user_id), PK (id, user_id) | источник CDC-сценария payments; 4 партиции payments_p0..p3, 8 seed-строк |
| REPLICA IDENTITY FULL | table setting ×5 | ставится отдельно на родителя и каждую партицию — на потомков не наследуется |
| publish_via_partition_root = true | publication setting | Debezium видит изменения партиций как события одной таблицы public.payments, а не плодит отдельный топик на каждую партицию |

Составной ключ (id, user_id) — это ключ, по которому Debezium
и Kafka разбивают записи по партициям топика (murmur2 по строке
ключа, см. [DEBEZIUM](DEBEZIUM.md)). PG-партиционирование
по HASH(user_id) и Kafka-партиционирование — независимые
механизмы с разными хэшами: партиция топика не обязана
совпадать с PG-партицией, smoke-тест payments проверяет
именно Kafka-инвариант (пининг pick_id + kafka_murmur2,
см. [SMOKE_TEST](SMOKE_TEST.md)).

publish_via_partition_root появился в PostgreSQL 11 —
на 17-й версии доступен по умолчанию.

## Раннер grants

```bash
cat docker/init/source/99-grants.sh
```
```bash
#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  -v debezium_user="$SOURCE_DEBEZIUM_USER" \
  -f /docker-entrypoint-initdb.d/99-grants.sql.tpl
```

## SQL-шаблон grants

```bash
cat docker/init/source/99-grants.sql.tpl
```
```bash
GRANT SELECT ON public.orders TO :"debezium_user";
GRANT SELECT ON public.payments TO :"debezium_user";
```

Номер 99 — выполнить последним: grants выдаются после создания
обеих таблиц, от которых зависят. GRANT SELECT — Debezium
при initial snapshot читает таблицы под этой ролью;
SELECT для реплицируемых таблиц по publication не проверяется,
но без grants упадёт снапшот.

Демо-данные можно менять свободно: smoke-сценарии берут id
выше max(PG, CH) и нетто-нейтральны (см. [SMOKE_TEST](SMOKE_TEST.md)).