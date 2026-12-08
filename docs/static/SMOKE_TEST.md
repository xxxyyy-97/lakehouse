path: ~/projects/lakehouse/docs/SMOKE_TEST.md
description:
Пошаговый смоук-тест всего CDC pipeline: источник → Kafka → MinIO → ClickHouse SCD2.
Выполнять после поднятия стенда и применения коннекторов.


----------

## Предусловия

Стенд поднят (`docker compose up -d`), все сервисы healthy/exited(0).
Коннекторы применены (`docker compose run --rm jikkou apply --files connectors/`).
Подожди 1–2 минуты пока отработают init-скрипты и первый refresh MV.

## Фаза 1: Проверка начального состояния

В источнике из коробки 2 записи (из [02-table-orders.sql](../../docker/init/source/02-table-orders.sql)).

**Источник:**
```bash
docker exec -it pg-source psql -U postgres -d app -c "SELECT * FROM public.orders ORDER BY id;"
```
Ожидание: id=1 (500.00, new), id=2 (250.50, new).

**Kafka:**
```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 --topic app.public.orders \
  --from-beginning --max-messages 2 \
  --property print.key=true --property key.separator=" | "
```
Ожидание: 2 записи с op=r (snapshot read).

**MinIO:**
Открой http://localhost:9001 → бакет warehouse → cdc/orders_hist/app.public.orders/partition=0/.
Ожидание: хотя бы один .json файл.

**ClickHouse журнал:**
```bash
docker exec -it clickhouse ch-query \
"SELECT kafka_offset, op, deleted, id, status, amount
   FROM lake.v_orders_hist 
  ORDER BY kafka_offset"
```
Ожидание: 10 строк "из коробки", op=R, deleted=0.

**ClickHouse SCD2:**
```bash
docker exec -it clickhouse ch-query \
"SELECT id, status, is_current, is_deleted, valid_from, valid_to
   FROM lake.v_orders_scd2
  ORDER BY id, valid_from"
```
Ожидание: 10 строк "из коробки", is_current=1, is_deleted=0, valid_to=2299-12-31.

## Фаза 2: DML в разных транзакциях

Каждый шаг — отдельная транзакция. После каждого шага жди **~10 секунд**
(5s ротация S3 sink + 2s refresh MV), затем проверяй результат.

**Шаг 1: INSERT id=11**
```bash
docker exec -it pg-source psql -U postgres -d app -c \
  "INSERT INTO public.orders(id,customer_id,amount,status) VALUES (11,200,10.00,'new');"
```
Проверка через 10с:
```bash
docker exec -it clickhouse ch-query \
"SELECT id, status, is_current, is_deleted
   FROM lake.v_orders_scd2
  WHERE id = 11"
```
Ожидание: 1 строка, status=new, is_current=1, is_deleted=0.

**Шаг 2: UPDATE id=2 и DELETE id=3**
```bash
docker exec -it pg-source psql -U postgres -d app -c \
"UPDATE public.orders SET status='paid', updated_at=now() WHERE id=2;
 DELETE FROM public.orders WHERE id=3;"
```
Проверка через 10с:
```bash
docker exec -it clickhouse ch-query \
"SELECT id, status, is_current, is_deleted, valid_from, valid_to
   FROM lake.v_orders_scd2 
  WHERE id in(2,3) 
  ORDER BY id, valid_from"
```
Ожидание: по 2 строки на каждую запись:
- Первая: new, is_current=0. Вторая: paid, is_current=1.
- Первая: new, is_current=0, is_deleted=0. Вторая: new, is_current=1, is_deleted=1.

**Шаг 3: INSERT id=12,13,14**
```bash
docker exec -it pg-source psql -U postgres -d app -c \
"INSERT INTO public.orders(id,customer_id,amount,status) 
 VALUES (12,200,10.00,'new'),(13,200,10.00,'new'),(14,200,10.00,'new');"
```
Проверка через 10с:
```bash
docker exec -it clickhouse ch-query \
"SELECT id, status, is_current
   FROM lake.v_orders_scd2
  WHERE is_current = 1 
    AND is_deleted = 0 
  ORDER BY id"
```
Ожидание: все строки из источника.

## Фаза 3: Финальная проверка

**Полная история id=2 (new → paid):**
```bash
docker exec -it clickhouse ch-query \
"SELECT id, status, is_deleted, valid_from, valid_to, is_current
   FROM lake.v_orders_scd2 
  WHERE id = 2 
  ORDER BY valid_from";
```

**Point-in-time запрос (подставь свой timestamp между шагами 1 и 2):**
```bash
docker exec -it clickhouse ch-query \
"SELECT id, status, is_deleted
   FROM lake.v_orders_scd2
  WHERE toDateTime64('2026-12-05 13:00:00', 3, 'UTC') BETWEEN valid_from AND valid_to
    AND is_deleted = 0
  ORDER BY id"
```
Ожидание: только те строки, которые были активны на указанный момент.

**Количество версий в журнале vs SCD2:**
```bash
docker exec -it clickhouse ch-query --raw \
"SELECT count() AS hist_rows FROM lake.v_orders_hist FORMAT PrettyCompact;
 SELECT count() AS scd2_rows FROM lake.v_orders_scd2 FORMAT PrettyCompact;"
```
hist_rows ≥ scd2_rows (SCD2 схлопывает внутритранзакционные промежуточные состояния).

> [!TIP]
> Если данные не появились через 65 секунд:
> 1. Проверь статус коннекторов: `curl -s localhost:8083/connectors?expand=status | jq '.[].status.connector.state'`
> 2. Проверь файлы в MinIO UI
> 3. Проверь refresh MV: `SELECT * FROM system.view_refreshes WHERE view = 'orders_versions_mv'`
> 4. Проверь логи: `docker compose logs connect --tail=50`
