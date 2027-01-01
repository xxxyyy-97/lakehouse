path: ~/projects/lakehouse/docs/SMOKE_TEST.md
description:
Автоматический сквозной тест: развертывание стенда с нуля,
доступность сервисов, проверка стека мониторинга (метрики + логи + provisioning),
применение коннекторов через jikkou,
проверка SCD2-сценариев orders и payments на живом пайплайне
и смоук BI-слоя Superset.


----------

## Что проверяет smoke

Пять скриптов в docker/scripts/ выполняются по порядку:
1. smoke-checks.sh — доступность сервисов: init-контейнеры
   завершились, все endpoints отвечают;
2. smoke-apply-connectors.sh — коннекторы применяются через jikkou;
3. smoke-e2e-orders.sh — сквозной сценарий orders:
   снапшот → INSERT → Kafka → MinIO → ClickHouse → UPDATE → DELETE;
4. smoke-e2e-payments.sh — то же для payments плюс проверка
   партиционности и водяных знаков;
5. smoke-superset.sh — Superset жив, бандл импортирован,
   конфиги чартов исполняются через ClickHouse.

Checks идут до apply не случайно: на недоступных сервисах
jikkou падал бы с невнятной ошибкой, checks дают понятную
диагностику раньше. Сами данные в этот момент ещё не текут —
конвейер запускается только после применения коннекторов,
поэтому о появлении снапшота checks не спрашивает.

Первый FAIL (exit 1) прерывает скрипт и job целиком —
стенд либо проходит тест, либо падение разбирается по логам.

## CI-workflow

```bash
cat .github/workflows/smoke.yml
```
```yaml
name: smoke

on:
  push:
    branches: [main]
  # pull_request:
  workflow_dispatch:

jobs:
  smoke:
    runs-on: ubuntu-latest
    defaults:
      run:
        working-directory: docker
    timeout-minutes: 30
    steps:
      - uses: actions/checkout@v5

      - name: Create .env (значения только для smoke, не продовые)
        run: cp .env.example .env

      - name: Start stack from scratch
        run: |
          docker compose down -v --remove-orphans || true
          docker compose up -d

      - name: Smoke checks
        run: bash scripts/smoke-checks.sh

      - name: Smoke apply connectors
        run: bash scripts/smoke-apply-connectors.sh

      - name: Smoke e2e orders
        run: bash scripts/smoke-e2e-orders.sh

      - name: Smoke e2e payments
        run: bash scripts/smoke-e2e-payments.sh

      - name: Smoke superset
        run: bash scripts/smoke-superset.sh

      - name: Smoke monitoring
        run: bash scripts/smoke-monitoring.sh

      - name: Dump logs on failure
        if: failure()
        run: docker compose logs --tail=100
```

## Как запускается в CI

Триггеры: push в main и ручной запуск (workflow_dispatch).
Шаги: checkout → .env копируется из .env.example (значения только
для smoke, не продовые) → docker compose down -v --remove-orphans
(стенд с нуля, включая тома) → docker compose up -d → пять скриптов по очереди.
Таймаут job — 30 минут; при падении выгружаются хвосты логов всех контейнеров 
(docker compose logs --tail=100).

## Проверка стенда после старта

```bash
cat docker/scripts/smoke-checks.sh
```
```bash
#!/usr/bin/env bash
set -uo pipefail
set -a; [ -f .env ] && . ./.env; set +a
source scripts/smoke-utils.sh

echo "== 1. Init-контейнеры завершились успешно =="
for c in trino-config-init hue-config-init clickhouse-config-init minio-init superset-init; do
  state=$(docker inspect -f '{{.State.Status}}/{{.State.ExitCode}}' "$c" 2>/dev/null || echo missing)
  [ "$state" = "exited/0" ] && ok "$c" || fail "$c: $state"
done

echo "== 2. Trino: каталоги и живой запрос =="
if poll_http "Trino" "http://localhost:8080/v1/info"; then
  catalogs=""
  for _ in $(seq 1 60); do
    catalogs=$(docker exec trino trino --execute 'SHOW CATALOGS' 2>&1) \
      && [ -n "$catalogs" ] && break
    sleep 5
  done
  echo "SHOW CATALOGS: $catalogs"
  for cat in ${EXPECTED_CATALOGS:-hive iceberg system}; do
    echo "$catalogs" | grep -qw "$cat" \
      && ok "Каталог $cat присутствует" \
      || fail "Каталога $cat нет"
  done
fi

echo "== 3a. ClickHouse =="
if poll_http "ClickHouse HTTP" "http://localhost:8123/ping"; then
  [ "$(curl -s "http://localhost:8123/?user=${CLICKHOUSE_USER}&password=${CLICKHOUSE_PASSWORD}" --data 'SELECT 1')" = "1" ] \
    && ok "SELECT 1" || fail "SELECT 1 не вернул 1"
fi

echo "== 3b. ClickHouse: снапшот в orders_versions с нулевым оффсетом =="
for i in $(seq 1 24); do
  STATE=$(SQL_VERBOSE=1 chq "SELECT count(), ifNull(min(kafka_offset), -1), ifNull(max(kafka_offset), -1)
               FROM lake.orders_versions") || STATE="0 -1 -1"
  read -r CNT MIN_OFF MAX_OFF <<< "$STATE"
  if [ "$MIN_OFF" = "0" ]; then
    ok "снапшот в orders_versions: min(kafka_offset)=0 (попытка $i, строк: $CNT)"
    break
  fi
  [ "$i" = 24 ] && fail "в orders_versions нет оффсета 0 за 2 минуты; состояние: строк=$CNT, min=$, max=$"
  echo "...попытка $i/24: строк=$CNT, min=${MIN_OFF}, max=${MAX_OFF}"
  sleep 5
done

echo "== 4. PostgreSQL (pg-source) =="
if docker exec pg-source pg_isready >/dev/null 2>&1; then
  ok "pg_isready"
else
  fail "pg-source не принимает соединения"
fi

SELECT1=$(SQL_VERBOSE=1 pg -tAc 'SELECT 1')
[ "$SELECT1" = "1" ] && ok "SELECT 1 через psql" || fail "psql SELECT 1 не прошёл"

ORDERS_COUNT=$(SQL_VERBOSE=1 pg -tAc 'SELECT count(*) FROM public.orders;')
if [ -n "$ORDERS_COUNT" ]; then
  ok "public.orders доступна, строк: $ORDERS_COUNT"
  SQL_VERBOSE=1 pg -c 'SELECT id, customer_id, amount, status, updated_at FROM public.orders ORDER BY id LIMIT 5;'
else
  fail "public.orders недоступна"
fi

echo "== 5. Kafka Connect =="
if poll_http "Connect REST" "http://localhost:8083/connector-plugins"; then
  plugins=$(curl -s http://localhost:8083/connector-plugins)
  echo "$plugins" | grep -q "PostgresConnector" \
    && ok "Debezium Postgres в списке плагинов" \
    || fail "Debezium Postgres не найден: $plugins"
fi

echo "== 6. MinIO =="
poll_http "MinIO health" "http://localhost:9000/minio/health/live"

echo "== 7. Kafka: брокер отвечает =="
if docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
  ok "kafka-topics --list"
else
  fail "kafka-topics недоступен"
fi

echo "== 8. Hue =="
poll_http "Hue" "http://localhost:8888/" "302"

echo "SMOKE CHECKS PASSED"
```

## Этапы smoke-checks

Только доступность, без данных:
1. Init-контейнеры (trino-config-init, hue-config-init,
   clickhouse-config-init, minio-init, superset-init) завершены с кодом 0;
2. Trino: /v1/info отвечает, SHOW CATALOGS содержит
   hive, iceberg, system (список переопределяется
   переменной EXPECTED_CATALOGS);
3. ClickHouse: HTTP /ping и SELECT 1;
4. PostgreSQL: pg_isready, SELECT 1, таблица public.orders
    читается;
5. Kafka Connect: REST доступен, PostgresConnector в списке
   плагинов;
6. MinIO: /minio/health/live;
7. Kafka: kafka-topics --list отрабатывает;
8. Hue: главная страница отвечает (ожидается HTTP 302).

## Применение коннекторов

```bash
cat docker/scripts/smoke-apply-connectors.sh
```
```bash
#!/usr/bin/env bash
set -uo pipefail
source scripts/smoke-utils.sh

echo "== 1. Регистрация коннекторов (jikkou) =="
if docker compose run --rm jikkou apply --files connectors/; then
  ok "jikkou apply"
else
  fail "jikkou apply упал"
fi

echo "APPLY CONNECTORS PASSED"
```

Один шаг: docker compose run --rm jikkou apply --files connectors/
— контейнер jikkou запускается из tools-профиля разово.
Подробности конфигурации — [JIKKOU_CONFIG](JIKKOU_CONFIG.md),
содержимое манифестов — [DEBEZIUM](DEBEZIUM.md).

С этого момента конвейер начинает жить: source-коннектор
снимает initial snapshot таблиц PostgreSQL и тянет его через
Kafka в S3, sink флашит в ClickHouse — таблицы версий
наполняются. Проверка снапшота (min(kafka_offset)=0 в
lake.orders_versions) выполняется дальше, в e2e-сценарии,
а не здесь.

## E2E-сценарий orders

```bash
cat docker/scripts/smoke-e2e-orders.sh
```
```bash
#!/usr/bin/env bash
set -uo pipefail
set -a; [ -f .env ] && . ./.env; set +a
source scripts/smoke-utils.sh

TOPIC="app.public.orders"
BUCKET_PATH="local/warehouse/cdc/orders_hist"
N=2   # сколько строк вставляем; также ЧЁТНОЕ число записей на каждый DML-шаг:
      # sink с flush.size=2 флашит батч только при парной записи, одиночный
      # UPDATE/DELETE повиснет в буфере до ротейта

echo "== 1. Коннекторы в RUNNING =="
wait_connectors

echo "== 2. INSERT в public.orders =="
# id уникальны между прогонами: e2e нетто-нейтрален (INSERT+DELETE),
# PG после прогона откатывается, а SCD2 в CH копится — потолок берём по обоим
PG_MAX=$(pg -tAc 'SELECT coalesce(max(id),0) FROM public.orders;')
CH_MAX=$(chq "SELECT coalesce(max(id),0) FROM lake.orders_versions")
ID1=$(( (PG_MAX > CH_MAX ? PG_MAX : CH_MAX) + 1 ))
ID2=$((ID1+1))

BEFORE=$(kafka_offsets "$TOPIC")  # снимок ДО вставки
SQL_VERBOSE=1 pg -c "INSERT INTO public.orders(id, customer_id, amount, status)
       VALUES (${ID1}, 777, 42.00, 'new'), (${ID2}, 777, 43.00, 'new');"
ok "INSERT: id=${ID1}, ${ID2}"

echo "== 3. Записи дошли до топика ${TOPIC} =="
for i in $(seq 1 60); do
  AFTER=$(kafka_offsets "$TOPIC")
  if [ "$AFTER" -ge $((BEFORE+N)) ]; then
    ok "офсеты выросли: ${BEFORE} → ${AFTER} (попытка $i)"
    break
  fi
  [ "$i" = 60 ] && fail "офсеты не выросли за 5 минут (${BEFORE} → ${AFTER})"
  echo "...попытка $i, офсеты: ${BEFORE} → ${AFTER}"
  sleep 5
done

echo "== 4. Записи доехали до MinIO (${BUCKET_PATH}) =="
for i in $(seq 1 60); do
  CONTENT=$(minio_cat "$BUCKET_PATH")
  if echo "$CONTENT" | grep -q "\"id\": *${ID1}" && echo "$CONTENT" | grep -q "\"id\": *${ID2}"; then
    ok "записи id=${ID1}, ${ID2} в MinIO (попытка $i, объектов: $(minio_count "$BUCKET_PATH"))"
    break
  fi
  [ "$i" = 60 ] && {
    echo "--- объекты в ${BUCKET_PATH}: ---"
    minio_find "$BUCKET_PATH"
    echo "--- хвост содержимого: ---"
    echo "$CONTENT" | tail -5
    fail "записей id=${ID1}, ${ID2} нет за 5 минут — выше список объектов и хвост их содержимого"
  }
  echo "...попытка $i, объектов: $(minio_count "$BUCKET_PATH")"
  sleep 5
done

echo "== 5. Записи доехали до ClickHouse (v_orders_scd2) =="
SQL_FOUND="SELECT count() FROM lake.v_orders_scd2
           WHERE id IN (${ID1}, ${ID2}) AND is_current = 1 AND is_deleted = 0"
echo "SQL> $SQL_FOUND" >&2

for i in $(seq 1 60); do
  FOUND=$(chq "$SQL_FOUND")
  [ "$FOUND" = "2" ] && { ok "обе записи в v_orders_scd2, is_current=1 (попытка $i)"; break; }
  [ "$i" = 60 ] && fail "записей id=${ID1}, ${ID2} в v_orders_scd2 нет за 5 минут (найдено: ${FOUND})"
  echo "...попытка $i, найдено: ${FOUND}"
  sleep 5
done

echo "== 6. UPDATE: старые версии закрыты, новые актуальны =="
SQL_VERBOSE=1 pg -c "UPDATE public.orders SET amount = 99.99 WHERE id IN (${ID1}, ${ID2});"

SQL_SCD2="SELECT countIf(is_current = 0 AND amount IN (42.00, 43.00)),
                 countIf(is_current = 1 AND amount = 99.99)
          FROM lake.v_orders_scd2
          WHERE id IN (${ID1}, ${ID2})"
echo "SQL> $SQL_SCD2" >&2

for i in $(seq 1 60); do
  read -r CLOSED CURRENT <<< "$(chq "$SQL_SCD2")"
  if [ "$CLOSED" = "2" ] && [ "$CURRENT" = "2" ]; then
    ok "SCD2: обе старые версии закрыты, обе новые актуальны (попытка $i)"
    break
  fi
  [ "$i" = 60 ] && fail "SCD2 не сработал за 5 минут: закрытых=${CLOSED}, актуальных=${CURRENT}"
  echo "...попытка $i, закрытых: ${CLOSED}, актуальных: ${CURRENT}"
  sleep 5
done

echo "== 7. DELETE: актуальные версии помечены is_deleted=1 =="
SQL_VERBOSE=1 pg -c "DELETE FROM public.orders WHERE id IN (${ID1}, ${ID2});"

SQL_DEL="SELECT countIf(is_current = 1 AND is_deleted = 1)
         FROM lake.v_orders_scd2
         WHERE id IN (${ID1}, ${ID2})"
echo "SQL> $SQL_DEL" >&2

for i in $(seq 1 60); do
  DL=$(chq "$SQL_DEL")
  if [ "$DL" = "2" ]; then
    ok "DELETE: обе актуальные версии id=${ID1}, ${ID2} помечены is_deleted=1 (попытка $i)"
    break
  fi
  [ "$i" = 60 ] && fail "DELETE не дошёл до SCD2 за 5 минут (помечено удалёнными: ${DL})"
  echo "...попытка $i, помечено удалёнными: ${DL}"
  sleep 5
done

echo "== 8. Сверка: актуальные версии в CH = строкам в PG =="
PG_COUNT=$(SQL_VERBOSE=1 pg -tAc 'SELECT count(*) FROM public.orders;')
CH_COUNT=$(SQL_VERBOSE=1 chq "SELECT countIf(is_current = 1 AND is_deleted = 0) FROM lake.v_orders_scd2")
if [ "$PG_COUNT" = "$CH_COUNT" ]; then
  ok "актуальных версий в CH: ${CH_COUNT} = PG: ${PG_COUNT}"
else
  fail "расхождение: PG=${PG_COUNT}, CH=${CH_COUNT}"
fi

echo "== 9. Тест iceberg движка =="
SQL_VERBOSE=1 chq "CREATE TABLE IF NOT EXISTS lake.orders_parquet ENGINE = Iceberg('http://minio:9000/warehouse/iceberg/demo/orders_cdc/')"

SQL_VERBOSE=1 chq "select op_raw, is_deleted , max(id),  max(kafka_partition),max(kafka_offset), count()
from lake.orders_parquet
group by op_raw, is_deleted FORMAT PrettyCompact"
echo "E2E ORDERS PASSED"
```

## Сценарий orders

Полный жизненный цикл двух записей в пайплайне
PG → Kafka → MinIO → ClickHouse (SCD2-витрина lake.v_orders_scd2):

- предусловие: снапшот orders уже в v_orders_scd2,
  min(kafka_offset)=0 — начальный снимок прочитан с начала
  топика (поллинг до 2 минут);
- INSERT двух строк с id выше потолка max(PG, CH) — прогоны
  нейтральны: e2e откатывается DELETE, но SCD2-история в CH
  копится, поэтому потолок берётся по обеим таблицам;
- ожидание роста офсетов топика app.public.orders;
- поиск обеих записей в MinIO (префикс
  local/warehouse/cdc/orders_hist);
- появление записей в v_orders_scd2 с is_current=1;
- UPDATE amount=99.99: старые версии закрыты (is_current=0,
  amount=42/43), новые актуальны;
- DELETE: актуальные версии помечены is_deleted=1;
- финальная сверка: число актуальных версий в CH равно
  числу строк в PG.
- Iceberg engine: создаётся lake.orders_parquet и читается
  demo.orders_cdc напрямую из ClickHouse;

Все ожидания — поллинг с шагом 5 секунд и таймаутом 5 минут.

N=2 и вообще чётность записей на каждый DML-шаг — не прихоть:
sink с flush.size=2 флашит батч только по парной записи,
одиночный UPDATE/DELETE повис бы в буфере до ротейта
(rotate.schedule.interval.ms, см. [DEBEZIUM](DEBEZIUM.md)).

## E2E-сценарий payments

```bash
cat docker/scripts/smoke-e2e-payments.sh
```
```bash
#!/usr/bin/env bash
# e2e-payments.sh — UPDATE/DELETE по партициям + сверка SCD2 (payments)
# Запуск после smoke-e2e.sh на живом стенде (без down -v)
set -uo pipefail
set -a; [ -f .env ] && . ./.env; set +a
source scripts/smoke-utils.sh

TOPIC="app.public.payments"
BUCKET_PATH="local/warehouse/cdc/payments_hist"
N=6   # 6 новых строк: 2 UPDATE, 2 DELETE, 2 нетронутых — чётные батчи под flush.size=2

echo "== 1. Коннекторы в RUNNING =="
wait_connectors

echo "== 2. Предусловие: снапшот payments уже в CH =="
SQL_SEED="SELECT countIf(is_current = 1 AND is_deleted = 0) FROM lake.v_payments_scd2"
echo "SQL> $SQL_SEED" >&2
for i in $(seq 1 60); do
  SEED=$(chq "$SQL_SEED")
  [ "$SEED" -ge 8 ] && { ok "актуальных версий: ${SEED} (попытка $i)"; break; }
  [ "$i" = 60 ] && fail "в v_payments_scd2 меньше 8 актуальных версий (${SEED}) — сначала снапшот"
  echo "...попытка $i, актуальных: ${SEED}"
  sleep 5
done

echo "== 3. Партиции топика и consumer-ы sink =="
SINK_GROUP="connect-s3-payments-sink"

PARTITIONS=$(docker exec kafka kafka-topics --bootstrap-server kafka:9092 \
  --describe --topic "$TOPIC" \
  | grep -o 'PartitionCount: *[0-9]*' | awk '{print $2}')
[ "$PARTITIONS" = "4" ] && ok "у топика ${PARTITIONS} партиции" \
  || fail "у топика ${TOPIC} партиций: ${PARTITIONS}, ожидалось 4 — проверь манифест KafkaTopic"

for i in $(seq 1 12); do
  if sink_settled "$SINK_GROUP" 4; then
    ok "у sink 4 consumer-а по одному на партицию (попытка $i)"
    break
  fi
  [ "$i" = 12 ] && {
  echo "--- kafka-consumer-groups --describe ${SINK_GROUP}: ---"
  docker exec kafka kafka-consumer-groups --bootstrap-server kafka:9092 \
    --describe --group "$SINK_GROUP"
  fail "группа ${SINK_GROUP}: закреплений/member-ов не равно 4 — см. describe выше"
}
  sleep 5
done

echo "== 4. INSERT в public.payments (по 2 записи на партицию) =="
PG_MAX=$(pg -tAc 'SELECT coalesce(max(id),0) FROM public.payments;')
CH_MAX=$(chq "SELECT coalesce(max(id),0) FROM lake.payments_versions")
START=$(( (PG_MAX > CH_MAX ? PG_MAX : CH_MAX) + 1 ))

NPARTS=4; PER_PART=2
ids=(); uids=()
last=$((START-1))
for part in $(seq 0 $((NPARTS-1))); do
  uid=$(((part+1)*100))
  for _ in $(seq $PER_PART); do
    last=$(pick_id "$part" $((last+1)))
    ids+=("$last"); uids+=("$uid")
  done
done
BEFORE=$(kafka_offsets "$TOPIC")

VALUES=""
first=1
for k in "${!ids[@]}"; do
  comma=$([ $first = 1 ] && echo "" || echo ","); first=0
  VALUES="${VALUES}${comma}
              (${ids[k]}, ${uids[k]}, 10.00, 'new')"
done

SQL_VERBOSE=1 pg -c "INSERT INTO public.payments(id, user_id, amount, status) VALUES
       ${VALUES};"
ok "INSERT: 8 записей по 2 на партицию (user_id=(part+1)*100), id=${ids[*]}"

ALL_IDS=$(IFS=,; echo "${ids[*]}")

echo "== 5. Записи дошли до топика ${TOPIC} =="
for i in $(seq 1 60); do
  AFTER=$(kafka_offsets "$TOPIC")
  if [ "$AFTER" -ge $((BEFORE+N)) ]; then
    ok "офсеты выросли: ${BEFORE} → ${AFTER} (попытка $i)"
    break
  fi
  [ "$i" = 60 ] && fail "офсеты не выросли за 5 минут (${BEFORE} → ${AFTER})"
  echo "...попытка $i, офсеты: ${BEFORE} → ${AFTER}"
  sleep 5
done

echo "== 6. Записи доехали до MinIO (${BUCKET_PATH}) =="
for i in $(seq 1 60); do
  CONTENT=$(minio_cat "$BUCKET_PATH")
  FOUND_IDS=$(for id in ${ALL_IDS//,/ }; do
                echo "$CONTENT" | grep -q "\"id\": *${id}" && echo "$id"
              done | wc -l)

  if [ "$FOUND_IDS" = "8" ]; then
    ok "все 8 записей в MinIO (попытка $i, объектов: $(minio_count "$BUCKET_PATH"))"
    break
  fi

  [ "$i" = 60 ] && {
    echo "--- объекты в ${BUCKET_PATH}: ---"
    minio_find "$BUCKET_PATH"
    fail "не все записи в MinIO за 5 минут (найдено id: ${FOUND_IDS}/8)"
  }

  echo "...попытка $i, найдено id: ${FOUND_IDS}/8, объектов: $(minio_count "$BUCKET_PATH")"
  sleep 5
done

echo "== 7. Записи доехали до ClickHouse (v_payments_scd2) =="
SQL_FOUND="SELECT countIf(is_current = 1 AND is_deleted = 0)
FROM lake.v_payments_scd2 
WHERE id IN (${ALL_IDS})"
echo "SQL> $SQL_FOUND" >&2

for i in $(seq 1 60); do
  FOUND=$(chq "$SQL_FOUND")
  [ "$FOUND" = "8" ] && { ok "8 актуальных версий в v_payments_scd2 (попытка $i)"; break; }
  [ "$i" = 60 ] && fail "записей id=${ALL_IDS} нет в v_payments_scd2 за 5 минут (найдено: ${FOUND})"
  echo "...попытка $i, найдено: ${FOUND}"
  sleep 5
done

echo "== 8. UPDATE: старые версии закрыты, новые settled =="
SQL_VERBOSE=1 pg -c "UPDATE public.payments SET status = 'settled' WHERE id IN (${ALL_IDS});"

SQL_SCD2="SELECT countIf(is_current = 0 AND status = 'new'),
                 countIf(is_current = 1 AND status = 'settled')
          FROM lake.v_payments_scd2 WHERE id IN (${ALL_IDS})"
echo "SQL> $SQL_SCD2" >&2

for i in $(seq 1 60); do
  read -r CLOSED CURRENT <<< "$(chq "$SQL_SCD2")"
  if [ "$CLOSED" = "8" ] && [ "$CURRENT" = "8" ]; then
    ok "SCD2: старые версии закрыты, новые актуальны (попытка $i)"
    break
  fi
  [ "$i" = 60 ] && fail "SCD2 не сработал за 5 минут: закрытых=${CLOSED}, актуальных=${CURRENT}"
  echo "...попытка $i, закрытых: ${CLOSED}, актуальных: ${CURRENT}"
  sleep 5
done

echo "== 9. Инвариант партиционности: версии одного id — в одной партиции, партиция = (user_id/100 - 1) =="
SQL_PART="SELECT count() FROM (
            SELECT id
            FROM lake.v_payments_scd2
            WHERE id IN (${ALL_IDS}) AND is_deleted = 0
            GROUP BY id
            HAVING uniqExact(kafka_partition) = 1
               AND uniqExact(user_id) = 1
               AND any(user_id) = (any(kafka_partition) + 1) * 100)"
PART_OK=$(SQL_VERBOSE=1 chq "$SQL_PART")
if [ "$PART_OK" = "8" ]; then
  ok "у всех 8 id версии в одной партиции, и это расчётная партиция (ключ → партиция стабилен)"
else
  fail "инвариант нарушен (совпадающих: ${PART_OK}/8) — сверй формат ключа в pick_id с реальным"
fi

echo "== 10. DELETE: актуальные версии помечены is_deleted=1 =="
SQL_VERBOSE=1 pg -c "DELETE FROM public.payments WHERE id IN (${ALL_IDS})"
SQL_MARKED="SELECT countIf(is_deleted = 1) FROM lake.v_payments_scd2 WHERE id IN (${ALL_IDS})"
echo "SQL> $SQL_MARKED" >&2

for i in $(seq 1 12); do
  MARKED=$(chq "$SQL_MARKED")
  [ "$MARKED" = "8" ] && { ok "DELETE: все 8 версий помечены is_deleted=1 (попытка $i)"; break; }
  [ "$i" = 12 ] && fail "версии не помечены is_deleted за минуту — проверь sink и водяные знаки"
  echo "...попытка $i, помечено: ${MARKED}"
  sleep 5
done

echo "== 11. Водяные знаки per-partition догнали каждую тронутую партицию =="
# имя таблицы водяных знаков payments — сверь с orders (watermarks_orders_versions)
SQL_WM="SELECT countIf(w.kafka_offset >= t.max_offset)
        FROM (
          SELECT kafka_partition, max(kafka_offset) AS max_offset
          FROM lake.v_payments_scd2
          WHERE id IN (${ALL_IDS})
          GROUP BY kafka_partition
        ) AS t
        INNER JOIN (
          SELECT kafka_partition, max(kafka_offset) AS kafka_offset
          FROM metric.watermarks
          WHERE object_name = 'lake.payments_versions'
          GROUP BY kafka_partition
        ) AS w ON w.kafka_partition = t.kafka_partition"

SQL_TOUCHED="SELECT uniqExact(kafka_partition) FROM lake.v_payments_scd2 WHERE id IN (${ALL_IDS})"

WM_OK=$(SQL_VERBOSE=1 chq "$SQL_WM")
TOUCHED=$(SQL_VERBOSE=1 chq "$SQL_TOUCHED")
[ "$WM_OK" = "$TOUCHED" ] && ok "водяные знаки догнали все ${TOUCHED} тронутых партиций" \
                          || fail "водяных знаков хватило на ${WM_OK} из ${TOUCHED} партиций"


echo "== 12. Сверка: актуальные версии в CH = строкам в PG =="
PG_COUNT=$(SQL_VERBOSE=1 pg -tAc 'SELECT count(*) FROM public.payments;')
CH_COUNT=$(SQL_VERBOSE=1 chq "SELECT countIf(is_current = 1 AND is_deleted = 0) FROM lake.v_payments_scd2")
if [ "$PG_COUNT" = "$CH_COUNT" ]; then
  ok "актуальных версий в CH: ${CH_COUNT} = PG: ${PG_COUNT}"
else
  fail "расхождение: PG=${PG_COUNT}, CH=${CH_COUNT}"
fi

echo "== 13. Тест iceberg движка =="
SQL_VERBOSE=1 chq "CREATE TABLE IF NOT EXISTS lake.payments_parquet ENGINE = Iceberg('http://minio:9000/warehouse/iceberg/demo/payments_cdc/')"

SQL_VERBOSE=1 chq "select op_raw, is_deleted , max(id),  max(kafka_partition),max(kafka_offset), count()
from lake.payments_parquet
group by op_raw, is_deleted FORMAT PrettyCompact"

echo "E2E PAYMENTS PASSED"
```

## Сценарий payments

Проверяет то же, что orders, плюс специфичное для 4 партиций:

- предусловие: снапшот payments уже в v_payments_scd2
  (не меньше 8 актуальных версий);
- у топика app.public.payments ровно 4 партиции
  (проверка манифеста KafkaTopic);
- у sink-группы connect-s3-payments-sink 4 consumer-а,
  по одному на партицию, все закрепления за реальными
  member-ами (sink_settled);
- INSERT 8 записей — по 2 на партицию: id выбираются
  pick_id так, чтобы хэш ключа (id, user_id) попал
  в нужную партицию; user_id конвенционально = (part+1)*100;
- UPDATE status='settled' всех 8 записей: старые версии
  закрыты, новые актуальны;
- инвариант партиционности: у каждого id все версии лежат
  в одной партиции, и это расчётная партиция
  (kafka_partition = user_id/100 - 1);
- DELETE: все 8 версий помечены is_deleted=1;
- водяные знаки: по каждой тронутой партиции watermark из
  metric.watermarks догнал max(kafka_offset) версий этого прогона;
- финальная сверка PG = CH, как в orders.
- Iceberg engine: создаётся lake.payments_parquet и читается
  demo.payments_cdc напрямую из ClickHouse;

## Сценарий superset

```bash
cat docker/scripts/smoke-superset.sh
```
```bash
#!/usr/bin/env bash
# smoke-superset.sh — Superset: жив, активы на месте, линк чарт→датасет цел,
# реальные конфиги чартов исполняются через Superset → ClickHouse
set -uo pipefail
set -a; [ -f .env ] && . ./.env; set +a
source scripts/smoke-utils.sh

BASE="http://localhost:8088"
rm -f /tmp/smoke-chart-ids

echo "== 1. Superset отвечает =="
poll_http "Superset /health" "$BASE/health"

echo "== 2. Логин по API =="
TOKEN=""
for i in $(seq 1 24); do
  TOKEN=$(curl -s -c /tmp/smoke-cj -X POST "$BASE/api/v1/security/login" \
    -H 'Content-Type: application/json' \
    -d "{\"username\":\"${SUPERSET_ADMIN_USER}\",\"password\":\"${SUPERSET_ADMIN_PASSWORD}\",\"provider\":\"db\",\"refresh\":true}" \
    | jq -r '.access_token // empty')
  [ -n "$TOKEN" ] && break
  [ "$i" = 24 ] && fail "Superset не принял логин за 2 минуты"
  echo "...попытка $i"
  sleep 5
done
ok "логин по API"
auth=(-H "Authorization: Bearer $TOKEN")

echo "== 3. Активы импортированы (1 дашборд, 4 чарта, 3 датасета) =="
DASH=$(curl -s "${auth[@]}" "$BASE/api/v1/dashboard/" | jq -r '.count')
[ "$DASH" = "1" ] && ok "дашборд: $DASH" || fail "дашбордов: $DASH, ожидается 1"

CHARTS_JSON=$(curl -s "${auth[@]}" "$BASE/api/v1/chart/")
for uuid_name in \
  "324ea075-179b-4193-80ef-a018cff19aa4:Метрики пайплайна" \
  "3e2d8ff3-852d-40be-8f72-b3003f0b6ea9:Заказы: состояния" \
  "072ee398-d803-4bd1-a00c-06966044ff0c:Платежи: состояния" \
  "165a8911-4d9f-424e-a9fd-7df5c9ad31b2:Watermarks: по потокам"; do
  uuid="${uuid_name%%:*}"; name="${uuid_name#*:}"
  ID=$(echo "$CHARTS_JSON" | jq -r --arg u "$uuid" '.result[] | select(.uuid==$u) | .id' | head -1)
  [ -n "$ID" ] && ok "чарт «$name» (id=$ID)" || fail "чарта «$name» (uuid=$uuid) нет"
  echo "$ID" >> /tmp/smoke-chart-ids
done

DATASETS=$(curl -s "${auth[@]}" "$BASE/api/v1/dataset/?q=(page_size:50)" | jq -r '[.result[].table_name] | join(", ")')
for name in v_pipeline_metrics v_state_metrics v_watermark_metrics; do
  echo "$DATASETS" | grep -qw "$name" && ok "датасет $name" || fail "датасета $name нет; есть: $DATASETS"
done


echo "== 4. Линк чарт → датасет (импорт ремапит datasource_id) =="
DS_IDS=$(curl -s "${auth[@]}" "$BASE/api/v1/dataset/?q=(page_size:50)" | jq -r '[.result[].id] | join(" ")')
declare -A CHART_DS
while read -r cid; do
  read -r DSID DSN <<< "$(curl -s "${auth[@]}" "$BASE/api/v1/chart/${cid}" \
    | jq -r '[.result.datasource_id, .result.slice_name] | @tsv')"
  [ -n "$DSID" ] || fail "чарт $cid: datasource_id пуст — чарт осиротел после импорта"
  echo " $DS_IDS " | grep -qw "$DSID" \
    && ok "чарт $cid ($DSN) → датасет id=$DSID" \
    || fail "чарт $cid ($DSN) ссылается на datasource_id=$DSID, а есть только: $DS_IDS"
  CHART_DS[$cid]=$DSID
done < /tmp/smoke-chart-ids


echo "== 5. Конфиги чартов исполняются (saved query_context, datasource ремапится на лету) =="
CSRF=$(curl -s -b /tmp/smoke-cj -c /tmp/smoke-cj "${auth[@]}" \
  "$BASE/api/v1/security/csrf_token/" | jq -r .result)
while read -r cid; do
  DETAIL=$(curl -s "${auth[@]}" "$BASE/api/v1/chart/${cid}")
  # минимальный ремап: только верхний datasource и form_data — queries не трогаем
  QC=$(echo "$DETAIL" | jq -c --arg ds "${CHART_DS[$cid]}" '
    .result.query_context
    | if . == null then empty else fromjson end
    | .datasource = {"id": ($ds | tonumber), "type": "table"}
    | .form_data.datasource = ($ds + "__table")' 2>/dev/null)
  [ -n "$QC" ] || fail "чарт $cid: query_context пуст или не парсится — конфиг чарта битый"

  RES=$(curl -s -w $'\n%{http_code}' -b /tmp/smoke-cj "${auth[@]}" \
    -H "X-CSRFToken: $CSRF" -H 'Content-Type: application/json' \
    -X POST "$BASE/api/v1/chart/data" -d "$QC")
  CODE=$(echo "$RES" | tail -n1)
  BODY=$(echo "$RES" | sed '$d')

  if [ "$CODE" = "200" ]; then
    STATUS=$(echo "$BODY" | jq -r '.result[0].status // empty' 2>/dev/null)
    if [ "$STATUS" = "success" ]; then
      ok "чарт $cid: конфиг исполнился (строк: $(echo "$BODY" | jq -r '.result[0].rowcount // "?"' 2>/dev/null))"
    else
      MSG=$(echo "$BODY" | jq -r '.result[0].error.message // .errors[0].message // empty' 2>/dev/null)
      fail "чарт $cid: status=$STATUS — $MSG"
    fi
  else
    echo "---- superset: последние ошибки из лога ----"
    docker logs superset --tail 200 2>&1 | grep -iE "error|traceback|exception" | tail -15
    fail "чарт $cid: HTTP $CODE вместо 200"
  fi
done < /tmp/smoke-chart-ids

echo "SMOKE SUPERSET PASSED"
```

## Сценарий superset

Запускается после e2e-сценариев: к этому моменту в ClickHouse
уже есть данные и представления, поэтому чарты обязаны отдавать
непустые результаты. Пять ступеней:

- Superset отвечает (/health);
- логин по API: JWT-токен, креды из SUPERSET_ADMIN_*;
- активы на месте: дашборд, четыре чарта (поиск по uuid —
  числа id между средами не переносятся), три датасета;
- линк чарт → датасет: datasource_id каждого чарта входит
  в множество существующих датасетов;
- исполнение конфигов: сохранённый query_context каждого чарта
  уходит в POST /api/v1/chart/data с подменой datasource на
  актуальный id ({"id": N, "type": "table"} и "N__table" в
  form_data). Сохранённый query_context хранит id среды
  экспорта — импорт их не ремапит, поэтому тест подменяет
  так же, как это делает UI при открытии дашборда. Ответ
  проверяется по result[0].status и rowcount.

HTTP-код проверяется явно: не-200 (включая 500 и 404) уходит
в FAIL с хвостом ошибок из docker logs superset.

## Проверка стека мониторинга

```bash
cat docker/scripts/smoke-monitoring.sh
```
```bash
#!/usr/bin/env bash
# smoke-monitoring.sh — стек мониторинга жив и данные реально текут:
# метрики дошли до VM, логи дошли до Loki, Grafana пропровижинила источники
set -uo pipefail
set -a; [ -f .env ] && . ./.env; set +a
source scripts/smoke-utils.sh

echo "== 1. Сервисы мониторинга отвечают =="
poll_http "VictoriaMetrics health" "http://localhost:8428/health"
poll_http "vmagent health"         "http://localhost:8429/health"
poll_http "Loki ready"             "http://localhost:3100/ready"
poll_http "cAdvisor /metrics"      "http://localhost:8081/metrics"
poll_http "Grafana health"         "http://localhost:3000/api/health"

state=$(docker inspect -f '{{.State.Status}}' alloy 2>/dev/null || echo missing)
[ "$state" = "running" ] && ok "alloy запущен" || fail "alloy: $state"

echo "== 2. Метрики дошли до VictoriaMetrics (vmagent скрейпит) =="
for i in $(seq 1 12); do
  UP_JSON=$(curl -s 'http://localhost:8428/api/v1/query?query=up')
  TOTAL=$(echo "$UP_JSON" | jq -r '.data.result | length')
  UP=$(echo "$UP_JSON" | jq -r '[.data.result[] | select(.value[1]=="1")] | length')
  if [ "$TOTAL" -gt 0 ] && [ "$TOTAL" = "$UP" ]; then
    ok "все ${TOTAL} таргетов up (попытка $i)"
    break
  fi
  [ "$i" = 12 ] && fail "таргеты не в up за минуту: ${UP}/${TOTAL} — проверь vmagent и конфиги скрейпа"
  echo "...попытка $i, up: ${UP}/${TOTAL}"
  sleep 5
done

echo "== 3. Метрики контейнеров реально текут (cAdvisor → vmagent → VM) =="
CNT=0
for i in $(seq 1 12); do
  CNT=$(curl -sG 'http://localhost:8428/api/v1/query' \
        --data-urlencode 'query=count(container_memory_usage_bytes{image!=""})' \
        | jq -r '.data.result[0].value[1] // 0')
  [ "$CNT" -gt 0 ] && { ok "метрики контейнеров в VM: ${CNT} серий (попытка $i)"; break; }
  [ "$i" = 12 ] && fail "метрик контейнеров нет в VM за минуту — проверь cAdvisor и relabel в vmagent"
  echo "...попытка $i, серий: ${CNT}"
  sleep 5
done

curl -sG 'http://localhost:8428/api/v1/query' \
  --data-urlencode 'query=topk(3, container_memory_usage_bytes{image!=""})' \
  | jq -r '.data.result[] | "\(.metric.container_label_com_docker_compose_service // "?"): \(.value[1])"'

echo "== 4. Логи доехали до Loki (Alloy → Loki) =="
N=0
for i in $(seq 1 12); do
  RESP=$(curl -sG 'http://localhost:3100/loki/api/v1/query_range' \
      --data-urlencode 'query={container=~".+"}' \
      --data-urlencode 'since=300s' \
      --data-urlencode 'limit=100')
  if echo "$RESP" | jq -e '.status == "success"' >/dev/null 2>&1; then
    N=$(echo "$RESP" | jq -r '[.data.result[].values[]?] | length')
  else
    fail "Loki вернул не success: $(echo "$RESP" | head -c 200)"
  fi
  [ "$N" -gt 0 ] && { ok "в Loki есть свежие логи: ${N} строк за последние 5 минут (попытка $i)"; break; }
  [ "$i" = 12 ] && fail "свежих логов нет за минуту при живом API"
  echo "...попытка $i, строк: ${N}"
  sleep 5
done

echo "== 5. Grafana: провиженнинг жив (datasources, папка, дашборды) =="
AUTH="${GRAFANA_ADMIN_USER}:${GRAFANA_ADMIN_PASSWORD}"

DS=$(curl -s -u "$AUTH" http://localhost:3000/api/datasources | jq -r '[.[].name] | join(", ")')
for name in VictoriaMetrics Loki; do
  echo "$DS" | grep -qw "$name" && ok "datasource $name" || fail "datasource $name отсутствует; есть: $DS"
done

FOLDERS=$(curl -s -u "$AUTH" http://localhost:3000/api/folders | jq -r '[.[].title] | join(", ")')
echo "$FOLDERS" | grep -qw "Lakehouse" \
  && ok "папка Lakehouse создана" \
  || fail "папки Lakehouse нет; есть: $FOLDERS — provisioning провайдера не сработал"

DASH=$(curl -s -u "$AUTH" "http://localhost:3000/api/search?type=dash-db" | jq -r 'length')
[ "$DASH" -ge 1 ] && ok "дашбордов provisioned: $DASH" \
  || fail "дашбордов нет — file-провайдер не нашёл манифесты"

echo "SMOKE MONITORING PASSED"
```

Отдельный скрипт, выполняемый после smoke-checks.sh. Проверяет не только
доступность портов, но и то, что данные реально текут:
1. Health-check: VM, vmagent, Loki, cAdvisor, Grafana, Alloy;
2. Метрики дошли до VM: все таргеты up;
3. Контейнерные метрики есть в VM (count > 0 + topk);
4. Логи дошли до Loki (query_range за 300s);
5. Grafana provisioning: datasource'ы, папка Lakehouse, дашборды.
Подробности — [MONITORING](MONITORING.md).

## Утилиты

```bash
cat docker/scripts/smoke-utils.sh
```
```bash
#!/usr/bin/env bash
ok()   { echo "OK:   $1"; }
fail() { echo "FAIL: $1"; exit 1; }

# sql_log — печатает SQL в stderr, только если SQL_VERBOSE=1
# (DML вызываем с SQL_VERBOSE=1; полл-запросы молчат)
sql_log() {
  [ "${SQL_VERBOSE:-0}" = "1" ] && echo "SQL> $*" >&2 || true
}

# pg — psql-обёртка, креды из .env
pg() {
  : "${SOURCE_DB_USER:?SOURCE_DB_USER не задан — проверь .env}"
  : "${SOURCE_DB_NAME:?SOURCE_DB_NAME не задан — проверь .env}"
  sql_log "$@"
  docker exec pg-source psql -U "${SOURCE_DB_USER}" -d "${SOURCE_DB_NAME}" "$@"
}

# chq — ch-query обёртка для ClickHouse
chq() {
  sql_log "$@"
  docker exec clickhouse ch-query --raw "$@"
}

# poll_http NAME URL [доп. коды] — ждёт HTTP 200 (или из доп. списка), до 5 минут
poll_http() {
  local name="$1" url="$2" code=""
  local extra="${3:-}"
  local -A allowed=([200]=1)
  for c in $extra; do allowed[$c]=1; done

  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -w '%{http_code}' "$url" || true)
    if [ -n "${allowed[$code]:-}" ]; then
      ok "$name (HTTP $code)"
      return 0
    fi
    sleep 5
  done
  fail "$name недоступен ($url), последний код: $code"
}

# wait_connectors — ждёт RUNNING у всех коннекторов и их тасков, до 5 минут
wait_connectors() {
  local bad=""
  for _ in $(seq 1 60); do
    bad=$(curl -s "http://localhost:8083/connectors?expand=status" | jq -r '
      to_entries
      | map(select(
          .value.status.connector.state != "RUNNING"
          or any(.value.status.tasks[]?; .state != "RUNNING")
        ))
      | if length == 0 then ""
        else map(
          .key + ": " + (.value.status.connector.state)
          + " tasks: " + ([.value.status.tasks[]?.state] | join(","))
        ) | join("; ")
        end' 2>/dev/null) || true
    if [ -z "$bad" ]; then
      ok "коннекторы в RUNNING"
      return 0
    fi
    sleep 5
  done
  fail "коннекторы не в RUNNING за 5 минут: ${bad:-нет ответа от Connect}"
}

# kafka_offsets TOPIC — сумма последних офсетов по всем партициям топика
kafka_offsets() {
  docker exec kafka kafka-get-offsets --bootstrap-server kafka:9092 --topic "$1" 2>/dev/null \
    | awk -F'[: ]+' '{s+=$NF} END{print s+0}'
}

# sink_settled GROUP EXPECTED — true, если группа в стабильном состоянии:
# EXPECTED закреплений за реальными member-ами, все member-ы уникальны
sink_settled() {
  local out assigned mem
  out=$(docker exec kafka kafka-consumer-groups --bootstrap-server kafka:9092 \
    --describe --group "$1")
  assigned=$(echo "$out" | awk -v g="$1" '$1 == g && NF >= 9 && $7 != "-"' | wc -l)
  mem=$(echo "$out" | awk -v g="$1" '$1 == g && NF >= 9 && $7 != "-"{print $7}' \
    | sort -u | wc -l)
  [ "$assigned" = "$2" ] && [ "$mem" = "$2" ]
}


# minio_alias — создаёт алиас local, только если его ещё нет
minio_alias() {
  if docker exec minio mc ls local/ >/dev/null 2>&1; then
    return 0
  fi
  : "${MINIO_ROOT_USER:?MINIO_ROOT_USER не задан — проверь .env}"
  : "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD не задан — проверь .env}"
  docker exec minio mc alias set local \
    "http://localhost:9000" \
    "$MINIO_ROOT_USER" \
    "$MINIO_ROOT_PASSWORD" >/dev/null
  docker exec minio mc ls local/ >/dev/null 2>&1 \
    || fail "алиас local пересоздан, но сервер не отвечает — проверь creds и порт"
  ok "MinIO alias 'local' готов"
}

# minio_find PATH — список объектов в бакете/префиксе
minio_find() {
  minio_alias
  docker exec minio mc find "$1"
}

# minio_count PATH — число .json-объектов
minio_count() {
  minio_alias
  minio_find "$1" | grep -c '\.json' || true
}

# minio_cat PATH — содержимое всех объектов префикса
minio_cat() {
  minio_alias
  docker exec minio sh -c "mc find '$1' | xargs -r mc cat"
}

# kafka_murmur2 KEYSTRING NPARTS — партиция (0..N-1) для строкового ключа, как в Java DefaultPartitioner
kafka_murmur2() {
  local s="$1" n="$2"
  local -a b
  b=($(printf '%s' "$s" | od -An -tu1))
  local len=${#b[@]} i k h m=0x5bd1e995
  h=$(( (0x9747b28c ^ len) & 0xFFFFFFFF ))
  i=0
  while (( len - i >= 4 )); do
    k=$(( b[i] | (b[i+1] << 8) | (b[i+2] << 16) | (b[i+3] << 24) ))
    k=$(( (k * m) & 0xFFFFFFFF ))
    k=$(( k ^ (k >> 24) ))
    k=$(( (k * m) & 0xFFFFFFFF ))
    h=$(( (h * m) & 0xFFFFFFFF ))
    h=$(( h ^ k ))
    (( i += 4 ))
  done
  if (( len - i == 3 )); then h=$(( h ^ (b[i+2] << 16) )); fi
  if (( len - i >= 2 )); then h=$(( h ^ (b[i+1] << 8) )); fi
  if (( len - i >= 1 )); then
    h=$(( h ^ b[i] ))
    h=$(( (h * m) & 0xFFFFFFFF ))
  fi
  h=$(( h ^ (h >> 13) ))
  h=$(( (h * m) & 0xFFFFFFFF ))
  h=$(( h ^ (h >> 15) ))
  echo $(( (h & 0x7FFFFFFF) % n ))
}

# pick_id PART START — минимальный id >= START, попадающий в партицию PART
# user_id конвенционально = (PART+1)*100, ключ строится с этим значением
pick_id() {
  local part="$1" id="$2" key
  local key_tpl='{"schema":{"type":"struct","fields":[{"type":"int64","optional":false,"field":"id"},{"type":"int64","optional":false,"field":"user_id"}],"optional":false,"name":"app.public.payments.Key"},"payload":{"id":%s,"user_id":%s}}'
  local uid=$(((part + 1) * 100))
  while :; do
    key=$(printf "$key_tpl" "$id" "$uid")
    [ "$(kafka_murmur2 "$key" 4)" = "$part" ] && { echo "$id"; return; }
    (( id++ ))
  done
}
```

## smoke-utils.sh

Общие функции, подключаемые всеми скриптами:

- ok/fail — вывод результата; fail делает exit 1;
- pg / chq — обёртки docker exec: psql в pg-source и
  ch-query в clickhouse; SQL печатается в stderr только при
  SQL_VERBOSE=1 (DML — с печатью, поллинг — молча);
- poll_http NAME URL [коды] — ожидание HTTP 200 (или из списка)
  до 5 минут;
- wait_connectors — все коннекторы и их таски в RUNNING
  (REST /connectors?expand=status), до 5 минут;
- kafka_offsets TOPIC — сумма последних офсетов по партициям;
- sink_settled GROUP N — закрепления группы в стабильном
  состоянии;
- minio_alias / minio_find / minio_count / minio_cat — работа
  с MinIO через mc (алиас local создаётся один раз);
- kafka_murmur2 KEY NPARTS — воспроизведение партиционера
  Kafka (Murmur2 по строковому ключу) на bash;
- pick_id PART START — минимальный id >= START, чей ключ
  попадает в партицию PART.

> [!WARNING]
> Локальный запуск: bash scripts/smoke-checks.sh и далее по
> порядку из docker/ при поднятом стенде и заполненном .env
> (скрипты читают переменные из .env сами). e2e-скрипты можно
> гонять повторно на живом стенде без down -v — они нетто-нейтральны.
> Полный прогон с нуля: docker compose down -v --remove-orphans
> && docker compose up -d, затем пять скриптов.

## Iceberg-путь (ручная проверка)

Автоматического smoke-сценария для Iceberg sink'ов пока нет.
Ручной регламент на живом стенде:

1. Статусы: iceberg-orders-sink — 1 таска, iceberg-payments-sink —
   4 таски, все RUNNING (curl localhost:8083/connectors/<имя>/status);
2. Раскладка: kafka-consumer-groups --describe по группам
   connect-iceberg-orders-sink и connect-iceberg-payments-sink —
   по одному consumer-у на партицию, лаг чистый;
3. Латентность: INSERT/UPDATE/DELETE в PG — событие видно
   в Trino (iceberg.demo.*_cdc) и ClickHouse (lake.*_parquet)
   за ≤60 c; insert обычно 10–25 c, u/d до ~55 c в худшем
   случае (interval + timeout, см. [DEBEZIUM](DEBEZIUM.md));
   «Commit timeout reached» и «committed to 0 table(s)»
   в логах connect — норма;
4. Партиционирование: SHOW CREATE TABLE
   iceberg.demo.payments_cdc показывает partitioning по
   kafka_ts_ms; SELECT * FROM iceberg.demo.payments_cdc$partitions
   — дневные партиции; в MinIO — data/kafka_ts_ms=<дата>/;
5. Сверка движков: count() в Trino и ClickHouse совпадает
   по обеим таблицам; порядок событий одного ключа —
   по (kafka_partition, kafka_offset);
6. Независимость: лаг connect-s3-payments-sink не сдвинулся —
   у каждой пары sink'ов своя consumer-группа.