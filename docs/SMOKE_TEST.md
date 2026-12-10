path: ~/projects/lakehouse/docs/SMOKE_TEST.md
description:
Смоук-проверка стенда и e2e-тест CDC pipeline.
Живость сервисов → сквозной прогон INSERT/UPDATE/DELETE до SCD2 → CI.


----------

## Что проверяем

Проверка состоит из двух скриптов в `docker/scripts/`:

- `smoke-checks.sh` — живость инфраструктуры: init-контейнеры,
  Trino, ClickHouse, PostgreSQL, Kafka Connect, MinIO, Kafka, Hue;
  плюс ожидание снапшота начального состояния в `orders_versions`.
- `smoke-e2e.sh` — сквозной DML-тест: INSERT двух строк → топик →
  MinIO → SCD2, затем UPDATE (старая версия закрывается) и
  DELETE (актуальной становится надгробие `is_deleted=1`),
  финальная сверка счётчиков PG и CH.

Предусловия: стенд поднят (`docker compose up -d`,
все healthy/exited(0)), коннекторы применены:
```bash
cd docker
bash scripts/smoke-checks.sh   # Фаза 1
bash scripts/smoke-e2e.sh      # Фаза 2
```

## Утилиты (ok/fail, обёртки pg/chq, гейт SQL_VERBOSE)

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
```

`pg` и `chq` — обёртки над `docker exec` для psql и ch-query.
SQL печатается в **stderr** через `sql_log`: stderr не перехватывается
`$(pg ...)`, поэтому обёртки безопасно использовать в присваиваниях,
а DML остаётся видимым в логе.

Гейт: `SQL_VERBOSE=1 <cmd>` печатает SQL, без префикса — молчит.
В e2e префикс стоит только на DML (INSERT/UPDATE/DELETE);
SQL полл-запросов печатается один раз через `echo >&2` перед циклом,
внутри циклов лог чистый — только счётчики попыток.

## Фаза 1 — живость инфраструктуры

```bash
cat docker/scripts/smoke-checks.sh
```
```bash
#!/usr/bin/env bash
set -uo pipefail
set -a; [ -f .env ] && . ./.env; set +a
source scripts/smoke-utils.sh

echo "== 1. Init-контейнеры завершились успешно =="
for c in trino-config-init hue-config-init clickhouse-config-init minio-init; do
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

echo "SMOKE PASSED"
```

Секции скрипта:

1. init-контейнеры завершились с кодом 0;
2. Trino: HTTP, каталоги hive/iceberg/system;
3. ClickHouse: HTTP и SELECT 1; снапшот в `orders_versions` ждёт
   `min(kafka_offset) = 0` — признак, что водяной знак снят с нуля
   и refreshable MV не пропустит ранние записи;
4. PostgreSQL: pg_isready, SELECT 1, содержимое `public.orders`;
5. Kafka Connect: REST и плагин Debezium в списке;
6. MinIO health;
7. Kafka: брокер отвечает;
8. Hue.

Из коробки в источнике 10 записей (02-table-orders.sql);
после первого refresh MV все видны в `v_orders_scd2`
как `is_current=1, is_deleted=0`.

## Фаза 2 — e2e DML-тест

```bash
cat docker/scripts/smoke-e2e.sh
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

echo "== 1. Регистрация коннекторов (jikkou) =="
if docker compose run --rm jikkou apply --files connectors/; then
  ok "jikkou apply"
else
  fail "jikkou apply упал"
fi

echo "== 2. Коннекторы в RUNNING =="
wait_connectors

echo "== 3. INSERT в public.orders =="
offsets() {
  docker exec kafka kafka-get-offsets --bootstrap-server kafka:9092 --topic "$TOPIC" 2>/dev/null \
    | awk -F'[: ]+' '{s+=$NF} END{print s+0}'
}

# id уникальны между прогонами: e2e нетто-нейтрален (INSERT+DELETE),
# PG после прогона откатывается, а SCD2 в CH копится — потолок берём по обоим
PG_MAX=$(pg -tAc 'SELECT coalesce(max(id),0) FROM public.orders;')
CH_MAX=$(chq "SELECT coalesce(max(id),0) FROM lake.orders_versions")
ID1=$(( (PG_MAX > CH_MAX ? PG_MAX : CH_MAX) + 1 ))
ID2=$((ID1+1))

BEFORE=$(offsets)   # снимок ДО вставки
SQL_VERBOSE=1 pg -c "INSERT INTO public.orders(id, customer_id, amount, status)
       VALUES (${ID1}, 777, 42.00, 'new'), (${ID2}, 777, 43.00, 'new');"
ok "INSERT: id=${ID1}, ${ID2}"

echo "== 4. Записи дошли до топика ${TOPIC} =="
for i in $(seq 1 60); do
  AFTER=$(offsets)
  if [ "$AFTER" -ge $((BEFORE+N)) ]; then
    ok "офсеты выросли: ${BEFORE} → ${AFTER} (попытка $i)"
    break
  fi
  [ "$i" = 60 ] && fail "офсеты не выросли за 5 минут (${BEFORE} → ${AFTER})"
  echo "...попытка $i, офсеты: ${BEFORE} → ${AFTER}"
  sleep 5
done

echo "== 5. Записи доехали до MinIO (${BUCKET_PATH}) =="
# Идемпотентно настраиваем алиас с кредами из .env
docker exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"' >/dev/null

objects() {
  docker exec minio mc find "$BUCKET_PATH" | grep -c '\.json' || true
}

for i in $(seq 1 60); do
  CONTENT=$(docker exec minio sh -c "mc find '$BUCKET_PATH' | xargs -r mc cat")
  if echo "$CONTENT" | grep -q "\"id\": *${ID1}" && echo "$CONTENT" | grep -q "\"id\": *${ID2}"; then
    ok "записи id=${ID1}, ${ID2} в MinIO (попытка $i, объектов: $(objects))"
    break
  fi
  [ "$i" = 60 ] && {
    echo "--- объекты в ${BUCKET_PATH}: ---"
    docker exec minio mc ls --recursive "$BUCKET_PATH"
    echo "--- хвост содержимого: ---"
    echo "$CONTENT" | tail -5
    fail "записей id=${ID1}, ${ID2} нет за 5 минут — выше список объектов и хвост их содержимого"
  }
  echo "...попытка $i, объектов: $(objects)"
  sleep 5
done

echo "== 6. Записи доехали до ClickHouse (v_orders_scd2) =="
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

echo "== 7. UPDATE: старые версии закрыты, новые актуальны =="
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

echo "== 8. DELETE: актуальные версии помечены is_deleted=1 =="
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

echo "== 9. Сверка: актуальные версии в CH = строкам в PG =="
PG_COUNT=$(pg -tAc 'SELECT count(*) FROM public.orders;')
CH_COUNT=$(chq "SELECT countIf(is_current = 1 AND is_deleted = 0) FROM lake.v_orders_scd2")
if [ "$PG_COUNT" = "$CH_COUNT" ]; then
  ok "актуальных версий в CH: ${CH_COUNT} = PG: ${PG_COUNT}"
else
  fail "расхождение: PG=${PG_COUNT}, CH=${CH_COUNT}"
fi

echo "E2E PASSED"
```

## Инварианты e2e

- **Чётность DML.** flush.size = 2: каждый DML-шаг обязан давать
  чётное число CDC-записей, иначе одиночная запись повиснет
  в буфере sink'а до ротации. INSERT, UPDATE и DELETE идут по 2 строки.
- **Уникальные id между прогонами.** e2e нетто-нейтрален
  (INSERT + DELETE): PG после прогона откатывается, а SCD2 копится.
  id берутся как `max(max(PG), max(orders_versions)) + 1` —
  без этого шаги UPDATE/DELETE видят версии прошлых прогонов
  и полл-цикл не сходится никогда.
- **Свежая запись ≠ надгробие.** Шаг 6 проверяет
  `is_current = 1 AND is_deleted = 0` — актуальную живую версию,
  а не tombstone прошлого прогона.
- **Финальная сверка** сравнивает `count(*)` в PG и
  `countIf(is_current = 1 AND is_deleted = 0)` в CH —
  удалённые строки не считаются в обоих хранилищах,
  поэтому сверка остаётся честной и после DELETE.

Полный SQL-лог на отладке: `SQL_VERBOSE=1 bash scripts/smoke-e2e.sh`.

Если e2e падает:
1. статусы коннекторов: `curl -s localhost:8083/connectors?expand=status | jq '.[].status.connector.state'`
2. refresh MV: `SELECT * FROM system.view_refreshes WHERE view = 'orders_versions_mv'`
3. логи: `docker compose logs connect --tail=50`

## CI прогон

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
      
      - name: Smoke e2e
        run: bash scripts/smoke-e2e.sh

      - name: Dump logs on failure
        if: failure()
        run: docker compose logs --tail=100
```

Workflow поднимает стенд с нуля: создаёт .env со стендовыми
значениями, `docker compose up -d`, ожидание готовности сервисов,
затем обе фазы. При падении дампит логи контейнеров (шаг
Dump logs on failure). Типичное время — около 3.5 минут.