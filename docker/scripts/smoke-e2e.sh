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
