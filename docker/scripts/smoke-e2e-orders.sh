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
