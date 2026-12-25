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
