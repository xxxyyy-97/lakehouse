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
