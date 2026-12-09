#!/usr/bin/env bash
set -uo pipefail

set -a
[ -f .env ] && . ./.env   # при запуске из docker/; из корня — . docker/.env
set +a

FAILED=0

fail() { echo "FAIL: $1"; FAILED=1; }
ok()   { echo "OK:   $1"; }

poll_http() { # name url [доп. коды]
  local name="$1" url="$2" code=""
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -w '%{http_code}' "$url" || true)
    case "$code" in 200|302) ok "$name (HTTP $code)"; return 0 ;; esac
    sleep 5
  done
  fail "$name недоступен ($url), последний код: $code"
}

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

echo "== 3. ClickHouse =="
if poll_http "ClickHouse HTTP" "http://localhost:8123/ping"; then
  [ "$(curl -s "http://localhost:8123/?user=${CLICKHOUSE_USER}&password=${CLICKHOUSE_PASSWORD}" --data 'SELECT 1')" = "1" ] \
    && ok "SELECT 1" || fail "SELECT 1 не вернул 1"
fi

echo "== 4. Kafka Connect =="
if poll_http "Connect REST" "http://localhost:8083/connector-plugins"; then
  plugins=$(curl -s http://localhost:8083/connector-plugins)
  echo "$plugins" | grep -q "PostgresConnector" \
    && ok "Debezium Postgres в списке плагинов" \
    || fail "Debezium Postgres не найден: $plugins"
fi

echo "== 5. MinIO =="
poll_http "MinIO health" "http://localhost:9000/minio/health/live"

echo "== 6. Kafka: брокер отвечает =="
if docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
  ok "kafka-topics --list"
else
  fail "kafka-topics недоступен"
fi

echo "== 7. Hue =="
poll_http "Hue" "http://localhost:8888/"

echo
if [ "$FAILED" -eq 0 ]; then
  echo "SMOKE PASSED"
  exit 0
else
  echo "SMOKE FAILED"
  exit 1
fi
