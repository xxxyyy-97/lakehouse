#!/usr/bin/env bash
set -uo pipefail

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

echo "== 2. Trino: рендер каталогов и живой запрос =="
if poll_http "Trino" "http://localhost:8080/v1/info"; then
  catalogs=$(docker exec trino trino --execute 'SHOW CATALOGS' 2>/dev/null || true)
  echo "$catalogs" | grep -qi iceberg \
    && ok "Каталог iceberg присутствует" \
    || fail "Каталога iceberg нет. SHOW CATALOGS: $catalogs"
fi

echo "== 3. ClickHouse =="
if poll_http "ClickHouse HTTP" "http://localhost:8123/ping"; then
  [ "$(curl -s 'http://localhost:8123/?user=smoke_ch&password=smoke_ch_pass' --data 'SELECT 1')" = "1" ] \
    && ok "SELECT 1" || fail "SELECT 1 не вернул 1"
fi

echo "== 4. Kafka Connect =="
if poll_http "Connect REST" "http://localhost:8083/connector-plugins"; then
  plugins=$(curl -s http://localhost:8083/connector-plugins)
  echo "$plugins" | grep -q "DebeziumPostgresConnector" \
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
