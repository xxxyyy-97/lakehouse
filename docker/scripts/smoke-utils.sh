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
