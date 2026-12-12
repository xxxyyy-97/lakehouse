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
