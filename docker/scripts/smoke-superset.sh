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
