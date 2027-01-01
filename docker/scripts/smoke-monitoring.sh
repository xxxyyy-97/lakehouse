#!/usr/bin/env bash
# smoke-monitoring.sh — стек мониторинга жив и данные реально текут:
# метрики дошли до VM, логи дошли до Loki, Grafana пропровижинила источники
set -uo pipefail
set -a; [ -f .env ] && . ./.env; set +a
source scripts/smoke-utils.sh

echo "== 1. Сервисы мониторинга отвечают =="
poll_http "VictoriaMetrics health" "http://localhost:8428/health"
poll_http "vmagent health"         "http://localhost:8429/health"
poll_http "Loki ready"             "http://localhost:3100/ready"
poll_http "cAdvisor /metrics"      "http://localhost:8081/metrics"
poll_http "Grafana health"         "http://localhost:3000/api/health"

state=$(docker inspect -f '{{.State.Status}}' alloy 2>/dev/null || echo missing)
[ "$state" = "running" ] && ok "alloy запущен" || fail "alloy: $state"

echo "== 2. Метрики дошли до VictoriaMetrics (vmagent скрейпит) =="
for i in $(seq 1 12); do
  UP_JSON=$(curl -s 'http://localhost:8428/api/v1/query?query=up')
  TOTAL=$(echo "$UP_JSON" | jq -r '.data.result | length')
  UP=$(echo "$UP_JSON" | jq -r '[.data.result[] | select(.value[1]=="1")] | length')
  if [ "$TOTAL" -gt 0 ] && [ "$TOTAL" = "$UP" ]; then
    ok "все ${TOTAL} таргетов up (попытка $i)"
    break
  fi
  [ "$i" = 12 ] && fail "таргеты не в up за минуту: ${UP}/${TOTAL} — проверь vmagent и конфиги скрейпа"
  echo "...попытка $i, up: ${UP}/${TOTAL}"
  sleep 5
done

echo "== 3. Метрики контейнеров реально текут (cAdvisor → vmagent → VM) =="
CNT=0
for i in $(seq 1 12); do
  CNT=$(curl -sG 'http://localhost:8428/api/v1/query' \
        --data-urlencode 'query=count(container_memory_usage_bytes{image!=""})' \
        | jq -r '.data.result[0].value[1] // 0')
  [ "$CNT" -gt 0 ] && { ok "метрики контейнеров в VM: ${CNT} серий (попытка $i)"; break; }
  [ "$i" = 12 ] && fail "метрик контейнеров нет в VM за минуту — проверь cAdvisor и relabel в vmagent"
  echo "...попытка $i, серий: ${CNT}"
  sleep 5
done

curl -sG 'http://localhost:8428/api/v1/query' \
  --data-urlencode 'query=topk(3, container_memory_usage_bytes{image!=""})' \
  | jq -r '.data.result[] | "\(.metric.container_label_com_docker_compose_service // "?"): \(.value[1])"'

echo "== 4. Логи доехали до Loki (Alloy → Loki) =="
N=0
for i in $(seq 1 12); do
  RESP=$(curl -sG 'http://localhost:3100/loki/api/v1/query_range' \
      --data-urlencode 'query={container=~".+"}' \
      --data-urlencode 'since=300s' \
      --data-urlencode 'limit=100')
  if echo "$RESP" | jq -e '.status == "success"' >/dev/null 2>&1; then
    N=$(echo "$RESP" | jq -r '[.data.result[].values[]?] | length')
  else
    fail "Loki вернул не success: $(echo "$RESP" | head -c 200)"
  fi
  [ "$N" -gt 0 ] && { ok "в Loki есть свежие логи: ${N} строк за последние 5 минут (попытка $i)"; break; }
  [ "$i" = 12 ] && fail "свежих логов нет за минуту при живом API"
  echo "...попытка $i, строк: ${N}"
  sleep 5
done

echo "== 5. Grafana: провиженнинг жив (datasources, папка, дашборды) =="
AUTH="${GRAFANA_ADMIN_USER}:${GRAFANA_ADMIN_PASSWORD}"

DS=$(curl -s -u "$AUTH" http://localhost:3000/api/datasources | jq -r '[.[].name] | join(", ")')
for name in VictoriaMetrics Loki; do
  echo "$DS" | grep -qw "$name" && ok "datasource $name" || fail "datasource $name отсутствует; есть: $DS"
done

FOLDERS=$(curl -s -u "$AUTH" http://localhost:3000/api/folders | jq -r '[.[].title] | join(", ")')
echo "$FOLDERS" | grep -qw "Lakehouse" \
  && ok "папка Lakehouse создана" \
  || fail "папки Lakehouse нет; есть: $FOLDERS — provisioning провайдера не сработал"

DASH=$(curl -s -u "$AUTH" "http://localhost:3000/api/search?type=dash-db" | jq -r 'length')
[ "$DASH" -ge 1 ] && ok "дашбордов provisioned: $DASH" \
  || fail "дашбордов нет — file-провайдер не нашёл манифесты"

echo "SMOKE MONITORING PASSED"
