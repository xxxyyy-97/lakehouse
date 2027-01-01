path: ~/projects/lakehouse/docs/MONITORING.md
description:
Слой мониторинга стенда: cAdvisor → vmagent → VictoriaMetrics (метрики),
Alloy → Loki (логи), Grafana с provisioning источников и дашборда.
Smoke-сценарий smoke-monitoring.sh проверяет не только доступность
сервисов, но и то, что данные реально текут: метрики дошли до VM,
логи дошли до Loki, provisioning Grafana отработал.


----------

## Архитектура

Два независимых канала данных и слой визуализации:
- метрики: cAdvisor (CPU/RAM/сеть per-container, 8080 внутри сети)
  → vmagent (скрейп каждые 15s) → VictoriaMetrics (8428);
- логи: Alloy (discovery.docker по unix-сокету, refresh 5s) → Loki (3100).
Grafana (3000) читает оба канала: provisioning из
docker/monitoring/grafana/ поднимает datasource'ы, папку Lakehouse
и дашборд — правки в UI не источник истины, файлы в репозитории есть
(тот же принцип, что у дашборд-бандла Superset,
[SUPERSET_CONFIG](SUPERSET_CONFIG.md)).

Проверка, что «данные текут», а не только «порты отвечают»:
[SMOKE_TEST](SMOKE_TEST.md) — шаг Smoke monitoring в CI.

## Сервисы мониторинга

| Сервис | Образ | Порт на хосте | Роль |
| --- | --- | --- | --- |
| victoria-metrics | victoriametrics/victoria-metrics | 8428 | TSDB метрик: /health, /api/v1/query |
| vmagent | victoriametrics/vmagent | 8429 | скрейп метрик и push в VM; /health для самопроверки |
| loki | grafana/loki | 3100 | логи: /ready, /loki/api/v1/push и query_range |
| cadvisor | gcr.io/cadvisor/cadvisor | 8081 (внутри 8080) | метрики контейнеров по /metrics |
| alloy | grafana/alloy | — | сбор логов всех контейнеров через docker.sock → Loki |
| grafana | grafana/grafana | 3000 | UI и дашборды; /api/health для smoke |

## vmagent.yml — скрейп-конфиг

```bash
cat docker/monitoring/vmagent.yml
```
```yaml
global:
  scrape_interval: 15s

scrape_configs:
  # CPU/RAM/сеть per-container, состояние контейнеров
  - job_name: cadvisor
    static_configs:
      - targets: ["cadvisor:8080"]

  # самопроверка VictoriaMetrics
  - job_name: victoria-metrics
    static_configs:
      - targets: ["victoria-metrics:8428"]

  # самопроверка vmagent
  - job_name: vmagent
    static_configs:
      - targets: ["localhost:8429"]
```

Три таргета: cadvisor (показатели контейнеров), victoria-metrics и
vmagent (самопроверка). Шаг 2 smoke-monitoring требует up у всех
трёх — число таргетов при добавлении job_name нужно править заодно
со скриптом.

## loki.yml — single-node конфиг

```bash
cat docker/monitoring/loki.yml
```
```yaml
auth_enabled: false

server:
  http_listen_port: 3100

common:
  path_prefix: /loki
  storage:
    filesystem:
      chunks_directory: /loki/chunks
      rules_directory: /loki/rules
  replication_factor: 1
  ring:
    kvstore:
      store: inmemory

schema_config:
  configs:
    - from: "2024-01-01"
      store: tsdb
      object_store: filesystem
      schema: v13
      index:
        prefix: index_
        period: 24h

limits_config:
  retention_period: 168h
```

Одна нода без auth, хранилище filesystem, replication_factor: 1,
ring в inmemory, retention 168h. Для dev-стенда этого достаточно;
при росте объёмов retention — первая ручка.

## config.alloy — сбор логов

```bash
cat docker/monitoring/alloy/config.alloy
```
```bash
discovery.docker "containers" {
  host             = "unix:///var/run/docker.sock"
  refresh_interval = "5s"
}

discovery.relabel "docker" {
  targets = discovery.docker.containers.targets

  rule {
    source_labels = ["__meta_docker_container_name"]
    regex         = "/(.*)"
    target_label  = "container"
  }
}

loki.source.docker "host" {
  host       = "unix:///var/run/docker.sock"
  targets    = discovery.relabel.docker.output
  forward_to = [loki.write.default.receiver]
}

loki.write "default" {
  endpoint {
    url = "http://loki:3100/loki/api/v1/push"
  }
}
```

discovery.docker опрашивает docker.sock каждые 5 секунд, relabel
снимает имя контейнера в лейбл container (regex обрезает слэш).
В Loki у строк присутствуют лейблы container и service_name —
селекторы вида {container="grafana"} удобнее, чем поиск по тексту.

## datasources.yml

```bash
cat docker/monitoring/grafana/provisioning/datasources/datasources.yml
```
```yaml
apiVersion: 1

datasources:
  - name: VictoriaMetrics
    type: prometheus
    access: proxy
    url: http://victoria-metrics:8428
    isDefault: true
    editable: false

  - name: Loki
    type: loki
    access: proxy
    url: http://loki:3100
    editable: false

  # - name: ClickHouse
  #   type: grafana-clickhouse-datasource
  #   access: proxy
  #   url: http://clickhouse:8123
  #   editable: false
  #   jsonData:
  #     protocol: HTTP
  #     defaultDatabase: bi
  #     server: clickhouse
  #     port: 8123
  #   secureJsonData:
  #     username: ${__env{CLICKHOUSE_USER}}
  #     password: ${__env{CLICKHOUSE_PASSWORD}}
```

VictoriaMetrics (тип prometheus, isDefault) и Loki. Оба
editable: false — datasource только из provisioning. Блок
ClickHouse закомментирован: плагин grafana-clickhouse-datasource
не используется, BI-слой живёт в Superset.

## dashboards.yaml — провайдер дашбордов

```bash
cat docker/monitoring/grafana/provisioning/dashboards/dashboards.yaml
```
```yaml
apiVersion: 1

providers:
  - name: lakehouse
    orgId: 1
    folder: Lakehouse
    type: file
    disableDeletion: true
    updateIntervalSeconds: 30
    allowUiUpdates: false
    options:
      path: /var/lib/grafana/dashboards
```

## Дашборд lakehouse.json

Экспорт Grafana v2 (dashboard.grafana.app/v2), монтируется в
/var/lib/grafana/dashboards. Панели:

## Панели дашборда

| Панель | Источник | Запрос |
| --- | --- | --- |
| CPU по контейнерам | VictoriaMetrics | rate по container_cpu_usage_seconds_total, sum by (name) |
| Память контейнеров | VictoriaMetrics | sum by (name) (container_memory_usage_bytes{name!=""}) |
| Приём сети по контейнерам | VictoriaMetrics | sum by (name) (rate(container_network_receive_bytes_total{name!=""}[$__rate_interval])) |
| Живость контейнеров | VictoriaMetrics | sum by (name) ((time() - container_last_seen{name!=""} > 60) or (container_last_seen{name!=""} * 0)) |
| Ошибки в логах | Loki | sum by (container) (rate({container=~".+"} |= "error" [$__auto])) |

## smoke-monitoring.sh

```bash
cat docker/scripts/smoke-monitoring.sh
```
```bash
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
```

## Что проверяет smoke-monitoring

Пять шагов, каждый — с поллингом (12 попыток по 5 секунд, шаги 2–4):
1. HTTP-порты: VM /health, vmagent /health, Loki /ready,
   cAdvisor /metrics, Grafana /api/health + docker inspect alloy;
2. таргеты vmagent дошли до VM: query up возвращает все три таргета = 1;
3. метрики контейнеров реально текут: count(container_memory_usage_bytes{image!=""})
   больше нуля + topk(3) с именами сервисов;
4. логи дошли до Loki: query_range {container=~".+"} за окно 300s
   возвращает строки, ответ проверяется на status == "success";
5. provisioning Grafana: datasource'ы VictoriaMetrics и Loki,
   папка Lakehouse, хотя бы один дашборд.

> [!WARNING]
> Грабли, проверенные на этом стеке:
> - Loki API требует duration со суффиксом: since=300 вернёт
>   HTTP 400 (could not parse 'since'), since=300s — работает.
>   Ошибку легко спутать с «строк 0», если не проверять status;
> - human-имя контейнера в cAdvisor — лейбл
>   container_label_com_docker_compose_service, а не container_name.
>   Для сравнения между прогонами фильтруй по compose-лейблам
>   (project, service): хэш-лейблы (id, image с sha256, config_hash)
>   меняются при каждой пересборке;
> - Grafana: провижиненные дашборды при allowUiUpdates: false
>   не редактируются в UI — правки только через lakehouse.json
>   и рестарт контейнера.