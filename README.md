# Lakehouse + CDC Stack

![smoke](https://github.com/xxxyyy-97/lakehouse/actions/workflows/smoke.yml/badge.svg)

Локальный Docker-стенд: MinIO (S3) + Iceberg/Parquet через Trino, ClickHouse, Hue.
CDC pipeline: PostgreSQL → Debezium → Kafka → два параллельных пути:
- S3 (insert-only NDJSON-журнал) → SCD2-витрины в ClickHouse;
- Iceberg sink → Iceberg-таблицы (Parquet в MinIO) → Trino / ClickHouse.

Предназначен для разработки и экспериментов, не для production.

## Стек

| Слой      | Технологии |
|-----------|------------|
| Source    | PostgreSQL 17 (logical decoding, pgoutput) |
| CDC       | Debezium 3.0 + Kafka Connect: S3 sink (NDJSON) и Iceberg sink (append-only журнал) |
| Брокер    | Kafka 7.7.1 (KRaft) |
| Хранилище | MinIO (S3): NDJSON-журнал CDC и Iceberg/Parquet |
| Lakehouse | Apache Iceberg (JDBC catalog) + Parquet, запросы через Trino |
| Serving   | ClickHouse: S3 engine над журналом (SCD2 на refreshable MV), Iceberg engine над CDC-таблицами |
| GitOps    | jikkou — декларативное применение коннекторов |
| BI        | Superset 6.1.0: дашборд CDC_Pipeline_Health над представлениями bi.* в ClickHouse |
| Мониторинг | Grafana + VictoriaMetrics + vmagent + cAdvisor (метрики), Alloy + Loki (логи), provisioning из репозитория |
| UI        | Hue, Kafka UI, DBeaver, Superset |

## Быстрый старт

```bash
cd docker
cp .env.example .env        # значения из example рабочие (так стартует CI); правь под себя по желанию
docker compose up -d        # поднять все сервисы
```
Подожди 1–2 минуты, пока отработают init-контейнеры. Проверка:
```bash
docker compose ps            # все healthy / exited (0)
```
Применить CDC коннекторы:
```bash
docker compose run --rm jikkou apply --files connectors/
```
> После применения коннекторов CDC pipeline и SCD2 работают полностью автономно.
> Изменения в PostgreSQL появляются ClickHouse в `lake.v_orders_scd2` через ~5 секунд.
> в Iceberg-журнале (`iceberg.demo.*_cdc` в Trino, `lake.*_parquet` в ClickHouse)
> за ≤60 секунд (обычно 10–25).

Проверка работоспособности — автоматизированный [смоук-тест](docs/SMOKE_TEST.md),
локально после поднятия стенда:
```bash
bash scripts/smoke-checks.sh             # init-контейнеры завершились, сервисы отвечают
bash scripts/smoke-apply-connectors.sh   # jikkou apply (идемпотентно)
bash scripts/smoke-e2e-orders.sh         # снапшот → INSERT → Kafka → MinIO → CH → UPDATE → DELETE
bash scripts/smoke-e2e-payments.sh       # то же для payments + партиционность и водяные знаки
bash scripts/smoke-superset.sh           # Superset жив, бандл импортирован, чарты исполняются
bash scripts/smoke-monitoring.sh         # стек мониторинга жив, метрики/логи текут, Grafana провижинена
```
Тот же набор гоняется в CI ([.github/workflows/smoke.yml](.github/workflows/smoke.yml)).

## Документация
Вся техническая документация находится в папке [docs/](docs/) и генерируется автоматически из манифеста [docs/docs.yml](docs/docs.yml) инструментом [https://github.com/xxxyyy-97/docs-gen](https://github.com/xxxyyy-97/docs-gen).

## Сервисы
Подробную таблицу образов и портов смотрите в [docs/INFRASTRUCTURE.md#состав-стенда](docs/INFRASTRUCTURE.md#состав-стенда).

Креды описаны в [docs/INFRASTRUCTURE.md#шаблон-переменных-окружения](docs/INFRASTRUCTURE.md#шаблон-переменных-окружения).

## Подключение
### Trino (DBeaver)
Host: `localhost`, Port: `8080`, User: любое, Password: пусто, Schema: `iceberg.demo`.

```bash
docker compose exec trino trino --execute \
"SELECT op_raw, id, amount, status, kafka_partition, kafka_offset 
   FROM iceberg.demo.payments_cdc 
  ORDER BY kafka_partition, kafka_offset;"
  
docker compose exec trino trino --execute \
"SELECT op_raw, id, status 
  FROM iceberg.demo.orders_cdc 
 ORDER BY kafka_partition, kafka_offset;"
```

### ClickHouse (DBeaver)
Драйвер **ClickHouse** (не Legacy), Host: `localhost`, Port: `8123`, Database: `lake`, SSL: выключен. Креды из `.env`.

### Hue
`http://localhost:8888`, вход: `HUE_ADMIN_USER`/`HUE_ADMIN_PASSWORD` из `.env`.

### Kafka UI
`http://localhost:8085`, кластер `local`, коннекторы видны во вкладке Connectors (адрес connect уже прописан в env сервиса).

### Superset
`http://localhost:8088`, вход: `SUPERSET_ADMIN_USER`/`SUPERSET_ADMIN_PASSWORD` из `.env`.
Дашборд CDC_Pipeline_Health импортируется автоматически контейнером superset-init.

### Grafana
`http://localhost:3000`, вход: `GRAFANA_ADMIN_USER`/`GRAFANA_ADMIN_PASSWORD` из `.env`.
Датасорсы (VictoriaMetrics, Loki) и дашборд Lakehouse провижинятся автоматически из
`docker/monitoring/grafana/`. Правки в UI не сохраняются — источник истины в репозитории.

### CDC журнал в ClickHouse
Проверить удобно обёрткой ch-query:
```bash
docker exec -it clickhouse ch-query 'SELECT * FROM lake.v_orders_scd2 WHERE is_current = 1 AND is_deleted = 0'
```
или запросами из клиента
```bash
SELECT * FROM lake.v_orders_scd2
WHERE is_current = 1 AND is_deleted = 0;                      -- текущее состояние (SCD2)

SELECT * FROM lake.v_orders_scd2                              -- активные строки на момент времени
WHERE '2026-12-05 13:00:00' BETWEEN valid_from AND valid_to
  AND is_deleted = 0;
```
SCD2 обновляется автоматически (refresh MV каждые 2 секунды) после применения коннекторов.
Подробности: [docs/CLICKHOUSE_CONFIG.md](docs/CLICKHOUSE_CONFIG.md)

### Iceberg CDC-журнал
Тот же поток событий пишет вторая пара sink'ов в Iceberg-таблицы — append-only:
каждое событие (r/c/u/d) — отдельная строка, партиции по дню kafka_ts_ms.

В ClickHouse (Iceberg engine, метаданные перечитываются на каждом запросе):
```bash
SELECT count() FROM lake.orders_parquet;
SELECT op_raw, id, status, kafka_partition, kafka_offset
FROM lake.payments_parquet ORDER BY kafka_partition, kafka_offset;
```

## Сброс
```bash
docker compose down -v       # удалить все тома
```

## Структура проекта
Описано в [docs/PROJECT_TREE.md](docs/PROJECT_TREE.md)
