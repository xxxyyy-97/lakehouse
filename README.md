# Lakehouse + CDC Stack

![smoke](https://github.com/xxxyyy-97/lakehouse/actions/workflows/smoke.yml/badge.svg)

Локальный Docker-стенд: MinIO (S3) + Iceberg/Parquet через Trino, ClickHouse, Hue.
CDC pipeline: PostgreSQL → Debezium → Kafka → S3 (insert-only журнал) → SCD2-витрина в ClickHouse.

Предназначен для разработки и экспериментов, не для production.

## Стек

| Слой      | Технологии |
|-----------|------------|
| Source    | PostgreSQL 17 (logical decoding, pgoutput) |
| CDC       | Debezium 3.0 + Kafka Connect S3 sink (NDJSON) |
| Брокер    | Kafka 7.7.1 (KRaft) |
| Хранилище | MinIO (S3), insert-only журнал в NDJSON |
| Lakehouse | Apache Iceberg (JDBC catalog) + Parquet, запросы через Trino |
| Serving   | ClickHouse: S3 engine над журналом, SCD2 на refreshable MV |
| GitOps    | jikkou — декларативное применение коннекторов |
| UI        | Hue, Kafka UI, DBeaver |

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
> Изменения в PostgreSQL появляются в `lake.v_orders_scd2` через ~5 секунд.

Проверка работоспособности — автоматизированный [смоук-тест](docs/SMOKE_TEST.md),
локально после поднятия стенда:
```bash
bash scripts/smoke-checks.sh             # init-контейнеры завершились, сервисы отвечают
bash scripts/smoke-apply-connectors.sh   # jikkou apply (идемпотентно)
bash scripts/smoke-e2e-orders.sh         # снапшот → INSERT → Kafka → MinIO → CH → UPDATE → DELETE
bash scripts/smoke-e2e-payments.sh       # то же для payments + партиционность и водяные знаки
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

### ClickHouse (DBeaver)
Драйвер **ClickHouse** (не Legacy), Host: `localhost`, Port: `8123`, Database: `lake`, SSL: выключен. Креды из `.env`.

### Hue
`http://localhost:8888`, вход: `HUE_ADMIN_USER`/`HUE_ADMIN_PASSWORD` из `.env`.

### Kafka UI
`http://localhost:8085`, кластер `local`, коннекторы видны во вкладке Connectors (адрес connect уже прописан в env сервиса).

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

## Сброс
```bash
docker compose down -v       # удалить все тома
```

## Структура проекта
Описано в [docs/PROJECT_TREE.md](docs/PROJECT_TREE.md)
