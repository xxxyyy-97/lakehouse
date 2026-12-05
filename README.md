# S3 Lakehouse + CDC Stack

Локальный Docker-стенд: MinIO (S3) + Iceberg/Parquet через Trino, ClickHouse, Hue.
CDC pipeline: PostgreSQL → Debezium → Kafka → S3 (insert-only журнал).

Предназначен для разработки и экспериментов, не для production.

## Быстрый старт

```bash
cd s3/docker
cp .env.example .env        # заполни пароли
docker compose up -d         # поднять все сервисы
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
> Изменения в PostgreSQL появляются в `lake.v_orders_scd2` через ~65 секунд.

Проверка работоспособности — пошаговый [смоук-тест](docs/SMOKE_TEST.md).

## Документация
Вся техническая документация находится в папке [docs/](docs/) и генерируется автоматически из манифеста [docs/docs.yml](docs/docs.yml)

## Сервисы
Подробную таблицу образов и портов смотрите в [docs/INFRASTRUCTURE.md#состав-стенда](docs/INFRASTRUCTURE.md#состав-стенда).

Креды описаны в [docs/INFRASTRUCTURE.md#шаблон-переменных-окружения](docs/INFRASTRUCTURE.md#шаблон-переменных-окружения)

## Подключение
### Trino (DBeaver)
Host: `localhost`, Port: `8080`, User: любое, Password: пусто, Schema: `iceberg.demo`.

### ClickHouse (DBeaver)
Драйвер **ClickHouse** (не Legacy), Host: `localhost`, Port: `8123`, Database: `lake`, SSL: выключен. Креды из `.env`.

### Hue
`http://localhost:8888`, вход: `HUE_ADMIN_USER`/`HUE_ADMIN_PASSWORD` из `.env`.

### CDC журнал в ClickHouse
```bash
SELECT * FROM lake.v_orders_hist ORDER BY kafka_offset;       -- сырой журнал
SELECT * FROM lake.v_orders_scd2 WHERE is_current = 1;        -- текущее состояние (SCD2)
SELECT * FROM lake.v_orders_scd2                              -- история версий
WHERE '2026-12-05 13:00:00' BETWEEN valid_from AND valid_to;
```
SCD2 обновляется автоматически каждую минуту после применения коннекторов.
Подробности:
- [docs/CLICKHOUSE_CDC.md](docs/CLICKHOUSE_CDC.md)
- [docs/CLICKHOUSE_SCD2.md](docs/CLICKHOUSE_SCD2.md)

## Сброс
```bash
docker compose down -v       # удалить все тома
```

## Структура проекта
Описано в [docs/PROJECT_TREE.md](docs/PROJECT_TREE.md)
