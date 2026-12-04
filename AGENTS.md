# AGENTS.md

Инструкции для AI-агентов, работающих с этим проектом.

## Что это

Docker-стенд: MinIO (S3) + Iceberg/Parquet через Trino, ClickHouse, Hue.
CDC pipeline: PostgreSQL → Debezium → Kafka Connect → S3 (insert-only NDJSON журнал).
Не production. Все сервисы в одной docker-сети.

## Документация

Техническая документация генерируется автоматически из `docs/docs.yml`:
```bash
uv run llm-docs-gen --config docs/docs.yml
```
Файлы `docs/*.md` — результат генерации. Не редактируй их напрямую.
Правь `docs/docs.yml` или исходные файлы проекта, затем перегенерируй.
Корневой `README.md` — навигационный хаб, не техническая справка.

## Структура
- `connectors/` — Jikkou YAML-манифесты коннекторов Kafka Connect
- `docker/compose.yaml` — единственный compose-файл
- `docker/etc/**/*.tpl` — шаблоны конфигов, рендерятся через envsubst в init-сервисах
- `docker/init/<service>/` — SQL и sh-раннеры, исполняются entrypoint'ом образа или CLI
- `docker/scripts/` — shell-скрипты отдельных init-сервисов (envsubst, wait-loop, mc, hue CLI)
- `docker/build/Dockerfile.connect` — сборка образа Connect с S3 плагином
- `docker/jikkou/` — конфигурация jikkou (contexts.json + application.conf)
- `docs/*.md` - автоматически сгенерированная документация с помощью [llm-docs-gen](https://github.com/xxxyyy-97/llm-docs-gen) на основе манифеста `docs/docs.yml`

### init vs scripts
`init/` = данные и схема внутри сервиса (postgres initdb.d, clickhouse initdb.d, trino SQL).
`scripts/` = инфраструктура вокруг сервисов (рендеринг конфигов, создание бакетов, ожидание готовности).
Не смешивай их. Init-сервисы монтируют скрипт как `/scripts/init.sh` через entrypoint.

### Схема «sh + sql.tpl» для postgres
Когда SQL нужны переменные из environment:
1. `.sql.tpl` файл с psql-переменными (`:"var"`, `:'var'`)
2. `.sh` раннер вызывает `psql -v var="$ENV_VAR" -f /path/to/file.sql.tpl`
3. Файл `.sql.tpl` НЕ имеет расширения `.sql` → postgres entrypoint его игнорирует → нет двойного выполнения
Никогда не клади `.sql` с psql-переменными прямо в initdb.d без `-v` — они не раскроются.

## Критические правила
### Compose
- Init-сервисы: `restart: "no"`, `entrypoint: ["/bin/sh", "/scripts/init.sh"]`. Скрипт монтируется из `docker/scripts/`.
- Шаблоны `.tpl` рендерятся отдельными alpine-сервисами с `apk add gettext && envsubst`. Образы приложений (trino, clickhouse, hue) не имеют envsubst.

### ClickHouse
- S3 engine НЕ поддерживает MATERIALIZED/ALIAS/EPHEMERAL колонки. Вычисляемые поля делай через VIEW.
- Путь с `partition=N` вызывает автодетект hive partitioning. Отключай: `SETTINGS use_hive_partitioning = 0`.
- Креды MinIO берутся из config.d/s3-minio.xml (endpoint prefix match). В SQL креды не передавай.
- `CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS: "1"` обязателен — иначе init выполнится только на пустом томе.

### Kafka Connect / Jikkou
- Манифесты в `connectors/` управляются через jikkou, не через REST API вручную.
- `${env:VAR}` в манифестах раскрывается на стороне Connect worker (EnvVarConfigProvider), не jikkou. Переменная должна быть в environment контейнера connect.
- Удаление коннектора: аннотация `jikkou.io/delete: true` → apply → git rm. Просто удалить YAML недостаточно.
- S3 sink: `json.decimal.format: NUMERIC` обязателен для numeric полей. Без него amount придёт как base64.
- S3 sink: ParquetFormat НЕ работает с JsonConverter. Только AvroConverter/ProtobufConverter/JsonSchemaConverter. Для NDJSON используй JsonFormat.
- flush.size и rotate.schedule.interval.ms тюнятся под нагрузку. Стенд: 10/5000. Продакшен: 1000/60000.

### Dockerfile.connect
- Плагин скачивается с hub-downloads.confluent.io. При SSL-обрыве внутри build — скачай zip на хост и замени curl на COPY.
- Базовый образ: quay.io/debezium/connect:3.0.0.Final. Plugin path: /kafka/connect/.

### Общие
- Секреты только в `.env` (не в git). Шаблон: `.env.example`.
- Имена контейнеров могут отличаться от имён сервисов. Используй `docker compose exec <service>` вместо `docker exec -it <container_name>`.
- При сбросе (`down -v`) все тома удаляются. После пересоздания нужно заново применить манифесты jikkou.
