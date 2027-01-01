# AGENTS.md

Инструкции для AI-агентов, работающих с этим проектом.

## Что это

Docker-стенд: MinIO (S3) + Iceberg/Parquet через Trino, ClickHouse, Hue.
CDC pipeline: PostgreSQL → Debezium → Kafka Connect → два параллельных пути:
S3 sink (insert-only NDJSON журнал) и Iceberg sink (append-only журнал в Iceberg/Parquet).
Не production. Все сервисы в одной docker-сети.

## Документация

Техническая документация генерируется автоматически из `docs/docs.yml`:
```bash
uv run docs-gen --config docs/docs.yml
```
Файлы `docs/*.md` — результат генерации. Не редактируй их напрямую.
Правь `docs/docs.yml` или исходные файлы проекта, затем перегенерируй.
Корневой `README.md` — навигационный хаб, не техническая справка.

## Структура
- `connectors/` — Jikkou YAML-манифесты коннекторов Kafka Connect
- `docker/compose.yaml` — единственный compose-файл
- `docker/etc/**/*.tpl` - шаблоны конфигов, рендерятся init-сервисами через render.sh (см. [docs/BUILD.md](docs/BUILD.md))
- `docker/init/<service>/` — SQL и sh-раннеры, исполняются entrypoint'ом образа или CLI
- `docker/scripts/` — shell-скрипты отдельных init-сервисов (render.sh, wait-loop, mc, hue CLI)
- `docker/build/Dockerfile.connect` — сборка образа Connect с S3 и Iceberg плагинами
- `docker/build/Dockerfile.render` — сборка образа-шаблонизатора (render)
- `docker/build/Dockerfile.superset` — сборка образа Superset с драйвером ClickHouse (см. [docs/SUPERSET_CONFIG.md](docs/SUPERSET_CONFIG.md))
- `docker/jikkou/` — конфигурация jikkou (contexts.json + application.conf)
- `docker/monitoring/` — конфиги стека наблюдаемости: vmagent.yml, loki.yml, alloy/config.alloy, grafana/provisioning/
- `docs/*.md` - автоматически сгенерированная документация с помощью [docs-gen](https://github.com/xxxyyy-97/docs-gen) на основе манифеста `docs/docs.yml`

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
- Конфиг-сервисы (trino-config-init, clickhouse-config-init, hue-config-init)
  работают на образе lakehouse/render:local; шаблонизатор подключается через
  `. /usr/local/bin/render.sh`. Образы приложений (trino, clickhouse, hue)
  шаблонизатора не содержат — рендер только через отдельный init.
- **отключённые шаблоны помечаются суффиксом** `.disabled` (iceberg_hms.properties.tpl.disabled) — glob *.tpl их не захватывает.

### ClickHouse
- S3 engine НЕ поддерживает MATERIALIZED/ALIAS/EPHEMERAL колонки. Вычисляемые поля делай через VIEW.
- Путь с `partition=N` вызывает автодетект hive partitioning. Отключай: `SETTINGS use_hive_partitioning = 0`.
- Креды MinIO берутся из config.d/s3-minio.xml (endpoint prefix match). В SQL креды не передавай.
- `CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS: "1"` обязателен — иначе init выполнится только на пустом томе.

- Iceberg engine: таблицы lake.*_parquet создаются без DDL-колонок и без кредов в SQL —
  схема читается из метаданных Iceberg, доступ из config.d (named collection).
- Iceberg engine: снапшот перечитывается на каждом запросе (REFRESH не нужен для данных);
  SYSTEM REFRESH TABLE нужен только после эволюции схемы таблицы.
- Для CDC-таблиц Iceberg sink'ов НЕ используй S3 engine с glob data/*.parquet:
  читает файлы мимо метаданных — нет снапшотов и delete-файлов, сломается на компакции.
  Только Iceberg engine по пути метаданных.

### SCD2
- Таблица версий: `ReplacingMergeTree(kafka_offset)` с `ORDER BY (id, valid_from)`.
Не добавляй kafka_offset в ORDER BY таблицы — одинаковый commit_ts означает одну транзакцию, промежуточные состояния ненаблюдаемы и должны схлопываться.
- View: `lead(valid_from - INTERVAL 1 MILLISECOND, 1, sentinel)` — вычитание ВНУТРИ lead, не снаружи. Иначе sentinel модифицируется и is_current ломается.
- Sentinel: `toDateTime64('2299-12-31 00:00:00', 3, 'UTC')`. В CH 25.8 DateTime64(3) каппится на 2299, не 9999.
- Refreshable MV: обязательно `APPEND TO`. Без APPEND каждый refresh заменяет содержимое таблицы → история теряется.
- Закрытые интервалы `[valid_from, valid_to]`: BETWEEN работает. Для ASOF JOIN используй таблицу версий напрямую (не view).

### Kafka Connect / Jikkou
- Манифесты в `connectors/` управляются через jikkou, не через REST API вручную.
- `${env:VAR}` в манифестах раскрывается на стороне Connect worker (EnvVarConfigProvider), не jikkou. Переменная должна быть в environment контейнера connect.
- Удаление коннектора: аннотация `jikkou.io/delete: true` → apply → git rm. Просто удалить YAML недостаточно.
- S3 sink: `json.decimal.format: NUMERIC` обязателен для numeric полей. Без него amount придёт как base64.
- S3 sink: ParquetFormat НЕ работает с JsonConverter. Только AvroConverter/ProtobufConverter/JsonSchemaConverter. Для NDJSON используй JsonFormat.
- flush.size и rotate.schedule.interval.ms тюнятся под нагрузку.
- Iceberg sink: `iceberg.table.demo.<таблица>.partition-by` применяется ТОЛЬКО при
  авто-создании таблицы и должен называть таблицу именно этого коннектора. Правило
  для orders_cdc в манифесте payments не срабатывает молча (таблица создаётся плоской),
  невалидное правило — тоже тихий откат в unpartitioned. Перепартицировать существующую
  таблицу: pause → DROP TABLE → reset-offsets группы → resume.
- Iceberg sink: `iceberg.control.group-id` свой у каждого коннектора, топик
  iceberg-control общий. Смешивать group-id нельзя.
- Iceberg sink: `pause`/`resume` НЕ перезагружают конфиг коннектора. Конфиг применяется
  только jikkou apply — сначала apply, потом пауза/drop/reset/resume.
- Iceberg sink: «Commit timeout reached» и «committed to 0 table(s)» в логах connect —
  норма (координатор закрыл цикл без подтверждений writer'а), не ошибка. Записи
  уезжают следующим циклом.
- Iceberg sink: tasksMax = числу партиций топика (orders 1, payments 4).

### Smoke (scripts/smoke-checks.sh, smoke-apply-connectors.sh, smoke-e2e-orders.sh, smoke-e2e-payments.sh, smoke-superset.sh, smoke-monitoring.sh)
- Порядок: checks → apply → e2e → superset -> monitoring. checks проверяет ТОЛЬКО доступность
  сервисов — данных в CH ещё нет, коннекторы не применены. Не добавляй
  в checks ожидание снапшота/данных.
- Предусловие снапшота (min(kafka_offset)=0) проверяется в e2e-orders,
  после apply.
- Iceberg-путь частично автоматизирован: e2e-сценарии создают lake.*_parquet
  (Iceberg engine, CREATE TABLE IF NOT EXISTS) и читают CDC-таблицы из
  ClickHouse. Ручная проверка — только для того, что автоматика не покрывает:
  регламент в [docs/SMOKE_TEST.md] (статусы тасок, раскладка групп,
  партиционирование, независимость групп).

### Monitoring
- Grafana provisioning: datasource'ы и дашборды только из файлов в `docker/monitoring/grafana/`.
  `editable: false` — правки через UI молча теряются при рестарте. Изменяй JSON/YAML в репозитории.
- Loki API: `since` требует суффикс длительности (`300s`, `5m`). Без суффикса — HTTP 400,
  легко спутать с «нет логов». Всегда проверяй `.status == "success"` в ответе.
- cAdvisor: имя контейнера для фильтрации — лейбл `container_label_com_docker_compose_service`,
  а НЕ `container_name`. Хэш-лейблы (id, image sha256) меняются при каждой пересборке.
- vmagent scrape-конфиг: при добавлении нового job_name обнови ожидание в smoke-monitoring.sh
  (шаг 2 проверяет точное число таргетов up).
- Alloy: discovery.docker опрашивает unix-сокет каждые 5s. Если логи не появляются в Loki,
  проверь права на docker.sock и наличие лейбла container после relabel.

### Обёртки pg/chq и печать SQL (scripts/smoke-utils.sh)
- SQL печатается в stderr (echo >&2): stdout перехватывается $(pg ...) —
  печать в stdout ломает присваивания (у арифметики bash это падало
  как «SQL: unbound variable»).
- Гейт SQL_VERBOSE: env-префикс SQL_VERBOSE=1 включает печать одного вызова
  (стоит только на DML). sql_log вызывается только внутри pg/chq —
  для разового показа SQL перед полл-циклом используй echo >&2 напрямую.
- Внутри полл-циклов печать SQL запрещена: мусор в логе.

### Dockerfile.connect
- Плагин скачивается с hub-downloads.confluent.io. При SSL-обрыве внутри build — скачай zip на хост и замени curl на COPY.
- Базовый образ: quay.io/debezium/connect:3.0.0.Final. Plugin path: /kafka/connect/.

### Общие
- Секреты только в `.env` (не в git). Шаблон: `.env.example`.
- Имена контейнеров могут отличаться от имён сервисов. Используй `docker compose exec <service>` вместо `docker exec -it <container_name>`.
- При сбросе (`down -v`) все тома удаляются. После пересоздания нужно заново применить манифесты jikkou.
- Порядок событий одного ключа восстанавливается по (kafka_partition, kafka_offset):
  Kafka кладёт их в одну партицию по ключу PK. Kafka-партиции ≠ Iceberg-партиции:
  первые — транспорт и порядок, вторые — разрез хранения (days(kafka_ts_ms)).
