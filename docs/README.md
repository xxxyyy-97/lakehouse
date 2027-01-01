# Архитектура и инфраструктура lakehouse

> [!CAUTION]
> Все файлы в этом каталоге сгенерированы автоматически.
> Не редактируйте их вручную!
> > Чтобы обновить документацию, ознакомьтесь с  [docs-gen](https://github.com/xxxyyy-97/docs-gen), измените исходные файлы или `docs.yml`, затем запустите:
> >
> > ```bash
> > uv run docs-gen --config docs/docs.yml
> > ```

Этот набор документов предоставляет полный технический контекст системы
Lakehouse на базе MinIO/S3, ClickHouse, Trino, Hue и Superset,
включая два CDC-пути: S3-журналы (PostgreSQL → Debezium → Kafka →
S3 → ClickHouse) и Iceberg-журналы (Kafka → Iceberg sink → MinIO →
Trino / ClickHouse), плюс BI-слой поверх ClickHouse (Superset).

### Порядок чтения для нового читателя:
- [INFRASTRUCTURE](./INFRASTRUCTURE.md) — обзор стенда и состав сервисов;
- [BUILD](./BUILD.md) — сборка образов;
- [MONITORING][./MONITORING.md] — стек наблюдаемости (метрики, логи, дашборды);
- [SMOKE_TEST](./SMOKE_TEST.md) — как поднять стенд и убедиться, что он работает.
Остальные документы — детализация по каждому компоненту, читать можно в любом порядке.

## Содержание

| Файл | Описание |
| --- | --- |
| [INFRASTRUCTURE.md](./INFRASTRUCTURE.md) | Обзор стенда: как ходят данные, состав сервисов и init-контейнеров, compose-файл, переменные окру... |
| [DEBEZIUM.md](./DEBEZIUM.md) | Манифесты Kafka Connect (connectors/): Debezium-источники из PostgreSQL (orders, payments), S3 si... |
| [SOURCE_CONFIG.md](./SOURCE_CONFIG.md) | Инициализация CDC-источника: контейнер pg-source (postgres:17, wal_level=logical). Init-скрипты с... |
| [JIKKOU_CONFIG.md](./JIKKOU_CONFIG.md) | Конфигурация jikkou: контексты, подключение к Kafka и Kafka Connect, применение манифестов из con... |
| [BUILD.md](./BUILD.md) | Сборка образов стенда: Dockerfile.connect (Kafka Connect с S3-плагином), Dockerfile.render (база ... |
| [CLICKHOUSE_CONFIG.md](./CLICKHOUSE_CONFIG.md) | ClickHouse-часть CDC pipeline: чтение CDC-журнала из MinIO через S3 engine, общая таблица водяных... |
| [MINIO_CONFIG.md](./MINIO_CONFIG.md) | Инициализация MinIO: контейнер minio-init дожидается старта сервера, создаёт бакет warehouse и кл... |
| [TRINO_CONFIG.md](./TRINO_CONFIG.md) | Конфигурация и инициализация Trino: рендер каталогов (hive с file-metastore на MinIO и iceberg с ... |
| [HUE_CONFIG.md](./HUE_CONFIG.md) | Конфигурация и инициализация Hue: рендер hue.ini (БД на iceberg-db, интерпретатор Trino) и создан... |
| [ICEBERG_CONFIG.md](./ICEBERG_CONFIG.md) | iceberg-db (PostgreSQL): хранилище метаданных — таблицы JDBC-каталога Iceberg для Trino и Iceberg... |
| [MONITORING.md](./MONITORING.md) | Слой мониторинга стенда: cAdvisor → vmagent → VictoriaMetrics (метрики), Alloy → Loki (логи), Gra... |
| [SUPERSET_CONFIG.md](./SUPERSET_CONFIG.md) | Superset как BI-слой над ClickHouse: сборка образа (Dockerfile.superset), init-контейнер superset... |
| [SMOKE_TEST.md](./SMOKE_TEST.md) | Автоматический сквозной тест: развертывание стенда с нуля, доступность сервисов, проверка стека м... |
| [PROJECT_TREE.md](./PROJECT_TREE.md) | Снимок структуры проекта lakehouse (tree -a -I '.git|.env|deprecated') с картой: какой документ о... |

---
*Последняя генерация: 2027-01-01 21:40*