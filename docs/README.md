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
Lakehouse на базе MinIO/S3, ClickHouse, Trino и Hue,
включая CDC pipeline (PostgreSQL → Debezium → Kafka → S3).

## Содержание

| Файл | Описание |
| --- | --- |
| [INFRASTRUCTURE.md](./INFRASTRUCTURE.md) | в этом файле раскрыта инфраструктура проекта. |
| [DEBEZIUM.md](./DEBEZIUM.md) | Конфигурация Debezium source и S3 sink коннекторов. Манифесты управляются через jikkou. |
| [CDC_SOURCE_INIT.md](./CDC_SOURCE_INIT.md) | Init-скрипты источника CDC: роль debezium, таблица orders, publication. |
| [JIKKOU_CONFIG.md](./JIKKOU_CONFIG.md) | Конфигурация jikkou: контексты и подключение к Kafka Connect. |
| [CONNECT_BUILD.md](./CONNECT_BUILD.md) | Сборка образа Kafka Connect с S3 sink плагином. |
| [CLICKHOUSE_CDC.md](./CLICKHOUSE_CDC.md) | Чтение CDC журнала из MinIO через ClickHouse S3 engine. Таблицы и views создаются init-скриптами ... |
| [CLICKHOUSE_SCD2.md](./CLICKHOUSE_SCD2.md) | SCD Type 2 поверх CDC журнала. Таблица версий, view с valid_from/valid_to, автообновление через r... |
| [CH_QUERY.md](./CH_QUERY.md) | Обёртка над clickhouse-client для выполнения запросов из docker exec. Автоматически подставляет к... |
| [SMOKE_TEST.md](./SMOKE_TEST.md) | Смоук-проверка стенда и e2e-тест CDC pipeline. Живость сервисов → сквозной прогон INSERT/UPDATE/D... |
| [PROJECT_TREE.md](./PROJECT_TREE.md) | в этом файле сохранена структура проекта lakehouse. |

---
*Последняя генерация: 2026-12-12 21:49*