path: ~/projects/lakehouse/docs/SUPERSET_CONFIG.md
description:
Superset как BI-слой над ClickHouse: сборка образа (Dockerfile.superset),
init-контейнер superset-init (создание админа и импорт дашборд-бандла
из YAML), сам бандл в docker/etc/superset/dashboard/ и smoke-проверка
smoke-superset.sh ([SMOKE_TEST](SMOKE_TEST.md)).


----------

## Роль в стенде

Superset читает ClickHouse напрямую и закрывает BI-часть проекта.
Датасеты — представления из init-скрипта 60-bi.sql
([CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md)):

- bi.v_pipeline_metrics — метрики загрузки батчей по потокам:
  lag_fresh (лаг самой свежей строки батча), rows_cnt и
  data_age (возраст данных, сек);
- bi.v_state_metrics — распределение строк SCD2-витрин
  по состояниям живой / удалён / история на момент запроса;
- bi.v_watermark_metrics — водяные знаки по объектам и партициям.

Дашборд CDC_Pipeline_Health собирает четыре чарта: «Метрики
пайплайна», «Заказы: состояния», «Платежи: состояния»,
«Watermarks: по потокам». Данные в представления bi попадают
по CDC-цепочке (см. [CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md)) —
Superset только читает готовый слой и на пайплайн не влияет.

## Контейнеры

Два контейнера:

- superset — образ lakehouse/superset:local, собирается
  Dockerfile.superset ([BUILD](BUILD.md)); веб-интерфейс на 8088;
- superset-init — после готовности Superset создаёт админа
  из SUPERSET_ADMIN_* и импортирует дашборд-бандл из
  docker/etc/superset/dashboard/.

Подключение к ClickHouse — из бандла: перед импортом шаблон
databases/clickhouse-connect.tpl рендерится в YAML с кредами
CH из .env (тот же приём, что у Trino/ClickHouse/Hue,
см. [BUILD](BUILD.md)).

## Образ Superset

```bash
cat docker/build/Dockerfile.superset
```
```dockerfile
FROM apache/superset:6.1.0

USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache clickhouse-connect==1.14.0
USER superset
```

## superset-init.sh

```bash
cat docker/scripts/superset-init.sh
```
```bash
#!/bin/sh
set -eu
. /scripts/render.sh
echo "== Superset init: db upgrade, admin, init =="
superset db upgrade

superset fab create-admin \
  --username "${SUPERSET_ADMIN_USER}" \
  --firstname "${SUPERSET_ADMIN_FIRST_NAME:-Admin}" \
  --lastname "${SUPERSET_ADMIN_LAST_NAME:-User}" \
  --email "${SUPERSET_ADMIN_EMAIL}" \
  --password "${SUPERSET_ADMIN_PASSWORD}"

echo "== Superset init: CH connection =="
mkdir -p /tmp/superset-import/databases
render /templates/dashboard/databases/clickhouse-connect.tpl \
  /tmp/superset-import/databases/clickhouse-connect.yaml

echo "== Superset init: CDC dashboard =="
cp /templates/dashboard/metadata.yaml /tmp/superset-import/metadata.yaml
cp -r /templates/dashboard/charts     /tmp/superset-import/charts
cp -r /templates/dashboard/dashboards /tmp/superset-import/dashboards
cp -r /templates/dashboard/datasets   /tmp/superset-import/datasets

superset import_directory /tmp/superset-import --overwrite
# --username "${SUPERSET_ADMIN_USER}"
superset init

echo "OK: superset init complete"
```

## Дашборд-бандл

Бандл — стандартный YAML-экспорт Superset, положенный в
репозиторий: импорт воспроизводит дашборд на чистом стенде
без ручных действий в UI.

- metadata.yaml — дескриптор бандла (версия, timestamp);
- databases/ — подключение к ClickHouse (шаблон с кредами);
- datasets/CH/ — три датасета поверх представлений bi.*;
- charts/ — четыре чарта;
- dashboards/ — дашборд CDC_Pipeline_Health.

Импорт ремапит связи по uuid: у каждого датасета и чарта
в YAML свой стабильный uuid, ссылки чартов на датасеты
переживают переезд между средами. Численные id (имена файлов
вида v_pipeline_metrics_4.yaml, поля datasource_id) —
артефакты среды экспорта, импорт их пересчитывает.

> [!NOTE]
> Поле query_context в чартах — сохранённый снапшот конфигурации
> со строкой JSON внутри, и в нём захардкожен datasource_id
> из среды экспорта. Импорт его не трогает, поэтому в свежей базе
> он указывает на несуществующий датасет. Это не ошибка конфига:
> дашборд работает — UI строит запросы из form_data и связи
> чарт→датасет, а не из сохранённого query_context. Руками поле
> не править: смоук исполняет его как есть, подменяя только
> datasource на актуальный id (см. ниже и [SMOKE_TEST](SMOKE_TEST.md)).

## Шаблон подключения к ClickHouse

```bash
cat docker/etc/superset/dashboard/databases/clickhouse-connect.tpl
```
```bash
version: 1.0.0
uuid: 4b9a1d2e-77c3-4f6a-9e18-2c5d8b0a31f7
database_name: CH
sqlalchemy_uri: clickhousedb://${CLICKHOUSE_USER}:${CLICKHOUSE_PASSWORD}@clickhouse:8123/lake
expose_in_sqllab: true
allow_run_async: false
allow_ctas: false
allow_cvas: false
allow_dml: false
allow_file_upload: false
allow_csv_upload: false
impersonate_user: false
extra: {}
```

## Повторный импорт

Импорт идемпотентен: повторный запуск superset-init на живом
стенде перезатирает активы (overwrite) без дублей. Правка чарта
в YAML + повторный прогон init — рабочий цикл изменения дашборда:
руками в UI правки делать не нужно, источник истины — бандл
в репозитории.

## Smoke-проверка

Скрипт smoke-superset.sh проверяет пять ступеней
([SMOKE_TEST](SMOKE_TEST.md)):

1. Superset отвечает (/health);
2. логин по API (JWT);
3. активы на месте: дашборд, четыре чарта по uuid, три датасета;
4. линк чарт → датасет: datasource_id каждого чарта указывает
   на существующий датасет — ловит осиротевшие после импорта;
5. сохранённые query_context чартов исполняются через
   Superset → ClickHouse: битый SQL, поломанные метрики или
   мёртвый коннект валят прогон.

Шаг 5 отправляет query_context как есть, подменяя только
datasource: верхний объект {"id": N, "type": "table"}
и form_data.datasource = "N__table" — на актуальный id датасета
чарта. Так тестируется реальный конфиг чарта в актуальном
окружении, а не снапшот среды экспорта.