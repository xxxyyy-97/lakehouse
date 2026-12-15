path: ~/projects/lakehouse/docs/HUE_CONFIG.md
description:
Конфигурация и инициализация Hue: рендер hue.ini
(БД на iceberg-db, интерпретатор Trino) и создание
суперпользователя. Отдельный контейнер hue-user-init
дожидается веб-интерфейса Hue и заводит админа идемпотентно.


----------

## Контейнеры

Три контейнера вокруг Hue:
- hue-config-init (образ lakehouse/render:local, см.
  [BUILD](BUILD.md)) рендерит /etc/hue/*.tpl в hue.ini
  внутри volume hue-config-runtime и завершается;
- hue монтирует volume read-only и стартует после
  hue-config-init (condition: service_completed_successfully);
  внутри контейнера Hue сам выполняет миграции Django,
  затем поднимает веб-сервер на 8888;
- hue-user-init (образ gethue/hue) ждёт веб-интерфейс Hue
  и создаёт суперпользователя. В compose зависит от hue
  только через condition: service_started — готовность
  проверяет сам скрипт.

## hue-config-init.sh

```bash
cat docker/scripts/hue-config-init.sh
```
```bash
#!/bin/sh
set -eu

. /usr/local/bin/render.sh

rm -f /usr/share/hue/desktop/conf/hue.ini
echo "Rendering hue.ini.tpl"
render /templates/hue.ini.tpl /usr/share/hue/desktop/conf/hue.ini

ls -la /usr/share/hue/desktop/conf
```

Тот же шаблонизатор, что у Trino и ClickHouse: `. /usr/local/bin/render.sh`
(см. [BUILD](BUILD.md)). Как и в trino-config-init.sh, перед рендером
стоит rm -f: volume персистентный, старый hue.ini не должен
переживать обновление шаблона — источник истины репозиторий.

## hue.ini.tpl

```bash
cat docker/etc/hue/hue.ini.tpl
```
```bash
[desktop]
secret_key=${HUE_SECRET_KEY}
http_host=0.0.0.0
http_port=8888
time_zone=UTC
dev=true

[[database]]
engine=postgresql_psycopg2
host=iceberg-db
port=5432
user=${HUE_DB_USER}
password=${HUE_DB_PASSWORD}
name=${HUE_DB_NAME}

[notebook]
show_notebooks=true

[[interpreters]]

[[[trino]]]
name=Trino
interface=trino
options='{"url": "http://trino:8080"}'
```

### Описание шаблона

| Секция | Назначение | Обновление |
| --- | --- | --- |
| [desktop] | secret_key из .env, хост 0.0.0.0, порт 8888, time_zone UTC, dev=true | рендерится при каждом старте hue-config-init |
| [[database]] | метаданные Hue в PostgreSQL на iceberg-db (engine postgresql_psycopg2): те же creds-переменные HUE_DB_*, что у iceberg-каталога Trino | рендерится при каждом старте |
| [notebook] + [[interpreters]] | интерпретатор Trino в редакторе Hue: url http://trino:8080 — docker-сеть, не localhost | рендерится при каждом старте |

## Что важно в hue.ini

- БД Hue живёт не в контейнере, а в iceberg-db — той же
  PostgreSQL, где метаданные Iceberg-каталога Trino.
  Отдельная база не нужна, HUE_DB_NAME изолирует схемы;
- dev=true — dev-режим Hue (отладочная панель, упрощённый
  запуск); для прод-подобного стенда стоит пересмотреть;
- secret_key из переменной .env — при пустом/случайно
  меняющемся значении сессии Hue будут недолговечны;
- interpreter-секция: [[interpreters]] и [[[trino]]] —
  вложенность заголовков в ini Hue значима (двойные/тройные
  скобки), интерпретатор подключает Hue к Trino напрямую
  по HTTP — никаких HIVE-метасторов Hue не касается.

## hue-user-init.sh — суперпользователь

```bash
cat docker/scripts/hue-user-init.sh
```
```bash
#!/bin/bash
set -eu

echo "Waiting for Hue web (means migrations are done)..."
until (exec 3<>/dev/tcp/hue/8888) 2>/dev/null; do sleep 2; done

out=$(/usr/share/hue/build/env/bin/hue createsuperuser --noinput 2>&1) && rc=0 || rc=$?
echo "$out"
if [ "$rc" -ne 0 ] && ! echo "$out" | grep -qi "already taken"; then
  exit "$rc"
fi
echo "Hue admin ready."
```

## Как работает hue-user-init

- Ожидание: /dev/tcp/hue/8888 (bash /dev/tcp без curl) —
  открытый TCP означает, что миграции Django внутри hue
  завершены и веб-сервер слушает; это надёжнее, чем опрашивать
  Hue по HTTP с кодами ответа;
- hue createsuperuser --noinput: креды из env
  (HUE_ADMIN_USER/PASSWORD/EMAIL из .env через environment);
- идемпотентность: ошибка «already taken» (юзер уже существует)
  трактуется как успех — повторный запуск на живом стенде
  не падает; любые другие ошибки — exit с кодом (set -eu
  плюс явный exit "$rc");
- скрипт запускается entrypoint'ом (как minio-init) —
  бит исполнения на хосте не требуется.

> [!WARNING]
> Volume hue-data смонтирован на /usr/share/hue — каталог,
> в котором лежит всё содержимое образа (включая build/env,
> исполняемый hue). Первый запуск копирует содержимое образа
> в пустой named volume, дальше volume живёт своей жизнью:
> при обновлении образа gethue/hue контейнер продолжит работать
> со старым кодом Hue из volume, а новые версии перестанут
> применяться до ручного docker compose down -v (или удаления
> volume). Если это осознанное решение (сохранять сессии/настройки
> между апгрейдами) — ок; если нет, стоит переместить volume
> глубже (например, только на каталог данных Hue) и не затирать
> им весь /usr/share/hue.