path: ~/projects/lakehouse/docs/CH_QUERY.md
description:
Обёртка над clickhouse-client для выполнения запросов из docker exec.
Автоматически подставляет креды из env контейнера и добавляет FORMAT PrettyCompact.


----------

## Скрипт ch-query.sh

```bash
cat docker/scripts/ch-query.sh
```
```bash
#!/bin/sh
set -eu

RAW=0
case "$1" in
  --raw|-r) RAW=1; shift ;;
esac

SQL="$*"

if [ "$RAW" -eq 0 ]; then
  case "$SQL" in
    *FORMAT\ *|*FORMAT\t*|*format\ *) ;;
    *) SQL="$SQL FORMAT PrettyCompact" ;;
  esac
fi

clickhouse-client \
  --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" \
  --multiquery \
  --query "$SQL"
```

## Использование

Скрипт смонтирован в контейнер clickhouse как `/usr/local/bin/ch-query`.
Креды берутся из `$CLICKHOUSE_USER` / `$CLICKHOUSE_PASSWORD` (env контейнера).
**Один запрос (авто FORMAT PrettyCompact):**
```bash
docker exec -it clickhouse ch-query 'SELECT count() FROM lake.v_orders_hist'
```
**Несколько запросов (--raw отключает авто FORMAT):**
```bash
docker exec -it clickhouse ch-query --raw \
  "SELECT count() AS hist_rows FROM lake.v_orders_hist;
   SELECT count() AS scd2_rows FROM lake.v_orders_scd2;"
```
**Явный FORMAT (автоподстановка пропускается):**
```bash
docker exec -it clickhouse ch-query 'SELECT * FROM lake.v_orders_scd2 FORMAT Vertical'
```
SQL всегда в кавычках — иначе shell разобьёт на аргументы по пробелам.

## Healthcheck

Скрипт используется в healthcheck сервиса clickhouse:
```yaml
healthcheck:
  test: ["CMD-SHELL", "ch-query --raw 'SELECT 1'"]
```

> [!WARNING]
> Файл должен иметь бит исполнения на хосте:
> ```bash
> chmod +x docker/scripts/ch-query.sh
> git add docker/scripts/ch-query.sh
> git update-index --chmod=+x scripts/ch-query.sh
> ```
> Git сохраняет бит при add.