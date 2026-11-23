# S3 Iceberg Stack
Локальный Docker-стенд для работы с данными в S3-совместимом хранилище (MinIO) через Iceberg/Parquet.
Подняты Trino, ClickHouse, Hue; клиенты — DBeaver и CLI.
Предназначен для разработки и экспериментов, не для production.

## Быстрый старт
```bash
# 1. Клонируй и перейди в docker-директорию
cd s3/docker

# 2. Создай .env из примера и заполни значения
cp .env.example .env
# заполни пароли (MINIO_ROOT_PASSWORD, TRINO_POSTGRES_PASSWORD, HUE_SECRET_KEY и т.д.)

# 3. Подними стенд
docker compose up -d

# 4. Подожди 1-2 минуты, пока отработают init-контейнеры
docker compose logs -f trino-init clickhouse-init hue
```
Админ Hue создаётся автоматически сервисом hue-user-init из HUE_ADMIN_USER / HUE_ADMIN_PASSWORD; вход — этими же кредами.
Вход в Hue `http://localhost:8888`

## Сервисы
| Сервис            | URL                       | Назначение |
|-------------------|---------------------------|------------|
| MinIO Console     | http://localhost:9001     | Веб-интерфейс для работы с бакетами |
| MinIO S3 API      | http://localhost:9000     | S3 endpoint для клиентов |
| Trino UI          | http://localhost:8080     | Web UI Trino (мониторинг queries) |
| Trino JDBC        | localhost:8080            | JDBC endpoint для DBeaver/других клиентов |
| Hue               | http://localhost:8888     | Web SQL editor |
| hue-user-init     |                           | one-shot: создаёт суперпользователя Hue |
| PostgreSQL        | только внутри docker-сети | Iceberg JDBC catalog + Hue metadata DB |
| ClickHouse HTTP   | http://localhost:8123     | JDBC/HTTP, чтение lake через s3()/iceberg() |
| ClickHouse native | localhost:9002            | clickhouse-client с хоста |

## Структура проекта
```bash
tree -a -I '.git' s3              
s3
├── .gitignore
├── README.md                                   # Этот файл
└── docker
    ├── .env                                    # Секреты (НЕ в git)
    ├── .env.example                            # Шаблон для .env
    ├── compose.yaml                            # Docker Compose
    ├── etc
    │   ├── clickhouse
    │   │   └── s3-minio.xml.tpl                # Креды MinIO для S3-запросов CH
    │   ├── hue
    │   │   └── hue.ini.tpl                     # Шаблон конфига Hue
    │   └── trino
    │       └── catalog
    │           ├── iceberg.properties.tpl      # JDBC catalog
    │           └── iceberg_hms.properties.tpl  # HMS catalog (экспериментально)
    └── init
        └── iceberg
            ├── 01-iceberg-jdbc.sql             # Создание таблиц Iceberg JDBC
            └── 02-hue-db.sh                    # Создание БД и роли для Hue
```

## Подключение

### MinIO Console
```text
URL: http://localhost:9001
User: minio (или из .env: MINIO_ROOT_USER)
Pass: из .env: MINIO_ROOT_PASSWORD
```
Бакет warehouse создаётся автоматически. Внутри будут объекты из Iceberg-таблиц.

### Trino (через DBeaver)
1. Создай новое подключение типа Trino.
2. Параметры:
    - Host: localhost
    - Port: 8080
    - User: любое имя (например dbeaver)
    - Password: пусто
    - Database/Schema: iceberg.demo
3. Тест соединения → OK.

### Trino CLI
```bash
docker compose exec trino trino --server http://localhost:8080 \
  --catalog iceberg --schema demo
```
```sql
SELECT * FROM orders;
```

### Hue
```text
URL: http://localhost:8888
```
Первый созданный пользователь становится админом. В SQL Editor выбери базу iceberg.demo слева, выполни:
```sql
SELECT * FROM "iceberg"."demo".orders LIMIT 100;
```

### Демо-данные
При старте trino-init автоматически создаёт:
- Схему iceberg.demo
- Таблицу iceberg.demo.orders (формат Parquet)
- Две строки: alice и bob
Проверка:
```bash
docker compose exec trino trino --server http://localhost:8080 \
  --execute "SELECT * FROM iceberg.demo.orders"
```
В MinIO Console объекты появятся в `warehouse/demo/orders-*/data/*.parquet`.

## Конфигурация и секреты
Все секреты хранятся в .env (не попадает в git). Конфиги генерируются из шаблонов *.tpl через envsubst в init-контейнерах при старте.

### Переменные окружения
| Переменная                | Назначение |
|---------------------------|------------|
| MINIO_ROOT_USER           | Логин MinIO |
| MINIO_ROOT_PASSWORD       | Пароль MinIO |
| MINIO_DEFAULT_BUCKETS     | Бакеты при старте |
| TRINO_POSTGRES_DB         | Имя БД Iceberg catalog |
| TRINO_POSTGRES_USER       | Пользователь БД |
| TRINO_POSTGRES_PASSWORD   | Пароль БД |
| TRINO_WAREHOUSE_SCHEME    | Схема для warehouse (s3 или s3a) |
| HUE_DB_USER               | Пользователь БД Hue |
| HUE_DB_PASSWORD           | Пароль БД Hue |
| HUE_DB_NAME               | Имя БД Hue |
| HUE_SECRET_KEY            | Django SECRET_KEY для Hue. for change run: `openssl rand -hex 32` |
| HUE_ADMIN_USER            | admin HEU |
| HUE_ADMIN_PASSWORD        | Пароль админа |
| HUE_ADMIN_EMAIL           | мыло админа HUE |
| CLICKHOUSE_USER           | Логин CH|
| CLICKHOUSE_PASSWORD       | Пароль CH|
| CLICKHOUSE_DB             | БД по умолчанию lake |

### Добавление нового каталога Iceberg
1. Создай etc/trino/catalog/my-catalog.properties.tpl по аналогии с iceberg.properties.tpl.
2. Используй ${...} для секретов.
3. Перезапусти: docker compose up -d --force-recreate trino-config-init trino.
Каталог my-catalog появится в Trino автоматически.

## Сброс и пересоздание

### Полный сброс (с потерей данных)
```bash
docker compose down -v
docker compose up -d
```
Все тома удалятся, init-скрипты отработают заново. Демо-таблица пересоздастся.
После down -v админ Hue пересоздаётся автоматически, вход — HUE_ADMIN_* из .env

### Пересоздание одного сервиса
```bash
docker compose up -d --force-recreate hue
```

## ClickHouse: чтение lake напрямую

Сервис `clickhouse` (`clickhouse/clickhouse-server:25.8`, версия запинена) читает те же
parquet/Iceberg-файлы из MinIO **без копирования данных к себе**.

### Порты и доступ
| Интерфейс     | Адрес                                         | Для чего |
|---------------|-----------------------------------------------|----------|
| HTTP          | `localhost:8123`                              | DBeaver/JDBC, curl |
| native TCP    | `localhost:9002` (→ 9000 внутри контейнера)   | `clickhouse-client` с хоста |

Хостовый 9000 занят MinIO, поэтому native проброшен как 9002.
Логин/пароль/БД: `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` / `CLICKHOUSE_DB` из `.env`.

### Креды MinIO
`etc/clickhouse/s3-minio.xml.tpl` → `clickhouse-config-init` (envsubst) →
`/etc/clickhouse-server/config.d/s3-minio.xml`. ClickHouse подписывает запросы к любому URL
с префиксом `http://minio:9000/warehouse/` этими ключами — **в SQL креды не нужны**.

### Демо-таблица
`clickhouse-init` (one-shot, ждёт healthy `clickhouse`) создаёт `lake.orders_s3`:
`ENGINE = S3('http://minio:9000/warehouse/demo/orders-*/data/*.parquet', 'Parquet')`.

### Клиенты
DBeaver: драйвер **ClickHouse** (не Legacy), host `localhost`, port `8123`, database `lake`,
user/password из `.env`, SSL выключен.

```bash
# с хоста
clickhouse-client --host 127.0.0.1 --port 9002 --user ch --password ch12345
# внутри контейнера сервера
docker compose exec clickhouse clickhouse-client --user ch --password ch12345
```

В любом **отдельном** контейнере (init и т.п.) клиенту нужен `--host clickhouse`:
`localhost` там указывает на сам контейнер, а не на сервер.

### Три способа чтения
| Запрос                            | Что читает                        | Особенности |
|-----------------------------------|-----------------------------------|-------------|
| `SELECT * FROM lake.orders_s3;`   | glob `orders-*/data/*.parquet`    | листинг в момент SELECT; новые файлы подхватываются; видит и сиротские каталоги |
| `SELECT * FROM s3('http://minio:9000/warehouse/demo/orders-*/data/*.parquet', 'Parquet');` | то же, ad-hoc | без DDL |
| `SELECT * FROM iceberg('http://minio:9000/warehouse/demo/orders-<uuid>/');` | текущий снапшот по Iceberg-метаданным | учитывает delete-файлы; не видит мусор вне метаданных |

`<uuid>` меняется при пересоздании таблицы. Актуальный root: в Trino
`SHOW CREATE TABLE iceberg.demo.orders;` → `location`.
Если после пересоздания без очистки MinIO в бакете несколько каталогов `orders-*`,
glob прочитает все и строки задублируются — для точных данных используй `iceberg()` или точный путь.

Подбор типов под parquet:
```sql
DESCRIBE TABLE s3('http://minio:9000/warehouse/demo/orders-*/data/*.parquet', 'Parquet');
```

### Опционально
- Запись обратно: `INSERT INTO lake.orders_s3 ...`; файлы в S3 иммутабельны, повторный insert
  в тот же файл упадёт — смотри `s3_create_new_file_on_insert` / `s3_truncate_on_insert`.
- Кэш повторных чтений: `SETTINGS enable_filesystem_cache = 1, filesystem_cache_name = 'cache_for_s3'`
  плюс секция `<filesystem_caches>` в tpl.
- Hue к ClickHouse **не подключён**: в образе `gethue/hue` нет clickhouse-диалекта; для CH — DBeaver/CLI.

### Troubleshooting CH
| Симптом                                                   | Причина / фикс |
|-----------------------------------------------------------|----------------|
| `Connection refused (localhost:9000)` в init-контейнере   | клиенту нужен `--host clickhouse` |
| `UNKNOWN_TABLE lake.orders_s3`                            | не отработал `clickhouse-init`: `docker compose logs clickhouse-init`, затем `docker compose up -d --force-recreate clickhouse-init` |
| `Authentication failed` в DBeaver                         | user/password не из `.env` |
| DBeaver лезет в 8443 / ругается на SSL                    | port `8123`, `ssl=false` в Driver properties |
