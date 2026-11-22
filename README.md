# S3 Iceberg Stack
Локальный Docker-стенд для работы с данными в S3-совместимом хранилище (MinIO) через Iceberg/Parquet.
Подняты Trino, Hue и доступные SQL-клиенты. Предназначен для разработки и экспериментов, не для production.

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
docker compose logs -f trino-init hue
```
Первый пользователь, созданный в Hue (http://localhost:8888), станет админом.

## Сервисы
| Сервис        | URL                   | Назначение |
|---------------|-----------------------|------------|
| MinIO Console | http://localhost:9001 | Веб-интерфейс для работы с бакетами |
| MinIO S3 API  | http://localhost:9000 | S3 endpoint для клиентов |
| Trino UI      | http://localhost:8080 | Web UI Trino (мониторинг queries) |
| Trino JDBC    | localhost:8080        | JDBC endpoint для DBeaver/других клиентов |
| Hue           | http://localhost:8888 | Web SQL editor |
| PostgreSQL    | localhost:5432        | Iceberg JDBC catalog + Hue metadata DB |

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

### Пересоздание одного сервиса
```bash
docker compose up -d --force-recreate hue
```
