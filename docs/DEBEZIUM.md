path: ~/projects/lakehouse/docs/DEBEZIUM.md
description:
Манифесты Kafka Connect (connectors/): Debezium-источники из PostgreSQL
(orders, payments) и S3 sink'и в MinIO, плюс манифест топика payments
для jikkou. Применение манифестов — [JIKKOU_CONFIG](JIKKOU_CONFIG.md),
сквозная проверка — [SMOKE_TEST](SMOKE_TEST.md).


----------

## Роль коннекторов в стенде

Транзакционный путь CDC держится на четырёх коннекторах:
два Debezium-источника снимают изменения из PostgreSQL,
два S3 sink'а выгружают поток в MinIO как NDJSON-журналы,
которые читает ClickHouse (см. [CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md)).
Имена топиков образуются из topic.prefix + схема + таблица:
app.public.orders и app.public.payments.

## Манифесты в connectors/

| Файл | Тип | Назначение |
| --- | --- | --- |
| kafka-payments-topics.yaml | jikkou / KafkaTopic | создание топика app.public.payments: 4 партиции, cleanup.policy=delete |
| pg-orders-source.yaml | Debezium source | logical replication таблицы public.orders |
| pg-payments-source.yaml | Debezium source | logical replication таблицы public.payments |
| s3-orders-sink.yaml | S3 sink | топик app.public.orders → MinIO, NDJSON в cdc/orders_hist |
| s3-payments-sink.yaml | S3 sink | топик app.public.payments → MinIO, NDJSON в cdc/payments_hist |

## Debezium-источник orders

```bash
cat connectors/pg-orders-source.yaml
```
```yaml
apiVersion: "kafka.jikkou.io/v1"
kind: "KafkaConnector"
metadata:
  name: "pg-orders-source"
  labels:
    kafka.jikkou.io/connect-cluster: "local"
spec:
  connectorClass: "io.debezium.connector.postgresql.PostgresConnector"
  tasksMax: 1
  state: "RUNNING"
  config:
    plugin.name: "pgoutput"
    database.hostname: "source"
    database.port: "5432"
    database.user: "${env:SOURCE_DEBEZIUM_USER}"
    database.password: "${env:SOURCE_DEBEZIUM_PASSWORD}"
    database.dbname: "app"
    topic.prefix: "app"
    table.include.list: "public.orders"
    slot.name: "dbz_orders_slot"
    publication.name: "dbz_pub"
    publication.autocreate.mode: "disabled"
    snapshot.mode: "initial"
    decimal.handling.mode: "precise"
    tombstones.on.delete: "false"
    heartbeat.interval.ms: "10000"
```

## Debezium-источник payments

```bash
cat connectors/pg-payments-source.yaml
```
```yaml
apiVersion: "kafka.jikkou.io/v1"
kind: "KafkaConnector"
metadata:
  name: "pg-payments-source"
  labels:
    kafka.jikkou.io/connect-cluster: "local"
spec:
  connectorClass: "io.debezium.connector.postgresql.PostgresConnector"
  tasksMax: 1
  state: "RUNNING"
  config:
    plugin.name: "pgoutput"
    database.hostname: "source"
    database.port: "5432"
    database.user: "${env:SOURCE_DEBEZIUM_USER}"
    database.password: "${env:SOURCE_DEBEZIUM_PASSWORD}"
    database.dbname: "app"
    topic.prefix: "app"
    table.include.list: "public.payments"
    slot.name: "dbz_payments_slot"
    publication.name: "dbz_pub"
    publication.autocreate.mode: "disabled"
    snapshot.mode: "initial"
    decimal.handling.mode: "precise"
    tombstones.on.delete: "false"
    heartbeat.interval.ms: "10000"
```

## Что важно в source-коннекторах

Оба источника устроены одинаково и отличаются только
table.include.list и slot.name (dbz_orders_slot / dbz_payments_slot) —
по replication slot на таблицу, чтобы позиции в WAL не мешали друг другу.

- plugin.name: pgoutput — встроенный в PostgreSQL протокол
  logical replication; роль debezium с правами на него создаётся
  при инициализации pg-source (см. [SOURCE_CONFIG](SOURCE_CONFIG.md));
- publication.name: dbz_pub, publication.autocreate.mode: disabled —
  публикация не создаётся коннектором, она создаётся init-скриптами
  вместе с ролью (см. [SOURCE_CONFIG](SOURCE_CONFIG.md));
- snapshot.mode: initial — при первом старте коннектор снимает
  полный снимок таблицы, затем читает только поток изменений;
- decimal.handling.mode: precise — числа без потери точности
  (строки в JSON, ClickHouse читает их в Decimal);
- tombstones.on.delete: false — tombstone-записи не генерируются;
  удаления передаются как события с op=d;
- heartbeat.interval.ms: 10000 — keep-alive в топик, чтобы slot
  не копил WAL на неактивной таблице.

## S3 sink для orders

```bash
cat connectors/s3-orders-sink.yaml
```
```yaml
apiVersion: "kafka.jikkou.io/v1"
kind: "KafkaConnector"
metadata:
  name: "s3-orders-sink"
  labels:
    kafka.jikkou.io/connect-cluster: "local"
  # annotations:
  #   jikkou.io/delete: true        # ← маркер удаления
spec:
  connectorClass: "io.confluent.connect.s3.S3SinkConnector"
  tasksMax: 1
  state: "RUNNING"
  config:
    topics: "app.public.orders"

    # --- приёмник: MinIO из проекта s3 (аналог connection.url/user/password) ---
    storage.class: "io.confluent.connect.s3.storage.S3Storage"
    store.url: "http://minio:9000"
    s3.bucket.name: "warehouse"
    s3.region: "us-east-1"
    s3.path.style.access.enabled: "true"
    aws.access.key.id: "${env:MINIO_ROOT_USER}"
    aws.secret.access.key: "${env:MINIO_ROOT_PASSWORD}"

    # --- раскладка объектов: аналог table.name.format = orders_hist ---
    topics.dir: "cdc/orders_hist"
    partitioner.class: "io.confluent.connect.storage.partitioner.DefaultPartitioner"
    format.class: "io.confluent.connect.s3.format.json.JsonFormat"
    json.decimal.format: "NUMERIC"
    s3.compression.type: "none"
    schema.compatibility: "NONE"

    # --- insert only: ничего не перезаписываем и не удаляем ---
    behavior.on.null.values: "ignore"
    flush.size: "2" # Количество записей для пакетной отправки отправку
    rotate.schedule.interval.ms: "2000" # Время накопления пакета на отправку
    timezone: "UTC"
    s3.part.size: "5242880"

    transforms: "unwrap,meta,ts,rename"

    transforms.unwrap.type: "io.debezium.transforms.ExtractNewRecordState"
    transforms.unwrap.delete.tombstone.handling.mode: "rewrite"
    transforms.unwrap.add.fields: "op,source.lsn,source.ts_ms,source.txId"

    transforms.meta.type: "org.apache.kafka.connect.transforms.InsertField$Value"
    transforms.meta.offset.field: "kafka_offset"
    transforms.meta.partition.field: "kafka_partition"

    # НОВОЕ: время обработки записи sink-воркером, в миллисекундах epoch
    transforms.ts.type: "org.apache.kafka.connect.transforms.InsertField$Value"
    transforms.ts.timestamp.field: "kafka_ts_ms"

    transforms.rename.type: "org.apache.kafka.connect.transforms.ReplaceField$Value"
    transforms.rename.renames: "__op:op_raw,__source_lsn:src_lsn,__source_ts_ms:commit_ts_ms,__source_txId:src_xid,__deleted:is_deleted"

    value.converter: "org.apache.kafka.connect.json.JsonConverter"
    value.converter.schemas.enable: "true"
```

## S3 sink для payments

```bash
cat connectors/s3-payments-sink.yaml
```
```yaml
apiVersion: "kafka.jikkou.io/v1"
kind: "KafkaConnector"
metadata:
  name: "s3-payments-sink"
  labels:
    kafka.jikkou.io/connect-cluster: "local"
  # annotations:
  #   jikkou.io/delete: true        # ← маркер удаления
spec:
  connectorClass: "io.confluent.connect.s3.S3SinkConnector"
  tasksMax: 4
  state: "RUNNING"
  config:
    topics: "app.public.payments"

    # --- приёмник: MinIO из проекта s3 (аналог connection.url/user/password) ---
    storage.class: "io.confluent.connect.s3.storage.S3Storage"
    store.url: "http://minio:9000"
    s3.bucket.name: "warehouse"
    s3.region: "us-east-1"
    s3.path.style.access.enabled: "true"
    aws.access.key.id: "${env:MINIO_ROOT_USER}"
    aws.secret.access.key: "${env:MINIO_ROOT_PASSWORD}"

    # --- раскладка объектов: аналог table.name.format = orders_hist ---
    topics.dir: "cdc/payments_hist"
    partitioner.class: "io.confluent.connect.storage.partitioner.DefaultPartitioner"
    format.class: "io.confluent.connect.s3.format.json.JsonFormat"
    json.decimal.format: "NUMERIC"
    s3.compression.type: "none"
    schema.compatibility: "NONE"

    # --- insert only: ничего не перезаписываем и не удаляем ---
    behavior.on.null.values: "ignore"
    flush.size: "2" # Количество записей для пакетной отправки отправку
    rotate.schedule.interval.ms: "2000" # Время накопления пакета на отправку
    timezone: "UTC"
    s3.part.size: "5242880"

    transforms: "unwrap,meta,ts,rename"

    transforms.unwrap.type: "io.debezium.transforms.ExtractNewRecordState"
    transforms.unwrap.delete.tombstone.handling.mode: "rewrite"
    transforms.unwrap.add.fields: "op,source.lsn,source.ts_ms,source.txId"

    transforms.meta.type: "org.apache.kafka.connect.transforms.InsertField$Value"
    transforms.meta.offset.field: "kafka_offset"
    transforms.meta.partition.field: "kafka_partition"

    # НОВОЕ: время обработки записи sink-воркером, в миллисекундах epoch
    transforms.ts.type: "org.apache.kafka.connect.transforms.InsertField$Value"
    transforms.ts.timestamp.field: "kafka_ts_ms"

    transforms.rename.type: "org.apache.kafka.connect.transforms.ReplaceField$Value"
    transforms.rename.renames: "__op:op_raw,__source_lsn:src_lsn,__source_ts_ms:commit_ts_ms,__source_txId:src_xid,__deleted:is_deleted"

    value.converter: "org.apache.kafka.connect.json.JsonConverter"
    value.converter.schemas.enable: "true"
```

## Что важно в sink-коннекторах

Sink'и отличаются только topics, tasksMax (1 и 4 — по числу
партиций payments) и topics.dir. Общая механика:

- раскладка: DefaultPartitioner — плоские объекты в
  cdc/<таблица>_hist без разбивки по датам; JsonFormat пишет
  NDJSON, compression none, schema.compatibility NONE;
- flush.size: 2 и rotate.schedule.interval.ms: 2000 — запись
  уходит в MinIO по 2 записям или раз в 2 секунды: значения
  для dev-стенда с быстрой обратной связой. Для прод-нагрузки
  поднимаются вместе;
- insert only: behavior.on.null.values: ignore — в MinIO не
  попадают tombstone-записи и ничего не перезаписывается;
  журнал cdc/* — только append-only история.

Конвейер transforms (одинаков в обоих sink'ах):
1. unwrap (ExtractNewRecordState) — вынимает поле after и
   добавляет метаданные Debezium: op, source.lsn, source.ts_ms,
   source.txId; удаление переписывается в запись с __deleted=true
   (delete.tombstone.handling.mode: rewrite);
2. meta (InsertField$Value) — добавляет kafka_offset и kafka_partition;
3. ts (InsertField$Value) — добавляет kafka_ts_ms — время обработки
   записи sink-воркером, epoch ms;
4. rename (ReplaceField$Value) — приводит имена к плоскому виду:
   __op→op_raw, __source_lsn→src_lsn, __source_ts_ms→commit_ts_ms,
   __source_txId→src_xid, __deleted→is_deleted.

Итоговая запись в MinIO — плоский JSON без вложенного after,
с операцией и метаданными на верхнем уровне; именно эту схему
читают таблицы ClickHouse (см. [CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md)).

## Секреты

В манифестах нет паролей: значения берутся через config provider,
поднятый в compose (CONNECT_CONFIG_PROVIDERS: env):
${env:SOURCE_DEBEZIUM_USER} / ${env:SOURCE_DEBEZIUM_PASSWORD}
для источников, ${env:MINIO_ROOT_USER} / ${env:MINIO_ROOT_PASSWORD}
для sink'ов. Переменные приходят в контейнер connect из .env.

## Топик payments (jikkou)

```bash
cat connectors/kafka-payments-topics.yaml
```
```yaml
apiVersion: kafka.jikkou.io/v1
kind: KafkaTopic
metadata:
  name: app.public.payments
spec:
  partitions: 4
  replicas: 1
  configs:
    cleanup.policy: delete
```

## Партиционирование топиков

Асимметрия осознанная:
- app.public.orders — 1 партиция, создаётся автоматически:
  KAFKA_AUTO_CREATE_TOPICS_ENABLE=true и KAFKA_NUM_PARTITIONS=1
  в compose;
- app.public.payments — 4 партиции, создаётся заранее манифестом
  kafka-payments-topics.yaml. Auto-create при первом обращении
  создал бы топик с 1 партицией (значение по умолчанию), а число
  партиций живого топика не уменьшается и перебалансировка
  означает копирование данных — поэтому явный манифест до старта
  коннекторов (зависимость connect от minio-init и порядок
  применения в [JIKKOU_CONFIG](JIKKOU_CONFIG.md)).

4 партиции → tasksMax: 4 у s3-payments-sink: каждая партиция
читается своим таском. Порядок событий одной сущности сохраняется:
Debezium разбивает записи по первичному ключу, поэтому все
изменения одного ключа попадают в одну партицию и обрабатываются
одним таском последовательно.