path: ~/projects/lakehouse/docs/DEBEZIUM.md
description:
Конфигурация Debezium source и S3 sink коннекторов.
Манифесты управляются через jikkou.


----------

## Source коннектор (PostgreSQL → Kafka)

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

## Sink коннектор (Kafka → MinIO/S3)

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
    flush.size: "10" # Пакет ждет 10 записей на отправку
    rotate.schedule.interval.ms: "2000" # Пакет ждет 2 секунды  на отправку
    timezone: "UTC"
    s3.part.size: "5242880"

    # --- ЦЕПОЧКА SMT ПЕРЕНЕСЕНА ДОСЛОВНО ИЗ pg-orders-sink.yaml ---
    # transforms: "unwrap,meta,rename"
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

## Цепочка SMT в sink

Трансформации применяются в порядке: `unwrap` → `meta` → `rename`.

| SMT | Класс | Назначение |
|---|---|---|
| unwrap | ExtractNewRecordState | Извлекает after/before, добавляет op/lsn/ts_ms/txId, rewrite delete |
| meta | InsertField$Value | Добавляет kafka_offset и kafka_partition |
| rename | ReplaceField$Value | Переименовывает __op→op_raw, __source_lsn→src_lsn и т.д. |

Трансформации применяются в порядке: `unwrap` → `meta` → `ts` → `rename`.

| SMT     | Класс                 | Назначение |
|---------|-----------------------|---|
| unwrap  | ExtractNewRecordState | Извлекает after/before, добавляет op/lsn/ts_ms/txId, rewrite delete |
| meta    | InsertField$Value     | Добавляет kafka_offset и kafka_partition |
| ts      | InsertField$Value     | Добавляет kafka_ts_ms — время обработки записи sink-воркером (epoch ms) |
| rename  | ReplaceField$Value    | Переименовывает __op→op_raw, __source_lsn→src_lsn и т.д. |

Результат: плоская запись с бизнес-полями + метаданными CDC + координатами Kafka.
Формат вывода: NDJSON (`JsonFormat`, `json.decimal.format: NUMERIC`).

> [!IMPORTANT]
> `flush.size: 10` и `rotate.schedule.interval.ms: 2000` настроены для стенда.
> Для продакшена увеличьте до 30000/60000 соответственно.