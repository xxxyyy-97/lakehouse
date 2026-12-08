path: ~/projects/lakehouse/docs/CONNECT_BUILD.md
description:
Сборка образа Kafka Connect с S3 sink плагином.


----------

## Dockerfile

```bash
cat docker/build/Dockerfile.connect
```
```dockerfile
FROM alpine:3.20 AS fetch
RUN apk add --no-cache curl unzip
ARG S3_VERSION=10.5.25
RUN curl -fSL -o /tmp/s3.zip \
      "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-s3/versions/${S3_VERSION}/confluentinc-kafka-connect-s3-${S3_VERSION}.zip" \
 && unzip -q /tmp/s3.zip -d /tmp \
 && mv /tmp/confluentinc-kafka-connect-s3-* /tmp/s3-plugin

FROM quay.io/debezium/connect:3.0.0.Final
COPY --from=fetch /tmp/s3-plugin/lib/ /kafka/connect/kafka-connect-s3/
```

> [!WARNING]
> Плагин скачивается при сборке образа. Если hub-downloads.confluent.io
> обрывает SSL-соединение внутри Docker build — скачайте zip на хост
> и замените curl на COPY в Dockerfile.