path: ~/projects/lakehouse/docs/BUILD.md
description:
Сборка образов стенда: Dockerfile.connect (Kafka Connect с S3-плагином),
Dockerfile.render (база для init-контейнеров, рендер конфигов из шаблонов)
и Dockerfile.superset (BI-слой). render.sh — замена envsubst без установки gettext.


----------

## Что собирается

| Образ | Dockerfile | Когда пересобирается | Кто использует |
| --- | --- | --- | --- |
| lakehouse/connect:local | build/Dockerfile.connect | при смене S3_VERSION, ICEBERG_VERSION или после docker compose build --no-cache | connect |
| lakehouse/render:local | build/Dockerfile.render | редко: образ содержит только render.sh | hue-config-init, trino-config-init, clickhouse-config-init |
| lakehouse/superset:local | build/Dockerfile.superset | при изменении Dockerfile.superset или docker compose build --no-cache | superset, superset-init |

## Базовый образ init-контейнеров

```bash
cat docker/build/Dockerfile.render
```
```dockerfile
FROM alpine:3.20
COPY scripts/render.sh /usr/local/bin/render.sh
# RUN chmod +x /usr/local/bin/render.sh
```

Alpine-база без пакетов: entrypoint каждого init-сервиса — свой скрипт,
смонтированный через volumes, а не запечённый в образ. Dockerfile.render
не тянет зависимостей и не знает о конкретных сервисах.

## render.sh — подстановка ${VAR} без envsubst

```bash
cat docker/scripts/render.sh
```
```bash
#!/bin/sh
# render SRC DST — подставляет ${VAR} из окружения (alpine без gettext).
# Неопределённые ${VAR} остаются литералом. $VAR без скобок не поддерживается.
render() {
  awk '{
    line = $0
    out = ""
    while ((i = index(line, "${")) > 0) {
      out = out substr(line, 1, i - 1)
      rest = substr(line, i)
      if (match(rest, /^\$\{[A-Za-z_][A-Za-z0-9_]*\}/)) {
        name = substr(rest, 3, RLENGTH - 3)
        out = out ((name in ENVIRON) ? ENVIRON[name] : substr(rest, 1, RLENGTH))
        line = substr(rest, RLENGTH + 1)
      } else {
        out = out "${"
        line = substr(rest, 3)
      }
    }
    print out line
  }' "$1" > "$2"
}
```

render SRC DST — подставляет ${VAR} из окружения. alpine не содержит
envsubst (пакет gettext), а apk add в сборке означал бы сетевой вызов
на каждый rebuild образа, который правится чаще всего — поэтому замена
написана на awk.

Контракт:
- подставляются только переменные в фигурных скобках: ${VAR};
  одиночные $VAR не поддерживаются;
- неопределённые ${VAR} остаются литералом — шаблон не ломается,
  если забыл переменную в .env (проявится в конфиге, а не в рендере).

## Kafka Connect с S3-плагином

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

ARG ICEBERG_VERSION=1.9.2
RUN mkdir -p /tmp/iceberg \
 && curl -fSL -o /tmp/iceberg-connect.zip \
      "https://hub-downloads.confluent.io/api/plugins/iceberg/iceberg-kafka-connect/versions/${ICEBERG_VERSION}/iceberg-iceberg-kafka-connect-${ICEBERG_VERSION}.zip" \
 && unzip -q /tmp/iceberg-connect.zip -d /tmp \
 && mv /tmp/iceberg-iceberg-kafka-connect-* /tmp/iceberg-plugin \
 && curl -fSL -o /tmp/iceberg-plugin/lib/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
 && curl -fSL -o /tmp/iceberg-plugin/lib/postgresql-42.7.4.jar \
      "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar"

FROM quay.io/debezium/connect:3.0.0.Final
COPY --from=fetch /tmp/s3-plugin/lib/ /kafka/connect/kafka-connect-s3/
COPY --from=fetch /tmp/iceberg-plugin/ /kafka/connect/iceberg/
```

Двухэтапная сборка: fetch (alpine) скачивает и распаковывает
плагины, финальный образ — официальная debezium/connect +
COPY плагинов в /kafka/connect/. Версии пинятся через
ARG S3_VERSION и ARG ICEBERG_VERSION.

Плагинов два:
- kafka-connect-s3 (Confluent) — S3 sink'и;
- iceberg-kafka-connect (Apache Iceberg, runtime c Confluent
  Hub) — Iceberg sink'и. В его lib дополнительно кладутся
  две зависимости, которых в runtime нет:
  iceberg-aws-bundle — AWS SDK для S3FileIO (доступ к MinIO),
  postgresql JDBC-драйвер — для JDBC-каталога в iceberg-db.
  Оба скачиваются с Maven Central в ту же lib, чтобы COPY
  положил всё одной папкой в /kafka/connect/iceberg/.

apk add --no-cache curl unzip здесь осознанно оставлен: слой
кэшируется, сеть дёргается только при смене версии, а curl
устойчивее busybox wget против капризов
hub-downloads.confluent.io и repo1.maven.org.

## Superset с драйвером ClickHouse

```bash
cat docker/build/Dockerfile.superset
```
```dockerfile
FROM apache/superset:6.1.0

USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache clickhouse-connect==1.14.0
USER superset
```

Финальный образ — apache/superset, сверху ставится
clickhouse-connect (pip install) для SQL Lab и чартов поверх
ClickHouse. Остальные детали — [SUPERSET_CONFIG](SUPERSET_CONFIG.md):
init-контейнер superset-init, дашборд-бандл и smoke.

> [!WARNING]
> Плагины скачиваются при сборке. Если hub-downloads.confluent.io
> или repo1.maven.org обрывают соединение внутри Docker build —
> скачайте артефакты на хост и замените curl-этап на COPY
> в Dockerfile.