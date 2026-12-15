path: ~/projects/lakehouse/docs/BUILD.md
description:
Сборка образов стенда: Dockerfile.connect (Kafka Connect с S3-плагином)
и Dockerfile.render (база для init-контейнеров, рендер конфигов из шаблонов).
render.sh — замена envsubst без установки gettext.


----------

## Что собирается

| Образ | Dockerfile | Когда пересобирается | Кто использует |
| --- | --- | --- | --- |
| lakehouse/connect:local | build/Dockerfile.connect | при смене S3_VERSION или после docker compose build --no-cache | connect |
| lakehouse/render:local | build/Dockerfile.render | редко: образ содержит только render.sh | hue-config-init, trino-config-init, clickhouse-config-init |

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

FROM quay.io/debezium/connect:3.0.0.Final
COPY --from=fetch /tmp/s3-plugin/lib/ /kafka/connect/kafka-connect-s3/
```

Двухэтапная сборка: fetch (alpine) скачивает и распаковывает плагин,
финальный образ — официальная debezium/connect + COPY плагина в
/kafka/connect/. Версия пинится через ARG S3_VERSION.

apk add --no-cache curl unzip здесь осознанно оставлен: слой кэшируется,
сеть дёргается только при смене версии, а curl устойчивее busybox wget
против капризов hub-downloads.confluent.io.

> [!WARNING]
> Плагин скачивается при сборке. Если hub-downloads.confluent.io
> обрывает SSL-соединение внутри Docker build — скачайте zip на хост
> и замените curl-этап на COPY в Dockerfile.