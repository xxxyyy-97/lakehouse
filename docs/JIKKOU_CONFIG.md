path: ~/projects/lakehouse/docs/JIKKOU_CONFIG.md
description:
Конфигурация jikkou: контексты, подключение к Kafka и Kafka Connect,
применение манифестов из connectors/.


----------

## Роль jikkou в стенде

jikkou — GitOps-инструмент для Kafka: по манифестам из connectors/
он создаёт топики и управляет коннекторами Kafka Connect
(validate/diff/apply). Манифесты описаны в
[DEBEZIUM](DEBEZIUM.md), применение в smoke-тесте —
[SMOKE_TEST](SMOKE_TEST.md).

Сервис объявлен в compose с профилем tools: при обычном
docker compose up -d он не стартует, запускается только
разово через docker compose run --rm (зависимость
от connect с condition: service_healthy гарантирует,
что REST Connect уже отвечает).

## Контексты (contexts.json)

```bash
cat docker/jikkou/contexts.json
```
```json
{
  "currentContext": "local",
  "local": {
    "configFile": "/work/application.conf",
    "configProps": {}
  }
}
```

Один контекст local — текущий по умолчанию; он указывает на
файл конфигурации /work/application.conf, смонтированный
в контейнер. Переменная JIKKOUCONFIG в compose задаёт
путь к этому файлу.

## Подключение к кластерам (application.conf)

```bash
cat docker/jikkou/application.conf
```
```bash
jikkou {
  # Отключаем провайдеры, которые нам не нужны,
  # чтобы CLI не пытался коннектиться к Kafka/Schema Registry
  # provider.kafka.enabled = false
  provider.schemaregistry.enabled = false

  # Kafka провайдер: нужен для KafkaTopic (топик payments на 4 партиции)
  provider.kafka {
    enabled = true
    type = io.jikkou.kafka.KafkaExtensionProvider
    config = {
      client {
        bootstrap.servers = "kafka:9092"   # docker-сеть, не localhost!
      }
    }
  }

  provider.kafkaconnect {
    enabled = true
    type = io.jikkou.kafka.connect.KafkaConnectExtensionProvider
    config = {
      clusters = [
        {
          name = "local"                    # это имя пойдёт в label манифестов
          url = "http://connect:8083"       # docker-сеть, не localhost!
          authMethod = none
        }
      ]
    }
  }
}
```

## Что включено в application.conf

Три провайдера, два из них активны:

- provider.kafka — включён: нужен для манифестов KafkaTopic,
  в первую очередь app.public.payments на 4 партиции.
  bootstrap.servers = kafka:9092 — адрес внутри docker-сети,
  не localhost: jikkou запускается в контейнере того же проекта;
- provider.kafkaconnect — включён: кластер local
  с url http://connect:8083. Имя local совпадает
  с label kafka.jikkou.io/connect-cluster: "local" во всех
  манифестах KafkaConnector — по нему jikkou понимает,
  к какому кластеру Connect применять коннектор;
- provider.schemaregistry — выключен: Schema Registry
  в стенде нет, а коннекторы работают без схем реестра
  (JsonConverter, schema.compatibility: NONE, см.
  [DEBEZIUM](DEBEZIUM.md)). Если провайдер не отключить,
  CLI при запуске будет пытаться соединяться с несуществующим
сервисом.

## Применение манифестов

```bash
# из директории docker/
docker compose run --rm jikkou validate --files connectors/
docker compose run --rm jikkou diff     --files connectors/
docker compose run --rm jikkou apply    --files connectors/
```

validate проверяет манифесты без изменений в кластере,
diff показывает расхождение с текущим состоянием,
apply приводит кластер к описанному состоянию. Путь
connectors/ — это /work/connectors внутри контейнера:
в compose папка ../connectors смонтирована в working_dir
/work, поэтому манифесты всегда берутся из репозитория,
без копирования в образ.

Alias для удобства:
```bash
alias jikkou='docker compose run --rm jikkou'
```

В CI тот же apply выполняет smoke-apply-connectors.sh
([SMOKE_TEST](SMOKE_TEST.md)).