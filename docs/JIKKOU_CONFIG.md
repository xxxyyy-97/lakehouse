path: ~/projects/lakehouse/docs/JIKKOU_CONFIG.md
description:
Конфигурация jikkou: контексты и подключение к Kafka Connect.


----------

## Выбор конфигурации (contexts.json)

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

## Подключение к кластеру (application.conf)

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

## Применение манифестов

```bash
# из директории docker/
docker compose run --rm jikkou validate --files connectors/
docker compose run --rm jikkou diff     --files connectors/
docker compose run --rm jikkou apply    --files connectors/
```
Alias для удобства: `alias jikkou='docker compose run --rm jikkou'`