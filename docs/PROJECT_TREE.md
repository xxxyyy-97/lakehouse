path: ~/projects/lakehouse/docs/PROJECT_TREE.md
description:
Снимок структуры проекта lakehouse (tree -a -I '.git|.env|deprecated')
с картой: какой документ описывает каждую часть репозитория.


----------

## Как устроен снимок

Дерево генерируется docs-gen при сборке документации, поэтому
PROJECT_TREE.md не видит сам себя: tree выполняется до записи
файла. Исключения в фильтре: .git, рабочий .env (в отличие от
.env.example, который в репозитории есть) и каталог deprecated —
под него зарезервирован фильтр на случай появления

## Структура проекта

```bash
tree -a -I '.git|.env|deprecated'
```
```bash
.
├── .github
│   └── workflows
│       └── smoke.yml
├── .gitignore
├── AGENTS.md
├── README.md
├── connectors
│   ├── iceberg-orders-sink.yaml
│   ├── iceberg-payments-sink.yaml
│   ├── kafka-payments-topics.yaml
│   ├── pg-orders-source.yaml
│   ├── pg-payments-source.yaml
│   ├── s3-orders-sink.yaml
│   └── s3-payments-sink.yaml
├── docker
│   ├── .env.example
│   ├── build
│   │   ├── Dockerfile.connect
│   │   ├── Dockerfile.render
│   │   └── Dockerfile.superset
│   ├── compose.yaml
│   ├── etc
│   │   ├── clickhouse
│   │   │   └── s3-minio.xml.tpl
│   │   ├── hue
│   │   │   └── hue.ini.tpl
│   │   ├── superset
│   │   │   └── dashboard
│   │   │       ├── charts
│   │   │       │   ├── 4.yaml
│   │   │       │   ├── 5.yaml
│   │   │       │   ├── 6.yaml
│   │   │       │   └── Watermarks_3.yaml
│   │   │       ├── dashboards
│   │   │       │   └── CDC_Pipeline_Health_1.yaml
│   │   │       ├── databases
│   │   │       │   └── clickhouse-connect.tpl
│   │   │       ├── datasets
│   │   │       │   └── CH
│   │   │       │       ├── v_pipeline_metrics_4.yaml
│   │   │       │       ├── v_state_metrics_5.yaml
│   │   │       │       └── v_watermark_metrics_3.yaml
│   │   │       └── metadata.yaml
│   │   └── trino
│   │       └── catalog
│   │           ├── hive.properties.tpl
│   │           ├── iceberg.properties.tpl
│   │           └── iceberg_hms.properties.tpl.disabled
│   ├── init
│   │   ├── clickhouse
│   │   │   ├── 00-databases.sql
│   │   │   ├── 10-orders_s3.sql
│   │   │   ├── 20-watermarks.sql
│   │   │   ├── 30-orders_hist.sql
│   │   │   ├── 40-payments_hist.sql
│   │   │   ├── 50-metrics.sql
│   │   │   └── 60-bi.sql
│   │   ├── iceberg
│   │   │   ├── 01-iceberg-jdbc.sql
│   │   │   ├── 02-hue-db.sh
│   │   │   └── 02-hue-db.sql.tpl
│   │   ├── source
│   │   │   ├── 01-role-debezium.sh
│   │   │   ├── 01-role-debezium.sql.tpl
│   │   │   ├── 02-table-orders.sql
│   │   │   ├── 04-table-payments.sql
│   │   │   ├── 99-grants.sh
│   │   │   └── 99-grants.sql.tpl
│   │   └── trino
│   │       ├── 01-iceberg-schema.sql
│   │       └── 02-orders.sql
│   ├── jikkou
│   │   ├── application.conf
│   │   └── contexts.json
│   ├── monitoring
│   │   ├── alloy
│   │   │   └── config.alloy
│   │   ├── grafana
│   │   │   ├── dashboards
│   │   │   │   └── lakehouse.json
│   │   │   └── provisioning
│   │   │       ├── dashboards
│   │   │       │   └── dashboards.yaml
│   │   │       └── datasources
│   │   │           └── datasources.yml
│   │   ├── loki.yml
│   │   └── vmagent.yml
│   └── scripts
│       ├── ch-query.sh
│       ├── clickhouse-config-init.sh
│       ├── hue-config-init.sh
│       ├── hue-user-init.sh
│       ├── minio-init.sh
│       ├── render.sh
│       ├── smoke-apply-connectors.sh
│       ├── smoke-checks.sh
│       ├── smoke-e2e-orders.sh
│       ├── smoke-e2e-payments.sh
│       ├── smoke-monitoring.sh
│       ├── smoke-superset.sh
│       ├── smoke-utils.sh
│       ├── superset-init.sh
│       ├── trino-config-init.sh
│       └── trino-init.sh
└── docs
    ├── BUILD.md
    ├── CLICKHOUSE_CONFIG.md
    ├── DEBEZIUM.md
    ├── HUE_CONFIG.md
    ├── ICEBERG_CONFIG.md
    ├── INFRASTRUCTURE.md
    ├── JIKKOU_CONFIG.md
    ├── MINIO_CONFIG.md
    ├── MONITORING.md
    ├── PROJECT_TREE.md
    ├── README.md
    ├── SMOKE_TEST.md
    ├── SOURCE_CONFIG.md
    ├── SUPERSET_CONFIG.md
    ├── TRINO_CONFIG.md
    └── docs.yml

33 directories, 89 files
```

## Что где документировано

| Путь | Документ |
| --- | --- |
| connectors/ | [DEBEZIUM](DEBEZIUM.md) |
| docker/build/, docker/scripts/render.sh | [BUILD](BUILD.md) |
| docker/compose.yaml | [INFRASTRUCTURE](INFRASTRUCTURE.md) |
| docker/jikkou/ | [JIKKOU_CONFIG](JIKKOU_CONFIG.md) |
| docker/init/source/ | [SOURCE_CONFIG](SOURCE_CONFIG.md) |
| docker/init/trino/, docker/etc/trino/, trino-config-init.sh, trino-init.sh | [TRINO_CONFIG](TRINO_CONFIG.md) |
| docker/etc/hue/, hue-config-init.sh, hue-user-init.sh | [HUE_CONFIG](HUE_CONFIG.md) |
| docker/init/iceberg/ | [ICEBERG_CONFIG](ICEBERG_CONFIG.md) |
| docker/init/clickhouse/, docker/etc/clickhouse/, clickhouse-config-init.sh, ch-query.sh | [CLICKHOUSE_CONFIG](CLICKHOUSE_CONFIG.md) |
| docker/scripts/superset-init.sh, docker/etc/superset/ | [SUPERSET_CONFIG](SUPERSET_CONFIG.md) |
| docker/scripts/minio-init.sh | [MINIO_CONFIG](MINIO_CONFIG.md) |
| docker/scripts/smoke-*.sh, .github/workflows/smoke.yml | [SMOKE_TEST](SMOKE_TEST.md) |
| docker/monitoring/, docker/scripts/smoke-monitoring.sh | [MONITORING](MONITORING.md) |
| README.md | [README](../README.md) |