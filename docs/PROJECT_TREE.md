path: ~/projects/lakehouse/docs/PROJECT_TREE.md
description:
в этом файле сохранена структура проекта lakehouse.


----------

## Особенности структуры

```bash
tree -a -I '.git|deprecated'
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
│   ├── kafka-payments-topics.yaml
│   ├── pg-orders-source.yaml
│   ├── pg-payments-source.yaml
│   ├── s3-orders-sink.yaml
│   └── s3-payments-sink.yaml
├── docker
│   ├── .env
│   ├── .env.example
│   ├── build
│   │   ├── Dockerfile.connect
│   │   └── Dockerfile.render
│   ├── compose.yaml
│   ├── etc
│   │   ├── clickhouse
│   │   │   └── s3-minio.xml.tpl
│   │   ├── hue
│   │   │   └── hue.ini.tpl
│   │   └── trino
│   │       └── catalog
│   │           ├── hive.properties.tpl
│   │           ├── iceberg.properties.tpl
│   │           └── iceberg_hms.properties.tpl.disabled
│   ├── init
│   │   ├── clickhouse
│   │   │   ├── 01-orders_s3.sql
│   │   │   ├── 02-watermarks.sql
│   │   │   ├── 03-orders_hist.sql
│   │   │   └── 04-payments_hist.sql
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
│       ├── smoke-utils.sh
│       ├── trino-config-init.sh
│       └── trino-init.sh
└── docs
    ├── CDC_SOURCE_INIT.md
    ├── CH_QUERY.md
    ├── CLICKHOUSE_CDC.md
    ├── CLICKHOUSE_SCD2.md
    ├── CONNECT_BUILD.md
    ├── DEBEZIUM.md
    ├── INFRASTRUCTURE.md
    ├── JIKKOU_CONFIG.md
    ├── PROJECT_TREE.md
    ├── README.md
    ├── SMOKE_TEST.md
    └── docs.yml

19 directories, 61 files
```