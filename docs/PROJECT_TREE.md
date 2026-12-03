path: ~/projects/s3/docs/PROJECT_TREE.md
descripton:
в этом файле сохранена структура проекта s3.


----------

## Особенности структуры

```bash
tree -a -I .git
```
```bash
.
├── .gitignore
├── README.md
├── connectors
│   ├── pg-orders-source.yaml
│   └── s3-orders-sink.yaml
├── docker
│   ├── .env
│   ├── .env.example
│   ├── build
│   │   └── Dockerfile.connect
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
│   │           └── iceberg_hms.properties.tpl
│   ├── init
│   │   ├── clickhouse
│   │   │   └── 01-orders_s3.sql
│   │   ├── iceberg
│   │   │   ├── 01-iceberg-jdbc.sql
│   │   │   ├── 02-hue-db.sh
│   │   │   └── 02-hue-db.sql.tpl
│   │   ├── other
│   │   │   ├── 02-orders_hist.back
│   │   │   └── 03-views.back
│   │   ├── source
│   │   │   ├── 01-role-debezium.sh
│   │   │   ├── 01-role-debezium.sql.tpl
│   │   │   ├── 02-table-orders.sql
│   │   │   ├── 03-grant-orders.sh
│   │   │   └── 03-grant-orders.sql.tpl
│   │   └── trino
│   │       ├── 01-iceberg-schema.sql
│   │       └── 02-orders.sql
│   ├── jikkou
│   │   ├── application.conf
│   │   └── contexts.json
│   └── scripts
│       ├── clickhouse-config-init.sh
│       ├── hue-config-init.sh
│       ├── hue-user-init.sh
│       ├── minio-init.sh
│       ├── trino-config-init.sh
│       └── trino-init.sh
└── docs
    ├── INFRASTRUCTURE.md
    ├── PROJECT_TREE.md
    ├── README.md
    └── docs.yml

18 directories, 38 files
```