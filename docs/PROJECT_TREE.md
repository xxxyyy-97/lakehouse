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
├── docker
│   ├── .env
│   ├── .env.example
│   ├── compose.yaml
│   ├── etc
│   │   ├── clickhouse
│   │   │   └── s3-minio.xml.tpl
│   │   ├── hue
│   │   │   └── hue.ini.tpl
│   │   └── trino
│   │       └── catalog
│   │           ├── iceberg.properties.tpl
│   │           └── iceberg_hms.properties.tpl
│   └── init
│       └── iceberg
│           ├── 01-iceberg-jdbc.sql
│           └── 02-hue-db.sh
└── docs
    ├── INFRASTRUCTURE.md
    ├── PROJECT_TREE.md
    ├── README.md
    └── docs.yml

10 directories, 15 files
```