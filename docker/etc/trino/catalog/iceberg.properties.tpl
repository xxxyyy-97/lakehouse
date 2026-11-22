connector.name=iceberg

iceberg.catalog.type=jdbc
iceberg.jdbc-catalog.driver-class=org.postgresql.Driver
iceberg.jdbc-catalog.connection-url=jdbc:postgresql://iceberg-db:5432/${TRINO_POSTGRES_DB}
iceberg.jdbc-catalog.connection-user=${TRINO_POSTGRES_USER}
iceberg.jdbc-catalog.connection-password=${TRINO_POSTGRES_PASSWORD}
iceberg.jdbc-catalog.default-warehouse-dir=s3://warehouse/
iceberg.jdbc-catalog.catalog-name=iceberg

iceberg.file-format=parquet

fs.s3.enabled=true
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.aws-access-key=${MINIO_ROOT_USER}
s3.aws-secret-key=${MINIO_ROOT_PASSWORD}
s3.region=us-east-1
