CREATE TABLE lake.orders_parquet
ENGINE = Iceberg('http://minio:9000/warehouse/iceberg/demo/orders_cdc/');

CREATE TABLE lake.payments_parquet
ENGINE = Iceberg('http://minio:9000/warehouse/iceberg/demo/payments_cdc/');
