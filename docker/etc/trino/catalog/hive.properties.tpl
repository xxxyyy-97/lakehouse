connector.name=hive
hive.metastore=file
hive.metastore.catalog.dir=s3://warehouse/_metastore/

fs.s3.enabled=true
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.aws-access-key=${MINIO_ROOT_USER}
s3.aws-secret-key=${MINIO_ROOT_PASSWORD}
s3.region=us-east-1
