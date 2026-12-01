#!/bin/sh
set -eu

MC=$(command -v mc || echo /opt/bitnami/minio/bin/mc)

until $MC alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"; do
  echo "Waiting for MinIO..."
  sleep 2
done

$MC mb --ignore-existing local/warehouse

echo "MinIO bucket for Iceberg/Parquet" > /tmp/README.txt
$MC cp /tmp/README.txt local/warehouse/README.txt

echo "MinIO bucket initialized."
