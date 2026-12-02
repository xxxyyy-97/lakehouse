#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  -v debezium_user="$SOURCE_DEBEZIUM_USER" \
  -f /docker-entrypoint-initdb.d/03-grant-orders.sql.tpl
