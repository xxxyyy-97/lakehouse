#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  -v debezium_db="$POSTGRES_DB" \
  -v debezium_user="$SOURCE_DEBEZIUM_USER" \
  -v debezium_password="$SOURCE_DEBEZIUM_PASSWORD" \
  -f /docker-entrypoint-initdb.d/01-role-debezium.sql.tpl
