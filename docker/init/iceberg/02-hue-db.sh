#!/bin/sh
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE ROLE "$HUE_DB_USER" LOGIN PASSWORD '$HUE_DB_PASSWORD';
    CREATE DATABASE "$HUE_DB_NAME" OWNER "$HUE_DB_USER";
EOSQL

echo "Hue role and database created."
