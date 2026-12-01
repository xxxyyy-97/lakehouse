#!/bin/sh
set -e

psql -v ON_ERROR_STOP=1 \
     -v hue_user="$HUE_DB_USER" \
     -v hue_password="$HUE_DB_PASSWORD" \
     -v hue_db="$HUE_DB_NAME" \
     --username "$POSTGRES_USER" \
     --dbname "$POSTGRES_DB" \
     -f /docker-entrypoint-initdb.d/02-hue-db.sql.tpl

echo "Hue role and database created."
