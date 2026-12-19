#!/bin/sh
set -eu
. /scripts/render.sh
echo "== Superset init: db upgrade, admin, init =="
superset db upgrade

superset fab create-admin \
  --username "${SUPERSET_ADMIN_USER}" \
  --firstname "${SUPERSET_ADMIN_FIRST_NAME:-Admin}" \
  --lastname "${SUPERSET_ADMIN_LAST_NAME:-User}" \
  --email "${SUPERSET_ADMIN_EMAIL}" \
  --password "${SUPERSET_ADMIN_PASSWORD}"

echo "== Superset init: CH connection =="
mkdir -p /tmp/superset-import/databases
cp /templates/metadata.yaml /tmp/superset-import/metadata.yaml
render /templates/clickhouse-connect.tpl /tmp/superset-import/databases/clickhouse-connect.yaml
superset import_directory /tmp/superset-import
###################
# render /templates/clickhouse-connect.yaml /tmp/clickhouse-connect.yaml
# superset import-dashboards -u "${SUPERSET_ADMIN_USER}" -p /tmp/clickhouse-connect.yaml

superset init

echo "OK: superset init complete"
