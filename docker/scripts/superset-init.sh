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
render /templates/dashboard/databases/clickhouse-connect.tpl \
  /tmp/superset-import/databases/clickhouse-connect.yaml

echo "== Superset init: CDC dashboard =="
cp /templates/dashboard/metadata.yaml /tmp/superset-import/metadata.yaml
cp -r /templates/dashboard/charts     /tmp/superset-import/charts
cp -r /templates/dashboard/dashboards /tmp/superset-import/dashboards
cp -r /templates/dashboard/datasets   /tmp/superset-import/datasets

superset import_directory /tmp/superset-import --overwrite
# --username "${SUPERSET_ADMIN_USER}"
superset init

echo "OK: superset init complete"
