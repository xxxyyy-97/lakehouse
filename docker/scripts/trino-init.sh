#!/bin/sh
set -eu

echo "Waiting for Trino..."
until trino --server http://trino:8080 --execute "SELECT 1" >/dev/null 2>&1; do
  sleep 3
done
echo "Trino is up."

for f in /scripts/sql/*.sql; do
  echo "=== $f ==="
  trino --server http://trino:8080 --file "$f"
done

echo "Trino init complete."
