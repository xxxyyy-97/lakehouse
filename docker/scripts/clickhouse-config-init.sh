#!/bin/sh
set -eu

apk add --no-cache gettext > /dev/null

for tpl in /templates/*.tpl; do
  out="/etc/clickhouse-server/config.d/$(basename "$tpl" .tpl)"
  echo "Rendering $tpl -> $out"
  envsubst < "$tpl" > "$out"
done

ls -la /etc/clickhouse-server/config.d
