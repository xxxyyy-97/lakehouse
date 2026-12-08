#!/bin/sh
set -eu

. /usr/local/bin/render.sh

for tpl in /templates/*.tpl; do
  out="/etc/clickhouse-server/config.d/$(basename "$tpl" .tpl)"
  echo "Rendering $tpl -> $out"
  render "$tpl" "$out"
done

ls -la /etc/clickhouse-server/config.d
