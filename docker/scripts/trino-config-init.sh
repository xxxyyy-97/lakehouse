#!/bin/sh
set -eu

apk add --no-cache gettext > /dev/null

rm -f /etc/trino/catalog/*.properties

for tpl in /templates/*.tpl; do
  out="/etc/trino/catalog/$(basename "$tpl" .tpl)"
  echo "Rendering $tpl -> $out"
  envsubst < "$tpl" > "$out"
done

ls -la /etc/trino/catalog
