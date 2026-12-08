#!/bin/sh
set -eu

. /usr/local/bin/render.sh

rm -f /etc/trino/catalog/*.properties

for tpl in /templates/*.tpl; do
  out="/etc/trino/catalog/$(basename "$tpl" .tpl)"
  echo "Rendering $tpl -> $out"
  render "$tpl" "$out"
done

ls -la /etc/trino/catalog
