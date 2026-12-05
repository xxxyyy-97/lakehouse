#!/bin/sh
set -eu

RAW=0
case "$1" in
  --raw|-r) RAW=1; shift ;;
esac

SQL="$*"

if [ "$RAW" -eq 0 ]; then
  case "$SQL" in
    *FORMAT\ *|*FORMAT\t*|*format\ *) ;;
    *) SQL="$SQL FORMAT PrettyCompact" ;;
  esac
fi

clickhouse-client \
  --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" \
  --multiquery \
  --query "$SQL"
