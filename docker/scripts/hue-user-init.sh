#!/bin/bash
set -eu

echo "Waiting for Hue web (means migrations are done)..."
until (exec 3<>/dev/tcp/hue/8888) 2>/dev/null; do sleep 2; done

out=$(/usr/share/hue/build/env/bin/hue createsuperuser --noinput 2>&1) && rc=0 || rc=$?
echo "$out"
if [ "$rc" -ne 0 ] && ! echo "$out" | grep -qi "already taken"; then
  exit "$rc"
fi
echo "Hue admin ready."
