#!/usr/bin/env bash
set -uo pipefail
source scripts/smoke-utils.sh

echo "== 1. Регистрация коннекторов (jikkou) =="
if docker compose run --rm jikkou apply --files connectors/; then
  ok "jikkou apply"
else
  fail "jikkou apply упал"
fi

echo "APPLY CONNECTORS PASSED"
