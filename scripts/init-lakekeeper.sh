#!/bin/sh
set -eu
BASE_URL="${LAKEKEEPER_BASE_URL:-http://lakekeeper:8181}"
if [ ! -f /state/bootstrapped ]; then
  code=$(curl -sS -o /tmp/bootstrap-response.json -w '%{http_code}' -X POST "${BASE_URL}/management/v1/bootstrap" -H 'Content-Type: application/json' --data '{"accept-terms-of-use":true,"is-operator":true}')
  case "$code" in 2??) touch /state/bootstrapped ;; *) echo "Lakekeeper bootstrap failed (HTTP $code)" >&2; cat /tmp/bootstrap-response.json >&2 || true; exit 1 ;; esac
else
  echo "Bootstrap already completed; skipping."
fi
if [ ! -f /state/warehouse-created ]; then
  sed -e "s/__S3_ACCESS_KEY__/${S3_ACCESS_KEY}/g" -e "s/__S3_SECRET_KEY__/${S3_SECRET_KEY}/g" /config/warehouse.json > /tmp/warehouse.json
  code=$(curl -sS -o /tmp/warehouse-response.json -w '%{http_code}' -X POST "${BASE_URL}/management/v1/warehouse" -H 'Content-Type: application/json' --data-binary @/tmp/warehouse.json)
  case "$code" in 2??) touch /state/warehouse-created ;; *) echo "Warehouse creation failed (HTTP $code)" >&2; cat /tmp/warehouse-response.json >&2 || true; exit 1 ;; esac
else
  echo "Warehouse already created; skipping."
fi
echo "Lakekeeper initialization completed."
