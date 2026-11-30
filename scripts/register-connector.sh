#!/bin/sh
set -eu
CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="${CONNECTOR_NAME:-accounts-cdc-connector}"
CONNECTOR_CONFIG="${CONNECTOR_CONFIG:-/config/accounts-connector.json}"
: "${BANK_DB_PASSWORD:?BANK_DB_PASSWORD is required}"
attempt=0
until curl -fsS "${CONNECT_URL}/connectors" >/dev/null 2>&1; do
  attempt=$((attempt + 1))
  [ "$attempt" -lt 60 ] || { echo "Kafka Connect REST API did not become ready" >&2; exit 1; }
  sleep 2
done
sed "s/__BANK_DB_PASSWORD__/${BANK_DB_PASSWORD}/g" "$CONNECTOR_CONFIG" > /tmp/accounts-connector.json
code=$(curl -sS -o /tmp/connector-get.json -w '%{http_code}' "${CONNECT_URL}/connectors/${CONNECTOR_NAME}")
case "$code" in
  200)
    echo "Updating existing connector with PUT"
    curl -fsS -X PUT "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" -H 'Content-Type: application/json' --data-binary @/tmp/accounts-connector.json
    ;;
  404)
    echo "Creating connector with POST"
    { printf '{"name":"%s","config":' "$CONNECTOR_NAME"; cat /tmp/accounts-connector.json; printf '}\n'; } > /tmp/connector-create.json
    create_code=$(curl -sS -o /tmp/connector-create-response.json -w '%{http_code}' -X POST "${CONNECT_URL}/connectors" -H 'Content-Type: application/json' --data-binary @/tmp/connector-create.json)
    case "$create_code" in
      2??) cat /tmp/connector-create-response.json ;;
      409) echo "Connector appeared concurrently; updating with PUT"; curl -fsS -X PUT "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" -H 'Content-Type: application/json' --data-binary @/tmp/accounts-connector.json ;;
      *) cat /tmp/connector-create-response.json >&2; exit 1 ;;
    esac
    ;;
  *) echo "Cannot inspect connector state (HTTP $code)" >&2; cat /tmp/connector-get.json >&2 || true; exit 1 ;;
esac
echo "Connector registration completed."
