Write-Host "=== Debezium connector status ==="
curl.exe -sS http://localhost:18083/connectors/accounts-cdc-connector/status
Write-Host "`n=== Docker Compose containers ==="
docker compose ps -a
Write-Host "`n=== Consumer logs (last 80 lines) ==="
docker compose logs --tail 80 cdc-consumer
