$ErrorActionPreference = "Continue"
New-Item -ItemType Directory -Force -Path ".\answer" | Out-Null
docker compose ps -a | Out-File ".\answer\docker.txt" -Encoding utf8
curl.exe -sS "http://localhost:18083/connectors/accounts-cdc-connector/status" | Out-File ".\answer\connector-status.json" -Encoding utf8
docker compose logs --no-color --tail 200 cdc-consumer | Out-File ".\answer\consumer.txt" -Encoding utf8
docker stats --no-stream | Out-File ".\answer\docker-memory.txt" -Encoding utf8
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>&1 | Out-File ".\answer\kafka-topics.txt" -Encoding utf8
docker compose exec -T trino trino --server http://localhost:8080 --user student --file /work/sql/verify_acceptance.sql 2>&1 | Out-File ".\answer\acceptance.txt" -Encoding utf8
Write-Host "Evidence saved under .\answer. Review each file and replace any connection errors with a successful real run."
