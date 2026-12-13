$ErrorActionPreference = "Stop"

Write-Host "=== 1. Unit & Contract Tests (App B + Contracts) ===" -ForegroundColor Cyan
docker compose exec -T app-b python -m pytest /tests/contracts /tests/unit_b -v -p no:cacheprovider
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "`n=== 2. Unit & Contract Tests (App A + Contracts) ===" -ForegroundColor Cyan
docker compose exec -T app-a python -m pytest /tests/contracts /tests/unit_a -v -p no:cacheprovider
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "`n=== 3. Real-Broker Integration Tests (RabbitMQ + Kafka + gRPC + REST) ===" -ForegroundColor Cyan
docker compose exec -T app-a python -m pytest /tests/integration -v -p no:cacheprovider
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "`nSemua suite test selesai dengan status PASSED." -ForegroundColor Green
