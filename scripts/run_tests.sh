#!/usr/bin/env sh
set -eu

echo "=== 1. Unit & Contract Tests (App B + Contracts) ==="
docker compose exec -T app-b python -m pytest /tests/contracts /tests/unit_b -v -p no:cacheprovider

echo ""
echo "=== 2. Unit & Contract Tests (App A + Contracts) ==="
docker compose exec -T app-a python -m pytest /tests/contracts /tests/unit_a -v -p no:cacheprovider

echo ""
echo "=== 3. Real-Broker Integration Tests (RabbitMQ + Kafka + gRPC + REST) ==="
docker compose exec -T app-a python -m pytest /tests/integration -v -p no:cacheprovider

echo ""
echo "Semua suite test selesai dengan status PASSED."
