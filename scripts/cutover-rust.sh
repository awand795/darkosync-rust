#!/usr/bin/env bash
set -euo pipefail

# Cutover script: Spring Boot (darkosync-backend) -> DarkoSync Rust (darkosync-backend-rust)
# Safe & reversible: does NOT remove database, Kafka, Debezium, or ClickHouse volumes.

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.prod.yml}"
SPRING_CONTAINER="${SPRING_CONTAINER:-darkosync-backend}"
RUST_HEALTH_URL="${RUST_HEALTH_URL:-http://127.0.0.1:8081/api/health}"

echo "[1/4] Pulling latest awandadarkotech/darkosync-backend-rust:latest..."
docker compose -f "$COMPOSE_FILE" pull backend

if docker ps --format '{{.Names}}' | grep -qx "$SPRING_CONTAINER"; then
  echo "[2/4] Stopping Spring Boot container '$SPRING_CONTAINER' (preserving container & volumes for rollback)..."
  docker stop "$SPRING_CONTAINER"
else
  echo "[2/4] Spring Boot container '$SPRING_CONTAINER' is not running, skipping stop."
fi

echo "[3/4] Starting DarkoSync Rust backend on host port 8081..."
docker compose -f "$COMPOSE_FILE" up -d

echo "[4/4] Waiting for Rust backend healthcheck ($RUST_HEALTH_URL)..."
for i in $(seq 1 30); do
  if curl -fsS "$RUST_HEALTH_URL" >/dev/null 2>&1; then
    echo "SUCCESS: DarkoSync Rust backend is UP and healthy:"
    curl -sS "$RUST_HEALTH_URL"
    echo ""
    exit 0
  fi
  sleep 2
done

echo "ERROR: Rust backend failed healthcheck within 60s. Rolling back to Spring Boot..."
docker compose -f "$COMPOSE_FILE" stop backend || true
docker start "$SPRING_CONTAINER" || true
exit 1
