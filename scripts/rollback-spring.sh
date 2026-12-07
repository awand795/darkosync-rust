#!/usr/bin/env bash
set -euo pipefail

# Instant rollback script: DarkoSync Rust -> Spring Boot (darkosync-backend)

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.prod.yml}"
SPRING_CONTAINER="${SPRING_CONTAINER:-darkosync-backend}"

echo "[1/2] Stopping DarkoSync Rust backend..."
docker compose -f "$COMPOSE_FILE" stop backend || true

echo "[2/2] Starting Spring Boot container '$SPRING_CONTAINER'..."
docker start "$SPRING_CONTAINER"

echo "Rollback complete. Checking Spring Boot status:"
docker ps --filter "name=$SPRING_CONTAINER"
