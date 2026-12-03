#!/usr/bin/env bash
# =============================================================================
# Script de Injeção de Falhas (Fault Tolerance) — LeiloesOnline
# Garante 3 réplicas recém-iniciadas de bid-service e 2 de notification-service
# saudáveis antes de executar o teste automatizado de falhas sob carga.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

STRATEGY="${BID_STRATEGY:-redis}"
BID_REPLICAS="${BID_REPLICAS:-3}"
NOTIF_REPLICAS="${NOTIF_REPLICAS:-2}"

echo "==> Preparando stack para Fault Injection (BID_STRATEGY=${STRATEGY}, bid-service=${BID_REPLICAS}, notification-service=${NOTIF_REPLICAS})..."
BID_STRATEGY="${STRATEGY}" docker compose up -d --no-deps --force-recreate \
  --scale "bid-service=${BID_REPLICAS}" \
  --scale "notification-service=${NOTIF_REPLICAS}" \
  bid-service notification-service

for _ in $(seq 1 30); do
  bad_bid="$(docker compose ps bid-service --format '{{.Health}}' | grep -v '^healthy$' || true)"
  bad_ntf="$(docker compose ps notification-service --format '{{.Health}}' | grep -v '^healthy$' || true)"
  if [ -z "$bad_bid" ] && [ -z "$bad_ntf" ]; then
    break
  fi
  sleep 1
done

docker compose restart nginx >/dev/null
for _ in $(seq 1 20); do
  if curl -fsS http://localhost:80/healthz >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

node tests/fault/fault-injection.js

# Garante que todas as réplicas estejam saudáveis e que o NGINX atualize o cache DNS
for _ in $(seq 1 25); do
  bad_bid="$(docker compose ps bid-service --format '{{.Health}}' | grep -v '^healthy$' || true)"
  bad_ntf="$(docker compose ps notification-service --format '{{.Health}}' | grep -v '^healthy$' || true)"
  if [ -z "$bad_bid" ] && [ -z "$bad_ntf" ]; then
    break
  fi
  sleep 1
done
docker compose restart nginx >/dev/null
