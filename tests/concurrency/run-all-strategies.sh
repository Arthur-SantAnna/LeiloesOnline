#!/usr/bin/env bash
# =============================================================================
# Executa a bateria completa de corretude sob concorrência nas três estratégias:
#   1. E2 (BID_STRATEGY=redis)    -> esperado: 0 violações
#   2. E1 (BID_STRATEGY=postgres) -> esperado: 0 violações
#   3. Ingênua (BID_STRATEGY=naive) -> esperado: >0 violações (demonstra race condition)
# Ao final, restaura BID_STRATEGY=redis e consolida results/concurrency/summary.csv
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

BID_REPLICAS="${BID_REPLICAS:-3}"
NOTIF_REPLICAS="${NOTIF_REPLICAS:-2}"
RESULTS_DIR="$PROJECT_ROOT/results/concurrency"
mkdir -p "$RESULTS_DIR"

restore_default_strategy() {
  echo ""
  echo "==> Restaurando stack para estratégia padrão (BID_STRATEGY=redis)..."
  BID_STRATEGY=redis docker compose up -d \
    --scale "bid-service=${BID_REPLICAS}" \
    --scale "notification-service=${NOTIF_REPLICAS}" >/dev/null
  docker compose restart nginx >/dev/null
}
trap restore_default_strategy EXIT

# Garante escala base de notification-service antes da bateria
docker compose up -d --scale "bid-service=${BID_REPLICAS}" --scale "notification-service=${NOTIF_REPLICAS}" >/dev/null

switch_strategy() {
  local strategy="$1"
  echo ""
  echo "==================================================================="
  echo "==> Aplicando BID_STRATEGY=${strategy} (bid-service x${BID_REPLICAS}, notification-service x${NOTIF_REPLICAS})..."
  echo "==================================================================="
  BID_STRATEGY="${strategy}" docker compose up -d --no-deps --force-recreate \
    --scale "bid-service=${BID_REPLICAS}" bid-service

  echo "==> Aguardando healthchecks das réplicas do bid-service..."
  for _ in $(seq 1 30); do
    unhealthy="$(docker compose ps bid-service --format '{{.Health}}' | grep -v '^healthy$' || true)"
    if [ -z "$unhealthy" ]; then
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
}

# 1. E2 (Redis Lua)
switch_strategy "redis"
node tests/concurrency/verify-invariants.js --strategy redis

# 2. E1 (PostgreSQL FOR UPDATE)
switch_strategy "postgres"
node tests/concurrency/verify-invariants.js --strategy postgres

# 3. Naive (leitura e escrita separadas — apenas para demonstrar condição de corrida)
switch_strategy "naive"
node tests/concurrency/verify-invariants.js --strategy naive --expect-violations

# Gera tabela consolidada CSV + JSON para o artigo
node - <<'NODE'
const fs = require('node:fs');
const path = require('node:path');

const dir = path.join(process.cwd(), 'results', 'concurrency');
const strategies = ['redis', 'postgres', 'naive'];
const rows = [];
const csvLines = [
  'strategy,total_violations,inv_i,inv_ii,inv_iii,inv_iv,inv_v,inv_vi,wave1_same_value_accepted,burst_accepted,burst_p50_ms,burst_p95_ms,burst_p99_ms,bots_accepted,bots_extension_s',
];

for (const s of strategies) {
  const data = JSON.parse(fs.readFileSync(path.join(dir, `latest-${s}.json`), 'utf8'));
  const a = data.scenarios.burstConcorrente;
  const b = data.scenarios.botsContinuosTeto5Min;
  const sumInv = (k) => a.audit.countsByInvariant[k] + b.audit.countsByInvariant[k];

  const row = {
    strategy: s,
    total_violations: data.totalViolations,
    inv_i: sumInv('i'),
    inv_ii: sumInv('ii'),
    inv_iii: sumInv('iii'),
    inv_iv: sumInv('iv'),
    inv_v: sumInv('v'),
    inv_vi: sumInv('vi'),
    wave1_same_value_accepted: a.wave1AcceptedOnSameValue,
    burst_accepted: a.audit.persistedBidsCount,
    burst_p50_ms: a.latencyMs.p50,
    burst_p95_ms: a.latencyMs.p95,
    burst_p99_ms: a.latencyMs.p99,
    bots_accepted: b.acceptedCount,
    bots_extension_s: b.audit.extensionSeconds,
  };
  rows.push(row);
  csvLines.push(Object.values(row).join(','));
}

fs.writeFileSync(path.join(dir, 'summary.csv'), `${csvLines.join('\n')}\n`, 'utf8');
fs.writeFileSync(
  path.join(dir, 'summary.json'),
  `${JSON.stringify({ generatedAt: new Date().toISOString(), results: rows }, null, 2)}\n`,
  'utf8'
);
console.log('\n==> Resumo comparativo salvo em results/concurrency/summary.csv e summary.json');
console.table(rows);
NODE
