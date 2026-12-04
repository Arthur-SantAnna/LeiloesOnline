#!/usr/bin/env bash
# =============================================================================
# Executor Parametrizado dos Cenários de Carga e Escalabilidade (k6)
# (Seção 4.3 do AGENTS.md e Seção 2.8 de overleaf/artigo.tex)
#
# Suporta execução via binário local `k6` OU via contêiner `grafana/k6:0.54.0`
# conectado diretamente à rede interna do Docker Compose.
#
# Após cada rodada, aguarda a drenagem da persistência assíncrona e executa o
# verificador de invariantes (i) a (vi) sobre todos os leilões criados, salvando
# os resultados brutos (JSON + CSV) e especificações do hardware em results/k6/.
#
# Modos de uso:
#   ./tests/k6/run-scenarios.sh --pilot
#     -> Execução piloto rápida (VUs=50, réplicas=2, estratégias E2 e E1, 15s)
#
#   ./tests/k6/run-scenarios.sh --single --strategy redis --vus 100 --replicas 2 --duration 30s
#     -> Execução de um único ponto experimental customizado
#
#   ./tests/k6/run-scenarios.sh --matrix
#     -> Matriz fatorial completa do artigo:
#        VUs in {50, 100, 250, 500} x Réplicas in {1, 2, 4} x Estratégias in {postgres, redis} x 3 repetições
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

MODE="pilot"
SINGLE_STRATEGY="redis"
SINGLE_VUS="50"
SINGLE_REPLICAS="2"
SINGLE_REP="1"
DURATION="${DURATION:-15s}"
AUCTION_COUNT="${AUCTION_COUNT:-4}"
K6_DOCKER_IMAGE="${K6_DOCKER_IMAGE:-grafana/k6:0.54.0}"
SAVE_RAW_CSV="${SAVE_RAW_CSV:-}"
VUS_LIST="${VUS_LIST:-50 100 250 500}"
REPLICAS_LIST="${REPLICAS_LIST:-1 2 4}"
REPS_LIST="${REPS_LIST:-1 2 3}"

while [ $# -gt 0 ]; do
  case "$1" in
    --pilot)
      MODE="pilot"
      shift
      ;;
    --matrix)
      MODE="matrix"
      DURATION="${MATRIX_DURATION:-10s}"
      shift
      ;;
    --single)
      MODE="single"
      shift
      ;;
    --no-raw-csv)
      SAVE_RAW_CSV="false"
      shift
      ;;
    --raw-csv)
      SAVE_RAW_CSV="true"
      shift
      ;;
    --strategy)
      SINGLE_STRATEGY="$2"
      shift 2
      ;;
    --vus)
      SINGLE_VUS="$2"
      shift 2
      ;;
    --replicas)
      SINGLE_REPLICAS="$2"
      shift 2
      ;;
    --rep)
      SINGLE_REP="$2"
      shift 2
      ;;
    --duration)
      DURATION="$2"
      shift 2
      ;;
    *)
      echo "Opção desconhecida: $1" >&2
      exit 1
      ;;
  esac
done

# Por padrão, desabilita CSV bruto por amostra no modo --matrix (economiza disco e I/O)
if [ -z "$SAVE_RAW_CSV" ]; then
  if [ "$MODE" = "matrix" ]; then
    SAVE_RAW_CSV="false"
  else
    SAVE_RAW_CSV="true"
  fi
fi

RESULTS_DIR="$PROJECT_ROOT/results/k6"
RAW_DIR="$RESULTS_DIR/raw"
mkdir -p "$RAW_DIR"

# Registra especificações de hardware do host conforme exigido pelo artigo
record_hardware_specs() {
  local hw_file="$RESULTS_DIR/hardware-specs.json"
  local os_info cpu_model cpu_cores ram_bytes docker_ver
  os_info="$(uname -srm)"
  if command -v sysctl >/dev/null 2>&1; then
    cpu_model="$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -p)"
    cpu_cores="$(sysctl -n hw.ncpu 2>/dev/null || echo 1)"
    ram_bytes="$(sysctl -n hw.memsize 2>/dev/null || echo 0)"
  else
    cpu_model="$(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2 | xargs || uname -p)"
    cpu_cores="$(nproc 2>/dev/null || echo 1)"
    ram_bytes="$(awk '/MemTotal/ {print $2 * 1024}' /proc/meminfo 2>/dev/null || echo 0)"
  fi
  docker_ver="$(docker --version 2>/dev/null || echo 'unknown')"

  node -e '
    const fs = require("node:fs");
    const specs = {
      recordedAt: new Date().toISOString(),
      os: process.argv[1],
      cpuModel: process.argv[2],
      cpuCores: Number(process.argv[3]),
      ramGiB: Number((Number(process.argv[4]) / (1024 ** 3)).toFixed(2)),
      dockerVersion: process.argv[5],
    };
    fs.writeFileSync(process.argv[6], JSON.stringify(specs, null, 2) + "\n");
  ' "$os_info" "$cpu_model" "$cpu_cores" "$ram_bytes" "$docker_ver" "$hw_file"
}

restore_default_stack() {
  echo ""
  echo "==> Restaurando stack padrão (BID_STRATEGY=redis, bid-service=3, notification-service=2)..."
  BID_STRATEGY=redis docker compose up -d \
    --scale bid-service=3 \
    --scale notification-service=2 >/dev/null
  docker compose restart nginx >/dev/null
}
trap restore_default_stack EXIT

configure_stack() {
  local strategy="$1"
  local replicas="$2"

  echo ""
  echo "==================================================================="
  echo "==> Configurando ambiente: BID_STRATEGY=${strategy} | Réplicas=${replicas}"
  echo "==================================================================="
  BID_STRATEGY="${strategy}" docker compose up -d --no-deps --force-recreate \
    --scale "bid-service=${replicas}" \
    --scale "notification-service=${replicas}" \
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
}

detect_compose_network() {
  local nginx_cid
  nginx_cid="$(docker compose ps -q nginx | head -n1)"
  docker inspect "$nginx_cid" --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}'
}

CSV_FILE="$RESULTS_DIR/k6_summary.csv"
if [ ! -f "$CSV_FILE" ]; then
  echo "timestamp,mode,strategy,vus,replicas,repetition,duration,bids_sent,bids_per_sec,bids_accepted,accepted_per_sec,bids_rejected_business,bids_rate_limited,unexpected_errors,error_rate,accept_p50_ms,accept_p95_ms,accept_p99_ms,proc_p50_ms,proc_p95_ms,proc_p99_ms,ws_sessions,ws_events_received,invariant_violations" > "$CSV_FILE"
fi

run_one_scenario() {
  local strategy="$1"
  local vus="$2"
  local replicas="$3"
  local rep="$4"
  local dur="$5"

  local tag="${strategy}_vu${vus}_rep${replicas}_r${rep}"
  local rel_summary="results/k6/raw/summary_${tag}.json"
  local rel_raw_csv="results/k6/raw/metrics_${tag}.csv"

  echo ""
  echo "---> Executando k6 [${tag}] (duração=${dur}, raw_csv=${SAVE_RAW_CSV})..."

  local k6_out_args=()
  if [ "$SAVE_RAW_CSV" = "true" ]; then
    k6_out_args=(--out "csv=${rel_raw_csv}")
  fi

  local k6_status=0
  if command -v k6 >/dev/null 2>&1; then
    set +e
    k6 run \
      ${k6_out_args[@]+"${k6_out_args[@]}"} \
      -e BASE_URL="http://localhost:80" \
      -e TOTAL_VUS="${vus}" \
      -e DURATION="${dur}" \
      -e AUCTION_COUNT="${AUCTION_COUNT}" \
      -e STRATEGY="${strategy}" \
      -e REPLICAS="${replicas}" \
      -e REP="${rep}" \
      -e SUMMARY_PATH="${rel_summary}" \
      tests/k6/auction-load.js
    k6_status=$?
    set -e
  else
    local net_name
    net_name="$(detect_compose_network)"
    set +e
    docker run --rm -i \
      --user "$(id -u):$(id -g)" \
      --network "${net_name}" \
      -v "$PROJECT_ROOT:/work" \
      -w /work \
      "${K6_DOCKER_IMAGE}" run \
      ${k6_out_args[@]+"${k6_out_args[@]}"} \
      -e BASE_URL="http://nginx:80" \
      -e TOTAL_VUS="${vus}" \
      -e DURATION="${dur}" \
      -e AUCTION_COUNT="${AUCTION_COUNT}" \
      -e STRATEGY="${strategy}" \
      -e REPLICAS="${replicas}" \
      -e REP="${rep}" \
      -e SUMMARY_PATH="${rel_summary}" \
      tests/k6/auction-load.js
    k6_status=$?
    set -e
  fi

  if [ "$k6_status" -eq 99 ]; then
    echo "  [AVISO] k6 [${tag}] atingiu threshold (exit 99); registrando métricas e prosseguindo com verificação de invariantes..."
  elif [ "$k6_status" -ne 0 ]; then
    echo "  [ERRO] k6 [${tag}] falhou com código ${k6_status}." >&2
    exit "$k6_status"
  fi

  # Aguarda o persistence-worker drenar mensagens pendentes do RabbitMQ em E2
  sleep 2

  # Verifica invariantes (i) a (vi) em todos os leilões disputados neste cenário!
  node - "$rel_summary" "$CSV_FILE" "$MODE" <<'NODE'
const fs = require('node:fs');
const { verifyAuctionInvariants } = require('./tests/concurrency/invariantChecker');

const [summaryPath, csvPath, modeName] = process.argv.slice(2);
const summary = JSON.parse(fs.readFileSync(summaryPath, 'utf8'));
const auctionIds = summary.auctionIds || [];

const audits = auctionIds.map((id) => verifyAuctionInvariants(Number(id)));
const totalViolations = audits.reduce((acc, a) => acc + a.totalViolations, 0);

summary.invariantVerification = {
  checkedAuctions: audits.length,
  totalViolations,
  passed: totalViolations === 0,
  audits,
};
fs.writeFileSync(summaryPath, JSON.stringify(summary, null, 2) + '\n', 'utf8');

const p = summary.parameters;
const m = summary.metrics;
const csvRow = [
  summary.generatedAt,
  modeName,
  p.strategy,
  p.totalVus,
  p.replicas,
  p.repetition,
  p.duration,
  m.bidsSent,
  m.bidsThroughputPerSec,
  m.bidsAccepted,
  m.bidsAcceptedPerSec,
  m.bidsRejectedBusiness,
  m.bidsRateLimited,
  m.unexpectedHttpErrors,
  m.unexpectedErrorRate,
  m.acceptanceLatencyMs.p50,
  m.acceptanceLatencyMs.p95,
  m.acceptanceLatencyMs.p99,
  m.processingLatencyMs.p50,
  m.processingLatencyMs.p95,
  m.processingLatencyMs.p99,
  m.wsSessions,
  m.wsEventsReceived,
  totalViolations,
].join(',');

fs.appendFileSync(csvPath, csvRow + '\n', 'utf8');

console.log(
  `  [Verificador pós-k6] Leilões=${audits.length} | Aceitos=${m.bidsAccepted} (${m.bidsAcceptedPerSec}/s) | p50=${m.acceptanceLatencyMs.p50}ms p95=${m.acceptanceLatencyMs.p95}ms p99=${m.acceptanceLatencyMs.p99}ms | Violações de Invariantes = ${totalViolations}`
);

if (totalViolations > 0) {
  console.error('FALHA: violações de invariantes detectadas após teste de carga k6!');
  process.exit(1);
}
NODE
}

record_hardware_specs

if [ "$MODE" = "pilot" ]; then
  echo "==> Modo PILOTO selecionado (validação E2 redis e E1 postgres com 50 VUs, 2 réplicas)"
  for strat in redis postgres; do
    configure_stack "$strat" 2
    run_one_scenario "$strat" 50 2 1 "$DURATION"
  done
elif [ "$MODE" = "single" ]; then
  configure_stack "$SINGLE_STRATEGY" "$SINGLE_REPLICAS"
  run_one_scenario "$SINGLE_STRATEGY" "$SINGLE_VUS" "$SINGLE_REPLICAS" "$SINGLE_REP" "$DURATION"
elif [ "$MODE" = "matrix" ]; then
  echo "==> Modo MATRIZ COMPLETA (VUs: ${VUS_LIST} x Réplicas: ${REPLICAS_LIST} x E1/E2 x Reps: ${REPS_LIST} | duração=${DURATION})"
  for strat in redis postgres; do
    for reps in ${REPLICAS_LIST}; do
      configure_stack "$strat" "$reps"
      for vus in ${VUS_LIST}; do
        for r in ${REPS_LIST}; do
          run_one_scenario "$strat" "$vus" "$reps" "$r" "$DURATION"
        done
      done
    done
  done
fi

echo ""
echo "==> Execução k6 concluída com sucesso! Resultados em: results/k6/"
