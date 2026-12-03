#!/usr/bin/env bash
# =============================================================================
# Script de Seed / Reset para Demonstração ao Vivo — LeiloesOnline
#
# Limpa o estado residual (PostgreSQL e Redis) e recria um conjunto padrão de
# leilões prontos para uso na apresentação, com durações configuráveis.
#
# Uso:
#   ./scripts/seed.sh
#   ./scripts/seed.sh --short 45 --medium 180 --long 300 --scheduled 240
#   SHORT_DURATION=60 ./scripts/seed.sh
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

# Carrega .env se existir (sem falhar caso não exista)
if [ -f ".env" ]; then
  set -a
  # shellcheck disable=SC1091
  source ".env"
  set +a
fi

POSTGRES_USER="${POSTGRES_USER:-leilao}"
POSTGRES_DB="${POSTGRES_DB:-leiloes}"
NGINX_PORT="${NGINX_PORT:-80}"
BASE_URL="${BASE_URL:-http://localhost:${NGINX_PORT}}"

SHORT_DURATION="${SHORT_DURATION:-90}"
MEDIUM_DURATION="${MEDIUM_DURATION:-180}"
LONG_DURATION="${LONG_DURATION:-300}"
SCHEDULED_DURATION="${SCHEDULED_DURATION:-240}"
ORGANIZER_NICK="${ORGANIZER_NICK:-organizador}"
RESET_USERS=0

usage() {
  cat <<EOF
Uso: ./scripts/seed.sh [opções]

Limpa lances e leilões residuais no PostgreSQL e Redis e cria leilões padrão
de demonstração via API (preservando usuários já logados por padrão).

Opções:
  --url URL            URL base do NGINX (padrão: ${BASE_URL})
  --short SEGUNDOS     Duração do leilão rápido / soft-close (padrão: ${SHORT_DURATION}s)
  --medium SEGUNDOS    Duração do leilão principal (padrão: ${MEDIUM_DURATION}s)
  --long SEGUNDOS      Duração do leilão longo (padrão: ${LONG_DURATION}s)
  --scheduled SEGUNDOS Duração do leilão agendado (padrão: ${SCHEDULED_DURATION}s)
  --reset-users        Também limpa a tabela usuarios (invalida sessões antigas)
  -h, --help           Exibe esta ajuda
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --url)
      BASE_URL="$2"
      shift 2
      ;;
    --short)
      SHORT_DURATION="$2"
      shift 2
      ;;
    --medium)
      MEDIUM_DURATION="$2"
      shift 2
      ;;
    --long)
      LONG_DURATION="$2"
      shift 2
      ;;
    --scheduled)
      SCHEDULED_DURATION="$2"
      shift 2
      ;;
    --reset-users)
      RESET_USERS=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Erro: opção desconhecida '$1'" >&2
      usage >&2
      exit 1
      ;;
  esac
done

echo "==> Verificando saúde do NGINX em ${BASE_URL}/healthz..."
if ! curl -fsS "${BASE_URL}/healthz" >/dev/null 2>&1; then
  echo "Erro: o sistema não respondeu em ${BASE_URL}/healthz." >&2
  echo "Suba a stack antes de executar o seed:" >&2
  echo "  docker compose up -d --build --scale bid-service=3 --scale notification-service=2" >&2
  exit 1
fi

if [ "${RESET_USERS}" -eq 1 ]; then
  echo "==> Limpando estado residual no PostgreSQL (lances, leiloes e usuarios sem reutilizar IDs antigos)..."
  TRUNCATE_SQL="TRUNCATE TABLE lances, leiloes RESTART IDENTITY CASCADE; DELETE FROM usuarios;"
else
  echo "==> Limpando estado residual no PostgreSQL (lances, leiloes; usuarios preservados)..."
  TRUNCATE_SQL="TRUNCATE TABLE lances, leiloes RESTART IDENTITY CASCADE;"
fi
docker compose exec -T postgres psql \
  -U "${POSTGRES_USER}" \
  -d "${POSTGRES_DB}" \
  -v ON_ERROR_STOP=1 \
  -c "${TRUNCATE_SQL}" >/dev/null

echo "==> Limpando estado residual no Redis (FLUSHDB)..."
docker compose exec -T redis redis-cli FLUSHDB >/dev/null

echo "==> Autenticando organizador ('${ORGANIZER_NICK}') para criar os leilões..."
LOGIN_JSON="$(curl -fsS -X POST "${BASE_URL}/api/auth/login" \
  -H "Content-Type: application/json" \
  -d "{\"apelido\":\"${ORGANIZER_NICK}\"}")"

extract_json_field() {
  local json="$1"
  local expr="$2"
  if command -v node >/dev/null 2>&1; then
    node -e "const d = JSON.parse(process.argv[1]); console.log(${expr});" "$json"
  else
    python3 -c "import json, sys; d = json.loads(sys.argv[1]); print(${expr})" "$json"
  fi
}

TOKEN="$(extract_json_field "$LOGIN_JSON" "d.token")"
if [ -z "$TOKEN" ] || [ "$TOKEN" = "undefined" ]; then
  echo "Erro: não foi possível obter token JWT no auth-service." >&2
  echo "Resposta: $LOGIN_JSON" >&2
  exit 1
fi

create_auction() {
  local descricao="$1"
  local preco_inicial="$2"
  local incremento_minimo="$3"
  local duracao_segundos="$4"
  local abrir_imediatamente="$5"

  local payload
  payload=$(cat <<JSON
{
  "descricao": "${descricao}",
  "preco_inicial": ${preco_inicial},
  "incremento_minimo": ${incremento_minimo},
  "duracao_segundos": ${duracao_segundos},
  "abrir_imediatamente": ${abrir_imediatamente}
}
JSON
)

  local resp
  resp="$(curl -fsS -X POST "${BASE_URL}/api/leiloes" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer ${TOKEN}" \
    -d "$payload")"

  local id status
  id="$(extract_json_field "$resp" "d.leilao.id")"
  status="$(extract_json_field "$resp" "d.leilao.status")"
  printf "  [OK] Leilão #%-2s | %-9s | %4ss | R$ %8s (+R$ %5s) | %s\n" \
    "$id" "$status" "$duracao_segundos" "$preco_inicial" "$incremento_minimo" "$descricao"
}

echo "==> Criando leilões de demonstração..."
create_auction "PlayStation 5 Edição Digital + 2 Controles" "2500.00" "50.00" "${SHORT_DURATION}" "true"
create_auction "Notebook Gamer RTX 4060 16GB RAM" "4000.00" "100.00" "${MEDIUM_DURATION}" "true"
create_auction "Camisa Autografada Seleção Brasileira (Colecionador)" "500.00" "25.00" "${LONG_DURATION}" "true"
create_auction "Fone Sony WH-1000XM5 Lacrado (Abrir ao Vivo)" "1200.00" "50.00" "${SCHEDULED_DURATION}" "false"

echo ""
echo "Seed concluído com sucesso!"
echo "Acesse o cliente web em: ${BASE_URL}"
