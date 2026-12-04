#!/usr/bin/env bash
# =============================================================================
# Orquestrador da Fase 7 — Execução Direta no Terminal (0 tokens de agente)
#
# Executa toda a bateria de experimentos da Seção 4 do AGENTS.md e Seção 2.8
# de overleaf/artigo.tex:
#   1. Testes funcionais (Jest) -> results/functional/jest-summary.txt
#   2. Corretude sob concorrência (redis, postgres, naive + bots 5min) -> results/concurrency/summary.csv
#   3. Matriz completa k6 (Opção A: 72 rodadas, 10s, sem CSV bruto) -> results/k6/k6_summary.csv
#   4. Injeção de falhas (docker kill + crash SIGKILL sob carga) -> results/fault/fault-summary.txt
#   5. Consolidação em results/hardware_and_summary.md (pronto para o agente ler)
#
# Uso:
#   ./scripts/run-fase7.sh
#   MATRIX_DURATION=10s ./scripts/run-fase7.sh
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

START_TS="$(date +%s)"
MATRIX_DURATION="${MATRIX_DURATION:-10s}"

mkdir -p results/functional results/concurrency results/k6 results/fault docs/screenshots

echo "==================================================================="
echo "==> FASE 7: Bateria Completa de Experimentos — LeiloesOnline"
echo "==> Início: $(date '+%Y-%m-%d %H:%M:%S')"
echo "==> Matriz k6: Opção A (72 rodadas, duração=${MATRIX_DURATION}, sem CSV bruto)"
echo "==================================================================="

# 0. Garante infraestrutura atualizada (incluindo postgres com max_connections=300)
echo ""
echo "==> [0/5] Garantindo stack saudável (postgres max_connections=300)..."
BID_STRATEGY=redis docker compose up -d --scale bid-service=3 --scale notification-service=2
for _ in $(seq 1 30); do
  if curl -fsS http://localhost:80/healthz >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

# Backup de k6_summary.csv anterior para não misturar pilotos antigos com a matriz da Fase 7
if [ -f results/k6/k6_summary.csv ]; then
  BACKUP_NAME="results/k6/k6_summary_backup_$(date '+%Y%m%d_%H%M%S').csv"
  mv results/k6/k6_summary.csv "$BACKUP_NAME"
  echo "  -> Backup do k6_summary.csv anterior salvo em: $BACKUP_NAME"
fi

# 1. Testes funcionais (Jest)
echo ""
echo "==> [1/5] Executando testes funcionais (Jest)..."
npm test 2>&1 | tee results/functional/jest-summary.txt

# 2. Corretude sob concorrência (E2 redis, E1 postgres, naive + bots 5min)
echo ""
echo "==> [2/5] Executando verificador de invariantes (redis, postgres, naive)..."
bash tests/concurrency/run-all-strategies.sh 2>&1 | tee results/concurrency/run-summary.txt

# 3. Matriz completa k6 (Opção A)
echo ""
echo "==> [3/5] Executando matriz k6 completa (72 rodadas x ${MATRIX_DURATION})..."
MATRIX_DURATION="${MATRIX_DURATION}" SAVE_RAW_CSV=false bash tests/k6/run-scenarios.sh --matrix

# 4. Injeção de falhas (Fault Injection)
echo ""
echo "==> [4/5] Executando teste de injeção de falhas (Fault Injection)..."
bash tests/fault/fault-injection.sh 2>&1 | tee results/fault/fault-summary.txt

# 5. Consolidação do relatório enxuto para o agente (results/hardware_and_summary.md)
echo ""
echo "==> [5/5] Gerando relatório consolidado em results/hardware_and_summary.md..."
node - <<'NODE'
const fs = require('node:fs');
const path = require('node:path');

const root = process.cwd();
const readText = (rel) => {
  const p = path.join(root, rel);
  return fs.existsSync(p) ? fs.readFileSync(p, 'utf8') : null;
};
const readJson = (rel) => {
  const txt = readText(rel);
  return txt ? JSON.parse(txt) : null;
};

const hw = readJson('results/k6/hardware-specs.json') || {};
const jestTxt = readText('results/functional/jest-summary.txt') || '';
const concSummary = readJson('results/concurrency/summary.json');
const k6Csv = readText('results/k6/k6_summary.csv') || '';
const faultTxt = readText('results/fault/fault-summary.txt') || '';

// Extrai linhas-chave do Jest
const jestLines = jestTxt
  .split('\n')
  .filter((l) => /^(Test Suites:|Tests:|Snapshots:|Time:|PASS|FAIL)/.test(l.trim()))
  .slice(-10);

// Agrega matriz k6 por (strategy, replicas, vus) -> média das repetições
const k6Rows = k6Csv
  .trim()
  .split('\n')
  .slice(1)
  .filter(Boolean)
  .map((line) => {
    const c = line.split(',');
    return {
      mode: c[1],
      strategy: c[2],
      vus: Number(c[3]),
      replicas: Number(c[4]),
      repetition: Number(c[5]),
      duration: c[6],
      bids_sent: Number(c[7]),
      bids_per_sec: Number(c[8]),
      bids_accepted: Number(c[9]),
      accepted_per_sec: Number(c[10]),
      error_rate: Number(c[14]),
      accept_p50: Number(c[15]),
      accept_p95: Number(c[16]),
      accept_p99: Number(c[17]),
      ws_sessions: Number(c[21]),
      ws_events: Number(c[22]),
      violations: Number(c[23]),
    };
  });

const groups = new Map();
for (const r of k6Rows) {
  const key = `${r.strategy}|${r.replicas}|${r.vus}`;
  if (!groups.has(key)) groups.set(key, []);
  groups.get(key).push(r);
}

const avg = (arr, fn) => {
  if (!arr.length) return 0;
  return arr.reduce((s, x) => s + fn(x), 0) / arr.length;
};

const k6AggRows = [...groups.entries()]
  .sort((a, b) => {
    const [sa, ra, va] = a[0].split('|');
    const [sb, rb, vb] = b[0].split('|');
    if (sa !== sb) return sa.localeCompare(sb);
    if (Number(ra) !== Number(rb)) return Number(ra) - Number(rb);
    return Number(va) - Number(vb);
  })
  .map(([key, items]) => {
    const [strategy, replicas, vus] = key.split('|');
    const totalViol = items.reduce((s, x) => s + x.violations, 0);
    return {
      strategy,
      replicas: Number(replicas),
      vus: Number(vus),
      reps: items.length,
      violations: totalViol,
      bidsPerSec: avg(items, (x) => x.bids_per_sec).toFixed(1),
      acceptedPerSec: avg(items, (x) => x.accepted_per_sec).toFixed(1),
      errorPct: (avg(items, (x) => x.error_rate) * 100).toFixed(2),
      p50: avg(items, (x) => x.accept_p50).toFixed(2),
      p95: avg(items, (x) => x.accept_p95).toFixed(2),
      p99: avg(items, (x) => x.accept_p99).toFixed(2),
    };
  });

// Tenta ler JSON mais recente de fault injection, se existir
let faultJson = null;
const faultDir = path.join(root, 'results/fault');
if (fs.existsSync(faultDir)) {
  const jsons = fs
    .readdirSync(faultDir)
    .filter((f) => f.endsWith('.json'))
    .sort();
  if (jsons.length > 0) {
    faultJson = readJson(path.join('results/fault', jsons[jsons.length - 1]));
  }
}

const md = [];
md.push('# Resumo Consolidado dos Experimentos — Fase 7 (LeiloesOnline)');
md.push('');
md.push(`Gerado em: \`${new Date().toISOString()}\``);
md.push('');
md.push('## 1. Especificações de Hardware e Ambiente');
md.push('');
md.push(`- **SO:** ${hw.os || 'N/A'}`);
md.push(`- **CPU:** ${hw.cpuModel || 'N/A'} (${hw.cpuCores || 'N/A'} núcleos)`);
md.push(`- **Memória RAM:** ${hw.ramGiB || 'N/A'} GiB`);
md.push(`- **Docker:** ${hw.dockerVersion || 'N/A'}`);
md.push('');
md.push('## 2. Testes Funcionais (Jest)');
md.push('');
md.push('```text');
md.push(jestLines.join('\n') || 'Sem saída capturada.');
md.push('```');
md.push('');
md.push('## 3. Corretude sob Concorrência (Invariantes i–vi)');
md.push('');
if (concSummary && Array.isArray(concSummary.results)) {
  md.push('| Estratégia | Violações Totais | (i) | (ii) | (iii) | (iv) | (v) | (vi) | Onda 1 (mesmo valor) | Aceitos (burst) | p50 (ms) | p95 (ms) | p99 (ms) | Bots aceitos | Extensão bots (s) |');
  md.push('|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|');
  for (const r of concSummary.results) {
    md.push(
      `| ${r.strategy} | ${r.total_violations} | ${r.inv_i} | ${r.inv_ii} | ${r.inv_iii} | ${r.inv_iv} | ${r.inv_v} | ${r.inv_vi} | ${r.wave1_same_value_accepted} | ${r.burst_accepted} | ${r.burst_p50_ms} | ${r.burst_p95_ms} | ${r.burst_p99_ms} | ${r.bots_accepted} | ${r.bots_extension_s} |`
    );
  }
} else {
  md.push('_Arquivo `results/concurrency/summary.json` não encontrado._');
}
md.push('');
md.push(`## 4. Carga e Escalabilidade (k6 — ${k6Rows.length} rodadas executadas)`);
md.push('');
if (k6AggRows.length > 0) {
  md.push('| Estratégia | Réplicas | VUs | Reps | Violações | Vazão Total (lances/s) | Aceitos/s | Taxa Erro (%) | Aceite p50 (ms) | Aceite p95 (ms) | Aceite p99 (ms) |');
  md.push('|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|');
  for (const r of k6AggRows) {
    md.push(
      `| ${r.strategy} | ${r.replicas} | ${r.vus} | ${r.reps} | ${r.violations} | ${r.bidsPerSec} | ${r.acceptedPerSec} | ${r.errorPct}% | ${r.p50} | ${r.p95} | ${r.p99} |`
    );
  }
} else {
  md.push('_Nenhum dado encontrado em `results/k6/k6_summary.csv`._');
}
md.push('');
md.push('## 5. Tolerância a Falhas (Fault Injection)');
md.push('');
if (faultJson) {
  md.push('```json');
  md.push(JSON.stringify(faultJson, null, 2));
  md.push('```');
} else {
  const tail = faultTxt.trim().split('\n').slice(-25).join('\n');
  md.push('```text');
  md.push(tail || 'Sem saída capturada.');
  md.push('```');
}
md.push('');

fs.writeFileSync(path.join(root, 'results/hardware_and_summary.md'), md.join('\n'), 'utf8');
console.log('==> Relatório salvo em results/hardware_and_summary.md');
NODE

END_TS="$(date +%s)"
ELAPSED="$((END_TS - START_TS))"
echo ""
echo "==================================================================="
echo "==> FASE 7 CONCLUÍDA COM SUCESSO em ${ELAPSED}s!"
echo "==> Relatório consolidado: results/hardware_and_summary.md"
echo "==> Próximo passo:"
echo "    1. Abra http://localhost/grafana/ (intervalo 'Last 30 minutes') e salve os prints em docs/screenshots/"
echo "    2. Execute ./scripts/seed.sh e tire print do cliente web em http://localhost"
echo "    3. Avise o agente para ler results/hardware_and_summary.md e atualizar o AGENTS.md"
echo "==================================================================="
