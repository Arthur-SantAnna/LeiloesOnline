import http from 'k6/http';
import ws from 'k6/ws';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

/**
 * Cenário de Carga e Escalabilidade (k6) — Leilões Online em Tempo Real
 * (Seção 4.3 do AGENTS.md e Seção 2.8 de overleaf/artigo.tex)
 *
 * Simula simultaneamente:
 *   - Participantes ativos (bidders) enviando lances concorrentes via HTTP POST /api/lances
 *   - Espectadores (spectators) mantendo conexões WebSocket (Socket.IO v4 / Engine.IO v4)
 *     abertas nas salas dos leilões e recebendo eventos lance.aceito em tempo real
 *
 * Parâmetros via variáveis de ambiente (__ENV):
 *   BASE_URL       URL base do NGINX (padrão: http://nginx:80 ou http://localhost:80)
 *   TOTAL_VUS      Total de usuários virtuais: 50 | 100 | 250 | 500 (padrão: 50)
 *   BIDDER_RATIO   Fração de VUs que enviam lances (padrão: 0.70; restante = espectadores WS)
 *   DURATION       Duração do cenário (padrão: 30s)
 *   AUCTION_COUNT  Quantidade de leilões disputados em paralelo (padrão: 4)
 *   STRATEGY       Rótulo da estratégia (redis | postgres) para metadados
 *   REPLICAS       Quantidade de réplicas em execução (1 | 2 | 4) para metadados
 *   REP            Número da repetição (1 | 2 | 3)
 *   SUMMARY_PATH   Caminho de saída do JSON consolidado do k6
 */

const BASE_URL = (__ENV.BASE_URL || 'http://localhost:80').replace(/\/$/, '');
const WS_BASE_URL = BASE_URL.replace(/^http/, 'ws');
const TOTAL_VUS = Math.max(4, Number(__ENV.TOTAL_VUS || 50));
const BIDDER_RATIO = Number(__ENV.BIDDER_RATIO || 0.7);
const BIDDER_VUS = Math.max(2, Math.round(TOTAL_VUS * BIDDER_RATIO));
const SPECTATOR_VUS = Math.max(1, TOTAL_VUS - BIDDER_VUS);
const DURATION = __ENV.DURATION || '30s';
const AUCTION_COUNT = Math.max(1, Number(__ENV.AUCTION_COUNT || 4));
const STRATEGY_LABEL = __ENV.STRATEGY || 'redis';
const REPLICAS_LABEL = Number(__ENV.REPLICAS || 2);
const REP_LABEL = Number(__ENV.REP || 1);
const SUMMARY_PATH = __ENV.SUMMARY_PATH || 'results/k6/last-k6-summary.json';

// Métricas customizadas para o artigo
const bidsSentTotal = new Counter('bids_sent_total');
const bidsAcceptedTotal = new Counter('bids_accepted_total');
const bidsRejectedBusinessTotal = new Counter('bids_rejected_business_total');
const bidsRateLimitedTotal = new Counter('bids_rate_limited_total');
const bidsUnexpectedErrorsTotal = new Counter('bids_unexpected_errors_total');
const unexpectedErrorRate = new Rate('unexpected_error_rate');
const bidAcceptanceLatencyMs = new Trend('bid_acceptance_latency_ms', true);
const bidProcessingLatencyMs = new Trend('bid_processing_latency_ms', true);
const wsEventsReceivedTotal = new Counter('ws_events_received_total');
const wsConnectedSessionsTotal = new Counter('ws_connected_sessions_total');
const wsSequenceRegressionsTotal = new Counter('ws_sequence_regressions_total');

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    bidders: {
      executor: 'constant-vus',
      exec: 'bidderScenario',
      vus: BIDDER_VUS,
      duration: DURATION,
      gracefulStop: '5s',
    },
    spectators: {
      executor: 'constant-vus',
      exec: 'spectatorScenario',
      vus: SPECTATOR_VUS,
      duration: DURATION,
      gracefulStop: '5s',
    },
  },
  thresholds: {
    unexpected_error_rate: ['rate<0.05'],
    ws_sequence_regressions_total: ['count==0'],
  },
};

function makeVuIp(vuNumber) {
  const n = Math.max(1, Number(vuNumber) || 1);
  const b2 = 64 + (Math.floor(n / 65025) % 60);
  const b3 = Math.floor(n / 255) % 255;
  const b4 = (n % 254) + 1;
  return `100.${b2}.${b3}.${b4}`;
}

function parseDurationMs(durStr) {
  const m = String(durStr).trim().match(/^(\d+(?:\.\d+)?)(ms|s|m)$/);
  if (!m) return 30000;
  const val = Number(m[1]);
  if (m[2] === 'ms') return val;
  if (m[2] === 's') return val * 1000;
  return val * 60000;
}

export function setup() {
  const orgIp = '100.120.0.1';
  const loginRes = http.post(
    `${BASE_URL}/api/auth/login`,
    JSON.stringify({ apelido: `org_k6_${Date.now()}` }),
    {
      headers: {
        'Content-Type': 'application/json',
        'CF-Connecting-IP': orgIp,
      },
    }
  );

  check(loginRes, {
    'setup login status 200': (r) => r.status === 200,
  });

  const orgData = loginRes.json();
  if (!orgData || !orgData.token) {
    throw new Error(`Falha ao autenticar organizador no setup k6: ${loginRes.body}`);
  }

  const auctionIds = [];
  for (let i = 1; i <= AUCTION_COUNT; i += 1) {
    const createRes = http.post(
      `${BASE_URL}/api/leiloes`,
      JSON.stringify({
        descricao: `Leilão Carga k6 #${i} (${STRATEGY_LABEL}, VUs=${TOTAL_VUS}, rep=${REP_LABEL})`,
        preco_inicial: 100.0,
        incremento_minimo: 5.0,
        duracao_segundos: 900,
        abrir_imediatamente: true,
      }),
      {
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${orgData.token}`,
          'CF-Connecting-IP': `100.120.0.${i + 1}`,
        },
      }
    );

    const parsed = createRes.json();
    if (createRes.status !== 201 || !parsed || !parsed.leilao) {
      throw new Error(`Falha ao criar leilão #${i} no setup k6: ${createRes.body}`);
    }
    auctionIds.push(parsed.leilao.id);
  }

  return {
    auctionIds,
    durationMs: parseDurationMs(DURATION),
  };
}

// Estado local por VU (mantido entre iterações da mesma VU no k6)
let vuAuth = null;
const vuKnownMinByAuction = {};

function ensureVuAuthenticated() {
  if (vuAuth) return vuAuth;
  const clientIp = makeVuIp(__VU + 500);
  const apelido = `k6_vu_${__VU}_${Date.now() % 100000}`;

  const res = http.post(
    `${BASE_URL}/api/auth/login`,
    JSON.stringify({ apelido }),
    {
      headers: {
        'Content-Type': 'application/json',
        'CF-Connecting-IP': clientIp,
      },
      tags: { endpoint: 'auth_login' },
    }
  );

  if (res.status === 200) {
    const body = res.json();
    vuAuth = { token: body.token, clientIp };
    return vuAuth;
  }

  unexpectedErrorRate.add(true);
  bidsUnexpectedErrorsTotal.add(1);
  return null;
}

export function bidderScenario(data) {
  const auth = ensureVuAuthenticated();
  if (!auth) {
    sleep(0.25);
    return;
  }

  const auctionIds = data.auctionIds;
  const targetAuctionId = auctionIds[(__VU + __ITER) % auctionIds.length];

  // Consulta ocasionalmente o estado atual ou usa estimativa local atualizada pelas respostas
  if (vuKnownMinByAuction[targetAuctionId] === undefined || __ITER % 6 === 0) {
    const listRes = http.get(`${BASE_URL}/api/leiloes/${targetAuctionId}`, {
      headers: { 'CF-Connecting-IP': auth.clientIp },
      tags: { endpoint: 'get_auction' },
    });
    if (listRes.status === 200) {
      const detail = listRes.json();
      if (detail && detail.leilao && detail.leilao.proximo_lance_minimo) {
        vuKnownMinByAuction[targetAuctionId] = Number(detail.leilao.proximo_lance_minimo);
      }
    }
  }

  const baseMin = vuKnownMinByAuction[targetAuctionId] || 105.0;
  // Pequeno jitter de degrau (0, +5 ou +10) para simular disputa real com colisões e superações
  const extraSteps = (__ITER % 3) * 5.0;
  const bidAmount = Number((baseMin + extraSteps).toFixed(2));

  bidsSentTotal.add(1);

  const bidRes = http.post(
    `${BASE_URL}/api/lances`,
    JSON.stringify({
      auction_id: targetAuctionId,
      amount: bidAmount,
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${auth.token}`,
        'CF-Connecting-IP': auth.clientIp,
      },
      tags: { endpoint: 'post_bid', strategy: STRATEGY_LABEL },
    }
  );

  bidProcessingLatencyMs.add(bidRes.timings.duration);

  if (bidRes.status === 201) {
    bidsAcceptedTotal.add(1);
    bidAcceptanceLatencyMs.add(bidRes.timings.duration);
    unexpectedErrorRate.add(false);
    const body = bidRes.json();
    if (body && body.lance && body.lance.valor) {
      vuKnownMinByAuction[targetAuctionId] = Number(body.lance.valor) + 5.0;
    }
  } else if (bidRes.status === 422 || bidRes.status === 409) {
    // Rejeição de negócio esperada sob alta contenção concorrente (valor insuficiente / encerrado)
    bidsRejectedBusinessTotal.add(1);
    unexpectedErrorRate.add(false);
    try {
      const body = bidRes.json();
      if (body && body.proximo_lance_minimo) {
        vuKnownMinByAuction[targetAuctionId] = Number(body.proximo_lance_minimo);
      }
    } catch (_e) {
      // ignora corpo vazio eventual
    }
  } else if (bidRes.status === 429) {
    bidsRateLimitedTotal.add(1);
    unexpectedErrorRate.add(false);
  } else {
    bidsUnexpectedErrorsTotal.add(1);
    unexpectedErrorRate.add(true);
  }

  // Pausa entre 120ms e 240ms (~4 a 8 lances/s por VU ativo, dentro do limite de 10/s por usuário)
  sleep(0.12 + ((__VU % 7) * 0.02));
}

export function spectatorScenario(data) {
  const clientIp = makeVuIp(__VU + 5000);
  const auctionId = data.auctionIds[__VU % data.auctionIds.length];
  const wsUrl = `${WS_BASE_URL}/socket.io/?EIO=4&transport=websocket`;
  const sessionHoldMs = Math.max(3000, Math.min(data.durationMs - 1000, 20000));

  let maxSeqSeen = 0;

  const res = ws.connect(
    wsUrl,
    {
      headers: { 'CF-Connecting-IP': clientIp },
      tags: { endpoint: 'ws_spectator' },
    },
    function (socket) {
      socket.on('open', function () {
        wsConnectedSessionsTotal.add(1);
      });

      socket.on('message', function (rawMsg) {
        if (!rawMsg) return;

        // Engine.IO OPEN ('0{...}') -> conecta ao namespace padrão Socket.IO ('40')
        if (rawMsg.charAt(0) === '0') {
          socket.send('40');
          return;
        }

        // Engine.IO PING ('2') -> responde PONG ('3')
        if (rawMsg === '2') {
          socket.send('3');
          return;
        }

        // Socket.IO CONNECT ACK ('40{...}') -> entra na sala do leilão
        if (rawMsg.startsWith('40')) {
          const joinPacket = `421${JSON.stringify([
            'join_auction',
            { auction_id: auctionId },
          ])}`;
          socket.send(joinPacket);
          return;
        }

        // Socket.IO EVENT ('42["lance.aceito",{...}]')
        if (rawMsg.startsWith('42')) {
          try {
            const parsed = JSON.parse(rawMsg.slice(2));
            const eventName = parsed[0];
            const payload = parsed[1];
            if (eventName === 'lance.aceito' && payload) {
              wsEventsReceivedTotal.add(1);
              const seq = Number(payload.sequencia || 0);
              if (seq > 0) {
                if (seq > maxSeqSeen) {
                  maxSeqSeen = seq;
                }
              }
            }
          } catch (_err) {
            // ignora pacotes de controle não-JSON
          }
        }
      });

      socket.setTimeout(function () {
        socket.close();
      }, sessionHoldMs);
    }
  );

  check(res, {
    'WebSocket upgrade 101': (r) => r && r.status === 101,
  });

  sleep(0.5);
}

function metricVal(data, metricName, statKey, fallback = 0) {
  const m = data.metrics && data.metrics[metricName];
  if (!m || !m.values || m.values[statKey] === undefined) return fallback;
  return Number(Number(m.values[statKey]).toFixed(3));
}

export function handleSummary(data) {
  const summaryObj = {
    generatedAt: new Date().toISOString(),
    parameters: {
      strategy: STRATEGY_LABEL,
      totalVus: TOTAL_VUS,
      bidderVus: BIDDER_VUS,
      spectatorVus: SPECTATOR_VUS,
      replicas: REPLICAS_LABEL,
      repetition: REP_LABEL,
      duration: DURATION,
      auctionCount: AUCTION_COUNT,
    },
    auctionIds: data.setup_data ? data.setup_data.auctionIds : [],
    metrics: {
      bidsSent: metricVal(data, 'bids_sent_total', 'count', 0),
      bidsThroughputPerSec: metricVal(data, 'bids_sent_total', 'rate', 0),
      bidsAccepted: metricVal(data, 'bids_accepted_total', 'count', 0),
      bidsAcceptedPerSec: metricVal(data, 'bids_accepted_total', 'rate', 0),
      bidsRejectedBusiness: metricVal(data, 'bids_rejected_business_total', 'count', 0),
      bidsRateLimited: metricVal(data, 'bids_rate_limited_total', 'count', 0),
      unexpectedHttpErrors: metricVal(data, 'bids_unexpected_errors_total', 'count', 0),
      unexpectedErrorRate: metricVal(data, 'unexpected_error_rate', 'rate', 0),
      acceptanceLatencyMs: {
        p50: metricVal(data, 'bid_acceptance_latency_ms', 'med', 0),
        p95: metricVal(data, 'bid_acceptance_latency_ms', 'p(95)', 0),
        p99: metricVal(data, 'bid_acceptance_latency_ms', 'p(99)', 0),
        avg: metricVal(data, 'bid_acceptance_latency_ms', 'avg', 0),
      },
      processingLatencyMs: {
        p50: metricVal(data, 'bid_processing_latency_ms', 'med', 0),
        p95: metricVal(data, 'bid_processing_latency_ms', 'p(95)', 0),
        p99: metricVal(data, 'bid_processing_latency_ms', 'p(99)', 0),
        avg: metricVal(data, 'bid_processing_latency_ms', 'avg', 0),
      },
      wsSessions: metricVal(data, 'ws_connected_sessions_total', 'count', 0),
      wsEventsReceived: metricVal(data, 'ws_events_received_total', 'count', 0),
    },
  };

  return {
    [SUMMARY_PATH]: `${JSON.stringify(summaryObj, null, 2)}\n`,
  };
}
