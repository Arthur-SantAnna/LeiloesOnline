#!/usr/bin/env node
'use strict';

/**
 * Teste Automatizado de Corretude sob Concorrência e Anti-Sniping
 * (Seção 4.2 do AGENTS.md e Seção 2.8 de overleaf/artigo.tex)
 *
 * Executa dois cenários complementares contra a stack ativa:
 *  - Cenário A (burst_concorrente): 300 lances simultâneos contra um único leilão
 *    em três ondas (valores idênticos concorrentes, valores sobrepostos e rajada
 *    de sniping nos segundos finais), validando as invariantes (i) a (vi) e a
 *    ordem observada por espectadores WebSocket.
 *  - Cenário B (bots_continuos_teto_5min): bots automatizados cobrindo continuamente
 *    o lance um do outro, comprovando que as prorrogações soft-close param exatamente
 *    em fim_original + 5 minutos e que o leilão encerra no limite previsto.
 *
 * Opções:
 *   --strategy <nome>       Rótulo da estratégia em teste (redis | postgres | naive)
 *   --expect-violations     Espera violações > 0 (usado para BID_STRATEGY=naive)
 *   --real-5min             Aguarda 5 minutos reais no Cenário B em vez de posicionar
 *                           fim_original próximo ao teto de 300s
 *   --output <arquivo.json> Caminho customizado para salvar o relatório JSON
 */

const fs = require('node:fs');
const path = require('node:path');
const {
  PROJECT_ROOT,
  apiRequest,
  loginUser,
  createTestAuction,
  pgQueryJson,
  setAuctionCapWindow,
  connectSocket,
  waitForCondition,
  sleep,
  makeClientIp,
} = require('../functional/helpers');
const { verifyAuctionInvariants } = require('./invariantChecker');

function parseArgs(argv) {
  const opts = {
    strategyLabel: process.env.BID_STRATEGY || 'auto',
    expectViolations: false,
    real5Min: false,
    outputPath: null,
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--strategy' && argv[i + 1]) {
      opts.strategyLabel = argv[i + 1];
      i += 1;
    } else if (arg === '--expect-violations') {
      opts.expectViolations = true;
    } else if (arg === '--real-5min') {
      opts.real5Min = true;
    } else if (arg === '--output' && argv[i + 1]) {
      opts.outputPath = argv[i + 1];
      i += 1;
    }
  }
  return opts;
}

function computePercentiles(samples) {
  if (!samples.length) {
    return { p50: 0, p95: 0, p99: 0, mean: 0 };
  }
  const sorted = [...samples].sort((a, b) => a - b);
  const pick = (q) => sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))];
  const sum = sorted.reduce((acc, v) => acc + v, 0);
  return {
    p50: Number(pick(0.5).toFixed(2)),
    p95: Number(pick(0.95).toFixed(2)),
    p99: Number(pick(0.99).toFixed(2)),
    mean: Number((sum / sorted.length).toFixed(2)),
  };
}

async function waitPersistenceDrain(auctionId, expectedMinCount, timeoutMs = 10000) {
  await waitForCondition(
    () => {
      const rows = pgQueryJson(
        `SELECT COUNT(*)::int AS total FROM lances WHERE leilao_id = ${Number(auctionId)}`
      );
      return rows[0] && rows[0].total >= expectedMinCount;
    },
    {
      timeoutMs,
      intervalMs: 150,
      description: `persistência de ${expectedMinCount} lances do leilão #${auctionId}`,
    }
  );
  // Pequena margem extra para estabilizar eventuais duplicatas no modo naive
  await sleep(300);
}

async function createBidderPool(count, prefix) {
  const pool = [];
  const batchSize = 25;
  for (let offset = 0; offset < count; offset += batchSize) {
    const slice = [];
    for (let j = offset; j < Math.min(count, offset + batchSize); j += 1) {
      slice.push(loginUser(`${prefix}_${j + 1}`, makeClientIp(2000 + j)));
    }
    // eslint-disable-next-line no-await-in-loop
    const created = await Promise.all(slice);
    pool.push(...created);
  }
  return pool;
}

async function runBurstScenario(organizer, bidders) {
  console.log('\n==> [Cenário A] Rajadas simultâneas de 300 lances (valores iguais + sniping)...');

  const auction = await createTestAuction(organizer.token, {
    descricao: 'Concorrência Cenário A — 300 Lances Simultâneos',
    preco_inicial: 100.0,
    incremento_minimo: 10.0,
    duracao_segundos: 90,
    abrir_imediatamente: true,
    clientIp: organizer.clientIp,
  });

  // Dois espectadores WebSocket independentes acompanhando a sala em tempo real
  const ws1 = await connectSocket({ clientIp: makeClientIp(7101) });
  const ws2 = await connectSocket({ clientIp: makeClientIp(7102) });
  const wsEvents1 = [];
  const wsEvents2 = [];

  ws1.socket.on('lance.aceito', (ev) => {
    if (Number(ev.leilao_id) === auction.id) wsEvents1.push(ev);
  });
  ws2.socket.on('lance.aceito', (ev) => {
    if (Number(ev.leilao_id) === auction.id) wsEvents2.push(ev);
  });

  await ws1.joinAuction({ auction_id: auction.id });
  await ws2.joinAuction({ auction_id: auction.id });

  const allResponses = [];
  const acceptedApiBids = [];
  let detectedStrategy = null;

  const fireBid = async (user, amount) => {
    const res = await apiRequest('/api/lances', {
      method: 'POST',
      token: user.token,
      clientIp: user.clientIp,
      body: { auction_id: auction.id, amount },
    });
    allResponses.push(res);
    if (res.status === 201 && res.body && res.body.aceito && res.body.lance) {
      acceptedApiBids.push({
        id: res.body.lance.id,
        valor: Number(res.body.lance.valor),
        sequencia: Number(res.body.lance.sequencia),
      });
      if (!detectedStrategy && res.body.lance.estrategia) {
        detectedStrategy = res.body.lance.estrategia;
      }
    }
    return res;
  };

  // Onda 1: 100 participantes enviam EXATAMENTE o mesmo valor (110.00) no mesmo instante
  const wave1 = await Promise.all(
    bidders.slice(0, 100).map((u) => fireBid(u, 110.0))
  );
  const wave1Accepted = wave1.filter((r) => r.status === 201).length;
  console.log(`  - Onda 1 (100 lances simultâneos de R$ 110,00): ${wave1Accepted} aceito(s)`);

  // Onda 2: 100 participantes enviam valores concorrentes escalonados com colisões (120..360)
  const wave2 = await Promise.all(
    bidders.slice(0, 100).map((u, idx) => {
      const step = Math.floor(idx / 4) + 1; // 4 lances concorrentes para cada degrau
      return fireBid(u, 110 + step * 10);
    })
  );
  const wave2Accepted = wave2.filter((r) => r.status === 201).length;
  console.log(`  - Onda 2 (100 lances concorrentes sobrepostos): ${wave2Accepted} aceito(s)`);

  // Onda 3 (Sniping): posiciona o leilão a 8s do encerramento e dispara 100 lances simultâneos
  setAuctionCapWindow(auction.id, {
    remainingFimSec: 8,
    remainingCapSec: 180,
    maxExtensionSec: 300,
  });

  const currentDetails = await apiRequest(`/api/leiloes/${auction.id}`, {
    clientIp: organizer.clientIp,
  });
  const baseForWave3 = Number(currentDetails.body.leilao.maior_lance || 100);

  const wave3 = await Promise.all(
    bidders.slice(100, 200).map((u, idx) => {
      const step = Math.floor(idx / 4) + 1;
      return fireBid(u, baseForWave3 + step * 10);
    })
  );
  const wave3Accepted = wave3.filter((r) => r.status === 201).length;
  console.log(
    `  - Onda 3 (100 lances simultâneos de sniping a <10s do fim): ${wave3Accepted} aceito(s)`
  );

  await waitPersistenceDrain(auction.id, acceptedApiBids.length, 12000);
  await sleep(400);

  const wsObservers = [
    {
      label: 'espectador_ws_1',
      sequences: wsEvents1.map((e) => Number(e.sequencia)),
    },
    {
      label: 'espectador_ws_2',
      sequences: wsEvents2.map((e) => Number(e.sequencia)),
    },
  ];

  await ws1.disconnect();
  await ws2.disconnect();

  const audit = verifyAuctionInvariants(auction.id, {
    acceptedApiBids,
    wsObservers,
    requireClosed: false,
  });

  const latencies = allResponses.map((r) => r.durationMs);
  const statusBreakdown = {};
  for (const r of allResponses) {
    statusBreakdown[r.status] = (statusBreakdown[r.status] || 0) + 1;
  }

  console.log(
    `  -> Resultado Cenário A: ${acceptedApiBids.length}/${allResponses.length} aceitos | Violações = ${audit.totalViolations}`
  );

  return {
    scenario: 'burst_concorrente_300_lances',
    detectedStrategy,
    totalSent: allResponses.length,
    wave1AcceptedOnSameValue: wave1Accepted,
    wave2Accepted,
    wave3Accepted,
    statusBreakdown,
    latencyMs: computePercentiles(latencies),
    audit,
  };
}

async function runContinuousBotsCapScenario(organizer, bidders, { real5Min = false } = {}) {
  const capWaitDescription = real5Min
    ? '5 minutos reais (300s + janela inicial)'
    : 'janela acelerada preservando fim_original + 300s (~16s)';
  console.log(
    `\n==> [Cenário B] Bots cobrindo lances continuamente até o teto de 5 min (${capWaitDescription})...`
  );

  const initialDurationSec = real5Min ? 15 : 20;
  const auction = await createTestAuction(organizer.token, {
    descricao: 'Concorrência Cenário B — Bots Contínuos até Teto 5min',
    preco_inicial: 100.0,
    incremento_minimo: 10.0,
    duracao_segundos: initialDurationSec,
    abrir_imediatamente: true,
    clientIp: organizer.clientIp,
  });

  let expectedHardCapMs;
  if (!real5Min) {
    // Posiciona fim_original para 286s atrás e fim vigente para daqui a 6s:
    // assim, fim_original + 300s (teto de 5 min) será atingido em ~14s de disputa contínua!
    const adjusted = setAuctionCapWindow(auction.id, {
      remainingFimSec: 6,
      remainingCapSec: 14,
      maxExtensionSec: 300,
    });
    expectedHardCapMs = Number(adjusted.fim_original_ms) + 300_000;
  } else {
    expectedHardCapMs = new Date(auction.fim_original).getTime() + 300_000;
  }

  const wsMonitor = await connectSocket({ clientIp: makeClientIp(7200) });
  let latestKnownHighest = 100.0;
  let closedViaWs = null;
  const wsAcceptedSeqs = [];

  wsMonitor.socket.on('lance.aceito', (ev) => {
    if (Number(ev.leilao_id) === auction.id) {
      wsAcceptedSeqs.push(Number(ev.sequencia));
      if (Number(ev.valor) > latestKnownHighest) {
        latestKnownHighest = Number(ev.valor);
      }
    }
  });
  wsMonitor.socket.on('leilao.encerrado', (ev) => {
    if (Number(ev.leilao_id) === auction.id) {
      closedViaWs = ev;
    }
  });
  await wsMonitor.joinAuction({ auction_id: auction.id });

  const bots = bidders.slice(0, 6);
  const acceptedApiBids = [];
  let totalAttempts = 0;
  let extensionsObserved = 0;
  let cappedBidsObserved = 0;
  let auctionClosedByApi = false;

  const hardTimeoutMs = real5Min ? 360_000 : 45_000;
  const startedAt = Date.now();

  const runBotLoop = async (botUser, botIdx) => {
    while (!auctionClosedByApi && !closedViaWs && Date.now() - startedAt < hardTimeoutMs) {
      const nextAmount = latestKnownHighest + 10.0;
      totalAttempts += 1;
      // eslint-disable-next-line no-await-in-loop
      const res = await apiRequest('/api/lances', {
        method: 'POST',
        token: botUser.token,
        clientIp: botUser.clientIp,
        body: { auction_id: auction.id, amount: nextAmount },
      });

      if (res.status === 201 && res.body && res.body.lance) {
        const b = res.body.lance;
        acceptedApiBids.push({
          id: b.id,
          valor: Number(b.valor),
          sequencia: Number(b.sequencia),
        });
        if (Number(b.valor) > latestKnownHighest) {
          latestKnownHighest = Number(b.valor);
        }
        if (b.prorrogado) {
          extensionsObserved += 1;
        } else {
          cappedBidsObserved += 1;
        }
      } else if (res.status === 422 && res.body && res.body.maior_lance) {
        if (Number(res.body.maior_lance) > latestKnownHighest) {
          latestKnownHighest = Number(res.body.maior_lance);
        }
      } else if (res.status === 409) {
        auctionClosedByApi = true;
        break;
      }

      // Intervalo curto para manter disputa contínua sem exceder 10 req/s por bot individual
      // eslint-disable-next-line no-await-in-loop
      await sleep(140 + botIdx * 15);
    }
  };

  await Promise.all(bots.map((bot, idx) => runBotLoop(bot, idx)));

  // Garante que o agendador consolidou o encerramento e publicou leilao.encerrado
  await waitForCondition(
    async () => {
      if (closedViaWs) return true;
      const check = await apiRequest(`/api/leiloes/${auction.id}`, {
        clientIp: organizer.clientIp,
      });
      return check.body && check.body.leilao && check.body.leilao.status === 'encerrado';
    },
    {
      timeoutMs: 10000,
      intervalMs: 250,
      description: 'consolidação do encerramento do leilão dos bots no teto de 5 minutos',
    }
  );

  // Confirma que um lance extra após encerramento é rejeitado (Invariante ii)
  const postCloseBid = await apiRequest('/api/lances', {
    method: 'POST',
    token: bots[0].token,
    clientIp: bots[0].clientIp,
    body: { auction_id: auction.id, amount: latestKnownHighest + 100 },
  });

  await waitPersistenceDrain(auction.id, acceptedApiBids.length, 12000);
  await sleep(300);
  await wsMonitor.disconnect();

  const audit = verifyAuctionInvariants(auction.id, {
    acceptedApiBids,
    wsObservers: [{ label: 'ws_monitor_bots', sequences: wsAcceptedSeqs }],
    requireClosed: true,
    maxExtensionMs: 300_000,
  });

  const finalFimMs = new Date(audit.fimIso).getTime();
  const capDriftMs = Math.abs(finalFimMs - expectedHardCapMs);
  if (capDriftMs > 1500) {
    audit.violations.vi_terminacao_teto_5min.push(
      `Bots contínuos deveriam levar o encerramento exatamente ao teto (${expectedHardCapMs}ms), mas encerrou em ${finalFimMs}ms (diferença=${capDriftMs}ms)`
    );
    audit.countsByInvariant.vi += 1;
    audit.totalViolations += 1;
    audit.passed = false;
  }

  console.log(
    `  -> Resultado Cenário B: ${acceptedApiBids.length}/${totalAttempts} lances aceitos | Prorrogações=${extensionsObserved} | Lances no teto=${cappedBidsObserved} | Extensão final=${audit.extensionSeconds}s | Violações=${audit.totalViolations}`
  );

  return {
    scenario: 'bots_continuos_teto_5min',
    totalAttempts,
    acceptedCount: acceptedApiBids.length,
    extensionsObserved,
    cappedBidsObserved,
    postCloseRejected409: postCloseBid.status === 409,
    expectedHardCapIso: new Date(expectedHardCapMs).toISOString(),
    capDriftMs,
    audit,
  };
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));

  const health = await apiRequest('/healthz');
  if (health.status !== 200) {
    throw new Error(`NGINX não respondeu em /healthz (HTTP ${health.status}).`);
  }

  console.log('===================================================================');
  console.log(`Verificador de Corretude sob Concorrência (estratégia=${opts.strategyLabel})`);
  console.log('===================================================================');

  const organizer = await loginUser('org_concorrencia', makeClientIp(1999));
  console.log('==> Autenticando pool de 200 participantes virtuais...');
  const bidders = await createBidderPool(200, 'conc_user');

  const scenarioA = await runBurstScenario(organizer, bidders);
  const effectiveStrategy =
    opts.strategyLabel !== 'auto'
      ? opts.strategyLabel
      : scenarioA.detectedStrategy || 'desconhecida';

  const scenarioB = await runContinuousBotsCapScenario(organizer, bidders, {
    real5Min: opts.real5Min,
  });

  const totalViolations =
    scenarioA.audit.totalViolations + scenarioB.audit.totalViolations;

  const summary = {
    executedAt: new Date().toISOString(),
    strategy: effectiveStrategy,
    expectViolations: opts.expectViolations,
    totalViolations,
    passedExpectation: opts.expectViolations
      ? totalViolations > 0
      : totalViolations === 0,
    scenarios: {
      burstConcorrente: scenarioA,
      botsContinuosTeto5Min: scenarioB,
    },
  };

  const outDir = path.join(PROJECT_ROOT, 'results', 'concurrency');
  fs.mkdirSync(outDir, { recursive: true });

  const ts = new Date().toISOString().replace(/[:.]/g, '-');
  const defaultPath = path.join(outDir, `concurrency-${effectiveStrategy}-${ts}.json`);
  const latestPath = path.join(outDir, `latest-${effectiveStrategy}.json`);
  const finalPath = opts.outputPath
    ? path.resolve(PROJECT_ROOT, opts.outputPath)
    : defaultPath;

  fs.mkdirSync(path.dirname(finalPath), { recursive: true });
  fs.writeFileSync(finalPath, `${JSON.stringify(summary, null, 2)}\n`, 'utf8');
  fs.writeFileSync(latestPath, `${JSON.stringify(summary, null, 2)}\n`, 'utf8');

  console.log('\n===================================================================');
  console.log(`Resumo Final [${effectiveStrategy}]:`);
  console.log(`  - Total de violações de invariantes: ${totalViolations}`);
  console.log(
    `  - Invariantes Cenário A: ${JSON.stringify(scenarioA.audit.countsByInvariant)}`
  );
  console.log(
    `  - Invariantes Cenário B: ${JSON.stringify(scenarioB.audit.countsByInvariant)}`
  );
  console.log(`  - Relatório salvo em: ${path.relative(PROJECT_ROOT, finalPath)}`);
  console.log('===================================================================');

  if (opts.expectViolations) {
    if (totalViolations === 0) {
      console.error(
        'FALHA: esperavam-se violações de condição de corrida (--expect-violations), mas nenhuma ocorreu.'
      );
      process.exit(1);
    }
    console.log(
      `SUCESSO: ${totalViolations} violação(ões) detectada(s) conforme esperado na estratégia ingênua.`
    );
    process.exit(0);
  }

  if (totalViolations > 0) {
    console.error(
      `FALHA: foram detectadas ${totalViolations} violação(ões) nas invariantes (esperado: 0).`
    );
    process.exit(1);
  }

  console.log('SUCESSO: 0 violações de invariantes confirmadas!');
  process.exit(0);
}

main().catch((err) => {
  console.error('Erro fatal no verificador de concorrência:', err);
  process.exit(1);
});
