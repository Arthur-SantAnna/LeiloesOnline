#!/usr/bin/env node
'use strict';

/**
 * Teste Automatizado de Tolerância a Falhas (Fault Injection)
 * (Seção 4.4 do AGENTS.md e Seção 2.8 de overleaf/artigo.tex)
 *
 * Sob carga contínua de lances (16 licitantes) e 8 espectadores WebSocket conectados,
 * injeta falhas reais nas réplicas escaladas:
 *  - Falha 1 (`docker kill` em `bid-service-1`): derruba abruptamente uma réplica
 *    do caminho de escrita via CLI do Docker (parada administrativa permanente até start)
 *    para validar o redirecionamento imediato do NGINX (`proxy_next_upstream` + `least_conn`).
 *  - Falha 2 (crash abrupto `SIGKILL` do processo Node em `bid-service-2` e em uma
 *    réplica de `notification-service` com clientes WebSocket ativos): valida o reinício
 *    automático pela política `restart: unless-stopped` do Docker Compose (`RestartCount >= 1`
 *    até voltar a `healthy`) e a reconexão automática WebSocket com replay (`after_sequence`)
 *    sem perda de nenhum evento `lance.aceito`.
 *  - Ao final, audita no PostgreSQL zero perda de lances aceitos (API == DB) e zero
 *    violações das invariantes (i) a (vi).
 */

const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const {
  PROJECT_ROOT,
  apiRequest,
  loginUser,
  createTestAuction,
  pgQueryJson,
  connectSocket,
  waitForCondition,
  sleep,
  makeClientIp,
} = require('../functional/helpers');
const { verifyAuctionInvariants } = require('../concurrency/invariantChecker');

function dockerCmd(args) {
  return execFileSync('docker', args, {
    cwd: PROJECT_ROOT,
    encoding: 'utf8',
  }).trim();
}

function inspectContainerById(id) {
  const raw = dockerCmd(['inspect', id]);
  const info = JSON.parse(raw)[0];
  return {
    id,
    shortId: id.slice(0, 12),
    name: info.Name.replace(/^\//, ''),
    hostname: info.Config.Hostname,
    running: Boolean(info.State && info.State.Running),
    status: info.State ? info.State.Status : 'unknown',
    exitCode: info.State ? info.State.ExitCode : null,
    health: info.State && info.State.Health ? info.State.Health.Status : 'none',
    restartCount: Number(info.RestartCount || 0),
  };
}

function listServiceContainers(serviceName) {
  const out = dockerCmd(['compose', 'ps', '-q', serviceName]);
  if (!out) return [];
  return out
    .split(/\s+/)
    .filter(Boolean)
    .map((id) => inspectContainerById(id));
}

async function createFaultWatcher(auctionId, clientIndex) {
  const clientIp = makeClientIp(9000 + clientIndex);
  const conn = await connectSocket({ clientIp, reconnection: true });
  const { socket } = conn;

  const state = {
    label: `watcher_${clientIndex}`,
    initialReplica: null,
    reconnectedReplica: null,
    disconnectCount: 0,
    reconnectCount: 0,
    replayRecoveredCount: 0,
    eventsBySeq: new Map(),
    lastSeq: 0,
  };

  const recordEvent = (ev) => {
    if (!ev || Number(ev.leilao_id) !== Number(auctionId)) return;
    const seq = Number(ev.sequencia);
    if (Number.isInteger(seq) && seq > 0) {
      state.eventsBySeq.set(seq, ev);
      if (seq > state.lastSeq) {
        state.lastSeq = seq;
      }
    }
  };

  socket.on('lance.aceito', recordEvent);

  const initialJoin = await conn.joinAuction({ auction_id: auctionId });
  state.initialReplica = initialJoin.replica || null;

  socket.on('disconnect', () => {
    state.disconnectCount += 1;
  });

  // Reconexão automática com solicitação de replay a partir da última sequência vista
  socket.on('connect', () => {
    state.reconnectCount += 1;
    socket.emit(
      'join_auction',
      {
        auction_id: auctionId,
        after_sequence: state.lastSeq,
      },
      (ack) => {
        if (ack && ack.ok) {
          state.reconnectedReplica = ack.replica || state.reconnectedReplica;
          if (Array.isArray(ack.eventos)) {
            for (const ev of ack.eventos) {
              const before = state.eventsBySeq.has(Number(ev.sequencia));
              recordEvent(ev);
              if (!before) {
                state.replayRecoveredCount += 1;
              }
            }
          }
        }
      }
    );
  });

  const syncFinalReplay = async () => {
    if (!socket.connected) {
      await waitForCondition(() => socket.connected, {
        timeoutMs: 8000,
        description: `reconexão final do ${state.label}`,
      });
    }
    const resp = await conn.replayEvents({
      auction_id: auctionId,
      after_sequence: state.lastSeq,
    });
    if (resp && resp.ok && Array.isArray(resp.eventos)) {
      for (const ev of resp.eventos) {
        const before = state.eventsBySeq.has(Number(ev.sequencia));
        recordEvent(ev);
        if (!before) {
          state.replayRecoveredCount += 1;
        }
      }
    }
  };

  return {
    conn,
    state,
    syncFinalReplay,
  };
}

async function main() {
  console.log('===================================================================');
  console.log('Teste de Tolerância a Falhas (docker kill + crash SIGKILL sob carga)');
  console.log('===================================================================');

  const bidContainers = listServiceContainers('bid-service');
  const notifContainers = listServiceContainers('notification-service');

  if (bidContainers.length < 3 || notifContainers.length < 2) {
    throw new Error(
      `São necessárias ao menos 3 réplicas de bid-service (atual=${bidContainers.length}) e 2 de notification-service (atual=${notifContainers.length}).`
    );
  }

  console.log(
    `==> Réplicas ativas: bid-service=${bidContainers.length} (${bidContainers
      .map((c) => c.name)
      .join(', ')}) | notification-service=${notifContainers.length} (${notifContainers
      .map((c) => c.name)
      .join(', ')})`
  );

  const organizer = await loginUser('org_fault', makeClientIp(8500));
  const bidders = await Promise.all(
    Array.from({ length: 16 }, (_, i) => loginUser(`fault_bidder_${i + 1}`, makeClientIp(8600 + i)))
  );

  const auction = await createTestAuction(organizer.token, {
    descricao: 'Leilão Tolerância a Falhas (Fault Injection)',
    preco_inicial: 100.0,
    incremento_minimo: 5.0,
    duracao_segundos: 240,
    abrir_imediatamente: true,
    clientIp: organizer.clientIp,
  });

  // Conecta 8 espectadores WebSocket distribuídos entre as réplicas de notification-service
  const watchers = [];
  for (let i = 1; i <= 8; i += 1) {
    // eslint-disable-next-line no-await-in-loop
    watchers.push(await createFaultWatcher(auction.id, i));
  }

  const replicasWithWatchers = new Map();
  for (const w of watchers) {
    const rep = w.state.initialReplica;
    replicasWithWatchers.set(rep, (replicasWithWatchers.get(rep) || 0) + 1);
  }
  console.log(
    '==> Distribuição inicial de conexões WebSocket:',
    Object.fromEntries(replicasWithWatchers.entries())
  );

  const dockerKilledBidTarget = bidContainers[0];
  const crashedBidTarget = bidContainers[1];
  const crashedNotifTarget =
    notifContainers.find((c) => replicasWithWatchers.get(c.hostname) > 0) || notifContainers[0];

  let stopLoad = false;
  let currentHighest = 100.0;
  const acceptedApiBids = [];
  const phaseStats = {
    beforeKillAccepted: 0,
    duringKillWindowAccepted: 0,
    afterKillAccepted: 0,
    http5xxCount: 0,
    transientSocketDropsRetried: 0,
    totalRequests: 0,
  };
  let phase = 'before_kill';

  const runBidderWorker = async (user, workerIdx) => {
    while (!stopLoad) {
      const candidateAmount = Number((currentHighest + 5.0 + (workerIdx % 2) * 5.0).toFixed(2));
      phaseStats.totalRequests += 1;

      let res;
      try {
        // eslint-disable-next-line no-await-in-loop
        res = await apiRequest('/api/lances', {
          method: 'POST',
          token: user.token,
          clientIp: user.clientIp,
          body: { auction_id: auction.id, amount: candidateAmount },
        });
      } catch (_netErr) {
        phaseStats.transientSocketDropsRetried += 1;
        // eslint-disable-next-line no-await-in-loop
        await sleep(50);
        continue;
      }

      if (res.status === 201 && res.body && res.body.lance) {
        const b = res.body.lance;
        acceptedApiBids.push({
          id: b.id,
          valor: Number(b.valor),
          sequencia: Number(b.sequencia),
        });
        if (Number(b.valor) > currentHighest) {
          currentHighest = Number(b.valor);
        }
        if (phase === 'before_kill') phaseStats.beforeKillAccepted += 1;
        else if (phase === 'during_kill') phaseStats.duringKillWindowAccepted += 1;
        else phaseStats.afterKillAccepted += 1;
      } else if (res.status === 422 && res.body && res.body.maior_lance) {
        if (Number(res.body.maior_lance) > currentHighest) {
          currentHighest = Number(res.body.maior_lance);
        }
      } else if (res.status >= 500) {
        phaseStats.http5xxCount += 1;
      }

      // eslint-disable-next-line no-await-in-loop
      await sleep(110 + (workerIdx % 5) * 15);
    }
  };

  console.log('==> Iniciando carga contínua de lances (16 participantes concorrentes)...');
  const loadPromise = Promise.all(bidders.map((u, idx) => runBidderWorker(u, idx)));

  // Fase 1: aquecimento por 2s
  await sleep(2000);

  // Fase 2: `docker kill` direto em réplica de bid-service (testa perda de contêiner + failover NGINX)
  phase = 'during_kill';
  console.log(
    `==> [FAULT 1] Executando docker kill em ${dockerKilledBidTarget.name} (hostname=${dockerKilledBidTarget.hostname})...`
  );
  dockerCmd(['kill', dockerKilledBidTarget.name]);

  await sleep(1500);

  // Fase 3: Crash abrupto (SIGKILL no processo Node) em bid-service-2 e notification-service-1
  // (testa política `restart: unless-stopped` do Docker Compose + reconexão WebSocket com replay)
  console.log(
    `==> [FAULT 2] Simulando falha abrupta de processo (SIGKILL) em ${crashedBidTarget.name} e ${crashedNotifTarget.name}...`
  );
  dockerCmd(['exec', crashedBidTarget.name, 'pkill', '-9', 'node']);
  dockerCmd(['exec', crashedNotifTarget.name, 'pkill', '-9', 'node']);

  await sleep(2500);

  // Fase 4: carga pós-falha por mais 3,5s enquanto as réplicas reiniciam e atendem
  phase = 'after_kill';
  await sleep(3500);

  stopLoad = true;
  await loadPromise;

  const dockerKilledAfterState = inspectContainerById(dockerKilledBidTarget.id);
  console.log(
    `==> Carga encerrada: ${acceptedApiBids.length} lances aceitos (antes=${phaseStats.beforeKillAccepted}, durante_falhas=${phaseStats.duringKillWindowAccepted}, apos=${phaseStats.afterKillAccepted}).`
  );

  // Verifica recuperação automática pela política `restart: unless-stopped` das réplicas que sofreram crash
  console.log('==> Verificando reinício automático pela política do Docker Compose...');
  const recoveredBid = await waitForCondition(
    () => {
      const info = inspectContainerById(crashedBidTarget.id);
      return info.running &&
        info.health === 'healthy' &&
        info.restartCount > crashedBidTarget.restartCount
        ? info
        : false;
    },
    {
      timeoutMs: 30000,
      intervalMs: 500,
      description: `reinício automático e healthcheck de ${crashedBidTarget.name}`,
    }
  );

  const recoveredNotif = await waitForCondition(
    () => {
      const info = inspectContainerById(crashedNotifTarget.id);
      return info.running &&
        info.health === 'healthy' &&
        info.restartCount > crashedNotifTarget.restartCount
        ? info
        : false;
    },
    {
      timeoutMs: 30000,
      intervalMs: 500,
      description: `reinício automático e healthcheck de ${crashedNotifTarget.name}`,
    }
  );

  console.log(
    `  [OK] Política restart: unless-stopped restaurou: ${recoveredBid.name} (restarts=${recoveredBid.restartCount}, health=${recoveredBid.health}) e ${recoveredNotif.name} (restarts=${recoveredNotif.restartCount}, health=${recoveredNotif.health})`
  );

  // Religa também a réplica encerrada via `docker kill` administrativo para devolver a stack íntegra
  dockerCmd(['start', dockerKilledBidTarget.name]);

  // Aguarda persistência durável no PostgreSQL e sincronização final dos observadores WebSocket
  await waitForCondition(
    () => {
      const rows = pgQueryJson(
        `SELECT COUNT(*)::int AS total FROM lances WHERE leilao_id = ${auction.id}`
      );
      return rows[0] && rows[0].total >= acceptedApiBids.length;
    },
    {
      timeoutMs: 12000,
      intervalMs: 200,
      description: 'persistência completa dos lances aceitos durante as falhas',
    }
  );

  await sleep(600);
  for (const w of watchers) {
    // eslint-disable-next-line no-await-in-loop
    await w.syncFinalReplay();
  }

  const wsObservers = watchers.map((w) => ({
    label: w.state.label,
    sequences: Array.from(w.state.eventsBySeq.keys()).sort((a, b) => a - b),
  }));

  const watcherSummaries = watchers.map((w) => ({
    label: w.state.label,
    initialReplica: w.state.initialReplica,
    reconnectedReplica: w.state.reconnectedReplica,
    disconnectCount: w.state.disconnectCount,
    reconnectCount: w.state.reconnectCount,
    replayRecoveredCount: w.state.replayRecoveredCount,
    totalUniqueEvents: w.state.eventsBySeq.size,
  }));

  for (const w of watchers) {
    // eslint-disable-next-line no-await-in-loop
    await w.conn.disconnect();
  }

  const reconnectedWatchersCount = watcherSummaries.filter((w) => w.disconnectCount > 0).length;

  const audit = verifyAuctionInvariants(auction.id, {
    acceptedApiBids,
    wsObservers,
    requireClosed: false,
  });

  const checks = {
    dockerKillReplicaStoppedAndRerouted:
      !dockerKilledAfterState.running &&
      phaseStats.duringKillWindowAccepted > 0 &&
      phaseStats.afterKillAccepted > 0,
    websocketReconnectedAfterKill: reconnectedWatchersCount > 0,
    websocketZeroMissingEvents: audit.countsByInvariant.v === 0,
    composeAutoRestartedBidReplica:
      recoveredBid.running &&
      recoveredBid.health === 'healthy' &&
      recoveredBid.restartCount > crashedBidTarget.restartCount,
    composeAutoRestartedNotifReplica:
      recoveredNotif.running &&
      recoveredNotif.health === 'healthy' &&
      recoveredNotif.restartCount > crashedNotifTarget.restartCount,
    zeroAcceptedBidsLost: audit.countsByInvariant.iv === 0,
    zeroInvariantViolations: audit.totalViolations === 0,
  };

  const allChecksPassed = Object.values(checks).every(Boolean);

  const report = {
    executedAt: new Date().toISOString(),
    passed: allChecksPassed,
    checks,
    faultTargets: {
      dockerKillBidReplica: {
        before: dockerKilledBidTarget,
        duringOutage: dockerKilledAfterState,
      },
      crashedBidReplica: {
        before: crashedBidTarget,
        afterAutoRestart: recoveredBid,
      },
      crashedNotificationReplica: {
        before: crashedNotifTarget,
        afterAutoRestart: recoveredNotif,
      },
    },
    loadSummary: {
      ...phaseStats,
      totalAccepted: acceptedApiBids.length,
    },
    websocketSummary: {
      totalWatchers: watcherSummaries.length,
      watchersDisconnectedAndReconnected: reconnectedWatchersCount,
      watchers: watcherSummaries,
    },
    invariantAudit: audit,
  };

  const outDir = path.join(PROJECT_ROOT, 'results', 'fault');
  fs.mkdirSync(outDir, { recursive: true });
  const ts = new Date().toISOString().replace(/[:.]/g, '-');
  const stampedFile = path.join(outDir, `fault-injection-${ts}.json`);
  const latestFile = path.join(outDir, 'fault-injection-latest.json');

  fs.writeFileSync(stampedFile, `${JSON.stringify(report, null, 2)}\n`, 'utf8');
  fs.writeFileSync(latestFile, `${JSON.stringify(report, null, 2)}\n`, 'utf8');

  console.log('\n===================================================================');
  console.log('Verificações de Tolerância a Falhas:');
  for (const [k, v] of Object.entries(checks)) {
    console.log(`  [${v ? 'OK' : 'FALHA'}] ${k}`);
  }
  console.log(`  Relatório salvo em: ${path.relative(PROJECT_ROOT, latestFile)}`);
  console.log('===================================================================');

  if (!allChecksPassed) {
    process.exit(1);
  }
}

main().catch((err) => {
  console.error('Erro fatal no teste de tolerância a falhas:', err);
  process.exit(1);
});
