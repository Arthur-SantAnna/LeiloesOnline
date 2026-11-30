'use strict';

const logger = require('./logger');
const { findDueAuctions } = require('./redis');
const { closeAuction } = require('./auctionRepository');
const {
  leiloesAtivosGauge,
  schedulerCiclosTotal,
  schedulerDuracaoSegundos,
} = require('./metrics');

const SCHEDULER_INTERVAL_MS = Number(process.env.SCHEDULER_INTERVAL_MS || 500);

let timer = null;
let running = false;
let stopped = false;

async function runTick() {
  if (stopped || running) return;
  running = true;
  const endTimer = schedulerDuracaoSegundos.startTimer();

  try {
    const { dueIds, totalTracked } = await findDueAuctions(50);
    leiloesAtivosGauge.set(totalTracked);

    for (const rawId of dueIds) {
      if (stopped) break;
      try {
        await closeAuction(Number(rawId), { manual: false, motivo: 'scheduler' });
      } catch (err) {
        logger.error('Falha ao encerrar leilao vencido no scheduler', {
          leilao_id: Number(rawId),
          err,
        });
      }
    }

    schedulerCiclosTotal.inc({ resultado: 'ok' });
  } catch (err) {
    schedulerCiclosTotal.inc({ resultado: 'erro' });
    logger.error('Erro no ciclo do agendador de encerramento', { err });
  } finally {
    endTimer();
    running = false;
    if (!stopped) {
      timer = setTimeout(runTick, SCHEDULER_INTERVAL_MS);
    }
  }
}

function startScheduler() {
  stopped = false;
  logger.info('Agendador de encerramento iniciado', {
    interval_ms: SCHEDULER_INTERVAL_MS,
  });
  timer = setTimeout(runTick, SCHEDULER_INTERVAL_MS);
}

async function stopScheduler() {
  stopped = true;
  if (timer) {
    clearTimeout(timer);
    timer = null;
  }
  while (running) {
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  logger.info('Agendador de encerramento parado');
}

module.exports = {
  startScheduler,
  stopScheduler,
};
