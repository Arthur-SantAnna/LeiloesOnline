'use strict';

const express = require('express');
const logger = require('./logger');
const {
  register,
  serviceUpGauge,
  metricsMiddleware,
} = require('./metrics');
const { checkHealth: checkPgHealth, closePool } = require('./db');
const {
  RABBITMQ_PERSISTENCE_QUEUE,
  startConsumer,
  stopConsumer,
  isHealthy: isConsumerHealthy,
} = require('./consumer');

const PORT = Number(process.env.PORT || 3005);

const app = express();
app.disable('x-powered-by');
app.use(metricsMiddleware);

app.use((req, res, next) => {
  const startedAt = process.hrtime.bigint();
  res.on('finish', () => {
    const durationMs = Number(process.hrtime.bigint() - startedAt) / 1e6;
    const payload = {
      method: req.method,
      path: req.originalUrl,
      status_code: res.statusCode,
      duration_ms: Number(durationMs.toFixed(2)),
    };
    if (req.path === '/health' || req.path === '/metrics') {
      logger.debug('Requisicao de infraestrutura processada', payload);
    } else {
      logger.info('Requisicao HTTP processada', payload);
    }
  });
  next();
});

app.get('/health', async (_req, res) => {
  const checks = {
    postgres: 'ok',
    rabbitmq_consumer: isConsumerHealthy() ? 'ok' : 'error',
  };

  try {
    await checkPgHealth();
  } catch (err) {
    checks.postgres = 'error';
    logger.error('Healthcheck do persistence-worker falhou no PostgreSQL', { err });
  }

  const allHealthy =
    checks.postgres === 'ok' && checks.rabbitmq_consumer === 'ok';

  serviceUpGauge.set(allHealthy ? 1 : 0);

  return res.status(allHealthy ? 200 : 503).json({
    status: allHealthy ? 'ok' : 'degraded',
    service: logger.SERVICE_NAME,
    queue: RABBITMQ_PERSISTENCE_QUEUE,
    checks,
  });
});

app.get('/metrics', async (_req, res) => {
  try {
    res.set('Content-Type', register.contentType);
    return res.status(200).send(await register.metrics());
  } catch (err) {
    logger.error('Erro ao gerar metricas Prometheus no persistence-worker', { err });
    return res.status(500).end();
  }
});

app.use((_req, res) => {
  res.status(404).json({
    erro: 'Rota nao encontrada',
    servico: logger.SERVICE_NAME,
  });
});

let server;

async function start() {
  await checkPgHealth();
  await startConsumer();

  server = app.listen(PORT, '0.0.0.0', () => {
    logger.info('persistence-worker iniciado', {
      port: PORT,
      queue: RABBITMQ_PERSISTENCE_QUEUE,
    });
  });
}

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info('Encerrando persistence-worker', { signal });

  await stopConsumer().catch((err) =>
    logger.error('Erro ao encerrar consumidor RabbitMQ', { err })
  );
  if (server) {
    await new Promise((resolve) => server.close(resolve));
  }
  await closePool().catch((err) =>
    logger.error('Erro ao fechar pool PostgreSQL', { err })
  );
  process.exit(0);
}

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    shutdown(sig);
  });
}

start().catch((err) => {
  logger.error('Falha fatal ao iniciar persistence-worker', { err });
  process.exit(1);
});
