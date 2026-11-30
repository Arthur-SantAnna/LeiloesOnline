'use strict';

const express = require('express');
const logger = require('./logger');
const {
  register,
  serviceUpGauge,
  metricsMiddleware,
} = require('./metrics');
const { requireAuth } = require('./authMiddleware');
const { checkHealth: checkPgHealth, closePool } = require('./db');
const { checkHealth: checkRedisHealth, closeRedis } = require('./redis');
const { ensureChannel, isHealthy: isRabbitHealthy, closeRabbit } = require('./rabbitmq');
const {
  HttpError,
  createAuction,
  openAuction,
  listAuctions,
  getAuctionById,
  closeAuction,
  reconcileOpenAuctions,
} = require('./auctionRepository');
const { startScheduler, stopScheduler } = require('./scheduler');

const PORT = Number(process.env.PORT || 3002);

const app = express();
app.disable('x-powered-by');
app.use(express.json({ limit: '32kb' }));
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
    redis: 'ok',
    rabbitmq: isRabbitHealthy() ? 'ok' : 'error',
  };

  try {
    await checkPgHealth();
  } catch (err) {
    checks.postgres = 'error';
    logger.error('Healthcheck falhou no PostgreSQL', { err });
  }

  try {
    await checkRedisHealth();
  } catch (err) {
    checks.redis = 'error';
    logger.error('Healthcheck falhou no Redis', { err });
  }

  const allHealthy =
    checks.postgres === 'ok' && checks.redis === 'ok' && checks.rabbitmq === 'ok';

  serviceUpGauge.set(allHealthy ? 1 : 0);

  return res.status(allHealthy ? 200 : 503).json({
    status: allHealthy ? 'ok' : 'degraded',
    service: logger.SERVICE_NAME,
    checks,
  });
});

app.get('/metrics', async (_req, res) => {
  try {
    res.set('Content-Type', register.contentType);
    return res.status(200).send(await register.metrics());
  } catch (err) {
    logger.error('Erro ao gerar metricas Prometheus', { err });
    return res.status(500).end();
  }
});

app.get('/api/leiloes', async (req, res, next) => {
  try {
    const result = await listAuctions({ status: req.query.status });
    return res.status(200).json(result);
  } catch (err) {
    return next(err);
  }
});

app.get('/api/leiloes/:id', async (req, res, next) => {
  try {
    const result = await getAuctionById(req.params.id);
    return res.status(200).json(result);
  } catch (err) {
    return next(err);
  }
});

app.post('/api/leiloes', requireAuth, async (req, res, next) => {
  try {
    const leilao = await createAuction(req.body || {});
    return res.status(201).json({ leilao });
  } catch (err) {
    return next(err);
  }
});

app.post('/api/leiloes/:id/abrir', requireAuth, async (req, res, next) => {
  try {
    const leilao = await openAuction(req.params.id, req.body || {});
    return res.status(200).json({ leilao });
  } catch (err) {
    return next(err);
  }
});

app.post('/api/leiloes/:id/encerrar', requireAuth, async (req, res, next) => {
  try {
    const result = await closeAuction(req.params.id, {
      manual: true,
      motivo: 'manual',
    });
    return res.status(200).json({
      leilao: result.leilao,
    });
  } catch (err) {
    return next(err);
  }
});

app.use((_req, res) => {
  res.status(404).json({
    erro: 'Rota nao encontrada',
    servico: logger.SERVICE_NAME,
  });
});

app.use((err, _req, res, _next) => {
  if (err && err.type === 'entity.parse.failed') {
    return res.status(400).json({ erro: 'JSON malformado no corpo da requisicao.' });
  }
  if (err instanceof HttpError) {
    return res.status(err.statusCode).json({ erro: err.message });
  }

  logger.error('Erro interno nao tratado no auction-service', { err });
  return res.status(500).json({
    erro: 'Erro interno do servidor',
    servico: logger.SERVICE_NAME,
  });
});

let server;

async function start() {
  await checkPgHealth();
  await checkRedisHealth();
  await ensureChannel();
  await reconcileOpenAuctions();
  startScheduler();

  server = app.listen(PORT, '0.0.0.0', () => {
    logger.info('auction-service iniciado', { port: PORT });
  });
}

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info('Encerrando auction-service', { signal });

  await stopScheduler();
  if (server) {
    await new Promise((resolve) => server.close(resolve));
  }
  await closeRabbit().catch((err) => logger.error('Erro ao fechar RabbitMQ', { err }));
  await closeRedis().catch((err) => logger.error('Erro ao fechar Redis', { err }));
  await closePool().catch((err) => logger.error('Erro ao fechar pool PostgreSQL', { err }));
  process.exit(0);
}

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    shutdown(sig);
  });
}

start().catch((err) => {
  logger.error('Falha fatal ao iniciar auction-service', { err });
  process.exit(1);
});
