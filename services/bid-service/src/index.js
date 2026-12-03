'use strict';

const crypto = require('node:crypto');
const os = require('node:os');
const express = require('express');
const logger = require('./logger');
const {
  register,
  serviceUpGauge,
  lancesRecebidosTotal,
  lancesAceitosTotal,
  lancesRejeitadosTotal,
  lanceProcessamentoDuracaoSegundos,
  lanceEstrategiaDuracaoSegundos,
  metricsMiddleware,
} = require('./metrics');
const { requireAuth } = require('./authMiddleware');
const { RATE_LIMIT_PER_SEC, createUserRateLimiter } = require('./rateLimiter');
const { verifyUserIdentity, checkHealth: checkPgHealth, closePool } = require('./db');
const { formatMoney, checkHealth: checkRedisHealth, closeRedis } = require('./redis');
const {
  ensureChannel,
  publishEvent,
  isHealthy: isRabbitHealthy,
  closeRabbit,
} = require('./rabbitmq');
const {
  SOFT_CLOSE_WINDOW_SECONDS,
  SOFT_CLOSE_MAX_EXTENSION_SECONDS,
  resolveConfiguredStrategy,
  executeBidStrategy,
} = require('./strategies');

const PORT = Number(process.env.PORT || 3003);
const BID_STRATEGY = resolveConfiguredStrategy();

const REPLICA_ID = process.env.HOSTNAME || os.hostname();

register.setDefaultLabels({
  service: logger.SERVICE_NAME,
  strategy: BID_STRATEGY,
  replica: REPLICA_ID,
});

const app = express();
app.disable('x-powered-by');
app.use(express.json({ limit: '16kb' }));
app.use(metricsMiddleware);

app.use((req, res, next) => {
  const startedAt = process.hrtime.bigint();
  res.on('finish', () => {
    const durationMs = Number(process.hrtime.bigint() - startedAt) / 1e6;
    const payload = {
      strategy: BID_STRATEGY,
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
    logger.error('Healthcheck do bid-service falhou no PostgreSQL', { err });
  }

  try {
    await checkRedisHealth();
  } catch (err) {
    checks.redis = 'error';
    logger.error('Healthcheck do bid-service falhou no Redis', { err });
  }

  const allHealthy =
    checks.postgres === 'ok' && checks.redis === 'ok' && checks.rabbitmq === 'ok';

  serviceUpGauge.set(allHealthy ? 1 : 0);

  return res.status(allHealthy ? 200 : 503).json({
    status: allHealthy ? 'ok' : 'degraded',
    service: logger.SERVICE_NAME,
    strategy: BID_STRATEGY,
    checks,
  });
});

app.get('/metrics', async (_req, res) => {
  try {
    res.set('Content-Type', register.contentType);
    return res.status(200).send(await register.metrics());
  } catch (err) {
    logger.error('Erro ao gerar metricas Prometheus no bid-service', { err });
    return res.status(500).end();
  }
});

function parseBidPayload(body = {}) {
  const rawAuctionId =
    body.auction_id !== undefined ? body.auction_id : body.leilao_id;
  const rawAmount = body.amount !== undefined ? body.amount : body.valor;

  const auctionId = Number(rawAuctionId);
  if (
    rawAuctionId === undefined ||
    rawAuctionId === null ||
    rawAuctionId === '' ||
    typeof rawAuctionId === 'boolean' ||
    !Number.isInteger(auctionId) ||
    auctionId <= 0
  ) {
    return {
      error: 'O campo "auction_id" e obrigatorio e deve ser um inteiro positivo.',
    };
  }

  const amount = Number(rawAmount);
  if (
    rawAmount === undefined ||
    rawAmount === null ||
    rawAmount === '' ||
    typeof rawAmount === 'boolean' ||
    !Number.isFinite(amount) ||
    amount <= 0 ||
    amount > 9999999999.99
  ) {
    return {
      error:
        'O campo "amount" e obrigatorio e deve ser um numero positivo (ate 9999999999.99).',
    };
  }

  const scaled = amount * 100;
  if (Math.abs(scaled - Math.round(scaled)) > 1e-6) {
    return {
      error: 'O campo "amount" deve ter no maximo 2 casas decimais.',
    };
  }

  return {
    auctionId,
    amount: Number(formatMoney(amount)),
  };
}

const userRateLimiter = createUserRateLimiter(BID_STRATEGY);

app.post('/api/lances', requireAuth, userRateLimiter, async (req, res, next) => {
  const stopTotalTimer = lanceProcessamentoDuracaoSegundos.startTimer();
  lancesRecebidosTotal.inc({ estrategia: BID_STRATEGY });

  try {
    const parsed = parseBidPayload(req.body || {});
    if (parsed.error) {
      lancesRejeitadosTotal.inc({
        estrategia: BID_STRATEGY,
        motivo: 'dados_invalidos',
      });
      stopTotalTimer({ estrategia: BID_STRATEGY, resultado: 'rejeitado' });
      return res.status(400).json({
        aceito: false,
        erro: parsed.error,
        motivo: 'dados inválidos',
      });
    }

    const { auctionId, amount } = parsed;
    const bidId = crypto.randomUUID();
    const user = req.usuario;

    // Garante que o usuario do JWT existe e corresponde ao apelido atual (evita tokens obsoletos apos reset)
    const identityValid = await verifyUserIdentity(user.id, user.apelido);
    if (!identityValid) {
      lancesRejeitadosTotal.inc({
        estrategia: BID_STRATEGY,
        motivo: 'sessao_invalida',
      });
      stopTotalTimer({ estrategia: BID_STRATEGY, resultado: 'rejeitado' });
      return res.status(401).json({
        aceito: false,
        erro: 'Sessão desatualizada ou usuário inexistente. Faça login novamente.',
        motivo: 'sessão inválida',
      });
    }

    // Garante que o ConfirmChannel do RabbitMQ esta pronto antes de mutar o estado
    await ensureChannel();

    const stopStrategyTimer = lanceEstrategiaDuracaoSegundos.startTimer();
    let result;
    try {
      result = await executeBidStrategy(BID_STRATEGY, {
        bidId,
        auctionId,
        amount,
        user,
      });
    } catch (strategyErr) {
      stopStrategyTimer({ estrategia: BID_STRATEGY, resultado: 'erro' });
      throw strategyErr;
    }

    if (result.outcome === 'rejected') {
      stopStrategyTimer({ estrategia: BID_STRATEGY, resultado: 'rejeitado' });
      stopTotalTimer({ estrategia: BID_STRATEGY, resultado: 'rejeitado' });

      lancesRejeitadosTotal.inc({
        estrategia: BID_STRATEGY,
        motivo: result.metricReason || 'outro',
      });

      logger.info('Lance rejeitado', {
        strategy: BID_STRATEGY,
        auction_id: auctionId,
        usuario_id: user.id,
        apelido: user.apelido,
        valor: amount,
        motivo: result.motivo,
      });

      const responseBody = {
        aceito: false,
        erro: result.motivo,
        motivo: result.motivo,
        auction_id: auctionId,
        leilao_id: auctionId,
        valor_enviado: amount,
      };
      if (result.maior_lance !== undefined) {
        responseBody.maior_lance = result.maior_lance;
      }
      if (result.proximo_lance_minimo !== undefined) {
        responseBody.proximo_lance_minimo = result.proximo_lance_minimo;
      }
      if (result.fim !== undefined) {
        responseBody.fim = result.fim;
      }

      return res.status(result.statusCode || 422).json(responseBody);
    }

    stopStrategyTimer({ estrategia: BID_STRATEGY, resultado: 'aceito' });

    const eventPayload = {
      evento: 'lance.aceito',
      id: bidId,
      lance_id: bidId,
      auction_id: auctionId,
      leilao_id: auctionId,
      usuario_id: user.id,
      apelido: user.apelido,
      valor: amount,
      sequencia: result.sequencia,
      aceito_em: result.aceitoEmIso,
      fim: result.fimIso,
      fim_original: result.fimOriginalIso,
      prorrogado: Boolean(result.prorrogado),
      estrategia: BID_STRATEGY,
    };

    await publishEvent('lance.aceito', eventPayload);

    lancesAceitosTotal.inc({
      estrategia: BID_STRATEGY,
      prorrogado: result.prorrogado ? 'sim' : 'nao',
    });
    stopTotalTimer({ estrategia: BID_STRATEGY, resultado: 'aceito' });

    logger.info('Lance aceito e publicado no RabbitMQ', {
      strategy: BID_STRATEGY,
      lance_id: bidId,
      auction_id: auctionId,
      usuario_id: user.id,
      apelido: user.apelido,
      valor: amount,
      sequencia: result.sequencia,
      aceito_em: result.aceitoEmIso,
      fim: result.fimIso,
      prorrogado: Boolean(result.prorrogado),
    });

    return res.status(201).json({
      aceito: true,
      lance: {
        id: bidId,
        auction_id: auctionId,
        leilao_id: auctionId,
        usuario_id: user.id,
        apelido: user.apelido,
        valor: amount,
        sequencia: result.sequencia,
        aceito_em: result.aceitoEmIso,
        fim: result.fimIso,
        fim_original: result.fimOriginalIso,
        prorrogado: Boolean(result.prorrogado),
        estrategia: BID_STRATEGY,
      },
    });
  } catch (err) {
    stopTotalTimer({ estrategia: BID_STRATEGY, resultado: 'erro' });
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
    return res.status(400).json({
      aceito: false,
      erro: 'JSON malformado no corpo da requisicao.',
      motivo: 'dados inválidos',
    });
  }

  logger.error('Erro interno nao tratado no bid-service', {
    strategy: BID_STRATEGY,
    err,
  });
  return res.status(500).json({
    aceito: false,
    erro: 'Erro interno do servidor',
    servico: logger.SERVICE_NAME,
  });
});

let server;

async function start() {
  await checkPgHealth();
  await checkRedisHealth();
  await ensureChannel();

  server = app.listen(PORT, '0.0.0.0', () => {
    logger.info('bid-service iniciado', {
      port: PORT,
      strategy: BID_STRATEGY,
      soft_close_window_seconds: SOFT_CLOSE_WINDOW_SECONDS,
      soft_close_max_extension_seconds: SOFT_CLOSE_MAX_EXTENSION_SECONDS,
      user_rate_limit_per_sec: RATE_LIMIT_PER_SEC,
    });
  });
}

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info('Encerrando bid-service', { signal, strategy: BID_STRATEGY });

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

if (require.main === module) {
  start().catch((err) => {
    logger.error('Falha fatal ao iniciar bid-service', { err });
    process.exit(1);
  });
}

module.exports = {
  app,
  parseBidPayload,
};
