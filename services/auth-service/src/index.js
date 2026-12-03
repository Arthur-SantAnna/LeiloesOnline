'use strict';

const express = require('express');
const jwt = require('jsonwebtoken');
const logger = require('./logger');
const {
  register,
  serviceUpGauge,
  authLoginsTotal,
  metricsMiddleware,
} = require('./metrics');
const {
  findOrCreateUserByApelido,
  findUserById,
  checkHealth,
  closePool,
} = require('./db');

const PORT = Number(process.env.PORT || 3001);
const JWT_SECRET = process.env.JWT_SECRET || 'troque-esta-chave-secreta-em-producao-2026';
const JWT_EXPIRES_IN = process.env.JWT_EXPIRES_IN || '12h';

const app = express();
app.disable('x-powered-by');
app.use(express.json({ limit: '16kb' }));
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
  try {
    await checkHealth();
    serviceUpGauge.set(1);
    return res.status(200).json({
      status: 'ok',
      service: logger.SERVICE_NAME,
      checks: { postgres: 'ok' },
    });
  } catch (err) {
    serviceUpGauge.set(0);
    logger.error('Falha no healthcheck do auth-service', { err });
    return res.status(503).json({
      status: 'degraded',
      service: logger.SERVICE_NAME,
      checks: { postgres: 'error' },
    });
  }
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

app.post('/api/auth/login', async (req, res, next) => {
  try {
    const rawApelido = req.body && req.body.apelido;
    if (typeof rawApelido !== 'string') {
      authLoginsTotal.inc({ resultado: 'erro' });
      return res.status(400).json({
        erro: 'O campo "apelido" e obrigatorio e deve ser uma string.',
      });
    }

    const apelido = rawApelido.trim();
    if (apelido.length < 2 || apelido.length > 100) {
      authLoginsTotal.inc({ resultado: 'erro' });
      return res.status(400).json({
        erro: 'O apelido deve ter entre 2 e 100 caracteres.',
      });
    }

    const { usuario, criado } = await findOrCreateUserByApelido(apelido);

    const token = jwt.sign(
      {
        sub: String(usuario.id),
        id: usuario.id,
        apelido: usuario.apelido,
      },
      JWT_SECRET,
      {
        algorithm: 'HS256',
        expiresIn: JWT_EXPIRES_IN,
      }
    );

    authLoginsTotal.inc({ resultado: 'sucesso' });
    logger.info('Usuario autenticado com sucesso', {
      usuario_id: usuario.id,
      apelido: usuario.apelido,
      novo_usuario: criado,
    });

    return res.status(200).json({
      token,
      usuario: {
        id: usuario.id,
        apelido: usuario.apelido,
        criado_em: usuario.criado_em,
      },
    });
  } catch (err) {
    authLoginsTotal.inc({ resultado: 'erro' });
    return next(err);
  }
});

app.get('/api/auth/me', async (req, res, next) => {
  const authHeader = req.headers.authorization || '';
  if (!authHeader.startsWith('Bearer ')) {
    return res.status(401).json({ erro: 'Token JWT ausente.' });
  }

  const token = authHeader.slice('Bearer '.length).trim();
  let decoded;
  try {
    decoded = jwt.verify(token, JWT_SECRET, { algorithms: ['HS256'] });
  } catch (_err) {
    return res.status(401).json({ erro: 'Token JWT invalido ou expirado.' });
  }

  try {
    const userId = Number(decoded.id);
    const usuario = Number.isInteger(userId) && userId > 0 ? await findUserById(userId) : null;
    if (!usuario || usuario.apelido !== decoded.apelido) {
      return res.status(401).json({
        erro: 'Sessao desatualizada ou usuario inexistente. Faca login novamente.',
      });
    }
    return res.status(200).json({
      usuario: {
        id: usuario.id,
        apelido: usuario.apelido,
      },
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

  logger.error('Erro interno nao tratado no auth-service', { err });
  return res.status(500).json({
    erro: 'Erro interno do servidor',
    servico: logger.SERVICE_NAME,
  });
});

let server;

async function start() {
  await checkHealth();
  server = app.listen(PORT, '0.0.0.0', () => {
    logger.info('auth-service iniciado', { port: PORT });
  });
}

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info('Encerrando auth-service', { signal });

  if (server) {
    await new Promise((resolve) => server.close(resolve));
  }
  await closePool().catch((err) => logger.error('Erro ao fechar pool PostgreSQL', { err }));
  process.exit(0);
}

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    shutdown(sig);
  });
}

start().catch((err) => {
  logger.error('Falha fatal ao iniciar auth-service', { err });
  process.exit(1);
});
