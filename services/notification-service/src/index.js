'use strict';

const http = require('node:http');
const express = require('express');
const jwt = require('jsonwebtoken');
const { Server } = require('socket.io');

const logger = require('./logger');
const {
  register,
  serviceUpGauge,
  websocketConexoesAtivasGauge,
  websocketSalasAtivasGauge,
  websocketConexoesTotal,
  websocketDesconexoesTotal,
  notificacoesRecebidasTotal,
  notificacoesEmitidasTotal,
  notificacoesReplaysTotal,
  notificacoesReplayEventosTotal,
  metricsMiddleware,
} = require('./metrics');
const { checkHealth: checkPgHealth, closePool } = require('./db');
const {
  cacheBidEvent,
  cacheClosedEvent,
  checkHealth: checkRedisHealth,
  closeRedis,
} = require('./redis');
const {
  startConsumer,
  stopConsumer,
  isHealthy: isRabbitHealthy,
  getQueueName,
} = require('./rabbitmq');
const { getReplayAfterSequence } = require('./replay');

const PORT = Number(process.env.PORT || 3004);
const JWT_SECRET = process.env.JWT_SECRET || 'troque-esta-chave-secreta-em-producao-2026';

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

const server = http.createServer(app);

// Apenas transporte WebSocket para dispensar sticky sessions atras do NGINX (AGENTS.md Secao 3)
const io = new Server(server, {
  path: '/socket.io',
  transports: ['websocket'],
  allowUpgrades: false,
  cors: {
    origin: '*',
    methods: ['GET', 'POST'],
  },
  pingInterval: 20000,
  pingTimeout: 10000,
});

function auctionRoomName(auctionId) {
  return `auction:${auctionId}`;
}

function countActiveAuctionRooms() {
  let count = 0;
  for (const [roomName, sockets] of io.sockets.adapter.rooms.entries()) {
    if (roomName.startsWith('auction:') && sockets.size > 0) {
      count += 1;
    }
  }
  return count;
}

function updateRoomGauge() {
  websocketSalasAtivasGauge.set(countActiveAuctionRooms());
}

function parseAuctionId(payload) {
  if (typeof payload === 'number' || typeof payload === 'string') {
    const id = Number(payload);
    return Number.isInteger(id) && id > 0 ? id : null;
  }
  if (payload && typeof payload === 'object') {
    const raw =
      payload.auction_id !== undefined
        ? payload.auction_id
        : payload.leilao_id !== undefined
          ? payload.leilao_id
          : payload.auctionId;
    const id = Number(raw);
    return Number.isInteger(id) && id > 0 ? id : null;
  }
  return null;
}

function parseAfterSequence(payload) {
  if (!payload || typeof payload !== 'object') {
    return { provided: false, value: 0 };
  }
  const raw =
    payload.after_sequence !== undefined
      ? payload.after_sequence
      : payload.last_sequence !== undefined
        ? payload.last_sequence
        : payload.desde_sequencia !== undefined
          ? payload.desde_sequencia
          : payload.afterSequence;

  if (raw === undefined || raw === null || raw === '') {
    return { provided: false, value: 0 };
  }

  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < 0) {
    return { provided: true, invalid: true };
  }
  return { provided: true, invalid: false, value: parsed };
}

function extractHandshakeToken(socket) {
  if (socket.handshake.auth && typeof socket.handshake.auth.token === 'string') {
    return socket.handshake.auth.token.trim();
  }
  const authHeader = socket.handshake.headers && socket.handshake.headers.authorization;
  if (typeof authHeader === 'string' && authHeader.startsWith('Bearer ')) {
    return authHeader.slice('Bearer '.length).trim();
  }
  if (socket.handshake.query && typeof socket.handshake.query.token === 'string') {
    return socket.handshake.query.token.trim();
  }
  return null;
}

// Autenticacao JWT opcional: espectadores sem token podem acompanhar leiloes;
// se um token for enviado, ele deve ser valido.
io.use((socket, next) => {
  const token = extractHandshakeToken(socket);
  if (!token) {
    socket.data.usuario = null;
    return next();
  }

  try {
    const decoded = jwt.verify(token, JWT_SECRET, { algorithms: ['HS256'] });
    const id = Number(decoded.id);
    if (!Number.isInteger(id) || id <= 0 || typeof decoded.apelido !== 'string') {
      return next(new Error('Token JWT com payload invalido.'));
    }
    socket.data.usuario = { id, apelido: decoded.apelido };
    return next();
  } catch (_err) {
    return next(new Error('Token JWT invalido ou expirado.'));
  }
});

async function handleJoinAuction(socket, payload, ack) {
  const auctionId = parseAuctionId(payload);
  if (!auctionId) {
    const errResp = {
      ok: false,
      erro: 'O campo "auction_id" e obrigatorio e deve ser um inteiro positivo.',
    };
    if (typeof ack === 'function') ack(errResp);
    return;
  }

  const seqSpec = parseAfterSequence(payload);
  if (seqSpec.invalid) {
    const errResp = {
      ok: false,
      erro: 'O campo "after_sequence" deve ser um inteiro maior ou igual a zero.',
    };
    if (typeof ack === 'function') ack(errResp);
    return;
  }

  const room = auctionRoomName(auctionId);
  await socket.join(room);
  updateRoomGauge();

  logger.info('Cliente entrou na sala do leilao', {
    socket_id: socket.id,
    room,
    auction_id: auctionId,
    usuario_id: socket.data.usuario ? socket.data.usuario.id : null,
    after_sequence: seqSpec.provided ? seqSpec.value : null,
  });

  let replay = null;
  if (seqSpec.provided) {
    try {
      replay = await getReplayAfterSequence(auctionId, seqSpec.value);
      notificacoesReplaysTotal.inc({ resultado: 'ok' });
      if (replay.eventos.length > 0) {
        notificacoesReplayEventosTotal.inc(replay.eventos.length);
      }
    } catch (err) {
      notificacoesReplaysTotal.inc({ resultado: 'erro' });
      logger.error('Falha ao executar replay ao entrar na sala', {
        socket_id: socket.id,
        auction_id: auctionId,
        after_sequence: seqSpec.value,
        err,
      });
      const errResp = {
        ok: false,
        erro: 'Falha ao recuperar historico de eventos do leilao.',
      };
      if (typeof ack === 'function') ack(errResp);
      return;
    }
  }

  const response = {
    ok: true,
    replica: logger.REPLICA_ID,
    room,
    auction_id: auctionId,
    leilao_id: auctionId,
    ...(replay
      ? {
          after_sequence: replay.after_sequence,
          ultima_sequencia: replay.ultima_sequencia,
          eventos: replay.eventos,
          leilao_encerrado: replay.leilao_encerrado,
        }
      : {}),
  };

  if (typeof ack === 'function') {
    ack(response);
  } else if (replay) {
    socket.emit('replay_eventos', response);
  }
}

async function handleLeaveAuction(socket, payload, ack) {
  const auctionId = parseAuctionId(payload);
  if (!auctionId) {
    if (typeof ack === 'function') {
      ack({
        ok: false,
        erro: 'O campo "auction_id" e obrigatorio e deve ser um inteiro positivo.',
      });
    }
    return;
  }

  const room = auctionRoomName(auctionId);
  await socket.leave(room);
  updateRoomGauge();

  logger.info('Cliente saiu da sala do leilao', {
    socket_id: socket.id,
    room,
    auction_id: auctionId,
  });

  if (typeof ack === 'function') {
    ack({
      ok: true,
      replica: logger.REPLICA_ID,
      room,
      auction_id: auctionId,
      leilao_id: auctionId,
    });
  }
}

async function handleReplayEvents(socket, payload, ack) {
  const auctionId = parseAuctionId(payload);
  if (!auctionId) {
    notificacoesReplaysTotal.inc({ resultado: 'invalido' });
    const errResp = {
      ok: false,
      erro: 'O campo "auction_id" e obrigatorio e deve ser um inteiro positivo.',
    };
    if (typeof ack === 'function') ack(errResp);
    return;
  }

  const seqSpec = parseAfterSequence(payload);
  if (seqSpec.invalid) {
    notificacoesReplaysTotal.inc({ resultado: 'invalido' });
    const errResp = {
      ok: false,
      erro: 'O campo "after_sequence" deve ser um inteiro maior ou igual a zero.',
    };
    if (typeof ack === 'function') ack(errResp);
    return;
  }

  const afterSequence = seqSpec.provided ? seqSpec.value : 0;

  try {
    const replay = await getReplayAfterSequence(auctionId, afterSequence);
    notificacoesReplaysTotal.inc({ resultado: 'ok' });
    if (replay.eventos.length > 0) {
      notificacoesReplayEventosTotal.inc(replay.eventos.length);
    }

    const response = {
      ok: true,
      replica: logger.REPLICA_ID,
      ...replay,
    };

    logger.info('Replay de eventos atendido', {
      socket_id: socket.id,
      auction_id: auctionId,
      after_sequence: afterSequence,
      quantidade_eventos: replay.eventos.length,
      encerrado: Boolean(replay.leilao_encerrado),
    });

    if (typeof ack === 'function') {
      ack(response);
    } else {
      socket.emit('replay_eventos', response);
    }
  } catch (err) {
    notificacoesReplaysTotal.inc({ resultado: 'erro' });
    logger.error('Erro ao atender solicitacao de replay de eventos', {
      socket_id: socket.id,
      auction_id: auctionId,
      after_sequence: afterSequence,
      err,
    });
    const errResp = {
      ok: false,
      erro: 'Falha ao recuperar historico de eventos do leilao.',
    };
    if (typeof ack === 'function') ack(errResp);
  }
}

io.on('connection', (socket) => {
  websocketConexoesTotal.inc();
  websocketConexoesAtivasGauge.set(io.engine.clientsCount);

  logger.info('Cliente WebSocket conectado', {
    socket_id: socket.id,
    usuario_id: socket.data.usuario ? socket.data.usuario.id : null,
    apelido: socket.data.usuario ? socket.data.usuario.apelido : null,
    conexoes_ativas: io.engine.clientsCount,
  });

  socket.emit('conectado', {
    replica: logger.REPLICA_ID,
    socket_id: socket.id,
    usuario: socket.data.usuario || null,
  });

  socket.on('join_auction', (payload, ack) => {
    handleJoinAuction(socket, payload, ack);
  });
  socket.on('entrar_leilao', (payload, ack) => {
    handleJoinAuction(socket, payload, ack);
  });

  socket.on('leave_auction', (payload, ack) => {
    handleLeaveAuction(socket, payload, ack);
  });
  socket.on('sair_leilao', (payload, ack) => {
    handleLeaveAuction(socket, payload, ack);
  });

  socket.on('replay_events', (payload, ack) => {
    handleReplayEvents(socket, payload, ack);
  });
  socket.on('reenviar_eventos', (payload, ack) => {
    handleReplayEvents(socket, payload, ack);
  });

  socket.on('disconnect', (reason) => {
    websocketDesconexoesTotal.inc({ motivo: reason || 'desconhecido' });
    websocketConexoesAtivasGauge.set(io.engine.clientsCount);
    updateRoomGauge();

    logger.info('Cliente WebSocket desconectado', {
      socket_id: socket.id,
      reason,
      conexoes_ativas: io.engine.clientsCount,
    });
  });
});

async function handleBrokerEvent(routingKey, payload) {
  const eventType = payload && payload.evento ? payload.evento : routingKey;
  notificacoesRecebidasTotal.inc({ evento: eventType });

  const auctionId = Number(
    payload && payload.leilao_id !== undefined ? payload.leilao_id : payload && payload.auction_id
  );
  if (!Number.isInteger(auctionId) || auctionId <= 0) {
    logger.warn('Evento recebido sem leilao_id valido; ignorado', {
      routing_key: routingKey,
      event_type: eventType,
    });
    return;
  }

  const room = auctionRoomName(auctionId);

  if (eventType === 'lance.aceito') {
    // Atualiza cache Redis de forma idempotente para replay imediato em E2
    cacheBidEvent(auctionId, payload).catch((err) => {
      logger.warn('Falha ao gravar cache Redis do evento lance.aceito', {
        auction_id: auctionId,
        sequencia: payload.sequencia,
        err,
      });
    });

    io.to(room).emit('lance.aceito', payload);
    notificacoesEmitidasTotal.inc({ evento: 'lance.aceito' });

    const roomSockets = io.sockets.adapter.rooms.get(room);
    logger.info('Evento lance.aceito difundido para sala', {
      room,
      auction_id: auctionId,
      sequencia: payload.sequencia,
      valor: payload.valor,
      clientes_na_sala: roomSockets ? roomSockets.size : 0,
    });
    return;
  }

  if (eventType === 'leilao.encerrado') {
    cacheClosedEvent(auctionId, payload).catch((err) => {
      logger.warn('Falha ao gravar cache Redis do evento leilao.encerrado', {
        auction_id: auctionId,
        err,
      });
    });

    io.to(room).emit('leilao.encerrado', payload);
    notificacoesEmitidasTotal.inc({ evento: 'leilao.encerrado' });

    const roomSockets = io.sockets.adapter.rooms.get(room);
    logger.info('Evento leilao.encerrado difundido para sala', {
      room,
      auction_id: auctionId,
      vencedor_id: payload.vencedor_id,
      valor_final: payload.valor_final,
      clientes_na_sala: roomSockets ? roomSockets.size : 0,
    });
  }
}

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
    logger.error('Healthcheck do notification-service falhou no PostgreSQL', { err });
  }

  try {
    await checkRedisHealth();
  } catch (err) {
    checks.redis = 'error';
    logger.error('Healthcheck do notification-service falhou no Redis', { err });
  }

  const allHealthy =
    checks.postgres === 'ok' && checks.redis === 'ok' && checks.rabbitmq === 'ok';

  serviceUpGauge.set(allHealthy ? 1 : 0);

  return res.status(allHealthy ? 200 : 503).json({
    status: allHealthy ? 'ok' : 'degraded',
    service: logger.SERVICE_NAME,
    replica: logger.REPLICA_ID,
    queue: getQueueName(),
    checks,
    websocket: {
      active_connections: io.engine.clientsCount,
      active_rooms: countActiveAuctionRooms(),
    },
  });
});

app.get('/metrics', async (_req, res) => {
  try {
    websocketConexoesAtivasGauge.set(io.engine.clientsCount);
    updateRoomGauge();
    res.set('Content-Type', register.contentType);
    return res.status(200).send(await register.metrics());
  } catch (err) {
    logger.error('Erro ao gerar metricas Prometheus no notification-service', { err });
    return res.status(500).end();
  }
});

app.use((_req, res) => {
  res.status(404).json({
    erro: 'Rota nao encontrada',
    servico: logger.SERVICE_NAME,
  });
});

async function start() {
  await checkPgHealth();
  await checkRedisHealth();
  await startConsumer(handleBrokerEvent);

  server.listen(PORT, '0.0.0.0', () => {
    logger.info('notification-service iniciado', {
      port: PORT,
      replica: logger.REPLICA_ID,
      queue: getQueueName(),
      transports: ['websocket'],
    });
  });
}

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info('Encerrando notification-service', { signal, replica: logger.REPLICA_ID });

  await stopConsumer().catch((err) => logger.error('Erro ao encerrar RabbitMQ', { err }));
  await new Promise((resolve) => io.close(resolve));
  await new Promise((resolve) => server.close(resolve));
  await closeRedis().catch((err) => logger.error('Erro ao encerrar Redis', { err }));
  await closePool().catch((err) => logger.error('Erro ao encerrar PostgreSQL', { err }));
  process.exit(0);
}

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    shutdown(sig);
  });
}

start().catch((err) => {
  logger.error('Falha fatal ao iniciar notification-service', { err });
  process.exit(1);
});
