'use strict';

const client = require('prom-client');
const { SERVICE_NAME, REPLICA_ID } = require('./logger');

const register = new client.Registry();
register.setDefaultLabels({
  service: SERVICE_NAME,
  replica: REPLICA_ID,
});

client.collectDefaultMetrics({ register });

const serviceUpGauge = new client.Gauge({
  name: 'service_up',
  help: 'Indicador de disponibilidade do servico (1 = saudavel, 0 = degradado)',
  registers: [register],
});
serviceUpGauge.set(1);

const httpRequestsTotal = new client.Counter({
  name: 'http_requests_total',
  help: 'Total de requisicoes HTTP processadas',
  labelNames: ['method', 'route', 'status_code'],
  registers: [register],
});

const httpRequestDurationSeconds = new client.Histogram({
  name: 'http_request_duration_seconds',
  help: 'Duracao das requisicoes HTTP em segundos',
  labelNames: ['method', 'route', 'status_code'],
  buckets: [0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [register],
});

const websocketConexoesAtivasGauge = new client.Gauge({
  name: 'websocket_conexoes_ativas',
  help: 'Numero atual de conexoes WebSocket (Socket.IO) ativas nesta replica',
  registers: [register],
});
websocketConexoesAtivasGauge.set(0);

const websocketSalasAtivasGauge = new client.Gauge({
  name: 'websocket_salas_ativas',
  help: 'Numero atual de salas de leilao (auction:{id}) com ao menos um cliente nesta replica',
  registers: [register],
});
websocketSalasAtivasGauge.set(0);

const websocketConexoesTotal = new client.Counter({
  name: 'websocket_conexoes_total',
  help: 'Total acumulado de conexoes WebSocket aceitas nesta replica',
  registers: [register],
});

const websocketDesconexoesTotal = new client.Counter({
  name: 'websocket_desconexoes_total',
  help: 'Total acumulado de desconexoes WebSocket por motivo',
  labelNames: ['motivo'],
  registers: [register],
});

const notificacoesRecebidasTotal = new client.Counter({
  name: 'notificacoes_eventos_recebidos_total',
  help: 'Total de eventos recebidos da fila exclusiva do RabbitMQ',
  labelNames: ['evento'],
  registers: [register],
});

const notificacoesEmitidasTotal = new client.Counter({
  name: 'notificacoes_eventos_emitidos_total',
  help: 'Total de eventos difundidos para salas Socket.IO',
  labelNames: ['evento'],
  registers: [register],
});

const notificacoesReplaysTotal = new client.Counter({
  name: 'notificacoes_replays_total',
  help: 'Total de solicitacoes de reenvio de eventos apos sequencia N',
  labelNames: ['resultado'],
  registers: [register],
});

const notificacoesReplayEventosTotal = new client.Counter({
  name: 'notificacoes_replay_eventos_enviados_total',
  help: 'Total de eventos reenviados em operacoes de replay por sequencia',
  registers: [register],
});

function resolveRouteLabel(req) {
  if (req.route && req.route.path) {
    const base = req.baseUrl || '';
    return `${base}${req.route.path}`;
  }
  if (req.path === '/health' || req.path === '/metrics') {
    return req.path;
  }
  return 'unmatched';
}

function metricsMiddleware(req, res, next) {
  if (req.path === '/metrics') {
    return next();
  }

  const endTimer = httpRequestDurationSeconds.startTimer();
  res.on('finish', () => {
    const route = resolveRouteLabel(req);
    const labels = {
      method: req.method,
      route,
      status_code: String(res.statusCode),
    };
    httpRequestsTotal.inc(labels);
    endTimer(labels);
  });

  return next();
}

module.exports = {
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
};
