'use strict';

const client = require('prom-client');
const { SERVICE_NAME } = require('./logger');

const register = new client.Registry();
register.setDefaultLabels({ service: SERVICE_NAME });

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
  buckets: [0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
  registers: [register],
});

const mensagensConsumidasTotal = new client.Counter({
  name: 'mensagens_consumidas_total',
  help: 'Total de mensagens do RabbitMQ processadas pelo persistence-worker',
  labelNames: ['routing_key', 'resultado'],
  registers: [register],
});

const lancesPersistidosTotal = new client.Counter({
  name: 'lances_persistidos_total',
  help: 'Total de eventos lance.aceito processados no PostgreSQL (inserido vs duplicado_idempotente)',
  labelNames: ['status'],
  registers: [register],
});

const persistenciaDuracaoSegundos = new client.Histogram({
  name: 'persistencia_duracao_segundos',
  help: 'Duracao da transacao de persistencia no PostgreSQL em segundos',
  labelNames: ['routing_key', 'resultado'],
  buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5],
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
  mensagensConsumidasTotal,
  lancesPersistidosTotal,
  persistenciaDuracaoSegundos,
  metricsMiddleware,
};
