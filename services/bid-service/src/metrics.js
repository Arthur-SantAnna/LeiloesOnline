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
  buckets: [0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [register],
});

const lancesRecebidosTotal = new client.Counter({
  name: 'lances_recebidos_total',
  help: 'Total de lances recebidos pelo bid-service',
  labelNames: ['estrategia'],
  registers: [register],
});

const lancesAceitosTotal = new client.Counter({
  name: 'lances_aceitos_total',
  help: 'Total de lances aceitos e publicados no RabbitMQ',
  labelNames: ['estrategia', 'prorrogado'],
  registers: [register],
});

const lancesRejeitadosTotal = new client.Counter({
  name: 'lances_rejeitados_total',
  help: 'Total de lances rejeitados por estrategia e motivo',
  labelNames: ['estrategia', 'motivo'],
  registers: [register],
});

const lanceProcessamentoDuracaoSegundos = new client.Histogram({
  name: 'lance_processamento_duracao_segundos',
  help: 'Latencia total de processamento de um lance (validacao + publicacao RabbitMQ) em segundos',
  labelNames: ['estrategia', 'resultado'],
  buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [register],
});

const lanceEstrategiaDuracaoSegundos = new client.Histogram({
  name: 'lance_estrategia_duracao_segundos',
  help: 'Latencia isolada de execucao da estrategia de concorrencia (PostgreSQL E1 vs Redis Lua E2) em segundos',
  labelNames: ['estrategia', 'resultado'],
  buckets: [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5],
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
  lancesRecebidosTotal,
  lancesAceitosTotal,
  lancesRejeitadosTotal,
  lanceProcessamentoDuracaoSegundos,
  lanceEstrategiaDuracaoSegundos,
  metricsMiddleware,
};
