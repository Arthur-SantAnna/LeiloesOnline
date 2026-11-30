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
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [register],
});

const leiloesCriadosTotal = new client.Counter({
  name: 'leiloes_criados_total',
  help: 'Total de leiloes criados',
  registers: [register],
});

const leiloesAbertosTotal = new client.Counter({
  name: 'leiloes_abertos_total',
  help: 'Total de leiloes abertos e carregados no Redis',
  registers: [register],
});

const leiloesEncerradosTotal = new client.Counter({
  name: 'leiloes_encerrados_total',
  help: 'Total de leiloes encerrados',
  labelNames: ['motivo', 'com_vencedor'],
  registers: [register],
});

const leiloesAtivosGauge = new client.Gauge({
  name: 'leiloes_ativos_gauge',
  help: 'Quantidade atual de leiloes abertos monitorados no ZSET de encerramento',
  registers: [register],
});

const schedulerCiclosTotal = new client.Counter({
  name: 'scheduler_ciclos_total',
  help: 'Total de ciclos executados pelo agendador de encerramento',
  labelNames: ['resultado'],
  registers: [register],
});

const schedulerDuracaoSegundos = new client.Histogram({
  name: 'scheduler_duracao_segundos',
  help: 'Duracao de cada ciclo do agendador de encerramento em segundos',
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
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
  leiloesCriadosTotal,
  leiloesAbertosTotal,
  leiloesEncerradosTotal,
  leiloesAtivosGauge,
  schedulerCiclosTotal,
  schedulerDuracaoSegundos,
  metricsMiddleware,
};
