'use strict';

const http = require('node:http');

const SERVICE_NAME = 'notification-service';
const PORT = Number(process.env.PORT || 3004);

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ status: 'ok', service: SERVICE_NAME }));
    return;
  }
  if (req.url === '/metrics') {
    res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4; charset=utf-8' });
    res.end(`# HELP service_up Service health indicator\n# TYPE service_up gauge\nservice_up{service="${SERVICE_NAME}"} 1\n`);
    return;
  }
  res.writeHead(501, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({ erro: 'Serviço em construção (placeholder Fase 1)', servico: SERVICE_NAME }));
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(JSON.stringify({ level: 'info', service: SERVICE_NAME, msg: 'Placeholder iniciado', port: PORT }));
});

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    server.close(() => process.exit(0));
  });
}
