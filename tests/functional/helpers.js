'use strict';

const { execFileSync } = require('node:child_process');
const path = require('node:path');
const { io: ioClient } = require('socket.io-client');

const PROJECT_ROOT = path.resolve(__dirname, '../..');
const BASE_URL = process.env.BASE_URL || 'http://localhost:80';
const POSTGRES_USER = process.env.POSTGRES_USER || 'leilao';
const POSTGRES_DB = process.env.POSTGRES_DB || 'leiloes';

/**
 * Gera um IP público simulado único para cada participante virtual.
 * Como o NGINX extrai o IP real de CF-Connecting-IP para aplicar rate limiting,
 * isso garante que cada usuário virtual tenha seu próprio bucket de taxa (como
 * ocorre na demonstração real via Cloudflare Tunnel), evitando falso 429 global.
 */
function makeClientIp(index) {
  const n = Math.max(1, Number(index) || 1);
  const b2 = 64 + (Math.floor(n / 65025) % 60);
  const b3 = Math.floor(n / 255) % 255;
  const b4 = (n % 254) + 1;
  return `100.${b2}.${b3}.${b4}`;
}

async function apiRequest(routePath, { method = 'GET', body, token, clientIp, headers = {} } = {}) {
  const url = `${BASE_URL}${routePath}`;
  const reqHeaders = {
    Accept: 'application/json',
    ...headers,
  };
  if (body !== undefined) {
    reqHeaders['Content-Type'] = 'application/json';
  }
  if (token) {
    reqHeaders.Authorization = `Bearer ${token}`;
  }
  if (clientIp) {
    reqHeaders['CF-Connecting-IP'] = clientIp;
  }

  const started = performance.now();
  const res = await fetch(url, {
    method,
    headers: reqHeaders,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const durationMs = performance.now() - started;

  const rawText = await res.text();
  let parsed = null;
  if (rawText) {
    try {
      parsed = JSON.parse(rawText);
    } catch (_err) {
      parsed = rawText;
    }
  }

  return {
    status: res.status,
    ok: res.ok,
    headers: res.headers,
    body: parsed,
    rawText,
    durationMs,
  };
}

let userCounter = 1;

async function loginUser(apelidoPrefix = 'participante', explicitIp = null) {
  const idx = userCounter++;
  const clientIp = explicitIp || makeClientIp(idx + 1000);
  const uniqueSuffix = `${Date.now().toString(36)}_${idx}`;
  const apelido = `${apelidoPrefix}_${uniqueSuffix}`.slice(0, 95);

  const res = await apiRequest('/api/auth/login', {
    method: 'POST',
    body: { apelido },
    clientIp,
  });

  if (res.status !== 200 || !res.body || !res.body.token) {
    throw new Error(
      `Falha ao autenticar usuário "${apelido}" (HTTP ${res.status}): ${res.rawText}`
    );
  }

  return {
    token: res.body.token,
    usuario: res.body.usuario,
    apelido,
    clientIp,
  };
}

async function createTestAuction(
  token,
  {
    descricao = 'Item de Teste Automatizado',
    preco_inicial = 100.0,
    incremento_minimo = 10.0,
    duracao_segundos = 60,
    abrir_imediatamente = true,
    clientIp = makeClientIp(9999),
  } = {}
) {
  const res = await apiRequest('/api/leiloes', {
    method: 'POST',
    token,
    clientIp,
    body: {
      descricao,
      preco_inicial,
      incremento_minimo,
      duracao_segundos,
      abrir_imediatamente,
    },
  });

  if (res.status !== 201 || !res.body || !res.body.leilao) {
    throw new Error(`Falha ao criar leilão de teste (HTTP ${res.status}): ${res.rawText}`);
  }

  return res.body.leilao;
}

function pgExec(sql) {
  return execFileSync(
    'docker',
    [
      'compose',
      'exec',
      '-T',
      'postgres',
      'psql',
      '-X',
      '-q',
      '-t',
      '-A',
      '-v',
      'ON_ERROR_STOP=1',
      '-U',
      POSTGRES_USER,
      '-d',
      POSTGRES_DB,
      '-c',
      sql,
    ],
    {
      cwd: PROJECT_ROOT,
      encoding: 'utf8',
    }
  ).trim();
}

function pgQueryJson(selectSql) {
  const wrapped = `SELECT COALESCE(json_agg(t), '[]'::json) FROM (${selectSql}) t;`;
  const out = pgExec(wrapped);
  return out ? JSON.parse(out) : [];
}

function redisExec(redisArgs) {
  return execFileSync(
    'docker',
    ['compose', 'exec', '-T', 'redis', 'redis-cli', ...redisArgs],
    {
      cwd: PROJECT_ROOT,
      encoding: 'utf8',
    }
  ).trim();
}

/**
 * Posiciona inicio, fim_original e fim de um leilão aberto (no PostgreSQL e no Redis)
 * para testar de forma determinística o teto máximo de 5 minutos (fim_original + 300s)
 * sem alterar a regra de negócio configurada nos contêineres.
 */
function setAuctionCapWindow(
  auctionId,
  { remainingFimSec = 10, remainingCapSec = 15, maxExtensionSec = 300 } = {}
) {
  const elapsedSinceOrigSec = maxExtensionSec - remainingCapSec;
  const inicioOffsetSec = Math.max(elapsedSinceOrigSec + 30, 60);

  const rawJson = pgExec(`
    WITH updated AS (
      UPDATE leiloes
      SET inicio = NOW() - (${inicioOffsetSec} * INTERVAL '1 second'),
          fim_original = NOW() - (${elapsedSinceOrigSec} * INTERVAL '1 second'),
          fim = NOW() + (${remainingFimSec} * INTERVAL '1 second')
      WHERE id = ${Number(auctionId)}
      RETURNING
        id,
        (EXTRACT(EPOCH FROM inicio) * 1000)::BIGINT AS inicio_ms,
        (EXTRACT(EPOCH FROM fim_original) * 1000)::BIGINT AS fim_original_ms,
        (EXTRACT(EPOCH FROM fim) * 1000)::BIGINT AS fim_ms
    )
    SELECT COALESCE(json_agg(updated), '[]'::json) FROM updated;
  `);
  const rows = rawJson ? JSON.parse(rawJson) : [];

  if (!rows.length) {
    throw new Error(`Leilão ${auctionId} não encontrado para ajuste de janela de cap.`);
  }

  const updated = rows[0];
  redisExec([
    'HSET',
    `leilao:${auctionId}`,
    'inicio',
    String(updated.inicio_ms),
    'fim_original',
    String(updated.fim_original_ms),
    'fim',
    String(updated.fim_ms),
  ]);
  redisExec(['ZADD', 'leiloes:encerramento', String(updated.fim_ms), String(auctionId)]);

  return updated;
}

function connectSocket({ token = null, clientIp = makeClientIp(8888), reconnection = true } = {}) {
  return new Promise((resolve, reject) => {
    const socket = ioClient(BASE_URL, {
      path: '/socket.io',
      transports: ['websocket'],
      forceNew: true,
      reconnection,
      reconnectionDelay: 150,
      reconnectionDelayMax: 500,
      timeout: 8000,
      auth: token ? { token } : {},
      extraHeaders: clientIp ? { 'CF-Connecting-IP': clientIp } : {},
    });

    const timer = setTimeout(() => {
      socket.close();
      reject(new Error('Timeout ao conectar cliente Socket.IO via NGINX.'));
    }, 8000);

    socket.once('connect', () => {
      clearTimeout(timer);

      const joinAuction = (payload) =>
        new Promise((resJoin, rejJoin) => {
          const ackTimer = setTimeout(
            () => rejJoin(new Error('Timeout aguardando ACK de join_auction')),
            5000
          );
          socket.emit('join_auction', payload, (resp) => {
            clearTimeout(ackTimer);
            resJoin(resp);
          });
        });

      const replayEvents = (payload) =>
        new Promise((resReplay, rejReplay) => {
          const ackTimer = setTimeout(
            () => rejReplay(new Error('Timeout aguardando ACK de replay_events')),
            5000
          );
          socket.emit('replay_events', payload, (resp) => {
            clearTimeout(ackTimer);
            resReplay(resp);
          });
        });

      const disconnect = () =>
        new Promise((resDisc) => {
          if (!socket.connected) {
            socket.close();
            resDisc();
            return;
          }
          socket.once('disconnect', () => resDisc());
          socket.close();
        });

      resolve({ socket, joinAuction, replayEvents, disconnect });
    });

    socket.once('connect_error', (err) => {
      clearTimeout(timer);
      socket.close();
      reject(err);
    });
  });
}

async function waitForCondition(
  fn,
  { timeoutMs = 10000, intervalMs = 150, description = 'condição assíncrona' } = {}
) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = null;

  while (Date.now() < deadline) {
    try {
      const value = await fn();
      if (value) {
        return value;
      }
    } catch (err) {
      lastErr = err;
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }

  const suffix = lastErr ? ` (último erro: ${lastErr.message})` : '';
  throw new Error(`Timeout (${timeoutMs}ms) aguardando ${description}${suffix}`);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

module.exports = {
  PROJECT_ROOT,
  BASE_URL,
  makeClientIp,
  apiRequest,
  loginUser,
  createTestAuction,
  pgExec,
  pgQueryJson,
  redisExec,
  setAuctionCapWindow,
  connectSocket,
  waitForCondition,
  sleep,
};
