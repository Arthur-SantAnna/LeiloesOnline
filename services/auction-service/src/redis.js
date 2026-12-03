'use strict';

const Redis = require('ioredis');
const logger = require('./logger');

const REDIS_URL = process.env.REDIS_URL || 'redis://redis:6379';
const AUCTION_HASH_PREFIX = 'leilao:';
const CLOSING_ZSET_KEY = 'leiloes:encerramento';

const redis = new Redis(REDIS_URL, {
  maxRetriesPerRequest: 3,
  enableReadyCheck: true,
});

redis.on('error', (err) => {
  logger.error('Erro na conexao com o Redis', { err });
});

redis.on('connect', () => {
  logger.info('Conectado ao Redis');
});

function auctionHashKey(id) {
  return `${AUCTION_HASH_PREFIX}${id}`;
}

function formatMoney(value) {
  return Number(value).toFixed(2);
}

function parseFlatHash(flatArray) {
  const obj = {};
  if (!Array.isArray(flatArray)) return obj;
  for (let i = 0; i < flatArray.length; i += 2) {
    obj[flatArray[i]] = flatArray[i + 1];
  }
  return obj;
}

/**
 * Script Lua 1: obtem TIME do Redis e retorna os IDs de leiloes vencidos no ZSET.
 */
const LUA_FIND_DUE_AUCTIONS = `
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due_ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now_ms, 'LIMIT', 0, tonumber(ARGV[1]))
local total_tracked = redis.call('ZCARD', KEYS[1])
return { tostring(now_ms), tostring(total_tracked), due_ids }
`;

/**
 * Script Lua 2: encerra atomicamente o leilao no Hash do Redis comparando com TIME do Redis.
 * Garante a invariante (ii): nenhum lance aceito apos o encerramento no modo E2.
 */
const LUA_ATOMIC_CLOSE_AUCTION = `
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local force = ARGV[2] == '1'

if redis.call('EXISTS', KEYS[1]) == 0 then
  return { 'NOT_FOUND', tostring(now_ms) }
end

local status = redis.call('HGET', KEYS[1], 'status')
local fim_ms = tonumber(redis.call('HGET', KEYS[1], 'fim') or '0')

if status == 'encerrado' then
  local publicado = redis.call('HGET', KEYS[1], 'evento_encerrado_publicado') or '0'
  local raw = redis.call('HGETALL', KEYS[1])
  return { 'ALREADY_CLOSED', tostring(now_ms), publicado, raw }
end

if (not force) and (now_ms < fim_ms) then
  redis.call('ZADD', KEYS[2], fim_ms, ARGV[1])
  return { 'NOT_EXPIRED', tostring(now_ms), tostring(fim_ms) }
end

if force and now_ms < fim_ms then
  redis.call('HSET', KEYS[1], 'status', 'encerrado', 'fim', tostring(now_ms))
else
  redis.call('HSET', KEYS[1], 'status', 'encerrado')
end

local raw = redis.call('HGETALL', KEYS[1])
return { 'CLOSED_NOW', tostring(now_ms), '0', raw }
`;

async function getRedisTimeMs() {
  const [seconds, microseconds] = await redis.time();
  return Number(seconds) * 1000 + Math.floor(Number(microseconds) / 1000);
}

/**
 * Carrega o estado ativo de um leilao aberto no Redis (Hash + Sorted Set de encerramento).
 */
async function loadOpenAuctionToRedis({
  id,
  descricao,
  preco_inicial,
  maior_lance,
  incremento_minimo,
  lider_id,
  lider_apelido,
  inicio_ms,
  fim_ms,
  fim_original_ms,
  sequencia = 0,
}) {
  const hashKey = auctionHashKey(id);
  const effectiveHighest =
    sequencia > 0 && maior_lance !== null && maior_lance !== undefined
      ? formatMoney(maior_lance)
      : formatMoney(preco_inicial);

  const hashFields = {
    id: String(id),
    descricao: String(descricao),
    preco_inicial: formatMoney(preco_inicial),
    maior_lance: effectiveHighest,
    incremento_minimo: formatMoney(incremento_minimo),
    lider_id: lider_id !== null && lider_id !== undefined ? String(lider_id) : '',
    lider_apelido: lider_apelido ? String(lider_apelido) : '',
    inicio: String(inicio_ms),
    fim: String(fim_ms),
    fim_original: String(fim_original_ms),
    sequencia: String(sequencia),
    status: 'aberto',
    evento_encerrado_publicado: '0',
  };

  const multi = redis.multi();
  multi.hset(hashKey, hashFields);
  multi.zadd(CLOSING_ZSET_KEY, Number(fim_ms), String(id));
  await multi.exec();

  return hashFields;
}

async function findDueAuctions(limit = 50) {
  const result = await redis.eval(
    LUA_FIND_DUE_AUCTIONS,
    1,
    CLOSING_ZSET_KEY,
    String(limit)
  );
  return {
    nowMs: Number(result[0]),
    totalTracked: Number(result[1]),
    dueIds: Array.isArray(result[2]) ? result[2] : [],
  };
}

async function atomicCloseAuctionInRedis(id, { manual = false } = {}) {
  const hashKey = auctionHashKey(id);
  const result = await redis.eval(
    LUA_ATOMIC_CLOSE_AUCTION,
    2,
    hashKey,
    CLOSING_ZSET_KEY,
    String(id),
    manual ? '1' : '0'
  );

  const code = result[0];
  const nowMs = Number(result[1]);

  if (code === 'NOT_FOUND') {
    return { code, nowMs, publicado: false, state: null };
  }

  if (code === 'NOT_EXPIRED') {
    return { code, nowMs, fimMs: Number(result[2]), publicado: false, state: null };
  }

  return {
    code,
    nowMs,
    publicado: result[2] === '1',
    state: parseFlatHash(result[3]),
  };
}

async function syncAuctionScheduleFromPg(id, { fimMs, maiorLance, liderId, liderApelido, sequencia }) {
  const hashKey = auctionHashKey(id);
  const updates = {
    fim: String(fimMs),
    status: 'aberto',
  };
  if (maiorLance !== null && maiorLance !== undefined) {
    updates.maior_lance = formatMoney(maiorLance);
  }
  if (liderId !== null && liderId !== undefined) {
    updates.lider_id = String(liderId);
    updates.lider_apelido = liderApelido ? String(liderApelido) : '';
  }
  if (sequencia !== undefined) {
    updates.sequencia = String(sequencia);
  }

  const multi = redis.multi();
  multi.hset(hashKey, updates);
  multi.zadd(CLOSING_ZSET_KEY, Number(fimMs), String(id));
  await multi.exec();
}

async function finalizeClosedAuctionInRedis(id, finalFields = {}) {
  const hashKey = auctionHashKey(id);
  const multi = redis.multi();
  multi.hset(hashKey, {
    ...finalFields,
    status: 'encerrado',
    evento_encerrado_publicado: '1',
  });
  multi.zrem(CLOSING_ZSET_KEY, String(id));
  await multi.exec();
}

async function removeFromClosingZset(id) {
  await redis.zrem(CLOSING_ZSET_KEY, String(id));
}

async function getAuctionHash(id) {
  const data = await redis.hgetall(auctionHashKey(id));
  return data && Object.keys(data).length > 0 ? data : null;
}

async function getCachedBidEvents(id) {
  const rawMap = await redis.hgetall(`leilao:${id}:eventos`);
  if (!rawMap) return [];
  const events = [];
  for (const [seqStr, jsonStr] of Object.entries(rawMap)) {
    const seq = Number(seqStr);
    if (!Number.isInteger(seq) || seq <= 0) continue;
    try {
      events.push(JSON.parse(jsonStr));
    } catch (_err) {
      // ignora entrada corrompida no cache
    }
  }
  events.sort((a, b) => Number(a.sequencia) - Number(b.sequencia));
  return events;
}

async function getAuctionHashesBatch(ids) {
  if (!ids || ids.length === 0) return new Map();
  const pipeline = redis.pipeline();
  for (const id of ids) {
    pipeline.hgetall(auctionHashKey(id));
  }
  const results = await pipeline.exec();
  const map = new Map();
  ids.forEach((id, idx) => {
    const [err, hash] = results[idx] || [];
    if (!err && hash && Object.keys(hash).length > 0) {
      map.set(Number(id), hash);
    }
  });
  return map;
}

async function getTrackedActiveCount() {
  return redis.zcard(CLOSING_ZSET_KEY);
}

async function checkHealth() {
  const pong = await redis.ping();
  if (pong !== 'PONG') {
    throw new Error(`Resposta inesperada do Redis PING: ${pong}`);
  }
}

async function closeRedis() {
  await redis.quit();
}

module.exports = {
  redis,
  AUCTION_HASH_PREFIX,
  CLOSING_ZSET_KEY,
  auctionHashKey,
  formatMoney,
  getRedisTimeMs,
  loadOpenAuctionToRedis,
  findDueAuctions,
  atomicCloseAuctionInRedis,
  syncAuctionScheduleFromPg,
  finalizeClosedAuctionInRedis,
  removeFromClosingZset,
  getAuctionHash,
  getCachedBidEvents,
  getAuctionHashesBatch,
  getTrackedActiveCount,
  checkHealth,
  closeRedis,
};
