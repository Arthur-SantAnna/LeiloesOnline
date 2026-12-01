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

function toCents(value) {
  return Math.round(Number(value) * 100);
}

/**
 * Script Lua atomico para validacao e aceite de lance na Estrategia E2 (Redis).
 *
 * KEYS[1] = leilao:{id} (Hash do estado ativo do leilao)
 * KEYS[2] = leiloes:encerramento (ZSET de horarios de encerramento)
 *
 * ARGV[1] = id do leilao (string)
 * ARGV[2] = valor do lance formatado ("110.00")
 * ARGV[3] = valor do lance em centavos inteiros ("11000")
 * ARGV[4] = usuario_id (string)
 * ARGV[5] = apelido do usuario (string)
 * ARGV[6] = janela de soft close em ms ("30000")
 * ARGV[7] = teto maximo de prorrogacao em ms ("300000")
 */
const LUA_PLACE_BID = `
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if redis.call('EXISTS', KEYS[1]) == 0 then
  return { 'NOT_FOUND', tostring(now_ms) }
end

local vals = redis.call('HMGET', KEYS[1],
  'status', 'fim', 'fim_original', 'preco_inicial',
  'maior_lance', 'incremento_minimo', 'sequencia')

local status = vals[1]
local fim_ms = tonumber(vals[2] or '0')
local fim_orig_ms = tonumber(vals[3] or '0')
local preco_inicial_str = vals[4] or '0'
local maior_lance_str = vals[5] or preco_inicial_str
local inc_min_str = vals[6] or '0'
local seq = tonumber(vals[7] or '0')

if status ~= 'aberto' then
  return { 'CLOSED', tostring(now_ms), tostring(fim_ms), status or '' }
end

if now_ms >= fim_ms then
  return { 'CLOSED', tostring(now_ms), tostring(fim_ms), 'expirado' }
end

local function to_cents(s)
  return math.floor(tonumber(s) * 100 + 0.5)
end

local base_cents
if seq > 0 then
  base_cents = to_cents(maior_lance_str)
else
  base_cents = to_cents(preco_inicial_str)
end

local inc_cents = to_cents(inc_min_str)
local min_required_cents = base_cents + inc_cents
local bid_cents = tonumber(ARGV[3])

if bid_cents < min_required_cents then
  return {
    'INSUFFICIENT',
    tostring(now_ms),
    tostring(min_required_cents),
    maior_lance_str,
    tostring(seq)
  }
end

local window_ms = tonumber(ARGV[6])
local max_ext_ms = tonumber(ARGV[7])
local new_fim_ms = fim_ms
local prorrogado = '0'

if (fim_ms - now_ms) < window_ms then
  local candidate_fim_ms = math.min(now_ms + window_ms, fim_orig_ms + max_ext_ms)
  if candidate_fim_ms > fim_ms then
    new_fim_ms = candidate_fim_ms
    prorrogado = '1'
  end
end

local new_seq = seq + 1

redis.call('HSET', KEYS[1],
  'maior_lance', ARGV[2],
  'lider_id', ARGV[4],
  'lider_apelido', ARGV[5],
  'sequencia', tostring(new_seq),
  'fim', tostring(new_fim_ms)
)
redis.call('ZADD', KEYS[2], new_fim_ms, ARGV[1])

return {
  'ACCEPTED',
  tostring(now_ms),
  tostring(new_seq),
  tostring(new_fim_ms),
  tostring(fim_orig_ms),
  prorrogado
}
`;

async function evalPlaceBidLua({
  auctionId,
  amountFormatted,
  amountCents,
  userId,
  apelido,
  softCloseWindowMs,
  softCloseMaxExtensionMs,
}) {
  const hashKey = auctionHashKey(auctionId);
  const result = await redis.eval(
    LUA_PLACE_BID,
    2,
    hashKey,
    CLOSING_ZSET_KEY,
    String(auctionId),
    amountFormatted,
    String(amountCents),
    String(userId),
    String(apelido),
    String(softCloseWindowMs),
    String(softCloseMaxExtensionMs)
  );

  const code = result[0];
  const nowMs = Number(result[1]);

  if (code === 'NOT_FOUND') {
    return { code, nowMs };
  }

  if (code === 'CLOSED') {
    return {
      code,
      nowMs,
      fimMs: Number(result[2]),
      status: result[3],
    };
  }

  if (code === 'INSUFFICIENT') {
    return {
      code,
      nowMs,
      minRequiredCents: Number(result[2]),
      maiorLanceStr: result[3],
      sequencia: Number(result[4]),
    };
  }

  return {
    code,
    nowMs,
    sequencia: Number(result[2]),
    fimMs: Number(result[3]),
    fimOriginalMs: Number(result[4]),
    prorrogado: result[5] === '1',
  };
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
  toCents,
  evalPlaceBidLua,
  checkHealth,
  closeRedis,
};
