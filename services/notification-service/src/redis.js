'use strict';

const Redis = require('ioredis');
const logger = require('./logger');

const REDIS_URL = process.env.REDIS_URL || 'redis://redis:6379';
const EVENT_CACHE_TTL_SECONDS = Number(process.env.EVENT_CACHE_TTL_SECONDS || 86400);

const redis = new Redis(REDIS_URL, {
  maxRetriesPerRequest: 3,
  enableReadyCheck: true,
});

redis.on('error', (err) => {
  logger.error('Erro na conexao com o Redis no notification-service', { err });
});

redis.on('connect', () => {
  logger.info('Conectado ao Redis no notification-service');
});

function auctionEventsKey(auctionId) {
  return `leilao:${auctionId}:eventos`;
}

function auctionClosedKey(auctionId) {
  return `leilao:${auctionId}:encerrado`;
}

async function cacheBidEvent(auctionId, payload) {
  if (!Number.isInteger(auctionId) || auctionId <= 0) return;
  const seq = Number(payload && payload.sequencia);
  if (!Number.isInteger(seq) || seq <= 0) return;

  const key = auctionEventsKey(auctionId);
  await redis
    .pipeline()
    .hset(key, String(seq), JSON.stringify(payload))
    .expire(key, EVENT_CACHE_TTL_SECONDS)
    .exec();
}

async function cacheClosedEvent(auctionId, payload) {
  if (!Number.isInteger(auctionId) || auctionId <= 0) return;
  const key = auctionClosedKey(auctionId);
  await redis.set(key, JSON.stringify(payload), 'EX', EVENT_CACHE_TTL_SECONDS);
}

async function getCachedBidsAfterSequence(auctionId, afterSequence) {
  const key = auctionEventsKey(auctionId);
  const rawMap = await redis.hgetall(key);
  if (!rawMap) return [];

  const events = [];
  for (const [seqStr, jsonStr] of Object.entries(rawMap)) {
    const seq = Number(seqStr);
    if (!Number.isInteger(seq) || seq <= afterSequence) continue;
    try {
      const parsed = JSON.parse(jsonStr);
      events.push(parsed);
    } catch (err) {
      logger.warn('Evento malformado ignorado no cache Redis de replay', {
        auction_id: auctionId,
        sequencia: seq,
        err,
      });
    }
  }

  events.sort((a, b) => Number(a.sequencia) - Number(b.sequencia));
  return events;
}

async function getCachedClosedEvent(auctionId) {
  const raw = await redis.get(auctionClosedKey(auctionId));
  if (!raw) return null;
  try {
    return JSON.parse(raw);
  } catch (_err) {
    return null;
  }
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
  cacheBidEvent,
  cacheClosedEvent,
  getCachedBidsAfterSequence,
  getCachedClosedEvent,
  checkHealth,
  closeRedis,
};
