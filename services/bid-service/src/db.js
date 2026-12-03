'use strict';

const { Pool } = require('pg');
const logger = require('./logger');

const DATABASE_URL =
  process.env.DATABASE_URL || 'postgresql://leilao:leilao_secret@postgres:5432/leiloes';

const pool = new Pool({
  connectionString: DATABASE_URL,
  max: Number(process.env.PG_POOL_MAX || 25),
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 5000,
});

pool.on('error', (err) => {
  logger.error('Erro inesperado em cliente ocioso do pool PostgreSQL', { err });
});

const USER_CACHE_TTL_MS = 5000;
const verifiedUserCache = new Map();

/**
 * Confirma que o par (id, apelido) do JWT existe e corresponde ao registro atual
 * em PostgreSQL, evitando violacoes de FK no persistence-worker ou colisao de IDs
 * apos resets de banco. Positivos sao cacheados brevemente por replica para nao
 * adicionar contencao no caminho critico de E2.
 */
async function verifyUserIdentity(id, apelido) {
  const userId = Number(id);
  if (!Number.isInteger(userId) || userId <= 0 || typeof apelido !== 'string') {
    return false;
  }

  const now = Date.now();
  const cached = verifiedUserCache.get(userId);
  if (cached && cached.expiresAt > now) {
    return cached.apelido === apelido;
  }

  const res = await pool.query('SELECT apelido FROM usuarios WHERE id = $1 LIMIT 1', [userId]);
  if (res.rowCount === 0 || res.rows[0].apelido !== apelido) {
    verifiedUserCache.delete(userId);
    return false;
  }

  verifiedUserCache.set(userId, {
    apelido: res.rows[0].apelido,
    expiresAt: now + USER_CACHE_TTL_MS,
  });
  return true;
}

async function checkHealth() {
  await pool.query('SELECT 1');
}

async function closePool() {
  await pool.end();
}

module.exports = {
  pool,
  verifyUserIdentity,
  checkHealth,
  closePool,
};
