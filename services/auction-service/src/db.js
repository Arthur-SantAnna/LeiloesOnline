'use strict';

const { Pool } = require('pg');
const logger = require('./logger');

const DATABASE_URL =
  process.env.DATABASE_URL || 'postgresql://leilao:leilao_secret@postgres:5432/leiloes';

const pool = new Pool({
  connectionString: DATABASE_URL,
  max: Number(process.env.PG_POOL_MAX || 15),
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 5000,
});

pool.on('error', (err) => {
  logger.error('Erro inesperado em cliente ocioso do pool PostgreSQL', { err });
});

async function checkHealth() {
  await pool.query('SELECT 1');
}

async function closePool() {
  await pool.end();
}

module.exports = {
  pool,
  checkHealth,
  closePool,
};
