'use strict';

const { Pool } = require('pg');
const logger = require('./logger');

const DATABASE_URL =
  process.env.DATABASE_URL || 'postgresql://leilao:leilao_secret@postgres:5432/leiloes';

const pool = new Pool({
  connectionString: DATABASE_URL,
  max: Number(process.env.PG_POOL_MAX || 10),
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 5000,
});

pool.on('error', (err) => {
  logger.error('Erro inesperado em cliente ocioso do pool PostgreSQL', { err });
});

async function findOrCreateUserByApelido(apelido) {
  const existing = await pool.query(
    'SELECT id, apelido, criado_em FROM usuarios WHERE apelido = $1 LIMIT 1',
    [apelido]
  );

  if (existing.rowCount > 0) {
    return { usuario: existing.rows[0], criado: false };
  }

  const upsert = await pool.query(
    `WITH inserido AS (
       INSERT INTO usuarios (apelido)
       VALUES ($1)
       ON CONFLICT (apelido) DO NOTHING
       RETURNING id, apelido, criado_em, TRUE AS recem_criado
     )
     SELECT id, apelido, criado_em, recem_criado FROM inserido
     UNION ALL
     SELECT id, apelido, criado_em, FALSE AS recem_criado
     FROM usuarios
     WHERE apelido = $1
     LIMIT 1`,
    [apelido]
  );

  const row = upsert.rows[0];
  return {
    usuario: {
      id: row.id,
      apelido: row.apelido,
      criado_em: row.criado_em,
    },
    criado: Boolean(row.recem_criado),
  };
}

async function findUserById(id) {
  const res = await pool.query(
    'SELECT id, apelido, criado_em FROM usuarios WHERE id = $1 LIMIT 1',
    [id]
  );
  return res.rowCount > 0 ? res.rows[0] : null;
}

async function checkHealth() {
  await pool.query('SELECT 1');
}

async function closePool() {
  await pool.end();
}

module.exports = {
  pool,
  findOrCreateUserByApelido,
  findUserById,
  checkHealth,
  closePool,
};
