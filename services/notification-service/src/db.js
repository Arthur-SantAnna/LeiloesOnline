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

async function getBidsAfterSequence(auctionId, afterSequence) {
  const res = await pool.query(
    `SELECT b.id,
            b.leilao_id,
            b.usuario_id,
            u.apelido,
            b.valor,
            b.sequencia,
            b.aceito_em,
            l.fim,
            l.fim_original
     FROM lances b
     JOIN usuarios u ON u.id = b.usuario_id
     JOIN leiloes l ON l.id = b.leilao_id
     WHERE b.leilao_id = $1
       AND b.sequencia > $2
     ORDER BY b.sequencia ASC`,
    [auctionId, afterSequence]
  );

  return res.rows.map((row) => ({
    evento: 'lance.aceito',
    id: row.id,
    lance_id: row.id,
    auction_id: Number(row.leilao_id),
    leilao_id: Number(row.leilao_id),
    usuario_id: Number(row.usuario_id),
    apelido: row.apelido,
    valor: Number(row.valor),
    sequencia: Number(row.sequencia),
    aceito_em: new Date(row.aceito_em).toISOString(),
    fim: new Date(row.fim).toISOString(),
    fim_original: new Date(row.fim_original).toISOString(),
  }));
}

async function getAuctionSummary(auctionId) {
  const res = await pool.query(
    `SELECT l.id,
            l.descricao,
            l.status,
            l.maior_lance,
            l.vencedor_id,
            u.apelido AS vencedor_apelido,
            l.fim_original,
            l.fim,
            COALESCE((SELECT MAX(b.sequencia) FROM lances b WHERE b.leilao_id = l.id), 0) AS sequencia_final
     FROM leiloes l
     LEFT JOIN usuarios u ON u.id = l.vencedor_id
     WHERE l.id = $1`,
    [auctionId]
  );

  if (res.rowCount === 0) {
    return null;
  }

  const row = res.rows[0];
  return {
    id: Number(row.id),
    descricao: row.descricao,
    status: row.status,
    maior_lance: row.maior_lance !== null ? Number(row.maior_lance) : null,
    vencedor_id: row.vencedor_id !== null ? Number(row.vencedor_id) : null,
    vencedor_apelido: row.vencedor_apelido || null,
    sequencia_final: Number(row.sequencia_final || 0),
    fim_original: new Date(row.fim_original).toISOString(),
    fim: new Date(row.fim).toISOString(),
  };
}

async function checkHealth() {
  await pool.query('SELECT 1');
}

async function closePool() {
  await pool.end();
}

module.exports = {
  pool,
  getBidsAfterSequence,
  getAuctionSummary,
  checkHealth,
  closePool,
};
