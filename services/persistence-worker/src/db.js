'use strict';

const { Pool } = require('pg');
const logger = require('./logger');

const DATABASE_URL =
  process.env.DATABASE_URL || 'postgresql://leilao:leilao_secret@postgres:5432/leiloes';

const pool = new Pool({
  connectionString: DATABASE_URL,
  max: Number(process.env.PG_POOL_MAX || 20),
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 5000,
});

pool.on('error', (err) => {
  logger.error('Erro inesperado em cliente ocioso do pool PostgreSQL', { err });
});

class UnrecoverableMessageError extends Error {
  constructor(message) {
    super(message);
    this.name = 'UnrecoverableMessageError';
  }
}

const UUID_REGEX =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function validateBidEvent(event) {
  if (!event || typeof event !== 'object') {
    throw new UnrecoverableMessageError('Payload de lance.aceito nao e um objeto JSON.');
  }

  const bidId = String(event.id || event.lance_id || '').trim();
  if (!UUID_REGEX.test(bidId)) {
    throw new UnrecoverableMessageError(`UUID de lance invalido: "${bidId}".`);
  }

  const leilaoId = Number(
    event.auction_id !== undefined ? event.auction_id : event.leilao_id
  );
  if (!Number.isInteger(leilaoId) || leilaoId <= 0) {
    throw new UnrecoverableMessageError(`leilao_id invalido: "${event.leilao_id}".`);
  }

  const usuarioId = Number(event.usuario_id);
  if (!Number.isInteger(usuarioId) || usuarioId <= 0) {
    throw new UnrecoverableMessageError(`usuario_id invalido: "${event.usuario_id}".`);
  }

  const valor = Number(event.valor);
  if (!Number.isFinite(valor) || valor <= 0) {
    throw new UnrecoverableMessageError(`valor invalido: "${event.valor}".`);
  }

  const sequencia = Number(event.sequencia);
  if (!Number.isInteger(sequencia) || sequencia < 1) {
    throw new UnrecoverableMessageError(`sequencia invalida: "${event.sequencia}".`);
  }

  const aceitoEmDate = event.aceito_em ? new Date(event.aceito_em) : new Date();
  if (Number.isNaN(aceitoEmDate.getTime())) {
    throw new UnrecoverableMessageError(`aceito_em invalido: "${event.aceito_em}".`);
  }

  const fimDate = event.fim ? new Date(event.fim) : null;
  if (fimDate && Number.isNaN(fimDate.getTime())) {
    throw new UnrecoverableMessageError(`fim invalido: "${event.fim}".`);
  }

  return {
    bidId,
    leilaoId,
    usuarioId,
    valorFormatted: valor.toFixed(2),
    sequencia,
    aceitoEmIso: aceitoEmDate.toISOString(),
    fimIso: fimDate ? fimDate.toISOString() : null,
  };
}

/**
 * Grava um lance aceito no PostgreSQL de forma idempotente (ON CONFLICT (id) DO NOTHING)
 * e atualiza maior_lance, vencedor_id e fim em leiloes de forma consistente com a maior
 * sequencia ja persistida para o leilao (invariantes iv e v).
 */
async function persistAcceptedBid(rawEvent) {
  const {
    bidId,
    leilaoId,
    usuarioId,
    valorFormatted,
    sequencia,
    aceitoEmIso,
    fimIso,
  } = validateBidEvent(rawEvent);

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const lockRes = await client.query(
      'SELECT id, status, fim FROM leiloes WHERE id = $1 FOR UPDATE',
      [leilaoId]
    );

    if (lockRes.rowCount === 0) {
      await client.query('ROLLBACK');
      logger.warn('Leilao referenciado em lance.aceito nao existe no PostgreSQL; descartando', {
        lance_id: bidId,
        leilao_id: leilaoId,
      });
      return { status: 'leilao_inexistente', inserted: false };
    }

    const insertRes = await client.query(
      `INSERT INTO lances (id, leilao_id, usuario_id, valor, sequencia, aceito_em)
       VALUES ($1, $2, $3, $4, $5, $6::timestamptz)
       ON CONFLICT (id) DO NOTHING
       RETURNING id`,
      [bidId, leilaoId, usuarioId, valorFormatted, sequencia, aceitoEmIso]
    );

    const inserted = insertRes.rowCount > 0;

    // Atualiza a tabela leiloes sempre com base no lance de maior sequencia persistido
    // (evita regressao caso mensagens de replicas diferentes cheguem fora de ordem).
    await client.query(
      `UPDATE leiloes l
       SET maior_lance = top.valor,
           vencedor_id = top.usuario_id,
           fim = CASE
                   WHEN l.status = 'encerrado' OR $2::timestamptz IS NULL THEN l.fim
                   ELSE GREATEST(l.fim, $2::timestamptz)
                 END
       FROM (
         SELECT valor, usuario_id, sequencia
         FROM lances
         WHERE leilao_id = $1
         ORDER BY sequencia DESC, valor DESC
         LIMIT 1
       ) AS top
       WHERE l.id = $1`,
      [leilaoId, fimIso]
    );

    await client.query('COMMIT');

    return {
      status: inserted ? 'inserido' : 'duplicado_idempotente',
      inserted,
      bidId,
      leilaoId,
      sequencia,
    };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    // Violacao de chave estrangeira (ex.: usuario_id inexistente) nao se resolve com requeue
    if (err && err.code === '23503') {
      throw new UnrecoverableMessageError(
        `Violacao de chave estrangeira ao persistir lance ${bidId}: ${err.message}`
      );
    }
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Sincroniza idempotentemente o evento leilao.encerrado no PostgreSQL.
 */
async function persistClosedAuction(rawEvent) {
  if (!rawEvent || typeof rawEvent !== 'object') {
    throw new UnrecoverableMessageError('Payload de leilao.encerrado invalido.');
  }

  const leilaoId = Number(
    rawEvent.leilao_id !== undefined ? rawEvent.leilao_id : rawEvent.auction_id
  );
  if (!Number.isInteger(leilaoId) || leilaoId <= 0) {
    throw new UnrecoverableMessageError(`leilao_id invalido em leilao.encerrado: "${leilaoId}".`);
  }

  const fimDate = rawEvent.fim ? new Date(rawEvent.fim) : null;
  const fimIso = fimDate && !Number.isNaN(fimDate.getTime()) ? fimDate.toISOString() : null;

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const lockRes = await client.query(
      'SELECT id, status, maior_lance, vencedor_id FROM leiloes WHERE id = $1 FOR UPDATE',
      [leilaoId]
    );

    if (lockRes.rowCount === 0) {
      await client.query('ROLLBACK');
      return { status: 'leilao_inexistente' };
    }

    const topRes = await client.query(
      `SELECT valor, usuario_id
       FROM lances
       WHERE leilao_id = $1
       ORDER BY sequencia DESC, valor DESC
       LIMIT 1`,
      [leilaoId]
    );

    const hasPersistedBids = topRes.rowCount > 0;
    const finalValor = hasPersistedBids
      ? topRes.rows[0].valor
      : rawEvent.valor_final !== null && rawEvent.valor_final !== undefined
        ? Number(rawEvent.valor_final).toFixed(2)
        : lockRes.rows[0].maior_lance;
    const finalVencedor = hasPersistedBids
      ? topRes.rows[0].usuario_id
      : rawEvent.vencedor_id !== null && rawEvent.vencedor_id !== undefined
        ? Number(rawEvent.vencedor_id)
        : lockRes.rows[0].vencedor_id;

    await client.query(
      `UPDATE leiloes
       SET status = 'encerrado',
           maior_lance = COALESCE($2, maior_lance),
           vencedor_id = COALESCE($3, vencedor_id),
           fim = COALESCE($4::timestamptz, fim)
       WHERE id = $1`,
      [leilaoId, finalValor, finalVencedor, fimIso]
    );

    await client.query('COMMIT');
    return { status: 'encerrado_sincronizado', leilaoId };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

async function checkHealth() {
  await pool.query('SELECT 1');
}

async function closePool() {
  await pool.end();
}

module.exports = {
  pool,
  UnrecoverableMessageError,
  validateBidEvent,
  persistAcceptedBid,
  persistClosedAuction,
  checkHealth,
  closePool,
};
