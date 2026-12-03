'use strict';

const { pool } = require('./db');
const logger = require('./logger');
const { formatMoney, toCents, evalPlaceBidLua } = require('./redis');

const ALLOWED_STRATEGIES = new Set(['redis', 'postgres', 'naive']);

const SOFT_CLOSE_WINDOW_SECONDS = Number(process.env.SOFT_CLOSE_WINDOW_SECONDS || 30);
const SOFT_CLOSE_MAX_EXTENSION_SECONDS = Number(
  process.env.SOFT_CLOSE_MAX_EXTENSION_SECONDS || 300
);
const SOFT_CLOSE_WINDOW_MS = Math.round(SOFT_CLOSE_WINDOW_SECONDS * 1000);
const SOFT_CLOSE_MAX_EXTENSION_MS = Math.round(SOFT_CLOSE_MAX_EXTENSION_SECONDS * 1000);

function resolveConfiguredStrategy() {
  const raw = process.env.BID_STRATEGY;
  // Garante que "naive" nunca seja o padrao quando a variavel nao for informada
  const normalized = raw && String(raw).trim().length > 0
    ? String(raw).trim().toLowerCase()
    : 'redis';

  if (!ALLOWED_STRATEGIES.has(normalized)) {
    throw new Error(
      `BID_STRATEGY invalida: "${raw}". Valores suportados: redis | postgres | naive.`
    );
  }

  if (normalized === 'naive') {
    logger.warn(
      'ATENCAO: BID_STRATEGY=naive ativada APENAS para testes comparativos de condicao de corrida. NUNCA utilize em demonstracao ou producao.'
    );
  }

  return normalized;
}

function computeSoftClose(nowMs, currentFimMs, fimOriginalMs) {
  let novoFimMs = currentFimMs;
  let prorrogado = false;

  if (currentFimMs - nowMs < SOFT_CLOSE_WINDOW_MS) {
    const candidateFimMs = Math.min(
      nowMs + SOFT_CLOSE_WINDOW_MS,
      fimOriginalMs + SOFT_CLOSE_MAX_EXTENSION_MS
    );
    if (candidateFimMs > currentFimMs) {
      novoFimMs = candidateFimMs;
      prorrogado = true;
    }
  }

  return { novoFimMs, prorrogado };
}

/**
 * Estrategia E1 (postgres):
 * Transacao unica com bloqueio pessimista (SELECT ... FOR UPDATE) sobre a linha do leilao.
 * Usa o relogio do PostgreSQL (clock_timestamp() avaliado apos adquirir o lock da linha),
 * valida prazo e incremento minimo (invariantes i, ii, iii), aplica soft close atomicamente
 * (invariante vi), gera numero de sequencia monotonico (invariante v), insere em lances e
 * atualiza leiloes antes do COMMIT.
 */
async function executePostgresStrategy({ bidId, auctionId, amount, user }) {
  const amountFormatted = formatMoney(amount);
  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    const lockRes = await client.query(
      `SELECT id,
              status,
              preco_inicial,
              incremento_minimo,
              maior_lance,
              fim,
              fim_original,
              (EXTRACT(EPOCH FROM fim) * 1000)::BIGINT AS fim_ms,
              (EXTRACT(EPOCH FROM fim_original) * 1000)::BIGINT AS fim_original_ms,
              (COALESCE(maior_lance, preco_inicial) + incremento_minimo) AS proximo_lance_minimo,
              ($2::numeric >= COALESCE(maior_lance, preco_inicial) + incremento_minimo) AS valor_valido
       FROM leiloes
       WHERE id = $1
       FOR UPDATE`,
      [auctionId, amountFormatted]
    );

    if (lockRes.rowCount === 0) {
      await client.query('ROLLBACK');
      return {
        outcome: 'rejected',
        statusCode: 404,
        motivo: 'leilão não encontrado',
        metricReason: 'leilao_nao_encontrado',
      };
    }

    const row = lockRes.rows[0];

    if (row.status === 'encerrado') {
      await client.query('ROLLBACK');
      return {
        outcome: 'rejected',
        statusCode: 409,
        motivo: 'leilão encerrado',
        metricReason: 'leilao_encerrado',
        fim: new Date(Number(row.fim_ms)).toISOString(),
      };
    }

    if (row.status !== 'aberto') {
      await client.query('ROLLBACK');
      return {
        outcome: 'rejected',
        statusCode: 409,
        motivo: 'leilão não está aberto',
        metricReason: 'leilao_nao_aberto',
      };
    }

    // Com o lock FOR UPDATE ja adquirido, obtemos o relogio atual do servidor PostgreSQL
    // e a proxima sequencia monotonica do leilao em uma unica consulta indexada.
    const seqClockRes = await client.query(
      `SELECT COALESCE(MAX(sequencia), 0) + 1 AS proxima_sequencia,
              (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS agora_ms
       FROM lances
       WHERE leilao_id = $1`,
      [auctionId]
    );

    const sequencia = Number(seqClockRes.rows[0].proxima_sequencia);
    const agoraMs = Number(seqClockRes.rows[0].agora_ms);
    const fimMs = Number(row.fim_ms);
    const fimOriginalMs = Number(row.fim_original_ms);

    if (agoraMs >= fimMs) {
      await client.query('ROLLBACK');
      return {
        outcome: 'rejected',
        statusCode: 409,
        motivo: 'leilão encerrado',
        metricReason: 'leilao_encerrado',
        fim: new Date(fimMs).toISOString(),
      };
    }

    if (!row.valor_valido) {
      await client.query('ROLLBACK');
      return {
        outcome: 'rejected',
        statusCode: 422,
        motivo: 'valor insuficiente',
        metricReason: 'valor_insuficiente',
        maior_lance: row.maior_lance !== null ? Number(row.maior_lance) : null,
        proximo_lance_minimo: Number(row.proximo_lance_minimo),
      };
    }

    const { novoFimMs, prorrogado } = computeSoftClose(agoraMs, fimMs, fimOriginalMs);

    await client.query(
      `WITH novo_lance AS (
         INSERT INTO lances (id, leilao_id, usuario_id, valor, sequencia, aceito_em)
         VALUES ($1, $2, $3, $4, $5, to_timestamp($6 / 1000.0))
       )
       UPDATE leiloes
       SET maior_lance = $4,
           vencedor_id = $3,
           fim = to_timestamp($7 / 1000.0)
       WHERE id = $2`,
      [bidId, auctionId, user.id, amountFormatted, sequencia, agoraMs, novoFimMs]
    );

    await client.query('COMMIT');

    return {
      outcome: 'accepted',
      sequencia,
      aceitoEmIso: new Date(agoraMs).toISOString(),
      fimIso: new Date(novoFimMs).toISOString(),
      fimOriginalIso: new Date(fimOriginalMs).toISOString(),
      prorrogado,
    };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    if (err && err.code === '23503') {
      return {
        outcome: 'rejected',
        statusCode: 401,
        motivo: 'usuário não encontrado',
        metricReason: 'nao_autenticado',
      };
    }
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Estrategia E2 (redis):
 * Executa um unico script Lua atomico no Redis usando TIME do proprio Redis;
 * valida status/prazo e incremento minimo em centavos; incrementa e retorna a sequencia
 * monotonica; aplica soft close atualizando o Hash do leilao e o ZSET de encerramento.
 */
async function executeRedisStrategy({ auctionId, amount, user }) {
  const amountFormatted = formatMoney(amount);
  const amountCents = toCents(amount);

  const luaRes = await evalPlaceBidLua({
    auctionId,
    amountFormatted,
    amountCents,
    userId: user.id,
    apelido: user.apelido,
    softCloseWindowMs: SOFT_CLOSE_WINDOW_MS,
    softCloseMaxExtensionMs: SOFT_CLOSE_MAX_EXTENSION_MS,
  });

  if (luaRes.code === 'NOT_FOUND') {
    // Leilao nao esta carregado no Redis: consulta PostgreSQL fora do caminho quente
    // para diferenciar 404 (inexistente) de 409 (encerrado ou agendado).
    const pgCheck = await pool.query(
      'SELECT status, fim FROM leiloes WHERE id = $1',
      [auctionId]
    );
    if (pgCheck.rowCount === 0) {
      return {
        outcome: 'rejected',
        statusCode: 404,
        motivo: 'leilão não encontrado',
        metricReason: 'leilao_nao_encontrado',
      };
    }
    const pgRow = pgCheck.rows[0];
    if (pgRow.status === 'encerrado') {
      return {
        outcome: 'rejected',
        statusCode: 409,
        motivo: 'leilão encerrado',
        metricReason: 'leilao_encerrado',
        fim: new Date(pgRow.fim).toISOString(),
      };
    }
    return {
      outcome: 'rejected',
      statusCode: 409,
      motivo: 'leilão não está aberto',
      metricReason: 'leilao_nao_aberto',
    };
  }

  if (luaRes.code === 'CLOSED') {
    return {
      outcome: 'rejected',
      statusCode: 409,
      motivo: 'leilão encerrado',
      metricReason: 'leilao_encerrado',
      fim: luaRes.fimMs ? new Date(luaRes.fimMs).toISOString() : undefined,
    };
  }

  if (luaRes.code === 'INSUFFICIENT') {
    const proximoMinimo = Number((luaRes.minRequiredCents / 100).toFixed(2));
    const maiorLance =
      luaRes.sequencia > 0 && luaRes.maiorLanceStr
        ? Number(luaRes.maiorLanceStr)
        : null;
    return {
      outcome: 'rejected',
      statusCode: 422,
      motivo: 'valor insuficiente',
      metricReason: 'valor_insuficiente',
      maior_lance: maiorLance,
      proximo_lance_minimo: proximoMinimo,
    };
  }

  return {
    outcome: 'accepted',
    sequencia: luaRes.sequencia,
    aceitoEmIso: new Date(luaRes.nowMs).toISOString(),
    fimIso: new Date(luaRes.fimMs).toISOString(),
    fimOriginalIso: new Date(luaRes.fimOriginalMs).toISOString(),
    prorrogado: luaRes.prorrogado,
  };
}

/**
 * Estrategia naive (APENAS para teste comparativo de condicao de corrida):
 * Leitura e escrita em operacoes separadas sem SELECT ... FOR UPDATE e sem script Lua atomico.
 * Permite que duas requisicoes concorrentes leiam o mesmo maior_lance e sequencia e ambas
 * sejam aceitas (lost update / violacao das invariantes i, iii e v).
 */
async function executeNaiveStrategy({ bidId, auctionId, amount, user }) {
  const amountFormatted = formatMoney(amount);

  // 1. Leitura separada sem bloqueio
  const readRes = await pool.query(
    `SELECT l.id,
            l.status,
            l.preco_inicial,
            l.incremento_minimo,
            l.maior_lance,
            l.fim,
            l.fim_original,
            (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS agora_ms,
            (EXTRACT(EPOCH FROM l.fim) * 1000)::BIGINT AS fim_ms,
            (EXTRACT(EPOCH FROM l.fim_original) * 1000)::BIGINT AS fim_original_ms,
            COALESCE((SELECT MAX(b.sequencia) FROM lances b WHERE b.leilao_id = l.id), 0) AS max_seq
     FROM leiloes l
     WHERE l.id = $1`,
    [auctionId]
  );

  if (readRes.rowCount === 0) {
    return {
      outcome: 'rejected',
      statusCode: 404,
      motivo: 'leilão não encontrado',
      metricReason: 'leilao_nao_encontrado',
    };
  }

  const row = readRes.rows[0];

  if (row.status === 'encerrado') {
    return {
      outcome: 'rejected',
      statusCode: 409,
      motivo: 'leilão encerrado',
      metricReason: 'leilao_encerrado',
      fim: new Date(Number(row.fim_ms)).toISOString(),
    };
  }

  if (row.status !== 'aberto') {
    return {
      outcome: 'rejected',
      statusCode: 409,
      motivo: 'leilão não está aberto',
      metricReason: 'leilao_nao_aberto',
    };
  }

  const agoraMs = Number(row.agora_ms);
  const fimMs = Number(row.fim_ms);
  const fimOriginalMs = Number(row.fim_original_ms);

  if (agoraMs >= fimMs) {
    return {
      outcome: 'rejected',
      statusCode: 409,
      motivo: 'leilão encerrado',
      metricReason: 'leilao_encerrado',
      fim: new Date(fimMs).toISOString(),
    };
  }

  const baseCents =
    row.maior_lance !== null ? toCents(row.maior_lance) : toCents(row.preco_inicial);
  const incCents = toCents(row.incremento_minimo);
  const minRequiredCents = baseCents + incCents;
  const bidCents = toCents(amount);

  if (bidCents < minRequiredCents) {
    return {
      outcome: 'rejected',
      statusCode: 422,
      motivo: 'valor insuficiente',
      metricReason: 'valor_insuficiente',
      maior_lance: row.maior_lance !== null ? Number(row.maior_lance) : null,
      proximo_lance_minimo: Number((minRequiredCents / 100).toFixed(2)),
    };
  }

  const sequencia = Number(row.max_seq) + 1;
  const { novoFimMs, prorrogado } = computeSoftClose(agoraMs, fimMs, fimOriginalMs);

  // 2. Escrita separada sem lock (sujeita a condicao de corrida sob concorrencia)
  await pool.query(
    `INSERT INTO lances (id, leilao_id, usuario_id, valor, sequencia, aceito_em)
     VALUES ($1, $2, $3, $4, $5, to_timestamp($6 / 1000.0))`,
    [bidId, auctionId, user.id, amountFormatted, sequencia, agoraMs]
  );

  await pool.query(
    `UPDATE leiloes
     SET maior_lance = $2,
         vencedor_id = $3,
         fim = to_timestamp($4 / 1000.0)
     WHERE id = $1`,
    [auctionId, amountFormatted, user.id, novoFimMs]
  );

  return {
    outcome: 'accepted',
    sequencia,
    aceitoEmIso: new Date(agoraMs).toISOString(),
    fimIso: new Date(novoFimMs).toISOString(),
    fimOriginalIso: new Date(fimOriginalMs).toISOString(),
    prorrogado,
  };
}

async function executeBidStrategy(strategyName, params) {
  if (strategyName === 'postgres') {
    return executePostgresStrategy(params);
  }
  if (strategyName === 'redis') {
    return executeRedisStrategy(params);
  }
  if (strategyName === 'naive') {
    return executeNaiveStrategy(params);
  }
  throw new Error(`Estrategia nao suportada: ${strategyName}`);
}

module.exports = {
  SOFT_CLOSE_WINDOW_SECONDS,
  SOFT_CLOSE_MAX_EXTENSION_SECONDS,
  SOFT_CLOSE_WINDOW_MS,
  SOFT_CLOSE_MAX_EXTENSION_MS,
  computeSoftClose,
  resolveConfiguredStrategy,
  executeBidStrategy,
};
