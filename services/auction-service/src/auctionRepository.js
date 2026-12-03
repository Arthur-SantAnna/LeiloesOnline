'use strict';

const { pool } = require('./db');
const logger = require('./logger');
const {
  formatMoney,
  getRedisTimeMs,
  loadOpenAuctionToRedis,
  atomicCloseAuctionInRedis,
  syncAuctionScheduleFromPg,
  finalizeClosedAuctionInRedis,
  removeFromClosingZset,
  getAuctionHash,
  getCachedBidEvents,
  getAuctionHashesBatch,
  getTrackedActiveCount,
} = require('./redis');
const { publishEvent } = require('./rabbitmq');
const {
  leiloesCriadosTotal,
  leiloesAbertosTotal,
  leiloesEncerradosTotal,
  leiloesAtivosGauge,
} = require('./metrics');

class HttpError extends Error {
  constructor(statusCode, message) {
    super(message);
    this.name = 'HttpError';
    this.statusCode = statusCode;
  }
}

function serializeAuctionRow(row, redisHash = null) {
  const isOpen = row.status === 'aberto';
  const redisSeq = redisHash ? Number(redisHash.sequencia || 0) : 0;
  const pgSeq = Number(row.sequencia_atual || 0);
  const pgFimMs = new Date(row.fim).getTime();

  let status = row.status;
  let maiorLance = row.maior_lance !== null ? Number(row.maior_lance) : null;
  let liderId = row.vencedor_id !== null ? Number(row.vencedor_id) : null;
  let liderApelido = row.vencedor_apelido || null;
  let sequencia = pgSeq;
  let fimIso = new Date(pgFimMs).toISOString();

  if (isOpen && redisHash) {
    if (redisHash.status === 'encerrado') {
      status = 'encerrado';
    }
    if (redisSeq > pgSeq || (redisSeq === pgSeq && redisSeq > 0 && mayorOrLeaderMissing(maiorLance, liderApelido))) {
      maiorLance = Number(redisHash.maior_lance);
      liderId = redisHash.lider_id ? Number(redisHash.lider_id) : null;
      liderApelido = redisHash.lider_apelido || null;
      sequencia = redisSeq;
    }
    if (redisHash.fim) {
      const redisFimMs = Number(redisHash.fim);
      if (Number.isFinite(redisFimMs)) {
        fimIso = new Date(Math.max(pgFimMs, redisFimMs)).toISOString();
      }
    }
  }

  const precoInicial = Number(row.preco_inicial);
  const incrementoMinimo = Number(row.incremento_minimo);
  const baseMinimo = maiorLance !== null ? maiorLance : precoInicial;
  const proximoLanceMinimo = Number((baseMinimo + incrementoMinimo).toFixed(2));

  return {
    id: Number(row.id),
    descricao: row.descricao,
    preco_inicial: precoInicial,
    incremento_minimo: incrementoMinimo,
    maior_lance: maiorLance,
    proximo_lance_minimo: status === 'aberto' ? proximoLanceMinimo : null,
    lider_id: liderId,
    lider_apelido: liderApelido,
    vencedor_id: status === 'encerrado' ? liderId : null,
    vencedor_apelido: status === 'encerrado' ? liderApelido : null,
    sequencia,
    status,
    inicio: new Date(row.inicio).toISOString(),
    fim_original: new Date(row.fim_original).toISOString(),
    fim: fimIso,
  };
}

function mayorOrLeaderMissing(maiorLance, liderApelido) {
  return maiorLance === null || !liderApelido;
}

function validateEndInput({ duracao_segundos, fim }) {
  if (duracao_segundos !== undefined && duracao_segundos !== null) {
    const duracao = Number(duracao_segundos);
    if (!Number.isFinite(duracao) || duracao <= 0 || duracao > 86400 * 30) {
      throw new HttpError(
        400,
        'O campo "duracao_segundos" deve ser um numero positivo (ate 30 dias).'
      );
    }
    return { mode: 'duration', duracaoSegundos: duracao };
  }

  if (fim !== undefined && fim !== null) {
    const parsed = typeof fim === 'number' ? new Date(fim) : new Date(String(fim));
    if (Number.isNaN(parsed.getTime())) {
      throw new HttpError(
        400,
        'O campo "fim" deve ser uma data ISO-8601 valida ou timestamp em ms.'
      );
    }
    return { mode: 'timestamp', fimIso: parsed.toISOString() };
  }

  return null;
}

async function refreshActiveGauge() {
  try {
    const count = await getTrackedActiveCount();
    leiloesAtivosGauge.set(count);
  } catch (err) {
    logger.warn('Nao foi possivel atualizar gauge de leiloes ativos', { err });
  }
}

async function createAuction(payload) {
  const rawDescricao = payload && payload.descricao;
  if (typeof rawDescricao !== 'string' || rawDescricao.trim().length < 2) {
    throw new HttpError(
      400,
      'O campo "descricao" e obrigatorio e deve ter ao menos 2 caracteres.'
    );
  }
  const descricao = rawDescricao.trim();

  const precoInicial = Number(payload && payload.preco_inicial);
  if (!Number.isFinite(precoInicial) || precoInicial < 0) {
    throw new HttpError(
      400,
      'O campo "preco_inicial" e obrigatorio e deve ser um numero maior ou igual a zero.'
    );
  }

  const incrementoMinimo = Number(payload && payload.incremento_minimo);
  if (!Number.isFinite(incrementoMinimo) || incrementoMinimo <= 0) {
    throw new HttpError(
      400,
      'O campo "incremento_minimo" e obrigatorio e deve ser estritamente maior que zero.'
    );
  }

  const endSpec = validateEndInput({
    duracao_segundos: payload.duracao_segundos,
    fim: payload.fim !== undefined ? payload.fim : payload.fim_original,
  });

  if (!endSpec) {
    throw new HttpError(
      400,
      'Informe "duracao_segundos" ou "fim" para definir o encerramento do leilao.'
    );
  }

  const shouldOpenImmediately =
    payload.abrir_imediatamente === true || payload.status === 'aberto';

  let insertResult;
  if (endSpec.mode === 'duration') {
    insertResult = await pool.query(
      `INSERT INTO leiloes (
         descricao, preco_inicial, incremento_minimo,
         inicio, fim_original, fim, status
       )
       VALUES (
         $1, $2, $3,
         NOW(),
         NOW() + ($4 * INTERVAL '1 second'),
         NOW() + ($4 * INTERVAL '1 second'),
         'agendado'
       )
       RETURNING *`,
      [
        descricao,
        formatMoney(precoInicial),
        formatMoney(incrementoMinimo),
        endSpec.duracaoSegundos,
      ]
    );
  } else {
    const checkFuture = await pool.query('SELECT ($1::timestamptz > NOW()) AS futuro', [
      endSpec.fimIso,
    ]);
    if (!checkFuture.rows[0]?.futuro) {
      throw new HttpError(
        400,
        'O horario "fim" deve estar no futuro em relacao ao relogio do servidor.'
      );
    }

    insertResult = await pool.query(
      `INSERT INTO leiloes (
         descricao, preco_inicial, incremento_minimo,
         inicio, fim_original, fim, status
       )
       VALUES ($1, $2, $3, NOW(), $4::timestamptz, $4::timestamptz, 'agendado')
       RETURNING *`,
      [descricao, formatMoney(precoInicial), formatMoney(incrementoMinimo), endSpec.fimIso]
    );
  }

  const createdRow = insertResult.rows[0];
  leiloesCriadosTotal.inc();

  logger.info('Leilao criado no PostgreSQL', {
    leilao_id: createdRow.id,
    descricao: createdRow.descricao,
    preco_inicial: Number(createdRow.preco_inicial),
    incremento_minimo: Number(createdRow.incremento_minimo),
    status_inicial: 'agendado',
  });

  if (shouldOpenImmediately) {
    return openAuction(
      createdRow.id,
      endSpec.mode === 'duration' ? { duracao_segundos: endSpec.duracaoSegundos } : {}
    );
  }

  return serializeAuctionRow(createdRow);
}

async function openAuction(id, options = {}) {
  const auctionId = Number(id);
  if (!Number.isInteger(auctionId) || auctionId <= 0) {
    throw new HttpError(400, 'ID de leilao invalido.');
  }

  const optionalEndSpec = validateEndInput({
    duracao_segundos: options.duracao_segundos,
    fim: options.fim,
  });

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const lockRes = await client.query(
      `SELECT l.*,
              (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT AS pg_now_ms,
              (EXTRACT(EPOCH FROM l.fim) * 1000)::BIGINT AS pg_fim_ms
       FROM leiloes l
       WHERE l.id = $1
       FOR UPDATE`,
      [auctionId]
    );

    if (lockRes.rowCount === 0) {
      await client.query('ROLLBACK');
      throw new HttpError(404, 'Leilao nao encontrado.');
    }

    const row = lockRes.rows[0];
    if (row.status === 'encerrado') {
      await client.query('ROLLBACK');
      throw new HttpError(409, 'Nao e possivel abrir um leilao ja encerrado.');
    }
    if (row.status === 'aberto') {
      await client.query('ROLLBACK');
      throw new HttpError(409, 'Leilao ja esta aberto.');
    }

    let updateRes;
    if (optionalEndSpec && optionalEndSpec.mode === 'duration') {
      updateRes = await client.query(
        `UPDATE leiloes
         SET status = 'aberto',
             inicio = NOW(),
             fim_original = NOW() + ($2 * INTERVAL '1 second'),
             fim = NOW() + ($2 * INTERVAL '1 second')
         WHERE id = $1
         RETURNING *,
           (EXTRACT(EPOCH FROM inicio) * 1000)::BIGINT AS inicio_ms,
           (EXTRACT(EPOCH FROM fim_original) * 1000)::BIGINT AS fim_original_ms,
           (EXTRACT(EPOCH FROM fim) * 1000)::BIGINT AS fim_ms`,
        [auctionId, optionalEndSpec.duracaoSegundos]
      );
    } else if (optionalEndSpec && optionalEndSpec.mode === 'timestamp') {
      const checkFuture = await client.query('SELECT ($1::timestamptz > NOW()) AS futuro', [
        optionalEndSpec.fimIso,
      ]);
      if (!checkFuture.rows[0]?.futuro) {
        await client.query('ROLLBACK');
        throw new HttpError(
          400,
          'O novo horario "fim" deve estar no futuro em relacao ao relogio do servidor.'
        );
      }
      updateRes = await client.query(
        `UPDATE leiloes
         SET status = 'aberto',
             inicio = NOW(),
             fim_original = $2::timestamptz,
             fim = $2::timestamptz
         WHERE id = $1
         RETURNING *,
           (EXTRACT(EPOCH FROM inicio) * 1000)::BIGINT AS inicio_ms,
           (EXTRACT(EPOCH FROM fim_original) * 1000)::BIGINT AS fim_original_ms,
           (EXTRACT(EPOCH FROM fim) * 1000)::BIGINT AS fim_ms`,
        [auctionId, optionalEndSpec.fimIso]
      );
    } else {
      if (Number(row.pg_fim_ms) <= Number(row.pg_now_ms)) {
        await client.query('ROLLBACK');
        throw new HttpError(
          400,
          'O horario de encerramento programado ja expirou. Informe "duracao_segundos" ou "fim" ao abrir.'
        );
      }
      updateRes = await client.query(
        `UPDATE leiloes
         SET status = 'aberto',
             inicio = NOW()
         WHERE id = $1
         RETURNING *,
           (EXTRACT(EPOCH FROM inicio) * 1000)::BIGINT AS inicio_ms,
           (EXTRACT(EPOCH FROM fim_original) * 1000)::BIGINT AS fim_original_ms,
           (EXTRACT(EPOCH FROM fim) * 1000)::BIGINT AS fim_ms`,
        [auctionId]
      );
    }

    const updated = updateRes.rows[0];

    const redisHash = await loadOpenAuctionToRedis({
      id: updated.id,
      descricao: updated.descricao,
      preco_inicial: updated.preco_inicial,
      maior_lance: null,
      incremento_minimo: updated.incremento_minimo,
      lider_id: null,
      lider_apelido: null,
      inicio_ms: Number(updated.inicio_ms),
      fim_ms: Number(updated.fim_ms),
      fim_original_ms: Number(updated.fim_original_ms),
      sequencia: 0,
    });

    await client.query('COMMIT');

    leiloesAbertosTotal.inc();
    await refreshActiveGauge();

    logger.info('Leilao aberto e carregado no Redis (Hash + ZSET)', {
      leilao_id: updated.id,
      fim: new Date(Number(updated.fim_ms)).toISOString(),
      fim_ms: Number(updated.fim_ms),
    });

    return serializeAuctionRow(updated, redisHash);
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

async function listAuctions({ status } = {}) {
  const allowedStatuses = new Set(['aberto', 'encerrado', 'agendado', 'todos']);
  const normalizedStatus = status ? String(status).toLowerCase() : 'todos';

  if (!allowedStatuses.has(normalizedStatus)) {
    throw new HttpError(
      400,
      'Filtro "status" invalido. Use: aberto, encerrado, agendado ou todos.'
    );
  }

  const params = [];
  let whereClause = '';
  if (normalizedStatus !== 'todos') {
    params.push(normalizedStatus);
    whereClause = 'WHERE l.status = $1';
  }

  const queryRes = await pool.query(
    `SELECT l.*,
            u.apelido AS vencedor_apelido,
            COALESCE(seq.max_seq, 0) AS sequencia_atual
     FROM leiloes l
     LEFT JOIN usuarios u ON u.id = l.vencedor_id
     LEFT JOIN LATERAL (
       SELECT MAX(b.sequencia) AS max_seq
       FROM lances b
       WHERE b.leilao_id = l.id
     ) seq ON TRUE
     ${whereClause}
     ORDER BY
       CASE l.status
         WHEN 'aberto' THEN 1
         WHEN 'agendado' THEN 2
         ELSE 3
       END,
       l.fim ASC,
       l.id DESC`,
    params
  );

  const openIds = queryRes.rows
    .filter((r) => r.status === 'aberto')
    .map((r) => Number(r.id));
  const redisMap = await getAuctionHashesBatch(openIds);
  const serverTimeMs = await getRedisTimeMs();

  const leiloes = queryRes.rows.map((row) =>
    serializeAuctionRow(row, redisMap.get(Number(row.id)) || null)
  );

  return {
    tempo_servidor: new Date(serverTimeMs).toISOString(),
    leiloes,
  };
}

async function getAuctionById(id) {
  const auctionId = Number(id);
  if (!Number.isInteger(auctionId) || auctionId <= 0) {
    throw new HttpError(400, 'ID de leilao invalido.');
  }

  const [auctionRes, bidsRes, cachedBids, serverTimeMs] = await Promise.all([
    pool.query(
      `SELECT l.*,
              u.apelido AS vencedor_apelido,
              COALESCE(seq.max_seq, 0) AS sequencia_atual
       FROM leiloes l
       LEFT JOIN usuarios u ON u.id = l.vencedor_id
       LEFT JOIN LATERAL (
         SELECT MAX(b.sequencia) AS max_seq
         FROM lances b
         WHERE b.leilao_id = l.id
       ) seq ON TRUE
       WHERE l.id = $1`,
      [auctionId]
    ),
    pool.query(
      `SELECT b.id,
              b.leilao_id,
              b.usuario_id,
              u.apelido AS usuario_apelido,
              b.valor,
              b.sequencia,
              b.aceito_em
       FROM lances b
       JOIN usuarios u ON u.id = b.usuario_id
       WHERE b.leilao_id = $1
       ORDER BY b.sequencia ASC`,
      [auctionId]
    ),
    getCachedBidEvents(auctionId).catch(() => []),
    getRedisTimeMs(),
  ]);

  if (auctionRes.rowCount === 0) {
    throw new HttpError(404, 'Leilao nao encontrado.');
  }

  const row = auctionRes.rows[0];
  const redisHash = row.status === 'aberto' ? await getAuctionHash(auctionId) : null;
  const leilao = serializeAuctionRow(row, redisHash);

  // Mescla PostgreSQL (duravel) com cache Redis (eventos recentes em E2 ainda em persistencia)
  const bidsBySeq = new Map();
  for (const b of bidsRes.rows) {
    const seq = Number(b.sequencia);
    bidsBySeq.set(seq, {
      id: b.id,
      leilao_id: Number(b.leilao_id),
      usuario_id: Number(b.usuario_id),
      usuario_apelido: b.usuario_apelido,
      valor: Number(b.valor),
      sequencia: seq,
      aceito_em: new Date(b.aceito_em).toISOString(),
    });
  }
  for (const ev of cachedBids) {
    const seq = Number(ev.sequencia);
    if (!Number.isInteger(seq) || seq <= 0) continue;
    if (!bidsBySeq.has(seq)) {
      bidsBySeq.set(seq, {
        id: ev.id || ev.lance_id,
        leilao_id: auctionId,
        usuario_id: Number(ev.usuario_id),
        usuario_apelido: ev.apelido || ev.usuario_apelido || `Usuario #${ev.usuario_id}`,
        valor: Number(ev.valor),
        sequencia: seq,
        aceito_em: ev.aceito_em,
        prorrogado: Boolean(ev.prorrogado),
      });
    }
  }

  const lances = Array.from(bidsBySeq.values()).sort((a, b) => a.sequencia - b.sequencia);

  return {
    tempo_servidor: new Date(serverTimeMs).toISOString(),
    leilao,
    lances,
  };
}

/**
 * Encerra um leilao de forma atomica no Redis + PostgreSQL e publica leilao.encerrado.
 * Compativel com as duas estrategias de concorrencia (E1 no PostgreSQL e E2 no Redis).
 */
async function closeAuction(id, { manual = false, motivo = 'scheduler' } = {}) {
  const auctionId = Number(id);
  if (!Number.isInteger(auctionId) || auctionId <= 0) {
    throw new HttpError(400, 'ID de leilao invalido.');
  }

  let eventPayloadToPublish = null;
  let finalRedisFields = null;
  let closedFreshly = false;
  let consolidatedRow = null;

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const lockRes = await client.query(
      `SELECT l.*,
              u.apelido AS vencedor_apelido,
              (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS pg_now_ms,
              (EXTRACT(EPOCH FROM l.fim_original) * 1000)::BIGINT AS pg_fim_original_ms,
              (EXTRACT(EPOCH FROM l.fim) * 1000)::BIGINT AS pg_fim_ms,
              COALESCE((SELECT MAX(b.sequencia) FROM lances b WHERE b.leilao_id = l.id), 0) AS pg_seq
       FROM leiloes l
       LEFT JOIN usuarios u ON u.id = l.vencedor_id
       WHERE l.id = $1
       FOR UPDATE OF l`,
      [auctionId]
    );

    if (lockRes.rowCount === 0) {
      await client.query('ROLLBACK');
      await removeFromClosingZset(auctionId);
      if (manual) {
        throw new HttpError(404, 'Leilao nao encontrado.');
      }
      return { status: 'not_found' };
    }

    const row = lockRes.rows[0];

    if (row.status === 'agendado') {
      await client.query('ROLLBACK');
      await removeFromClosingZset(auctionId);
      if (manual) {
        throw new HttpError(409, 'Nao e possivel encerrar um leilao que ainda nao foi aberto.');
      }
      return { status: 'not_open' };
    }

    // Verifica estado atual no Redis antes de marcar encerrado para suportar prorrogações E1
    const currentRedisHash = await getAuctionHash(auctionId);
    const currentRedisSeq = currentRedisHash ? Number(currentRedisHash.sequencia || 0) : 0;
    const currentRedisFimMs = currentRedisHash ? Number(currentRedisHash.fim || 0) : 0;
    const pgSeq = Number(row.pg_seq || 0);
    const pgFimMs = Number(row.pg_fim_ms);
    const pgNowMs = Number(row.pg_now_ms);

    // Se E1 (PostgreSQL) prorrogou o leilao alem do fim conhecido no Redis e ainda nao venceu:
    if (
      !manual &&
      row.status === 'aberto' &&
      pgSeq >= currentRedisSeq &&
      pgFimMs > currentRedisFimMs &&
      pgNowMs < pgFimMs
    ) {
      await client.query('COMMIT');

      await syncAuctionScheduleFromPg(auctionId, {
        fimMs: pgFimMs,
        maiorLance: row.maior_lance,
        liderId: row.vencedor_id,
        liderApelido: row.vencedor_apelido,
        sequencia: pgSeq,
      });

      logger.debug('ZSET sincronizado com prorrogacao soft-close do PostgreSQL (E1)', {
        leilao_id: auctionId,
        novo_fim_ms: pgFimMs,
        sequencia: pgSeq,
      });

      return { status: 'rescheduled_from_pg', fimMs: pgFimMs };
    }

    // Encerra atomicamente no Redis (script Lua valida TIME do Redis e define status='encerrado')
    const luaResult = await atomicCloseAuctionInRedis(auctionId, { manual });

    if (luaResult.code === 'NOT_EXPIRED') {
      await client.query('ROLLBACK');
      return { status: 'not_expired', fimMs: luaResult.fimMs };
    }

    if (row.status === 'encerrado' && luaResult.code === 'ALREADY_CLOSED' && luaResult.publicado) {
      await client.query('ROLLBACK');
      await removeFromClosingZset(auctionId);
      if (manual) {
        throw new HttpError(409, 'Leilao ja esta encerrado.');
      }
      return { status: 'already_closed' };
    }

    const redisState = luaResult.state || {};
    const redisSeq = Number(redisState.sequencia || 0);
    const closeNowMs = Number(luaResult.nowMs || pgNowMs);
    const redisFimMs = redisState.fim ? Number(redisState.fim) : 0;
    const effectiveFimMs = Math.max(pgFimMs, redisFimMs);

    let finalMaiorLance = null;
    let finalVencedorId = null;
    let finalVencedorApelido = null;
    let finalSequencia = 0;
    let finalFimMs = effectiveFimMs;

    if (redisSeq > pgSeq) {
      // Estado autoritativo mais recente no Redis (E2 com persistencia assincrona pendente)
      finalMaiorLance = Number(redisState.maior_lance);
      finalVencedorId = redisState.lider_id ? Number(redisState.lider_id) : null;
      finalVencedorApelido = redisState.lider_apelido || null;
      finalSequencia = redisSeq;
    } else {
      // Estado autoritativo no PostgreSQL (E1 ou E2 ja persistido pelo worker)
      const topBidRes = await client.query(
        `SELECT b.valor, b.usuario_id, b.sequencia, u.apelido
         FROM lances b
         JOIN usuarios u ON u.id = b.usuario_id
         WHERE b.leilao_id = $1
         ORDER BY b.sequencia DESC, b.valor DESC
         LIMIT 1`,
        [auctionId]
      );

      if (topBidRes.rowCount > 0) {
        const topBid = topBidRes.rows[0];
        finalMaiorLance = Number(topBid.valor);
        finalVencedorId = Number(topBid.usuario_id);
        finalVencedorApelido = topBid.apelido;
        finalSequencia = Number(topBid.sequencia);
      } else if (redisSeq > 0) {
        finalMaiorLance = Number(redisState.maior_lance);
        finalVencedorId = redisState.lider_id ? Number(redisState.lider_id) : null;
        finalVencedorApelido = redisState.lider_apelido || null;
        finalSequencia = redisSeq;
      } else if (row.vencedor_id !== null && row.maior_lance !== null) {
        finalMaiorLance = Number(row.maior_lance);
        finalVencedorId = Number(row.vencedor_id);
        finalVencedorApelido = row.vencedor_apelido || null;
      }

      if (manual && closeNowMs < effectiveFimMs) {
        finalFimMs = closeNowMs;
      } else {
        finalFimMs = effectiveFimMs;
      }
    }

    closedFreshly = row.status !== 'encerrado';

    const updateRes = await client.query(
      `UPDATE leiloes
       SET status = 'encerrado',
           maior_lance = $2,
           vencedor_id = $3,
           fim = to_timestamp($4 / 1000.0)
       WHERE id = $1
       RETURNING *`,
      [
        auctionId,
        finalMaiorLance !== null ? formatMoney(finalMaiorLance) : null,
        finalVencedorId,
        finalFimMs,
      ]
    );

    consolidatedRow = {
      ...updateRes.rows[0],
      vencedor_apelido: finalVencedorApelido,
      sequencia_atual: finalSequencia,
    };

    await client.query('COMMIT');

    finalRedisFields = {
      maior_lance:
        finalMaiorLance !== null
          ? formatMoney(finalMaiorLance)
          : formatMoney(row.preco_inicial),
      lider_id: finalVencedorId !== null ? String(finalVencedorId) : '',
      lider_apelido: finalVencedorApelido || '',
      sequencia: String(finalSequencia),
      fim: String(finalFimMs),
    };

    if (!luaResult.publicado) {
      eventPayloadToPublish = {
        evento: 'leilao.encerrado',
        leilao_id: auctionId,
        descricao: row.descricao,
        vencedor_id: finalVencedorId,
        vencedor_apelido: finalVencedorApelido,
        valor_final: finalMaiorLance,
        sequencia_final: finalSequencia,
        fim_original: new Date(Number(row.pg_fim_original_ms)).toISOString(),
        fim: new Date(finalFimMs).toISOString(),
        encerrado_em: new Date(closeNowMs).toISOString(),
      };
    }
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }

  if (eventPayloadToPublish) {
    await publishEvent('leilao.encerrado', eventPayloadToPublish);
    logger.info('Evento leilao.encerrado publicado com sucesso', {
      leilao_id: auctionId,
      motivo,
      vencedor_id: eventPayloadToPublish.vencedor_id,
      vencedor_apelido: eventPayloadToPublish.vencedor_apelido,
      valor_final: eventPayloadToPublish.valor_final,
      sequencia_final: eventPayloadToPublish.sequencia_final,
    });
  }

  await finalizeClosedAuctionInRedis(auctionId, finalRedisFields || {});

  if (closedFreshly) {
    leiloesEncerradosTotal.inc({
      motivo,
      com_vencedor: consolidatedRow.vencedor_id !== null ? 'sim' : 'nao',
    });
  }

  await refreshActiveGauge();

  return {
    status: 'closed',
    leilao: serializeAuctionRow(consolidatedRow),
    evento: eventPayloadToPublish,
  };
}

/**
 * Reconcilia leiloes com status='aberto' no PostgreSQL na inicializacao do servico,
 * garantindo que todos estejam carregados no Hash e ZSET do Redis.
 */
async function reconcileOpenAuctions() {
  const openRes = await pool.query(
    `SELECT l.*,
            u.apelido AS vencedor_apelido,
            (EXTRACT(EPOCH FROM l.inicio) * 1000)::BIGINT AS inicio_ms,
            (EXTRACT(EPOCH FROM l.fim_original) * 1000)::BIGINT AS fim_original_ms,
            (EXTRACT(EPOCH FROM l.fim) * 1000)::BIGINT AS fim_ms,
            top_bid.valor AS top_valor,
            top_bid.usuario_id AS top_usuario_id,
            top_bid.apelido AS top_apelido,
            COALESCE(top_bid.sequencia, 0) AS top_sequencia
     FROM leiloes l
     LEFT JOIN usuarios u ON u.id = l.vencedor_id
     LEFT JOIN LATERAL (
       SELECT b.valor, b.usuario_id, b.sequencia, ub.apelido
       FROM lances b
       JOIN usuarios ub ON ub.id = b.usuario_id
       WHERE b.leilao_id = l.id
       ORDER BY b.sequencia DESC
       LIMIT 1
     ) top_bid ON TRUE
     WHERE l.status = 'aberto'`
  );

  let hydrated = 0;
  for (const row of openRes.rows) {
    const existingHash = await getAuctionHash(row.id);
    if (!existingHash) {
      const seq = Number(row.top_sequencia || 0);
      await loadOpenAuctionToRedis({
        id: row.id,
        descricao: row.descricao,
        preco_inicial: row.preco_inicial,
        maior_lance: seq > 0 ? row.top_valor : row.maior_lance,
        incremento_minimo: row.incremento_minimo,
        lider_id: seq > 0 ? row.top_usuario_id : row.vencedor_id,
        lider_apelido: seq > 0 ? row.top_apelido : row.vencedor_apelido,
        inicio_ms: Number(row.inicio_ms),
        fim_ms: Number(row.fim_ms),
        fim_original_ms: Number(row.fim_original_ms),
        sequencia: seq,
      });
      hydrated += 1;
    } else if (existingHash.status === 'aberto') {
      await syncAuctionScheduleFromPg(row.id, {
        fimMs: Number(existingHash.fim || row.fim_ms),
      });
    }
  }

  await refreshActiveGauge();
  logger.info('Reconciliacao inicial de leiloes abertos concluida', {
    abertos_postgres: openRes.rowCount,
    hidratados_no_redis: hydrated,
  });
}

module.exports = {
  HttpError,
  serializeAuctionRow,
  validateEndInput,
  createAuction,
  openAuction,
  listAuctions,
  getAuctionById,
  closeAuction,
  reconcileOpenAuctions,
};
