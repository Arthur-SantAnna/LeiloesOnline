'use strict';

/**
 * Verificador Auditável das Invariantes (i) a (vi) sobre o Histórico Persistido
 *
 * Pode ser importado programaticamente (pelos scripts de concorrência, carga e falhas)
 * ou executado via CLI:
 *   node tests/concurrency/invariantChecker.js --auction-id 1
 *   node tests/concurrency/invariantChecker.js --all
 */

const { pgQueryJson } = require('../functional/helpers');

const DEFAULT_MAX_EXTENSION_MS = 300_000; // 5 minutos (300s)

function toCents(val) {
  return Math.round(Number(val) * 100);
}

/**
 * Audita todas as invariantes (i) a (vi) de um leilão persistido no PostgreSQL.
 *
 * @param {number} auctionId ID do leilão no PostgreSQL
 * @param {object} [options]
 * @param {Array<{id: string, valor: number, sequencia: number}>} [options.acceptedApiBids]
 *   Lista exata de lances que receberam HTTP 201 na API (se disponível para checagem 1:1)
 * @param {Array<{label: string, sequences: number[]}>} [options.wsObservers]
 *   Sequências observadas por espectadores WebSocket para validar Invariante (v) na difusão
 * @param {boolean} [options.requireClosed=false]
 *   Se true, exige que o leilão já tenha terminado com status='encerrado'
 * @param {number} [options.maxExtensionMs=300000]
 *   Teto máximo de prorrogação além de fim_original em ms
 */
function verifyAuctionInvariants(auctionId, options = {}) {
  const {
    acceptedApiBids = null,
    wsObservers = [],
    requireClosed = false,
    maxExtensionMs = DEFAULT_MAX_EXTENSION_MS,
  } = options;

  const auctionRows = pgQueryJson(`
    SELECT id,
           descricao,
           status,
           preco_inicial::float8 AS preco_inicial,
           incremento_minimo::float8 AS incremento_minimo,
           maior_lance::float8 AS maior_lance,
           vencedor_id,
           (EXTRACT(EPOCH FROM inicio) * 1000)::BIGINT AS inicio_ms,
           (EXTRACT(EPOCH FROM fim_original) * 1000)::BIGINT AS fim_original_ms,
           (EXTRACT(EPOCH FROM fim) * 1000)::BIGINT AS fim_ms
    FROM leiloes
    WHERE id = ${Number(auctionId)}
  `);

  if (auctionRows.length === 0) {
    throw new Error(`Leilão #${auctionId} não encontrado no PostgreSQL.`);
  }

  const auction = auctionRows[0];

  const bidRows = pgQueryJson(`
    SELECT id,
           leilao_id,
           usuario_id,
           valor::float8 AS valor,
           sequencia,
           (EXTRACT(EPOCH FROM aceito_em) * 1000)::BIGINT AS aceito_em_ms
    FROM lances
    WHERE leilao_id = ${Number(auctionId)}
    ORDER BY sequencia ASC, aceito_em ASC, id ASC
  `);

  const violations = {
    i_incremento_minimo: [],
    ii_apos_encerramento: [],
    iii_lost_update: [],
    iv_durabilidade_api_vs_db: [],
    v_sequencia_monotonica: [],
    vi_terminacao_teto_5min: [],
  };

  const precoInicialCents = toCents(auction.preco_inicial);
  const incMinCents = toCents(auction.incremento_minimo);
  const fimOriginalMs = Number(auction.fim_original_ms);
  const fimMs = Number(auction.fim_ms);

  // ---------------------------------------------------------------------------
  // Invariante (i): valor >= maior_lance_vigente + incremento_minimo
  // (estritamente crescentes pelo incremento mínimo)
  // ---------------------------------------------------------------------------
  for (let idx = 0; idx < bidRows.length; idx += 1) {
    const bid = bidRows[idx];
    const bidCents = toCents(bid.valor);

    if (idx === 0) {
      const minFirstCents = precoInicialCents + incMinCents;
      if (bidCents < minFirstCents) {
        violations.i_incremento_minimo.push(
          ` 1º lance (${bid.id}, seq=${bid.sequencia}) tem valor ${bid.valor.toFixed(2)} < mínimo inicial ${(minFirstCents / 100).toFixed(2)}`
        );
      }
    } else {
      const prev = bidRows[idx - 1];
      const prevCents = toCents(prev.valor);
      const minNextCents = prevCents + incMinCents;
      if (bidCents < minNextCents) {
        violations.i_incremento_minimo.push(
          `Lance idx=${idx} (${bid.id}, seq=${bid.sequencia}, valor=${bid.valor.toFixed(2)}) não supera lance anterior (${prev.id}, seq=${prev.sequencia}, valor=${prev.valor.toFixed(2)}) + incremento ${(incMinCents / 100).toFixed(2)}`
        );
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Invariante (ii): nenhum lance aceito após o encerramento do leilão
  // ---------------------------------------------------------------------------
  for (const bid of bidRows) {
    const aceitoMs = Number(bid.aceito_em_ms);
    // Tolerância de 2ms apenas para arredondamento float -> timestamptz -> epoch
    if (aceitoMs > fimMs + 2) {
      violations.ii_apos_encerramento.push(
        `Lance ${bid.id} (seq=${bid.sequencia}) aceito em ${aceitoMs}ms após fim do leilão (${fimMs}ms)`
      );
    }
  }

  // ---------------------------------------------------------------------------
  // Invariante (iii): ausência de lost update (dois lances sobre o mesmo valor/base)
  // ---------------------------------------------------------------------------
  const seenSequences = new Map();
  const seenValuesCents = new Map();
  for (const bid of bidRows) {
    const seq = Number(bid.sequencia);
    const cents = toCents(bid.valor);

    if (seenSequences.has(seq)) {
      violations.iii_lost_update.push(
        `Dois lances concorrentes gravaram a mesma sequência ${seq}: ${seenSequences.get(seq)} e ${bid.id}`
      );
    } else {
      seenSequences.set(seq, bid.id);
    }

    if (seenValuesCents.has(cents)) {
      violations.iii_lost_update.push(
        `Dois lances concorrentes aceitos com o mesmo valor ${(cents / 100).toFixed(2)}: ${seenValuesCents.get(cents)} e ${bid.id}`
      );
    } else {
      seenValuesCents.set(cents, bid.id);
    }
  }

  if (bidRows.length > 0 && auction.maior_lance !== null) {
    const maxPersistedCents = Math.max(...bidRows.map((b) => toCents(b.valor)));
    const tableMaiorCents = toCents(auction.maior_lance);
    if (tableMaiorCents !== maxPersistedCents) {
      violations.iii_lost_update.push(
        `leiloes.maior_lance (${(tableMaiorCents / 100).toFixed(2)}) diverge do maior lance em lances (${(maxPersistedCents / 100).toFixed(2)}) — sobrescrita concorrente (lost update)`
      );
    }
  }

  // ---------------------------------------------------------------------------
  // Invariante (iv): igualdade exata entre lances aceitos pela API e persistidos
  // ---------------------------------------------------------------------------
  if (Array.isArray(acceptedApiBids)) {
    const dbById = new Map(bidRows.map((b) => [b.id, b]));
    const apiById = new Map(acceptedApiBids.map((b) => [b.id, b]));

    for (const apiBid of acceptedApiBids) {
      const dbBid = dbById.get(apiBid.id);
      if (!dbBid) {
        violations.iv_durabilidade_api_vs_db.push(
          `Lance aceito pela API (${apiBid.id}, seq=${apiBid.sequencia}, valor=${apiBid.valor}) NÃO foi persistido no PostgreSQL`
        );
      } else if (
        Number(dbBid.sequencia) !== Number(apiBid.sequencia) ||
        toCents(dbBid.valor) !== toCents(apiBid.valor)
      ) {
        violations.iv_durabilidade_api_vs_db.push(
          `Divergência de dados no lance ${apiBid.id}: API(seq=${apiBid.sequencia}, valor=${apiBid.valor}) vs DB(seq=${dbBid.sequencia}, valor=${dbBid.valor})`
        );
      }
    }

    for (const dbBid of bidRows) {
      if (!apiById.has(dbBid.id)) {
        violations.iv_durabilidade_api_vs_db.push(
          `Lance persistido no banco (${dbBid.id}, seq=${dbBid.sequencia}) não consta nos aceites retornados pela API`
        );
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Invariante (v): sequência monotônica 1..N sem lacunas e consistente nos clientes
  // ---------------------------------------------------------------------------
  for (let idx = 0; idx < bidRows.length; idx += 1) {
    const expectedSeq = idx + 1;
    const actualSeq = Number(bidRows[idx].sequencia);
    if (actualSeq !== expectedSeq) {
      violations.v_sequencia_monotonica.push(
        `Posição ${idx + 1} esperada com sequencia=${expectedSeq}, mas encontrada sequencia=${actualSeq} (lance ${bidRows[idx].id})`
      );
    }
  }

  const expectedSeqList = bidRows.map((_, i) => i + 1);
  for (const obs of wsObservers) {
    // Conforme Seção 2.4 do artigo, os clientes usam o número de sequência monotônico
    // para ordenar eventos entre réplicas e detectar lacunas ou duplicatas.
    const uniqueSorted = Array.from(new Set(obs.sequences)).sort((a, b) => a - b);
    const hasDuplicateSeqEvents = obs.sequences.length !== uniqueSorted.length;
    if (
      hasDuplicateSeqEvents ||
      uniqueSorted.length !== expectedSeqList.length ||
      uniqueSorted.some((s, idx) => s !== expectedSeqList[idx])
    ) {
      violations.v_sequencia_monotonica.push(
        `Observador WebSocket "${obs.label}" observou ${obs.sequences.length} eventos (únicos ordenados: [${uniqueSorted.join(',')}]), divergente da sequência sem lacunas [1..${expectedSeqList.length}]`
      );
    }
  }

  // ---------------------------------------------------------------------------
  // Invariante (vi): terminação em tempo finito e fim <= fim_original + 5 min
  // ---------------------------------------------------------------------------
  const extensionMs = fimMs - fimOriginalMs;
  if (extensionMs > maxExtensionMs + 10) {
    violations.vi_terminacao_teto_5min.push(
      `Encerramento (${fimMs}ms) ultrapassou o teto fim_original + ${maxExtensionMs}ms em ${extensionMs - maxExtensionMs}ms`
    );
  }
  if (fimMs < fimOriginalMs - 10) {
    violations.vi_terminacao_teto_5min.push(
      `Encerramento (${fimMs}ms) recuou antes de fim_original (${fimOriginalMs}ms)`
    );
  }
  if (requireClosed && auction.status !== 'encerrado') {
    violations.vi_terminacao_teto_5min.push(
      `Leilão deveria estar 'encerrado', mas permanece com status='${auction.status}'`
    );
  }

  const countsByInvariant = {
    i: violations.i_incremento_minimo.length,
    ii: violations.ii_apos_encerramento.length,
    iii: violations.iii_lost_update.length,
    iv: violations.iv_durabilidade_api_vs_db.length,
    v: violations.v_sequencia_monotonica.length,
    vi: violations.vi_terminacao_teto_5min.length,
  };

  const totalViolations = Object.values(countsByInvariant).reduce((acc, n) => acc + n, 0);

  return {
    auctionId: Number(auction.id),
    descricao: auction.descricao,
    status: auction.status,
    persistedBidsCount: bidRows.length,
    acceptedApiBidsCount: Array.isArray(acceptedApiBids) ? acceptedApiBids.length : null,
    precoInicial: auction.preco_inicial,
    incrementoMinimo: auction.incremento_minimo,
    maiorLance: auction.maior_lance,
    vencedorId: auction.vencedor_id,
    fimOriginalIso: new Date(fimOriginalMs).toISOString(),
    fimIso: new Date(fimMs).toISOString(),
    extensionSeconds: Number((extensionMs / 1000).toFixed(3)),
    totalViolations,
    passed: totalViolations === 0,
    countsByInvariant,
    violations,
  };
}

if (require.main === module) {
  const args = process.argv.slice(2);
  let targetAuctionId = null;
  let verifyAll = false;

  for (let i = 0; i < args.length; i += 1) {
    if (args[i] === '--auction-id' && args[i + 1]) {
      targetAuctionId = Number(args[i + 1]);
      i += 1;
    } else if (args[i] === '--all') {
      verifyAll = true;
    }
  }

  let ids = [];
  if (targetAuctionId) {
    ids = [targetAuctionId];
  } else if (verifyAll) {
    ids = pgQueryJson('SELECT id FROM leiloes ORDER BY id ASC').map((r) => Number(r.id));
  } else {
    console.error(
      'Uso: node tests/concurrency/invariantChecker.js (--auction-id <ID> | --all)'
    );
    process.exit(2);
  }

  const reports = ids.map((id) => verifyAuctionInvariants(id));
  const grandTotalViolations = reports.reduce((acc, r) => acc + r.totalViolations, 0);

  console.log(
    JSON.stringify(
      {
        checkedAt: new Date().toISOString(),
        auctionsChecked: reports.length,
        grandTotalViolations,
        passed: grandTotalViolations === 0,
        reports,
      },
      null,
      2
    )
  );

  process.exit(grandTotalViolations === 0 ? 0 : 1);
}

module.exports = {
  verifyAuctionInvariants,
};
