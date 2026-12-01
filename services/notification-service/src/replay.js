'use strict';

const logger = require('./logger');
const { getBidsAfterSequence, getAuctionSummary } = require('./db');
const { getCachedBidsAfterSequence, getCachedClosedEvent } = require('./redis');

/**
 * Reconstroi todos os eventos lance.aceito com sequencia > afterSequence em ordem
 * estritamente crescente (invariante v), mesclando PostgreSQL (historico duravel)
 * com o cache Redis (eventos recem-aceitos em E2 ainda em fila de persistencia).
 */
async function getReplayAfterSequence(auctionId, afterSequence) {
  const [pgEvents, cachedEvents, cachedClosed, pgSummary] = await Promise.all([
    getBidsAfterSequence(auctionId, afterSequence),
    getCachedBidsAfterSequence(auctionId, afterSequence).catch((err) => {
      logger.warn('Falha ao ler cache Redis durante replay; usando apenas PostgreSQL', {
        auction_id: auctionId,
        after_sequence: afterSequence,
        err,
      });
      return [];
    }),
    getCachedClosedEvent(auctionId).catch(() => null),
    getAuctionSummary(auctionId).catch((err) => {
      logger.warn('Falha ao consultar resumo do leilao no PostgreSQL durante replay', {
        auction_id: auctionId,
        err,
      });
      return null;
    }),
  ]);

  const bySequence = new Map();

  for (const ev of pgEvents) {
    bySequence.set(Number(ev.sequencia), ev);
  }

  // Eventos do cache Redis tem prioridade por conterem os campos exatos do evento publicado
  // (como fim no instante do aceite, prorrogado, estrategia) e cobrirem latencia de E2.
  for (const ev of cachedEvents) {
    const seq = Number(ev.sequencia);
    if (Number.isInteger(seq) && seq > afterSequence) {
      bySequence.set(seq, ev);
    }
  }

  const eventos = Array.from(bySequence.values()).sort(
    (a, b) => Number(a.sequencia) - Number(b.sequencia)
  );

  let leilaoEncerrado = cachedClosed;
  if (!leilaoEncerrado && pgSummary && pgSummary.status === 'encerrado') {
    leilaoEncerrado = {
      evento: 'leilao.encerrado',
      leilao_id: pgSummary.id,
      descricao: pgSummary.descricao,
      vencedor_id: pgSummary.vencedor_id,
      vencedor_apelido: pgSummary.vencedor_apelido,
      valor_final: pgSummary.maior_lance,
      sequencia_final: pgSummary.sequencia_final,
      fim_original: pgSummary.fim_original,
      fim: pgSummary.fim,
    };
  }

  const ultimaSequencia =
    eventos.length > 0 ? Number(eventos[eventos.length - 1].sequencia) : afterSequence;

  return {
    auction_id: auctionId,
    leilao_id: auctionId,
    after_sequence: afterSequence,
    ultima_sequencia: ultimaSequencia,
    eventos,
    leilao_encerrado: leilaoEncerrado,
  };
}

module.exports = {
  getReplayAfterSequence,
};
