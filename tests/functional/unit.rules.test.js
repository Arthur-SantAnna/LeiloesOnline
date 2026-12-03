'use strict';

/**
 * Testes de Unidade (Jest) — Regras de Negócio Isoladas
 *
 * Cobrem sem dependências externas de rede:
 *  - Regra de Soft Close (reset para 30s sem soma cumulativa) e teto máximo de 5 minutos
 *  - Seleção segura da estratégia de concorrência (E1 postgres, E2 redis, naive)
 *  - Validação e normalização do payload de lances e cálculo de incremento mínimo
 *  - Mesclagem de estado ativo Redis + PostgreSQL na serialização de leilões
 *  - Rate limiting por usuário no bid-service
 *  - Validação idempotente de eventos no persistence-worker
 */

jest.mock('../../services/bid-service/src/db', () => ({
  pool: { connect: jest.fn(), query: jest.fn() },
  verifyUserIdentity: jest.fn().mockResolvedValue(true),
  checkHealth: jest.fn().mockResolvedValue(undefined),
  closePool: jest.fn().mockResolvedValue(undefined),
}));

jest.mock('../../services/bid-service/src/redis', () => ({
  formatMoney: (v) => Number(v).toFixed(2),
  toCents: (v) => Math.round(Number(v) * 100),
  evalPlaceBidLua: jest.fn(),
  checkHealth: jest.fn().mockResolvedValue(undefined),
  closeRedis: jest.fn().mockResolvedValue(undefined),
}));

jest.mock('../../services/bid-service/src/rabbitmq', () => ({
  ensureChannel: jest.fn().mockResolvedValue(undefined),
  publishEvent: jest.fn().mockResolvedValue(undefined),
  isHealthy: jest.fn().mockReturnValue(true),
  closeRabbit: jest.fn().mockResolvedValue(undefined),
}));

jest.mock('../../services/auction-service/src/db', () => ({
  pool: { connect: jest.fn(), query: jest.fn() },
  checkHealth: jest.fn(),
  closePool: jest.fn(),
}));

jest.mock('../../services/auction-service/src/redis', () => ({
  formatMoney: (v) => Number(v).toFixed(2),
  getRedisTimeMs: jest.fn(),
  loadOpenAuctionToRedis: jest.fn(),
  atomicCloseAuctionInRedis: jest.fn(),
  syncAuctionScheduleFromPg: jest.fn(),
  finalizeClosedAuctionInRedis: jest.fn(),
  removeFromClosingZset: jest.fn(),
  getAuctionHash: jest.fn(),
  getCachedBidEvents: jest.fn(),
  getAuctionHashesBatch: jest.fn(),
  getTrackedActiveCount: jest.fn(),
}));

jest.mock('../../services/auction-service/src/rabbitmq', () => ({
  publishEvent: jest.fn(),
}));

jest.mock('pg', () => {
  const mockPool = {
    on: jest.fn(),
    connect: jest.fn(),
    query: jest.fn(),
    end: jest.fn(),
  };
  return { Pool: jest.fn(() => mockPool) };
});

const {
  SOFT_CLOSE_WINDOW_MS,
  SOFT_CLOSE_MAX_EXTENSION_MS,
  computeSoftClose,
  resolveConfiguredStrategy,
} = require('../../services/bid-service/src/strategies');
const { parseBidPayload } = require('../../services/bid-service/src/index');
const { createUserRateLimiter } = require('../../services/bid-service/src/rateLimiter');
const {
  HttpError,
  serializeAuctionRow,
  validateEndInput,
} = require('../../services/auction-service/src/auctionRepository');
const {
  UnrecoverableMessageError,
  validateBidEvent,
} = require('../../services/persistence-worker/src/db');

describe('Unidade — Regra de Soft Close e Teto Máximo de 5 Minutos (Invariante vi)', () => {
  const T0 = 1_700_000_000_000;

  test('não prorroga quando faltam 30s ou mais para o encerramento', () => {
    const fimOriginalMs = T0 + 120_000;
    const currentFimMs = fimOriginalMs;

    // Faltando 45s (> 30s)
    const r1 = computeSoftClose(T0 + 75_000, currentFimMs, fimOriginalMs);
    expect(r1).toEqual({ novoFimMs: currentFimMs, prorrogado: false });

    // Fronteira exata: faltando 30.000ms (condição é estritamente < 30s)
    const r2 = computeSoftClose(T0 + 90_000, currentFimMs, fimOriginalMs);
    expect(r2).toEqual({ novoFimMs: currentFimMs, prorrogado: false });
  });

  test('redefine o tempo restante para exatamente 30s (sem somar 30s cumulativamente)', () => {
    const fimOriginalMs = T0 + 60_000;
    let fimVigente = fimOriginalMs;

    // Lance aceito faltando 10s (t = T0 + 50s): fim passa para t + 30s = T0 + 80s (não T0 + 90s)
    const lance1Time = T0 + 50_000;
    const ext1 = computeSoftClose(lance1Time, fimVigente, fimOriginalMs);
    expect(ext1.prorrogado).toBe(true);
    expect(ext1.novoFimMs).toBe(lance1Time + SOFT_CLOSE_WINDOW_MS);
    expect(ext1.novoFimMs - lance1Time).toBe(30_000);
    fimVigente = ext1.novoFimMs;

    // Rajada de 4 lances seguidos a cada 500ms: nunca acumula além de 30s a partir do último lance
    for (let i = 1; i <= 4; i += 1) {
      const t = lance1Time + i * 500;
      const ext = computeSoftClose(t, fimVigente, fimOriginalMs);
      expect(ext.prorrogado).toBe(true);
      expect(ext.novoFimMs).toBe(t + 30_000);
      expect(ext.novoFimMs - t).toBe(30_000);
      fimVigente = ext.novoFimMs;
    }
  });

  test('respeita rigorosamente o teto máximo de 5 minutos além de fim_original', () => {
    const fimOriginalMs = T0 + 60_000;
    const hardCapMs = fimOriginalMs + SOFT_CLOSE_MAX_EXTENSION_MS; // fim_original + 300.000ms
    expect(SOFT_CLOSE_MAX_EXTENSION_MS).toBe(300_000);

    // Lance aceito em fim_original + 4min45s (faltando 15s para o teto de 5 min)
    const currentFimMs = fimOriginalMs + 295_000;
    const bidAt4m45s = fimOriginalMs + 285_000;

    const capped = computeSoftClose(bidAt4m45s, currentFimMs, fimOriginalMs);
    expect(capped.prorrogado).toBe(true);
    expect(capped.novoFimMs).toBe(hardCapMs);

    // Novo lance aceito em fim_original + 4min55s quando fim já atingiu o teto: não estende mais
    const afterCapReached = computeSoftClose(fimOriginalMs + 295_000, hardCapMs, fimOriginalMs);
    expect(afterCapReached.prorrogado).toBe(false);
    expect(afterCapReached.novoFimMs).toBe(hardCapMs);
  });
});

describe('Unidade — Configuração de Estratégia e Validação de Lances (bid-service)', () => {
  const originalEnv = process.env.BID_STRATEGY;

  afterEach(() => {
    if (originalEnv === undefined) {
      delete process.env.BID_STRATEGY;
    } else {
      process.env.BID_STRATEGY = originalEnv;
    }
  });

  test('resolveConfiguredStrategy usa "redis" por padrão e rejeita estratégias inválidas', () => {
    delete process.env.BID_STRATEGY;
    expect(resolveConfiguredStrategy()).toBe('redis');

    process.env.BID_STRATEGY = '   ';
    expect(resolveConfiguredStrategy()).toBe('redis');

    process.env.BID_STRATEGY = 'POSTGRES';
    expect(resolveConfiguredStrategy()).toBe('postgres');

    process.env.BID_STRATEGY = 'naive';
    expect(resolveConfiguredStrategy()).toBe('naive');

    process.env.BID_STRATEGY = 'optimistic';
    expect(() => resolveConfiguredStrategy()).toThrow(/BID_STRATEGY invalida/);
  });

  test('parseBidPayload valida auction_id/leilao_id e amount/valor com até 2 casas decimais', () => {
    expect(parseBidPayload({ auction_id: 7, amount: 250.5 })).toEqual({
      auctionId: 7,
      amount: 250.5,
    });
    expect(parseBidPayload({ leilao_id: '12', valor: '1000.99' })).toEqual({
      auctionId: 12,
      amount: 1000.99,
    });

    expect(parseBidPayload({ auction_id: 0, amount: 100 }).error).toMatch(/auction_id/);
    expect(parseBidPayload({ auction_id: true, amount: 100 }).error).toMatch(/auction_id/);
    expect(parseBidPayload({ auction_id: 1, amount: -5 }).error).toMatch(/amount/);
    expect(parseBidPayload({ auction_id: 1, amount: 10.123 }).error).toMatch(/2 casas decimais/);
  });

  test('createUserRateLimiter limita rajadas por usuário e preserva usuários independentes', () => {
    const limiter = createUserRateLimiter('redis');
    const makeRes = () => {
      const res = {
        headers: {},
        statusCode: 200,
        body: null,
        set(k, v) {
          this.headers[k] = v;
        },
        status(code) {
          this.statusCode = code;
          return this;
        },
        json(payload) {
          this.body = payload;
          return this;
        },
      };
      return res;
    };

    // Usuário 501 consome os 10 slots por segundo padrão
    for (let i = 0; i < 10; i += 1) {
      let calledNext = false;
      limiter({ usuario: { id: 501 } }, makeRes(), () => {
        calledNext = true;
      });
      expect(calledNext).toBe(true);
    }

    // 11º lance no mesmo segundo retorna HTTP 429
    const blockedRes = makeRes();
    let nextOn11 = false;
    limiter({ usuario: { id: 501 } }, blockedRes, () => {
      nextOn11 = true;
    });
    expect(nextOn11).toBe(false);
    expect(blockedRes.statusCode).toBe(429);
    expect(blockedRes.body.motivo).toBe('rate_limit');

    // Usuário 502 não é afetado pelo limite do usuário 501
    let user502Allowed = false;
    limiter({ usuario: { id: 502 } }, makeRes(), () => {
      user502Allowed = true;
    });
    expect(user502Allowed).toBe(true);
  });
});

describe('Unidade — Cálculo de Incremento Mínimo e Serialização (auction-service / persistence-worker)', () => {
  test('serializeAuctionRow calcula proximo_lance_minimo (Invariante i) e mescla estado quente do Redis', () => {
    const baseRow = {
      id: 10,
      descricao: 'Console Retro',
      preco_inicial: '500.00',
      incremento_minimo: '25.00',
      maior_lance: null,
      vencedor_id: null,
      vencedor_apelido: null,
      sequencia_atual: 0,
      status: 'aberto',
      inicio: '2026-12-03T20:00:00.000Z',
      fim_original: '2026-12-03T20:05:00.000Z',
      fim: '2026-12-03T20:05:00.000Z',
    };

    // Sem lances: mínimo exigido = preco_inicial + incremento_minimo = 525.00
    const initialSerialized = serializeAuctionRow(baseRow, null);
    expect(initialSerialized.maior_lance).toBeNull();
    expect(initialSerialized.proximo_lance_minimo).toBe(525);

    // Com estado mais recente no Redis (E2 antes do persistence-worker gravar): usa Redis
    const withRedis = serializeAuctionRow(baseRow, {
      status: 'aberto',
      maior_lance: '575.00',
      lider_id: '42',
      lider_apelido: 'ana',
      sequencia: '2',
      fim: String(new Date('2026-12-03T20:05:20.000Z').getTime()),
    });
    expect(withRedis.maior_lance).toBe(575);
    expect(withRedis.proximo_lance_minimo).toBe(600);
    expect(withRedis.lider_id).toBe(42);
    expect(withRedis.lider_apelido).toBe('ana');
    expect(withRedis.sequencia).toBe(2);

    // Leilão encerrado expõe vencedor e omite proximo_lance_minimo
    const closedSerialized = serializeAuctionRow({
      ...baseRow,
      status: 'encerrado',
      maior_lance: '600.00',
      vencedor_id: 42,
      vencedor_apelido: 'ana',
      sequencia_atual: 3,
    });
    expect(closedSerialized.status).toBe('encerrado');
    expect(closedSerialized.proximo_lance_minimo).toBeNull();
    expect(closedSerialized.vencedor_id).toBe(42);
    expect(closedSerialized.vencedor_apelido).toBe('ana');
  });

  test('validateEndInput aceita duracao_segundos válida e rejeita valores negativos', () => {
    expect(validateEndInput({ duracao_segundos: 90 })).toEqual({
      mode: 'duration',
      duracaoSegundos: 90,
    });
    expect(() => validateEndInput({ duracao_segundos: 0 })).toThrow(HttpError);
    expect(() => validateEndInput({ fim: 'data-invalida' })).toThrow(HttpError);
  });

  test('validateBidEvent valida UUID e campos obrigatórios para persistência idempotente', () => {
    const valid = validateBidEvent({
      id: '550e8400-e29b-41d4-a716-446655440000',
      leilao_id: 3,
      usuario_id: 9,
      valor: 350.5,
      sequencia: 4,
      aceito_em: '2026-12-03T22:00:00.000Z',
      fim: '2026-12-03T22:01:00.000Z',
    });
    expect(valid.valorFormatted).toBe('350.50');
    expect(valid.sequencia).toBe(4);

    expect(() =>
      validateBidEvent({
        id: 'nao-e-uuid',
        leilao_id: 3,
        usuario_id: 9,
        valor: 350,
        sequencia: 1,
      })
    ).toThrow(UnrecoverableMessageError);
  });
});
