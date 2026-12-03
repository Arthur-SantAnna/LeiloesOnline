'use strict';

/**
 * Testes de Integração End-to-End (Jest) — Fluxo Completo Entre os Microsserviços
 *
 * Executam contra a stack Docker Compose ativa através do proxy NGINX (porta 80):
 *  1. Autenticação por apelido (JWT) e ciclo de vida do leilão (agendado -> aberto -> listagem)
 *  2. Regra de incremento mínimo estrita — Invariante (i)
 *  3. Fluxo completo entre serviços: HTTP POST /api/lances -> RabbitMQ -> Socket.IO (múltiplos
 *     espectadores + replay por sequência na reconexão) -> persistence-worker -> PostgreSQL
 *  4. Regra de Soft Close: reset para 30s (sem soma cumulativa) usando relógio do servidor de dados
 *  5. Teto máximo de 5 minutos (fim_original + 300s) — Invariante (vi)
 *  6. Encerramento automático pelo agendador, difusão de leilao.encerrado e rejeição pós-fim — Invariante (ii)
 *  7. Observabilidade: Prometheus + Grafana acessíveis e coletando métricas de todos os serviços
 */

const {
  apiRequest,
  loginUser,
  createTestAuction,
  pgQueryJson,
  setAuctionCapWindow,
  connectSocket,
  waitForCondition,
  sleep,
  makeClientIp,
} = require('./helpers');

describe('Integração — Fluxo Completo e Regras de Negócio nos Microsserviços', () => {
  let organizer;
  const openSockets = [];

  beforeAll(async () => {
    const health = await apiRequest('/healthz');
    expect(health.status).toBe(200);
    organizer = await loginUser('org_jest');
  });

  afterEach(async () => {
    while (openSockets.length > 0) {
      const client = openSockets.pop();
      await client.disconnect().catch(() => {});
    }
  });

  test('1. Autenticação JWT e ciclo agendado -> aberto impedem lances antes da abertura', async () => {
    const badLogin = await apiRequest('/api/auth/login', {
      method: 'POST',
      body: { apelido: 'x' },
      clientIp: makeClientIp(10),
    });
    expect(badLogin.status).toBe(400);

    const bidder = await loginUser('bidder_ciclo');
    const meRes = await apiRequest('/api/auth/me', {
      token: bidder.token,
      clientIp: bidder.clientIp,
    });
    expect(meRes.status).toBe(200);
    expect(meRes.body.usuario.id).toBe(bidder.usuario.id);

    // Cria leilão agendado (não aberto ainda)
    const scheduled = await createTestAuction(organizer.token, {
      descricao: 'Leilão Agendado Jest',
      preco_inicial: 200,
      incremento_minimo: 20,
      duracao_segundos: 90,
      abrir_imediatamente: false,
      clientIp: organizer.clientIp,
    });
    expect(scheduled.status).toBe('agendado');

    // Tentativa de lance antes de abrir deve ser rejeitada com 409
    const earlyBid = await apiRequest('/api/lances', {
      method: 'POST',
      token: bidder.token,
      clientIp: bidder.clientIp,
      body: { auction_id: scheduled.id, amount: 250 },
    });
    expect(earlyBid.status).toBe(409);
    expect(earlyBid.body.aceito).toBe(false);

    // Abre o leilão e confirma aceitação de lance
    const openRes = await apiRequest(`/api/leiloes/${scheduled.id}/abrir`, {
      method: 'POST',
      token: organizer.token,
      clientIp: organizer.clientIp,
      body: { duracao_segundos: 60 },
    });
    expect(openRes.status).toBe(200);
    expect(openRes.body.leilao.status).toBe('aberto');

    const validBid = await apiRequest('/api/lances', {
      method: 'POST',
      token: bidder.token,
      clientIp: bidder.clientIp,
      body: { auction_id: scheduled.id, amount: 220 },
    });
    expect(validBid.status).toBe(201);
    expect(validBid.body.aceito).toBe(true);
    expect(validBid.body.lance.sequencia).toBe(1);
  });

  test('2. Incremento mínimo estrito — Invariante (i)', async () => {
    const u1 = await loginUser('inc_u1');
    const u2 = await loginUser('inc_u2');

    const auction = await createTestAuction(organizer.token, {
      descricao: 'Teste Incremento Mínimo Jest',
      preco_inicial: 100.0,
      incremento_minimo: 25.0,
      duracao_segundos: 90,
      abrir_imediatamente: true,
    });

    // Lance igual ao preço inicial (100.00 < 125.00) -> rejeitado
    const rEqualInit = await apiRequest('/api/lances', {
      method: 'POST',
      token: u1.token,
      clientIp: u1.clientIp,
      body: { auction_id: auction.id, amount: 100.0 },
    });
    expect(rEqualInit.status).toBe(422);
    expect(rEqualInit.body.motivo).toBe('valor insuficiente');
    expect(rEqualInit.body.proximo_lance_minimo).toBe(125);

    // Lance 1 centavo abaixo do mínimo (124.99 < 125.00) -> rejeitado
    const rBelowMin = await apiRequest('/api/lances', {
      method: 'POST',
      token: u1.token,
      clientIp: u1.clientIp,
      body: { auction_id: auction.id, amount: 124.99 },
    });
    expect(rBelowMin.status).toBe(422);
    expect(rBelowMin.body.motivo).toBe('valor insuficiente');

    // Lance exatamente no incremento mínimo (125.00) -> aceito (seq 1)
    const rValid1 = await apiRequest('/api/lances', {
      method: 'POST',
      token: u1.token,
      clientIp: u1.clientIp,
      body: { auction_id: auction.id, amount: 125.0 },
    });
    expect(rValid1.status).toBe(201);
    expect(rValid1.body.lance.sequencia).toBe(1);

    // Segundo participante tenta 149.99 (< 125 + 25 = 150) -> rejeitado
    const rBelowSecond = await apiRequest('/api/lances', {
      method: 'POST',
      token: u2.token,
      clientIp: u2.clientIp,
      body: { auction_id: auction.id, amount: 149.99 },
    });
    expect(rBelowSecond.status).toBe(422);
    expect(rBelowSecond.body.maior_lance).toBe(125);
    expect(rBelowSecond.body.proximo_lance_minimo).toBe(150);

    // Segundo participante envia 155.50 (>= 150.00) -> aceito (seq 2)
    const rValid2 = await apiRequest('/api/lances', {
      method: 'POST',
      token: u2.token,
      clientIp: u2.clientIp,
      body: { auction_id: auction.id, amount: 155.5 },
    });
    expect(rValid2.status).toBe(201);
    expect(rValid2.body.lance.sequencia).toBe(2);
  });

  test('3. Fluxo completo entre serviços: HTTP -> RabbitMQ -> WebSocket + Replay -> PostgreSQL', async () => {
    const bidderA = await loginUser('fluxo_a');
    const bidderB = await loginUser('fluxo_b');

    const auction = await createTestAuction(organizer.token, {
      descricao: 'Fluxo Completo E2E Jest',
      preco_inicial: 500,
      incremento_minimo: 50,
      duracao_segundos: 90,
      abrir_imediatamente: true,
    });

    // Conecta dois espectadores WebSocket via NGINX e inscreve na sala do leilão
    const ws1 = await connectSocket({ token: bidderA.token, clientIp: makeClientIp(301) });
    const ws2 = await connectSocket({ clientIp: makeClientIp(302) }); // espectador anônimo
    openSockets.push(ws1, ws2);

    const eventsWs1 = [];
    const eventsWs2 = [];
    ws1.socket.on('lance.aceito', (ev) => {
      if (Number(ev.leilao_id) === auction.id) eventsWs1.push(ev);
    });
    ws2.socket.on('lance.aceito', (ev) => {
      if (Number(ev.leilao_id) === auction.id) eventsWs2.push(ev);
    });

    const join1 = await ws1.joinAuction({ auction_id: auction.id });
    const join2 = await ws2.joinAuction({ auction_id: auction.id });
    expect(join1.ok).toBe(true);
    expect(join2.ok).toBe(true);

    // Envia 3 lances válidos alternando participantes
    const amounts = [550, 600, 675];
    const users = [bidderA, bidderB, bidderA];
    const acceptedIds = [];

    for (let i = 0; i < amounts.length; i += 1) {
      const res = await apiRequest('/api/lances', {
        method: 'POST',
        token: users[i].token,
        clientIp: users[i].clientIp,
        body: { auction_id: auction.id, amount: amounts[i] },
      });
      expect(res.status).toBe(201);
      acceptedIds.push(res.body.lance.id);
    }

    // Aguarda difusão em tempo real nos dois clientes WebSocket (Invariante v)
    await waitForCondition(() => eventsWs1.length === 3 && eventsWs2.length === 3, {
      timeoutMs: 6000,
      description: 'recebimento dos 3 eventos lance.aceito via Socket.IO',
    });

    expect(eventsWs1.map((e) => e.sequencia)).toEqual([1, 2, 3]);
    expect(eventsWs2.map((e) => e.sequencia)).toEqual([1, 2, 3]);
    expect(eventsWs1.map((e) => Number(e.valor))).toEqual([550, 600, 675]);

    // Terceiro cliente conecta reconectando após sequência 1 e recupera sequências 2 e 3 via replay
    const ws3 = await connectSocket({ clientIp: makeClientIp(303) });
    openSockets.push(ws3);
    const joinReplay = await ws3.joinAuction({
      auction_id: auction.id,
      after_sequence: 1,
    });
    expect(joinReplay.ok).toBe(true);
    expect(joinReplay.eventos.map((e) => Number(e.sequencia))).toEqual([2, 3]);
    expect(joinReplay.eventos.map((e) => Number(e.valor))).toEqual([600, 675]);

    // Verifica persistência durável no PostgreSQL pelo persistence-worker / E1 (Invariante iv)
    const persisted = await waitForCondition(
      () => {
        const rows = pgQueryJson(
          `SELECT id, valor::float8 AS valor, sequencia
           FROM lances
           WHERE leilao_id = ${auction.id}
           ORDER BY sequencia ASC`
        );
        return rows.length === 3 ? rows : false;
      },
      { timeoutMs: 8000, description: 'persistência dos 3 lances no PostgreSQL' }
    );

    expect(persisted.map((r) => r.id)).toEqual(acceptedIds);
    expect(persisted.map((r) => r.sequencia)).toEqual([1, 2, 3]);
    expect(persisted.map((r) => r.valor)).toEqual([550, 600, 675]);
  });

  test('4. Soft Close redefine o prazo restante para 30s sem somar cumulativamente', async () => {
    const bidder1 = await loginUser('soft_1');
    const bidder2 = await loginUser('soft_2');

    // Cria leilão com apenas 12s de duração (< janela de 30s do soft close)
    const auction = await createTestAuction(organizer.token, {
      descricao: 'Soft Close Reset 30s Jest',
      preco_inicial: 100,
      incremento_minimo: 10,
      duracao_segundos: 12,
      abrir_imediatamente: true,
    });

    const bid1 = await apiRequest('/api/lances', {
      method: 'POST',
      token: bidder1.token,
      clientIp: bidder1.clientIp,
      body: { auction_id: auction.id, amount: 110 },
    });
    expect(bid1.status).toBe(201);
    expect(bid1.body.lance.prorrogado).toBe(true);

    const remaining1Ms =
      new Date(bid1.body.lance.fim).getTime() -
      new Date(bid1.body.lance.aceito_em).getTime();
    // Deve redefinir para 30.000ms (e NÃO 12s + 30s = 42.000ms)
    expect(remaining1Ms).toBeGreaterThanOrEqual(29_500);
    expect(remaining1Ms).toBeLessThanOrEqual(30_500);

    await sleep(600);

    const bid2 = await apiRequest('/api/lances', {
      method: 'POST',
      token: bidder2.token,
      clientIp: bidder2.clientIp,
      body: { auction_id: auction.id, amount: 120 },
    });
    expect(bid2.status).toBe(201);
    expect(bid2.body.lance.prorrogado).toBe(true);

    const remaining2Ms =
      new Date(bid2.body.lance.fim).getTime() -
      new Date(bid2.body.lance.aceito_em).getTime();
    expect(remaining2Ms).toBeGreaterThanOrEqual(29_500);
    expect(remaining2Ms).toBeLessThanOrEqual(30_500);
  });

  test('5. Teto máximo de 5 minutos (fim_original + 300s) e encerramento automático + rejeição pós-fim (Invariantes ii e vi)', async () => {
    const bidder1 = await loginUser('cap_1');
    const bidder2 = await loginUser('cap_2');

    const auction = await createTestAuction(organizer.token, {
      descricao: 'Hard Cap 5min + Fechamento Automático Jest',
      preco_inicial: 300,
      incremento_minimo: 15,
      duracao_segundos: 25,
      abrir_imediatamente: true,
    });

    const ws = await connectSocket({ clientIp: makeClientIp(401) });
    openSockets.push(ws);
    let closedEvent = null;
    ws.socket.on('leilao.encerrado', (ev) => {
      if (Number(ev.leilao_id) === auction.id) {
        closedEvent = ev;
      }
    });
    await ws.joinAuction({ auction_id: auction.id });

    // Posiciona o leilão faltando 2s para o fim atual e 4s para o teto fim_original + 300s
    const adjusted = setAuctionCapWindow(auction.id, {
      remainingFimSec: 2,
      remainingCapSec: 4,
      maxExtensionSec: 300,
    });
    const hardCapMs = Number(adjusted.fim_original_ms) + 300_000;

    // 1º lance: t + 30s ultrapassaria fim_original + 300s, logo fim é cravado no teto máximo!
    const bidAtCap = await apiRequest('/api/lances', {
      method: 'POST',
      token: bidder1.token,
      clientIp: bidder1.clientIp,
      body: { auction_id: auction.id, amount: 315 },
    });
    expect(bidAtCap.status).toBe(201);
    expect(bidAtCap.body.lance.prorrogado).toBe(true);
    expect(Math.abs(new Date(bidAtCap.body.lance.fim).getTime() - hardCapMs)).toBeLessThanOrEqual(
      50
    );

    // 2º lance antes do teto expirar: aceito, mas NÃO prorroga além de fim_original + 300s
    const bid2 = await apiRequest('/api/lances', {
      method: 'POST',
      token: bidder2.token,
      clientIp: bidder2.clientIp,
      body: { auction_id: auction.id, amount: 330 },
    });
    expect(bid2.status).toBe(201);
    expect(bid2.body.lance.prorrogado).toBe(false);
    expect(Math.abs(new Date(bid2.body.lance.fim).getTime() - hardCapMs)).toBeLessThanOrEqual(50);

    // Aguarda o agendador do auction-service encerrar o leilão no teto e difundir leilao.encerrado
    await waitForCondition(() => closedEvent !== null, {
      timeoutMs: 8000,
      description: 'evento leilao.encerrado emitido pelo scheduler após atingir o teto de 5 min',
    });

    expect(closedEvent.vencedor_id).toBe(bidder2.usuario.id);
    expect(Number(closedEvent.valor_final)).toBe(330);

    // Qualquer lance enviado após o encerramento deve ser rejeitado (Invariante ii)
    const lateBid = await apiRequest('/api/lances', {
      method: 'POST',
      token: bidder1.token,
      clientIp: bidder1.clientIp,
      body: { auction_id: auction.id, amount: 400 },
    });
    expect(lateBid.status).toBe(409);
    expect(lateBid.body.aceito).toBe(false);
    expect(lateBid.body.motivo).toBe('leilão encerrado');

    // Confirma estado final consolidado na API
    const finalDetails = await apiRequest(`/api/leiloes/${auction.id}`);
    expect(finalDetails.status).toBe(200);
    expect(finalDetails.body.leilao.status).toBe('encerrado');
    expect(finalDetails.body.leilao.vencedor_id).toBe(bidder2.usuario.id);
    expect(
      new Date(finalDetails.body.leilao.fim).getTime() -
        new Date(finalDetails.body.leilao.fim_original).getTime()
    ).toBeLessThanOrEqual(300_050);
  });

  test('6. Observabilidade: Grafana e Prometheus respondem e coletam métricas das réplicas', async () => {
    const grafanaHealth = await apiRequest('/grafana/api/health');
    expect(grafanaHealth.status).toBe(200);
    expect(grafanaHealth.body.database).toBe('ok');

    const dashRes = await apiRequest('/grafana/api/dashboards/uid/leiloes-online');
    expect(dashRes.status).toBe(200);
    expect(dashRes.body.dashboard.uid).toBe('leiloes-online');

    const promTargets = await apiRequest(
      '/grafana/api/datasources/proxy/uid/prometheus/api/v1/targets'
    );
    expect(promTargets.status).toBe(200);
    const activeJobs = new Set(
      promTargets.body.data.activeTargets
        .filter((t) => t.health === 'up')
        .map((t) => t.labels.job)
    );
    expect(activeJobs.has('auth-service')).toBe(true);
    expect(activeJobs.has('auction-service')).toBe(true);
    expect(activeJobs.has('bid-service')).toBe(true);
    expect(activeJobs.has('notification-service')).toBe(true);
    expect(activeJobs.has('persistence-worker')).toBe(true);
  });
});
