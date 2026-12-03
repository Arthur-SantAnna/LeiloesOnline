'use strict';

/**
 * Cliente Web — Sistema Distribuído de Leilões Online em Tempo Real
 * RF1 (login JWT), RF2 (criar/abrir), RF3 (listar), RF4 (lances),
 * RF5 (tempo real via WebSocket + replay por sequência), RF6 (encerramento + soft close).
 */

const SESSION_KEY = 'leiloes_session_v1';
const TAB_LOGGED_OUT_KEY = 'leiloes_tab_logged_out_v1';
const LIST_POLL_INTERVAL_MS = 3000;

const currencyFormatter = new Intl.NumberFormat('pt-BR', {
  style: 'currency',
  currency: 'BRL',
  minimumFractionDigits: 2,
  maximumFractionDigits: 2,
});

const timeFormatter = new Intl.DateTimeFormat('pt-BR', {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
});

// ============================================================================
// Estado Global da Aplicação
// ============================================================================
const state = {
  token: null,
  usuario: null,
  lastSessionCheckMs: 0,

  // Offset do relógio do servidor: serverTimeMs ~= Date.now() + serverOffsetMs
  serverOffsetMs: 0,

  // Rota atual: 'login' | 'list' | 'auction'
  view: 'login',

  // Lista de leilões
  auctions: [],
  filter: 'todos',
  listPollTimer: null,
  listTickTimer: null,
  listCloseRefreshTimer: null,
  listFetchInFlight: false,

  // Leilão ao vivo
  currentAuctionId: null,
  currentAuction: null,
  bidsBySeq: new Map(), // sequencia -> bid object
  lastSequence: 0,
  isSubmittingBid: false,
  countdownTimer: null,
  closeFallbackTimer: null,
  softCloseNoticeTimeout: null,
  replayInFlight: false,

  // Socket.IO
  socket: null,
  wsStatus: 'disconnected', // 'connected' | 'reconnecting' | 'disconnected'
  wsReplica: null,
  hasConnectedOnce: false,
};

// ============================================================================
// Referências DOM
// ============================================================================
const el = {
  srPolite: document.getElementById('sr-polite'),
  srAssertive: document.getElementById('sr-assertive'),
  toastContainer: document.getElementById('toast-container'),

  // Topbar
  wsGlobalBadge: document.getElementById('ws-global-badge'),
  wsGlobalText: document.getElementById('ws-global-text'),
  userSessionBar: document.getElementById('user-session-bar'),
  userAvatar: document.getElementById('user-avatar'),
  userApelidoLabel: document.getElementById('user-apelido-label'),
  btnLogout: document.getElementById('btn-logout'),

  // Views
  viewLogin: document.getElementById('view-login'),
  viewList: document.getElementById('view-list'),
  viewAuction: document.getElementById('view-auction'),

  // Login
  loginHeading: document.getElementById('login-heading'),
  formLogin: document.getElementById('form-login'),
  inputApelido: document.getElementById('input-apelido'),
  apelidoError: document.getElementById('apelido-error'),
  btnLoginSubmit: document.getElementById('btn-login-submit'),

  // List
  listHeading: document.getElementById('list-heading'),
  btnRefreshList: document.getElementById('btn-refresh-list'),
  btnOpenCreateModal: document.getElementById('btn-open-create-modal'),
  btnEmptyCreate: document.getElementById('btn-empty-create'),
  filterChips: Array.from(document.querySelectorAll('.filter-chip')),
  countTodos: document.getElementById('count-todos'),
  countAberto: document.getElementById('count-aberto'),
  countAgendado: document.getElementById('count-agendado'),
  countEncerrado: document.getElementById('count-encerrado'),
  listFeedback: document.getElementById('list-feedback'),
  auctionsLoading: document.getElementById('auctions-loading'),
  auctionsEmpty: document.getElementById('auctions-empty'),
  auctionsGrid: document.getElementById('auctions-grid'),

  // Auction Detail
  auctionStatusBadge: document.getElementById('auction-status-badge'),
  auctionReplicaPill: document.getElementById('auction-replica-pill'),
  auctionLoading: document.getElementById('auction-loading'),
  auctionErrorBox: document.getElementById('auction-error-box'),
  auctionContent: document.getElementById('auction-content'),
  auctionIdLabel: document.getElementById('auction-id-label'),
  auctionTitle: document.getElementById('auction-title'),

  countdownCard: document.getElementById('countdown-card'),
  countdownLabel: document.getElementById('countdown-label'),
  countdownValue: document.getElementById('countdown-value'),
  countdownSub: document.getElementById('countdown-sub'),

  softCloseBanner: document.getElementById('soft-close-banner'),
  softCloseText: document.getElementById('soft-close-text'),

  closedWinnerBanner: document.getElementById('closed-winner-banner'),
  winnerBannerTitle: document.getElementById('winner-banner-title'),
  winnerBannerDesc: document.getElementById('winner-banner-desc'),

  kpiCurrentLabel: document.getElementById('kpi-current-label'),
  kpiHighestBid: document.getElementById('kpi-highest-bid'),
  kpiLeaderLabel: document.getElementById('kpi-leader-label'),
  kpiLeader: document.getElementById('kpi-leader'),
  kpiIncrement: document.getElementById('kpi-increment'),
  kpiBidCount: document.getElementById('kpi-bid-count'),

  scheduledActionBox: document.getElementById('scheduled-action-box'),
  btnOpenScheduledAuction: document.getElementById('btn-open-scheduled-auction'),

  // Bid Panel
  bidPanel: document.getElementById('bid-panel'),
  nextMinLabel: document.getElementById('next-min-label'),
  bidFeedback: document.getElementById('bid-feedback'),
  btnQuick1x: document.getElementById('btn-quick-1x'),
  btnQuick2x: document.getElementById('btn-quick-2x'),
  btnQuick5x: document.getElementById('btn-quick-5x'),
  quick1xVal: document.getElementById('quick-1x-val'),
  quick2xVal: document.getElementById('quick-2x-val'),
  quick5xVal: document.getElementById('quick-5x-val'),
  formCustomBid: document.getElementById('form-custom-bid'),
  inputCustomBid: document.getElementById('input-custom-bid'),
  customBidError: document.getElementById('custom-bid-error'),
  btnCustomBidSubmit: document.getElementById('btn-custom-bid-submit'),

  // History
  historySeqBadge: document.getElementById('history-seq-badge'),
  historyEmpty: document.getElementById('history-empty'),
  historyTableWrap: document.getElementById('history-table-wrap'),
  historyTbody: document.getElementById('history-tbody'),

  // Create Modal
  modalCreate: document.getElementById('modal-create-auction'),
  formCreate: document.getElementById('form-create-auction'),
  createFormError: document.getElementById('create-form-error'),
  createDescricao: document.getElementById('create-descricao'),
  createPreco: document.getElementById('create-preco'),
  createIncremento: document.getElementById('create-incremento'),
  createDuracao: document.getElementById('create-duracao'),
  createAbrirAgora: document.getElementById('create-abrir-agora'),
  btnCancelCreate: document.getElementById('btn-cancel-create'),
  btnSubmitCreate: document.getElementById('btn-submit-create'),
  durationPresets: Array.from(document.querySelectorAll('.duration-preset')),
};

// ============================================================================
// Utilitários
// ============================================================================
function formatBRL(value) {
  const num = Number(value);
  if (!Number.isFinite(num)) return 'R$ 0,00';
  return currencyFormatter.format(num);
}

function formatInputDecimal(value) {
  const num = Number(value);
  if (!Number.isFinite(num)) return '';
  return num.toFixed(2).replace('.', ',');
}

/**
 * Converte texto monetário pt-BR ou en-US (ex.: "1.250,50", "1250,50", "1250.50") em número.
 */
function parseMoneyInput(raw) {
  if (typeof raw !== 'string') return NaN;
  const cleaned = raw.trim().replace(/[R$\s]/g, '');
  if (!cleaned) return NaN;

  let normalized = cleaned;
  if (cleaned.includes(',') && cleaned.includes('.')) {
    // Ex.: 1.250,50 -> 1250.50
    normalized = cleaned.replace(/\./g, '').replace(',', '.');
  } else if (cleaned.includes(',')) {
    normalized = cleaned.replace(',', '.');
  }

  if (!/^\d+(\.\d{1,2})?$/.test(normalized)) {
    return NaN;
  }
  return Number(normalized);
}

function formatTimeOfDay(isoString) {
  if (!isoString) return '--:--:--';
  const date = new Date(isoString);
  if (Number.isNaN(date.getTime())) return '--:--:--';
  return timeFormatter.format(date);
}

function getServerNowMs() {
  return Date.now() + state.serverOffsetMs;
}

function updateServerOffset(serverIso, requestStartedMs) {
  if (!serverIso) return;
  const serverMs = Date.parse(serverIso);
  if (!Number.isFinite(serverMs)) return;
  const nowMs = Date.now();
  const halfRtt = requestStartedMs ? Math.max(0, (nowMs - requestStartedMs) / 2) : 0;
  state.serverOffsetMs = serverMs - (nowMs - halfRtt);
}

function formatCountdown(remainingMs) {
  const clamped = Math.max(0, remainingMs);
  if (clamped < 10_000 && clamped > 0) {
    const secs = Math.floor(clamped / 1000);
    const tenths = Math.floor((clamped % 1000) / 100);
    return `00:0${secs}.${tenths}`;
  }
  const totalSeconds = Math.ceil(clamped / 1000);
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;

  const mm = String(minutes).padStart(2, '0');
  const ss = String(seconds).padStart(2, '0');
  if (hours > 0) {
    return `${String(hours).padStart(2, '0')}:${mm}:${ss}`;
  }
  return `${mm}:${ss}`;
}

function announce(message, urgency = 'polite') {
  const target = urgency === 'assertive' ? el.srAssertive : el.srPolite;
  if (!target) return;
  target.textContent = '';
  requestAnimationFrame(() => {
    target.textContent = message;
  });
}

function showToast(message, variant = 'info', durationMs = 4000) {
  const toast = document.createElement('div');
  toast.className = `toast toast--${variant}`;
  toast.textContent = message;
  el.toastContainer.appendChild(toast);

  window.setTimeout(() => {
    toast.remove();
  }, durationMs);
}

function setBanner(element, message, variant = 'info') {
  if (!message) {
    element.hidden = true;
    element.textContent = '';
    return;
  }
  element.className = `banner banner--${variant}`;
  element.textContent = message;
  element.hidden = false;
}

function statusMeta(status) {
  switch (status) {
    case 'aberto':
      return { label: 'Ativo', badgeClass: 'badge-active' };
    case 'agendado':
      return { label: 'Agendado', badgeClass: 'badge-scheduled' };
    case 'encerrado':
      return { label: 'Encerrado', badgeClass: 'badge-closed' };
    default:
      return { label: status || 'Desconhecido', badgeClass: 'badge-neutral' };
  }
}

// ============================================================================
// Persistência de Sessão (JWT local + isolamento por aba)
// ============================================================================
function saveSession(token, usuario) {
  state.token = token;
  state.usuario = usuario;
  const serialized = JSON.stringify({ token, usuario });
  try {
    sessionStorage.setItem(SESSION_KEY, serialized);
    sessionStorage.removeItem(TAB_LOGGED_OUT_KEY);
    localStorage.setItem(SESSION_KEY, serialized);
  } catch (_err) {
    // Ignora falhas de storage em modo privado restrito
  }
}

function clearTabSession() {
  state.token = null;
  state.usuario = null;
  try {
    sessionStorage.removeItem(SESSION_KEY);
    sessionStorage.setItem(TAB_LOGGED_OUT_KEY, '1');
  } catch (_err) {
    // noop
  }
}

function loadStoredSession() {
  try {
    const tabRaw = sessionStorage.getItem(SESSION_KEY);
    if (tabRaw) {
      return JSON.parse(tabRaw);
    }
    if (sessionStorage.getItem(TAB_LOGGED_OUT_KEY) === '1') {
      return null;
    }
    const localRaw = localStorage.getItem(SESSION_KEY);
    if (localRaw) {
      const parsed = JSON.parse(localRaw);
      sessionStorage.setItem(SESSION_KEY, localRaw);
      return parsed;
    }
  } catch (_err) {
    return null;
  }
  return null;
}

// ============================================================================
// Cliente HTTP (fetch)
// ============================================================================
async function apiFetch(path, options = {}) {
  const startedAt = Date.now();
  const headers = {
    Accept: 'application/json',
    ...(options.body ? { 'Content-Type': 'application/json' } : {}),
    ...(state.token ? { Authorization: `Bearer ${state.token}` } : {}),
    ...(options.headers || {}),
  };

  const response = await fetch(path, {
    ...options,
    headers,
  });

  let data = null;
  const contentType = response.headers.get('content-type') || '';
  if (contentType.includes('application/json')) {
    data = await response.json().catch(() => null);
  }

  if (data && data.tempo_servidor) {
    updateServerOffset(data.tempo_servidor, startedAt);
  }

  return { ok: response.ok, status: response.status, data };
}

// ============================================================================
// UI da Barra Superior e WebSocket Badge
// ============================================================================
function renderTopbarSession() {
  if (state.usuario) {
    el.userSessionBar.hidden = false;
    el.userApelidoLabel.textContent = state.usuario.apelido;
    el.userAvatar.textContent = state.usuario.apelido.slice(0, 1).toUpperCase();
  } else {
    el.userSessionBar.hidden = true;
  }
}

function updateWsBadge(status, replica = null) {
  state.wsStatus = status;
  if (replica) {
    state.wsReplica = replica;
  }

  if (state.view !== 'auction') {
    el.wsGlobalBadge.hidden = true;
    return;
  }

  el.wsGlobalBadge.hidden = false;
  el.wsGlobalBadge.className = 'status-pill';

  if (status === 'connected') {
    el.wsGlobalBadge.classList.add('status-pill--connected');
    el.wsGlobalText.textContent = 'Ao vivo (WebSocket)';
  } else if (status === 'reconnecting') {
    el.wsGlobalBadge.classList.add('status-pill--reconnecting');
    el.wsGlobalText.textContent = 'Reconectando...';
  } else {
    el.wsGlobalBadge.classList.add('status-pill--disconnected');
    el.wsGlobalText.textContent = 'Desconectado';
  }

  if (state.wsReplica) {
    el.auctionReplicaPill.textContent = `Réplica: ${state.wsReplica}`;
    el.auctionReplicaPill.hidden = false;
  } else {
    el.auctionReplicaPill.hidden = true;
  }
}

// ============================================================================
// Roteamento (SPA por hash)
// ============================================================================
function parseRoute() {
  const hash = window.location.hash || '#/';
  const match = hash.match(/^#\/leilao\/(\d+)$/);
  if (match) {
    return { view: 'auction', auctionId: Number(match[1]) };
  }
  return { view: 'list', auctionId: null };
}

function showView(viewName) {
  state.view = viewName;
  el.viewLogin.hidden = viewName !== 'login';
  el.viewList.hidden = viewName !== 'list';
  el.viewAuction.hidden = viewName !== 'auction';

  if (viewName !== 'list') {
    stopListTimers();
  }
  if (viewName !== 'auction') {
    leaveLiveAuction();
    el.wsGlobalBadge.hidden = true;
  }
}

async function revalidateActiveSession({ force = false } = {}) {
  if (!state.token || !state.usuario) return false;
  const now = Date.now();
  if (!force && now - state.lastSessionCheckMs < 3000) {
    return true;
  }
  try {
    const me = await apiFetch('/api/auth/me');
    if (me.ok && me.data && me.data.usuario) {
      state.lastSessionCheckMs = now;
      saveSession(state.token, me.data.usuario);
      return true;
    }
    if (me.status === 401) {
      clearTabSession();
      disconnectSocket();
      showToast('Sua sessão era de uma execução anterior. Entre novamente com seu apelido.', 'warning', 5000);
      return false;
    }
  } catch (_err) {
    // Mantém sessão local em caso de oscilação momentânea de rede
  }
  return true;
}

async function handleRouteChange() {
  if (state.token && state.usuario) {
    await revalidateActiveSession();
  }
  renderTopbarSession();

  if (!state.token || !state.usuario) {
    showView('login');
    document.title = 'Entrar | Leilões Online em Tempo Real';
    el.inputApelido.focus();
    return;
  }

  const route = parseRoute();
  if (route.view === 'auction' && route.auctionId) {
    showView('auction');
    await enterLiveAuction(route.auctionId);
  } else {
    showView('list');
    document.title = 'Leilões | Leilões Online em Tempo Real';
    await loadAuctionsList();
    startListTimers();
  }
}

// ============================================================================
// Fluxo 1: Login por Apelido (RF1)
// ============================================================================
function setLoginError(message) {
  if (!message) {
    el.apelidoError.hidden = true;
    el.apelidoError.textContent = '';
    el.inputApelido.removeAttribute('aria-invalid');
  } else {
    el.apelidoError.textContent = message;
    el.apelidoError.hidden = false;
    el.inputApelido.setAttribute('aria-invalid', 'true');
  }
}

async function handleLoginSubmit(event) {
  event.preventDefault();
  const apelido = el.inputApelido.value.trim();

  if (apelido.length < 2 || apelido.length > 100) {
    setLoginError('Informe um apelido com 2 a 100 caracteres.');
    el.inputApelido.focus();
    return;
  }

  setLoginError('');
  el.btnLoginSubmit.disabled = true;
  el.btnLoginSubmit.textContent = 'Entrando...';

  try {
    const res = await apiFetch('/api/auth/login', {
      method: 'POST',
      body: JSON.stringify({ apelido }),
    });

    if (!res.ok || !res.data || !res.data.token) {
      const msg = (res.data && res.data.erro) || 'Não foi possível entrar. Tente novamente.';
      setLoginError(msg);
      el.inputApelido.focus();
      return;
    }

    saveSession(res.data.token, res.data.usuario);
    el.formLogin.reset();
    showToast(`Bem-vindo(a), ${res.data.usuario.apelido}!`, 'success');
    announce(`Sessão iniciada como ${res.data.usuario.apelido}.`);
    await handleRouteChange();
  } catch (_err) {
    setLoginError('Erro de conexão com o servidor. Verifique se o sistema está no ar.');
  } finally {
    el.btnLoginSubmit.disabled = false;
    el.btnLoginSubmit.textContent = 'Entrar e ver leilões';
  }
}

function handleLogout() {
  clearTabSession();
  disconnectSocket();
  showToast('Sessão encerrada nesta aba.', 'info');
  handleRouteChange();
}

// ============================================================================
// Fluxo 2: Lista de Leilões, Criação e Abertura (RF2, RF3)
// ============================================================================
function startListTimers() {
  stopListTimers();
  state.listPollTimer = window.setInterval(() => {
    if (state.view === 'list' && document.visibilityState === 'visible') {
      loadAuctionsList({ silent: true });
    }
  }, LIST_POLL_INTERVAL_MS);

  state.listTickTimer = window.setInterval(() => {
    if (state.view === 'list' && document.visibilityState === 'visible') {
      updateListCardCountdowns();
    }
  }, 1000);
}

function stopListTimers() {
  if (state.listPollTimer) {
    window.clearInterval(state.listPollTimer);
    state.listPollTimer = null;
  }
  if (state.listTickTimer) {
    window.clearInterval(state.listTickTimer);
    state.listTickTimer = null;
  }
  if (state.listCloseRefreshTimer) {
    window.clearTimeout(state.listCloseRefreshTimer);
    state.listCloseRefreshTimer = null;
  }
}

async function loadAuctionsList({ silent = false } = {}) {
  if (silent && state.listFetchInFlight) {
    return;
  }
  state.listFetchInFlight = true;

  if (!silent) {
    el.auctionsLoading.hidden = false;
    el.auctionsEmpty.hidden = true;
    setBanner(el.listFeedback, null);
  }

  try {
    const res = await apiFetch('/api/leiloes?status=todos');
    if (!res.ok || !res.data) {
      if (!silent) {
        setBanner(el.listFeedback, 'Não foi possível carregar os leilões no momento.', 'error');
      }
      return;
    }

    state.auctions = Array.isArray(res.data.leiloes) ? res.data.leiloes : [];
    renderAuctionsList();
  } catch (_err) {
    if (!silent) {
      setBanner(el.listFeedback, 'Falha de rede ao buscar os leilões.', 'error');
    }
  } finally {
    state.listFetchInFlight = false;
    el.auctionsLoading.hidden = true;
  }
}

function renderAuctionsList() {
  const counts = {
    todos: state.auctions.length,
    aberto: 0,
    agendado: 0,
    encerrado: 0,
  };

  for (const auc of state.auctions) {
    if (counts[auc.status] !== undefined) {
      counts[auc.status] += 1;
    }
  }

  el.countTodos.textContent = String(counts.todos);
  el.countAberto.textContent = String(counts.aberto);
  el.countAgendado.textContent = String(counts.agendado);
  el.countEncerrado.textContent = String(counts.encerrado);

  const filtered =
    state.filter === 'todos'
      ? state.auctions
      : state.auctions.filter((a) => a.status === state.filter);

  el.auctionsGrid.textContent = '';

  if (filtered.length === 0) {
    el.auctionsEmpty.hidden = false;
    return;
  }
  el.auctionsEmpty.hidden = true;

  const fragment = document.createDocumentFragment();
  for (const auc of filtered) {
    fragment.appendChild(createAuctionCardElement(auc));
  }
  el.auctionsGrid.appendChild(fragment);
  updateListCardCountdowns();
}

function createAuctionCardElement(auc) {
  const li = document.createElement('li');
  li.className = 'auction-card-item';

  const article = document.createElement('article');
  article.className = 'auction-card';

  const top = document.createElement('div');
  const topHeader = document.createElement('div');
  topHeader.className = 'auction-card-top';

  const idSpan = document.createElement('span');
  idSpan.className = 'muted small tabular-nums';
  idSpan.textContent = `Leilão #${auc.id}`;

  const meta = statusMeta(auc.status);
  const badge = document.createElement('span');
  badge.className = `badge ${meta.badgeClass}`;
  badge.textContent = meta.label;

  topHeader.append(idSpan, badge);

  const title = document.createElement('h2');
  title.className = 'auction-card-title';
  title.textContent = auc.descricao;

  top.append(topHeader, title);

  const stats = document.createElement('dl');
  stats.className = 'auction-card-stats';

  const hasBid = auc.maior_lance !== null && auc.maior_lance !== undefined;
  const priceDiv = document.createElement('div');
  const priceDt = document.createElement('dt');
  priceDt.textContent = hasBid ? 'Maior lance' : 'Preço inicial';
  const priceDd = document.createElement('dd');
  priceDd.className = 'tabular-nums';
  priceDd.textContent = formatBRL(hasBid ? auc.maior_lance : auc.preco_inicial);
  priceDiv.append(priceDt, priceDd);

  const secondDiv = document.createElement('div');
  const secondDt = document.createElement('dt');
  const secondDd = document.createElement('dd');
  if (auc.status === 'encerrado') {
    secondDt.textContent = 'Vencedor';
    secondDd.textContent = auc.vencedor_apelido || 'Sem lances';
  } else {
    secondDt.textContent = hasBid ? 'Líder atual' : 'Incremento mín.';
    secondDd.textContent = hasBid
      ? auc.lider_apelido || '—'
      : formatBRL(auc.incremento_minimo);
  }
  secondDiv.append(secondDt, secondDd);

  stats.append(priceDiv, secondDiv);

  const footer = document.createElement('div');
  footer.className = 'auction-card-footer';

  const timerRow = document.createElement('div');
  timerRow.className = 'auction-card-timer';
  const timerLeft = document.createElement('span');
  const timerRight = document.createElement('span');
  timerRight.className = 'tabular-nums';

  if (auc.status === 'aberto') {
    timerLeft.textContent = 'Encerra em:';
    timerRight.dataset.countdownFim = auc.fim;
    timerRight.textContent = '--:--';
  } else if (auc.status === 'agendado') {
    const plannedDurationMs = Date.parse(auc.fim_original) - Date.parse(auc.inicio);
    timerLeft.textContent = 'Duração ao abrir:';
    timerRight.textContent =
      Number.isFinite(plannedDurationMs) && plannedDurationMs > 0
        ? formatCountdown(plannedDurationMs)
        : 'Aguardando abertura';
  } else {
    timerLeft.textContent = `Lances: ${auc.sequencia || 0}`;
    timerRight.textContent = `Encerrado às ${formatTimeOfDay(auc.fim)}`;
  }
  timerRow.append(timerLeft, timerRight);

  const actions = document.createElement('div');
  actions.className = 'auction-card-actions';

  const openLink = document.createElement('a');
  openLink.href = `#/leilao/${auc.id}`;
  openLink.className = auc.status === 'aberto' ? 'btn btn-primary' : 'btn btn-secondary';
  openLink.textContent =
    auc.status === 'aberto'
      ? 'Entrar no leilão'
      : auc.status === 'encerrado'
        ? 'Ver resultado'
        : 'Detalhes';
  actions.appendChild(openLink);

  if (auc.status === 'agendado') {
    const openBtn = document.createElement('button');
    openBtn.type = 'button';
    openBtn.className = 'btn btn-primary';
    openBtn.textContent = 'Abrir agora';
    openBtn.addEventListener('click', () => handleOpenScheduledAuction(auc.id, openBtn, auc));
    actions.appendChild(openBtn);
  }

  footer.append(timerRow, actions);
  article.append(top, stats, footer);
  li.appendChild(article);
  return li;
}

function updateListCardCountdowns() {
  const nowMs = getServerNowMs();
  const nodes = el.auctionsGrid.querySelectorAll('[data-countdown-fim]');
  let anyExpired = false;

  for (const node of nodes) {
    const fimMs = Date.parse(node.dataset.countdownFim);
    if (!Number.isFinite(fimMs)) continue;
    const remaining = fimMs - nowMs;
    if (remaining <= 0) {
      node.textContent = 'Encerrando...';
      node.parentElement.classList.add('auction-card-timer--urgent');
      anyExpired = true;
    } else {
      node.textContent = formatCountdown(remaining);
      node.parentElement.classList.toggle('auction-card-timer--urgent', remaining <= 30_000);
    }
  }

  if (anyExpired && !state.listCloseRefreshTimer && state.view === 'list') {
    state.listCloseRefreshTimer = window.setTimeout(() => {
      state.listCloseRefreshTimer = null;
      if (state.view === 'list' && document.visibilityState === 'visible') {
        loadAuctionsList({ silent: true });
      }
    }, 900);
  }
}

function computeScheduledDurationSeconds(auc) {
  if (!auc) return 180;
  const inicioMs = Date.parse(auc.inicio);
  const fimOrigMs = Date.parse(auc.fim_original);
  if (Number.isFinite(inicioMs) && Number.isFinite(fimOrigMs) && fimOrigMs > inicioMs) {
    return Math.max(10, Math.round((fimOrigMs - inicioMs) / 1000));
  }
  return 180;
}

async function handleOpenScheduledAuction(auctionId, triggerBtn, auctionObj = null) {
  if (triggerBtn) {
    triggerBtn.disabled = true;
    triggerBtn.textContent = 'Abrindo...';
  }

  const targetAuction =
    auctionObj ||
    (state.currentAuction && state.currentAuction.id === auctionId ? state.currentAuction : null) ||
    state.auctions.find((a) => a.id === auctionId) ||
    null;
  const duracaoSegundos = computeScheduledDurationSeconds(targetAuction);

  try {
    const res = await apiFetch(`/api/leiloes/${auctionId}/abrir`, {
      method: 'POST',
      body: JSON.stringify({ duracao_segundos: duracaoSegundos }),
    });
    if (!res.ok) {
      const msg = (res.data && res.data.erro) || 'Não foi possível abrir o leilão.';
      showToast(msg, 'error');
      return;
    }
    showToast(`Leilão #${auctionId} aberto para lances!`, 'success');
    announce(`Leilão ${auctionId} aberto para lances.`);

    if (state.view === 'list') {
      await loadAuctionsList({ silent: true });
    } else if (state.view === 'auction' && state.currentAuctionId === auctionId) {
      await fetchAuctionDetail(auctionId);
    }
  } catch (_err) {
    showToast('Erro de conexão ao abrir o leilão.', 'error');
  } finally {
    if (triggerBtn) {
      triggerBtn.disabled = false;
      triggerBtn.textContent = 'Abrir agora';
    }
  }
}

// Modal Criar Leilão (RF2)
function openCreateAuctionModal() {
  setBanner(el.createFormError, null);
  el.modalCreate.returnValue = '';
  el.modalCreate.showModal();
  el.createDescricao.focus();
}

async function handleCreateAuctionSubmit(event) {
  event.preventDefault();
  setBanner(el.createFormError, null);

  const descricao = el.createDescricao.value.trim();
  const precoInicial = parseMoneyInput(el.createPreco.value);
  const incrementoMinimo = parseMoneyInput(el.createIncremento.value);
  const duracaoSegundos = Number(el.createDuracao.value.trim());
  const abrirImediatamente = el.createAbrirAgora.checked;

  if (descricao.length < 2) {
    setBanner(el.createFormError, 'Informe uma descrição com pelo menos 2 caracteres.', 'error');
    el.createDescricao.focus();
    return;
  }
  if (!Number.isFinite(precoInicial) || precoInicial < 0) {
    setBanner(el.createFormError, 'Informe um preço inicial válido (maior ou igual a zero).', 'error');
    el.createPreco.focus();
    return;
  }
  if (!Number.isFinite(incrementoMinimo) || incrementoMinimo <= 0) {
    setBanner(el.createFormError, 'Informe um incremento mínimo maior que zero.', 'error');
    el.createIncremento.focus();
    return;
  }
  if (!Number.isInteger(duracaoSegundos) || duracaoSegundos < 10 || duracaoSegundos > 86400 * 30) {
    setBanner(el.createFormError, 'Informe uma duração inteira entre 10 e 2592000 segundos.', 'error');
    el.createDuracao.focus();
    return;
  }

  el.btnSubmitCreate.disabled = true;
  el.btnSubmitCreate.textContent = 'Criando...';

  try {
    const res = await apiFetch('/api/leiloes', {
      method: 'POST',
      body: JSON.stringify({
        descricao,
        preco_inicial: precoInicial,
        incremento_minimo: incrementoMinimo,
        duracao_segundos: duracaoSegundos,
        abrir_imediatamente: abrirImediatamente,
      }),
    });

    if (!res.ok || !res.data || !res.data.leilao) {
      const msg = (res.data && res.data.erro) || 'Não foi possível criar o leilão.';
      setBanner(el.createFormError, msg, 'error');
      return;
    }

    const created = res.data.leilao;
    el.modalCreate.close('created');
    el.formCreate.reset();
    el.createPreco.value = '100,00';
    el.createIncremento.value = '10,00';
    el.createDuracao.value = '120';
    el.createAbrirAgora.checked = true;

    showToast(`Leilão #${created.id} criado com sucesso!`, 'success');
    await loadAuctionsList({ silent: true });
  } catch (_err) {
    setBanner(el.createFormError, 'Erro de conexão ao criar o leilão.', 'error');
  } finally {
    el.btnSubmitCreate.disabled = false;
    el.btnSubmitCreate.textContent = 'Criar leilão';
  }
}

// ============================================================================
// Fluxo 3: Página do Leilão ao Vivo (RF4, RF5, RF6)
// ============================================================================
async function enterLiveAuction(auctionId) {
  leaveLiveAuction();
  state.currentAuctionId = auctionId;
  state.bidsBySeq = new Map();
  state.lastSequence = 0;

  el.auctionLoading.hidden = false;
  el.auctionContent.hidden = true;
  setBanner(el.auctionErrorBox, null);
  setBanner(el.bidFeedback, null);
  el.softCloseBanner.hidden = true;

  const loaded = await fetchAuctionDetail(auctionId);
  el.auctionLoading.hidden = true;

  if (!loaded) return;

  el.auctionContent.hidden = false;
  el.auctionTitle.focus();

  connectSocketForAuction(auctionId);
  startCountdownLoop();
}

function leaveLiveAuction() {
  if (state.countdownTimer) {
    window.clearInterval(state.countdownTimer);
    state.countdownTimer = null;
  }
  if (state.closeFallbackTimer) {
    window.clearTimeout(state.closeFallbackTimer);
    state.closeFallbackTimer = null;
  }
  if (state.softCloseNoticeTimeout) {
    window.clearTimeout(state.softCloseNoticeTimeout);
    state.softCloseNoticeTimeout = null;
  }

  if (state.socket && state.currentAuctionId) {
    try {
      state.socket.emit('leave_auction', { auction_id: state.currentAuctionId });
    } catch (_err) {
      // noop
    }
  }
  disconnectSocket();

  state.currentAuctionId = null;
  state.currentAuction = null;
  state.bidsBySeq = new Map();
  state.lastSequence = 0;
  state.replayInFlight = false;
}

function getContiguousSequence() {
  let seq = 0;
  while (state.bidsBySeq.has(seq + 1)) {
    seq += 1;
  }
  return seq;
}

function getMaxKnownSequence() {
  const auctionSeq = state.currentAuction ? Number(state.currentAuction.sequencia || 0) : 0;
  return Math.max(state.lastSequence, auctionSeq);
}

async function fetchAuctionDetail(auctionId) {
  try {
    const res = await apiFetch(`/api/leiloes/${auctionId}`);
    if (!res.ok || !res.data || !res.data.leilao) {
      const msg = (res.data && res.data.erro) || 'Leilão não encontrado.';
      setBanner(el.auctionErrorBox, msg, 'error');
      return false;
    }

    state.currentAuction = res.data.leilao;
    state.bidsBySeq = new Map();
    state.lastSequence = 0;
    const lances = Array.isArray(res.data.lances) ? res.data.lances : [];
    for (const bid of lances) {
      mergeBidIntoState(bid, { fromRealtime: false });
    }

    document.title = `${state.currentAuction.descricao} | Leilões Online`;
    renderLiveAuction();
    return true;
  } catch (_err) {
    setBanner(el.auctionErrorBox, 'Erro de conexão ao carregar o leilão.', 'error');
    return false;
  }
}

function mergeBidIntoState(rawBid, { fromRealtime = true } = {}) {
  const seq = Number(rawBid.sequencia);
  if (!Number.isInteger(seq) || seq <= 0) return false;

  const normalized = {
    id: rawBid.id || rawBid.lance_id || `seq-${seq}`,
    leilao_id: Number(rawBid.leilao_id || rawBid.auction_id || state.currentAuctionId),
    usuario_id: Number(rawBid.usuario_id),
    apelido: rawBid.apelido || rawBid.usuario_apelido || `Usuário #${rawBid.usuario_id}`,
    valor: Number(rawBid.valor),
    sequencia: seq,
    aceito_em: rawBid.aceito_em,
    fim: rawBid.fim || null,
    prorrogado: Boolean(rawBid.prorrogado),
  };

  const alreadyHad = state.bidsBySeq.has(seq);
  state.bidsBySeq.set(seq, normalized);

  if (seq > state.lastSequence) {
    state.lastSequence = seq;
  }

  if (state.currentAuction) {
    const prevFimMs = Date.parse(state.currentAuction.fim);
    const currentSeq = Number(state.currentAuction.sequencia || 0);

    if (seq >= currentSeq) {
      state.currentAuction.sequencia = seq;
      state.currentAuction.maior_lance = normalized.valor;
      state.currentAuction.lider_id = normalized.usuario_id;
      state.currentAuction.lider_apelido = normalized.apelido;
      state.currentAuction.proximo_lance_minimo = Number(
        (normalized.valor + Number(state.currentAuction.incremento_minimo)).toFixed(2)
      );
    }

    if (normalized.fim) {
      const newFimMs = Date.parse(normalized.fim);
      if (Number.isFinite(newFimMs) && (!Number.isFinite(prevFimMs) || newFimMs > prevFimMs)) {
        state.currentAuction.fim = normalized.fim;
        if (fromRealtime && !alreadyHad) {
          triggerSoftCloseVisual(normalized.fim);
        }
      } else if (fromRealtime && !alreadyHad && normalized.prorrogado) {
        triggerSoftCloseVisual(normalized.fim);
      }
    }
  }

  return !alreadyHad;
}

function triggerSoftCloseVisual(newFimIso) {
  const auc = state.currentAuction;
  if (!auc) return;

  const origMs = Date.parse(auc.fim_original);
  const newMs = Date.parse(newFimIso);
  let extraMsg = 'O cronômetro foi redefinido para 30 segundos.';
  if (Number.isFinite(origMs) && Number.isFinite(newMs)) {
    const extSec = Math.max(0, Math.round((newMs - origMs) / 1000));
    const capSec = 300;
    const remainingCap = Math.max(0, capSec - extSec);
    extraMsg =
      remainingCap > 0
        ? `Cronômetro redefinido para 30s (prorrogação acumulada: +${extSec}s de 300s máx.).`
        : 'Limite máximo de prorrogação (+5 min) atingido: encerramento rígido.';
  }

  el.softCloseText.textContent = extraMsg;
  el.softCloseBanner.hidden = false;

  el.countdownCard.classList.remove('countdown-box--pulse');
  // Reinicia animação CSS
  void el.countdownCard.offsetWidth;
  el.countdownCard.classList.add('countdown-box--pulse');

  showToast('Soft close acionado! Tempo prorrogado.', 'warning');
  announce(`Prorrogação anti-sniping acionada. ${extraMsg}`);

  if (state.softCloseNoticeTimeout) {
    window.clearTimeout(state.softCloseNoticeTimeout);
  }
  state.softCloseNoticeTimeout = window.setTimeout(() => {
    if (state.currentAuction && state.currentAuction.status !== 'aberto') {
      el.softCloseBanner.hidden = true;
    }
  }, 15_000);
}

function applyAuctionClosed(payload) {
  if (!state.currentAuction) return;
  const wasClosed = state.currentAuction.status === 'encerrado';

  state.currentAuction.status = 'encerrado';
  state.currentAuction.proximo_lance_minimo = null;
  if (payload.valor_final !== undefined && payload.valor_final !== null) {
    state.currentAuction.maior_lance = Number(payload.valor_final);
  }
  if (payload.vencedor_id !== undefined) {
    state.currentAuction.vencedor_id = payload.vencedor_id;
    state.currentAuction.lider_id = payload.vencedor_id;
  }
  if (payload.vencedor_apelido !== undefined) {
    state.currentAuction.vencedor_apelido = payload.vencedor_apelido;
    state.currentAuction.lider_apelido = payload.vencedor_apelido;
  }
  if (payload.fim) {
    state.currentAuction.fim = payload.fim;
  }
  if (payload.sequencia_final !== undefined) {
    state.currentAuction.sequencia = Number(payload.sequencia_final);
  }

  el.softCloseBanner.hidden = true;
  renderLiveAuction();

  if (!wasClosed) {
    const winnerText = state.currentAuction.vencedor_apelido
      ? `Vencedor: ${state.currentAuction.vencedor_apelido} com ${formatBRL(state.currentAuction.maior_lance)}!`
      : 'Encerrado sem lances.';
    showToast(`Leilão encerrado! ${winnerText}`, 'success', 6000);
    announce(`Leilão encerrado. ${winnerText}`, 'assertive');
  }
}

function renderLiveAuction() {
  const auc = state.currentAuction;
  if (!auc) return;

  const meta = statusMeta(auc.status);
  el.auctionStatusBadge.className = `badge ${meta.badgeClass}`;
  el.auctionStatusBadge.textContent = meta.label;

  el.auctionIdLabel.textContent = `Leilão #${auc.id}`;
  el.auctionTitle.textContent = auc.descricao;

  const hasBid = auc.maior_lance !== null && auc.maior_lance !== undefined;
  el.kpiCurrentLabel.textContent = hasBid ? 'Maior lance atual' : 'Preço inicial';
  el.kpiHighestBid.textContent = formatBRL(hasBid ? auc.maior_lance : auc.preco_inicial);

  const isClosed = auc.status === 'encerrado';
  const isOpen = auc.status === 'aberto';
  const isScheduled = auc.status === 'agendado';

  el.kpiLeaderLabel.textContent = isClosed ? 'Vencedor' : 'Líder atual';
  const leaderName = isClosed ? auc.vencedor_apelido : auc.lider_apelido;
  if (leaderName) {
    const isMe = state.usuario && Number(auc.lider_id) === Number(state.usuario.id);
    el.kpiLeader.textContent = isMe ? `${leaderName} (você)` : leaderName;
  } else {
    el.kpiLeader.textContent = isClosed ? 'Sem vencedor' : 'Sem lances ainda';
  }

  el.kpiIncrement.textContent = formatBRL(auc.incremento_minimo);
  el.kpiBidCount.textContent = String(Math.max(auc.sequencia || 0, state.bidsBySeq.size));

  // Banner de encerramento (RF6)
  if (isClosed) {
    el.closedWinnerBanner.hidden = false;
    if (auc.vencedor_apelido) {
      const isMe = state.usuario && Number(auc.vencedor_id) === Number(state.usuario.id);
      el.winnerBannerTitle.textContent = isMe
        ? 'Parabéns! Você venceu este leilão!'
        : `Leilão encerrado — Vencedor: ${auc.vencedor_apelido}`;
      el.winnerBannerDesc.textContent = `Arrematado por ${formatBRL(auc.maior_lance)} (${auc.sequencia || state.bidsBySeq.size} lances registrados).`;
    } else {
      el.winnerBannerTitle.textContent = 'Leilão encerrado sem lances';
      el.winnerBannerDesc.textContent = `O item com preço inicial de ${formatBRL(auc.preco_inicial)} não recebeu lances.`;
    }
  } else {
    el.closedWinnerBanner.hidden = true;
  }

  // Agendado
  el.scheduledActionBox.hidden = !isScheduled;

  // Painel de lances (RF4)
  el.bidPanel.hidden = !isOpen;
  if (isOpen) {
    const base = hasBid ? Number(auc.maior_lance) : Number(auc.preco_inicial);
    const inc = Number(auc.incremento_minimo);
    const nextMin = auc.proximo_lance_minimo
      ? Number(auc.proximo_lance_minimo)
      : Number((base + inc).toFixed(2));
    const quick2 = Number((base + inc * 2).toFixed(2));
    const quick5 = Number((base + inc * 5).toFixed(2));

    el.nextMinLabel.textContent = formatBRL(nextMin);
    el.quick1xVal.textContent = formatBRL(nextMin);
    el.quick2xVal.textContent = formatBRL(quick2);
    el.quick5xVal.textContent = formatBRL(quick5);

    el.btnQuick1x.dataset.amount = String(nextMin);
    el.btnQuick2x.dataset.amount = String(quick2);
    el.btnQuick5x.dataset.amount = String(quick5);

    el.inputCustomBid.placeholder = formatInputDecimal(nextMin);
    setBidControlsDisabled(state.isSubmittingBid);
  }

  renderBidHistory();
  updateLiveCountdown();
}

function setBidControlsDisabled(disabled) {
  el.btnQuick1x.disabled = disabled;
  el.btnQuick2x.disabled = disabled;
  el.btnQuick5x.disabled = disabled;
  el.btnCustomBidSubmit.disabled = disabled;
}

function renderBidHistory() {
  const sortedDesc = Array.from(state.bidsBySeq.values()).sort(
    (a, b) => b.sequencia - a.sequencia
  );

  el.historySeqBadge.textContent = `Seq. #${state.lastSequence}`;

  if (sortedDesc.length === 0) {
    el.historyEmpty.hidden = false;
    el.historyTableWrap.hidden = true;
    el.historyTbody.textContent = '';
    return;
  }

  el.historyEmpty.hidden = true;
  el.historyTableWrap.hidden = false;
  el.historyTbody.textContent = '';

  const fragment = document.createDocumentFragment();
  const topSeq = sortedDesc[0].sequencia;

  for (const bid of sortedDesc) {
    const tr = document.createElement('tr');
    const isMine = state.usuario && Number(bid.usuario_id) === Number(state.usuario.id);
    if (bid.sequencia === topSeq) tr.classList.add('bid-row--leader');
    if (isMine) tr.classList.add('bid-row--mine');

    const tdSeq = document.createElement('td');
    tdSeq.className = 'tabular-nums';
    tdSeq.textContent = `#${bid.sequencia}`;

    const tdUser = document.createElement('td');
    tdUser.textContent = bid.apelido;
    if (isMine) {
      const youTag = document.createElement('span');
      youTag.className = 'tag-you';
      youTag.textContent = 'Você';
      tdUser.appendChild(youTag);
    }
    if (bid.prorrogado) {
      const scTag = document.createElement('span');
      scTag.className = 'tag-softclose';
      scTag.textContent = '+30s';
      tdUser.appendChild(scTag);
    }

    const tdVal = document.createElement('td');
    tdVal.className = 'tabular-nums';
    tdVal.textContent = formatBRL(bid.valor);

    const tdTime = document.createElement('td');
    tdTime.className = 'tabular-nums muted small';
    tdTime.textContent = formatTimeOfDay(bid.aceito_em);

    tr.append(tdSeq, tdUser, tdVal, tdTime);
    fragment.appendChild(tr);
  }

  el.historyTbody.appendChild(fragment);
}

// ============================================================================
// Cronômetro Regressivo Sincronizado com o Servidor
// ============================================================================
function startCountdownLoop() {
  if (state.countdownTimer) {
    window.clearInterval(state.countdownTimer);
  }
  updateLiveCountdown();
  state.countdownTimer = window.setInterval(updateLiveCountdown, 150);
}

function updateLiveCountdown() {
  const auc = state.currentAuction;
  if (!auc) return;

  el.countdownCard.classList.remove(
    'countdown-box--softclose',
    'countdown-box--critical',
    'countdown-box--closed'
  );

  if (auc.status === 'encerrado') {
    el.countdownCard.classList.add('countdown-box--closed');
    el.countdownLabel.textContent = 'Situação';
    el.countdownValue.textContent = 'Encerrado';
    el.countdownSub.textContent = `Às ${formatTimeOfDay(auc.fim)}`;
    return;
  }

  if (auc.status === 'agendado') {
    el.countdownLabel.textContent = 'Situação';
    el.countdownValue.textContent = 'Agendado';
    el.countdownSub.textContent = 'Aguardando abertura';
    return;
  }

  const fimMs = Date.parse(auc.fim);
  const origMs = Date.parse(auc.fim_original);
  const remainingMs = fimMs - getServerNowMs();

  if (remainingMs <= 0) {
    el.countdownCard.classList.add('countdown-box--critical');
    el.countdownLabel.textContent = 'Tempo esgotado';
    el.countdownValue.textContent = '00:00';
    el.countdownSub.textContent = 'Consolidando vencedor...';

    // Fallback leve caso o evento leilao.encerrado atrase alguns instantes
    if (!state.closeFallbackTimer && state.currentAuctionId) {
      const targetId = state.currentAuctionId;
      state.closeFallbackTimer = window.setTimeout(async () => {
        state.closeFallbackTimer = null;
        if (
          state.view === 'auction' &&
          state.currentAuctionId === targetId &&
          state.currentAuction &&
          state.currentAuction.status === 'aberto'
        ) {
          await fetchAuctionDetail(targetId);
        }
      }, 1800);
    }
    return;
  }

  el.countdownValue.textContent = formatCountdown(remainingMs);

  const extendedSec =
    Number.isFinite(origMs) && Number.isFinite(fimMs)
      ? Math.max(0, Math.round((fimMs - origMs) / 1000))
      : 0;

  if (remainingMs <= 10_000) {
    el.countdownCard.classList.add('countdown-box--critical');
    el.countdownLabel.textContent = 'Segundos finais!';
  } else if (remainingMs <= 30_000) {
    el.countdownCard.classList.add('countdown-box--softclose');
    el.countdownLabel.textContent = 'Zona soft close (+30s)';
  } else {
    el.countdownLabel.textContent = 'Tempo restante';
  }

  if (extendedSec > 0) {
    el.countdownSub.textContent = `Prorrogado +${extendedSec}s (máx. +300s)`;
  } else {
    el.countdownSub.textContent = `Previsto: ${formatTimeOfDay(auc.fim)}`;
  }
}

// ============================================================================
// Envio de Lances (RF4)
// ============================================================================
async function submitBid(amount) {
  if (!state.currentAuction || state.currentAuction.status !== 'aberto') {
    setBanner(el.bidFeedback, 'Este leilão não está aceitando lances no momento.', 'error');
    return;
  }
  if (state.isSubmittingBid) return;

  const numericAmount = Number(Number(amount).toFixed(2));
  if (!Number.isFinite(numericAmount) || numericAmount <= 0) {
    setBanner(el.bidFeedback, 'Informe um valor de lance válido.', 'error');
    return;
  }

  state.isSubmittingBid = true;
  setBidControlsDisabled(true);
  setBanner(el.bidFeedback, `Enviando lance de ${formatBRL(numericAmount)}...`, 'info');

  try {
    const res = await apiFetch('/api/lances', {
      method: 'POST',
      body: JSON.stringify({
        auction_id: state.currentAuctionId,
        amount: numericAmount,
      }),
    });

    if (res.status === 401) {
      showToast('Sua sessão expirou ou foi reiniciada. Faça login novamente.', 'warning', 5000);
      clearTabSession();
      handleRouteChange();
      return;
    }

    if (res.status === 429) {
      setBanner(
        el.bidFeedback,
        'Muitos lances em sequência (limite de taxa). Aguarde um instante e tente novamente.',
        'warning'
      );
      return;
    }

    if (res.ok && res.data && res.data.aceito && res.data.lance) {
      const lance = res.data.lance;
      mergeBidIntoState(lance, { fromRealtime: true });
      renderLiveAuction();

      if (getContiguousSequence() < getMaxKnownSequence() && !state.replayInFlight) {
        requestExplicitReplay(state.currentAuctionId);
      }

      const msg = lance.prorrogado
        ? `Lance #${lance.sequencia} de ${formatBRL(lance.valor)} aceito! Prazo prorrogado para 30s.`
        : `Lance #${lance.sequencia} de ${formatBRL(lance.valor)} aceito!`;
      setBanner(el.bidFeedback, msg, 'success');
      announce(msg);
      el.inputCustomBid.value = '';
      el.customBidError.hidden = true;
      el.inputCustomBid.removeAttribute('aria-invalid');
      return;
    }

    // Rejeição com motivo explícito do servidor
    const motivo = (res.data && (res.data.motivo || res.data.erro)) || 'Lance rejeitado.';
    let detail = `Lance rejeitado: ${motivo}.`;
    if (res.data && res.data.proximo_lance_minimo !== undefined) {
      detail += ` Próximo valor mínimo: ${formatBRL(res.data.proximo_lance_minimo)}.`;
      if (state.currentAuction && res.data.maior_lance !== undefined) {
        state.currentAuction.maior_lance = Number(res.data.maior_lance);
        state.currentAuction.proximo_lance_minimo = Number(res.data.proximo_lance_minimo);
        renderLiveAuction();
      }
    }
    setBanner(el.bidFeedback, detail, 'error');
    announce(detail, 'assertive');
  } catch (_err) {
    setBanner(el.bidFeedback, 'Falha de conexão ao enviar lance. Tente novamente.', 'error');
  } finally {
    state.isSubmittingBid = false;
    if (state.currentAuction && state.currentAuction.status === 'aberto') {
      setBidControlsDisabled(false);
    }
  }
}

// ============================================================================
// Socket.IO (transports: ['websocket'] + Replay automático em reconexão)
// ============================================================================
function connectSocketForAuction(auctionId) {
  disconnectSocket();

  if (typeof window.io !== 'function') {
    updateWsBadge('disconnected');
    showToast('Biblioteca Socket.IO não carregada.', 'error');
    return;
  }

  state.hasConnectedOnce = false;
  updateWsBadge('reconnecting');

  // OBRIGATÓRIO (AGENTS.md Seção 3): transports: ['websocket'] sem long polling
  const socket = window.io({
    path: '/socket.io',
    transports: ['websocket'],
    upgrade: false,
    auth: state.token ? { token: state.token } : undefined,
    reconnection: true,
    reconnectionAttempts: Infinity,
    reconnectionDelay: 500,
    reconnectionDelayMax: 3000,
  });

  state.socket = socket;

  socket.on('conectado', (info) => {
    if (info && info.replica) {
      updateWsBadge('connected', info.replica);
    }
  });

  socket.on('connect', () => {
    const isReconnect = state.hasConnectedOnce;
    state.hasConnectedOnce = true;
    updateWsBadge('connected', state.wsReplica);

    // Ao conectar ou reconectar, entra na sala e solicita replay após a maior sequência contígua
    socket.emit(
      'join_auction',
      {
        auction_id: auctionId,
        after_sequence: getContiguousSequence(),
      },
      (ack) => {
        if (!ack || !ack.ok) {
          return;
        }
        if (ack.replica) {
          updateWsBadge('connected', ack.replica);
        }
        const recoveredCount = applyReplayResponse(ack);
        if (isReconnect) {
          const msg =
            recoveredCount > 0
              ? `Reconectado! ${recoveredCount} lance(s) recuperado(s) sem lacunas.`
              : 'Conexão em tempo real restabelecida.';
          showToast(msg, 'success');
          announce(msg);
        }
      }
    );
  });

  socket.on('disconnect', () => {
    updateWsBadge('reconnecting');
  });

  socket.on('connect_error', () => {
    updateWsBadge('reconnecting');
  });

  socket.on('lance.aceito', (payload) => {
    if (!payload) return;
    const targetId = Number(payload.leilao_id || payload.auction_id);
    if (targetId !== state.currentAuctionId) return;

    const isNew = mergeBidIntoState(payload, { fromRealtime: true });

    if (isNew) {
      renderLiveAuction();
    }

    // Se houver qualquer lacuna na sequência contígua (1..N), solicita replay imediatamente (Invariante v)
    if (getContiguousSequence() < getMaxKnownSequence() && !state.replayInFlight) {
      requestExplicitReplay(auctionId);
    }
  });

  socket.on('leilao.encerrado', (payload) => {
    if (!payload) return;
    const targetId = Number(payload.leilao_id || payload.auction_id);
    if (targetId !== state.currentAuctionId) return;
    applyAuctionClosed(payload);
  });

  socket.on('replay_eventos', (payload) => {
    if (!payload || !payload.ok) return;
    applyReplayResponse(payload);
  });
}

function requestExplicitReplay(auctionId) {
  if (!state.socket || !state.socket.connected) return;
  state.replayInFlight = true;
  state.socket.emit(
    'replay_events',
    {
      auction_id: auctionId,
      after_sequence: getContiguousSequence(),
    },
    (ack) => {
      state.replayInFlight = false;
      if (ack && ack.ok) {
        applyReplayResponse(ack);
      }
    }
  );
}

function applyReplayResponse(ack) {
  let added = 0;
  if (Array.isArray(ack.eventos)) {
    for (const ev of ack.eventos) {
      if (mergeBidIntoState(ev, { fromRealtime: false })) {
        added += 1;
      }
    }
  }
  if (ack.leilao_encerrado) {
    applyAuctionClosed(ack.leilao_encerrado);
  } else if (added > 0) {
    renderLiveAuction();
  }
  return added;
}

function disconnectSocket() {
  if (state.socket) {
    state.socket.removeAllListeners();
    state.socket.disconnect();
    state.socket = null;
  }
  state.wsReplica = null;
  state.wsStatus = 'disconnected';
}

// ============================================================================
// Fallback de Light Dismiss para <dialog closedby="any"> (Safari)
// (modern-web-guidance: dialog fallback strategy)
// ============================================================================
function installDialogLightDismissFallback() {
  if ('closedBy' in HTMLDialogElement.prototype) return;

  const isOutside = (e, dialog) => {
    const r = dialog.getBoundingClientRect();
    return (
      e.clientX < r.left ||
      e.clientX > r.right ||
      e.clientY < r.top ||
      e.clientY > r.bottom
    );
  };

  for (const dialog of document.querySelectorAll('dialog[closedby="any"]')) {
    let pressedOutside = false;
    dialog.addEventListener('pointerdown', (e) => {
      pressedOutside = isOutside(e, dialog);
    });
    dialog.addEventListener('pointerup', (e) => {
      if (pressedOutside && isOutside(e, dialog)) {
        dialog.close();
      }
    });
  }
}

// ============================================================================
// Registro de Eventos e Inicialização
// ============================================================================
function bindEvents() {
  // Login
  el.formLogin.addEventListener('submit', handleLoginSubmit);
  el.inputApelido.addEventListener('input', () => {
    if (el.inputApelido.value.trim().length >= 2) {
      setLoginError('');
    }
  });
  el.btnLogout.addEventListener('click', handleLogout);

  // List
  el.btnRefreshList.addEventListener('click', () => loadAuctionsList());
  el.btnOpenCreateModal.addEventListener('click', openCreateAuctionModal);
  el.btnEmptyCreate.addEventListener('click', openCreateAuctionModal);

  for (const chip of el.filterChips) {
    chip.addEventListener('click', () => {
      state.filter = chip.dataset.filter || 'todos';
      for (const c of el.filterChips) {
        c.setAttribute('aria-pressed', String(c === chip));
      }
      renderAuctionsList();
    });
  }

  // Create Modal
  el.formCreate.addEventListener('submit', handleCreateAuctionSubmit);
  el.btnCancelCreate.addEventListener('click', () => el.modalCreate.close('cancel'));
  el.modalCreate.addEventListener('close', () => {
    el.modalCreate.returnValue = '';
  });

  for (const preset of el.durationPresets) {
    preset.addEventListener('click', () => {
      el.createDuracao.value = preset.dataset.seconds || '120';
    });
  }

  // Live Auction
  el.btnOpenScheduledAuction.addEventListener('click', () => {
    if (state.currentAuctionId) {
      handleOpenScheduledAuction(
        state.currentAuctionId,
        el.btnOpenScheduledAuction,
        state.currentAuction
      );
    }
  });

  for (const btn of [el.btnQuick1x, el.btnQuick2x, el.btnQuick5x]) {
    btn.addEventListener('click', () => {
      const val = Number(btn.dataset.amount);
      if (Number.isFinite(val) && val > 0) {
        submitBid(val);
      }
    });
  }

  el.formCustomBid.addEventListener('submit', (e) => {
    e.preventDefault();
    const parsed = parseMoneyInput(el.inputCustomBid.value);
    if (!Number.isFinite(parsed) || parsed <= 0) {
      el.customBidError.textContent = 'Informe um valor numérico válido (ex.: 150,00).';
      el.customBidError.hidden = false;
      el.inputCustomBid.setAttribute('aria-invalid', 'true');
      el.inputCustomBid.focus();
      return;
    }
    el.customBidError.hidden = true;
    el.inputCustomBid.removeAttribute('aria-invalid');
    submitBid(parsed);
  });

  el.inputCustomBid.addEventListener('input', () => {
    el.customBidError.hidden = true;
    el.inputCustomBid.removeAttribute('aria-invalid');
  });

  // Navegação por hash e retorno de visibilidade da aba
  window.addEventListener('hashchange', handleRouteChange);
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible' && state.view === 'list' && state.token) {
      loadAuctionsList({ silent: true });
    }
  });
}

async function init() {
  installDialogLightDismissFallback();
  bindEvents();

  const stored = loadStoredSession();
  if (stored && stored.token) {
    state.token = stored.token;
    state.usuario = stored.usuario || null;
    await revalidateActiveSession({ force: true });
  }

  await handleRouteChange();
}

init();
