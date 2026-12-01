'use strict';

const { lancesRejeitadosTotal } = require('./metrics');

const RATE_LIMIT_PER_SEC = Number(process.env.BID_USER_RATE_LIMIT_PER_SEC ?? 10);
const WINDOW_MS = 1000;
const CLEANUP_INTERVAL_MS = 30000;

// Map<userId, { count: number, resetAt: number }>
const userWindows = new Map();

const cleanupTimer = setInterval(() => {
  const now = Date.now();
  for (const [userId, entry] of userWindows.entries()) {
    if (now >= entry.resetAt) {
      userWindows.delete(userId);
    }
  }
}, CLEANUP_INTERVAL_MS);

if (typeof cleanupTimer.unref === 'function') {
  cleanupTimer.unref();
}

function createUserRateLimiter(strategyName) {
  return function userRateLimiter(req, res, next) {
    if (!Number.isFinite(RATE_LIMIT_PER_SEC) || RATE_LIMIT_PER_SEC <= 0) {
      return next();
    }

    const userId = req.usuario && req.usuario.id;
    if (!userId) {
      return next();
    }

    const now = Date.now();
    let entry = userWindows.get(userId);

    if (!entry || now >= entry.resetAt) {
      entry = {
        count: 1,
        resetAt: now + WINDOW_MS,
      };
      userWindows.set(userId, entry);
      return next();
    }

    if (entry.count >= RATE_LIMIT_PER_SEC) {
      const retryAfterMs = Math.max(1, entry.resetAt - now);
      res.set('Retry-After', String(Math.ceil(retryAfterMs / 1000)));
      lancesRejeitadosTotal.inc({
        estrategia: strategyName,
        motivo: 'rate_limit',
      });
      return res.status(429).json({
        aceito: false,
        erro: 'Limite de lances por segundo excedido para este usuario.',
        motivo: 'rate_limit',
        limite_por_segundo: RATE_LIMIT_PER_SEC,
        tentar_novamente_em_ms: retryAfterMs,
      });
    }

    entry.count += 1;
    return next();
  };
}

module.exports = {
  RATE_LIMIT_PER_SEC,
  createUserRateLimiter,
};
