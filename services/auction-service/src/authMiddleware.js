'use strict';

const jwt = require('jsonwebtoken');

const JWT_SECRET = process.env.JWT_SECRET || 'troque-esta-chave-secreta-em-producao-2026';

function requireAuth(req, res, next) {
  const authHeader = req.headers.authorization || '';
  if (!authHeader.startsWith('Bearer ')) {
    return res.status(401).json({
      erro: 'Autenticacao obrigatoria: informe Authorization: Bearer <token>.',
    });
  }

  const token = authHeader.slice('Bearer '.length).trim();
  if (!token) {
    return res.status(401).json({
      erro: 'Token JWT vazio.',
    });
  }

  try {
    const decoded = jwt.verify(token, JWT_SECRET, { algorithms: ['HS256'] });
    const userId = Number(decoded.id);
    if (!Number.isInteger(userId) || userId <= 0 || typeof decoded.apelido !== 'string') {
      return res.status(401).json({ erro: 'Payload do token JWT invalido.' });
    }
    req.usuario = {
      id: userId,
      apelido: decoded.apelido,
    };
    return next();
  } catch (_err) {
    return res.status(401).json({
      erro: 'Token JWT invalido ou expirado.',
    });
  }
}

module.exports = {
  requireAuth,
};
