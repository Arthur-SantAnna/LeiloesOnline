'use strict';

const amqp = require('amqplib');
const logger = require('./logger');

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://leilao:leilao_secret@rabbitmq:5672';
const RABBITMQ_EXCHANGE = process.env.RABBITMQ_EXCHANGE || 'leiloes.eventos';

let connection = null;
let confirmChannel = null;
let connectingPromise = null;
let closing = false;
let reconnectTimer = null;

function scheduleReconnect() {
  if (closing || reconnectTimer) return;
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    ensureChannel().catch((err) => {
      logger.error('Falha ao reconectar ao RabbitMQ', { err });
      scheduleReconnect();
    });
  }, 2000);
}

async function ensureChannel() {
  if (confirmChannel) {
    return confirmChannel;
  }
  if (connectingPromise) {
    return connectingPromise;
  }

  connectingPromise = (async () => {
    try {
      const conn = await amqp.connect(RABBITMQ_URL);
      conn.on('error', (err) => {
        if (!closing) {
          logger.error('Erro na conexao RabbitMQ', { err });
        }
      });
      conn.on('close', () => {
        connection = null;
        confirmChannel = null;
        if (!closing) {
          logger.warn('Conexao RabbitMQ encerrada; agendando reconexao');
          scheduleReconnect();
        }
      });

      const ch = await conn.createConfirmChannel();
      ch.on('error', (err) => {
        if (!closing) {
          logger.error('Erro no ConfirmChannel do RabbitMQ', { err });
        }
      });
      ch.on('close', () => {
        confirmChannel = null;
      });

      await ch.assertExchange(RABBITMQ_EXCHANGE, 'topic', { durable: true });

      connection = conn;
      confirmChannel = ch;
      logger.info('Conectado ao RabbitMQ e exchange declarado', {
        exchange: RABBITMQ_EXCHANGE,
        type: 'topic',
      });
      return ch;
    } finally {
      connectingPromise = null;
    }
  })();

  return connectingPromise;
}

async function publishEvent(routingKey, payload) {
  const ch = await ensureChannel();
  const body = Buffer.from(JSON.stringify(payload), 'utf8');

  await new Promise((resolve, reject) => {
    ch.publish(
      RABBITMQ_EXCHANGE,
      routingKey,
      body,
      {
        persistent: true,
        contentType: 'application/json',
        timestamp: Date.now(),
      },
      (err) => {
        if (err) return reject(err);
        return resolve();
      }
    );
  });
}

function isHealthy() {
  return Boolean(connection && confirmChannel);
}

async function closeRabbit() {
  closing = true;
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  try {
    if (confirmChannel) {
      await confirmChannel.close();
    }
  } catch (_err) {
    // ignora erro no shutdown
  }
  try {
    if (connection) {
      await connection.close();
    }
  } catch (_err) {
    // ignora erro no shutdown
  }
  confirmChannel = null;
  connection = null;
}

module.exports = {
  RABBITMQ_EXCHANGE,
  ensureChannel,
  publishEvent,
  isHealthy,
  closeRabbit,
};
