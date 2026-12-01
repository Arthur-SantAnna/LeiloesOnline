'use strict';

const amqp = require('amqplib');
const logger = require('./logger');

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://leilao:leilao_secret@rabbitmq:5672';
const RABBITMQ_EXCHANGE = process.env.RABBITMQ_EXCHANGE || 'leiloes.eventos';
const RABBITMQ_PREFETCH = Number(process.env.RABBITMQ_PREFETCH || 100);

let connection = null;
let channel = null;
let queueName = null;
let consumerTag = null;
let connectingPromise = null;
let closing = false;
let reconnectTimer = null;
let eventHandler = null;

function scheduleReconnect() {
  if (closing || reconnectTimer) return;
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    startConsumer(eventHandler).catch((err) => {
      logger.error('Falha ao reconectar consumidor RabbitMQ no notification-service', { err });
      scheduleReconnect();
    });
  }, 2000);
}

async function startConsumer(onEvent) {
  eventHandler = onEvent;

  if (channel && consumerTag) {
    return { channel, queueName };
  }
  if (connectingPromise) {
    return connectingPromise;
  }

  connectingPromise = (async () => {
    try {
      const conn = await amqp.connect(RABBITMQ_URL);
      conn.on('error', (err) => {
        if (!closing) {
          logger.error('Erro na conexao RabbitMQ do notification-service', { err });
        }
      });
      conn.on('close', () => {
        connection = null;
        channel = null;
        queueName = null;
        consumerTag = null;
        if (!closing) {
          logger.warn('Conexao RabbitMQ encerrada no notification-service; agendando reconexao');
          scheduleReconnect();
        }
      });

      const ch = await conn.createChannel();
      ch.on('error', (err) => {
        if (!closing) {
          logger.error('Erro no canal RabbitMQ do notification-service', { err });
        }
      });
      ch.on('close', () => {
        channel = null;
        queueName = null;
        consumerTag = null;
      });

      await ch.assertExchange(RABBITMQ_EXCHANGE, 'topic', { durable: true });

      // Cada replica cria sua propria fila exclusiva e auto-removivel (fan-out pub/sub)
      const q = await ch.assertQueue('', {
        exclusive: true,
        autoDelete: true,
        durable: false,
      });

      await ch.bindQueue(q.queue, RABBITMQ_EXCHANGE, 'lance.aceito');
      await ch.bindQueue(q.queue, RABBITMQ_EXCHANGE, 'leilao.encerrado');
      await ch.prefetch(RABBITMQ_PREFETCH);

      const consumeRes = await ch.consume(
        q.queue,
        async (msg) => {
          if (!msg) return;

          const routingKey = (msg.fields && msg.fields.routingKey) || 'desconhecido';
          let payload;
          try {
            payload = JSON.parse(msg.content.toString('utf8'));
          } catch (parseErr) {
            logger.error('Mensagem com JSON malformado descartada no notification-service', {
              routing_key: routingKey,
              err: parseErr,
            });
            ch.ack(msg);
            return;
          }

          try {
            if (eventHandler) {
              await eventHandler(routingKey, payload);
            }
          } catch (err) {
            logger.error('Erro ao processar evento do RabbitMQ no notification-service', {
              routing_key: routingKey,
              err,
            });
          } finally {
            try {
              ch.ack(msg);
            } catch (_ackErr) {
              // Canal pode ter fechado durante o processamento
            }
          }
        },
        { noAck: false }
      );

      connection = conn;
      channel = ch;
      queueName = q.queue;
      consumerTag = consumeRes.consumerTag;

      logger.info('Fila exclusiva RabbitMQ iniciada no notification-service', {
        exchange: RABBITMQ_EXCHANGE,
        queue: queueName,
        bindings: ['lance.aceito', 'leilao.encerrado'],
        prefetch: RABBITMQ_PREFETCH,
      });

      return { channel, queueName };
    } finally {
      connectingPromise = null;
    }
  })();

  return connectingPromise;
}

function isHealthy() {
  return Boolean(connection && channel && consumerTag && queueName);
}

function getQueueName() {
  return queueName;
}

async function stopConsumer() {
  closing = true;
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  try {
    if (channel && consumerTag) {
      await channel.cancel(consumerTag);
    }
  } catch (_err) {
    // ignora erro no shutdown
  }
  try {
    if (channel) {
      await channel.close();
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
  consumerTag = null;
  queueName = null;
  channel = null;
  connection = null;
}

module.exports = {
  RABBITMQ_EXCHANGE,
  startConsumer,
  stopConsumer,
  isHealthy,
  getQueueName,
};
