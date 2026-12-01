'use strict';

const amqp = require('amqplib');
const logger = require('./logger');
const {
  UnrecoverableMessageError,
  persistAcceptedBid,
  persistClosedAuction,
} = require('./db');
const {
  mensagensConsumidasTotal,
  lancesPersistidosTotal,
  persistenciaDuracaoSegundos,
} = require('./metrics');

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://leilao:leilao_secret@rabbitmq:5672';
const RABBITMQ_EXCHANGE = process.env.RABBITMQ_EXCHANGE || 'leiloes.eventos';
const RABBITMQ_PERSISTENCE_QUEUE =
  process.env.RABBITMQ_PERSISTENCE_QUEUE || 'lances.persistencia';
const RABBITMQ_PREFETCH = Number(process.env.RABBITMQ_PREFETCH || 25);

let connection = null;
let channel = null;
let consumerTag = null;
let connectingPromise = null;
let closing = false;
let reconnectTimer = null;

function scheduleReconnect() {
  if (closing || reconnectTimer) return;
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    startConsumer().catch((err) => {
      logger.error('Falha ao reconectar consumidor RabbitMQ', { err });
      scheduleReconnect();
    });
  }, 2000);
}

async function handleMessage(msg, ch) {
  if (!msg) return;

  const routingKey = (msg.fields && msg.fields.routingKey) || 'desconhecido';
  const stopTimer = persistenciaDuracaoSegundos.startTimer();

  let payload;
  try {
    payload = JSON.parse(msg.content.toString('utf8'));
  } catch (parseErr) {
    stopTimer({ routing_key: routingKey, resultado: 'erro_descartado' });
    mensagensConsumidasTotal.inc({
      routing_key: routingKey,
      resultado: 'erro_descartado',
    });
    logger.error('Mensagem com JSON malformado descartada da fila de persistencia', {
      routing_key: routingKey,
      err: parseErr,
    });
    ch.nack(msg, false, false);
    return;
  }

  try {
    if (routingKey === 'lance.aceito' || payload.evento === 'lance.aceito') {
      const result = await persistAcceptedBid(payload);

      // Invariante (iv): ACK enviado SOMENTE apos confirmacao (COMMIT) no PostgreSQL
      ch.ack(msg);

      lancesPersistidosTotal.inc({ status: result.status });
      mensagensConsumidasTotal.inc({
        routing_key: 'lance.aceito',
        resultado: result.status,
      });
      stopTimer({ routing_key: 'lance.aceito', resultado: 'ok' });

      logger.info('Evento lance.aceito persistido com sucesso', {
        lance_id: result.bidId,
        leilao_id: result.leilaoId,
        sequencia: result.sequencia,
        status: result.status,
      });
      return;
    }

    if (routingKey === 'leilao.encerrado' || payload.evento === 'leilao.encerrado') {
      const result = await persistClosedAuction(payload);

      ch.ack(msg);

      mensagensConsumidasTotal.inc({
        routing_key: 'leilao.encerrado',
        resultado: result.status,
      });
      stopTimer({ routing_key: 'leilao.encerrado', resultado: 'ok' });

      logger.info('Evento leilao.encerrado sincronizado no persistence-worker', {
        leilao_id: result.leilaoId,
        status: result.status,
      });
      return;
    }

    // Evento nao tratado: confirma para nao bloquear a fila
    ch.ack(msg);
    mensagensConsumidasTotal.inc({
      routing_key: routingKey,
      resultado: 'ignorado',
    });
    stopTimer({ routing_key: routingKey, resultado: 'ignorado' });
  } catch (err) {
    if (err instanceof UnrecoverableMessageError) {
      stopTimer({ routing_key: routingKey, resultado: 'erro_descartado' });
      mensagensConsumidasTotal.inc({
        routing_key: routingKey,
        resultado: 'erro_descartado',
      });
      logger.error('Mensagem invalida/irrecuperavel descartada pelo persistence-worker', {
        routing_key: routingKey,
        err,
      });
      ch.nack(msg, false, false);
      return;
    }

    stopTimer({ routing_key: routingKey, resultado: 'erro_requeue' });
    mensagensConsumidasTotal.inc({
      routing_key: routingKey,
      resultado: 'erro_requeue',
    });
    logger.error('Falha transitoria ao persistir no PostgreSQL; reencaminhando para a fila', {
      routing_key: routingKey,
      err,
    });

    // Pequeno atraso antes do NACK com requeue=true para evitar loop agressivo
    setTimeout(() => {
      try {
        ch.nack(msg, false, true);
      } catch (_nackErr) {
        // Canal pode ter fechado durante o backoff; o broker reentregara automaticamente
      }
    }, 250);
  }
}

async function startConsumer() {
  if (channel && consumerTag) {
    return channel;
  }
  if (connectingPromise) {
    return connectingPromise;
  }

  connectingPromise = (async () => {
    try {
      const conn = await amqp.connect(RABBITMQ_URL);
      conn.on('error', (err) => {
        if (!closing) {
          logger.error('Erro na conexao RabbitMQ do persistence-worker', { err });
        }
      });
      conn.on('close', () => {
        connection = null;
        channel = null;
        consumerTag = null;
        if (!closing) {
          logger.warn('Conexao RabbitMQ encerrada no persistence-worker; agendando reconexao');
          scheduleReconnect();
        }
      });

      const ch = await conn.createChannel();
      ch.on('error', (err) => {
        if (!closing) {
          logger.error('Erro no canal RabbitMQ do persistence-worker', { err });
        }
      });
      ch.on('close', () => {
        channel = null;
        consumerTag = null;
      });

      await ch.assertExchange(RABBITMQ_EXCHANGE, 'topic', { durable: true });
      await ch.assertQueue(RABBITMQ_PERSISTENCE_QUEUE, {
        durable: true,
        exclusive: false,
        autoDelete: false,
      });

      await ch.bindQueue(RABBITMQ_PERSISTENCE_QUEUE, RABBITMQ_EXCHANGE, 'lance.aceito');
      await ch.bindQueue(RABBITMQ_PERSISTENCE_QUEUE, RABBITMQ_EXCHANGE, 'leilao.encerrado');
      await ch.prefetch(RABBITMQ_PREFETCH);

      const consumeRes = await ch.consume(
        RABBITMQ_PERSISTENCE_QUEUE,
        (msg) => {
          handleMessage(msg, ch);
        },
        { noAck: false }
      );

      connection = conn;
      channel = ch;
      consumerTag = consumeRes.consumerTag;

      logger.info('Consumidor RabbitMQ iniciado no persistence-worker', {
        exchange: RABBITMQ_EXCHANGE,
        queue: RABBITMQ_PERSISTENCE_QUEUE,
        bindings: ['lance.aceito', 'leilao.encerrado'],
        prefetch: RABBITMQ_PREFETCH,
      });

      return ch;
    } finally {
      connectingPromise = null;
    }
  })();

  return connectingPromise;
}

function isHealthy() {
  return Boolean(connection && channel && consumerTag);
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
  channel = null;
  connection = null;
}

module.exports = {
  RABBITMQ_EXCHANGE,
  RABBITMQ_PERSISTENCE_QUEUE,
  startConsumer,
  stopConsumer,
  isHealthy,
};
