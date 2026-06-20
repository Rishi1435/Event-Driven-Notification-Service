const amqp = require('amqplib');
const { config } = require('../config/index.js');
const logger = require('../utils/logger.js');

let connection = null;
let channel = null;

async function connectMq() {
  if (connection && channel) {
    return { connection, channel };
  }

  const url = `amqp://${config.mq.user}:${config.mq.password}@${config.mq.host}:${config.mq.port}`;
  logger.info('Connecting to RabbitMQ', { host: config.mq.host, port: config.mq.port });

  try {
    connection = await amqp.connect(url);
    channel = await connection.createChannel();

    connection.on('error', (err) => {
      logger.error('RabbitMQ connection error', { error: err.message });
    });

    connection.on('close', () => {
      logger.warn('RabbitMQ connection closed');
      connection = null;
      channel = null;
    });

    await initializeTopology(channel);

    return { connection, channel };
  } catch (error) {
    logger.error('Failed to connect to RabbitMQ', { error: error.message });
    connection = null;
    channel = null;
    throw error;
  }
}

async function initializeTopology(ch) {
  // 1. Declare exchanges
  await ch.assertExchange(config.mq.exchange, 'direct', { durable: true });
  await ch.assertExchange(config.mq.dlqExchange, 'direct', { durable: true });
  await ch.assertExchange(config.mq.retryExchange, 'direct', { durable: true });

  // 2. Declare main and DLQ queues
  await ch.assertQueue(config.mq.queue, { durable: true });
  await ch.bindQueue(config.mq.queue, config.mq.exchange, 'notification.event');

  await ch.assertQueue(config.mq.dlqQueue, { durable: true });
  await ch.bindQueue(config.mq.dlqQueue, config.mq.dlqExchange, 'notification.dead_letter');

  // 3. Declare retry delay queues with dead-letter configurations routing back to main exchange
  const initialDelay = config.retry.initialDelay;

  // Retry 1: 1s delay
  await ch.assertQueue(`${config.mq.queue}.retry.1s`, {
    durable: true,
    deadLetterExchange: config.mq.exchange,
    deadLetterRoutingKey: 'notification.event',
    messageTtl: initialDelay
  });
  await ch.bindQueue(`${config.mq.queue}.retry.1s`, config.mq.retryExchange, 'retry.1');

  // Retry 2: 5s delay
  await ch.assertQueue(`${config.mq.queue}.retry.5s`, {
    durable: true,
    deadLetterExchange: config.mq.exchange,
    deadLetterRoutingKey: 'notification.event',
    messageTtl: initialDelay * 5
  });
  await ch.bindQueue(`${config.mq.queue}.retry.5s`, config.mq.retryExchange, 'retry.2');

  // Retry 3: 25s delay
  await ch.assertQueue(`${config.mq.queue}.retry.25s`, {
    durable: true,
    deadLetterExchange: config.mq.exchange,
    deadLetterRoutingKey: 'notification.event',
    messageTtl: initialDelay * 25
  });
  await ch.bindQueue(`${config.mq.queue}.retry.25s`, config.mq.retryExchange, 'retry.3');

  logger.info('RabbitMQ topology initialized successfully');
}

async function publishToMq(exchange, routingKey, message, headers = {}) {
  try {
    const { channel: ch } = await connectMq();
    const content = Buffer.from(JSON.stringify(message));
    const published = ch.publish(exchange, routingKey, content, {
      persistent: true,
      headers
    });
    if (!published) {
      throw new Error('Message buffer full, publish failed');
    }
  } catch (error) {
    logger.error('Failed to publish message to RabbitMQ', { exchange, routingKey, error: error.message });
    throw error;
  }
}

async function testMqConnection() {
  try {
    const { connection: conn } = await connectMq();
    return !!conn;
  } catch (error) {
    return false;
  }
}

async function closeMqConnection() {
  try {
    if (channel) {
      await channel.close();
      channel = null;
    }
    if (connection) {
      await connection.close();
      connection = null;
    }
    logger.info('RabbitMQ connection closed gracefully');
  } catch (error) {
    logger.error('Error during RabbitMQ connection close', { error: error.message });
  }
}

module.exports = {
  connectMq,
  publishToMq,
  testMqConnection,
  closeMqConnection
};
