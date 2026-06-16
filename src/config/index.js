require('dotenv').config();

const isTest = process.env.NODE_ENV === 'test';

const config = {
  port: parseInt(process.env.PORT || '8080', 10),
  nodeEnv: process.env.NODE_ENV || 'development',
  db: {
    host: process.env.DB_HOST || 'localhost',
    port: parseInt(process.env.DB_PORT || '3306', 10),
    user: process.env.DB_USER || 'root',
    password: process.env.DB_PASS || 'rootpassword',
    database: process.env.DB_NAME || 'notifications_db',
  },
  mq: {
    host: process.env.MQ_HOST || 'localhost',
    port: parseInt(process.env.MQ_PORT || '5672', 10),
    user: process.env.MQ_USER || 'guest',
    password: process.env.MQ_PASS || 'guest',
    exchange: isTest ? 'notification_events.exchange_test' : 'notification_events.exchange',
    queue: isTest ? 'notification_events_test' : 'notification_events',
    dlqExchange: isTest ? 'notification_dead_letter.exchange_test' : 'notification_dead_letter.exchange',
    dlqQueue: isTest ? 'notification_dead_letter_queue_test' : 'notification_dead_letter_queue',
    retryExchange: isTest ? 'notification_events.retry.exchange_test' : 'notification_events.retry.exchange',
  },
  retry: {
    maxRetries: parseInt(process.env.MAX_RETRIES || '3', 10),
    initialDelay: parseInt(process.env.RETRY_INITIAL_DELAY || '1000', 10),
  }
};

module.exports = { config };
