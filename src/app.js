const app = require('./api/index.js');
const { connectMq, closeMqConnection } = require('./services/mq.js');
const { getDbPool, closeDbPool, waitForSchema } = require('./services/db.js');
const { startConsumer, stopConsumer } = require('./consumer/index.js');
const { config } = require('./config/index.js');
const logger = require('./utils/logger.js');

let server = null;

/**
 * Bootstraps the notification service.
 */
async function bootstrap() {
  logger.info('Starting Event-Driven Notification Service bootstrap...');

  try {
    // 1. Initialize DB Connection Pool & Wait for Schema Initialization
    getDbPool();
    await waitForSchema();

    // 2. Initialize RabbitMQ Connection & Topologies
    await connectMq();

    // 3. Subscribe Consumer
    await startConsumer();

    // 4. Bind Express Server
    server = app.listen(config.port, () => {
      logger.info(`HTTP Server listening on port ${config.port} in ${config.nodeEnv} environment`);
    });

  } catch (error) {
    logger.error('Application bootstrap failed. Exiting.', { error: error.message });
    process.exit(1);
  }
}

/**
 * Handles graceful shutdown sequence.
 * 
 * @param {string} signal 
 */
async function shutdown(signal) {
  logger.warn(`Received shutdown signal (${signal}). Initiating graceful shutdown...`);

  // 1. Stop consuming new messages from MQ
  await stopConsumer();

  // 2. Stop accepting new HTTP requests
  if (server) {
    await new Promise((resolve) => {
      server.close(() => {
        logger.info('HTTP Server stopped accepting connections.');
        resolve();
      });
    });
  }

  // 3. Grace period for processing in-flight tasks
  logger.info('Allowing 3s grace window for any in-flight messages to process...');
  await new Promise((resolve) => setTimeout(resolve, 3000));

  // 4. Close connections
  await closeMqConnection();
  await closeDbPool();

  logger.warn('Graceful shutdown completed successfully. Exiting.');
  process.exit(0);
}

// OS Signal Hooks
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

// Crash safety hooks
process.on('unhandledRejection', (reason) => {
  logger.error('Unhandled Promise Rejection', { 
    reason: reason instanceof Error ? reason.message : String(reason),
    stack: reason instanceof Error ? reason.stack : undefined
  });
});

process.on('uncaughtException', (error) => {
  logger.error('Uncaught Exception. Initiating emergency shutdown.', { 
    error: error.message, 
    stack: error.stack 
  });
  shutdown('UNCAUGHT_EXCEPTION');
});

bootstrap();

module.exports = {
  get server() {
    return server;
  }
};
