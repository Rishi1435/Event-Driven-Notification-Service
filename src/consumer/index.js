const { connectMq, publishToMq } = require('../services/mq.js');
const { checkAndRegisterEvent, markEventCompleted, markEventFailed, logNotification } = require('../services/idempotency.js');
const { dispatchNotification, TransientError, PermanentError } = require('../services/dispatcher.js');
const { config } = require('../config/index.js');
const logger = require('../utils/logger.js');

let consumerTag = null;

/**
 * Safely acknowledges a message, catching channel closed errors.
 */
function safeAck(channel, msg) {
  try {
    channel.ack(msg);
  } catch (err) {
    logger.warn('Failed to ack message, channel may be closed', { error: err.message });
  }
}

/**
 * Safely negatively acknowledges a message, catching channel closed errors.
 */
function safeNack(channel, msg, requeue = true) {
  try {
    channel.nack(msg, false, requeue);
  } catch (err) {
    logger.warn('Failed to nack message, channel may be closed', { error: err.message });
  }
}

/**
 * Connects to RabbitMQ and starts subscribing to the main notification queue.
 */
async function startConsumer() {
  const { channel } = await connectMq();

  logger.info('Subscribing to main notification queue', { queue: config.mq.queue });

  const result = await channel.consume(config.mq.queue, async (msg) => {
    if (!msg) return;

    const contentStr = msg.content.toString();
    let event;

    // 1. Parse Event JSON
    try {
      event = JSON.parse(contentStr);
    } catch (err) {
      logger.error('Failed to parse event JSON (Poison Pill). Routing directly to DLQ.', {
        error: err.message,
        content: contentStr
      });
      try {
        await publishToMq(config.mq.dlqExchange, 'notification.dead_letter', {
          raw_message: contentStr,
          parse_error: err.message
        });
      } catch (pubErr) {
        logger.error('Failed to publish poison pill to DLQ', { error: pubErr.message });
      }
      safeAck(channel, msg);
      return;
    }

    const { event_id, type, recipient, payload } = event;

    // Validate structure
    if (!event_id || !type || !recipient) {
      logger.error('Malformed event payload (missing event_id, type, or recipient). Routing to DLQ.', { event });
      try {
        await publishToMq(config.mq.dlqExchange, 'notification.dead_letter', event);
      } catch (pubErr) {
        logger.error('Failed to publish malformed event to DLQ', { error: pubErr.message });
      }
      safeAck(channel, msg);
      return;
    }

    // 2. Perform Idempotency Check
    let idempotency;
    try {
      idempotency = await checkAndRegisterEvent(event_id);
    } catch (dbErr) {
      logger.error('Database connection error during idempotency check. Requeuing message.', {
        event_id,
        error: dbErr.message
      });
      safeNack(channel, msg, true);
      return;
    }

    const { shouldProcess, status } = idempotency;

    if (!shouldProcess) {
      if (status === 'COMPLETED') {
        logger.info('Event already completed. Acknowledging message.', { event_id });
        safeAck(channel, msg);
      } else if (status === 'PROCESSING') {
        logger.warn('Event is currently being processed by another worker. Requeuing with delay.', { event_id });
        // Introduce small sleep before nack to prevent busy loop redelivery
        await new Promise((resolve) => setTimeout(resolve, 500));
        safeNack(channel, msg, true);
      }
      return;
    }

    // 3. Process/Dispatch notification
    const headers = msg.properties.headers || {};
    const retryCount = parseInt(headers['x-retry-count'] || '0', 10);

    try {
      await dispatchNotification(event);

      // Success
      await markEventCompleted(event_id);
      await logNotification(event_id, recipient, type, payload || {}, 'SENT');
      safeAck(channel, msg);
    } catch (error) {
      // 4. Handle dispatch errors
      if (error instanceof PermanentError) {
        logger.error('Permanent failure encountered. Routing directly to DLQ.', {
          event_id,
          error: error.message
        });
        try {
          await markEventFailed(event_id);
          await logNotification(event_id, recipient, type, payload || {}, 'DLQ_MOVED');
          await publishToMq(config.mq.dlqExchange, 'notification.dead_letter', event);
        } catch (dbErr) {
          logger.error('Failed to log permanent failure in database', { event_id, error: dbErr.message });
        }
        safeAck(channel, msg);
      } else {
        // Transient error or other unexpected error
        logger.warn('Transient or unexpected failure encountered.', {
          event_id,
          error: error.message,
          retryCount,
          maxRetries: config.retry.maxRetries
        });

        const nextRetryCount = retryCount + 1;

        if (nextRetryCount <= config.retry.maxRetries) {
          logger.info(`Scheduling retry attempt ${nextRetryCount}/${config.retry.maxRetries}`, {
            event_id,
            delay: config.retry.initialDelay * (nextRetryCount === 1 ? 1 : nextRetryCount === 2 ? 5 : 25)
          });

          // Mark event status as FAILED so that the retry attempt can pick it up
          try {
            await markEventFailed(event_id);
          } catch (dbErr) {
            logger.error('Failed to update event status to FAILED for retry', { event_id, error: dbErr.message });
          }

          // Route to the corresponding retry queue via the retry exchange
          // Routing key maps to: retry.1, retry.2, retry.3
          const routingKey = `retry.${nextRetryCount}`;
          try {
            await publishToMq(config.mq.retryExchange, routingKey, event, { 'x-retry-count': nextRetryCount });
            safeAck(channel, msg);
          } catch (pubErr) {
            logger.error('Failed to publish retry event. Requeuing message.', { event_id, error: pubErr.message });
            safeNack(channel, msg, true);
          }
        } else {
          logger.error('Max retry attempts exhausted. Routing to DLQ.', { event_id });
          try {
            await markEventFailed(event_id);
            await logNotification(event_id, recipient, type, payload || {}, 'DLQ_MOVED');
            await publishToMq(config.mq.dlqExchange, 'notification.dead_letter', event);
          } catch (dbErr) {
            logger.error('Failed to log retry exhaustion in database', { event_id, error: dbErr.message });
          }
          safeAck(channel, msg);
        }
      }
    }
  }, { noAck: false });

  consumerTag = result.consumerTag;
}

/**
 * Cancels consumer subscription to stop receiving new messages.
 */
async function stopConsumer() {
  if (consumerTag) {
    try {
      const { channel } = await connectMq();
      await channel.cancel(consumerTag);
      consumerTag = null;
      logger.info('Cancelled consumer subscription successfully');
    } catch (error) {
      logger.error('Error cancelling consumer subscription', { error: error.message });
    }
  }
}

module.exports = {
  startConsumer,
  stopConsumer
};
