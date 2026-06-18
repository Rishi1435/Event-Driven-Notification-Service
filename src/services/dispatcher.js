const logger = require('../utils/logger.js');

class TransientError extends Error {
  constructor(message) {
    super(message);
    this.name = 'TransientError';
  }
}

class PermanentError extends Error {
  constructor(message) {
    super(message);
    this.name = 'PermanentError';
  }
}

/**
 * Simulates external notification dispatch via push, sms, or email.
 * Allows simulating transient or permanent errors using specific payload flags.
 * 
 * @param {object} event 
 * @returns {Promise<{ success: boolean }>}
 */
async function dispatchNotification(event) {
  const { event_id, type, recipient, payload } = event;
  logger.info('Simulating notification dispatch', { event_id, type, recipient });

  // Simulate network latency
  await new Promise((resolve) => setTimeout(resolve, 50));

  if (payload && payload.fail_transient) {
    logger.warn('Simulating transient dispatch failure', { event_id });
    throw new TransientError('External gateway timeout');
  }

  if (payload && payload.fail_permanent) {
    logger.error('Simulating permanent dispatch failure', { event_id });
    throw new PermanentError('Invalid recipient credentials');
  }

  logger.info('Notification successfully dispatched', { event_id });
  return { success: true };
}

module.exports = {
  TransientError,
  PermanentError,
  dispatchNotification
};
