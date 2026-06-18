const { getDbPool } = require('./db.js');
const logger = require('../utils/logger.js');

/**
 * Checks if an event is already processed or is currently being processed.
 * If not, registers the event in 'PROCESSING' state atomically.
 * Handles stuck 'PROCESSING' locks by checking the updated_at timestamp.
 * 
 * @param {string} eventId 
 * @returns {Promise<{ shouldProcess: boolean, status: string }>}
 */
async function checkAndRegisterEvent(eventId) {
  const db = getDbPool();
  try {
    // 1. Atomically attempt to register the event as PROCESSING
    await db.query(
      'INSERT INTO processed_events (event_id, status) VALUES (?, "PROCESSING")',
      [eventId]
    );
    logger.info('Successfully registered event as PROCESSING', { event_id: eventId });
    return { shouldProcess: true, status: 'PROCESSING' };
  } catch (error) {
    if (error.code !== 'ER_DUP_ENTRY') {
      logger.error('Database error during event registration', { event_id: eventId, error: error.message });
      throw error;
    }

    // 2. Unique constraint failed, check current event status
    const [rows] = await db.query(
      'SELECT status, updated_at FROM processed_events WHERE event_id = ?',
      [eventId]
    );

    if (rows.length === 0) {
      // Race condition safety fallback
      return { shouldProcess: false, status: 'PROCESSING' };
    }

    const { status, updated_at } = rows[0];

    if (status === 'COMPLETED') {
      logger.info('Event already completed. Skipping processing.', { event_id: eventId });
      return { shouldProcess: false, status: 'COMPLETED' };
    }

    if (status === 'FAILED') {
      // Reset status to PROCESSING atomically to retry
      const [res] = await db.query(
        'UPDATE processed_events SET status = "PROCESSING" WHERE event_id = ? AND status = "FAILED"',
        [eventId]
      );
      if (res.affectedRows > 0) {
        logger.info('Reset event status from FAILED to PROCESSING', { event_id: eventId });
        return { shouldProcess: true, status: 'PROCESSING' };
      }
      // If affectedRows is 0, another consumer modified the state. Recursively check.
      return checkAndRegisterEvent(eventId);
    }

    if (status === 'PROCESSING') {
      // If it is stuck in PROCESSING for more than 1 minute, reclaim the lease
      const oneMinuteAgo = new Date(Date.now() - 60000);
      const updatedTime = new Date(updated_at);
      if (updatedTime < oneMinuteAgo) {
        const [res] = await db.query(
          'UPDATE processed_events SET status = "PROCESSING", updated_at = NOW() WHERE event_id = ? AND status = "PROCESSING" AND updated_at < ?',
          [eventId, oneMinuteAgo]
        );
        if (res.affectedRows > 0) {
          logger.warn('Acclaimed lock on stuck PROCESSING event', { event_id: eventId, lastUpdate: updated_at });
          return { shouldProcess: true, status: 'PROCESSING' };
        }
      }
      logger.warn('Event is currently being processed by another consumer.', { event_id: eventId });
      return { shouldProcess: false, status: 'PROCESSING' };
    }

    return { shouldProcess: false, status };
  }
}

/**
 * Marks the event status as COMPLETED.
 * @param {string} eventId 
 */
async function markEventCompleted(eventId) {
  const db = getDbPool();
  await db.query(
    'UPDATE processed_events SET status = "COMPLETED" WHERE event_id = ?',
    [eventId]
  );
  logger.info('Marked event status as COMPLETED', { event_id: eventId });
}

/**
 * Marks the event status as FAILED.
 * @param {string} eventId 
 */
async function markEventFailed(eventId) {
  const db = getDbPool();
  await db.query(
    'UPDATE processed_events SET status = "FAILED" WHERE event_id = ?',
    [eventId]
  );
  logger.info('Marked event status as FAILED', { event_id: eventId });
}

/**
 * Logs details of a dispatched notification to notification_logs table.
 * 
 * @param {string} eventId 
 * @param {string} recipient 
 * @param {string} type 
 * @param {object} payload 
 * @param {string} status 
 */
async function logNotification(eventId, recipient, type, payload, status) {
  const db = getDbPool();
  await db.query(
    'INSERT INTO notification_logs (event_id, recipient, type, message_payload, status) VALUES (?, ?, ?, ?, ?)',
    [eventId, recipient, type, JSON.stringify(payload), status]
  );
  logger.info('Inserted notification log', { event_id: eventId, recipient, type, status });
}

module.exports = {
  checkAndRegisterEvent,
  markEventCompleted,
  markEventFailed,
  logNotification
};
