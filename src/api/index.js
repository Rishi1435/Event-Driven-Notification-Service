const express = require('express');
const { publishToMq, testMqConnection } = require('../services/mq.js');
const { testDbConnection } = require('../services/db.js');
const { config } = require('../config/index.js');
const logger = require('../utils/logger.js');

const app = express();
app.use(express.json());

// Standard UUID regex (v1-v5)
const uuidRegex = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Validates the notification event payload.
 * 
 * @param {object} body 
 * @returns {string[]} Validation errors array
 */
function validateNotificationEvent(body) {
  const errors = [];
  const { event_id, type, recipient, payload, timestamp } = body;

  if (!event_id) {
    errors.push('event_id is required');
  } else if (!uuidRegex.test(event_id)) {
    errors.push('event_id must be a valid UUID');
  }

  const allowedTypes = ['email', 'sms', 'push'];
  if (!type) {
    errors.push('type is required');
  } else if (!allowedTypes.includes(type)) {
    errors.push(`type must be one of: ${allowedTypes.join(', ')}`);
  }

  if (!recipient || typeof recipient !== 'string' || recipient.trim() === '') {
    errors.push('recipient must be a non-empty string');
  }

  if (!payload || typeof payload !== 'object' || Array.isArray(payload) || Object.keys(payload).length === 0) {
    errors.push('payload must be a non-empty object');
  }

  if (timestamp) {
    const parsedDate = Date.parse(timestamp);
    if (isNaN(parsedDate)) {
      errors.push('timestamp must be a valid ISO 8601 date string');
    }
  }

  return errors;
}

// POST: API endpoint to publish event
app.post('/api/v1/publish-notification-event', async (req, res) => {
  const errors = validateNotificationEvent(req.body);
  if (errors.length > 0) {
    logger.warn('Event payload validation failed', { errors, body: req.body });
    return res.status(400).json({
      error: 'Bad Request',
      message: 'Validation failed',
      details: errors
    });
  }

  const { event_id, type, recipient, payload, timestamp } = req.body;
  const event = {
    event_id,
    type,
    recipient,
    payload,
    timestamp: timestamp || new Date().toISOString()
  };

  try {
    await publishToMq(config.mq.exchange, 'notification.event', event);
    logger.info('Notification event published successfully to MQ', { event_id });
    return res.status(202).json({
      status: 'Accepted',
      message: 'Notification event published successfully',
      event_id
    });
  } catch (error) {
    logger.error('Failed to publish event to MQ', { event_id, error: error.message });
    return res.status(500).json({
      error: 'Internal Server Error',
      message: 'Failed to publish event to message queue'
    });
  }
});

// GET: health check endpoint (validates DB and MQ connections)
app.get('/health', async (req, res) => {
  const dbHealthy = await testDbConnection();
  const mqHealthy = await testMqConnection();

  const isHealthy = dbHealthy && mqHealthy;
  const response = {
    status: isHealthy ? 'healthy' : 'unhealthy',
    database: dbHealthy ? 'connected' : 'disconnected',
    queue: mqHealthy ? 'connected' : 'disconnected',
    timestamp: new Date().toISOString()
  };

  if (isHealthy) {
    return res.status(200).json(response);
  } else {
    logger.error('Health check failed. Dependency unhealthy.', response);
    return res.status(503).json(response);
  }
});

module.exports = app;
