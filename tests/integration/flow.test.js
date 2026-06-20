// Configure test environment variables before importing components
process.env.RETRY_INITIAL_DELAY = '10'; // 10ms for ultra-fast retry cycle in integration tests
process.env.PORT = '9090';
process.env.NODE_ENV = 'test';
process.env.LOG_LEVEL = 'warn'; // keep test output clean

const request = require('supertest');
const { v4: uuidv4 } = require('uuid');
const app = require('../../src/api/index.js');
const { connectMq, closeMqConnection } = require('../../src/services/mq.js');
const { getDbPool, closeDbPool } = require('../../src/services/db.js');
const { startConsumer, stopConsumer } = require('../../src/consumer/index.js');
const { config } = require('../../src/config/index.js');
const logger = require('../../src/utils/logger.js');

async function waitForDbEventStatus(db, eventId, expectedStatus, timeoutMs = 5000) {
  const startTime = Date.now();
  const intervalMs = 50;
  while (Date.now() - startTime < timeoutMs) {
    const [rows] = await db.query('SELECT status FROM processed_events WHERE event_id = ?', [eventId]);
    if (rows.length > 0 && rows[0].status === expectedStatus) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timeout waiting for event ${eventId} to reach status ${expectedStatus}`);
}

async function waitForNotificationLog(db, eventId, expectedStatus, timeoutMs = 5000) {
  const startTime = Date.now();
  const intervalMs = 50;
  while (Date.now() - startTime < timeoutMs) {
    const [rows] = await db.query('SELECT status FROM notification_logs WHERE event_id = ?', [eventId]);
    if (rows.length > 0 && rows[0].status === expectedStatus) {
      return rows;
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timeout waiting for notification log of event ${eventId} to reach status ${expectedStatus}`);
}

describe('Event-Driven Notification Service Integration Tests', () => {
  let db;

  beforeAll(async () => {
    db = getDbPool();
    const { channel } = await connectMq();

    // Purge test queues to clean up any residual state from previous test executions
    try {
      await channel.purgeQueue(config.mq.queue);
      await channel.purgeQueue(config.mq.dlqQueue);
      await channel.purgeQueue(`${config.mq.queue}.retry.1s`);
      await channel.purgeQueue(`${config.mq.queue}.retry.5s`);
      await channel.purgeQueue(`${config.mq.queue}.retry.25s`);
    } catch (err) {
      logger.warn('Failed to purge test queues during setup', { error: err.message });
    }

    await startConsumer();

    // Allow connections to warm up
    await new Promise((resolve) => setTimeout(resolve, 500));
  });

  afterAll(async () => {
    await stopConsumer();
    await closeMqConnection();
    await closeDbPool();
  });

  beforeEach(async () => {
    // Clear logs and events tables before each test case
    await db.query('DELETE FROM notification_logs');
    await db.query('DELETE FROM processed_events');
  });

  test('should process a valid notification event successfully', async () => {
    const eventId = uuidv4();
    const eventPayload = {
      event_id: eventId,
      type: 'email',
      recipient: 'user@example.com',
      payload: { subject: 'Welcome!', body: 'Thank you for signing up.' }
    };

    // 1. Publish event via REST API
    const response = await request(app)
      .post('/api/v1/publish-notification-event')
      .send(eventPayload);

    expect(response.status).toBe(202);
    expect(response.body.status).toBe('Accepted');

    // 2. Wait for consumer execution
    await waitForDbEventStatus(db, eventId, 'COMPLETED');
    await waitForNotificationLog(db, eventId, 'SENT');

    // 3. Verify event state in database
    const [events] = await db.query('SELECT * FROM processed_events WHERE event_id = ?', [eventId]);
    expect(events.length).toBe(1);
    expect(events[0].status).toBe('COMPLETED');

    // 4. Verify log entry is captured
    const [logs] = await db.query('SELECT * FROM notification_logs WHERE event_id = ?', [eventId]);
    expect(logs.length).toBe(1);
    expect(logs[0].status).toBe('SENT');
    expect(logs[0].recipient).toBe('user@example.com');
    expect(logs[0].type).toBe('email');
  });

  test('should enforce idempotency for duplicate events', async () => {
    const eventId = uuidv4();
    const eventPayload = {
      event_id: eventId,
      type: 'sms',
      recipient: '+1234567890',
      payload: { text: 'Your code is 4321' }
    };

    // First publish attempt
    await request(app).post('/api/v1/publish-notification-event').send(eventPayload);
    await waitForDbEventStatus(db, eventId, 'COMPLETED');
    await waitForNotificationLog(db, eventId, 'SENT');

    // Check first insertion
    const [eventsFirst] = await db.query('SELECT * FROM processed_events WHERE event_id = ?', [eventId]);
    expect(eventsFirst[0].status).toBe('COMPLETED');

    // Duplicate publish attempt
    await request(app).post('/api/v1/publish-notification-event').send(eventPayload);
    await new Promise((resolve) => setTimeout(resolve, 500));

    // Assert state is untouched and duplicate log is ignored
    const [eventsDup] = await db.query('SELECT * FROM processed_events WHERE event_id = ?', [eventId]);
    expect(eventsDup.length).toBe(1);

    const [logs] = await db.query('SELECT * FROM notification_logs WHERE event_id = ?', [eventId]);
    expect(logs.length).toBe(1);
  });

  test('should handle transient errors, retry backoff, and route to DLQ after exhaustion', async () => {
    const eventId = uuidv4();
    const eventPayload = {
      event_id: eventId,
      type: 'push',
      recipient: 'device-token-abc',
      payload: { title: 'Alert', body: 'System warning', fail_transient: true }
    };

    // Publish event that fails transiently
    const response = await request(app)
      .post('/api/v1/publish-notification-event')
      .send(eventPayload);

    expect(response.status).toBe(202);

    // Wait for the full retry sequence (10ms, 50ms, 250ms) to complete
    await waitForDbEventStatus(db, eventId, 'FAILED', 5000);
    await waitForNotificationLog(db, eventId, 'DLQ_MOVED', 5000);

    // Assert status in DB is marked FAILED
    const [events] = await db.query('SELECT * FROM processed_events WHERE event_id = ?', [eventId]);
    expect(events.length).toBe(1);
    expect(events[0].status).toBe('FAILED');

    // Assert audit log captures DLQ routing
    const [logs] = await db.query('SELECT * FROM notification_logs WHERE event_id = ?', [eventId]);
    expect(logs.length).toBe(1);
    expect(logs[0].status).toBe('DLQ_MOVED');

    // Pull from RabbitMQ DLQ queue and check content
    const { channel } = await connectMq();
    const dlqMsg = await channel.get(config.mq.dlqQueue, { noAck: false });
    expect(dlqMsg).not.toBeNull();
    expect(dlqMsg).not.toBe(false);

    const dlqEvent = JSON.parse(dlqMsg.content.toString());
    expect(dlqEvent.event_id).toBe(eventId);
    expect(dlqEvent.payload.fail_transient).toBe(true);

    // Clean DLQ message
    channel.ack(dlqMsg);
  });
});
