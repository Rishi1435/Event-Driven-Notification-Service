const request = require('supertest');
const app = require('../../src/api/index.js');
const { publishToMq } = require('../../src/services/mq.js');

jest.mock('../../src/services/mq.js');
jest.mock('../../src/services/db.js');
jest.mock('../../src/utils/logger.js');

describe('API Publisher & Validation Unit Tests', () => {
  afterEach(() => {
    jest.clearAllMocks();
  });

  test('should accept a valid notification event payload', async () => {
    publishToMq.mockResolvedValueOnce();

    const response = await request(app)
      .post('/api/v1/publish-notification-event')
      .send({
        event_id: '550e8400-e29b-41d4-a716-446655440000',
        type: 'email',
        recipient: 'test@example.com',
        payload: { subject: 'Hello', body: 'World' }
      });

    expect(response.status).toBe(202);
    expect(response.body.status).toBe('Accepted');
    expect(publishToMq).toHaveBeenCalledTimes(1);
  });

  test('should reject payload missing event_id', async () => {
    const response = await request(app)
      .post('/api/v1/publish-notification-event')
      .send({
        type: 'email',
        recipient: 'test@example.com',
        payload: { subject: 'Hello' }
      });

    expect(response.status).toBe(400);
    expect(response.body.details).toContain('event_id is required');
  });

  test('should reject invalid UUID event_id', async () => {
    const response = await request(app)
      .post('/api/v1/publish-notification-event')
      .send({
        event_id: 'not-a-valid-uuid',
        type: 'email',
        recipient: 'test@example.com',
        payload: { subject: 'Hello' }
      });

    expect(response.status).toBe(400);
    expect(response.body.details).toContain('event_id must be a valid UUID');
  });

  test('should reject invalid notification type', async () => {
    const response = await request(app)
      .post('/api/v1/publish-notification-event')
      .send({
        event_id: '550e8400-e29b-41d4-a716-446655440000',
        type: 'slack',
        recipient: 'test@example.com',
        payload: { subject: 'Hello' }
      });

    expect(response.status).toBe(400);
    expect(response.body.details).toContain('type must be one of: email, sms, push');
  });

  test('should reject missing or empty recipient', async () => {
    const response = await request(app)
      .post('/api/v1/publish-notification-event')
      .send({
        event_id: '550e8400-e29b-41d4-a716-446655440000',
        type: 'email',
        recipient: '   ',
        payload: { subject: 'Hello' }
      });

    expect(response.status).toBe(400);
    expect(response.body.details).toContain('recipient must be a non-empty string');
  });

  test('should reject empty or missing payload', async () => {
    const response = await request(app)
      .post('/api/v1/publish-notification-event')
      .send({
        event_id: '550e8400-e29b-41d4-a716-446655440000',
        type: 'email',
        recipient: 'test@example.com',
        payload: {}
      });

    expect(response.status).toBe(400);
    expect(response.body.details).toContain('payload must be a non-empty object');
  });

  test('should reject invalid ISO timestamp', async () => {
    const response = await request(app)
      .post('/api/v1/publish-notification-event')
      .send({
        event_id: '550e8400-e29b-41d4-a716-446655440000',
        type: 'email',
        recipient: 'test@example.com',
        payload: { subject: 'Hello' },
        timestamp: 'yesterday'
      });

    expect(response.status).toBe(400);
    expect(response.body.details).toContain('timestamp must be a valid ISO 8601 date string');
  });
});
