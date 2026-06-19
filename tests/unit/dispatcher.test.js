const { dispatchNotification, TransientError, PermanentError } = require('../../src/services/dispatcher.js');

jest.mock('../../src/utils/logger.js');

describe('Dispatcher Service Unit Tests', () => {
  test('should succeed for regular payload', async () => {
    const event = {
      event_id: 'uuid-123',
      type: 'email',
      recipient: 'test@example.com',
      payload: { body: 'hello' }
    };

    const res = await dispatchNotification(event);
    expect(res.success).toBe(true);
  });

  test('should throw TransientError if payload.fail_transient is true', async () => {
    const event = {
      event_id: 'uuid-123',
      type: 'email',
      recipient: 'test@example.com',
      payload: { fail_transient: true }
    };

    await expect(dispatchNotification(event)).rejects.toThrow(TransientError);
  });

  test('should throw PermanentError if payload.fail_permanent is true', async () => {
    const event = {
      event_id: 'uuid-123',
      type: 'email',
      recipient: 'test@example.com',
      payload: { fail_permanent: true }
    };

    await expect(dispatchNotification(event)).rejects.toThrow(PermanentError);
  });
});
