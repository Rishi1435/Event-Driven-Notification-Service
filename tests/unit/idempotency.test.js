const { checkAndRegisterEvent, markEventCompleted, markEventFailed } = require('../../src/services/idempotency.js');
const { getDbPool } = require('../../src/services/db.js');

jest.mock('../../src/services/db.js');
jest.mock('../../src/utils/logger.js');

describe('Idempotency Service Unit Tests', () => {
  let mockQuery;

  beforeEach(() => {
    mockQuery = jest.fn();
    getDbPool.mockReturnValue({
      query: mockQuery
    });
  });

  afterEach(() => {
    jest.clearAllMocks();
  });

  test('should insert event as PROCESSING when event does not exist in DB', async () => {
    mockQuery.mockResolvedValueOnce([{ affectedRows: 1 }]); // Insert succeeds

    const result = await checkAndRegisterEvent('uuid-123');
    expect(result.shouldProcess).toBe(true);
    expect(result.status).toBe('PROCESSING');
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('INSERT INTO processed_events'),
      ['uuid-123']
    );
  });

  test('should skip processing if event exists and status is COMPLETED', async () => {
    const duplicateError = new Error('Duplicate entry');
    duplicateError.code = 'ER_DUP_ENTRY';

    mockQuery
      .mockRejectedValueOnce(duplicateError) // Insert fails
      .mockResolvedValueOnce([[{ status: 'COMPLETED', updated_at: new Date() }]]); // Select returns COMPLETED

    const result = await checkAndRegisterEvent('uuid-123');
    expect(result.shouldProcess).toBe(false);
    expect(result.status).toBe('COMPLETED');
  });

  test('should reset to PROCESSING and allow retry if status is FAILED', async () => {
    const duplicateError = new Error('Duplicate entry');
    duplicateError.code = 'ER_DUP_ENTRY';

    mockQuery
      .mockRejectedValueOnce(duplicateError) // Insert fails
      .mockResolvedValueOnce([[{ status: 'FAILED', updated_at: new Date() }]]) // Select returns FAILED
      .mockResolvedValueOnce([{ affectedRows: 1 }]); // Update to PROCESSING succeeds

    const result = await checkAndRegisterEvent('uuid-123');
    expect(result.shouldProcess).toBe(true);
    expect(result.status).toBe('PROCESSING');
  });

  test('should allow takeover of a stuck PROCESSING event (older than 1 minute)', async () => {
    const duplicateError = new Error('Duplicate entry');
    duplicateError.code = 'ER_DUP_ENTRY';

    const twoMinutesAgo = new Date(Date.now() - 120 * 1000);

    mockQuery
      .mockRejectedValueOnce(duplicateError) // Insert fails
      .mockResolvedValueOnce([[{ status: 'PROCESSING', updated_at: twoMinutesAgo }]]) // Select returns stuck PROCESSING
      .mockResolvedValueOnce([{ affectedRows: 1 }]); // Update takeover succeeds

    const result = await checkAndRegisterEvent('uuid-123');
    expect(result.shouldProcess).toBe(true);
    expect(result.status).toBe('PROCESSING');
  });

  test('should skip processing if event is actively in PROCESSING (under 1 minute)', async () => {
    const duplicateError = new Error('Duplicate entry');
    duplicateError.code = 'ER_DUP_ENTRY';

    const tenSecondsAgo = new Date(Date.now() - 10 * 1000);

    mockQuery
      .mockRejectedValueOnce(duplicateError) // Insert fails
      .mockResolvedValueOnce([[{ status: 'PROCESSING', updated_at: tenSecondsAgo }]]); // Select returns fresh PROCESSING

    const result = await checkAndRegisterEvent('uuid-123');
    expect(result.shouldProcess).toBe(false);
    expect(result.status).toBe('PROCESSING');
  });
});
