const mysql = require('mysql2/promise');
const { config } = require('../config/index.js');
const logger = require('../utils/logger.js');

let pool = null;

function getDbPool() {
  if (!pool) {
    logger.info('Initializing MySQL connection pool', {
      host: config.db.host,
      port: config.db.port,
      database: config.db.database,
      user: config.db.user
    });
    pool = mysql.createPool({
      host: config.db.host,
      port: config.db.port,
      user: config.db.user,
      password: config.db.password,
      database: config.db.database,
      waitForConnections: true,
      connectionLimit: 10,
      queueLimit: 0,
      enableKeepAlive: true,
      keepAliveInitialDelay: 10000
    });
  }
  return pool;
}

async function testDbConnection() {
  try {
    const dbPool = getDbPool();
    const [rows] = await dbPool.query('SELECT 1 + 1 AS result');
    return rows[0].result === 2;
  } catch (error) {
    logger.error('Failed database connection check', { error: error.message });
    return false;
  }
}

async function closeDbPool() {
  if (pool) {
    logger.info('Closing MySQL connection pool');
    await pool.end();
    pool = null;
  }
}

module.exports = {
  getDbPool,
  testDbConnection,
  closeDbPool
};
