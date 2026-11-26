const { Pool } = require('pg');
const { pg } = require('./config');

const pool = new Pool(pg);

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS orders (
      id           TEXT PRIMARY KEY,          -- order id from the message (makes inserts idempotent)
      user_id      TEXT NOT NULL,
      item         TEXT NOT NULL,
      amount       NUMERIC NOT NULL,
      kafka_partition INT NOT NULL,           -- where the message lived in Kafka
      kafka_offset BIGINT NOT NULL,
      processed_by TEXT NOT NULL,             -- which consumer instance handled it
      created_at   TIMESTAMPTZ NOT NULL,
      processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )`);
}

module.exports = { pool, initDb };
