// The PRODUCER side: an Express API that turns HTTP requests into Kafka messages.
// It does NOT write to Postgres itself — it just hands the event to Kafka and returns.
const express = require('express');
const crypto = require('crypto');
const kafka = require('./kafka');
const { topic, port } = require('./config');
const { pool } = require('./db');

const app = express();
app.use(express.json());

const producer = kafka.producer();

// POST /orders  { "userId": "alice", "item": "book", "amount": 12.5 }
app.post('/orders', async (req, res) => {
  const { userId, item, amount } = req.body || {};
  if (!userId || !item || amount == null) {
    return res.status(400).json({ error: 'userId, item and amount are required' });
  }
  const order = { id: crypto.randomUUID(), userId, item, amount, createdAt: new Date().toISOString() };

  // The KEY decides the partition: same userId -> same partition -> that user's
  // orders are always processed in order.
  const [result] = await producer.send({
    topic,
    messages: [{ key: userId, value: JSON.stringify(order) }],
  });

  console.log(`[producer] sent order ${order.id} key=${userId} -> partition ${result.partition}, offset ${result.baseOffset}`);
  res.status(202).json({ status: 'queued', order, partition: result.partition, offset: result.baseOffset });
});

// POST /orders/bulk  { "count": 20 }  -> fire many random orders to watch them spread over partitions
app.post('/orders/bulk', async (req, res) => {
  const count = Math.min(Number(req.body?.count) || 10, 1000);
  const users = ['alice', 'bob', 'carol', 'dave', 'erin'];
  const items = ['book', 'pen', 'laptop', 'mug', 'shoes'];
  const messages = Array.from({ length: count }, () => {
    const userId = users[Math.floor(Math.random() * users.length)];
    const order = {
      id: crypto.randomUUID(),
      userId,
      item: items[Math.floor(Math.random() * items.length)],
      amount: +(Math.random() * 100).toFixed(2),
      createdAt: new Date().toISOString(),
    };
    return { key: userId, value: JSON.stringify(order) };
  });
  const results = await producer.send({ topic, messages });
  console.log(`[producer] sent ${count} orders`);
  res.status(202).json({ status: 'queued', count, results });
});

// GET /orders -> what the consumer has written to Postgres so far
app.get('/orders', async (_req, res) => {
  const { rows } = await pool.query('SELECT * FROM orders ORDER BY processed_at DESC LIMIT 50');
  res.json(rows);
});

// GET /stats -> how many orders each partition / consumer instance handled
app.get('/stats', async (_req, res) => {
  const { rows } = await pool.query(`
    SELECT kafka_partition, processed_by, count(*)::int AS orders
    FROM orders GROUP BY 1, 2 ORDER BY 1, 2`);
  res.json(rows);
});

// GET /lag -> committed offset vs latest offset per partition (= consumer lag)
app.get('/lag', async (_req, res) => {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const latest = await admin.fetchTopicOffsets(topic);
    const [committed] = await admin.fetchOffsets({ groupId: 'order-processor', topics: [topic] });
    res.json(latest.map((p) => {
      const c = committed.partitions.find((x) => x.partition === p.partition);
      const done = c && c.offset !== '-1' ? Number(c.offset) : 0;
      return { partition: p.partition, latestOffset: Number(p.offset), committedOffset: done, lag: Number(p.offset) - done };
    }));
  } finally {
    await admin.disconnect();
  }
});

app.use((err, _req, res, _next) => {
  console.error(err);
  res.status(500).json({ error: err.message });
});

(async () => {
  await producer.connect();
  app.listen(port, () => console.log(`API (producer) listening on http://localhost:${port}`));
})();

process.on('SIGINT', async () => {
  await producer.disconnect();
  process.exit(0);
});
