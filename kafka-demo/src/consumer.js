// The CONSUMER side: reads order events from Kafka and saves them to Postgres.
// Start this in 2-3 terminals to see the consumer GROUP split partitions between them.
const os = require('os');
const kafka = require('./kafka');
const { topic } = require('./config');
const { pool, initDb } = require('./db');

const instance = process.env.NAME || `consumer-${os.hostname()}-${process.pid}`;
const groupId = 'order-processor';
const consumer = kafka.consumer({ groupId });

(async () => {
  await initDb();
  await consumer.connect();
  // fromBeginning only matters the first time this group ever runs (no committed offset yet).
  await consumer.subscribe({ topic, fromBeginning: true });

  // Fires every time the group rebalances (a consumer joins or leaves).
  consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
    const parts = payload.memberAssignment[topic] || [];
    console.log(`\n[${instance}] joined group "${groupId}" -> assigned partitions [${parts.join(', ')}]\n`);
  });

  await consumer.run({
    // Offsets are committed automatically after eachMessage resolves.
    // If we crash before that, the message is redelivered -> ON CONFLICT keeps it idempotent.
    eachMessage: async ({ partition, message }) => {
      const order = JSON.parse(message.value.toString());
      await pool.query(
        `INSERT INTO orders (id, user_id, item, amount, kafka_partition, kafka_offset, processed_by, created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
         ON CONFLICT (id) DO NOTHING`,
        [order.id, order.userId, order.item, order.amount, partition, message.offset, instance, order.createdAt],
      );
      console.log(`[${instance}] p${partition} @${message.offset} key=${message.key} -> saved ${order.item} $${order.amount}`);
    },
  });
})().catch((err) => {
  console.error(err);
  process.exit(1);
});

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, async () => {
    console.log(`[${instance}] leaving group...`);
    await consumer.disconnect(); // triggers a rebalance for the remaining consumers
    await pool.end();
    process.exit(0);
  });
}
