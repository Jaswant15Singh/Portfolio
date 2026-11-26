// Run once: creates the Kafka topic (with partitions) and the Postgres table.
const kafka = require('./kafka');
const { topic, partitions } = require('./config');
const { pool, initDb } = require('./db');

(async () => {
  const admin = kafka.admin();
  await admin.connect();
  const created = await admin.createTopics({
    topics: [{ topic, numPartitions: partitions, replicationFactor: 1 }],
  });
  console.log(created ? `Created topic "${topic}" with ${partitions} partitions`
                      : `Topic "${topic}" already exists`);
  const meta = await admin.fetchTopicMetadata({ topics: [topic] });
  console.log('Partitions:', meta.topics[0].partitions.map((p) => p.partitionId).join(', '));
  await admin.disconnect();

  await initDb();
  console.log('Postgres table "orders" ready');
  await pool.end();
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
