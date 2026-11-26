// A SECOND, independent consumer group. It reads the SAME topic but has its own
// offsets, so it receives every message too. This is Kafka's pub/sub model:
// one event, many independent subscribers (here: a pretend email service).
const kafka = require('./kafka');
const { topic } = require('./config');

const consumer = kafka.consumer({ groupId: 'email-notifier' });

(async () => {
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: false }); // only new orders
  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const order = JSON.parse(message.value.toString());
      console.log(`[notifier] p${partition} @${message.offset} -> "Email to ${order.userId}: your ${order.item} order is confirmed!"`);
    },
  });
  console.log('[notifier] listening (group "email-notifier")');
})().catch((err) => {
  console.error(err);
  process.exit(1);
});

process.on('SIGINT', async () => {
  await consumer.disconnect();
  process.exit(0);
});
