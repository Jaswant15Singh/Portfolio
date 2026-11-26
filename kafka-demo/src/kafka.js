process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';
// One Kafka client object; producers, consumers and the admin are all created from it.
const { Kafka, logLevel } = require('kafkajs');
const { brokers } = require('./config');

module.exports = new Kafka({
  clientId: 'kafka-demo',
  brokers,
  // kafkajs logs harmless retries (e.g. during rebalances) as ERROR; real failures still throw.
  logLevel: logLevel.NOTHING,
});
