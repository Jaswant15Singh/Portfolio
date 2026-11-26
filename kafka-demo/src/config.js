// Shared settings. Override any of them with environment variables.
module.exports = {
  brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
  topic: process.env.KAFKA_TOPIC || 'orders',
  partitions: 3, // 3 partitions => up to 3 consumers in one group can work in parallel
  pg: {
    connectionString:
      process.env.DATABASE_URL || 'postgres://kafka:kafka@localhost:5432/kafkademo',
  },
  port: Number(process.env.PORT || 3000),
};
