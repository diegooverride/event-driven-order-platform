export default () => ({
  nodeEnv: process.env.NODE_ENV ?? 'development',
  port: parseInt(process.env.PORT ?? '3000', 10),
  database: {
    host: process.env.DATABASE_HOST ?? 'localhost',
    port: parseInt(process.env.DATABASE_PORT ?? '5432', 10),
    username: process.env.DATABASE_USER ?? 'orders',
    password: process.env.DATABASE_PASSWORD ?? 'orders',
    name: process.env.DATABASE_NAME ?? 'orders',
  },
  redis: {
    host: process.env.REDIS_HOST ?? 'localhost',
    port: parseInt(process.env.REDIS_PORT ?? '6379', 10),
  },
  kafka: {
    brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    clientId: process.env.KAFKA_CLIENT_ID ?? 'order-platform',
    groupId: process.env.KAFKA_GROUP_ID ?? 'order-fulfillment',
    orderCreatedTopic:
      process.env.KAFKA_ORDER_CREATED_TOPIC ?? 'orders.order-created',
    orderCreatedDlqTopic:
      process.env.KAFKA_ORDER_CREATED_DLQ_TOPIC ?? 'orders.order-created.dlq',
  },
  outbox: {
    pollIntervalMs: parseInt(process.env.OUTBOX_POLL_INTERVAL_MS ?? '1000', 10),
    batchSize: parseInt(process.env.OUTBOX_BATCH_SIZE ?? '50', 10),
    maxPublishAttempts: parseInt(
      process.env.OUTBOX_MAX_PUBLISH_ATTEMPTS ?? '10',
      10,
    ),
  },
  consumer: {
    maxAttempts: parseInt(process.env.CONSUMER_MAX_ATTEMPTS ?? '3', 10),
    /** Name recorded in processed_events for this consumer. */
    name: process.env.CONSUMER_NAME ?? 'order-fulfillment',
  },
});
