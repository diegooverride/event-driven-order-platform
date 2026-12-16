import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import {
  Consumer,
  EachMessagePayload,
  Kafka,
  Producer,
  logLevel,
} from 'kafkajs';

@Injectable()
export class KafkaService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaService.name);
  private kafka!: Kafka;
  private producer!: Producer;
  private consumer!: Consumer;
  private started = false;

  constructor(private readonly config: ConfigService) {}

  async onModuleInit(): Promise<void> {
    if (process.env.KAFKA_DISABLED === 'true') {
      this.logger.warn('Kafka disabled (KAFKA_DISABLED=true)');
      return;
    }

    const brokers = this.config.getOrThrow<string[]>('kafka.brokers');
    const clientId = this.config.getOrThrow<string>('kafka.clientId');
    const groupId = this.config.getOrThrow<string>('kafka.groupId');

    this.kafka = new Kafka({
      clientId,
      brokers,
      logLevel: logLevel.ERROR,
      retry: { retries: 8, initialRetryTime: 300 },
    });

    this.producer = this.kafka.producer({
      allowAutoTopicCreation: true,
      idempotent: true,
    });
    this.consumer = this.kafka.consumer({
      groupId,
      allowAutoTopicCreation: true,
    });

    await this.producer.connect();
    await this.consumer.connect();
    this.started = true;
    this.logger.log(`Kafka connected (brokers=${brokers.join(',')})`);
  }

  async onModuleDestroy(): Promise<void> {
    if (!this.started) {
      return;
    }
    await Promise.allSettled([
      this.consumer.disconnect(),
      this.producer.disconnect(),
    ]);
  }

  isReady(): boolean {
    return this.started;
  }

  async publish(
    topic: string,
    key: string,
    value: Record<string, unknown>,
    headers?: Record<string, string>,
  ): Promise<void> {
    if (!this.started) {
      throw new Error('Kafka producer is not started');
    }
    await this.producer.send({
      topic,
      messages: [
        {
          key,
          value: JSON.stringify(value),
          headers,
        },
      ],
    });
  }

  async subscribe(
    topic: string,
    handler: (payload: EachMessagePayload) => Promise<void>,
  ): Promise<void> {
    if (!this.started) {
      throw new Error('Kafka consumer is not started');
    }
    await this.consumer.subscribe({ topic, fromBeginning: false });
    await this.consumer.run({
      eachMessage: async (payload) => {
        await handler(payload);
      },
    });
  }
}
