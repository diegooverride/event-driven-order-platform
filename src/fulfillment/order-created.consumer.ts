import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { InjectRepository } from '@nestjs/typeorm';
import { EachMessagePayload } from 'kafkajs';
import { Repository } from 'typeorm';
import {
  getCorrelationId,
  runWithCorrelationId,
} from '../common/correlation-id';
import { DeadLetterEntity } from '../database/entities/dead-letter.entity';
import { KafkaService } from '../messaging/kafka.service';
import {
  isOrderCreatedEvent,
  OrderCreatedEvent,
} from '../messaging/kafka.types';
import { IdempotencyService } from './idempotency.service';
import { OrderFulfillmentHandler } from './order-fulfillment.handler';

/**
 * Consumes orders.order-created with:
 * - durable idempotency (processed_events + Redis cache)
 * - in-process retry with backoff
 * - DLQ publish + dead_letters row after max attempts
 */
@Injectable()
export class OrderCreatedConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(OrderCreatedConsumer.name);
  private stopped = false;

  constructor(
    private readonly config: ConfigService,
    private readonly kafka: KafkaService,
    private readonly idempotency: IdempotencyService,
    private readonly handler: OrderFulfillmentHandler,
    @InjectRepository(DeadLetterEntity)
    private readonly deadLetters: Repository<DeadLetterEntity>,
  ) {}

  async onModuleInit(): Promise<void> {
    if (process.env.CONSUMER_DISABLED === 'true') {
      this.logger.warn('OrderCreated consumer disabled');
      return;
    }
    if (!this.kafka.isReady()) {
      this.logger.warn('Kafka not ready; consumer not subscribed');
      return;
    }

    const topic = this.config.getOrThrow<string>('kafka.orderCreatedTopic');
    await this.kafka.subscribe(topic, (payload) => this.onMessage(payload));
    this.logger.log(`Subscribed to ${topic}`);
  }

  onModuleDestroy(): void {
    this.stopped = true;
  }

  async onMessage(payload: EachMessagePayload): Promise<void> {
    if (this.stopped) {
      return;
    }

    const raw = payload.message.value?.toString('utf8');
    if (!raw) {
      this.logger.warn('Empty Kafka message skipped');
      return;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch {
      await this.toDlq(
        payload.topic,
        { raw },
        'Invalid JSON payload',
        0,
        null,
        null,
      );
      return;
    }

    if (!isOrderCreatedEvent(parsed)) {
      await this.toDlq(
        payload.topic,
        parsed as Record<string, unknown>,
        'Payload failed OrderCreated schema check',
        0,
        null,
        null,
      );
      return;
    }

    const headerCorrelation = payload.message.headers?.['x-correlation-id'];
    const correlationFromHeader =
      typeof headerCorrelation === 'string'
        ? headerCorrelation
        : Buffer.isBuffer(headerCorrelation)
          ? headerCorrelation.toString('utf8')
          : undefined;

    await runWithCorrelationId(correlationFromHeader, async () => {
      await this.processWithRetry(parsed, payload.topic);
    });
  }

  /**
   * Public for integration / unit tests without Kafka.
   */
  async processEvent(
    event: OrderCreatedEvent,
  ): Promise<'processed' | 'duplicate' | 'dlq'> {
    return runWithCorrelationId(getCorrelationId(), async () => {
      return this.processWithRetry(event, 'test');
    });
  }

  private async processWithRetry(
    event: OrderCreatedEvent,
    sourceTopic: string,
  ): Promise<'processed' | 'duplicate' | 'dlq'> {
    const consumerName = this.config.getOrThrow<string>('consumer.name');
    const maxAttempts = this.config.getOrThrow<number>('consumer.maxAttempts');
    const correlationId = getCorrelationId() ?? null;

    if (await this.idempotency.alreadyProcessed(event.eventId, consumerName)) {
      this.logger.log(
        JSON.stringify({
          msg: 'duplicate_skipped',
          eventId: event.eventId,
          correlationId,
        }),
      );
      return 'duplicate';
    }

    let lastError: Error | null = null;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        await this.handler.handle(event);
        const claimed = await this.idempotency.markProcessed(
          event.eventId,
          consumerName,
          correlationId,
        );
        if (!claimed) {
          return 'duplicate';
        }
        this.logger.log(
          JSON.stringify({
            msg: 'event_processed',
            eventId: event.eventId,
            orderId: event.orderId,
            attempt,
            correlationId,
          }),
        );
        return 'processed';
      } catch (err) {
        lastError = err instanceof Error ? err : new Error(String(err));
        this.logger.warn(
          JSON.stringify({
            msg: 'event_processing_failed',
            eventId: event.eventId,
            attempt,
            maxAttempts,
            error: lastError.message,
            correlationId,
          }),
        );
        if (attempt < maxAttempts) {
          await sleep(50 * attempt);
        }
      }
    }

    await this.toDlq(
      sourceTopic,
      event,
      lastError?.message ?? 'Unknown error',
      maxAttempts,
      event.eventId,
      correlationId,
    );
    return 'dlq';
  }

  private async toDlq(
    topic: string,
    payload: Record<string, unknown>,
    errorMessage: string,
    attempts: number,
    eventId: string | null,
    correlationId: string | null,
  ): Promise<void> {
    const dlqTopic = this.config.getOrThrow<string>(
      'kafka.orderCreatedDlqTopic',
    );

    await this.deadLetters.save(
      this.deadLetters.create({
        eventId,
        topic,
        payload,
        errorMessage,
        attempts,
        correlationId,
      }),
    );

    if (this.kafka.isReady() && topic !== 'test') {
      try {
        await this.kafka.publish(
          dlqTopic,
          eventId ?? 'unknown',
          {
            ...payload,
            _dlq: {
              originalTopic: topic,
              errorMessage,
              attempts,
              correlationId,
            },
          },
          {
            'x-correlation-id': correlationId ?? '',
            'x-original-topic': topic,
          },
        );
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.error(
          JSON.stringify({
            msg: 'dlq_publish_failed',
            error: message,
            eventId,
            correlationId,
          }),
        );
      }
    }

    this.logger.error(
      JSON.stringify({
        msg: 'event_sent_to_dlq',
        eventId,
        topic,
        dlqTopic,
        errorMessage,
        attempts,
        correlationId,
      }),
    );
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
