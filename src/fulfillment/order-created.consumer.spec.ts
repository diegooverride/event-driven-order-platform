import { ConfigService } from '@nestjs/config';
import { Repository } from 'typeorm';
import { DeadLetterEntity } from '../database/entities/dead-letter.entity';
import { KafkaService } from '../messaging/kafka.service';
import { OrderCreatedEvent } from '../messaging/kafka.types';
import { IdempotencyService } from './idempotency.service';
import { OrderCreatedConsumer } from './order-created.consumer';
import { OrderFulfillmentHandler } from './order-fulfillment.handler';

describe('OrderCreatedConsumer', () => {
  const event: OrderCreatedEvent = {
    eventId: '11111111-1111-1111-1111-111111111111',
    orderId: '22222222-2222-2222-2222-222222222222',
    customerId: 'cust-1',
    amount: '10.00',
    currency: 'BRL',
    status: 'PENDING',
    occurredAt: new Date().toISOString(),
  };

  function build(opts?: {
    alreadyProcessed?: boolean;
    handleImpl?: () => Promise<void>;
    maxAttempts?: number;
  }) {
    const config = {
      getOrThrow: (key: string) => {
        const map: Record<string, unknown> = {
          'consumer.name': 'order-fulfillment',
          'consumer.maxAttempts': opts?.maxAttempts ?? 3,
          'kafka.orderCreatedDlqTopic': 'orders.order-created.dlq',
          'kafka.orderCreatedTopic': 'orders.order-created',
        };
        return map[key];
      },
    } as unknown as ConfigService;

    const kafka = {
      isReady: () => false,
      publish: jest.fn(),
    } as unknown as KafkaService;

    const idempotency = {
      alreadyProcessed: jest
        .fn()
        .mockResolvedValue(opts?.alreadyProcessed ?? false),
      markProcessed: jest.fn().mockResolvedValue(true),
    } as unknown as IdempotencyService;

    const handler = {
      handle: opts?.handleImpl
        ? jest.fn(opts.handleImpl)
        : jest.fn().mockResolvedValue(undefined),
    } as unknown as OrderFulfillmentHandler;

    const deadLetters = {
      create: jest.fn((x: unknown) => x),
      save: jest.fn().mockResolvedValue(undefined),
    } as unknown as Repository<DeadLetterEntity>;

    const consumer = new OrderCreatedConsumer(
      config,
      kafka,
      idempotency,
      handler,
      deadLetters,
    );

    return { consumer, handler, idempotency, deadLetters, kafka };
  }

  it('processes a new event once and marks idempotency', async () => {
    const { consumer, handler, idempotency } = build();
    const result = await consumer.processEvent(event);
    expect(result).toBe('processed');
    expect(handler.handle).toHaveBeenCalledTimes(1);
    expect(idempotency.markProcessed).toHaveBeenCalledWith(
      event.eventId,
      'order-fulfillment',
      expect.anything(),
    );
  });

  it('skips duplicates before calling the handler', async () => {
    const { consumer, handler } = build({ alreadyProcessed: true });
    const result = await consumer.processEvent(event);
    expect(result).toBe('duplicate');
    expect(handler.handle).not.toHaveBeenCalled();
  });

  it('retries then writes dead letter after max attempts', async () => {
    const { consumer, handler, deadLetters } = build({
      maxAttempts: 3,
      handleImpl: async () => {
        throw new Error('boom');
      },
    });

    const result = await consumer.processEvent(event);
    expect(result).toBe('dlq');
    expect(handler.handle).toHaveBeenCalledTimes(3);
    expect(deadLetters.save).toHaveBeenCalledWith(
      expect.objectContaining({
        eventId: event.eventId,
        errorMessage: 'boom',
        attempts: 3,
      }),
    );
  });
});
