import { ConfigService } from '@nestjs/config';
import { Repository } from 'typeorm';
import { runWithCorrelationId } from '../src/common/correlation-id';
import { DeadLetterEntity } from '../src/database/entities/dead-letter.entity';
import {
  OrderEntity,
  OrderStatus,
} from '../src/database/entities/order.entity';
import {
  OutboxMessageEntity,
  OutboxStatus,
} from '../src/database/entities/outbox-message.entity';
import { IdempotencyService } from '../src/fulfillment/idempotency.service';
import { OrderCreatedConsumer } from '../src/fulfillment/order-created.consumer';
import { OrderFulfillmentHandler } from '../src/fulfillment/order-fulfillment.handler';
import { KafkaService } from '../src/messaging/kafka.service';
import { isOrderCreatedEvent } from '../src/messaging/kafka.types';
import { OrdersService } from '../src/orders/orders.service';
import { OutboxRelay } from '../src/outbox/outbox.relay';

/**
 * Critical-path integration (no Docker): wires create → outbox publish →
 * consume → confirm, plus duplicate suppression and DLQ, using in-memory fakes.
 */
describe('critical path integration', () => {
  it('create → outbox publish → consume confirms order; duplicate is skipped', async () => {
    const published: Array<{ topic: string; value: Record<string, unknown> }> =
      [];

    const order: OrderEntity = {
      id: 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
      customerId: 'cust-1',
      amount: '20.00',
      currency: 'BRL',
      status: OrderStatus.PENDING,
      correlationId: 'corr-int',
      createdAt: new Date(),
      updatedAt: new Date(),
    };

    let outboxRow: OutboxMessageEntity = {
      id: 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb',
      aggregateType: 'Order',
      aggregateId: order.id,
      eventType: 'OrderCreated',
      payload: {},
      correlationId: 'corr-int',
      status: OutboxStatus.PENDING,
      publishAttempts: 0,
      publishedAt: null,
      lastError: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    };

    // --- create order + outbox ---
    const manager = {
      create: jest.fn((_e: unknown, data: unknown) => ({
        ...(data as object),
      })),
      save: jest
        .fn()
        .mockImplementationOnce(async () => order)
        .mockImplementationOnce(async (row: OutboxMessageEntity) => {
          outboxRow = { ...outboxRow, ...row, id: outboxRow.id };
          return outboxRow;
        })
        .mockImplementationOnce(async (row: OutboxMessageEntity) => {
          outboxRow = { ...outboxRow, ...row };
          return outboxRow;
        }),
    };
    const dataSource = {
      transaction: jest.fn(
        async (fn: (m: typeof manager) => Promise<unknown>) => fn(manager),
      ),
    };
    const ordersService = new OrdersService(dataSource as never, {} as never);
    await runWithCorrelationId('corr-int', () =>
      ordersService.create({ customerId: 'cust-1', amount: 20 }),
    );
    expect(outboxRow.payload.eventId).toBe(outboxRow.id);

    // --- outbox relay publishes ---
    const qb = {
      setLock: jest.fn().mockReturnThis(),
      setOnLocked: jest.fn().mockReturnThis(),
      where: jest.fn().mockReturnThis(),
      orderBy: jest.fn().mockReturnThis(),
      take: jest.fn().mockReturnThis(),
      getMany: jest.fn().mockResolvedValue([outboxRow]),
    };
    const relayManager = {
      createQueryBuilder: jest.fn().mockReturnValue(qb),
      save: jest.fn().mockImplementation(async (r: OutboxMessageEntity) => {
        outboxRow = r;
        return r;
      }),
    };
    const outboxRepo = {
      manager: {
        transaction: jest.fn(
          async (fn: (m: typeof relayManager) => Promise<number>) =>
            fn(relayManager),
        ),
      },
    } as unknown as Repository<OutboxMessageEntity>;

    const kafka = {
      isReady: () => true,
      publish: jest.fn(
        async (topic: string, _key: string, value: Record<string, unknown>) => {
          published.push({ topic, value });
        },
      ),
    } as unknown as KafkaService;

    const config = {
      getOrThrow: (key: string) => {
        const map: Record<string, unknown> = {
          'outbox.batchSize': 10,
          'outbox.maxPublishAttempts': 5,
          'kafka.orderCreatedTopic': 'orders.order-created',
          'kafka.orderCreatedDlqTopic': 'orders.order-created.dlq',
          'consumer.name': 'order-fulfillment',
          'consumer.maxAttempts': 3,
        };
        return map[key];
      },
    } as unknown as ConfigService;

    const relay = new OutboxRelay(config, kafka, outboxRepo);
    expect(await relay.tick()).toBe(1);
    expect(outboxRow.status).toBe(OutboxStatus.PUBLISHED);
    expect(published).toHaveLength(1);
    expect(isOrderCreatedEvent(published[0].value)).toBe(true);

    // --- consumer confirms ---
    const ordersRepo = {
      findOne: jest.fn().mockResolvedValue(order),
      save: jest.fn().mockImplementation(async (o: OrderEntity) => o),
    } as unknown as Repository<OrderEntity>;
    const handler = new OrderFulfillmentHandler(ordersRepo);

    const processed = new Set<string>();
    const idempotency = {
      alreadyProcessed: jest.fn(async (eventId: string) =>
        processed.has(eventId),
      ),
      markProcessed: jest.fn(async (eventId: string) => {
        if (processed.has(eventId)) return false;
        processed.add(eventId);
        return true;
      }),
    } as unknown as IdempotencyService;

    const deadLetters = {
      create: jest.fn((x: unknown) => x),
      save: jest.fn(),
    } as unknown as Repository<DeadLetterEntity>;

    const consumer = new OrderCreatedConsumer(
      config,
      kafka,
      idempotency,
      handler,
      deadLetters,
    );

    const event = published[0].value;
    if (!isOrderCreatedEvent(event)) {
      throw new Error('published payload is not OrderCreated');
    }

    await expect(consumer.processEvent(event)).resolves.toBe('processed');
    expect(order.status).toBe(OrderStatus.CONFIRMED);

    await expect(consumer.processEvent(event)).resolves.toBe('duplicate');
    expect(ordersRepo.save).toHaveBeenCalledTimes(1);
    expect(deadLetters.save).not.toHaveBeenCalled();
  });
});
