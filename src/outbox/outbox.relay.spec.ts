import { ConfigService } from '@nestjs/config';
import { Repository } from 'typeorm';
import {
  OutboxMessageEntity,
  OutboxStatus,
} from '../database/entities/outbox-message.entity';
import { KafkaService } from '../messaging/kafka.service';
import { OutboxRelay } from './outbox.relay';

describe('OutboxRelay', () => {
  it('publishes pending rows and marks them PUBLISHED', async () => {
    const row: OutboxMessageEntity = {
      id: 'cccccccc-cccc-cccc-cccc-cccccccccccc',
      aggregateType: 'Order',
      aggregateId: 'dddddddd-dddd-dddd-dddd-dddddddddddd',
      eventType: 'OrderCreated',
      payload: {
        eventId: 'cccccccc-cccc-cccc-cccc-cccccccccccc',
        orderId: 'dddddddd-dddd-dddd-dddd-dddddddddddd',
      },
      correlationId: 'corr',
      status: OutboxStatus.PENDING,
      publishAttempts: 0,
      publishedAt: null,
      lastError: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    };

    const qb = {
      setLock: jest.fn().mockReturnThis(),
      setOnLocked: jest.fn().mockReturnThis(),
      where: jest.fn().mockReturnThis(),
      orderBy: jest.fn().mockReturnThis(),
      take: jest.fn().mockReturnThis(),
      getMany: jest.fn().mockResolvedValue([row]),
    };

    const manager = {
      createQueryBuilder: jest.fn().mockReturnValue(qb),
      save: jest.fn().mockImplementation(async (r: OutboxMessageEntity) => r),
    };

    const outbox = {
      manager: {
        transaction: jest.fn(
          async (fn: (m: typeof manager) => Promise<number>) => fn(manager),
        ),
      },
    } as unknown as Repository<OutboxMessageEntity>;

    const kafka = {
      isReady: () => true,
      publish: jest.fn().mockResolvedValue(undefined),
    } as unknown as KafkaService;

    const config = {
      getOrThrow: (key: string) => {
        const map: Record<string, unknown> = {
          'outbox.batchSize': 50,
          'outbox.maxPublishAttempts': 10,
          'outbox.pollIntervalMs': 1000,
          'kafka.orderCreatedTopic': 'orders.order-created',
        };
        return map[key];
      },
    } as unknown as ConfigService;

    const relay = new OutboxRelay(config, kafka, outbox);
    const published = await relay.tick();

    expect(published).toBe(1);
    expect(kafka.publish).toHaveBeenCalledWith(
      'orders.order-created',
      row.aggregateId,
      expect.objectContaining({ eventId: row.id, attempt: 0 }),
      expect.objectContaining({ 'x-event-type': 'OrderCreated' }),
    );
    expect(row.status).toBe(OutboxStatus.PUBLISHED);
    expect(row.publishAttempts).toBe(1);
  });

  it('marks FAILED after max publish attempts', async () => {
    const row: OutboxMessageEntity = {
      id: 'eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee',
      aggregateType: 'Order',
      aggregateId: 'ffffffff-ffff-ffff-ffff-ffffffffffff',
      eventType: 'OrderCreated',
      payload: { eventId: 'eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee' },
      correlationId: null,
      status: OutboxStatus.PENDING,
      publishAttempts: 9,
      publishedAt: null,
      lastError: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    };

    const qb = {
      setLock: jest.fn().mockReturnThis(),
      setOnLocked: jest.fn().mockReturnThis(),
      where: jest.fn().mockReturnThis(),
      orderBy: jest.fn().mockReturnThis(),
      take: jest.fn().mockReturnThis(),
      getMany: jest.fn().mockResolvedValue([row]),
    };

    const manager = {
      createQueryBuilder: jest.fn().mockReturnValue(qb),
      save: jest.fn().mockImplementation(async (r: OutboxMessageEntity) => r),
    };

    const outbox = {
      manager: {
        transaction: jest.fn(
          async (fn: (m: typeof manager) => Promise<number>) => fn(manager),
        ),
      },
    } as unknown as Repository<OutboxMessageEntity>;

    const kafka = {
      isReady: () => true,
      publish: jest.fn().mockRejectedValue(new Error('broker down')),
    } as unknown as KafkaService;

    const config = {
      getOrThrow: (key: string) => {
        const map: Record<string, unknown> = {
          'outbox.batchSize': 50,
          'outbox.maxPublishAttempts': 10,
          'kafka.orderCreatedTopic': 'orders.order-created',
        };
        return map[key];
      },
    } as unknown as ConfigService;

    const relay = new OutboxRelay(config, kafka, outbox);
    await relay.tick();

    expect(row.status).toBe(OutboxStatus.FAILED);
    expect(row.publishAttempts).toBe(10);
    expect(row.lastError).toContain('broker down');
  });
});
