import { DataSource, EntityManager } from 'typeorm';
import { OrderEntity, OrderStatus } from '../database/entities/order.entity';
import { OutboxMessageEntity } from '../database/entities/outbox-message.entity';
import { CreateOrderDto } from './dto/create-order.dto';
import { ORDER_CREATED_EVENT, OrdersService } from './orders.service';
import { runWithCorrelationId } from '../common/correlation-id';

describe('OrdersService', () => {
  it('creates order and outbox row in the same transaction', async () => {
    const savedOrder: OrderEntity = {
      id: 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
      customerId: 'cust-42',
      amount: '99.90',
      currency: 'BRL',
      status: OrderStatus.PENDING,
      correlationId: 'corr-1',
      createdAt: new Date('2026-01-01T00:00:00.000Z'),
      updatedAt: new Date('2026-01-01T00:00:00.000Z'),
    };

    const savedOutbox: OutboxMessageEntity = {
      id: 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb',
      aggregateType: 'Order',
      aggregateId: savedOrder.id,
      eventType: ORDER_CREATED_EVENT,
      payload: {},
      correlationId: 'corr-1',
      status: 'PENDING' as OutboxMessageEntity['status'],
      publishAttempts: 0,
      publishedAt: null,
      lastError: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    };

    const manager = {
      create: jest.fn((_entity: unknown, data: unknown) => ({
        ...(data as object),
      })),
      save: jest
        .fn()
        .mockImplementationOnce(async () => savedOrder)
        .mockImplementationOnce(async (row: OutboxMessageEntity) => ({
          ...savedOutbox,
          ...row,
          id: savedOutbox.id,
        }))
        .mockImplementationOnce(async (row: OutboxMessageEntity) => row),
    } as unknown as EntityManager;

    const dataSource = {
      transaction: jest.fn(async (fn: (m: EntityManager) => Promise<unknown>) =>
        fn(manager),
      ),
    } as unknown as DataSource;

    const service = new OrdersService(dataSource, {} as never);
    const dto: CreateOrderDto = {
      customerId: 'cust-42',
      amount: 99.9,
    };

    const order = await runWithCorrelationId('corr-1', () =>
      service.create(dto),
    );

    expect(order.id).toBe(savedOrder.id);
    expect(dataSource.transaction).toHaveBeenCalledTimes(1);
    expect(manager.save).toHaveBeenCalledTimes(3);

    const outboxFirstSave = (manager.save as jest.Mock).mock.calls[1][0] as {
      eventType: string;
      aggregateId: string;
    };
    expect(outboxFirstSave.eventType).toBe(ORDER_CREATED_EVENT);
    expect(outboxFirstSave.aggregateId).toBe(savedOrder.id);

    const outboxSecondSave = (manager.save as jest.Mock).mock
      .calls[2][0] as OutboxMessageEntity;
    expect(outboxSecondSave.payload.eventId).toBe(savedOutbox.id);
  });
});
