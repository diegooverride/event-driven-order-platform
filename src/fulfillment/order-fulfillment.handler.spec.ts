import { Repository } from 'typeorm';
import { OrderEntity, OrderStatus } from '../database/entities/order.entity';
import { OrderCreatedEvent } from '../messaging/kafka.types';
import { OrderFulfillmentHandler } from './order-fulfillment.handler';

describe('OrderFulfillmentHandler', () => {
  const baseEvent: OrderCreatedEvent = {
    eventId: '11111111-1111-1111-1111-111111111111',
    orderId: '22222222-2222-2222-2222-222222222222',
    customerId: 'cust-1',
    amount: '10.00',
    currency: 'BRL',
    status: 'PENDING',
    occurredAt: new Date().toISOString(),
  };

  it('confirms a pending order', async () => {
    const order: OrderEntity = {
      id: baseEvent.orderId,
      customerId: 'cust-1',
      amount: '10.00',
      currency: 'BRL',
      status: OrderStatus.PENDING,
      correlationId: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    };
    const orders = {
      findOne: jest.fn().mockResolvedValue(order),
      save: jest.fn().mockImplementation(async (o: OrderEntity) => o),
    } as unknown as Repository<OrderEntity>;

    const handler = new OrderFulfillmentHandler(orders);
    await handler.handle(baseEvent);

    expect(order.status).toBe(OrderStatus.CONFIRMED);
    expect(orders.save).toHaveBeenCalled();
  });

  it('throws for force-fail customer (DLQ demo hook)', async () => {
    const order: OrderEntity = {
      id: baseEvent.orderId,
      customerId: 'force-fail',
      amount: '10.00',
      currency: 'BRL',
      status: OrderStatus.PENDING,
      correlationId: null,
      createdAt: new Date(),
      updatedAt: new Date(),
    };
    const orders = {
      findOne: jest.fn().mockResolvedValue(order),
      save: jest.fn(),
    } as unknown as Repository<OrderEntity>;

    const handler = new OrderFulfillmentHandler(orders);
    await expect(
      handler.handle({ ...baseEvent, customerId: 'force-fail' }),
    ).rejects.toThrow(/force-fail/);
    expect(orders.save).not.toHaveBeenCalled();
  });
});
