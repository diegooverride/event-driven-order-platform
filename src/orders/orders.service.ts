import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { DataSource, Repository } from 'typeorm';
import { requireCorrelationId } from '../common/correlation-id';
import { OrderEntity, OrderStatus } from '../database/entities/order.entity';
import {
  OutboxMessageEntity,
  OutboxStatus,
} from '../database/entities/outbox-message.entity';
import { CreateOrderDto } from './dto/create-order.dto';

export const ORDER_CREATED_EVENT = 'OrderCreated';

@Injectable()
export class OrdersService {
  constructor(
    private readonly dataSource: DataSource,
    @InjectRepository(OrderEntity)
    private readonly orders: Repository<OrderEntity>,
  ) {}

  async create(dto: CreateOrderDto): Promise<OrderEntity> {
    const correlationId = requireCorrelationId();

    return this.dataSource.transaction(async (manager) => {
      const order = manager.create(OrderEntity, {
        customerId: dto.customerId,
        amount: dto.amount.toFixed(2),
        currency: (dto.currency ?? 'BRL').toUpperCase(),
        status: OrderStatus.PENDING,
        correlationId,
      });
      const saved = await manager.save(order);

      const outbox = manager.create(OutboxMessageEntity, {
        aggregateType: 'Order',
        aggregateId: saved.id,
        eventType: ORDER_CREATED_EVENT,
        payload: {
          eventId: undefined, // filled after insert with outbox id
          orderId: saved.id,
          customerId: saved.customerId,
          amount: saved.amount,
          currency: saved.currency,
          status: saved.status,
          occurredAt: saved.createdAt.toISOString(),
        },
        correlationId,
        status: OutboxStatus.PENDING,
      });
      const savedOutbox = await manager.save(outbox);

      savedOutbox.payload = {
        ...savedOutbox.payload,
        eventId: savedOutbox.id,
      };
      await manager.save(savedOutbox);

      return saved;
    });
  }

  async findById(id: string): Promise<OrderEntity | null> {
    return this.orders.findOne({ where: { id } });
  }
}
