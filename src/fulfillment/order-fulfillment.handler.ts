import { Injectable, Logger } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { OrderEntity, OrderStatus } from '../database/entities/order.entity';
import { OrderCreatedEvent } from '../messaging/kafka.types';

/**
 * Domain side-effect for OrderCreated: transition PENDING → CONFIRMED.
 * Intentionally small for MVP clarity; inventory/payment would live here later.
 */
@Injectable()
export class OrderFulfillmentHandler {
  private readonly logger = new Logger(OrderFulfillmentHandler.name);

  constructor(
    @InjectRepository(OrderEntity)
    private readonly orders: Repository<OrderEntity>,
  ) {}

  async handle(event: OrderCreatedEvent): Promise<void> {
    const order = await this.orders.findOne({ where: { id: event.orderId } });
    if (!order) {
      throw new Error(`Order ${event.orderId} not found for fulfillment`);
    }

    if (order.status === OrderStatus.CONFIRMED) {
      this.logger.log(
        JSON.stringify({
          msg: 'fulfillment_noop_already_confirmed',
          orderId: order.id,
          eventId: event.eventId,
        }),
      );
      return;
    }

    if (order.status !== OrderStatus.PENDING) {
      throw new Error(
        `Order ${order.id} cannot be confirmed from status ${order.status}`,
      );
    }

    // Deterministic failure hook for DLQ demos (customerId === "force-fail").
    if (event.customerId === 'force-fail') {
      throw new Error('Simulated fulfillment failure (force-fail)');
    }

    order.status = OrderStatus.CONFIRMED;
    await this.orders.save(order);

    this.logger.log(
      JSON.stringify({
        msg: 'order_confirmed',
        orderId: order.id,
        eventId: event.eventId,
      }),
    );
  }
}
