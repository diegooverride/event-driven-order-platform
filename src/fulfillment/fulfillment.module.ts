import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { DeadLetterEntity } from '../database/entities/dead-letter.entity';
import { OrderEntity } from '../database/entities/order.entity';
import { ProcessedEventEntity } from '../database/entities/processed-event.entity';
import { IdempotencyService } from './idempotency.service';
import { OrderCreatedConsumer } from './order-created.consumer';
import { OrderFulfillmentHandler } from './order-fulfillment.handler';

@Module({
  imports: [
    TypeOrmModule.forFeature([
      OrderEntity,
      ProcessedEventEntity,
      DeadLetterEntity,
    ]),
  ],
  providers: [
    IdempotencyService,
    OrderFulfillmentHandler,
    OrderCreatedConsumer,
  ],
  exports: [OrderCreatedConsumer, IdempotencyService, OrderFulfillmentHandler],
})
export class FulfillmentModule {}
