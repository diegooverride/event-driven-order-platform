import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { OutboxMessageEntity } from '../database/entities/outbox-message.entity';
import { OutboxRelay } from './outbox.relay';

@Module({
  imports: [TypeOrmModule.forFeature([OutboxMessageEntity])],
  providers: [OutboxRelay],
  exports: [OutboxRelay],
})
export class OutboxModule {}
