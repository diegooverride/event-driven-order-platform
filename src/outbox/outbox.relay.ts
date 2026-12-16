import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import {
  getCorrelationId,
  runWithCorrelationId,
} from '../common/correlation-id';
import {
  OutboxMessageEntity,
  OutboxStatus,
} from '../database/entities/outbox-message.entity';
import { KafkaService } from '../messaging/kafka.service';

/**
 * Polls PENDING outbox rows and publishes them to Kafka.
 * Uses SELECT … FOR UPDATE SKIP LOCKED so multiple relay instances are safe.
 */
@Injectable()
export class OutboxRelay implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(OutboxRelay.name);
  private timer: NodeJS.Timeout | null = null;
  private ticking = false;

  constructor(
    private readonly config: ConfigService,
    private readonly kafka: KafkaService,
    @InjectRepository(OutboxMessageEntity)
    private readonly outbox: Repository<OutboxMessageEntity>,
  ) {}

  onModuleInit(): void {
    if (process.env.OUTBOX_RELAY_DISABLED === 'true') {
      this.logger.warn('Outbox relay disabled');
      return;
    }
    const interval = this.config.getOrThrow<number>('outbox.pollIntervalMs');
    this.timer = setInterval(() => {
      void this.tick();
    }, interval);
    this.logger.log(`Outbox relay started (interval=${interval}ms)`);
  }

  onModuleDestroy(): void {
    if (this.timer) {
      clearInterval(this.timer);
    }
  }

  async tick(): Promise<number> {
    if (this.ticking || !this.kafka.isReady()) {
      return 0;
    }
    this.ticking = true;
    try {
      return await this.publishBatch();
    } finally {
      this.ticking = false;
    }
  }

  private async publishBatch(): Promise<number> {
    const batchSize = this.config.getOrThrow<number>('outbox.batchSize');
    const maxAttempts = this.config.getOrThrow<number>(
      'outbox.maxPublishAttempts',
    );
    const topic = this.config.getOrThrow<string>('kafka.orderCreatedTopic');

    return this.outbox.manager.transaction(async (manager) => {
      const rows = await manager
        .createQueryBuilder(OutboxMessageEntity, 'o')
        .setLock('pessimistic_write')
        .setOnLocked('skip_locked')
        .where('o.status = :status', { status: OutboxStatus.PENDING })
        .orderBy('o.createdAt', 'ASC')
        .take(batchSize)
        .getMany();

      let published = 0;
      for (const row of rows) {
        await runWithCorrelationId(row.correlationId ?? undefined, async () => {
          try {
            const eventId =
              typeof row.payload.eventId === 'string'
                ? row.payload.eventId
                : row.id;
            await this.kafka.publish(
              topic,
              row.aggregateId,
              {
                ...row.payload,
                eventId,
                attempt: 0,
              },
              {
                'x-correlation-id':
                  getCorrelationId() ?? row.correlationId ?? '',
                'x-event-id': eventId,
                'x-event-type': row.eventType,
              },
            );
            row.status = OutboxStatus.PUBLISHED;
            row.publishedAt = new Date();
            row.lastError = null;
            row.publishAttempts += 1;
            await manager.save(row);
            published += 1;
            this.logger.log(
              JSON.stringify({
                msg: 'outbox_published',
                outboxId: row.id,
                aggregateId: row.aggregateId,
                topic,
                correlationId: getCorrelationId(),
              }),
            );
          } catch (err) {
            const message = err instanceof Error ? err.message : String(err);
            row.publishAttempts += 1;
            row.lastError = message;
            if (row.publishAttempts >= maxAttempts) {
              row.status = OutboxStatus.FAILED;
            }
            await manager.save(row);
            this.logger.error(
              JSON.stringify({
                msg: 'outbox_publish_failed',
                outboxId: row.id,
                attempts: row.publishAttempts,
                error: message,
                correlationId: getCorrelationId(),
              }),
            );
          }
        });
      }
      return published;
    });
  }

  /** Test helper: force a single publish cycle. */
  async publishPendingForTest(): Promise<number> {
    return this.tick();
  }
}
