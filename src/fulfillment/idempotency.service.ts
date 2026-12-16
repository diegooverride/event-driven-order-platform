import { Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { InjectRepository } from '@nestjs/typeorm';
import Redis from 'ioredis';
import { Repository } from 'typeorm';
import { ProcessedEventEntity } from '../database/entities/processed-event.entity';

/**
 * Dual-layer idempotency:
 * 1. Redis SET NX — fast path / short TTL cache (best-effort)
 * 2. Postgres processed_events — durable source of truth
 *
 * Redis is optional: if unavailable, Postgres alone still guarantees at-least-once safety.
 */
@Injectable()
export class IdempotencyService {
  private readonly logger = new Logger(IdempotencyService.name);
  private redis: Redis | null = null;
  private readonly ttlSeconds = 60 * 60 * 24;

  constructor(
    private readonly config: ConfigService,
    @InjectRepository(ProcessedEventEntity)
    private readonly processed: Repository<ProcessedEventEntity>,
  ) {
    if (process.env.REDIS_DISABLED !== 'true') {
      try {
        this.redis = new Redis({
          host: this.config.getOrThrow<string>('redis.host'),
          port: this.config.getOrThrow<number>('redis.port'),
          lazyConnect: true,
          maxRetriesPerRequest: 1,
          enableOfflineQueue: false,
        });
        void this.redis.connect().catch((err: unknown) => {
          const message = err instanceof Error ? err.message : String(err);
          this.logger.warn(
            `Redis unavailable; durable idempotency only (${message})`,
          );
          void this.redis?.quit();
          this.redis = null;
        });
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn(`Redis init failed: ${message}`);
        this.redis = null;
      }
    }
  }

  async alreadyProcessed(
    eventId: string,
    consumerName: string,
  ): Promise<boolean> {
    if (this.redis) {
      try {
        const cached = await this.redis.get(this.key(eventId, consumerName));
        if (cached) {
          return true;
        }
      } catch {
        // fall through to Postgres
      }
    }

    const row = await this.processed.findOne({
      where: { eventId, consumerName },
    });
    return row !== null;
  }

  /**
   * Records processing. Returns false if a concurrent insert already claimed the event.
   */
  async markProcessed(
    eventId: string,
    consumerName: string,
    correlationId: string | null,
  ): Promise<boolean> {
    try {
      await this.processed.insert({
        eventId,
        consumerName,
        correlationId,
      });
    } catch {
      // unique violation → already processed
      return false;
    }

    if (this.redis) {
      try {
        await this.redis.set(
          this.key(eventId, consumerName),
          '1',
          'EX',
          this.ttlSeconds,
        );
      } catch {
        // cache miss is fine; Postgres is authoritative
      }
    }
    return true;
  }

  private key(eventId: string, consumerName: string): string {
    return `idempotency:${consumerName}:${eventId}`;
  }
}
