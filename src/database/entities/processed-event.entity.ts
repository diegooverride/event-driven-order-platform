import { Column, CreateDateColumn, Entity, PrimaryColumn } from 'typeorm';

@Entity({ name: 'processed_events' })
export class ProcessedEventEntity {
  /** Stable event id from the outbox / Kafka message. */
  @PrimaryColumn({ type: 'uuid' })
  eventId!: string;

  @PrimaryColumn({ type: 'varchar', length: 120 })
  consumerName!: string;

  @Column({ type: 'varchar', length: 64, nullable: true })
  correlationId!: string | null;

  @CreateDateColumn({ type: 'timestamptz' })
  processedAt!: Date;
}
