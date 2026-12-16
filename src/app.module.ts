import { MiddlewareConsumer, Module, NestModule } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { TypeOrmModule } from '@nestjs/typeorm';
import { LoggerModule } from 'nestjs-pino';
import { CorrelationIdMiddleware } from './common/middleware/correlation-id.middleware';
import { getCorrelationId } from './common/correlation-id';
import configuration from './config/configuration';
import { DeadLetterEntity } from './database/entities/dead-letter.entity';
import { OrderEntity } from './database/entities/order.entity';
import { OutboxMessageEntity } from './database/entities/outbox-message.entity';
import { ProcessedEventEntity } from './database/entities/processed-event.entity';
import { FulfillmentModule } from './fulfillment/fulfillment.module';
import { HealthModule } from './health/health.module';
import { MessagingModule } from './messaging/messaging.module';
import { OrdersModule } from './orders/orders.module';
import { OutboxModule } from './outbox/outbox.module';

@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      load: [configuration],
    }),
    LoggerModule.forRoot({
      pinoHttp: {
        level: process.env.LOG_LEVEL ?? 'info',
        transport:
          process.env.NODE_ENV !== 'production'
            ? { target: 'pino-pretty', options: { singleLine: true } }
            : undefined,
        quietReqLogger: true,
        genReqId: (req) =>
          (typeof req.headers['x-correlation-id'] === 'string'
            ? req.headers['x-correlation-id']
            : undefined) ??
          getCorrelationId() ??
          'unknown',
        customProps: () => ({
          correlationId: getCorrelationId(),
        }),
        redact: {
          paths: [
            'req.headers.authorization',
            'req.headers.cookie',
            'DATABASE_PASSWORD',
          ],
          remove: true,
        },
      },
    }),
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService) => ({
        type: 'postgres' as const,
        host: config.getOrThrow<string>('database.host'),
        port: config.getOrThrow<number>('database.port'),
        username: config.getOrThrow<string>('database.username'),
        password: config.getOrThrow<string>('database.password'),
        database: config.getOrThrow<string>('database.name'),
        entities: [
          OrderEntity,
          OutboxMessageEntity,
          ProcessedEventEntity,
          DeadLetterEntity,
        ],
        synchronize: process.env.TYPEORM_SYNC !== 'false',
        logging: process.env.TYPEORM_LOGGING === 'true',
      }),
    }),
    MessagingModule,
    OrdersModule,
    OutboxModule,
    FulfillmentModule,
    HealthModule,
  ],
})
export class AppModule implements NestModule {
  configure(consumer: MiddlewareConsumer): void {
    consumer.apply(CorrelationIdMiddleware).forRoutes('*');
  }
}
