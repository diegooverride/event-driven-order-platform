import { Controller, Get } from '@nestjs/common';
import { KafkaService } from '../messaging/kafka.service';

@Controller('health')
export class HealthController {
  constructor(private readonly kafka: KafkaService) {}

  @Get()
  check() {
    return {
      status: 'ok',
      kafka: this.kafka.isReady() ? 'up' : 'down',
    };
  }
}
