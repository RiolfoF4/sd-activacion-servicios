import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { ProcessedEvent, ProcessedEventSchema } from './processed-event.schema';
import { ProcessedEventsService } from './processed-events.service';

/**
 * Idempotencia de consumidores Kafka.
 *
 * Requiere que la app anfitriona tenga Mongo conectado (MongooseModule) y
 * ConfigModule global con `KAFKA_GROUP_ID`.
 */
@Module({
  imports: [
    MongooseModule.forFeature([
      { name: ProcessedEvent.name, schema: ProcessedEventSchema },
    ]),
  ],
  providers: [ProcessedEventsService],
  exports: [ProcessedEventsService],
})
export class KafkaToolkitModule {}
