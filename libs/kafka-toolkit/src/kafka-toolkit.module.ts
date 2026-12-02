import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { DlqPublisherService } from './dlq-publisher.service';
import { KafkaConsumerGuard } from './kafka-consumer-guard.service';
import { ProcessedEvent, ProcessedEventSchema } from './processed-event.schema';
import { ProcessedEventsService } from './processed-events.service';

/**
 * Piezas comunes de los consumidores Kafka: idempotencia por `eventId` y
 * reintentos con backoff + DLQ.
 *
 * Requiere que la app anfitriona tenga Mongo conectado (MongooseModule) y
 * ConfigModule global con `KAFKA_GROUP_ID`, `KAFKA_CLIENT_ID` y
 * `KAFKA_BROKERS`.
 */
@Module({
  imports: [
    MongooseModule.forFeature([
      { name: ProcessedEvent.name, schema: ProcessedEventSchema },
    ]),
  ],
  providers: [ProcessedEventsService, DlqPublisherService, KafkaConsumerGuard],
  exports: [ProcessedEventsService, DlqPublisherService, KafkaConsumerGuard],
})
export class KafkaToolkitModule {}
