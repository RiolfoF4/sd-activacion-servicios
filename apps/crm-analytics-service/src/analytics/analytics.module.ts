import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { KafkaToolkitModule } from '@poc/kafka-toolkit';
import { AnalyticsConsumer } from './analytics.consumer';
import { AnalyticsService } from './analytics.service';
import { EventLog, EventLogSchema } from './event-log.schema';

@Module({
  imports: [
    MongooseModule.forFeature([{ name: EventLog.name, schema: EventLogSchema }]),
    // El toolkit aporta el guard de reintentos + DLQ. CRM no usa
    // `processed_events`: su idempotencia es el índice único de `event_log`.
    KafkaToolkitModule,
  ],
  controllers: [AnalyticsConsumer],
  providers: [AnalyticsService],
})
export class AnalyticsModule {}
