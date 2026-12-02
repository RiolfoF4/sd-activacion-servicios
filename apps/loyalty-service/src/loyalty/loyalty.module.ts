import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { KafkaToolkitModule } from '@poc/kafka-toolkit';
import { LoyaltyConsumer } from './loyalty.consumer';
import { LoyaltyService } from './loyalty.service';
import { PointAward, PointAwardSchema } from './point-award.schema';

@Module({
  imports: [
    MongooseModule.forFeature([{ name: PointAward.name, schema: PointAwardSchema }]),
    // El toolkit aporta el guard de reintentos + DLQ. Loyalty no usa
    // `processed_events`: su idempotencia es el índice único por activación.
    KafkaToolkitModule,
  ],
  controllers: [LoyaltyConsumer],
  providers: [LoyaltyService],
})
export class LoyaltyModule {}
