import { Module } from '@nestjs/common';
import { MongooseModule } from '@nestjs/mongoose';
import { KafkaToolkitModule } from '@poc/kafka-toolkit';
import { KafkaProducerModule } from '../kafka/kafka-producer.module';
import {
  ProvisioningOrder,
  ProvisioningOrderSchema,
} from './provisioning.schema';
import { ProvisioningConsumer } from './provisioning.consumer';
import { ProvisioningService } from './provisioning.service';

@Module({
  imports: [
    MongooseModule.forFeature([
      { name: ProvisioningOrder.name, schema: ProvisioningOrderSchema },
    ]),
    KafkaToolkitModule,
    KafkaProducerModule,
  ],
  controllers: [ProvisioningConsumer],
  providers: [ProvisioningService],
})
export class ProvisioningModule {}
