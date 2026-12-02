import { Controller, Logger } from '@nestjs/common';
import {
  Ctx,
  EventPattern,
  KafkaContext,
  Payload,
} from '@nestjs/microservices';
import {
  TOPICS,
  type BillingAccountCancelledPayload,
  type BillingAccountCreatedPayload,
  type BillingFailedPayload,
  type Envelope,
  type ProvisioningCompletedPayload,
  type ProvisioningFailedPayload,
} from '@poc/contracts';
import type { ProcessedEventMetadata } from '@poc/kafka-toolkit';
import { KafkaConsumerGuard } from '@poc/kafka-toolkit';
import { ActivationsService } from './activations.service';

type BillingResultPayload =
  | BillingAccountCreatedPayload
  | BillingFailedPayload
  | BillingAccountCancelledPayload;
type ProvisioningResultPayload =
  ProvisioningCompletedPayload | ProvisioningFailedPayload;

@Controller()
export class ActivationsConsumer {
  private readonly logger = new Logger(ActivationsConsumer.name);

  constructor(
    private readonly activationsService: ActivationsService,
    private readonly kafkaGuard: KafkaConsumerGuard,
  ) {}

  @EventPattern(TOPICS.billingEvents)
  async onBillingResult(
    @Payload() envelope: Envelope<BillingResultPayload>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    const metadata = this.logReceived(
      envelope,
      rawContext,
      TOPICS.billingEvents,
    );

    // Un fallo técnico de la saga se reintenta (1s/2s/4s) y, si persiste, el
    // mensaje original va a billing.events.dlq. La transacción de runOnce
    // aborta, así que el eventId no queda en processed_events.
    await this.kafkaGuard.run(
      {
        topic: TOPICS.billingEvents,
        eventId: envelope.eventId,
        eventType: envelope.eventType,
      },
      rawContext as KafkaContext,
      () => this.activationsService.handleBillingResult(envelope, metadata),
    );
  }

  @EventPattern(TOPICS.provisioningEvents)
  async onProvisioningResult(
    @Payload() envelope: Envelope<ProvisioningResultPayload>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    const metadata = this.logReceived(
      envelope,
      rawContext,
      TOPICS.provisioningEvents,
    );

    await this.kafkaGuard.run(
      {
        topic: TOPICS.provisioningEvents,
        eventId: envelope.eventId,
        eventType: envelope.eventType,
      },
      rawContext as KafkaContext,
      () =>
        this.activationsService.handleProvisioningResult(envelope, metadata),
    );
  }

  // Loguea la recepción y devuelve los metadatos que usa la idempotencia.
  private logReceived(
    envelope: Envelope<unknown>,
    rawContext: unknown,
    topic: string,
  ): ProcessedEventMetadata {
    // Nest 12 tipa @EventPattern y exige que los parámetros extra del handler
    // sean "unknown"; el contexto real sigue siendo un KafkaContext.
    const context = rawContext as KafkaContext;
    const message = context.getMessage();
    const key = message.key?.toString() ?? 'sin key';

    this.logger.log(
      `${envelope.eventType} recibido (activación=${envelope.correlationId}, eventId=${envelope.eventId}, key=${key}, partition=${context.getPartition()}, offset=${message.offset})`,
    );

    return {
      eventId: envelope.eventId,
      eventType: envelope.eventType,
      topic,
      correlationId: envelope.correlationId,
      customerId: envelope.customerId,
      partition: context.getPartition(),
      offset: message.offset,
    };
  }
}
