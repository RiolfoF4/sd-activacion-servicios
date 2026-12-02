import { Controller, Logger } from '@nestjs/common';
import {
  Ctx,
  EventPattern,
  KafkaContext,
  Payload,
} from '@nestjs/microservices';
import {
  TOPICS,
  type ActivationRequestedPayload,
  type Envelope,
} from '@poc/contracts';
import type { ProcessedEventMetadata } from '@poc/kafka-toolkit';
import { KafkaConsumerGuard } from '@poc/kafka-toolkit';
import { ProvisioningService } from './provisioning.service';

@Controller()
export class ProvisioningConsumer {
  private readonly logger = new Logger(ProvisioningConsumer.name);

  constructor(
    private readonly provisioningService: ProvisioningService,
    private readonly kafkaGuard: KafkaConsumerGuard,
  ) {}

  @EventPattern(TOPICS.activationRequested)
  async onActivationRequested(
    @Payload() envelope: Envelope<ActivationRequestedPayload>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    // Nest 12 tipa @EventPattern y exige que los parámetros extra del handler
    // sean "unknown"; el contexto real sigue siendo un KafkaContext.
    const context = rawContext as KafkaContext;
    const message = context.getMessage();
    const key = message.key?.toString() ?? 'sin key';
    const partition = context.getPartition();
    const offset = message.offset;

    this.logger.log(
      `${envelope.eventType} recibido (activación=${envelope.correlationId}, eventId=${envelope.eventId}, key=${key}, partition=${partition}, offset=${offset})`,
    );

    const metadata: ProcessedEventMetadata = {
      eventId: envelope.eventId,
      eventType: envelope.eventType,
      topic: TOPICS.activationRequested,
      correlationId: envelope.correlationId,
      customerId: envelope.customerId,
      partition,
      offset,
    };

    // El guard reintenta un fallo técnico (1s/2s/4s) y, si no alcanza, publica
    // el mensaje original en activation.requested.dlq. La espera simulada de
    // 1-3 s se repite en cada intento: por eso el caso peor ronda los 20 s.
    await this.kafkaGuard.run(
      {
        topic: TOPICS.activationRequested,
        eventId: envelope.eventId,
        eventType: envelope.eventType,
      },
      context,
      () =>
        this.provisioningService.handleActivationRequested(envelope, metadata),
    );
  }
}
