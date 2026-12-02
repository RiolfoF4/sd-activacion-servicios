import { Controller, Logger } from '@nestjs/common';
import {
  Ctx,
  EventPattern,
  KafkaContext,
  Payload,
} from '@nestjs/microservices';
import {
  TOPICS,
  type ActivationCompletedPayload,
  type ActivationFailedPayload,
  type ActivationRequestedPayload,
  type Envelope,
} from '@poc/contracts';
import type { ProcessedEventMetadata } from '@poc/kafka-toolkit';
import { KafkaConsumerGuard } from '@poc/kafka-toolkit';
import { BillingService } from './billing.service';

type ActivationResultPayload =
  ActivationCompletedPayload | ActivationFailedPayload;

@Controller()
export class BillingConsumer {
  private readonly logger = new Logger(BillingConsumer.name);

  constructor(
    private readonly billingService: BillingService,
    private readonly kafkaGuard: KafkaConsumerGuard,
  ) {}

  @EventPattern(TOPICS.activationRequested)
  async onActivationRequested(
    @Payload() envelope: Envelope<ActivationRequestedPayload>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    const metadata = this.logReceived(
      envelope,
      rawContext,
      TOPICS.activationRequested,
    );

    // El guard reintenta un fallo técnico (1s/2s/4s) y, si no alcanza, publica
    // el mensaje original en activation.requested.dlq. Un simulateFailure no
    // pasa por acá: termina publicando BillingFailed, sin excepción.
    await this.kafkaGuard.run(
      {
        topic: TOPICS.activationRequested,
        eventId: envelope.eventId,
        eventType: envelope.eventType,
      },
      rawContext as KafkaContext,
      () =>
        this.billingService.handleActivationRequested(envelope, metadata),
    );
  }

  @EventPattern(TOPICS.activationEvents)
  async onActivationResult(
    @Payload() envelope: Envelope<ActivationResultPayload>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    this.logReceived(envelope, rawContext, TOPICS.activationEvents);

    if (envelope.eventType !== 'ActivationFailed') {
      // Los tipos que billing no atiende no se registran como procesados: el
      // registro cubre solo lo que este servicio ejecuta.
      this.logger.log(
        `Evento ${envelope.eventType} ignorado por billing (activación=${envelope.correlationId})`,
      );
      return;
    }

    // El evento es ActivationFailed, así que el payload es el de esa variante.
    const metadata = this.buildMetadata(
      envelope as Envelope<ActivationFailedPayload>,
      rawContext,
      TOPICS.activationEvents,
    );

    await this.kafkaGuard.run(
      {
        topic: TOPICS.activationEvents,
        eventId: envelope.eventId,
        eventType: envelope.eventType,
      },
      rawContext as KafkaContext,
      () =>
        this.billingService.handleActivationFailed(
          envelope as Envelope<ActivationFailedPayload>,
          metadata,
        ),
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

    return this.buildMetadata(envelope, rawContext, topic);
  }

  private buildMetadata(
    envelope: Envelope<unknown>,
    rawContext: unknown,
    topic: string,
  ): ProcessedEventMetadata {
    const context = rawContext as KafkaContext;
    const message = context.getMessage();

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
