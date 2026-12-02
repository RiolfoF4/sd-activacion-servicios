import { Controller, Logger } from '@nestjs/common';
import {
  Ctx,
  EventPattern,
  KafkaContext,
  Payload,
} from '@nestjs/microservices';
import { TOPICS, type Envelope } from '@poc/contracts';
import { KafkaConsumerGuard } from '@poc/kafka-toolkit';
import { AnalyticsService, type EventLocation } from './analytics.service';

/**
 * Consumidor de CRM/analítica.
 *
 * Se suscribe a los 4 topics de negocio con el mismo grupo (`crm-analytics-svc`).
 * Es un fan-out: cada mensaje se entrega a TODOS los grupos, pero cada grupo
 * decide qué hacer con él. Acá no hay efecto de negocio: solo se registra el
 * evento en `event_log` para poder trazar una activación por `correlationId`.
 *
 * No publica nada (no hay productor de negocio) y no consume las DLQ: esas
 * son para inspección manual.
 */
@Controller()
export class AnalyticsConsumer {
  private readonly logger = new Logger(AnalyticsConsumer.name);

  constructor(
    private readonly analyticsService: AnalyticsService,
    private readonly kafkaGuard: KafkaConsumerGuard,
  ) {}

  @EventPattern(TOPICS.activationRequested)
  async onActivationRequested(
    @Payload() envelope: Envelope<unknown>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    await this.handle(TOPICS.activationRequested, envelope, rawContext);
  }

  @EventPattern(TOPICS.billingEvents)
  async onBillingEvent(
    @Payload() envelope: Envelope<unknown>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    await this.handle(TOPICS.billingEvents, envelope, rawContext);
  }

  @EventPattern(TOPICS.provisioningEvents)
  async onProvisioningEvent(
    @Payload() envelope: Envelope<unknown>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    await this.handle(TOPICS.provisioningEvents, envelope, rawContext);
  }

  @EventPattern(TOPICS.activationEvents)
  async onActivationEvent(
    @Payload() envelope: Envelope<unknown>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    await this.handle(TOPICS.activationEvents, envelope, rawContext);
  }

  /**
   * Camino común de los 4 handlers: arma la ubicación del mensaje y lo
   * registra. El guard reintenta un fallo técnico (1s/2s/4s) y, si persiste,
   * publica el mensaje original en `<topic>.dlq` con los headers `x-dlq-*`.
   * El efecto es re-entrante: si el evento ya estaba en `event_log`, el índice
   * único lo descarta sin error.
   */
  private async handle(
    topic: string,
    envelope: Envelope<unknown>,
    rawContext: unknown,
  ): Promise<void> {
    // Nest 12 tipa @EventPattern y exige que los parámetros extra del handler
    // sean "unknown"; el contexto real sigue siendo un KafkaContext.
    const context = rawContext as KafkaContext;
    const message = context.getMessage();
    const key = message.key?.toString() ?? 'sin key';

    const location: EventLocation = {
      topic,
      partition: context.getPartition(),
      offset: message.offset,
    };

    this.logger.log(
      `${envelope.eventType} recibido (activación=${envelope.correlationId}, eventId=${envelope.eventId}, key=${key}, partition=${location.partition}, offset=${location.offset})`,
    );

    await this.kafkaGuard.run(
      {
        topic,
        eventId: envelope.eventId,
        eventType: envelope.eventType,
      },
      context,
      () => this.analyticsService.record(envelope, location),
    );
  }
}
