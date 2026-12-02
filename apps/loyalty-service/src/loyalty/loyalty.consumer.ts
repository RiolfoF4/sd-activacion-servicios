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
  type Envelope,
} from '@poc/contracts';
import { KafkaConsumerGuard } from '@poc/kafka-toolkit';
import { LoyaltyService, type AwardLocation } from './loyalty.service';

type ActivationResultPayload =
  ActivationCompletedPayload | ActivationFailedPayload;

/**
 * Consumidor de loyalty.
 *
 * Se suscribe a `activation.events` con su propio grupo (`loyalty-svc`). Es un
 * fan-out: notification y billing también consumen ese topic, pero cada grupo
 * recibe su propia copia de cada mensaje. Por eso loyalty puede leer TODO el
 * historial retenido del topic sin que a los demás les pase nada.
 *
 * No publica nada (no hay productor de negocio) y no consume las DLQ: esas
 * son para inspección manual.
 */
@Controller()
export class LoyaltyConsumer {
  private readonly logger = new Logger(LoyaltyConsumer.name);

  constructor(
    private readonly loyaltyService: LoyaltyService,
    private readonly kafkaGuard: KafkaConsumerGuard,
  ) {}

  @EventPattern(TOPICS.activationEvents)
  async onActivationEvent(
    @Payload() envelope: Envelope<ActivationResultPayload>,
    @Ctx() rawContext: unknown,
  ): Promise<void> {
    // Nest 12 tipa @EventPattern y exige que los parámetros extra del handler
    // sean "unknown"; el contexto real sigue siendo un KafkaContext.
    const context = rawContext as KafkaContext;
    const message = context.getMessage();
    const key = message.key?.toString() ?? 'sin key';

    // Solo una activación COMPLETADA otorga puntos. Una fallida se ignora
    // (como billing ignora ActivationCompleted): no hay efecto que hacer y
    // tampoco queda registrada como procesada.
    if (envelope.eventType !== 'ActivationCompleted') {
      this.logger.log(
        `Evento ignorado: ${envelope.eventType} (una activación fallida no otorga puntos) (activación=${envelope.correlationId}, eventId=${envelope.eventId}, key=${key}, partition=${context.getPartition()}, offset=${message.offset})`,
      );
      return;
    }

    const location: AwardLocation = {
      topic: TOPICS.activationEvents,
      partition: context.getPartition(),
      offset: message.offset,
    };

    this.logger.log(
      `${envelope.eventType} recibido (activación=${envelope.correlationId}, eventId=${envelope.eventId}, key=${key}, partition=${location.partition}, offset=${location.offset})`,
    );

    // El guard reintenta un fallo técnico (1s/2s/4s) y, si persiste, publica
    // el mensaje original en `activation.events.dlq` con los headers
    // `x-dlq-*`. El efecto es re-entrante: si la activación ya tiene premio,
    // el índice único lo descarta sin error.
    await this.kafkaGuard.run(
      {
        topic: TOPICS.activationEvents,
        eventId: envelope.eventId,
        eventType: envelope.eventType,
      },
      context,
      () =>
        this.loyaltyService.award(
          envelope as Envelope<ActivationCompletedPayload>,
          location,
        ),
    );
  }
}
