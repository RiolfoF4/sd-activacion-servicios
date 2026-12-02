import { randomInt } from 'node:crypto';
import { Inject, Injectable, Logger } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { ClientKafka } from '@nestjs/microservices';
import type { Model } from 'mongoose';
import {
  TOPICS,
  createEnvelope,
  type ActivationRequestedPayload,
  type Envelope,
  type EventType,
  type ProvisioningCompletedPayload,
  type ProvisioningFailedPayload,
} from '@poc/contracts';
import {
  ProcessedEventsService,
  type ProcessedEventMetadata,
} from '@poc/kafka-toolkit';
import { PROVISIONING_KAFKA_CLIENT } from '../kafka/kafka-producer.module';
import { ProvisioningOrder } from './provisioning.schema';

type ProvisioningEventPayload =
  ProvisioningCompletedPayload | ProvisioningFailedPayload;

// Lo que el efecto de negocio decide publicar. null = nada para publicar
// (evento repetido). La publicación ocurre recién después del commit.
interface ProvisioningPublication {
  eventType: EventType;
  correlationId: string;
  customerId: string;
  payload: ProvisioningEventPayload;
}

const MIN_DELAY_MS = 1000;
const MAX_DELAY_MS = 3000;

@Injectable()
export class ProvisioningService {
  private readonly logger = new Logger(ProvisioningService.name);

  constructor(
    @InjectModel(ProvisioningOrder.name)
    private readonly orderModel: Model<ProvisioningOrder>,

    @Inject(PROVISIONING_KAFKA_CLIENT)
    private readonly client: ClientKafka,

    private readonly processedEvents: ProcessedEventsService,
  ) {}

  async handleActivationRequested(
    envelope: Envelope<ActivationRequestedPayload>,
    metadata: ProcessedEventMetadata,
  ): Promise<void> {
    const { correlationId, customerId, payload } = envelope;

    // Chequeo barato antes de la espera simulada: un duplicado no repite los
    // 1-3 s de trabajo. La barrera real sigue siendo el insert único dentro de
    // la transacción (entre el chequeo y el commit el evento puede procesarse).
    if (await this.processedEvents.hasProcessed(metadata.eventId)) {
      this.logger.log(
        `Evento ${metadata.eventType} descartado: eventId=${metadata.eventId} ya procesado (activación=${correlationId}, topic=${metadata.topic}, partition=${metadata.partition}, offset=${metadata.offset})`,
      );
      return;
    }

    // El aprovisionamiento simula tardar entre 1 y 3 segundos. La espera queda
    // fuera de la transacción: no tiene sentido tenerla abierta tanto tiempo.
    const delayMs = randomInt(MIN_DELAY_MS, MAX_DELAY_MS + 1);
    this.logger.log(
      `Aprovisionando activación ${correlationId} (espera ${delayMs} ms)`,
    );
    await new Promise((resolve) => setTimeout(resolve, delayMs));

    const outcome =
      await this.processedEvents.runOnce<ProvisioningPublication | null>(
        metadata,
        async (session) => {
          if (payload.simulateFailure === 'provisioning') {
            this.logger.warn(
              `Fallo simulado de provisioning para la activación ${correlationId}`,
            );
            return {
              eventType: 'ProvisioningFailed',
              correlationId,
              customerId,
              payload: { reason: 'simulateFailure=provisioning' },
            };
          }

          const provisioningOrderId = `prov-${correlationId}`;

          // Idempotencia de negocio:
          // - Si NO existe la orden para el activationId, la crea.
          // - Si YA existe, no hace nada.
          const result = await this.orderModel.updateOne(
            { activationId: correlationId },
            {
              $setOnInsert: {
                activationId: correlationId,
                provisioningOrderId,
                customerId,
                planId: payload.planId,
                status: 'COMPLETED',
              },
            },
            { upsert: true, session },
          );

          if (result.upsertedCount === 0) {
            this.logger.log(
              `Activación ${correlationId} ya procesada, se ignora el evento repetido`,
            );
            return null;
          }

          this.logger.log(
            `Orden ${provisioningOrderId} aprovisionada para la activación ${correlationId}`,
          );

          return {
            eventType: 'ProvisioningCompleted',
            correlationId,
            customerId,
            payload: { provisioningOrderId, planId: payload.planId },
          };
        },
      );

    if (outcome.status === 'duplicate' || outcome.result === null) return;

    this.publish(outcome.result);
  }

  private publish(publication: ProvisioningPublication) {
    const envelope = createEnvelope<ProvisioningEventPayload>({
      eventType: publication.eventType,
      correlationId: publication.correlationId,
      customerId: publication.customerId,
      source: 'provisioning-svc',
      payload: publication.payload,
    });

    this.client.emit(TOPICS.provisioningEvents, {
      key: envelope.customerId,
      value: envelope,
    });

    this.logger.log(
      `${envelope.eventType} publicado en ${TOPICS.provisioningEvents} (activación=${envelope.correlationId}, eventId=${envelope.eventId}, key=${envelope.customerId})`,
    );
  }
}
