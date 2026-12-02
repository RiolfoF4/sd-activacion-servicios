import { Inject, Injectable, Logger } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { ClientKafka } from '@nestjs/microservices';
import type { Model } from 'mongoose';
import {
  TOPICS,
  createEnvelope,
  type ActivationFailedPayload,
  type ActivationRequestedPayload,
  type BillingAccountCancelledPayload,
  type BillingAccountCreatedPayload,
  type BillingFailedPayload,
  type Envelope,
} from '@poc/contracts';
import {
  ProcessedEventsService,
  type ProcessedEventMetadata,
} from '@poc/kafka-toolkit';
import { BILLING_KAFKA_CLIENT } from '../kafka/kafka-producer.module';
import { BillingAccount } from './billing.schema';

type BillingEventType =
  'BillingAccountCreated' | 'BillingFailed' | 'BillingAccountCancelled';

type BillingEventPayload =
  | BillingAccountCreatedPayload
  | BillingFailedPayload
  | BillingAccountCancelledPayload;

// Lo que el efecto de negocio decide publicar. null = nada para publicar
// (evento repetido o sin cuenta que cancelar). La publicación ocurre recién
// después del commit de la transacción.
interface BillingPublication {
  eventType: BillingEventType;
  correlationId: string;
  customerId: string;
  payload: BillingEventPayload;
}

@Injectable()
export class BillingService {
  private readonly logger = new Logger(BillingService.name);

  constructor(
    @InjectModel(BillingAccount.name)
    private readonly accountModel: Model<BillingAccount>,

    @Inject(BILLING_KAFKA_CLIENT)
    private readonly client: ClientKafka,

    private readonly processedEvents: ProcessedEventsService,
  ) {}

  async handleActivationRequested(
    envelope: Envelope<ActivationRequestedPayload>,
    metadata: ProcessedEventMetadata,
  ): Promise<void> {
    const { correlationId, customerId, payload } = envelope;

    const outcome =
      await this.processedEvents.runOnce<BillingPublication | null>(
        metadata,
        async (session) => {
          if (payload.simulateFailure === 'billing') {
            // Si la activación ya falló, el tombstone existe y un evento tardío
            // no debe republicar el fallo.
            const alreadyCancelled = await this.accountModel
              .exists({
                activationId: correlationId,
                status: 'CANCELLED',
              })
              .session(session);

            if (alreadyCancelled) {
              this.logger.log(
                `Activación ${correlationId} ya cancelada, se ignora el evento tardío`,
              );
              return null;
            }

            this.logger.warn(
              `Fallo simulado de billing para la activación ${correlationId}`,
            );
            return {
              eventType: 'BillingFailed',
              correlationId,
              customerId,
              payload: { reason: 'simulateFailure=billing' },
            };
          }

          const billingAccountId = `bil-${correlationId}`;

          // Idempotencia de negocio:
          // - Si no existe ningún documento, inserta la cuenta CREATED.
          // - Si ya existe (evento repetido o tombstone CANCELLED), no inserta nada.
          // Un duplicate key por una transacción concurrente sobre la misma
          // activación lo reintenta runOnce.
          const result = await this.accountModel.updateOne(
            { activationId: correlationId },
            {
              $setOnInsert: {
                activationId: correlationId,
                billingAccountId,
                customerId,
                planId: payload.planId,
                status: 'CREATED',
              },
            },
            { upsert: true, session },
          );

          if (result.upsertedCount === 0) {
            this.logger.log(
              `Activación ${correlationId} ya tiene cuenta o marcador de cancelación, se ignora el evento repetido`,
            );
            return null;
          }

          this.logger.log(
            `Cuenta ${billingAccountId} creada para la activación ${correlationId}`,
          );

          return {
            eventType: 'BillingAccountCreated',
            correlationId,
            customerId,
            payload: { billingAccountId, planId: payload.planId },
          };
        },
      );

    if (outcome.status === 'duplicate' || outcome.result === null) return;

    this.publish(outcome.result);
  }

  async handleActivationFailed(
    envelope: Envelope<ActivationFailedPayload>,
    metadata: ProcessedEventMetadata,
  ): Promise<void> {
    const { correlationId, customerId, payload } = envelope;

    const outcome =
      await this.processedEvents.runOnce<BillingPublication | null>(
        metadata,
        async (session) => {
          const billingAccountId = `bil-${correlationId}`;
          const cancelledAt = new Date();
          const cancellationReason = `activation failed in ${payload.failedService}: ${payload.reason}`;

          // 1. Asegurar que exista un documento. Si la cuenta todavía no existe,
          //    se crea el tombstone CANCELLED. Si ya existe (CREATED o CANCELLED),
          //    $setOnInsert no lo modifica.
          await this.accountModel.updateOne(
            { activationId: correlationId },
            {
              $setOnInsert: {
                activationId: correlationId,
                billingAccountId,
                customerId,
                planId: payload.planId,
                status: 'CANCELLED',
                cancelledAt,
                cancellationReason,
              },
            },
            { upsert: true, session },
          );

          // 2. Si la cuenta existe y sigue CREATED, cancelarla de forma atómica.
          //    El filtro por estado hace que un ActivationFailed repetido no vuelva
          //    a publicar BillingAccountCancelled.
          const cancelledAccount = await this.accountModel.findOneAndUpdate(
            { activationId: correlationId, status: 'CREATED' },
            {
              $set: {
                status: 'CANCELLED',
                cancelledAt,
                cancellationReason,
              },
            },
            { returnDocument: 'after', session },
          );

          if (!cancelledAccount) {
            this.logger.log(
              `Activación ${correlationId} sin cuenta CREATED para cancelar; marcador de cancelación asegurado`,
            );
            return null;
          }

          this.logger.warn(
            `Cuenta ${cancelledAccount.billingAccountId} cancelada (activación=${correlationId}, motivo=${cancellationReason})`,
          );

          return {
            eventType: 'BillingAccountCancelled',
            correlationId,
            customerId,
            payload: {
              billingAccountId: cancelledAccount.billingAccountId,
              planId: cancelledAccount.planId,
              reason: cancellationReason,
            },
          };
        },
      );

    if (outcome.status === 'duplicate' || outcome.result === null) return;

    this.publish(outcome.result);
  }

  private publish(publication: BillingPublication) {
    const envelope = createEnvelope<BillingEventPayload>({
      eventType: publication.eventType,
      correlationId: publication.correlationId,
      customerId: publication.customerId,
      source: 'billing-svc',
      payload: publication.payload,
    });

    this.client.emit(TOPICS.billingEvents, {
      key: envelope.customerId,
      value: envelope,
    });

    this.logger.log(
      `${envelope.eventType} publicado en ${TOPICS.billingEvents} (activación=${envelope.correlationId}, eventId=${envelope.eventId}, key=${envelope.customerId})`,
    );
  }
}
