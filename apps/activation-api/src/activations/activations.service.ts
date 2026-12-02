import { randomUUID } from 'crypto';
import { Inject, Injectable, Logger } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import { ClientKafka } from '@nestjs/microservices';
import type { ClientSession, Model } from 'mongoose';
import {
  TOPICS,
  createEnvelope,
  type ActivationCompletedPayload,
  type ActivationFailedPayload,
  type ActivationRequestedPayload,
  type BillingAccountCancelledPayload,
  type BillingAccountCreatedPayload,
  type BillingFailedPayload,
  type Envelope,
  type ProvisioningCompletedPayload,
  type ProvisioningFailedPayload,
} from '@poc/contracts';
import {
  ProcessedEventsService,
  type ProcessedEventMetadata,
} from '@poc/kafka-toolkit';
import { ActivationsPublisher } from './activations.publisher';
import { Activation, ActivationDocument } from './activations.schema';
import { CreateActivationDto } from './dto/create-activation.dto';
import { KAFKA_CLIENT } from './kafka/kafka-producer.module';

type BillingResultPayload =
  | BillingAccountCreatedPayload
  | BillingFailedPayload
  | BillingAccountCancelledPayload;
type ProvisioningResultPayload =
  ProvisioningCompletedPayload | ProvisioningFailedPayload;
type ActivationResultPayload =
  ActivationCompletedPayload | ActivationFailedPayload;

// Resultado de un efecto de la saga: los snapshots persistidos (en orden) y,
// si la saga cerró en este evento, el resultado a publicar en activation.events.
interface ActivationEffect {
  snapshots: ActivationDocument[];
  publication?: ActivationPublication;
}

interface ActivationPublication {
  eventType: 'ActivationCompleted' | 'ActivationFailed';
  correlationId: string;
  customerId: string;
  payload: ActivationResultPayload;
}

@Injectable()
export class ActivationsService {
  private readonly logger = new Logger(ActivationsService.name);

  constructor(
    @InjectModel(Activation.name) private activationModel: Model<Activation>,

    @Inject(KAFKA_CLIENT)
    private readonly client: ClientKafka,

    private readonly publisher: ActivationsPublisher,

    private readonly processedEvents: ProcessedEventsService,
  ) {}

  private newActivationId(): string {
    const len = 6;
    return `act-${randomUUID().replace(/-/g, '').slice(0, len)}`;
  }

  private publish<T>(topic: string, envelope: Envelope<T>): void {
    this.client.emit(topic, {
      key: envelope.customerId,
      value: envelope,
    });

    this.logger.log(
      `${envelope.eventType} publicado en ${topic} (activación=${envelope.correlationId}, eventId=${envelope.eventId}, key=${envelope.customerId})`,
    );
  }

  async create(
    createActivationDto: CreateActivationDto,
  ): Promise<ActivationDocument> {
    const { customerId, planId, simulateFailure } = createActivationDto;
    const activationId = this.newActivationId();

    const requestedEvent = createEnvelope<ActivationRequestedPayload>({
      correlationId: activationId,
      customerId,
      eventType: 'ActivationRequested',
      source: 'activation-api',
      payload: {
        channel: 'web',
        planId,
        simulateFailure: simulateFailure ?? 'none',
      },
    });

    const createdActivation = new this.activationModel({
      _id: activationId,
      customerId,
      planId,
      simulateFailure,
      history: [
        {
          eventType: requestedEvent.eventType,
          at: new Date(requestedEvent.occurredAt),
        },
      ],
    });

    const savedActivation = await createdActivation.save();

    this.logger.log(
      `Activación ${savedActivation._id} creada (cliente=${customerId}, plan=${planId}, fallo=${savedActivation.simulateFailure})`,
    );

    // Primer snapshot: la UI ya puede mostrar la activación en PENDING.
    this.publisher.publishSnapshot(savedActivation);

    this.publish(TOPICS.activationRequested, requestedEvent);

    return savedActivation;
  }

  async handleBillingResult(
    envelope: Envelope<BillingResultPayload>,
    metadata: ProcessedEventMetadata,
  ): Promise<void> {
    if (envelope.eventType === 'BillingFailed') {
      const { reason } = envelope.payload as BillingFailedPayload;
      await this.processResult(metadata, (session) =>
        this.applyStepResult(session, 'billing', envelope, 'FAILED', reason),
      );
      return;
    }

    if (envelope.eventType === 'BillingAccountCreated') {
      await this.processResult(metadata, (session) =>
        this.applyStepResult(session, 'billing', envelope, 'OK'),
      );
      return;
    }

    if (envelope.eventType === 'BillingAccountCancelled') {
      // La compensación no cambia el estado de la activación: solo se
      // registra en el historial para que la timeline muestre la anulación.
      await this.processResult(metadata, (session) =>
        this.applyHistoryOnly(session, envelope),
      );
      return;
    }

    this.logger.warn(
      `Evento de billing ignorado (activación=${envelope.correlationId}, eventType=${envelope.eventType})`,
    );
  }

  async handleProvisioningResult(
    envelope: Envelope<ProvisioningResultPayload>,
    metadata: ProcessedEventMetadata,
  ): Promise<void> {
    if (envelope.eventType === 'ProvisioningFailed') {
      const { reason } = envelope.payload as ProvisioningFailedPayload;
      await this.processResult(metadata, (session) =>
        this.applyStepResult(
          session,
          'provisioning',
          envelope,
          'FAILED',
          reason,
        ),
      );
      return;
    }

    if (envelope.eventType === 'ProvisioningCompleted') {
      await this.processResult(metadata, (session) =>
        this.applyStepResult(session, 'provisioning', envelope, 'OK'),
      );
      return;
    }

    this.logger.warn(
      `Evento de provisioning ignorado (activación=${envelope.correlationId}, eventType=${envelope.eventType})`,
    );
  }

  async findById(id: string): Promise<ActivationDocument | null> {
    return this.activationModel.findById(id).exec();
  }

  // Ejecuta el efecto dentro de runOnce (registro de idempotencia + efecto en
  // una sola transacción) y publica recién después del commit. Un eventId ya
  // procesado se descarta sin tocar el documento, sin emitir snapshot y sin
  // republicar el resultado de la saga.
  private async processResult(
    metadata: ProcessedEventMetadata,
    effect: (session: ClientSession) => Promise<ActivationEffect>,
  ): Promise<void> {
    const outcome = await this.processedEvents.runOnce(metadata, effect);

    if (outcome.status === 'duplicate') return;

    // Los snapshots se emitieron en el orden en que se persistieron. Un crash
    // entre el commit y el publish pierde el aviso: lo resuelve el outbox
    // (Fase 4), no la idempotencia.
    for (const snapshot of outcome.result.snapshots) {
      this.publisher.publishSnapshot(snapshot);
    }

    if (outcome.result.publication) {
      this.publishActivationResult(outcome.result.publication);
    }
  }

  private async applyStepResult(
    session: ClientSession,
    service: 'billing' | 'provisioning',
    envelope: Envelope<unknown>,
    status: 'OK' | 'FAILED',
    failureReason?: string,
  ): Promise<ActivationEffect> {
    const at = new Date();
    const updatedActivation = await this.activationModel.findOneAndUpdate(
      {
        _id: envelope.correlationId,
        status: { $in: ['PENDING', 'IN_PROGRESS'] },
      },
      {
        $set: {
          [`steps.${service}`]: { status, at },
          status: 'IN_PROGRESS',
        },
        $push: {
          history: {
            eventType: envelope.eventType,
            at,
          },
        },
      },
      { returnDocument: 'after', session },
    );

    if (!updatedActivation) {
      return this.applyLateStepResult(session, service, envelope, status, at);
    }

    this.logger.log(
      `Resultado de ${service} registrado: ${status} (activación=${envelope.correlationId}, eventType=${envelope.eventType})`,
    );

    // Snapshot con el paso ya registrado (status IN_PROGRESS).
    const effect: ActivationEffect = { snapshots: [updatedActivation] };

    if (status === 'FAILED') {
      const failure = await this.failActivation(
        session,
        updatedActivation._id,
        service,
        failureReason ?? 'unknown',
      );

      if (failure) {
        effect.snapshots.push(failure.activation);
        effect.publication = failure.publication;
      }

      return effect;
    }

    const completion = await this.completeActivationIfReady(
      session,
      updatedActivation._id,
    );

    if (completion) {
      effect.snapshots.push(completion.activation);
      effect.publication = completion.publication;
    }

    return effect;
  }

  // La saga ya terminó (ACTIVE o FAILED) y el resultado del servicio llegó
  // tarde. Se guarda el paso para que el snapshot cuente qué hizo cada
  // servicio, pero no se toca el status: una saga cerrada no se reabre.
  private async applyLateStepResult(
    session: ClientSession,
    service: 'billing' | 'provisioning',
    envelope: Envelope<unknown>,
    status: 'OK' | 'FAILED',
    at: Date,
  ): Promise<ActivationEffect> {
    const updatedActivation = await this.activationModel.findOneAndUpdate(
      {
        _id: envelope.correlationId,
        status: { $in: ['ACTIVE', 'FAILED'] },
        // No pisar un resultado ya registrado (por ejemplo, una redelivery).
        [`steps.${service}`]: { $exists: false },
      },
      {
        $set: {
          [`steps.${service}`]: { status, at },
        },
        $push: {
          history: {
            eventType: envelope.eventType,
            at,
          },
        },
      },
      { returnDocument: 'after', session },
    );

    if (updatedActivation) {
      this.logger.log(
        `Resultado tardío de ${service} registrado sin cambiar el status: ${status} (activación=${envelope.correlationId}, eventType=${envelope.eventType})`,
      );
      return { snapshots: [updatedActivation] };
    }

    // No hay paso nuevo que guardar: queda solo el historial (o el warning si
    // la activación no existe).
    return this.applyHistoryOnly(session, envelope);
  }

  private async applyHistoryOnly(
    session: ClientSession,
    envelope: Envelope<unknown>,
  ): Promise<ActivationEffect> {
    // findOneAndUpdate (y no updateOne) para poder devolver el documento ya
    // actualizado y emitir el snapshot con el historial nuevo.
    const updatedActivation = await this.activationModel.findOneAndUpdate(
      { _id: envelope.correlationId },
      {
        $push: {
          history: {
            eventType: envelope.eventType,
            at: new Date(),
          },
        },
      },
      { returnDocument: 'after', session },
    );

    if (!updatedActivation) {
      // Decisión del incremento 2: el eventId se marca igual como procesado
      // para no reintentar sin fin un evento de una activación que no existe
      // (el documento se guarda ANTES de publicar ActivationRequested).
      this.logger.warn(
        `Evento ${envelope.eventType} descartado: no existe la activación ${envelope.correlationId}`,
      );
      return { snapshots: [] };
    }

    this.logger.log(
      `Evento ${envelope.eventType} registrado solo en el historial (activación=${envelope.correlationId})`,
    );

    // El status no cambia (por ejemplo, una compensación o un evento tardío),
    // pero el historial sí: hay que avisar igual para que la timeline muestre
    // la anulación.
    return { snapshots: [updatedActivation] };
  }

  private async completeActivationIfReady(
    session: ClientSession,
    activationId: string,
  ): Promise<{
    activation: ActivationDocument;
    publication: ActivationPublication;
  } | null> {
    const at = new Date();
    const completedActivation = await this.activationModel.findOneAndUpdate(
      {
        _id: activationId,
        status: 'IN_PROGRESS',
        'steps.billing.status': 'OK',
        'steps.provisioning.status': 'OK',
      },
      {
        $set: { status: 'ACTIVE' },
        $push: {
          history: {
            eventType: 'ActivationCompleted',
            at,
          },
        },
      },
      { returnDocument: 'after', session },
    );

    if (!completedActivation) return null;

    this.logger.log(
      `Activación ${completedActivation._id} -> ACTIVE (billing y provisioning OK)`,
    );

    return {
      activation: completedActivation,
      publication: {
        eventType: 'ActivationCompleted',
        correlationId: completedActivation._id,
        customerId: completedActivation.customerId,
        payload: { planId: completedActivation.planId },
      },
    };
  }

  private async failActivation(
    session: ClientSession,
    activationId: string,
    failedService: 'billing' | 'provisioning',
    reason: string,
  ): Promise<{
    activation: ActivationDocument;
    publication: ActivationPublication;
  } | null> {
    const at = new Date();
    const failedActivation = await this.activationModel.findOneAndUpdate(
      { _id: activationId, status: 'IN_PROGRESS' },
      {
        $set: { status: 'FAILED' },
        $push: {
          history: {
            eventType: 'ActivationFailed',
            at,
          },
        },
      },
      { returnDocument: 'after', session },
    );

    if (!failedActivation) return null;

    this.logger.warn(
      `Activación ${failedActivation._id} -> FAILED (falló ${failedService}: ${reason})`,
    );

    return {
      activation: failedActivation,
      publication: {
        eventType: 'ActivationFailed',
        correlationId: failedActivation._id,
        customerId: failedActivation.customerId,
        payload: {
          planId: failedActivation.planId,
          failedService,
          reason,
        },
      },
    };
  }

  private publishActivationResult(publication: ActivationPublication): void {
    const envelope = createEnvelope<ActivationResultPayload>({
      correlationId: publication.correlationId,
      customerId: publication.customerId,
      eventType: publication.eventType,
      source: 'activation-api',
      payload: publication.payload,
    });

    this.publish(TOPICS.activationEvents, envelope);
  }
}
