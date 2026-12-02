import { Injectable, Logger, type OnModuleInit } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import type { Model } from 'mongoose';
import type { ActivationCompletedPayload, Envelope } from '@poc/contracts';
import { isDuplicateKey } from '@poc/kafka-toolkit';
import { PointAward } from './point-award.schema';

/**
 * Puntos que otorga cada activación completada. Es un número redondo a
 * propósito: en la demo se lee de un vistazo ("100 puntos por activación").
 */
export const POINTS_PER_ACTIVATION = 100;

/**
 * Dónde estaba el mensaje en Kafka. Se guarda junto al premio para poder
 * rastrearlo en Kafka UI sin depender de los logs.
 */
export interface AwardLocation {
  topic: string;
  partition: number;
  offset: string;
}

/**
 * Otorga los puntos de una activación completada.
 *
 * Idempotencia: el índice único `activationId_unique` ES la barrera. Si la
 * activación ya tiene premio, el insert choca con el índice y se descarta
 * (se loguea y se confirma el offset). No hace falta `processed_events` ni una
 * transacción: acá hay una sola escritura, y un insert de un documento es
 * atómico por sí solo.
 *
 * Re-entrante: el guard de reintentos puede volver a llamar a este método con
 * el mismo evento. Si el premio anterior ya se había hecho, el segundo intento
 * cae en el índice único y se descarta sin error.
 */
@Injectable()
export class LoyaltyService implements OnModuleInit {
  private readonly logger = new Logger(LoyaltyService.name);

  constructor(
    @InjectModel(PointAward.name)
    private readonly awardModel: Model<PointAward>,
  ) {}

  async onModuleInit(): Promise<void> {
    // El índice único tiene que existir antes de consumir el primer evento:
    // si el primero llegara antes, la idempotencia quedaría sin red.
    await this.awardModel.init();
  }

  async award(
    envelope: Envelope<ActivationCompletedPayload>,
    location: AwardLocation,
  ): Promise<void> {
    try {
      await this.awardModel.create({
        customerId: envelope.customerId,
        // correlationId es el id de la activación (la saga lo usa así).
        activationId: envelope.correlationId,
        eventId: envelope.eventId,
        eventType: envelope.eventType,
        planId: envelope.payload.planId,
        points: POINTS_PER_ACTIVATION,
        awardedAt: new Date(),
        topic: location.topic,
        partition: location.partition,
        offset: location.offset,
        payload: envelope.payload,
      });

      this.logger.log(
        `Puntos otorgados: ${POINTS_PER_ACTIVATION} para ${envelope.customerId} (activación=${envelope.correlationId}, eventId=${envelope.eventId}, plan=${envelope.payload.planId}, topic=${location.topic}, partition=${location.partition}, offset=${location.offset})`,
      );
    } catch (error) {
      // Reentrega o replay: la activación ya tiene premio. Se descarta sin
      // error, así el offset se confirma y no se reintenta.
      if (isDuplicateKey(error)) {
        this.logger.warn(
          `Puntos ya otorgados, duplicado descartado: ${envelope.customerId} (activación=${envelope.correlationId}, eventId=${envelope.eventId}, topic=${location.topic}, partition=${location.partition}, offset=${location.offset})`,
        );
        return;
      }

      // Fallo técnico: se propaga para que el guard reintente y, si sigue
      // fallando, mande el mensaje a <topic>.dlq.
      throw error;
    }
  }
}
