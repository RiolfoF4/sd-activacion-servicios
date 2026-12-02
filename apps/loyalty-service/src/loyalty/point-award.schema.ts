import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import { SchemaTypes, type HydratedDocument } from 'mongoose';
import type { EventType } from '@poc/contracts';

/**
 * Un premio de puntos: una fila por activación completada.
 *
 * Es el "asiento" del programa de fidelización. No participa de la saga ni
 * modifica el dominio: es un consumidor más que mira `activation.events` y
 * deja constancia de qué activación le costó (en puntos) al cliente.
 *
 * El índice único por `activationId` es la barrera de idempotencia: una
 * activación otorga puntos UNA sola vez, aunque el evento se reentregue o se
 * reprocese el historial completo.
 */
@Schema({ collection: 'points_awards', versionKey: false })
export class PointAward {
  // Cliente que recibe los puntos (clave del mensaje en Kafka).
  @Prop({ required: true })
  customerId: string;

  // Activación que originó el premio. Es la clave de idempotencia.
  @Prop({ required: true })
  activationId: string;

  // Identifica el mensaje concreto que lo otorgó (para auditar).
  @Prop({ required: true })
  eventId: string;

  @Prop({ type: String, required: true })
  eventType: EventType;

  // Plan contratado (viene en el payload de ActivationCompleted).
  @Prop({ required: true })
  planId: string;

  // Puntos otorgados por esta activación.
  @Prop({ required: true })
  points: number;

  // Reloj del consumidor: cuándo se otorgaron los puntos.
  @Prop({ required: true })
  awardedAt: Date;

  // Dónde estaba el mensaje en Kafka, para rastrearlo en la UI.
  @Prop({ required: true })
  topic: string;

  @Prop({ required: true })
  partition: number;

  @Prop({ required: true })
  offset: string;

  // El sobre original del evento, tal cual llegó.
  @Prop({ type: SchemaTypes.Mixed })
  payload: unknown;
}

export const PointAwardSchema = SchemaFactory.createForClass(PointAward);

// La barrera contra duplicados: el segundo insert de la misma activación falla.
// Con esto, una reentrega o un replay no otorgan puntos dos veces.
PointAwardSchema.index({ activationId: 1 }, { unique: true, name: 'activationId_unique' });

// Consulta del total de puntos de un cliente.
PointAwardSchema.index({ customerId: 1 }, { name: 'customerId_lookup' });

export type PointAwardDocument = HydratedDocument<PointAward>;
