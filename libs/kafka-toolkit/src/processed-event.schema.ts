import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import type { HydratedDocument } from 'mongoose';

// Misma ventana que la retención de los topics de Kafka: un evento más viejo
// que esto ya no puede volver a entregarse, así que su registro no hace falta.
export const PROCESSED_EVENT_TTL_SECONDS = 7 * 24 * 60 * 60;

@Schema({ collection: 'processed_events', versionKey: false })
export class ProcessedEvent {
  // Identifica el mensaje concreto. Es la clave real de idempotencia: una
  // reentrega de Kafka trae el mismo eventId, aunque cambien offset y partición.
  @Prop({ required: true })
  eventId: string;

  @Prop({ required: true })
  eventType: string;

  @Prop({ required: true })
  topic: string;

  // Consumer group que procesó el evento (KAFKA_GROUP_ID).
  @Prop({ required: true })
  consumerGroup: string;

  // Correlación de negocio (id de activación). No es única: varios eventos
  // distintos comparten la misma activación.
  @Prop({ required: true })
  correlationId: string;

  @Prop({ required: true })
  customerId: string;

  // De dónde salió el mensaje: sirve para rastrear una reentrega en los logs.
  @Prop({ required: true })
  partition: number;

  @Prop({ required: true })
  offset: string;

  @Prop({ required: true })
  processedAt: Date;
}

export const ProcessedEventSchema =
  SchemaFactory.createForClass(ProcessedEvent);

// La barrera contra duplicados: el segundo insert del mismo eventId falla.
ProcessedEventSchema.index(
  { eventId: 1 },
  { unique: true, name: 'eventId_unique' },
);

// Limpieza automática pasados 7 días.
ProcessedEventSchema.index(
  { processedAt: 1 },
  { expireAfterSeconds: PROCESSED_EVENT_TTL_SECONDS, name: 'processedAt_ttl' },
);

// Solo para consultas de diagnóstico por activación.
ProcessedEventSchema.index(
  { correlationId: 1 },
  { name: 'correlationId_lookup' },
);

export type ProcessedEventDocument = HydratedDocument<ProcessedEvent>;
