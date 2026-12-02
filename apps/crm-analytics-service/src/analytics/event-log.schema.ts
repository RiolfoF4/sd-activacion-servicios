import { Prop, Schema, SchemaFactory } from '@nestjs/mongoose';
import { SchemaTypes, type HydratedDocument } from 'mongoose';
import type { EventType } from '@poc/contracts';

/**
 * Una fila del log de eventos de CRM.
 *
 * Es un log de SOLO LECTURA del dominio: no tiene efectos de negocio ni
 * participa de la saga. Su valor es la trazabilidad: con `correlationId` se
 * reconstruye la historia completa de una activación.
 */
@Schema({ collection: 'event_log', versionKey: false })
export class EventLog {
  // Identifica el mensaje concreto. Es la clave de idempotencia: una
  // reentrega de Kafka trae el mismo eventId (aunque cambien topic,
  // partición u offset).
  @Prop({ required: true })
  eventId: string;

  @Prop({ type: String, required: true })
  eventType: EventType;

  // Versión del contrato del evento (la del sobre).
  @Prop({ required: true })
  version: number;

  // Id de negocio (la activación). Varios eventos distintos comparten el
  // mismo correlationId: es lo que permite reconstruir la traza.
  @Prop({ required: true })
  correlationId: string;

  @Prop({ required: true })
  customerId: string;

  // Servicio que produjo el evento (envelope.source): 'activation-api',
  // 'billing-svc' o 'provisioning-svc'.
  @Prop({ required: true })
  source: string;

  // Reloj del PRODUCTOR: cuándo se creó el evento.
  @Prop({ required: true })
  occurredAt: Date;

  // Reloj del CONSUMIDOR: cuándo lo recibió y guardó crm-analytics.
  @Prop({ required: true })
  receivedAt: Date;

  // Dónde estaba el mensaje en Kafka, para rastrearlo en la UI.
  @Prop({ required: true })
  topic: string;

  @Prop({ required: true })
  partition: number;

  @Prop({ required: true })
  offset: string;

  // El payload original, tal cual venía. Se guarda como Mixed porque cada
  // tipo de evento tiene su propia forma.
  @Prop({ type: SchemaTypes.Mixed })
  payload: unknown;
}

export const EventLogSchema = SchemaFactory.createForClass(EventLog);

// La barrera contra duplicados: el segundo insert del mismo eventId falla.
// Con esto, un replay o una reentrega no agregan filas.
EventLogSchema.index({ eventId: 1 }, { unique: true, name: 'eventId_unique' });

// Consulta de diagnóstico y de traza por activación.
EventLogSchema.index({ correlationId: 1 }, { name: 'correlationId_lookup' });

// La traza se ordena por occurredAt (reloj del productor) y, a empate,
// receivedAt (reloj del consumidor). Este índice cubre ese orden.
EventLogSchema.index(
  { correlationId: 1, occurredAt: 1, receivedAt: 1 },
  { name: 'correlationId_trace' },
);

export type EventLogDocument = HydratedDocument<EventLog>;
