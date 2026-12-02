import { Injectable, Logger, type OnModuleInit } from '@nestjs/common';
import { InjectModel } from '@nestjs/mongoose';
import type { Model } from 'mongoose';
import type { Envelope } from '@poc/contracts';
import { isDuplicateKey } from '@poc/kafka-toolkit';
import { EventLog } from './event-log.schema';

/**
 * Dónde estaba el mensaje en Kafka. Se guarda junto al evento para poder
 * rastrearlo en Kafka UI sin depender de los logs.
 */
export interface EventLocation {
  topic: string;
  partition: number;
  offset: string;
}

/**
 * Guarda cada evento del dominio en `event_log`, una sola vez.
 *
 * Idempotencia: el índice único `eventId_unique` ES la barrera. Si el evento
 * ya está, el insert choca con el índice y se descarta (se loguea y se
 * confirma el offset). No hace falta `processed_events` ni una transacción:
 * acá hay una sola escritura, y una inserción de un documento es atómica por
 * sí sola.
 *
 * Re-entrante: el guard de reintentos puede volver a llamar a este método con
 * el mismo evento. Si la escritura anterior ya se había hecho, el segundo
 * intento cae en el índice único y se descarta sin error.
 */
@Injectable()
export class AnalyticsService implements OnModuleInit {
  private readonly logger = new Logger(AnalyticsService.name);

  constructor(
    @InjectModel(EventLog.name)
    private readonly eventLogModel: Model<EventLog>,
  ) {}

  async onModuleInit(): Promise<void> {
    // El índice único tiene que existir antes de consumir el primer evento:
    // si el primero llegara antes, la idempotencia quedaría sin red.
    await this.eventLogModel.init();
  }

  async record(
    envelope: Envelope<unknown>,
    location: EventLocation,
  ): Promise<void> {
    try {
      await this.eventLogModel.create({
        eventId: envelope.eventId,
        eventType: envelope.eventType,
        version: envelope.version,
        correlationId: envelope.correlationId,
        customerId: envelope.customerId,
        source: envelope.source,
        // occurredAt viene como texto ISO en el sobre; se guarda como Date
        // para poder ordenar la traza en Mongo.
        occurredAt: new Date(envelope.occurredAt),
        receivedAt: new Date(),
        topic: location.topic,
        partition: location.partition,
        offset: location.offset,
        payload: envelope.payload,
      });

      this.logger.log(
        `Evento registrado: ${envelope.eventType} (activación=${envelope.correlationId}, eventId=${envelope.eventId}, source=${envelope.source}, topic=${location.topic}, partition=${location.partition}, offset=${location.offset})`,
      );
    } catch (error) {
      // Reentrega o replay: el mismo eventId ya está en el log. Se descarta
      // sin error, así el offset se confirma y no se reintenta.
      if (isDuplicateKey(error)) {
        this.logger.warn(
          `Evento duplicado descartado: ${envelope.eventType} (activación=${envelope.correlationId}, eventId=${envelope.eventId}, topic=${location.topic}, partition=${location.partition}, offset=${location.offset})`,
        );
        return;
      }

      // Fallo técnico: se propaga para que el guard reintente y, si sigue
      // fallando, mande el mensaje a <topic>.dlq.
      throw error;
    }
  }
}
