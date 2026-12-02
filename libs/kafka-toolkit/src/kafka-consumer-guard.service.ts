import { Injectable, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { IHeaders } from 'kafkajs';
import { buildDlqRecord } from './dlq';
import { DlqPublisherService } from './dlq-publisher.service';
import {
  DEFAULT_RETRY_DELAYS_MS,
  errorMessage,
  retryWithBackoff,
} from './retry';

// Esperas para la publicación a la DLQ: si Kafka no acepta el mensaje, se
// reintenta un par de veces antes de rendirse.
const DLQ_PUBLISH_DELAYS_MS = [1000, 2000] as const;

// 3 reintentos + el intento original.
const MAX_ATTEMPTS = DEFAULT_RETRY_DELAYS_MS.length + 1;

/**
 * Lo mínimo que el guard necesita de un `KafkaContext` de Nest. Se declara
 * estructural para no arrastrar `@nestjs/microservices` a la librería.
 */
export interface KafkaEventContext {
  getPartition(): number;
  getMessage(): {
    offset: string;
    key?: Buffer | string | null;
    value?: Buffer | string | null;
    headers?: IHeaders;
  };
  // KafkaJS solo manda heartbeats entre mensajes; durante el backoff hay que
  // mandarlos a mano o el grupo puede expulsar al consumidor.
  getHeartbeat?(): () => Promise<void>;
}

export interface KafkaEventInfo {
  topic: string;
  eventId: string;
  eventType: string;
}

/**
 * Envuelve el handler de un consumidor: reintenta los fallos TÉCNICOS con
 * espera creciente y, si se agotan, publica el mensaje original en
 * `<topic>.dlq` y deja que el handler termine bien.
 *
 * Por qué dentro del handler: Nest resuelve el offset cuando el handler
 * termina. Si se resuelve, kafkajs confirma el offset y sigue con el próximo
 * mensaje (la partición no queda bloqueada). Si se lanza, el offset NO se
 * confirma y kafkajs detiene el consumidor: por eso la DLQ tiene que publicarse
 * ANTES de volver, y si esa publicación falla se lanza para no perder el
 * mensaje.
 */
@Injectable()
export class KafkaConsumerGuard {
  private readonly logger = new Logger(KafkaConsumerGuard.name);
  private readonly consumerGroup: string;

  constructor(
    private readonly dlqPublisher: DlqPublisherService,
    config: ConfigService,
  ) {
    this.consumerGroup = config.get<string>('KAFKA_GROUP_ID') ?? 'unknown';
  }

  async run<T>(
    event: KafkaEventInfo,
    context: KafkaEventContext,
    operation: () => Promise<T>,
  ): Promise<T | undefined> {
    const message = context.getMessage();
    const partition = context.getPartition();
    const location = `topic=${event.topic}, partition=${partition}, offset=${message.offset}, eventId=${event.eventId}, grupo=${this.consumerGroup}`;

    try {
      const result = await retryWithBackoff(operation, {
        onBeforeAttempt: () => this.heartbeat(context),
        onRetry: ({ attempt, maxAttempts, delayMs, error }) => {
          this.logger.warn(
            `Fallo técnico en ${event.eventType}: ${errorMessage(error)} (${location}). Intento ${attempt}/${maxAttempts} falló; reintento en ${delayMs} ms`,
          );
        },
      });

      return result;
    } catch (error) {
      await this.moveToDlq(event, context, error);
      return undefined;
    }
  }

  // Manda el heartbeat del contexto sin romper el reintento si Kafka lo rechaza.
  private async heartbeat(context: KafkaEventContext): Promise<void> {
    const heartbeat = context.getHeartbeat?.();
    if (!heartbeat) return;

    try {
      await heartbeat();
    } catch {
      // Un heartbeat fallido no cambia la decisión: el reintento sigue igual.
    }
  }

  private async moveToDlq(
    event: KafkaEventInfo,
    context: KafkaEventContext,
    error: unknown,
  ): Promise<void> {
    const message = context.getMessage();
    const partition = context.getPartition();
    const record = buildDlqRecord({
      topic: event.topic,
      partition,
      offset: message.offset,
      consumerGroup: this.consumerGroup,
      eventId: event.eventId,
      eventType: event.eventType,
      attempts: MAX_ATTEMPTS,
      error,
      message,
    });

    this.logger.error(
      `${event.eventType} agotó ${MAX_ATTEMPTS} intentos: ${errorMessage(error)} (topic=${event.topic}, partition=${partition}, offset=${message.offset}, eventId=${event.eventId}, grupo=${this.consumerGroup}). Se publica en ${record.topic}`,
    );

    try {
      await retryWithBackoff(() => this.dlqPublisher.publish(record), {
        delaysMs: DLQ_PUBLISH_DELAYS_MS,
        onRetry: ({ attempt, maxAttempts, delayMs, error: publishError }) => {
          this.logger.warn(
            `No se pudo publicar ${event.eventId} en ${record.topic}: ${errorMessage(publishError)}. Intento ${attempt}/${maxAttempts} falló; reintento en ${delayMs} ms`,
          );
        },
      });
    } catch (publishError) {
      // Sin DLQ no hay forma de confirmar el offset sin perder el mensaje: se
      // lanza para que kafkajs NO lo confirme. El consumidor queda detenido
      // hasta reiniciar el servicio; al reiniciar, el mensaje se reentrega.
      this.logger.error(
        `No se pudo publicar ${event.eventId} en ${record.topic}: ${errorMessage(publishError)}. El offset NO se confirma: reiniciar el servicio para reprocesar el mensaje`,
      );
      throw publishError;
    }

    this.logger.error(
      `${event.eventType} enviado a ${record.topic} (eventId=${event.eventId}, topic de origen=${event.topic}, partition=${partition}, offset=${message.offset}, grupo=${this.consumerGroup})`,
    );
  }
}
