// =============================================================================
// dlq.ts — Forma del mensaje que se publica en <topic>.dlq
// =============================================================================
// El mensaje original se publica con la misma key, el mismo value y los mismos
// headers, y se le agregan headers de diagnóstico con el prefijo x-dlq-. Así la
// DLQ es re-publicable a mano: el mensaje sigue siendo el original.
//
// Ojo: `KafkaContext.getMessage()` NO devuelve los bytes crudos. Nest parsea el
// mensaje antes de entregarlo al handler (`KafkaParser`), así que `value` llega
// como objeto JS y `key` como string. Por eso acá se vuelve a serializar el
// value a JSON: el contenido se conserva, pero el formato exacto (espacios,
// orden de claves) puede diferir del que publicó el productor original.
//
// Lógica pura (sin Nest ni Kafka en runtime) para poder testearla.
// =============================================================================
import type { IHeaders } from 'kafkajs';

export const DLQ_HEADERS = {
  reason: 'x-dlq-reason',
  errorName: 'x-dlq-error-name',
  originTopic: 'x-dlq-origin-topic',
  originPartition: 'x-dlq-origin-partition',
  originOffset: 'x-dlq-origin-offset',
  consumerGroup: 'x-dlq-consumer-group',
  attempts: 'x-dlq-attempts',
  eventId: 'x-dlq-event-id',
  eventType: 'x-dlq-event-type',
  failedAt: 'x-dlq-failed-at',
} as const;

// Kafka no limita el header, pero un stack de Mongo puede ser enorme.
export const MAX_DLQ_REASON_LENGTH = 1000;

export interface DlqSourceMessage {
  // unknown a propósito: Nest ya parseó el mensaje (value objeto, key string).
  key?: unknown;
  value?: unknown;
  headers?: IHeaders;
}

export interface DlqMessageInput {
  // Topic de negocio del que salió el mensaje (no la DLQ).
  topic: string;
  partition: number;
  offset: string;
  consumerGroup: string;
  eventId: string;
  eventType: string;
  // Intentos totales que hizo el consumidor (4 = 3 reintentos).
  attempts: number;
  error: unknown;
  message: DlqSourceMessage;
  failedAt?: Date;
}

export interface DlqRecord {
  topic: string;
  messages: Array<{
    key?: Buffer | string | null;
    // KafkaJS no acepta `undefined`: un mensaje sin valor viaja como null.
    value: Buffer | string | null;
    headers: IHeaders;
  }>;
}

// Mismo sufijo que crea docker/create-topics.sh. No se importa `dlq()` de
// @poc/contracts para no sumarle esa dependencia a la librería.
export function dlqTopicFor(topic: string): string {
  return `${topic}.dlq`;
}

function truncate(text: string): string {
  return text.length > MAX_DLQ_REASON_LENGTH
    ? `${text.slice(0, MAX_DLQ_REASON_LENGTH)}…`
    : text;
}

// KafkaJS solo acepta Buffer/string/null en key y value. Nest entrega el value
// ya parseado, así que un objeto se vuelve a serializar con JSON.stringify.
function encodeBody(value: unknown): Buffer | string | null {
  if (value === null || value === undefined) return null;
  if (Buffer.isBuffer(value) || typeof value === 'string') return value;
  return JSON.stringify(value);
}

/**
 * Arma el registro a publicar en la DLQ: conserva key/value/headers originales
 * y agrega los headers que permiten ubicar el mensaje y saber qué grupo falló
 * (varios grupos pueden consumir el mismo topic y compartir la misma DLQ).
 */
export function buildDlqRecord(input: DlqMessageInput): DlqRecord {
  const {
    topic,
    partition,
    offset,
    consumerGroup,
    eventId,
    eventType,
    attempts,
    error,
    message,
  } = input;

  const reason = truncate(
    error instanceof Error ? error.message : String(error),
  );
  const errorName = error instanceof Error ? error.name : 'Error';
  const failedAt = (input.failedAt ?? new Date()).toISOString();

  return {
    topic: dlqTopicFor(topic),
    messages: [
      {
        key: encodeBody(message.key),
        value: encodeBody(message.value),
        headers: {
          // Los headers originales primero: los de diagnóstico no se pisan
          // porque usan un prefijo propio.
          ...message.headers,
          [DLQ_HEADERS.reason]: reason,
          [DLQ_HEADERS.errorName]: errorName,
          [DLQ_HEADERS.originTopic]: topic,
          [DLQ_HEADERS.originPartition]: String(partition),
          [DLQ_HEADERS.originOffset]: offset,
          [DLQ_HEADERS.consumerGroup]: consumerGroup,
          [DLQ_HEADERS.attempts]: String(attempts),
          [DLQ_HEADERS.eventId]: eventId,
          [DLQ_HEADERS.eventType]: eventType,
          [DLQ_HEADERS.failedAt]: failedAt,
        },
      },
    ],
  };
}
