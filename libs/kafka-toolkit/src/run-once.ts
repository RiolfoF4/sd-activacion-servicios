import type { ClientSession, Connection, Model } from 'mongoose';
import type { ProcessedEvent } from './processed-event.schema';

export interface ProcessedEventMetadata {
  eventId: string;
  eventType: string;
  topic: string;
  // Id de negocio (la activación). Informativo para diagnóstico.
  correlationId: string;
  customerId: string;
  partition: number;
  offset: string;
}

export type RunOnceOutcome<T> =
  { status: 'processed'; result: T } | { status: 'duplicate' };

/**
 * Lo mínimo que `runOnce` necesita de Mongoose. Se declara así para poder
 * probar la lógica con mocks sin levantar una conexión real.
 */
export interface RunOnceDeps {
  model: Pick<Model<ProcessedEvent>, 'create'>;
  connection: Pick<Connection, 'transaction'>;
  consumerGroup: string;
  logger: { log(message: string): void };
}

// Marca interna: el eventId ya estaba registrado. No confundirla con un
// duplicate key del efecto de negocio, que debe propagarse sin descartar.
export class DuplicateEventError extends Error {
  constructor(eventId: string) {
    super(`eventId ${eventId} ya procesado`);
    this.name = 'DuplicateEventError';
  }
}

// Un duplicate key DENTRO del efecto (no en el insert de idempotencia) significa
// que otra transacción creó el mismo documento de negocio en paralelo, por
// ejemplo ActivationRequested y ActivationFailed para la misma activación.
// Mongo aborta la transacción, así que se reintenta acotadamente: en el reintento
// el documento ajeno ya está confirmado y las guardas por estado no repiten nada.
const MAX_DUPLICATE_KEY_ATTEMPTS = 5;

/**
 * Registra el `eventId` y ejecuta el efecto de negocio en la MISMA transacción:
 * o quedan los dos, o no queda ninguno. Si el eventId ya existía, el insert
 * choca con el índice único y el evento se descarta sin repetir el efecto ni
 * volver a publicar un resultado.
 *
 * No importa Nest aquí a propósito: es lógica pura sobre Mongo, fácil de testear.
 */
export async function runOnce<T>(
  deps: RunOnceDeps,
  metadata: ProcessedEventMetadata,
  effect: (session: ClientSession) => Promise<T>,
): Promise<RunOnceOutcome<T>> {
  const { model, connection, consumerGroup, logger } = deps;

  for (let attempt = 1; ; attempt++) {
    try {
      const result = await connection.transaction(async (session) => {
        try {
          await model.create(
            [
              {
                ...metadata,
                consumerGroup,
                processedAt: new Date(),
              },
            ],
            { session },
          );
        } catch (error) {
          if (isDuplicateKey(error)) {
            throw new DuplicateEventError(metadata.eventId);
          }
          throw error;
        }

        return effect(session);
      });

      return { status: 'processed', result };
    } catch (error) {
      if (error instanceof DuplicateEventError) {
        logger.log(
          `Evento ${metadata.eventType} descartado: eventId=${metadata.eventId} ya procesado (topic=${metadata.topic}, grupo=${consumerGroup}, partition=${metadata.partition}, offset=${metadata.offset})`,
        );
        return { status: 'duplicate' };
      }

      if (isDuplicateKey(error) && attempt < MAX_DUPLICATE_KEY_ATTEMPTS) {
        logger.log(
          `Conflicto de escritura al procesar eventId=${metadata.eventId} (activación=${metadata.correlationId}), reintento ${attempt}/${MAX_DUPLICATE_KEY_ATTEMPTS}`,
        );
        continue;
      }

      // Error técnico o conflictos agotados: la transacción abortó y el evento
      // NO queda marcado como procesado.
      throw error;
    }
  }
}

export function isDuplicateKey(error: unknown): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    'code' in error &&
    (error as { code?: number }).code === 11000
  );
}
