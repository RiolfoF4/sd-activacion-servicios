// =============================================================================
// retry.ts — Reintento con espera creciente para fallos TÉCNICOS
// =============================================================================
// Un fallo técnico es una excepción: Mongo no responde, un cast de Mongoose, un
// SMTP caído, un payload corrupto. NO es un fallo de negocio (simulateFailure):
// ese termina publicando BillingFailed/ProvisioningFailed y nunca se reintenta.
//
// Lógica pura a propósito (sin Nest ni Kafka) para poder testear la secuencia de
// esperas con un `sleep` falso.
// =============================================================================

// 3 reintentos con espera 1 s, 2 s y 4 s = 4 intentos en total (spec §09).
// La ambigüedad con "falla 3 veces" (RNF-04) se resuelve así y queda anotada.
export const DEFAULT_RETRY_DELAYS_MS = [1000, 2000, 4000] as const;

export interface RetryAttemptInfo {
  // Intento que acaba de fallar (1-based).
  attempt: number;
  maxAttempts: number;
  // Espera antes del próximo intento.
  delayMs: number;
  error: unknown;
}

export interface RetryOptions {
  // Esperas entre intentos. La cantidad de intentos es delays.length + 1.
  delaysMs?: readonly number[];
  sleep?: (ms: number) => Promise<void>;
  onRetry?: (info: RetryAttemptInfo) => void;
  // Se llama antes de CADA intento (también el primero): sirve para mandar el
  // heartbeat de Kafka y no perder la membresía del grupo durante el backoff.
  onBeforeAttempt?: (
    attempt: number,
    maxAttempts: number,
  ) => void | Promise<void>;
}

export function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  return String(error);
}

export function errorName(error: unknown): string {
  if (error instanceof Error) return error.name;
  return 'Error';
}

const defaultSleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Ejecuta `operation` y, si lanza, la reintenta respetando `delaysMs`.
 * Devuelve el resultado del primer intento exitoso; si se agotan los intentos,
 * relanza el ÚLTIMO error (el llamador decide: DLQ, no confirmar el offset, etc.).
 */
export async function retryWithBackoff<T>(
  operation: () => Promise<T>,
  options: RetryOptions = {},
): Promise<T> {
  const delays = options.delaysMs ?? DEFAULT_RETRY_DELAYS_MS;
  const sleep = options.sleep ?? defaultSleep;
  const maxAttempts = delays.length + 1;

  for (let attempt = 1; ; attempt++) {
    await options.onBeforeAttempt?.(attempt, maxAttempts);

    try {
      return await operation();
    } catch (error) {
      if (attempt >= maxAttempts) throw error;

      const delayMs = delays[attempt - 1];
      options.onRetry?.({ attempt, maxAttempts, delayMs, error });
      await sleep(delayMs);
    }
  }
}
