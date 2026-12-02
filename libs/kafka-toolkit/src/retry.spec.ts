import {
  DEFAULT_RETRY_DELAYS_MS,
  errorMessage,
  retryWithBackoff,
  type RetryAttemptInfo,
} from './retry';

describe('retryWithBackoff', () => {
  it('devuelve el resultado del primer intento sin esperar', async () => {
    const sleep = jest.fn().mockResolvedValue(undefined);
    const operation = jest.fn().mockResolvedValue('ok');

    await expect(retryWithBackoff(operation, { sleep })).resolves.toBe('ok');

    expect(operation).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('reintenta 3 veces con esperas 1s/2s/4s (4 intentos en total)', async () => {
    const sleep = jest.fn().mockResolvedValue(undefined);
    const retries: RetryAttemptInfo[] = [];
    const operation = jest
      .fn()
      .mockRejectedValueOnce(new Error('mongo caído'))
      .mockRejectedValueOnce(new Error('mongo caído'))
      .mockRejectedValueOnce(new Error('mongo caído'))
      .mockResolvedValue('ok');

    await expect(
      retryWithBackoff(operation, {
        sleep,
        onRetry: (info) => retries.push(info),
      }),
    ).resolves.toBe('ok');

    expect(operation).toHaveBeenCalledTimes(4);
    expect(sleep.mock.calls).toEqual([[1000], [2000], [4000]]);
    expect(retries.map((r) => r.delayMs)).toEqual([...DEFAULT_RETRY_DELAYS_MS]);
    expect(retries.map((r) => r.attempt)).toEqual([1, 2, 3]);
    expect(retries[0].maxAttempts).toBe(4);
  });

  it('relanza el último error cuando se agotan los intentos', async () => {
    const sleep = jest.fn().mockResolvedValue(undefined);
    const operation = jest
      .fn()
      .mockRejectedValueOnce(new Error('intento 1'))
      .mockRejectedValueOnce(new Error('intento 2'))
      .mockRejectedValueOnce(new Error('intento 3'))
      .mockRejectedValueOnce(new Error('intento 4'));

    await expect(retryWithBackoff(operation, { sleep })).rejects.toThrow(
      'intento 4',
    );

    expect(operation).toHaveBeenCalledTimes(4);
    expect(sleep.mock.calls).toEqual([[1000], [2000], [4000]]);
  });

  it('llama onBeforeAttempt antes de cada intento (heartbeat de Kafka)', async () => {
    const attempts: number[] = [];
    const operation = jest
      .fn()
      .mockRejectedValueOnce(new Error('falla'))
      .mockResolvedValue('ok');

    await retryWithBackoff(operation, {
      sleep: jest.fn().mockResolvedValue(undefined),
      onBeforeAttempt: (attempt) => {
        attempts.push(attempt);
      },
    });

    expect(attempts).toEqual([1, 2]);
  });

  it('acepta una política de esperas propia', async () => {
    const sleep = jest.fn().mockResolvedValue(undefined);
    const operation = jest
      .fn()
      .mockRejectedValueOnce(new Error('falla'))
      .mockResolvedValue('ok');

    await retryWithBackoff(operation, { delaysMs: [10, 20], sleep });

    expect(sleep.mock.calls).toEqual([[10]]);
  });

  it('errorMessage normaliza errores y valores', () => {
    expect(errorMessage(new Error('boom'))).toBe('boom');
    expect(errorMessage('texto')).toBe('texto');
  });
});
