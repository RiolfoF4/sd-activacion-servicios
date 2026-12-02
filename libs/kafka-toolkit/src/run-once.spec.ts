import type { ClientSession } from 'mongoose';
import {
  runOnce,
  type ProcessedEventMetadata,
  type RunOnceDeps,
} from './run-once';

const metadata: ProcessedEventMetadata = {
  eventId: 'evt-1',
  eventType: 'ActivationRequested',
  topic: 'activation.requested',
  correlationId: 'act-1',
  customerId: 'cliente-1',
  partition: 0,
  offset: '42',
};

function buildDeps(create: jest.Mock): {
  deps: RunOnceDeps;
  logger: { log: jest.Mock };
} {
  const session = { id: 'sesion-falsa' } as unknown as ClientSession;

  const logger = { log: jest.fn() };

  const deps: RunOnceDeps = {
    model: { create },
    connection: {
      transaction: jest.fn(async (fn: (s: ClientSession) => Promise<unknown>) =>
        fn(session),
      ),
    } as unknown as RunOnceDeps['connection'],
    consumerGroup: 'billing-svc',
    logger,
  };

  return { deps, logger };
}

describe('runOnce', () => {
  it('registra el eventId y ejecuta el efecto una vez', async () => {
    const create = jest.fn().mockResolvedValue([{}]);
    const { deps } = buildDeps(create);
    const effect = jest.fn().mockResolvedValue({ published: true });

    const outcome = await runOnce(deps, metadata, effect);

    expect(outcome).toEqual({
      status: 'processed',
      result: { published: true },
    });
    expect(create).toHaveBeenCalledTimes(1);
    expect(create.mock.calls[0][0][0]).toMatchObject({
      eventId: 'evt-1',
      consumerGroup: 'billing-svc',
      correlationId: 'act-1',
    });
    expect(effect).toHaveBeenCalledTimes(1);
  });

  it('descarta el duplicado sin ejecutar el efecto', async () => {
    const create = jest
      .fn()
      .mockRejectedValue(
        Object.assign(new Error('duplicado'), { code: 11000 }),
      );
    const { deps, logger } = buildDeps(create);
    const effect = jest.fn();

    const outcome = await runOnce(deps, metadata, effect);

    expect(outcome).toEqual({ status: 'duplicate' });
    expect(effect).not.toHaveBeenCalled();
    expect(logger.log).toHaveBeenCalledWith(
      expect.stringContaining('descartado'),
    );
  });

  it('propaga un error técnico en vez de descartar el evento', async () => {
    const create = jest.fn().mockRejectedValue(new Error('mongo caído'));
    const { deps } = buildDeps(create);

    await expect(runOnce(deps, metadata, jest.fn())).rejects.toThrow(
      'mongo caído',
    );
  });

  it('no confunde un duplicate key del efecto con un evento ya procesado', async () => {
    const create = jest.fn().mockResolvedValue([{}]);
    const { deps } = buildDeps(create);
    const effect = jest
      .fn()
      .mockRejectedValue(
        Object.assign(new Error('duplicado'), { code: 11000 }),
      );

    await expect(runOnce(deps, metadata, effect)).rejects.toThrow('duplicado');
  });

  it('reintenta cuando el efecto choca con otra transacción y no descarta el evento', async () => {
    const create = jest.fn().mockResolvedValue([{}]);
    const { deps, logger } = buildDeps(create);
    const effect = jest
      .fn()
      .mockRejectedValueOnce(
        Object.assign(new Error('conflicto'), { code: 11000 }),
      )
      .mockResolvedValue({ published: true });

    const outcome = await runOnce(deps, metadata, effect);

    expect(outcome).toEqual({
      status: 'processed',
      result: { published: true },
    });
    expect(effect).toHaveBeenCalledTimes(2);
    expect(logger.log).toHaveBeenCalledWith(
      expect.stringContaining('Conflicto de escritura'),
    );
  });
});
