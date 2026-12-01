import type { ActivationSnapshot } from '@poc/contracts';
import type { ActivationDocument } from './activations.schema';

// El contrato del snapshot vive en @poc/contracts porque lo consumen la API y
// demo-ui. Se re-exporta para que gateway y publisher no cambien sus imports.
export type {
  ActivationHistoryEntrySnapshot,
  ActivationSnapshot,
  ActivationStepSnapshot,
} from '@poc/contracts';

// Mongoose agrega createdAt/updatedAt por la option timestamps:true, pero no
// los declara en la clase del schema, así que el tipo del documento los
// "esconde" y hay que volver a declararlos para poder leerlos.
type ActivationWithTimestamps = ActivationDocument & {
  createdAt: Date;
  updatedAt: Date;
};

export function toActivationSnapshot(
  activation: ActivationDocument,
): ActivationSnapshot {
  const document = activation as ActivationWithTimestamps;
  const steps: ActivationSnapshot['steps'] = {};

  if (document.steps?.billing) {
    steps.billing = {
      status: document.steps.billing.status,
      at: document.steps.billing.at.toISOString(),
    };
  }

  if (document.steps?.provisioning) {
    steps.provisioning = {
      status: document.steps.provisioning.status,
      at: document.steps.provisioning.at.toISOString(),
    };
  }

  return {
    activationId: document._id,
    customerId: document.customerId,
    planId: document.planId,
    status: document.status,
    simulateFailure: document.simulateFailure,
    steps,
    history: (document.history ?? []).map((entry) => ({
      eventType: entry.eventType,
      at: entry.at.toISOString(),
    })),
    updatedAt: (document.updatedAt ?? new Date()).toISOString(),
  };
}
