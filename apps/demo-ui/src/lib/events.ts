import type { EventType, Topic } from '@poc/contracts';

export type TimelineOutcome = 'info' | 'success' | 'warning' | 'error';

export type ServiceName =
  | 'activation-api'
  | 'billing-service'
  | 'provisioning-service';

export interface EventMeta {
  service: ServiceName;
  topic: Topic;
  outcome: TimelineOutcome;
}

// El snapshot solo guarda { eventType, at }: el servicio, el topic y el color
// se derivan acá para la timeline. No se inventan offsets ni payloads que la
// API no expone.
//
// El Record<EventType, ...> es exhaustivo a propósito: si mañana se agrega un
// eventType a @poc/contracts, este archivo deja de compilar hasta que la UI
// sepa cómo mostrarlo.
export const EVENT_META: Record<EventType, EventMeta> = {
  ActivationRequested: {
    service: 'activation-api',
    topic: 'activation.requested',
    outcome: 'info',
  },
  BillingAccountCreated: {
    service: 'billing-service',
    topic: 'billing.events',
    outcome: 'success',
  },
  BillingFailed: {
    service: 'billing-service',
    topic: 'billing.events',
    outcome: 'error',
  },
  BillingAccountCancelled: {
    service: 'billing-service',
    topic: 'billing.events',
    outcome: 'warning',
  },
  ProvisioningCompleted: {
    service: 'provisioning-service',
    topic: 'provisioning.events',
    outcome: 'success',
  },
  ProvisioningFailed: {
    service: 'provisioning-service',
    topic: 'provisioning.events',
    outcome: 'error',
  },
  ActivationCompleted: {
    service: 'activation-api',
    topic: 'activation.events',
    outcome: 'success',
  },
  ActivationFailed: {
    service: 'activation-api',
    topic: 'activation.events',
    outcome: 'error',
  },
};
