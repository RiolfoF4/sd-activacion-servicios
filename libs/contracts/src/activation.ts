import type { EventType } from "./event-type";
import type { SimulateFailure } from "./payloads";

// Estados por los que pasa una activación en la saga.
export const ACTIVATION_STATUSES = [
  "PENDING",
  "IN_PROGRESS",
  "ACTIVE",
  "FAILED",
] as const;
export type ActivationStatus = (typeof ACTIVATION_STATUSES)[number];

// Resultado que registra el agregador para cada servicio.
export const ACTIVATION_STEP_STATUSES = ["OK", "FAILED"] as const;
export type ActivationStepStatus = (typeof ACTIVATION_STEP_STATUSES)[number];

export interface ActivationStepSnapshot {
  status: ActivationStepStatus;
  at: string;
}

export interface ActivationHistoryEntrySnapshot {
  eventType: EventType;
  at: string;
}

// Estado completo de una activación. Es el MISMO contrato para el GET y para
// el evento de WebSocket, así la UI nunca tiene que lidiar con dos formas
// distintas del mismo dato.
//
// Vive acá (y no en activation-api) porque también lo consume demo-ui: la
// librería de contratos es la fuente de verdad de lo que cruza por la red.
// Las fechas viajan como strings ISO y el identificador es activationId, no
// el _id de Mongo.
export interface ActivationSnapshot {
  activationId: string;
  customerId: string;
  planId: string;
  status: ActivationStatus;
  simulateFailure: SimulateFailure;
  steps: {
    billing?: ActivationStepSnapshot;
    provisioning?: ActivationStepSnapshot;
  };
  history: ActivationHistoryEntrySnapshot[];
  updatedAt: string;
}
