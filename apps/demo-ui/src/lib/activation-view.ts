import type {
  ActivationSnapshot,
  ActivationStatus,
  ActivationStepStatus,
} from '@poc/contracts';

// Lo que muestra la tarjeta de cada servicio. No es el estado guardado en la
// API: agrega PENDING para los pasos que todavía no llegaron, CANCELLED para
// la compensación y MISSING para un paso que nunca se registró.
export type StepDisplayStatus =
  | ActivationStepStatus
  | 'PENDING'
  | 'CANCELLED'
  | 'MISSING';

export function hasCompensation(snapshot: ActivationSnapshot): boolean {
  return snapshot.history.some(
    (entry) => entry.eventType === 'BillingAccountCancelled',
  );
}

export function billingDisplayStatus(
  snapshot: ActivationSnapshot,
): StepDisplayStatus {
  // El backend deja el paso en OK y registra la anulación solo en el
  // historial. Para que la tarjeta cuente la historia completa, la UI lo
  // muestra como CANCELLED cuando aparece el evento de compensación.
  if (hasCompensation(snapshot)) return 'CANCELLED';
  return stepDisplayStatus(snapshot.steps.billing, snapshot.status);
}

export function provisioningDisplayStatus(
  snapshot: ActivationSnapshot,
): StepDisplayStatus {
  return stepDisplayStatus(snapshot.steps.provisioning, snapshot.status);
}

function stepDisplayStatus(
  step: { status: ActivationStepStatus } | undefined,
  activationStatus: ActivationStatus,
): StepDisplayStatus {
  if (step) return step.status;

  // Si la activación todavía está en curso, el paso simplemente no llegó.
  // Si ya terminó y el paso no existe, la API nunca registró su resultado
  // (por ejemplo, un resultado tardío que solo fue al historial).
  if (activationStatus === 'PENDING' || activationStatus === 'IN_PROGRESS') {
    return 'PENDING';
  }

  return 'MISSING';
}

export function formatTime(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '—';

  return date.toLocaleTimeString('es-AR', { hour12: false });
}

export function describeFailure(simulateFailure: ActivationSnapshot['simulateFailure']): string {
  return simulateFailure === 'none' ? 'ninguno' : simulateFailure;
}
