import type { ActivationSnapshot, SimulateFailure } from '@poc/contracts';
import { API_URL } from '../config';

export interface CreateActivationInput {
  customerId: string;
  planId: string;
  simulateFailure: SimulateFailure;
}

export interface CreateActivationResponse {
  activationId: string;
  status: 'PENDING';
}

export async function createActivation(
  input: CreateActivationInput,
): Promise<CreateActivationResponse> {
  const response = await fetch(`${API_URL}/activations`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(input),
    signal: AbortSignal.timeout(10_000),
  });

  if (response.status !== 202) {
    const detail = await response.text().catch(() => '');
    throw new Error(
      `POST /activations respondió ${response.status}${detail ? `: ${detail}` : ''}`,
    );
  }

  return (await response.json()) as CreateActivationResponse;
}

// Devuelve null cuando la activación no existe (por ejemplo, un id guardado
// en localStorage de una demo anterior cuyo Mongo ya se reinició).
export async function getActivation(
  activationId: string,
): Promise<ActivationSnapshot | null> {
  const response = await fetch(
    `${API_URL}/activations/${encodeURIComponent(activationId)}`,
    { signal: AbortSignal.timeout(10_000) },
  );

  if (response.status === 404) return null;

  if (!response.ok) {
    throw new Error(
      `GET /activations/${activationId} respondió ${response.status}`,
    );
  }

  return (await response.json()) as ActivationSnapshot;
}
