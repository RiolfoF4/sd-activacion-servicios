import type { SimulateFailure } from '@poc/contracts';

const trimTrailingSlash = (value: string) => value.replace(/\/$/, '');

// URL de la API REST y del WebSocket (Socket.IO viaja por el mismo puerto).
// Se puede sobreescribir con VITE_API_URL en un .env local o en el build de
// Docker del incremento 5.
export const API_URL = trimTrailingSlash(
  import.meta.env.VITE_API_URL ?? 'http://localhost:3000',
);

// Enlaces de apoyo para la demo. Son los mismos puertos que publica
// docker-compose.yml.
export const MAILPIT_URL = 'http://localhost:8025';
export const KAFKA_UI_URL = 'http://localhost:8080';

// Planes de ejemplo para el formulario. La API acepta cualquier planId; la
// lista es solo una ayuda para la demo.
export const AVAILABLE_PLANS = [
  'FLOW-FULL',
  'FIBRA-500',
  'MOVIL-50G',
  'PACK-CORP',
] as const;

export const FAILURE_OPTIONS = [
  { value: 'none', label: 'Ninguno' },
  { value: 'billing', label: 'Billing' },
  { value: 'provisioning', label: 'Provisioning' },
] as const satisfies ReadonlyArray<{
  value: SimulateFailure;
  label: string;
}>;
