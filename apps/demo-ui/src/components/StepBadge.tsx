import {
  CircleCheck,
  CircleX,
  Clock,
  TriangleExclamationPoint,
} from 'lucide-react';
import type { StepDisplayStatus } from '../lib/activation-view';

const STEP_CONFIG: Record<
  StepDisplayStatus,
  { label: string; className: string; Icon: typeof Clock | null }
> = {
  OK: {
    label: 'OK',
    className: 'text-emerald-700',
    Icon: CircleCheck,
  },
  FAILED: {
    label: 'FAILED',
    className: 'text-red-600',
    Icon: CircleX,
  },
  CANCELLED: {
    label: 'ANULADA',
    className: 'text-amber-700',
    Icon: TriangleExclamationPoint,
  },
  PENDING: {
    label: 'PENDIENTE',
    className: 'text-slate-500',
    Icon: Clock,
  },
  MISSING: {
    label: 'SIN RESULTADO',
    className: 'text-slate-400',
    Icon: null,
  },
};

export function StepBadge({ status }: { status: StepDisplayStatus }) {
  const { label, className, Icon } = STEP_CONFIG[status];

  return (
    <span
      className={`inline-flex items-center gap-1 text-xs font-mono font-semibold ${className}`}
    >
      {Icon && <Icon className="w-3.5 h-3.5" />}
      {label}
    </span>
  );
}
