import { CircleCheck, CircleX, Clock } from 'lucide-react';
import type { ActivationStatus } from '@poc/contracts';

const STATUS_CONFIG: Record<
  ActivationStatus,
  { label: string; className: string; Icon: typeof Clock }
> = {
  ACTIVE: {
    label: 'ACTIVE',
    className: 'text-emerald-700',
    Icon: CircleCheck,
  },
  FAILED: {
    label: 'FAILED',
    className: 'text-red-600',
    Icon: CircleX,
  },
  IN_PROGRESS: {
    label: 'IN_PROGRESS',
    className: 'text-amber-600',
    Icon: Clock,
  },
  PENDING: {
    label: 'PENDING',
    className: 'text-slate-600',
    Icon: Clock,
  },
};

export function StatusBadge({ status }: { status: ActivationStatus }) {
  const { label, className, Icon } = STATUS_CONFIG[status];

  return (
    <span
      className={`inline-flex items-center gap-1.5 text-xs font-mono font-semibold ${className}`}
    >
      <Icon className="w-3.5 h-3.5" />
      {label}
    </span>
  );
}
