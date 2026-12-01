import type { ActivationSnapshot } from '@poc/contracts';
import { StatusBadge } from './StatusBadge';

interface ActivationListProps {
  activations: ActivationSnapshot[];
  selectedId: string | null;
  onSelect: (activationId: string) => void;
}

export function ActivationList({
  activations,
  selectedId,
  onSelect,
}: ActivationListProps) {
  return (
    <section className="bg-white border border-slate-200 rounded-xl overflow-hidden">
      <div className="px-5 py-4 border-b border-slate-100 flex items-center justify-between">
        <h2 className="text-base font-semibold text-slate-900">
          Activaciones recientes
        </h2>
        <span className="text-xs font-mono tabular-nums text-slate-500">
          {activations.length}
        </span>
      </div>

      {activations.length === 0 ? (
        <p className="px-5 py-8 text-sm text-slate-500">
          Todavía no hay activaciones.
        </p>
      ) : (
        <div className="divide-y divide-slate-100 max-h-[420px] overflow-y-auto">
          {activations.map((activation) => {
            const isSelected = activation.activationId === selectedId;

            return (
              <button
                key={activation.activationId}
                type="button"
                onClick={() => onSelect(activation.activationId)}
                className={`w-full px-5 py-3 flex items-center justify-between gap-3 text-left transition-colors ${
                  isSelected ? 'bg-blue-50/60' : 'hover:bg-slate-50'
                }`}
              >
                <div className="min-w-0">
                  <div className="flex items-center gap-2.5 text-sm">
                    <span className="font-mono font-semibold text-slate-900">
                      {activation.activationId}
                    </span>
                    <span className="font-mono text-slate-500">
                      {activation.customerId}
                    </span>
                  </div>
                  <div className="text-xs font-mono text-slate-500 mt-0.5">
                    {activation.planId}
                  </div>
                </div>
                <StatusBadge status={activation.status} />
              </button>
            );
          })}
        </div>
      )}
    </section>
  );
}
