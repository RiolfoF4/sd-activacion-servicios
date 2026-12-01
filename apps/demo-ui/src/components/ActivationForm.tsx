import { useState, type FormEvent } from 'react';
import { Play, TriangleExclamationPoint } from 'lucide-react';
import type { SimulateFailure } from '@poc/contracts';
import { AVAILABLE_PLANS, FAILURE_OPTIONS } from '../config';
import type { CreateActivationInput } from '../lib/api';

interface ActivationFormProps {
  onCreate: (input: CreateActivationInput) => void;
  isSubmitting: boolean;
  error: string | null;
}

export function ActivationForm({
  onCreate,
  isSubmitting,
  error,
}: ActivationFormProps) {
  const [customerId, setCustomerId] = useState('C-1234');
  const [planId, setPlanId] = useState<string>(AVAILABLE_PLANS[0]);
  const [simulateFailure, setSimulateFailure] =
    useState<SimulateFailure>('none');

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();

    const trimmedCustomerId = customerId.trim();
    if (!trimmedCustomerId) return;

    onCreate({
      customerId: trimmedCustomerId.toUpperCase(),
      planId,
      simulateFailure,
    });
  };

  return (
    <section className="bg-white border border-slate-200 rounded-xl p-5">
      <div className="pb-4 border-b border-slate-100">
        <h2 className="text-base font-semibold text-slate-900">
          Contratar plan
        </h2>
      </div>

      <form onSubmit={handleSubmit} className="mt-4 space-y-4">
        <div>
          <label
            htmlFor="customer-input"
            className="block text-xs font-medium text-slate-700 mb-1.5"
          >
            Cliente (customerId)
          </label>
          <input
            id="customer-input"
            type="text"
            value={customerId}
            onChange={(event) => setCustomerId(event.target.value)}
            placeholder="Ej: C-1234"
            className="w-full px-3 py-2 text-sm font-mono bg-white border border-slate-200 rounded-lg text-slate-900 focus:outline-none focus:ring-2 focus:ring-blue-600/20 focus:border-blue-600"
          />
        </div>

        <div>
          <label
            htmlFor="plan-select"
            className="block text-xs font-medium text-slate-700 mb-1.5"
          >
            Plan (planId)
          </label>
          <select
            id="plan-select"
            value={planId}
            onChange={(event) => setPlanId(event.target.value)}
            className="w-full px-3 py-2 text-sm font-mono bg-white border border-slate-200 rounded-lg text-slate-900 focus:outline-none focus:ring-2 focus:ring-blue-600/20 focus:border-blue-600"
          >
            {AVAILABLE_PLANS.map((plan) => (
              <option key={plan} value={plan}>
                {plan}
              </option>
            ))}
          </select>
        </div>

        <div>
          <span className="block text-xs font-medium text-slate-700 mb-1.5">
            Simular fallo
          </span>
          <div
            className="grid grid-cols-3 gap-1 p-1 bg-slate-100 rounded-lg"
            role="group"
            aria-label="Selector de fallo simulado"
          >
            {FAILURE_OPTIONS.map((option) => (
              <button
                key={option.value}
                type="button"
                onClick={() => setSimulateFailure(option.value)}
                aria-pressed={simulateFailure === option.value}
                className={`px-3 py-1.5 text-xs font-medium rounded-md transition-colors whitespace-nowrap ${
                  simulateFailure === option.value
                    ? 'bg-white text-slate-900 shadow-sm'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                {option.label}
              </button>
            ))}
          </div>
        </div>

        <button
          type="submit"
          disabled={isSubmitting || !customerId.trim()}
          className="w-full inline-flex items-center justify-center gap-2 px-4 py-2.5 text-sm font-medium text-white bg-blue-600 hover:bg-blue-700 disabled:bg-blue-400 rounded-lg transition-colors whitespace-nowrap"
        >
          <Play className="w-4 h-4" />
          {isSubmitting ? 'Enviando…' : 'Solicitar activación'}
        </button>

        {error && (
          <p className="flex items-start gap-2 text-xs text-red-600">
            <TriangleExclamationPoint className="w-4 h-4 shrink-0 mt-0.5" />
            {error}
          </p>
        )}
      </form>
    </section>
  );
}
