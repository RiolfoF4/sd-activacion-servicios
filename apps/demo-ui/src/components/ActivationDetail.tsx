import type { ActivationSnapshot } from '@poc/contracts';
import {
  billingDisplayStatus,
  describeFailure,
  formatTime,
  provisioningDisplayStatus,
  type StepDisplayStatus,
} from '../lib/activation-view';
import { StatusBadge } from './StatusBadge';
import { StepBadge } from './StepBadge';
import { Timeline } from './Timeline';

interface StepCardProps {
  service: string;
  status: StepDisplayStatus;
  at?: string;
}

function StepCard({ service, status, at }: StepCardProps) {
  return (
    <div>
      <div className="text-xs font-medium text-slate-500">{service}</div>
      <div className="mt-1.5 flex items-center justify-between gap-2">
        <StepBadge status={status} />
        {at && (
          <span className="text-xs font-mono text-slate-400">
            {formatTime(at)}
          </span>
        )}
      </div>
    </div>
  );
}

export function ActivationDetail({
  activation,
}: {
  activation: ActivationSnapshot;
}) {
  const billingStatus = billingDisplayStatus(activation);
  const provisioningStatus = provisioningDisplayStatus(activation);

  return (
    <section className="bg-white border border-slate-200 rounded-xl p-6">
      <div className="flex flex-wrap items-start justify-between gap-4 pb-5 border-b border-slate-200">
        <div>
          <h2 className="text-xl font-bold text-slate-900">
            {activation.activationId}
          </h2>
          <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-sm text-slate-600 mt-1">
            <span>
              Cliente:{' '}
              <span className="font-mono font-medium text-slate-900">
                {activation.customerId}
              </span>
            </span>
            <span>
              Plan:{' '}
              <span className="font-mono font-medium text-slate-900">
                {activation.planId}
              </span>
            </span>
            <span>
              Fallo:{' '}
              <span className="font-mono text-slate-800">
                {describeFailure(activation.simulateFailure)}
              </span>
            </span>
          </div>
        </div>
        <div className="pt-1">
          <StatusBadge status={activation.status} />
        </div>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 gap-6 py-5 border-b border-slate-200">
        <StepCard
          service="billing-service"
          status={billingStatus}
          at={activation.steps.billing?.at}
        />
        <StepCard
          service="provisioning-service"
          status={provisioningStatus}
          at={activation.steps.provisioning?.at}
        />
      </div>

      <Timeline history={activation.history} />
    </section>
  );
}
