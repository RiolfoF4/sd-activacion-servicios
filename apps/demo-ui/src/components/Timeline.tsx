import type { ActivationHistoryEntrySnapshot } from '@poc/contracts';
import { formatTime } from '../lib/activation-view';
import { EVENT_META, type TimelineOutcome } from '../lib/events';

const OUTCOME_CLASS: Record<TimelineOutcome, string> = {
  info: 'text-blue-700',
  success: 'text-emerald-700',
  warning: 'text-amber-700',
  error: 'text-red-600',
};

export function Timeline({
  history,
}: {
  history: ActivationHistoryEntrySnapshot[];
}) {
  return (
    <div className="pt-5">
      <div className="flex items-center justify-between mb-4">
        <h3 className="text-base font-semibold text-slate-900">
          Timeline de eventos
        </h3>
        <span className="text-xs font-mono tabular-nums text-slate-500">
          {history.length} eventos
        </span>
      </div>

      {history.length === 0 ? (
        <p className="text-sm text-slate-500">Sin eventos todavía.</p>
      ) : (
        <ol className="space-y-4">
          {history.map((entry, index) => {
            const meta = EVENT_META[entry.eventType];

            return (
              <li
                key={index}
                className="pb-4 border-b border-slate-100 last:border-b-0 last:pb-0"
              >
                <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1">
                  <div className="flex flex-wrap items-center gap-x-3 gap-y-1 min-w-0">
                    <span className="w-5 h-5 rounded-full bg-slate-100 text-slate-600 text-xs font-mono tabular-nums font-semibold flex items-center justify-center shrink-0">
                      {index + 1}
                    </span>
                    <span
                      className={`text-sm font-mono font-semibold ${OUTCOME_CLASS[meta.outcome]}`}
                    >
                      {entry.eventType}
                    </span>
                    <span className="text-xs font-mono text-slate-500">
                      {meta.service}
                    </span>
                    <span className="text-xs font-mono text-slate-400">
                      {meta.topic}
                    </span>
                  </div>

                  <div className="text-xs font-mono tabular-nums text-slate-500 shrink-0">
                    {formatTime(entry.at)}
                  </div>
                </div>
              </li>
            );
          })}
        </ol>
      )}
    </div>
  );
}
