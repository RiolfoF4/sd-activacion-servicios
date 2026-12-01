import { useCallback, useEffect, useRef, useState } from 'react';
import {
  ExternalLink,
  RotateCcw,
  TriangleExclamationPoint,
} from 'lucide-react';
import type { ActivationSnapshot } from '@poc/contracts';
import { ActivationDetail } from './components/ActivationDetail';
import { ActivationForm } from './components/ActivationForm';
import { ActivationList } from './components/ActivationList';
import { KAFKA_UI_URL, MAILPIT_URL } from './config';
import { useActivationSocket } from './hooks/useActivationSocket';
import {
  createActivation,
  getActivation,
  type CreateActivationInput,
} from './lib/api';
import { loadTrackedIds, saveTrackedIds } from './lib/storage';

// Tope de la lista local: la demo no necesita más y evita que localStorage
// crezca sin límite entre sesiones.
const MAX_TRACKED = 30;

export default function App() {
  const [trackedIds, setTrackedIds] = useState<string[]>(() =>
    loadTrackedIds(),
  );
  const [activations, setActivations] = useState<
    Record<string, ActivationSnapshot>
  >({});
  const [selectedId, setSelectedId] = useState<string | null>(null);
  // null = todavía no sabemos si el socket conecta (evita el aviso al cargar).
  const [connected, setConnected] = useState<boolean | null>(null);
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [formError, setFormError] = useState<string | null>(null);
  const [connectionError, setConnectionError] = useState<string | null>(null);

  // El handler del socket necesita los ids actuales sin re-suscribirse.
  const trackedIdsRef = useRef<string[]>(trackedIds);
  useEffect(() => {
    trackedIdsRef.current = trackedIds;
  }, [trackedIds]);

  useEffect(() => {
    saveTrackedIds(trackedIds);
  }, [trackedIds]);

  const upsertSnapshot = useCallback((snapshot: ActivationSnapshot) => {
    setActivations((prev) => {
      const current = prev[snapshot.activationId];

      // Un snapshot viejo que llega tarde no debe pisar uno más nuevo.
      if (
        current &&
        Date.parse(snapshot.updatedAt) < Date.parse(current.updatedAt)
      ) {
        return prev;
      }

      return { ...prev, [snapshot.activationId]: snapshot };
    });
  }, []);

  const removeTracked = useCallback((idsToRemove: string[]) => {
    const removeSet = new Set(idsToRemove);

    setTrackedIds((prev) => prev.filter((id) => !removeSet.has(id)));
    setActivations((prev) => {
      const next = { ...prev };
      for (const id of idsToRemove) delete next[id];
      return next;
    });
    setSelectedId((current) => {
      if (!current || !removeSet.has(current)) return current;
      return trackedIdsRef.current.find((id) => !removeSet.has(id)) ?? null;
    });
  }, []);

  // El GET es la fuente de verdad: se usa al montar, al crear y al
  // reconectar, porque el WebSocket no replaya lo que pasó sin cliente.
  const refresh = useCallback(
    async (ids: string[]) => {
      if (ids.length === 0) return;

      const results = await Promise.allSettled(ids.map((id) => getActivation(id)));
      const missing: string[] = [];
      const errors: string[] = [];

      results.forEach((result, index) => {
        const id = ids[index];

        if (result.status === 'rejected') {
          errors.push(`No se pudo actualizar ${id}: ${String(result.reason)}`);
          return;
        }

        if (result.value === null) {
          missing.push(id);
          return;
        }

        upsertSnapshot(result.value);
      });

      if (missing.length > 0) removeTracked(missing);
      setConnectionError(errors[0] ?? null);
    },
    [removeTracked, upsertSnapshot],
  );

  useEffect(() => {
    const ids = loadTrackedIds();
    if (ids.length === 0) return;

    setTrackedIds(ids);
    setSelectedId(ids[0]);
    void refresh(ids);
  }, [refresh]);

  const handleCreate = useCallback(
    async (input: CreateActivationInput) => {
      setIsSubmitting(true);
      setFormError(null);

      try {
        const { activationId } = await createActivation(input);

        setTrackedIds((prev) =>
          [activationId, ...prev.filter((id) => id !== activationId)].slice(
            0,
            MAX_TRACKED,
          ),
        );
        setSelectedId(activationId);

        // El snapshot PENDING puede haber llegado antes que esta respuesta;
        // el GET confirma el estado y cubre cualquier carrera.
        const snapshot = await getActivation(activationId);
        if (snapshot) upsertSnapshot(snapshot);
      } catch (cause) {
        setFormError(
          cause instanceof Error ? cause.message : String(cause),
        );
      } finally {
        setIsSubmitting(false);
      }
    },
    [upsertSnapshot],
  );

  const handleClear = useCallback(() => {
    setTrackedIds([]);
    setActivations({});
    setSelectedId(null);
    setFormError(null);
    setConnectionError(null);
  }, []);

  const handleReconnect = useCallback(() => {
    void refresh(trackedIdsRef.current);
  }, [refresh]);

  useActivationSocket({
    onSnapshot: upsertSnapshot,
    onConnectionChange: setConnected,
    onReconnect: handleReconnect,
  });

  const list = trackedIds.flatMap((id) => {
    const activation = activations[id];
    return activation ? [activation] : [];
  });

  const selected = selectedId ? activations[selectedId] : undefined;

  return (
    <div className="min-h-screen bg-slate-50 text-slate-900 flex flex-col">
      <header className="bg-white border-b border-slate-200 px-6 py-4">
        <div className="max-w-[1320px] mx-auto flex flex-wrap items-center justify-between gap-4">
          <span className="font-display text-lg font-bold tracking-tight text-slate-900 whitespace-nowrap shrink-0">
            Activación de Servicios
          </span>

          <div className="flex flex-wrap items-center gap-2">
            <a
              href={KAFKA_UI_URL}
              target="_blank"
              rel="noreferrer"
              className="inline-flex items-center gap-1.5 px-3 py-2 text-xs font-medium text-slate-700 bg-slate-100 hover:bg-slate-200 rounded-lg transition-colors whitespace-nowrap"
            >
              Kafka UI
              <ExternalLink className="w-3.5 h-3.5" />
            </a>

            <a
              href={MAILPIT_URL}
              target="_blank"
              rel="noreferrer"
              className="inline-flex items-center gap-1.5 px-3 py-2 text-xs font-medium text-slate-700 bg-slate-100 hover:bg-slate-200 rounded-lg transition-colors whitespace-nowrap"
            >
              Mailpit
              <ExternalLink className="w-3.5 h-3.5" />
            </a>

            <button
              type="button"
              onClick={handleClear}
              disabled={trackedIds.length === 0}
              className="inline-flex items-center gap-2 px-4 py-2 text-xs font-medium text-slate-700 bg-slate-100 hover:bg-slate-200 disabled:opacity-50 disabled:hover:bg-slate-100 rounded-lg transition-colors whitespace-nowrap"
            >
              <RotateCcw className="w-3.5 h-3.5" />
              Limpiar lista
            </button>
          </div>
        </div>
      </header>

      <main className="flex-1 w-full max-w-[1320px] mx-auto p-6">
        {connected === false && (
          <div className="mb-4 flex items-start gap-2 rounded-lg border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-800">
            <TriangleExclamationPoint className="w-4 h-4 shrink-0 mt-0.5" />
            Sin conexión con la API. Reconectando…
          </div>
        )}

        {connectionError && (
          <div className="mb-4 flex items-start gap-2 rounded-lg border border-red-200 bg-red-50 px-4 py-3 text-sm text-red-700">
            <TriangleExclamationPoint className="w-4 h-4 shrink-0 mt-0.5" />
            {connectionError}
          </div>
        )}

        <div className="grid grid-cols-1 xl:grid-cols-12 gap-6 items-start">
          <div className="xl:col-span-5 space-y-6">
            <ActivationForm
              onCreate={handleCreate}
              isSubmitting={isSubmitting}
              error={formError}
            />
            <ActivationList
              activations={list}
              selectedId={selectedId}
              onSelect={setSelectedId}
            />
          </div>

          <div className="xl:col-span-7">
            {selected ? (
              <ActivationDetail activation={selected} />
            ) : selectedId ? (
              <div className="bg-white border border-slate-200 rounded-xl p-10 text-center">
                <p className="text-sm text-slate-600">Cargando activación…</p>
              </div>
            ) : (
              <div className="bg-white border border-slate-200 rounded-xl p-10 text-center">
                <p className="text-sm text-slate-600">
                  Seleccioná o creá una activación.
                </p>
              </div>
            )}
          </div>
        </div>
      </main>
    </div>
  );
}
