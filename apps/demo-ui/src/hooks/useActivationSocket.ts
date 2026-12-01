import { useEffect, useRef } from 'react';
import { io } from 'socket.io-client';
import type { ActivationSnapshot } from '@poc/contracts';
import { API_URL } from '../config';

const ACTIVATION_UPDATED_EVENT = 'activation.updated';

interface UseActivationSocketOptions {
  onSnapshot: (snapshot: ActivationSnapshot) => void;
  onConnectionChange: (connected: boolean) => void;
  onReconnect: () => void;
}

// Canal de push de la API. El socket solo notifica: no es un log. Al
// reconectar hay que volver a pedir el estado con GET porque los snapshots
// emitidos mientras no había cliente no se replayan.
export function useActivationSocket({
  onSnapshot,
  onConnectionChange,
  onReconnect,
}: UseActivationSocketOptions): void {
  const handlers = useRef({ onSnapshot, onConnectionChange, onReconnect });

  useEffect(() => {
    handlers.current = { onSnapshot, onConnectionChange, onReconnect };
  }, [onSnapshot, onConnectionChange, onReconnect]);

  useEffect(() => {
    const socket = io(API_URL);
    let connectedBefore = false;

    socket.on('connect', () => {
      handlers.current.onConnectionChange(true);

      // El primer connect no es una reconexión: el GET inicial del mount ya
      // cargó el estado.
      if (connectedBefore) handlers.current.onReconnect();
      connectedBefore = true;
    });

    socket.on('disconnect', () => {
      handlers.current.onConnectionChange(false);
    });

    socket.on('connect_error', () => {
      handlers.current.onConnectionChange(false);
    });

    socket.on(ACTIVATION_UPDATED_EVENT, (snapshot: ActivationSnapshot) => {
      handlers.current.onSnapshot(snapshot);
    });

    return () => {
      socket.close();
    };
  }, []);
}
