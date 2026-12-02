// =============================================================================
// probe-kit.mjs — Utilidades compartidas por los probes de aceptación
// =============================================================================
// Los probes (`smoke`, `ws:probe`, `idempotency:probe`, `dlq:probe`,
// `crm:probe`, `phase3:probe`) repiten siempre las mismas cuatro cosas:
// esperar a que la API responda, crear una activación y seguirla por HTTP,
// publicar y leer mensajes en Kafka, y contar documentos en Mongo.
//
// Este módulo es esa libreta común. Cada probe crea su propia "instancia"
// con `createProbeKit(...)`, que le ata el prefijo de sus mensajes, la API,
// los brokers y el timeout: así el código de cada probe queda con lo que
// realmente verifica y no con el andamiaje.
//
// Uso:
//
//   const kit = createProbeKit({
//     prefix: 'phase3-probe',
//     apiUrl: 'http://localhost:3000',
//     kafkaBrokers: ['localhost:9092'],
//     timeoutMs: 180_000,
//   });
//   kit.check(algo, 'mensaje si algo es falso', { detalle });
//   await kit.waitForStatus(activationId, 'ACTIVE');
// =============================================================================

import { randomUUID } from 'node:crypto';
import { writeSync } from 'node:fs';
import { inspect } from 'node:util';
import { Kafka, logLevel } from 'kafkajs';

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Convierte un detalle en algo serializable sin reventar.
 *
 * JSON.stringify revienta con "Converting circular structure to JSON" si el
 * detalle tiene un Error adentro (los Errors tienen referencias circulares
 * entre `error`, `cause` y el stack). Con ese error encima, el probe perdía
 * el mensaje real del fallo y mostraba un stack inútil.
 */
export function safeDetails(value, ancestors = new Set()) {
  if (value === undefined || value === null) return value;

  if (value instanceof Error) {
    return {
      name: value.name,
      message: value.message,
      stack: value.stack,
    };
  }

  if (typeof value !== 'object') return value;

  // Solo son circulares los ancestros de la rama actual: un objeto repetido
  // en dos ramas NO es un ciclo.
  if (ancestors.has(value)) return '[circular]';
  ancestors.add(value);

  let plain;
  if (Array.isArray(value)) {
    plain = value.map((item) => safeDetails(item, ancestors));
  } else if (value instanceof Map) {
    plain = Object.fromEntries(
      [...value.entries()].map(([key, item]) => [
        String(key),
        safeDetails(item, ancestors),
      ]),
    );
  } else if (value instanceof Set) {
    plain = [...value].map((item) => safeDetails(item, ancestors));
  } else {
    plain = {};
    for (const key of Object.keys(value)) {
      try {
        plain[key] = safeDetails(value[key], ancestors);
      } catch (error) {
        plain[key] = `[no se pudo leer: ${error.message}]`;
      }
    }
  }

  ancestors.delete(value);
  return plain;
}

/**
 * Formatea un detalle para imprimirlo: JSON si se puede, `inspect` si no.
 */
export function formatDetails(value) {
  const plain = safeDetails(value);
  try {
    return JSON.stringify(plain, null, 2);
  } catch {
    return inspect(plain, { depth: 4 });
  }
}

/**
 * Crea la libreta de un probe.
 *
 * @param {object} options
 * @param {string} options.prefix          Prefijo de los mensajes ("phase3-probe").
 * @param {string} options.apiUrl           Base de la API REST.
 * @param {string[]} options.kafkaBrokers   Brokers de Kafka.
 * @param {number} options.timeoutMs        Timeout por defecto de las esperas.
 * @param {number} [options.pollMs]         Intervalo entre intentos de una espera.
 */
export function createProbeKit({
  prefix,
  apiUrl,
  kafkaBrokers,
  timeoutMs,
  pollMs = 300,
}) {
  /**
   * Termina el probe con un mensaje claro. El mensaje se escribe con
   * writeSync porque console.error puede quedar en el buffer cuando stderr es
   * un pipe y el proceso termina enseguida: el mensaje del error es justo lo
   * que no puede perderse.
   */
  const fail = (message, details) => {
    const lines = [`\n[${prefix}] ERROR: ${message}`];

    if (details !== undefined) {
      lines.push(formatDetails(details));
    }

    const text = lines.join('\n') + '\n';
    try {
      writeSync(process.stderr.fd, text);
    } catch {
      console.error(text);
    }

    process.exit(1);
  };

  const check = (condition, message, details) => {
    if (!condition) fail(message, details);
  };

  /**
   * Espera a que el predicado devuelva algo truthy. Devuelve ese valor.
   */
  const waitUntil = async (predicate, timeout, label) => {
    const started = Date.now();
    while (Date.now() - started < timeout) {
      const value = await predicate();
      if (value) return value;
      await sleep(pollMs);
    }
    fail(`timeout esperando ${label}`);
  };

  /**
   * Igual que waitUntil, pero el error lleva el diagnóstico de `describe`:
   * sirve para esperas cuyo resultado depende de un estado que hay que
   * explicar (por ejemplo, qué particiones quedaron atrás).
   */
  const waitUntilOrFail = async (
    predicate,
    timeout,
    label,
    describe,
    poll = pollMs,
  ) => {
    const started = Date.now();
    while (Date.now() - started < timeout) {
      const value = await predicate();
      if (value) return value;
      await sleep(poll);
    }

    fail(
      `timeout esperando ${label}`,
      describe === undefined ? undefined : await describe(),
    );
  };

  // ---------------------------------------------------------------------------
  // Kafka
  // ---------------------------------------------------------------------------

  const kafka = new Kafka({
    clientId: prefix,
    brokers: kafkaBrokers,
    logLevel: logLevel.NOTHING,
  });
  const admin = kafka.admin();
  const producer = kafka.producer();

  /**
   * Lee el topic desde el principio hasta el high watermark capturado al inicio
   * y devuelve los mensajes que cumplen el predicado. La lectura es acotada: si
   * algo se publica durante el escaneo, queda para el próximo escaneo.
   *
   * Cada mensaje trae los headers de la DLQ ya interpretados (`headers`).
   */
  const scanTopic = async (topic, predicate = () => true) => {
    const offsets = await admin.fetchTopicOffsets(topic);
    const pending = new Map(offsets.map((o) => [o.partition, Number(o.high)]));
    const matches = [];

    if ([...pending.values()].every((n) => n === 0)) return matches;

    const consumer = kafka.consumer({
      groupId: `${prefix}-scan-${randomUUID()}`,
    });

    await consumer.connect();
    try {
      await consumer.subscribe({ topic, fromBeginning: true });

      consumer
        .run({
          eachMessage: async ({ partition, message }) => {
            pending.set(partition, (pending.get(partition) ?? 0) - 1);

            let parsed;
            try {
              parsed = JSON.parse(message.value?.toString() ?? 'null');
            } catch {
              parsed = null;
            }

            const header = (name) => {
              const value = message.headers?.[name];
              if (value === undefined) return undefined;
              return Buffer.isBuffer(value) ? value.toString() : String(value);
            };

            const candidate = {
              topic,
              partition,
              offset: message.offset,
              key: message.key?.toString(),
              value: message.value?.toString(),
              parsed,
              headers: {
                reason: header('x-dlq-reason'),
                errorName: header('x-dlq-error-name'),
                originTopic: header('x-dlq-origin-topic'),
                originPartition: header('x-dlq-origin-partition'),
                originOffset: header('x-dlq-origin-offset'),
                consumerGroup: header('x-dlq-consumer-group'),
                attempts: header('x-dlq-attempts'),
                eventId: header('x-dlq-event-id'),
                eventType: header('x-dlq-event-type'),
                failedAt: header('x-dlq-failed-at'),
              },
            };

            if (predicate(candidate)) matches.push(candidate);
          },
        })
        .catch(() => {
          // disconnect() rechaza el run(); no es un error del probe.
        });

      await waitUntil(
        () => [...pending.values()].every((n) => n <= 0),
        30_000,
        `leer ${topic} hasta el high watermark`,
      );
    } finally {
      await consumer.disconnect().catch(() => undefined);
    }

    return matches;
  };

  /**
   * Publica un sobre y devuelve dónde cayó (partición y offset).
   */
  const publish = async (topic, key, envelope) => {
    const [metadata] = await producer.send({
      topic,
      messages: [{ key, value: JSON.stringify(envelope) }],
    });

    return {
      partition: metadata.partition,
      offset: Number(metadata.baseOffset),
    };
  };

  /**
   * Re-publica un mensaje TAL COMO ESTÁ (mismo key y mismo value). Es lo que
   * simula una reentrega de Kafka: el sobre vuelve a ser byte a byte el
   * original, con su mismo `eventId`.
   */
  const republishRaw = async (topic, key, rawValue) => {
    const [metadata] = await producer.send({
      topic,
      messages: [{ key, value: rawValue }],
    });

    return {
      partition: metadata.partition,
      offset: Number(metadata.baseOffset),
    };
  };

  /**
   * Espera a que el grupo confirme el offset indicado.
   *
   * OJO: que el offset esté confirmado NO prueba que el handler haya
   * terminado (el consumidor confirma por lotes). Para probar que un mensaje
   * ya fue procesado hay que mirar su efecto observable, no el offset.
   */
  const waitForCommittedOffset = async (groupId, topic, partition, atLeast) => {
    await waitUntil(
      async () => {
        const entries = await admin.fetchOffsets({
          groupId,
          topics: [topic],
        });
        const entry = entries.find((e) => e.topic === topic);
        const committed = entry?.partitions.find(
          (p) => p.partition === partition,
        );
        return committed !== undefined && Number(committed.offset) >= atLeast;
      },
      30_000,
      `offset confirmado de ${groupId} en ${topic}[${partition}] >= ${atLeast}`,
    );
  };

  // ---------------------------------------------------------------------------
  // API
  // ---------------------------------------------------------------------------

  /**
   * Espera a que la API acepte conexiones. Un 404 en cualquier ruta significa
   * que el servidor está vivo (todavía no existe ese recurso).
   */
  const waitForApi = async () => {
    const started = Date.now();
    while (Date.now() - started < timeoutMs) {
      try {
        const response = await fetch(`${apiUrl}/activations/probe-ready`, {
          signal: AbortSignal.timeout(5_000),
        });
        if (response.status === 404) return;
      } catch {
        // La API todavía no acepta conexiones: reintentar.
      }
      await sleep(pollMs);
    }
    fail(`la API no respondió en ${timeoutMs} ms (${apiUrl})`);
  };

  /**
   * Crea una activación por HTTP y devuelve su id.
   */
  const createActivation = async ({
    customerId,
    planId,
    simulateFailure,
  }) => {
    const response = await fetch(`${apiUrl}/activations`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        customerId,
        planId,
        ...(simulateFailure ? { simulateFailure } : {}),
      }),
      signal: AbortSignal.timeout(10_000),
    });

    const created = await response.json().catch(() => undefined);
    check(
      response.status === 202 && created?.activationId,
      `POST /activations devolvió ${response.status}`,
      created,
    );
    return created.activationId;
  };

  /**
   * Snapshot de la activación (mismo contrato que el WebSocket).
   */
  const getActivation = async (activationId) => {
    const response = await fetch(`${apiUrl}/activations/${activationId}`, {
      signal: AbortSignal.timeout(10_000),
    });
    if (!response.ok) return undefined;
    return response.json();
  };

  /**
   * Espera a que la activación llegue al estado pedido.
   */
  const waitForStatus = async (activationId, status, timeout = timeoutMs) => {
    return waitUntil(
      async () => {
        const activation = await getActivation(activationId);
        return activation?.status === status ? activation : undefined;
      },
      timeout,
      `la activación ${activationId} llegue a ${status}`,
    );
  };

  return {
    prefix,
    apiUrl,
    timeoutMs,
    fail,
    check,
    sleep,
    waitUntil,
    waitUntilOrFail,
    kafka,
    admin,
    producer,
    scanTopic,
    publish,
    republishRaw,
    waitForCommittedOffset,
    waitForApi,
    createActivation,
    getActivation,
    waitForStatus,
  };
}

/**
 * Busca un sobre por su `correlationId` y su `eventType`.
 */
export function isEvent(candidate, correlationId, eventType) {
  return (
    candidate.parsed?.correlationId === correlationId &&
    candidate.parsed?.eventType === eventType
  );
}

/**
 * Cuenta los mensajes de un topic que pertenecen a una activación y a un tipo
 * de evento.
 */
export function countEvents(messages, correlationId, eventType) {
  return messages.filter((m) => isEvent(m, correlationId, eventType)).length;
}

/**
 * Busca el primer sobre de una activación y un tipo de evento.
 */
export function findEvent(messages, correlationId, eventType) {
  return messages.find((m) => isEvent(m, correlationId, eventType));
}
