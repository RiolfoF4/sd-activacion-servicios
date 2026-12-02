// =============================================================================
// crm-probe.mjs — Verifica el consumidor de CRM/analítica (Fase 3, incremento 4)
// =============================================================================
// Uso:
//   pnpm crm:probe
//   API_URL=http://localhost:3000 pnpm crm:probe
//
// Requiere que el compose esté levantado:
//   docker compose up -d --build
//
// Qué comprueba:
//   1. Camino feliz: una activación termina ACTIVE y en `crm_analytics.event_log`
//      quedan sus 4 eventos, cada uno EXACTAMENTE una vez y con el mismo
//      correlationId.
//   2. Camino fallido: una activación con simulateFailure=provisioning termina
//      FAILED y en event_log quedan sus 5 eventos (incluida la compensación
//      BillingAccountCancelled), cada uno exactamente una vez.
//   3. Traza por correlationId: una consulta ordenada reconstruye la historia
//      de la activación en el orden documentado (occurredAt y, a empate,
//      receivedAt).
//   4. Replay: se resetean los offsets del grupo a `earliest` y se vuelve a
//      levantar el servicio. Se relee TODO el historial y event_log NO crece:
//      el índice único `eventId_unique` descarta cada reentrega.
//   5. No publica nada: los log-end-offset de los 4 topics de negocio no se
//      mueven durante el replay (si CRM publicara, se moverían).
//   6. Reintentos + DLQ: un evento con un payload que no se puede castear va a
//      `billing.events.dlq` con los headers `x-dlq-*` del grupo crm-analytics-svc,
//      NO queda en event_log y la partición sigue (un evento válido posterior
//      con la misma key se registra normal).
//   7. El grupo existe en Kafka y solo está suscrito a los 4 topics de
//      negocio (no a las DLQ), con lag 0 al terminar.
//
// El replay detiene y vuelve a levantar el servicio de CRM
// (`docker compose stop/start crm-analytics-service`), así que el probe tiene
// que correr desde la raíz del repo.
//
// Los topics están duplicados en libs/contracts/src/topics.ts y en
// docker/create-topics.sh: si cambian allá, hay que actualizarlos acá.
// =============================================================================

import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { writeSync } from 'node:fs';
import { inspect } from 'node:util';
import { Kafka, logLevel } from 'kafkajs';
import { MongoClient } from 'mongodb';

const API_URL = (process.env.API_URL ?? 'http://localhost:3000').replace(
  /\/$/,
  '',
);
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
const CRM_MONGO_URI =
  process.env.CRM_MONGO_URI ??
  'mongodb://localhost:27017/crm_analytics?replicaSet=rs0&directConnection=true';
// El replay reprocesa TODO el historial. En un stack con historia hay mensajes
// envenenados (los que los otros probes dejan a propósito): cada uno lo
// reintenta el guard 3 veces (1s/2s/4s ≈ 7 s) antes de mandarlo a la DLQ, así
// que el replay tarda ~7 s por poison. El timeout por defecto tiene que
// bancar esa historia, no el stack limpio.
const TIMEOUT_MS = Number(process.env.CRM_PROBE_TIMEOUT_MS ?? 600_000);
const POLL_MS = 300;
const PLAN_ID = 'CRM-PROBE';

// Cuánto cuesta, para el operador, cada poison que hay que reprocesar.
const MS_PER_POISON = 7_000;

const TOPICS = {
  requested: 'activation.requested',
  billing: 'billing.events',
  provisioning: 'provisioning.events',
  activation: 'activation.events',
};

const BUSINESS_TOPICS = [
  TOPICS.requested,
  TOPICS.billing,
  TOPICS.provisioning,
  TOPICS.activation,
];

const DLQ = {
  requested: `${TOPICS.requested}.dlq`,
  billing: `${TOPICS.billing}.dlq`,
  provisioning: `${TOPICS.provisioning}.dlq`,
  activation: `${TOPICS.activation}.dlq`,
};

const GROUP = 'crm-analytics-svc';
const EXPECTED_ATTEMPTS = '4';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Convierte un detalle en algo serializable sin reventar.
//
// El problema: JSON.stringify(lanza "Converting circular structure to JSON"
// si el detalle tiene un Error adentro (los Errors tienen referencias
// circulares entre `error`, `cause` y el stack). Con ese error encima, el
// probe perdía el mensaje real del fallo y mostraba un stack inútil.
function safeDetails(value, ancestors = new Set()) {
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

function fail(message, details) {
  const lines = [`\n[crm-probe] ERROR: ${message}`];

  if (details !== undefined) {
    const plain = safeDetails(details);
    let text;
    try {
      text = JSON.stringify(plain, null, 2);
    } catch {
      text = inspect(plain, { depth: 4 });
    }
    lines.push(text);
  }

  // writeSync + process.exit: console.error puede quedar en el buffer cuando
  // stderr es un pipe, y el proceso termina enseguida: el mensaje del error
  // es justo lo que no puede perderse.
  const text = lines.join('\n') + '\n';
  try {
    writeSync(process.stderr.fd, text);
  } catch {
    console.error(text);
  }

  process.exit(1);
}

function check(condition, message, details) {
  if (!condition) fail(message, details);
}

async function waitUntil(predicate, timeoutMs, label) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const value = await predicate();
    if (value) return value;
    await sleep(POLL_MS);
  }
  fail(`timeout esperando ${label}`);
}

// Igual que waitUntil, pero el error lleva el diagnóstico de `describe`:
// sirve para esperas cuyo resultado depende de un estado que hay que
// explicar (por ejemplo, qué particiones quedaron atrás).
async function waitUntilOrFail(
  predicate,
  timeoutMs,
  label,
  describe,
  pollMs = POLL_MS,
) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const value = await predicate();
    if (value) return value;
    await sleep(pollMs);
  }

  fail(
    `timeout esperando ${label}`,
    describe === undefined ? undefined : await describe(),
  );
}

// -----------------------------------------------------------------------------
// API
// -----------------------------------------------------------------------------

async function waitForApi() {
  const started = Date.now();
  while (Date.now() - started < TIMEOUT_MS) {
    try {
      const response = await fetch(`${API_URL}/activations/probe-ready`, {
        signal: AbortSignal.timeout(5_000),
      });
      if (response.status === 404) return;
    } catch {
      // La API todavía no acepta conexiones: reintentar.
    }
    await sleep(POLL_MS);
  }
  fail(`la API no respondió en ${TIMEOUT_MS} ms (${API_URL})`);
}

async function createActivation({ customerId, simulateFailure }) {
  const response = await fetch(`${API_URL}/activations`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      customerId,
      planId: PLAN_ID,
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
}

async function getActivation(activationId) {
  const response = await fetch(`${API_URL}/activations/${activationId}`, {
    signal: AbortSignal.timeout(10_000),
  });
  if (!response.ok) return undefined;
  return response.json();
}

async function waitForStatus(activationId, status) {
  await waitUntil(
    async () => (await getActivation(activationId))?.status === status,
    TIMEOUT_MS,
    `la activación ${activationId} llegue a ${status}`,
  );
}

// -----------------------------------------------------------------------------
// Kafka
// -----------------------------------------------------------------------------

const kafka = new Kafka({
  clientId: 'crm-probe',
  brokers: KAFKA_BROKERS,
  logLevel: logLevel.NOTHING,
});
const admin = kafka.admin();
const producer = kafka.producer();

// Lee el topic desde el principio hasta el high watermark capturado al inicio
// y devuelve los mensajes que cumplen el predicado.
async function scanTopic(topic, predicate = () => true) {
  const offsets = await admin.fetchTopicOffsets(topic);
  const pending = new Map(offsets.map((o) => [o.partition, Number(o.high)]));
  const matches = [];

  if ([...pending.values()].every((n) => n === 0)) return matches;

  const consumer = kafka.consumer({
    groupId: `crm-probe-scan-${randomUUID()}`,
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
}

// Log-end offset de un topic: la última posición con mensaje.
async function topicEndOffsets(topic) {
  const offsets = await admin.fetchTopicOffsets(topic);
  return offsets.map((o) => ({ partition: o.partition, end: Number(o.high) }));
}

// -----------------------------------------------------------------------------
// Kafka: estado del grupo crm-analytics-svc
// -----------------------------------------------------------------------------

// Offsets CONFIRMADOS del grupo (lo que el coordinador guarda, no la posición
// actual del consumidor). Devuelve [] si el grupo todavía no existe o si el
// coordinador falla: pasa justo después de un reset.
async function groupCommittedOffsets() {
  try {
    return await admin.fetchOffsets({
      groupId: GROUP,
      topics: BUSINESS_TOPICS,
    });
  } catch {
    return [];
  }
}

// Estado del grupo: 'Stable' (con miembros), 'Empty', 'Dead' o 'inexistente'.
// Ojo: listGroups() no devuelve el estado, hay que usar describeGroups().
async function groupState() {
  try {
    const { groups } = await admin.describeGroups([GROUP]);
    return groups[0]?.state ?? 'inexistente';
  } catch {
    return 'inexistente';
  }
}

// Líneas de "duplicado descartado" en la VENTANA del replay.
//
// No se lee el log completo del container: el container no se recrea entre
// corridas, así que su log acumula todas las horas de historia y se dispara
// el límite de buffer de execFileSync (ENOBUFS). Con `--since` se lee solo lo
// escrito desde el inicio del replay y `--tail` queda como red de seguridad.
function countDiscardedLogs(sinceIso) {
  const logs = dockerCompose(
    'logs',
    '--no-color',
    '--since',
    sinceIso,
    '--tail',
    '20000',
    'crm-analytics-service',
  );

  return logs.split('\n').filter((line) =>
    line.includes('Evento duplicado descartado'),
  ).length;
}

// Lectura del log que no puede tapar el error que se está reportando: si
// falla, devuelve el error en vez de reventar.
function tryCountDiscardedLogs(sinceIso) {
  try {
    return { count: countDiscardedLogs(sinceIso), error: undefined };
  } catch (error) {
    return { count: -1, error };
  }
}

// Resetea el grupo a `earliest` y VERIFICA que el reset se aplicó.
//
// El reset de offsets exige que el grupo no tenga miembros activos, así que
// primero se espera a que se vacíe. El reset se hace con la API de admin de
// kafkajs (lanza si el grupo sigue activo) y después se comprueba que los
// offsets confirmados quedaron en el inicio del topic.
//
// La verificación es lo importante: sin ella, un reset que no se aplicó
// pasaría en silencio, el "replay" no sería un replay y el probe no se
// enteraría hasta el final (cuando el log no muestre descartes).
async function resetGroupToEarliest(topic) {
  await waitUntil(
    async () => {
      const state = await groupState();
      return state === 'Empty' || state === 'Dead' || state === 'inexistente';
    },
    30_000,
    `que el grupo ${GROUP} quede sin miembros activos`,
  );

  // Reset + verificación en el mismo ciclo: si el reset no quedara aplicado,
  // se vuelve a hacer en lugar de esperar en vano.
  await waitUntil(
    async () => {
      try {
        await admin.resetOffsets({ groupId: GROUP, topic, earliest: true });
      } catch {
        // El grupo todavía tiene miembros: reintentar.
        return false;
      }

      const entries = await groupCommittedOffsets();
      const entry = entries.find((e) => e.topic === topic);
      if (!entry) return false;

      const low = await admin.fetchTopicOffsets(topic);
      return entry.partitions.every((p) => {
        const l = low.find((x) => x.partition === p.partition);
        return l !== undefined && Number(p.offset) <= Number(l.low);
      });
    },
    30_000,
    `que ${GROUP} quede reseteado al inicio de ${topic}`,
  );
}

async function publish(topic, key, envelope) {
  const [metadata] = await producer.send({
    topic,
    messages: [{ key, value: JSON.stringify(envelope) }],
  });

  return {
    partition: metadata.partition,
    offset: Number(metadata.baseOffset),
  };
}

// -----------------------------------------------------------------------------
// Diagnóstico: los mensajes que CRM no puede procesar
// -----------------------------------------------------------------------------
//
// El guard reintenta 3 veces (1s/2s/4s ≈ 7 s) antes de mandar un mensaje a
// la DLQ. En un replay desde `earliest` se reprocesa TODO el historial, así que
// cada mensaje envenenado que quedó en los topics vuelve a pagar esos ~7 s.
// Con 29 poisons acumulados el replay tarda 3–5 min: el probe tiene que poder
// explicar eso en vez de fallar por timeout sin contexto.
//
// Ojo: los poisons que NO rompen a CRM (por ejemplo el `planId: {poison:true}`
// de billing y provisioning) no suman tiempo: CRM los registra sin reintentar.

const CRM_CAST_CHECKS = [
  ['eventId', (value) => typeof value === 'string'],
  ['eventType', (value) => typeof value === 'string'],
  ['version', (value) => typeof value === 'number'],
  ['correlationId', (value) => typeof value === 'string'],
  ['customerId', (value) => typeof value === 'string'],
  ['source', (value) => typeof value === 'string'],
  [
    'occurredAt',
    (value) => typeof value === 'string' && !Number.isNaN(Date.parse(value)),
  ],
];

// Motivo por el que CRM no podría insertar el mensaje, o undefined si el
// sobre es válido para el log de eventos.
function crmPoisonReason(parsed) {
  if (!parsed || typeof parsed !== 'object') {
    return 'el sobre no es un objeto JSON';
  }

  for (const [campo, esValido] of CRM_CAST_CHECKS) {
    if (!esValido(parsed[campo])) {
      return `${campo} no tiene el tipo que CRM puede castear`;
    }
  }

  return undefined;
}

// Censo de mensajes envenenados por topic de negocio.
async function countCrmPoison() {
  const porTopic = {};
  const ejemplos = [];
  let total = 0;

  for (const topic of BUSINESS_TOPICS) {
    const matches = await scanTopic(
      topic,
      (c) => crmPoisonReason(c.parsed) !== undefined,
    );

    porTopic[topic] = matches.length;
    total += matches.length;

    for (const match of matches.slice(0, 2)) {
      ejemplos.push({
        topic,
        particion: match.partition,
        offset: match.offset,
        motivo: crmPoisonReason(match.parsed),
      });
    }
  }

  return {
    total,
    porTopic,
    ejemplos: ejemplos.slice(0, 6),
    segundosMinimos: Math.round((total * MS_PER_POISON) / 1000),
  };
}

// El censo, en una línea para el operador.
function describePoisonCensus(census) {
  const detalle = Object.entries(census.porTopic)
    .filter(([, count]) => count > 0)
    .map(([topic, count]) => `${topic}: ${count}`)
    .join(', ');

  return (
    `${census.total} mensajes que CRM no puede procesar` +
    (detalle ? ` (${detalle})` : '') +
    `; en el replay cada uno se reintenta 3 veces (1s/2s/4s), así que suman al menos ~${census.segundosMinimos} s`
  );
}

// -----------------------------------------------------------------------------
// Mongo
// -----------------------------------------------------------------------------

const crmClient = new MongoClient(CRM_MONGO_URI);

function crmDb() {
  return crmClient.db();
}

function eventLog() {
  return crmDb().collection('event_log');
}

// Los eventos de una activación, en el orden documentado de la traza:
// occurredAt (reloj del productor) y, a empate, receivedAt (reloj del consumidor).
function traceOrder(a, b) {
  const byOccurred = a.occurredAt.getTime() - b.occurredAt.getTime();
  if (byOccurred !== 0) return byOccurred;
  return a.receivedAt.getTime() - b.receivedAt.getTime();
}

async function traceOf(activationId) {
  const docs = await eventLog().find({ correlationId: activationId }).toArray();
  return docs.sort(traceOrder);
}

async function countByEventId(eventId) {
  return eventLog().countDocuments({ eventId });
}

// Cuántas veces aparece cada eventId en el log completo.
async function eventIdCounts() {
  const rows = await eventLog()
    .find({}, { projection: { eventId: 1 } })
    .toArray();

  const counts = new Map();
  for (const row of rows) {
    counts.set(row.eventId, (counts.get(row.eventId) ?? 0) + 1);
  }
  return counts;
}

// Cada eventId del log tiene que estar una sola vez. Un replay que duplicara
// entradas rompería este conteo.
async function assertNoDuplicateEventIds() {
  const duplicates = await eventLog()
    .aggregate([
      { $group: { _id: '$eventId', count: { $sum: 1 } } },
      { $match: { count: { $gt: 1 } } },
      { $limit: 5 },
    ])
    .toArray();

  check(
    duplicates.length === 0,
    'event_log tiene eventIds repetidos',
    duplicates,
  );
}

async function assertIndexes() {
  const indexes = await eventLog().indexes();
  const unique = indexes.find((i) => i.name === 'eventId_unique');
  const lookup = indexes.find((i) => i.name === 'correlationId_lookup');

  check(
    unique?.unique === true,
    'falta el índice único eventId_unique en crm_analytics.event_log',
    indexes,
  );
  check(
    lookup !== undefined,
    'falta el índice correlationId_lookup en crm_analytics.event_log',
    indexes,
  );
}

// -----------------------------------------------------------------------------
// Docker (reinicio del servicio para el replay)
// -----------------------------------------------------------------------------

// El buffer de execFileSync tiene un límite (1 MB por defecto) y `docker
// compose logs` de un container con muchas horas de vida lo revienta
// (ENOBUFS). El límite es alto, pero acotado: las lecturas grandes se hacen
// siempre por ventana (ver countDiscardedLogs).
const MAX_BUFFER = 8 * 1024 * 1024;

function dockerCompose(...args) {
  return execFileSync('docker', ['compose', ...args], {
    encoding: 'utf8',
    // En Windows `docker` es un .exe: sin shell, pero con el cwd del repo.
    windowsHide: true,
    maxBuffer: MAX_BUFFER,
  });
}

function kafkaConsumerGroups(...args) {
  return execFileSync(
    'docker',
    [
      'compose',
      'exec',
      '-T',
      'kafka',
      '/opt/kafka/bin/kafka-consumer-groups.sh',
      '--bootstrap-server',
      'kafka:19092',
      ...args,
    ],
    { encoding: 'utf8', windowsHide: true, maxBuffer: MAX_BUFFER },
  );
}

// -----------------------------------------------------------------------------
// Escenarios
// -----------------------------------------------------------------------------

// Verifica que una activación dejó en event_log exactamente sus eventos,
// una vez cada uno y con el mismo correlationId.
async function assertActivationLogged(activationId, expectedTypes, label) {
  const trace = await waitUntil(
    async () => {
      const docs = await traceOf(activationId);
      const types = docs.map((d) => d.eventType);
      const complete = expectedTypes.every((type) => types.includes(type));
      return complete ? docs : undefined;
    },
    TIMEOUT_MS,
    `que ${label} aparezca completa en event_log (${activationId})`,
  );

  const types = trace.map((d) => d.eventType);

  check(
    trace.length === expectedTypes.length,
    `${label}: event_log tiene ${trace.length} eventos y se esperaban ${expectedTypes.length}`,
    { activationId, tipos: types },
  );

  for (const expected of expectedTypes) {
    const count = types.filter((type) => type === expected).length;
    check(
      count === 1,
      `${label}: el evento ${expected} aparece ${count} veces en event_log`,
      { activationId, tipos: types },
    );
  }

  // Todos los eventos de la activación comparten el correlationId.
  const wrongCorrelation = trace.filter(
    (doc) => doc.correlationId !== activationId,
  );
  check(
    wrongCorrelation.length === 0,
    `${label}: hay eventos con otro correlationId`,
    wrongCorrelation.map((d) => d.correlationId),
  );

  // Y cada document tiene los datos para ubicarlo.
  for (const doc of trace) {
    check(
      typeof doc.eventId === 'string' &&
        doc.eventId.length > 0 &&
        typeof doc.customerId === 'string' &&
        doc.customerId.length > 0 &&
        typeof doc.source === 'string' &&
        doc.source.length > 0 &&
        doc.occurredAt instanceof Date &&
        doc.receivedAt instanceof Date &&
        typeof doc.topic === 'string' &&
        Number.isInteger(doc.partition) &&
        typeof doc.offset === 'string',
      `${label}: el evento ${doc.eventType} está incompleto en event_log`,
      doc,
    );
  }

  // Cada eventId aparece una sola vez en toda la colección.
  for (const doc of trace) {
    check(
      (await countByEventId(doc.eventId)) === 1,
      `${label}: el eventId ${doc.eventId} aparece más de una vez en event_log`,
    );
  }

  return trace.map((d) => d.eventType);
}

async function probeHappyPath() {
  const customerId = `crm-probe-happy-${Date.now()}`;
  const activationId = await createActivation({ customerId });
  await waitForStatus(activationId, 'ACTIVE');

  const expected = [
    'ActivationRequested',
    'BillingAccountCreated',
    'ProvisioningCompleted',
    'ActivationCompleted',
  ];

  const types = await assertActivationLogged(
    activationId,
    expected,
    'camino feliz',
  );

  return { activationId, customerId, tipos: types };
}

async function probeFailurePath() {
  const customerId = `crm-probe-failure-${Date.now()}`;
  const activationId = await createActivation({
    customerId,
    simulateFailure: 'provisioning',
  });
  await waitForStatus(activationId, 'FAILED');

  const expected = [
    'ActivationRequested',
    'BillingAccountCreated',
    'ProvisioningFailed',
    'ActivationFailed',
    'BillingAccountCancelled',
  ];

  const types = await assertActivationLogged(
    activationId,
    expected,
    'camino fallido',
  );

  return { activationId, customerId, tipos: types };
}

// La traza se consulta por correlationId y se ordena por occurredAt (productor)
// y receivedAt (consumidor). El orden resultante tiene que contar la historia
// de la saga en ese orden.
async function probeTraceByCorrelationId(happy) {
  const trace = await traceOf(happy.activationId);
  const types = trace.map((d) => d.eventType);

  check(
    types.join(' > ') ===
      [
        'ActivationRequested',
        'BillingAccountCreated',
        'ProvisioningCompleted',
        'ActivationCompleted',
      ].join(' > '),
    'la traza por correlationId no reconstruye la historia en el orden documentado',
    types,
  );

  // occurredAt y receivedAt tienen que estar ordenados (es el índice de la traza).
  for (let i = 1; i < trace.length; i++) {
    check(
      traceOrder(trace[i - 1], trace[i]) <= 0,
      'la traza no está ordenada por occurredAt/receivedAt',
      trace.map((d) => ({
        eventType: d.eventType,
        occurredAt: d.occurredAt,
        receivedAt: d.receivedAt,
      })),
    );
  }

  return {
    activationId: happy.activationId,
    orden: types,
    occurredAt: trace.map((d) => d.occurredAt.toISOString()),
  };
}

// Replay: reset de offsets a `earliest` y se vuelve a levantar el servicio.
// Se relee todo el historial: event_log no debe duplicar nada (índice único).
//
// El orden importa: primero se resetea y SE VERIFICA el reset, después se
// levanta el servicio y se ESPERA a que termine de reprocesar (lag 0 + logs
// de descarte) antes de medir nada. Medir antes de que termine sería una
// carrera: el log todavía no tendría los descartes y el conteo de documentos
// todavía no se habría estabilizado.
async function probeReplayDoesNotDuplicate(poisonCensus) {
  const before = {
    total: await eventLog().countDocuments(),
    counts: await eventIdCounts(),
    offsets: await Promise.all(
      BUSINESS_TOPICS.map(async (topic) => ({
        topic,
        offsets: await topicEndOffsets(topic),
      })),
    ),
  };

  // Cuántos mensajes hay en los topics: si es 0, el replay no tiene nada que
  // releer (stack recién creado, sin historial).
  const mensajes = before.offsets.reduce(
    (sum, t) => sum + t.offsets.reduce((s, p) => s + p.end, 0),
    0,
  );

  // Si había algo registrado, el replay tiene que producir descartes: cada
  // mensaje del historial vuelve a pasar por el índice único.
  const esperaDescartes = mensajes > 0 && before.counts.size > 0;

  // Ventana del replay: a partir de acá se cuentan los descartes. Se leen
  // SOLO las líneas escritas desde este momento (`docker compose logs
  // --since`), no el log completo del container: ese log acumula todas las
  // corridas y revienta el buffer del proceso (ENOBUFS).
  //
  // Se backwardean 5 s para tolerar una diferencia mínima entre el reloj del
  // host y el del demonio Docker. No se cuela el replay anterior: entre
  // corrida y corrida hay los escenarios 5 y 6, que tardan más de 30 s.
  const replayStartedAt = Date.now();
  const ventanaReplay = new Date(replayStartedAt - 5_000).toISOString();

  console.log(
    `[crm-probe] reiniciando el servicio de CRM con los offsets reseteados a earliest (${before.total} documentos en event_log, ${mensajes} mensajes en los topics)`,
  );

  dockerCompose('stop', 'crm-analytics-service');

  for (const topic of BUSINESS_TOPICS) {
    await resetGroupToEarliest(topic);
  }

  dockerCompose('start', 'crm-analytics-service');

  // El replay termina cuando el grupo vuelve a alcanzar el log-end-offset de
  // cada partición (lag 0). Eso ya garantiza que todos los mensajes del
  // historial fueron procesados: el log del descarte se escribe antes del
  // commit del offset.
  const replay = await waitUntilOrFail(
    async () => {
      const entries = await groupCommittedOffsets();

      const behind = BUSINESS_TOPICS.flatMap((topic) => {
        const end =
          before.offsets.find((o) => o.topic === topic)?.offsets ?? [];
        const entry = entries.find((e) => e.topic === topic);

        return end
          .filter((partition) => {
            const committed = entry?.partitions.find(
              (p) => p.partition === partition.partition,
            );
            return (
              committed === undefined ||
              Number(committed.offset) < partition.end
            );
          })
          .map((partition) => {
            const committed = entry?.partitions.find(
              (p) => p.partition === partition.partition,
            );
            return {
              topic,
              particion: partition.partition,
              logEndOffset: partition.end,
              offsetConfirmado: committed?.offset ?? 'sin offset',
            };
          });
      });

      if (behind.length > 0) return undefined;

      // Segunda señal: el servicio registró los descartes por duplicado. Es
      // parte de la espera, no un assert: el assert duro es el invariante del
      // log de abajo.
      const { count: discarded, error: logError } =
        tryCountDiscardedLogs(ventanaReplay);

      // Si no se pudo leer el log, se sigue esperando: el error queda en el
      // diagnóstico del timeout.
      if (logError) return undefined;
      if (esperaDescartes && discarded === 0) return undefined;

      return { discarded };
    },
    TIMEOUT_MS,
    `que ${GROUP} termine el replay del historial`,
    async () => {
      const entries = await groupCommittedOffsets();

      return {
        estadoDelGrupo: await groupState(),
        poisonsEnElHistorial: poisonCensus,
        particionesSinAlcanzar: BUSINESS_TOPICS.flatMap((topic) => {
          const end =
            before.offsets.find((o) => o.topic === topic)?.offsets ?? [];
          const entry = entries.find((e) => e.topic === topic);

          return end
            .map((partition) => {
              const committed = entry?.partitions.find(
                (p) => p.partition === partition.partition,
              );
              return {
                topic,
                particion: partition.partition,
                logEndOffset: partition.end,
                offsetConfirmado: committed?.offset ?? 'sin offset',
              };
            })
            .filter(
              (p) =>
                p.offsetConfirmado === 'sin offset' ||
                Number(p.offsetConfirmado) < p.logEndOffset,
            );
        }),
        offsetsConfirmados: entries.map((entry) => ({
          topic: entry.topic,
          partitions: entry.partitions.map((p) => ({
            partition: p.partition,
            offset: p.offset,
          })),
        })),
        ventanaDelReplay: ventanaReplay,
        descartadosEnLaVentana: tryCountDiscardedLogs(ventanaReplay),
        documentosEnEventLog: await eventLog().countDocuments(),
      };
    },
    1000,
  );

  const after = {
    total: await eventLog().countDocuments(),
    counts: await eventIdCounts(),
    offsets: await Promise.all(
      BUSINESS_TOPICS.map(async (topic) => ({
        topic,
        offsets: await topicEndOffsets(topic),
      })),
    ),
  };

  // ASSERT DURO: el replay no duplicó nada y no perdió nada.
  const duplicados = [...after.counts.entries()]
    .filter(([, count]) => count > 1)
    .map(([eventId, count]) => ({ eventId, count }));

  check(
    duplicados.length === 0,
    'el replay duplicó entradas en event_log',
    duplicados.slice(0, 5),
  );

  const perdidos = [...before.counts.keys()].filter(
    (eventId) => !after.counts.has(eventId),
  );

  check(
    perdidos.length === 0,
    'el replay perdió eventos que ya estaban en event_log',
    perdidos.slice(0, 5),
  );

  const repetidos = [...before.counts.keys()].filter(
    (eventId) => after.counts.get(eventId) !== 1,
  );

  check(
    repetidos.length === 0,
    'el replay dejó eventos que ya estaban con una cantidad distinta de copias',
    repetidos.slice(0, 5),
  );

  await assertNoDuplicateEventIds();

  // Si la colección creció, tiene que ser por eventos publicados durante la
  // ventana del replay (el servicio estuvo detenido un momento). Un evento del
  // historial que se registrara ahora sí sería un bug.
  const logEndPorTopic = new Map(
    before.offsets.map((t) => [
      t.topic,
      new Map(t.offsets.map((p) => [p.partition, p.end])),
    ]),
  );

  const nuevos = [...after.counts.keys()].filter(
    (eventId) => !before.counts.has(eventId),
  );

  const inesperados = [];
  for (const eventId of nuevos) {
    const doc = await eventLog().findOne({ eventId });
    const high = logEndPorTopic.get(doc?.topic)?.get(doc?.partition);

    if (high === undefined || Number(doc?.offset) < high) {
      inesperados.push({
        eventId,
        topic: doc?.topic,
        partition: doc?.partition,
        offset: doc?.offset,
        logEndOffsetAlReiniciar: high,
      });
    }
  }

  check(
    inesperados.length === 0,
    'el replay registró eventos que no son del historial ya leído',
    inesperados.slice(0, 5),
  );

  // CRM no publica: durante el replay los topics de negocio no crecen.
  const grew = [];
  for (const topic of BUSINESS_TOPICS) {
    const beforeOffsets = before.offsets.find((o) => o.topic === topic).offsets;
    const afterOffsets = after.offsets.find((o) => o.topic === topic).offsets;

    for (const partition of beforeOffsets) {
      const now = afterOffsets.find((p) => p.partition === partition.partition);
      if (now && now.end > partition.end) {
        grew.push({ topic, partition: partition.partition, antes: partition.end, despues: now.end });
      }
    }
  }

  check(
    grew.length === 0,
    'CRM publicó mensajes en los topics de negocio (los log-end-offset se movieron)',
    grew,
  );

  return {
    documentosAntes: before.total,
    documentosDespues: after.total,
    eventosNuevosDuranteElReplay: nuevos.length,
    duplicadosDescartados: replay.discarded,
    topicsSinCambios: grew.length === 0,
  };
}

// Fallo técnico: un payload que no se puede castear a Date (occurredAt) revienta
// dentro del insert. El guard reintenta 3 veces y el mensaje termina en la DLQ
// del topic de origen, con los headers del grupo que falló.
async function probeTechnicalFailureGoesToDlq() {
  const customerId = `crm-probe-dlq-${Date.now()}`;
  const activationId = `act-crm-poison-${randomUUID().slice(0, 6)}`;
  const eventId = `evt-${randomUUID()}`;

  const poison = {
    eventId,
    eventType: 'BillingAccountCreated',
    version: 1,
    // occurredAt inválido: `new Date({...})` no castea a Date.
    occurredAt: { poison: true },
    correlationId: activationId,
    customerId,
    source: 'crm-probe',
    payload: { billingAccountId: `bil-${activationId}`, planId: PLAN_ID },
  };

  const startedAt = Date.now();
  const published = await publish(TOPICS.billing, customerId, poison);
  console.log(
    `[crm-probe] mensaje envenenado publicado en ${TOPICS.billing}[${published.partition}] offset ${published.offset}`,
  );

  const dlqMessage = await waitUntil(
    async () => {
      const matches = await scanTopic(
        DLQ.billing,
        (c) =>
          c.headers.eventId === eventId &&
          c.headers.consumerGroup === GROUP,
      );
      return matches[0];
    },
    TIMEOUT_MS,
    `${DLQ.billing} reciba el eventId=${eventId} del grupo ${GROUP}`,
  );

  const elapsedMs = Date.now() - startedAt;

  check(
    dlqMessage.headers.originTopic === TOPICS.billing,
    'la DLQ no apunta al topic de origen',
    dlqMessage.headers,
  );
  check(
    dlqMessage.headers.originPartition === String(published.partition),
    'la DLQ no registra la partición de origen',
    dlqMessage.headers,
  );
  check(
    dlqMessage.headers.originOffset === String(published.offset),
    'la DLQ no registra el offset de origen',
    dlqMessage.headers,
  );
  check(
    dlqMessage.headers.attempts === EXPECTED_ATTEMPTS,
    `la DLQ no registra ${EXPECTED_ATTEMPTS} intentos`,
    dlqMessage.headers,
  );
  check(
    typeof dlqMessage.headers.reason === 'string' &&
      dlqMessage.headers.reason.length > 0,
    'la DLQ no tiene motivo',
    dlqMessage.headers,
  );
  check(
    elapsedMs >= 7_000,
    `la DLQ apareció en ${elapsedMs} ms: no se respetaron las esperas 1s/2s/4s`,
    { elapsedMs },
  );

  // El evento que falló NO quedó registrado.
  check(
    (await countByEventId(eventId)) === 0,
    'el mensaje que terminó en la DLQ quedó en event_log',
  );

  // La partición no quedó bloqueada: un evento válido con la misma key
  // (misma partición) se registra normal.
  const valid = {
    eventId: `evt-${randomUUID()}`,
    eventType: 'BillingAccountCreated',
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId: activationId,
    customerId,
    source: 'crm-probe',
    payload: { billingAccountId: `bil-${activationId}`, planId: PLAN_ID },
  };

  const validPublished = await publish(TOPICS.billing, customerId, valid);
  check(
    validPublished.partition === published.partition,
    'el evento válido no cayó en la misma partición que el envenenado',
    { envenenada: published.partition, valida: validPublished.partition },
  );

  await waitUntil(
    async () => (await countByEventId(valid.eventId)) === 1,
    TIMEOUT_MS,
    `que CRM registre el evento válido posterior (${valid.eventId})`,
  );

  return {
    poisonEventId: eventId,
    partition: published.partition,
    offset: published.offset,
    dlqMs: elapsedMs,
    reason: dlqMessage.headers.reason,
    validEventId: valid.eventId,
    validRegistrado: true,
  };
}

// El grupo existe, está suscrito solo a los 4 topics de negocio y tiene lag 0.
async function probeConsumerGroup() {
  const { groups } = await admin.listGroups();
  const group = groups.find((g) => g.groupId === GROUP);

  check(
    group !== undefined,
    `el grupo ${GROUP} no aparece en Kafka`,
    groups.map((g) => g.groupId),
  );
  // Filas del grupo en la salida de kafka-consumer-groups.sh: el grupo, el
  // topic, la partición, el offset actual, el log-end-offset y el lag.
  const groupRows = () =>
    kafkaConsumerGroups('--group', GROUP, '--describe')
      .split('\n')
      .map((line) => line.trim().split(/\s+/))
      .filter((parts) => parts[0] === GROUP);

  const rows = groupRows();

  // Las subscribed topics del grupo: los 4 de negocio y ninguna DLQ.
  const uniqueSubscribed = [...new Set(rows.map((parts) => parts[1]))];

  check(
    uniqueSubscribed.length === BUSINESS_TOPICS.length &&
      BUSINESS_TOPICS.every((topic) => uniqueSubscribed.includes(topic)),
    `el grupo ${GROUP} no está suscrito exactamente a los 4 topics de negocio`,
    uniqueSubscribed,
  );

  const dlqSubscribed = uniqueSubscribed.filter((topic) => topic.endsWith('.dlq'));
  check(
    dlqSubscribed.length === 0,
    `el grupo ${GROUP} está suscrito a topics de DLQ`,
    dlqSubscribed,
  );

  // Lag 0 en todas las particiones. Se ESPERA: el offset confirmado puede
  // tardar un poco más que el procesamiento (kafkajs confirma por lotes).
  await waitUntilOrFail(
    () => {
      const current = groupRows();
      return current.length > 0 && current.every((parts) => Number(parts[5]) === 0);
    },
    30_000,
    `que el grupo ${GROUP} tenga lag 0`,
    () => ({
      filas: groupRows().map((parts) => ({
        topic: parts[1],
        partition: parts[2],
        currentOffset: parts[3],
        logEndOffset: parts[4],
        lag: parts[5],
      })),
    }),
    1000,
  );

  return {
    groupId: GROUP,
    state: await groupState(),
    subscribed: uniqueSubscribed,
    particiones: rows.length,
    lag: 0,
  };
}

// -----------------------------------------------------------------------------
// Main
// -----------------------------------------------------------------------------
async function main() {
  console.log(`[crm-probe] API: ${API_URL}`);
  console.log(`[crm-probe] Kafka: ${KAFKA_BROKERS.join(',')}`);
  console.log(`[crm-probe] Mongo: ${CRM_MONGO_URI}`);

  await waitForApi();
  await admin.connect();
  await producer.connect();
  await crmClient.connect();

  try {
    // Censo de poisons: es lo que explica un replay lento. Se calcula antes de
    // empezar porque el replay es el que los tiene que reprocesar.
    const poisonCensus = await countCrmPoison();
    console.log(
      `[crm-probe] historial con poisons: ${describePoisonCensus(poisonCensus)}`,
    );

    console.log('[crm-probe] Escenario 0: índices de crm_analytics.event_log');
    await assertIndexes();
    console.log('[crm-probe] Escenario 0 OK');

    console.log('[crm-probe] Escenario 1: camino feliz registrado una sola vez');
    const happy = await probeHappyPath();
    console.log(
      `[crm-probe] Escenario 1 OK: ${happy.activationId} -> ${happy.tipos.join(' > ')}`,
    );

    console.log('[crm-probe] Escenario 2: camino fallido registrado una sola vez');
    const failure = await probeFailurePath();
    console.log(
      `[crm-probe] Escenario 2 OK: ${failure.activationId} -> ${failure.tipos.join(' > ')}`,
    );

    console.log('[crm-probe] Escenario 3: traza por correlationId');
    const trace = await probeTraceByCorrelationId(happy);
    console.log(
      `[crm-probe] Escenario 3 OK: ${trace.orden.join(' > ')}`,
    );

    console.log('[crm-probe] Escenario 4: replay sin duplicar y sin publicar');
    const replay = await probeReplayDoesNotDuplicate(poisonCensus);
    console.log(
      `[crm-probe] Escenario 4 OK: ${replay.documentosAntes} documentos antes y ${replay.documentosDespues} después del replay (${replay.duplicadosDescartados} duplicados descartados)`,
    );

    console.log('[crm-probe] Escenario 5: fallo técnico -> DLQ');
    const dlq = await probeTechnicalFailureGoesToDlq();
    console.log(
      `[crm-probe] Escenario 5 OK: DLQ en ${dlq.dlqMs} ms y la partición siguió`,
    );

    console.log('[crm-probe] Escenario 6: grupo en Kafka con lag 0');
    const group = await probeConsumerGroup();
    console.log(
      `[crm-probe] Escenario 6 OK: ${group.groupId} suscrito a ${group.subscribed.join(', ')}`,
    );

    console.log(
      '\n[crm-probe] OK: crm-analytics verificado (6 escenarios).',
    );
    console.log(
      JSON.stringify(
        { poisonCensus, happy, failure, trace, replay, dlq, group },
        null,
        2,
      ),
    );
  } finally {
    await producer.disconnect().catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
    await crmClient.close().catch(() => undefined);
  }
}

// Un error inesperado se reporta con su mensaje y su stack: el operador tiene
// que ver QUÉ pasó, no un "Converting circular structure to JSON".
main().catch((error) => {
  const message =
    error instanceof Error ? error.message : String(error);
  fail(message, error);
});
