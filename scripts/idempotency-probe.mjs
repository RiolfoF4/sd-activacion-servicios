// =============================================================================
// idempotency-probe.mjs — Verifica la idempotencia de la Fase 3
// =============================================================================
// Uso:
//   pnpm idempotency:probe
//   API_URL=http://localhost:3000 pnpm idempotency:probe
//
// Requiere que el compose esté levantado:
//   docker compose up -d --build
//
// Qué comprueba:
//   - Incremento 1 (billing / provisioning):
//     · Reenviar el MISMO sobre (mismo eventId) a activation.requested no repite
//       el efecto ni republica el resultado, en los tres caminos:
//         camino feliz (BillingAccountCreated / ProvisioningCompleted)
//         simulateFailure=billing (BillingFailed)
//         simulateFailure=provisioning (ProvisioningFailed)
//     · Reenviar el ActivationFailed no vuelve a publicar BillingAccountCancelled
//       ni cambia cancelledAt.
//   - Incremento 2 (activation-api):
//     · Reenviar BillingAccountCreated / ProvisioningCompleted no agrega una
//       segunda entrada al historial, no cambia el status ni el updatedAt y no
//       vuelve a publicar ActivationCompleted.
//     · Reenviar ProvisioningFailed no agrega historial ni republica
//       ActivationFailed.
//     · Reenviar BillingAccountCancelled deja una sola entrada en el historial.
//     · Un resultado tardío (saga ya FAILED) se guarda una sola vez en steps y
//       en el historial; su reentrega no cambia nada.
//   - Queda un solo documento por eventId en processed_events (índice único)
//     y el índice TTL de 7 días existe en billing, provisioning y
//     activation_api.
//   - El grupo de consumidores confirma el offset del duplicado (se consume y
//     se descarta; no queda reprocesándose).
//
// Los topics están duplicados en libs/contracts/src/topics.ts y en
// docker/create-topics.sh: si cambian allá, hay que actualizarlos acá.
// =============================================================================

import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import { MongoClient } from 'mongodb';

const API_URL = (process.env.API_URL ?? 'http://localhost:3000').replace(
  /\/$/,
  '',
);
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
const BILLING_MONGO_URI =
  process.env.BILLING_MONGO_URI ??
  'mongodb://localhost:27017/billing?replicaSet=rs0&directConnection=true';
const PROVISIONING_MONGO_URI =
  process.env.PROVISIONING_MONGO_URI ??
  'mongodb://localhost:27017/provisioning?replicaSet=rs0&directConnection=true';
const ACTIVATION_MONGO_URI =
  process.env.ACTIVATION_MONGO_URI ??
  'mongodb://localhost:27017/activation_api?replicaSet=rs0&directConnection=true';
const TIMEOUT_MS = Number(process.env.IDEMPOTENCY_TIMEOUT_MS ?? 90_000);
const POLL_MS = 200;
const PLAN_ID = 'IDEMPOTENCY-PROBE';
const TTL_SECONDS = 7 * 24 * 60 * 60;

const TOPICS = {
  requested: 'activation.requested',
  billing: 'billing.events',
  provisioning: 'provisioning.events',
  activation: 'activation.events',
};

const GROUPS = {
  billing: 'billing-svc',
  provisioning: 'provisioning-svc',
  activation: 'activation-api',
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function fail(message, details) {
  console.error(`\n[idempotency-probe] ERROR: ${message}`);
  if (details !== undefined) {
    console.error(JSON.stringify(details, null, 2));
  }
  process.exit(1);
}

function check(condition, message, details) {
  if (!condition) fail(message, details);
}

async function waitUntil(predicate, timeoutMs, label) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    if (await predicate()) return;
    await sleep(POLL_MS);
  }
  fail(`timeout esperando ${label}`);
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
  clientId: 'idempotency-probe',
  brokers: KAFKA_BROKERS,
  logLevel: logLevel.NOTHING,
});
const admin = kafka.admin();
const producer = kafka.producer();

// Lee el topic desde el principio hasta el high watermark capturado al inicio
// y devuelve los mensajes que cumplen el predicado. La lectura es acotada: si
// algo se publica durante el escaneo, queda para el próximo escaneo.
async function scanTopic(topic, predicate) {
  const offsets = await admin.fetchTopicOffsets(topic);
  const pending = new Map(offsets.map((o) => [o.partition, Number(o.high)]));
  const matches = [];

  if ([...pending.values()].every((n) => n === 0)) return matches;

  const consumer = kafka.consumer({
    groupId: `idempotency-probe-scan-${randomUUID()}`,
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

          const candidate = {
            topic,
            partition,
            offset: message.offset,
            key: message.key?.toString(),
            value: message.value?.toString(),
            parsed,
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

function isEvent(candidate, correlationId, eventType) {
  return (
    candidate.parsed?.correlationId === correlationId &&
    candidate.parsed?.eventType === eventType
  );
}

async function countEvents(topic, correlationId, eventType) {
  const matches = await scanTopic(topic, (c) =>
    isEvent(c, correlationId, eventType),
  );
  return matches.length;
}

async function findEnvelope(topic, correlationId, eventType) {
  const matches = await scanTopic(topic, (c) =>
    isEvent(c, correlationId, eventType),
  );
  check(
    matches.length === 1,
    `se esperaba exactamente 1 ${eventType} para ${correlationId} en ${topic}`,
    { encontrados: matches.length },
  );
  return matches[0];
}

// Reenvía el sobre original tal cual (mismo eventId, mismo key).
async function republish(original) {
  const [metadata] = await producer.send({
    topic: original.topic,
    messages: [{ key: original.key, value: original.value }],
  });

  return {
    partition: metadata.partition,
    offset: Number(metadata.baseOffset),
  };
}

// El offset confirmado avanza solo cuando el handler terminó: si el duplicado
// se descarta, el grupo lo confirma igual.
async function waitForCommittedOffset(groupId, topic, partition, atLeast) {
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
}

// -----------------------------------------------------------------------------
// Mongo
// -----------------------------------------------------------------------------

const billingClient = new MongoClient(BILLING_MONGO_URI);
const provisioningClient = new MongoClient(PROVISIONING_MONGO_URI);
const activationClient = new MongoClient(ACTIVATION_MONGO_URI);

function billingDb() {
  return billingClient.db();
}

function provisioningDb() {
  return provisioningClient.db();
}

function activationDb() {
  return activationClient.db();
}

async function countProcessedEvent(eventId) {
  return billingDb()
    .collection('processed_events')
    .countDocuments({ eventId });
}

async function countProcessedIn(db, eventId) {
  return db.collection('processed_events').countDocuments({ eventId });
}

async function assertProcessedEventIndexes() {
  for (const [name, db] of [
    ['billing', billingDb()],
    ['provisioning', provisioningDb()],
    ['activation_api', activationDb()],
  ]) {
    const indexes = await db.collection('processed_events').indexes();
    const unique = indexes.find((i) => i.name === 'eventId_unique');
    const ttl = indexes.find((i) => i.name === 'processedAt_ttl');

    check(
      unique?.unique === true,
      `falta el índice único eventId_unique en ${name}.processed_events`,
    );
    check(
      ttl?.expireAfterSeconds === TTL_SECONDS,
      `falta el TTL de ${TTL_SECONDS}s en ${name}.processed_events`,
      ttl,
    );
  }
}

// -----------------------------------------------------------------------------
// Escenarios
// -----------------------------------------------------------------------------

async function probeHappyPath() {
  const customerId = `probe-happy-${Date.now()}`;
  const activationId = await createActivation({ customerId });
  await waitForStatus(activationId, 'ACTIVE');

  const original = await findEnvelope(
    TOPICS.requested,
    activationId,
    'ActivationRequested',
  );

  const before = {
    billingCreated: await countEvents(
      TOPICS.billing,
      activationId,
      'BillingAccountCreated',
    ),
    provisioningCompleted: await countEvents(
      TOPICS.provisioning,
      activationId,
      'ProvisioningCompleted',
    ),
    accounts: await billingDb()
      .collection('billing_accounts')
      .countDocuments({ activationId }),
    orders: await provisioningDb()
      .collection('provisioning_orders')
      .countDocuments({ activationId }),
  };

  check(
    before.billingCreated === 1 &&
      before.provisioningCompleted === 1 &&
      before.accounts === 1 &&
      before.orders === 1,
    'el escenario feliz no arrancó con 1 cuenta, 1 orden y un evento de cada uno',
    before,
  );

  const duplicate = await republish(original);
  await waitForCommittedOffset(
    GROUPS.billing,
    TOPICS.requested,
    duplicate.partition,
    duplicate.offset + 1,
  );
  await waitForCommittedOffset(
    GROUPS.provisioning,
    TOPICS.requested,
    duplicate.partition,
    duplicate.offset + 1,
  );

  const after = {
    billingCreated: await countEvents(
      TOPICS.billing,
      activationId,
      'BillingAccountCreated',
    ),
    provisioningCompleted: await countEvents(
      TOPICS.provisioning,
      activationId,
      'ProvisioningCompleted',
    ),
    accounts: await billingDb()
      .collection('billing_accounts')
      .countDocuments({ activationId }),
    orders: await provisioningDb()
      .collection('provisioning_orders')
      .countDocuments({ activationId }),
    processed: await countProcessedEvent(original.parsed.eventId),
  };

  check(
    after.billingCreated === 1,
    'el duplicado volvió a publicar BillingAccountCreated',
    after,
  );
  check(
    after.provisioningCompleted === 1,
    'el duplicado volvió a publicar ProvisioningCompleted',
    after,
  );
  check(
    after.accounts === 1 && after.orders === 1,
    'el duplicado duplicó la cuenta u orden',
    after,
  );
  check(
    after.processed === 1,
    'processed_events no tiene exactamente 1 documento para el eventId',
    after,
  );

  return { activationId, after };
}

async function probeBillingFailureDuplicate() {
  const customerId = `probe-billing-fail-${Date.now()}`;
  const activationId = await createActivation({
    customerId,
    simulateFailure: 'billing',
  });
  await waitForStatus(activationId, 'FAILED');

  const original = await findEnvelope(
    TOPICS.requested,
    activationId,
    'ActivationRequested',
  );

  await waitUntil(
    async () => (await countEvents(TOPICS.billing, activationId, 'BillingFailed')) === 1,
    TIMEOUT_MS,
    'el BillingFailed original',
  );

  const duplicate = await republish(original);
  await waitForCommittedOffset(
    GROUPS.billing,
    TOPICS.requested,
    duplicate.partition,
    duplicate.offset + 1,
  );

  const failedCount = await countEvents(
    TOPICS.billing,
    activationId,
    'BillingFailed',
  );
  check(
    failedCount === 1,
    'el duplicado volvió a publicar BillingFailed',
    { failedCount },
  );
  check(
    (await countProcessedEvent(original.parsed.eventId)) === 1,
    'processed_events no tiene 1 documento para el ActivationRequested duplicado',
  );

  return { activationId, billingFailed: failedCount };
}

async function probeProvisioningFailureDuplicate() {
  const customerId = `probe-provisioning-fail-${Date.now()}`;
  const activationId = await createActivation({
    customerId,
    simulateFailure: 'provisioning',
  });
  await waitForStatus(activationId, 'FAILED');

  const original = await findEnvelope(
    TOPICS.requested,
    activationId,
    'ActivationRequested',
  );

  await waitUntil(
    async () =>
      (await countEvents(
        TOPICS.provisioning,
        activationId,
        'ProvisioningFailed',
      )) === 1,
    TIMEOUT_MS,
    'el ProvisioningFailed original',
  );

  const duplicate = await republish(original);
  await waitForCommittedOffset(
    GROUPS.provisioning,
    TOPICS.requested,
    duplicate.partition,
    duplicate.offset + 1,
  );

  const failedCount = await countEvents(
    TOPICS.provisioning,
    activationId,
    'ProvisioningFailed',
  );
  check(
    failedCount === 1,
    'el duplicado volvió a publicar ProvisioningFailed',
    { failedCount },
  );
  check(
    (await countProcessedEvent(original.parsed.eventId)) === 1,
    'processed_events no tiene 1 documento para el ActivationRequested duplicado',
  );

  return { activationId, provisioningFailed: failedCount };
}

async function probeCancellationDuplicate(activationId) {
  const original = await findEnvelope(
    TOPICS.activation,
    activationId,
    'ActivationFailed',
  );

  const account = billingDb()
    .collection('billing_accounts')
    .findOne({ activationId });

  await waitUntil(
    async () =>
      (await countEvents(
        TOPICS.billing,
        activationId,
        'BillingAccountCancelled',
      )) === 1,
    TIMEOUT_MS,
    'el BillingAccountCancelled original',
  );

  const before = await account;
  const duplicate = await republish(original);
  await waitForCommittedOffset(
    GROUPS.billing,
    TOPICS.activation,
    duplicate.partition,
    duplicate.offset + 1,
  );

  const after = await billingDb()
    .collection('billing_accounts')
    .findOne({ activationId });
  const cancelledCount = await countEvents(
    TOPICS.billing,
    activationId,
    'BillingAccountCancelled',
  );

  check(
    cancelledCount === 1,
    'el duplicado volvió a publicar BillingAccountCancelled',
    { cancelledCount },
  );
  check(
    before?.cancelledAt?.toISOString() === after?.cancelledAt?.toISOString(),
    'el duplicado cambió cancelledAt de la cuenta',
    {
      antes: before?.cancelledAt,
      despues: after?.cancelledAt,
    },
  );
  check(
    (await countProcessedEvent(original.parsed.eventId)) === 1,
    'processed_events no tiene 1 documento para el ActivationFailed duplicado',
  );

  return { cancellationStillOne: true };
}

// -----------------------------------------------------------------------------
// Incremento 2: idempotencia del agregador (activation-api)
// -----------------------------------------------------------------------------

function countInHistory(activation, eventType) {
  return (activation?.history ?? []).filter(
    (entry) => entry.eventType === eventType,
  ).length;
}

async function waitForHistory(activationId, eventType) {
  await waitUntil(
    async () =>
      countInHistory(await getActivation(activationId), eventType) >= 1,
    TIMEOUT_MS,
    `que ${eventType} aparezca en el historial de ${activationId}`,
  );
}

// Reenvía el sobre y espera a que el grupo del agregador confirme el offset del
// duplicado: si quedara pendiente, el "no cambió nada" no probaría nada.
async function republishResult(original) {
  const duplicate = await republish(original);
  await waitForCommittedOffset(
    GROUPS.activation,
    original.topic,
    duplicate.partition,
    duplicate.offset + 1,
  );
  return duplicate;
}

async function assertActivationProcessed(eventId, label) {
  const count = await countProcessedIn(activationDb(), eventId);
  check(
    count === 1,
    `activation_api.processed_events no tiene 1 documento para ${label}`,
    { eventId, count },
  );
}

// Un duplicado no debe tocar el documento: si el `updatedAt` no cambió, no hubo
// escritura y por lo tanto tampoco snapshot nuevo por WebSocket.
async function probeAggregatorHappyDuplicates(activationId) {
  await waitForStatus(activationId, 'ACTIVE');

  const before = await getActivation(activationId);
  const billingEvent = await findEnvelope(
    TOPICS.billing,
    activationId,
    'BillingAccountCreated',
  );
  const provisioningEvent = await findEnvelope(
    TOPICS.provisioning,
    activationId,
    'ProvisioningCompleted',
  );

  await republishResult(billingEvent);
  await republishResult(provisioningEvent);

  const after = await getActivation(activationId);

  check(after?.status === 'ACTIVE', 'el duplicado cambió el status ACTIVE', after);
  check(
    countInHistory(after, 'BillingAccountCreated') === 1,
    'el duplicado agregó una segunda entrada BillingAccountCreated al historial',
    after.history,
  );
  check(
    countInHistory(after, 'ProvisioningCompleted') === 1,
    'el duplicado agregó una segunda entrada ProvisioningCompleted al historial',
    after.history,
  );
  check(
    after.history.length === before.history.length,
    'el duplicado hizo crecer el historial',
    { antes: before.history.length, despues: after.history.length },
  );
  check(
    after.updatedAt === before.updatedAt,
    'el duplicado reescribió la activación (updatedAt cambió)',
    { antes: before.updatedAt, despues: after.updatedAt },
  );
  check(
    (await countEvents(TOPICS.activation, activationId, 'ActivationCompleted')) ===
      1,
    'el duplicado volvió a publicar ActivationCompleted',
  );
  await assertActivationProcessed(
    billingEvent.parsed.eventId,
    'BillingAccountCreated',
  );
  await assertActivationProcessed(
    provisioningEvent.parsed.eventId,
    'ProvisioningCompleted',
  );

  return {
    activationId,
    historyLength: after.history.length,
    status: after.status,
  };
}

async function probeAggregatorFailureDuplicate(activationId) {
  await waitForStatus(activationId, 'FAILED');
  // La compensación llega después del FAILED: se espera para que el
  // `updatedAt` de referencia no cambie por un evento ajeno al duplicado.
  await waitForHistory(activationId, 'BillingAccountCancelled');

  const before = await getActivation(activationId);
  const event = await findEnvelope(
    TOPICS.provisioning,
    activationId,
    'ProvisioningFailed',
  );
  // El escenario 4 ya reenvía el ActivationFailed a activation.events para
  // probar a billing, así que el topic puede tener más de un mensaje. Lo que
  // importa es que el agregador no publique uno NUEVO por esta reentrega.
  const activationFailedBefore = await countEvents(
    TOPICS.activation,
    activationId,
    'ActivationFailed',
  );

  await republishResult(event);

  const after = await getActivation(activationId);

  check(after?.status === 'FAILED', 'el duplicado cambió el status FAILED', after);
  check(
    countInHistory(after, 'ProvisioningFailed') === 1,
    'el duplicado agregó una segunda entrada ProvisioningFailed al historial',
    after.history,
  );
  check(
    countInHistory(after, 'ActivationFailed') === 1,
    'el duplicado volvió a registrar ActivationFailed en el historial',
    after.history,
  );
  check(
    after.updatedAt === before.updatedAt,
    'el duplicado reescribió la activación fallida (updatedAt cambió)',
    { antes: before.updatedAt, despues: after.updatedAt },
  );
  check(
    (await countEvents(TOPICS.activation, activationId, 'ActivationFailed')) ===
      activationFailedBefore,
    'el duplicado publicó un ActivationFailed nuevo',
    { antes: activationFailedBefore },
  );
  await assertActivationProcessed(event.parsed.eventId, 'ProvisioningFailed');

  return { activationId, status: after.status };
}

async function probeAggregatorCancellationDuplicate(activationId) {
  await waitForHistory(activationId, 'BillingAccountCancelled');

  const before = await getActivation(activationId);
  const event = await findEnvelope(
    TOPICS.billing,
    activationId,
    'BillingAccountCancelled',
  );

  await republishResult(event);

  const after = await getActivation(activationId);

  check(
    after?.status === before.status,
    'el duplicado de BillingAccountCancelled cambió el status',
    { antes: before.status, despues: after?.status },
  );
  check(
    countInHistory(after, 'BillingAccountCancelled') === 1,
    'el duplicado agregó una segunda entrada BillingAccountCancelled al historial',
    after.history,
  );
  check(
    after.updatedAt === before.updatedAt,
    'el duplicado de BillingAccountCancelled reescribió la activación',
    { antes: before.updatedAt, despues: after.updatedAt },
  );
  await assertActivationProcessed(
    event.parsed.eventId,
    'BillingAccountCancelled',
  );

  return { activationId, status: after.status };
}

// Con simulateFailure=billing la saga falla en seguida y provisioning termina
// después de su espera: su resultado llega tarde. Se guarda una sola vez en
// steps y en el historial, y su reentrega no agrega nada.
async function probeAggregatorLateResult(activationId) {
  await waitForStatus(activationId, 'FAILED');
  await waitUntil(
    async () => (await getActivation(activationId))?.steps?.provisioning !== undefined,
    TIMEOUT_MS,
    `que el resultado tardío de provisioning quede en steps (${activationId})`,
  );

  const before = await getActivation(activationId);
  const event = await findEnvelope(
    TOPICS.provisioning,
    activationId,
    'ProvisioningCompleted',
  );

  await republishResult(event);

  const after = await getActivation(activationId);

  check(
    after?.status === 'FAILED',
    'el resultado tardío reabrió la saga',
    after?.status,
  );
  check(
    countInHistory(after, 'ProvisioningCompleted') === 1,
    'el resultado tardío duplicó ProvisioningCompleted en el historial',
    after.history,
  );
  check(
    after.steps?.provisioning?.status === before.steps?.provisioning?.status,
    'el duplicado del resultado tardío cambió steps.provisioning',
    { antes: before.steps, despues: after.steps },
  );
  check(
    after.updatedAt === before.updatedAt,
    'el duplicado del resultado tardío reescribió la activación',
    { antes: before.updatedAt, despues: after.updatedAt },
  );
  await assertActivationProcessed(event.parsed.eventId, 'ProvisioningCompleted');

  return {
    activationId,
    status: after.status,
    lateStep: after.steps?.provisioning?.status,
  };
}

// -----------------------------------------------------------------------------
// Main
// -----------------------------------------------------------------------------

async function main() {
  console.log(`[idempotency-probe] API: ${API_URL}`);
  console.log(`[idempotency-probe] Kafka: ${KAFKA_BROKERS.join(',')}`);

  await waitForApi();
  await admin.connect();
  await producer.connect();
  await billingClient.connect();
  await provisioningClient.connect();
  await activationClient.connect();

  try {
    await assertProcessedEventIndexes();
    console.log(
      '[idempotency-probe] índices eventId único y TTL de 7 días OK (billing, provisioning, activation_api)',
    );

    console.log('[idempotency-probe] Escenario 1: duplicado del camino feliz');
    const happy = await probeHappyPath();
    console.log('[idempotency-probe] Escenario 1 OK');

    console.log('[idempotency-probe] Escenario 2: duplicado con simulateFailure=billing');
    const billingFailure = await probeBillingFailureDuplicate();
    console.log('[idempotency-probe] Escenario 2 OK');

    console.log(
      '[idempotency-probe] Escenario 3: duplicado con simulateFailure=provisioning',
    );
    const provisioningFailure = await probeProvisioningFailureDuplicate();
    console.log('[idempotency-probe] Escenario 3 OK');

    console.log('[idempotency-probe] Escenario 4: duplicado de ActivationFailed');
    const cancellation = await probeCancellationDuplicate(
      provisioningFailure.activationId,
    );
    console.log('[idempotency-probe] Escenario 4 OK');

    console.log(
      '[idempotency-probe] Escenario 5: duplicado de BillingAccountCreated y ProvisioningCompleted en el agregador',
    );
    const aggregatorHappy = await probeAggregatorHappyDuplicates(
      happy.activationId,
    );
    console.log('[idempotency-probe] Escenario 5 OK');

    console.log(
      '[idempotency-probe] Escenario 6: duplicado de ProvisioningFailed en el agregador',
    );
    const aggregatorFailure = await probeAggregatorFailureDuplicate(
      provisioningFailure.activationId,
    );
    console.log('[idempotency-probe] Escenario 6 OK');

    console.log(
      '[idempotency-probe] Escenario 7: duplicado de BillingAccountCancelled en el historial',
    );
    const aggregatorCancellation = await probeAggregatorCancellationDuplicate(
      provisioningFailure.activationId,
    );
    console.log('[idempotency-probe] Escenario 7 OK');

    console.log(
      '[idempotency-probe] Escenario 8: resultado tardío y su duplicado',
    );
    const aggregatorLate = await probeAggregatorLateResult(
      billingFailure.activationId,
    );
    console.log('[idempotency-probe] Escenario 8 OK');

    console.log(
      '\n[idempotency-probe] OK: idempotencia por eventId verificada (8 escenarios).',
    );
    console.log(
      JSON.stringify(
        {
          happy,
          billingFailure,
          provisioningFailure,
          cancellation,
          aggregatorHappy,
          aggregatorFailure,
          aggregatorCancellation,
          aggregatorLate,
        },
        null,
        2,
      ),
    );
  } finally {
    await producer.disconnect().catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
    await billingClient.close().catch(() => undefined);
    await provisioningClient.close().catch(() => undefined);
    await activationClient.close().catch(() => undefined);
  }
}

main().catch((error) => fail(String(error), error));
