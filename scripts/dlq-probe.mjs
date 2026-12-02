// =============================================================================
// dlq-probe.mjs — Verifica reintentos con backoff y DLQ (Fase 3, incremento 3)
// =============================================================================
// Uso:
//   pnpm dlq:probe
//   API_URL=http://localhost:3000 pnpm dlq:probe
//
// Requiere el compose levantado:
//   docker compose up -d --build
//
// Qué comprueba:
//   1. Fallo TÉCNICO en billing y provisioning: un ActivationRequested con un
//      planId que no se puede castear revienta dentro de la transacción de
//      runOnce. Se esperan 3 reintentos (esperas ~1s/2s/4s = 4 intentos), el
//      mensaje original en activation.requested.dlq con los headers x-dlq-*, y
//      que el eventId NO quede en processed_events (la transacción abortó).
//   2. La partición no queda bloqueada: los grupos confirman el offset del
//      mensaje envenenado y una activación válida publicada después, con la
//      misma key (misma partición), termina ACTIVE.
//   3. Fallo TÉCNICO en activation-api: un BillingFailed con correlationId que
//      no es string revienta dentro de la transacción de la saga; va a
//      billing.events.dlq, no queda en processed_events y un evento válido
//      posterior se procesa normalmente.
//   4. Fallo TÉCNICO en notification: con Mailpit detenido, el envío SMTP falla,
//      el guard reintenta y el ActivationCompleted termina en
//      activation.events.dlq, con la notificación en FAILED. Al volver Mailpit,
//      re-publicar el mensaje de la DLQ retoma la notificación y la manda.
//   5. Los fallos de NEGOCIO (simulateFailure=billing/provisioning) NO generan
//      entradas en la DLQ: terminan FAILED con su evento de fallo publicado.
//
// El escenario 4 detiene y vuelve a levantar Mailpit (`docker compose stop/start
// mailpit`), por eso el probe tiene que correr desde la raíz del repo.
//
// Los topics están duplicados en libs/contracts/src/topics.ts y en
// docker/create-topics.sh: si cambian allá, hay que actualizarlos acá.
// =============================================================================

import { randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { createConnection } from 'node:net';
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
const NOTIFICATION_MONGO_URI =
  process.env.NOTIFICATION_MONGO_URI ??
  'mongodb://localhost:27017/notification?replicaSet=rs0&directConnection=true';
const MAILPIT_URL = (process.env.MAILPIT_URL ?? 'http://localhost:8025').replace(
  /\/$/,
  '',
);
const TIMEOUT_MS = Number(process.env.DLQ_PROBE_TIMEOUT_MS ?? 120_000);
const POLL_MS = 500;
const PLAN_ID = 'DLQ-PROBE';

// 3 reintentos con espera 1s/2s/4s: la DLQ no puede aparecer antes de 7 s.
const MIN_RETRY_MS = 7_000;
const EXPECTED_ATTEMPTS = '4';

const TOPICS = {
  requested: 'activation.requested',
  billing: 'billing.events',
  provisioning: 'provisioning.events',
  activation: 'activation.events',
};

const DLQ = {
  requested: `${TOPICS.requested}.dlq`,
  billing: `${TOPICS.billing}.dlq`,
  provisioning: `${TOPICS.provisioning}.dlq`,
  activation: `${TOPICS.activation}.dlq`,
};

const GROUPS = {
  billing: 'billing-svc',
  provisioning: 'provisioning-svc',
  activation: 'activation-api',
  notification: 'notification-svc',
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function fail(message, details) {
  console.error(`\n[dlq-probe] ERROR: ${message}`);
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
    const value = await predicate();
    if (value) return value;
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
  return waitUntil(
    async () => {
      const activation = await getActivation(activationId);
      return activation?.status === status ? activation : undefined;
    },
    TIMEOUT_MS,
    `la activación ${activationId} llegue a ${status}`,
  );
}

// -----------------------------------------------------------------------------
// Kafka
// -----------------------------------------------------------------------------

const kafka = new Kafka({
  clientId: 'dlq-probe',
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
    groupId: `dlq-probe-scan-${randomUUID()}`,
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

// Espera un mensaje en la DLQ con ese eventId y ese grupo. Devuelve el mensaje
// y cuánto tardó en aparecer desde `startedAt`.
async function waitForDlqMessage(dlqTopic, eventId, group, startedAt) {
  let found;
  await waitUntil(
    async () => {
      const matches = await scanTopic(
        dlqTopic,
        (c) => c.headers.eventId === eventId && c.headers.consumerGroup === group,
      );
      found = matches[0];
      return found;
    },
    TIMEOUT_MS,
    `${dlqTopic} reciba eventId=${eventId} del grupo ${group}`,
  );

  return { ...found, elapsedMs: Date.now() - startedAt };
}

// Igual que waitForDlqMessage, pero cuando el eventId no se conoce de antemano
// (los eventos de la saga los publica activation-api).
async function waitForDlqEvent(dlqTopic, predicate, label) {
  let found;
  await waitUntil(
    async () => {
      const matches = await scanTopic(dlqTopic, predicate);
      found = matches[0];
      return found;
    },
    TIMEOUT_MS,
    label,
  );

  return found;
}

async function waitForCommittedOffset(groupId, topic, partition, atLeast) {
  await waitUntil(
    async () => {
      const entries = await admin.fetchOffsets({ groupId, topics: [topic] });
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
const notificationClient = new MongoClient(NOTIFICATION_MONGO_URI);

function billingDb() {
  return billingClient.db();
}

function provisioningDb() {
  return provisioningClient.db();
}

function activationDb() {
  return activationClient.db();
}

function notificationDb() {
  return notificationClient.db();
}

async function countProcessed(db, eventId) {
  return db.collection('processed_events').countDocuments({ eventId });
}

async function findNotification(activationId, eventType) {
  return notificationDb()
    .collection('notifications')
    .findOne({ activationId, eventType });
}

async function waitForNotification(activationId, eventType, status) {
  return waitUntil(
    async () => {
      const notification = await findNotification(activationId, eventType);
      return notification?.status === status ? notification : undefined;
    },
    TIMEOUT_MS,
    `la notificación ${eventType} de ${activationId} llegue a ${status}`,
  );
}

// -----------------------------------------------------------------------------
// Mailpit
// -----------------------------------------------------------------------------

function dockerCompose(...args) {
  execFileSync('docker', ['compose', ...args], {
    stdio: 'ignore',
    // En Windows `docker` es un .exe: sin shell, pero con el cwd del repo.
    windowsHide: true,
  });
}

async function mailpitIsUp() {
  try {
    const response = await fetch(`${MAILPIT_URL}/api/v1/messages?limit=1`, {
      signal: AbortSignal.timeout(2_000),
    });
    return response.ok;
  } catch {
    return false;
  }
}

async function waitForMailpit(up, label) {
  await waitUntil(
    async () => (await mailpitIsUp()) === up,
    TIMEOUT_MS,
    `${label} (Mailpit ${up ? 'arriba' : 'abajo'})`,
  );
}

// La API de Mailpit puede responder antes que el listener SMTP: esperar el
// puerto evita que el primer envío del reproceso falle por carrera.
async function waitForSmtp() {
  await waitUntil(
    () =>
      new Promise((resolve) => {
        const socket = createConnection({ host: 'localhost', port: 1025 });
        const done = (open) => {
          socket.destroy();
          resolve(open);
        };
        socket.setTimeout(1_000);
        socket.once('connect', () => done(true));
        socket.once('error', () => done(false));
        socket.once('timeout', () => done(false));
      }),
    TIMEOUT_MS,
    'el listener SMTP de Mailpit (localhost:1025)',
  );
}

// Cantidad de emails entregados a ese destinatario.
async function countEmailsTo(recipient) {
  const response = await fetch(
    `${MAILPIT_URL}/api/v1/search?query=${encodeURIComponent(`to:${recipient}`)}`,
    { signal: AbortSignal.timeout(5_000) },
  );
  check(response.ok, `Mailpit respondió ${response.status} al buscar ${recipient}`);
  const body = await response.json();
  return body.messages?.length ?? 0;
}

// -----------------------------------------------------------------------------
// Escenarios
// -----------------------------------------------------------------------------

function buildEnvelope({ eventType, correlationId, customerId, payload }) {
  return {
    eventId: `evt-${randomUUID()}`,
    eventType,
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId,
    customerId,
    source: 'dlq-probe',
    payload,
  };
}

// Comprueba los headers de la DLQ: motivo, origen, partición, offset, grupo.
function assertDlqHeaders(message, { eventId, eventType, partition, offset, group, dlqTopic }) {
  const headers = message.headers;

  check(
    headers.eventId === eventId,
    `la DLQ ${dlqTopic} no tiene el eventId esperado`,
    headers,
  );
  check(
    headers.eventType === eventType,
    `la DLQ ${dlqTopic} no tiene el eventType esperado`,
    headers,
  );
  check(
    headers.originPartition === String(partition),
    `la DLQ ${dlqTopic} no tiene la partición de origen (${partition})`,
    headers,
  );
  check(
    headers.originOffset === String(offset),
    `la DLQ ${dlqTopic} no tiene el offset de origen (${offset})`,
    headers,
  );
  check(
    headers.consumerGroup === group,
    `la DLQ ${dlqTopic} no dice qué grupo falló (${group})`,
    headers,
  );
  check(
    headers.attempts === EXPECTED_ATTEMPTS,
    `la DLQ ${dlqTopic} no registra ${EXPECTED_ATTEMPTS} intentos`,
    headers,
  );
  check(
    typeof headers.reason === 'string' && headers.reason.length > 0,
    `la DLQ ${dlqTopic} no tiene motivo`,
    headers,
  );
  check(
    typeof headers.failedAt === 'string' &&
      !Number.isNaN(Date.parse(headers.failedAt)),
    `la DLQ ${dlqTopic} no tiene fecha de fallo válida`,
    headers,
  );
}

async function probeTechnicalFailureInServices() {
  const customerId = `probe-dlq-${Date.now()}`;
  const poisonActivationId = `act-poison-${randomUUID().slice(0, 6)}`;

  // planId no castea a string: el updateOne del efecto revienta DENTRO de la
  // transacción de runOnce, después de insertar el eventId. La transacción
  // aborta, así que el evento no queda marcado como procesado.
  const poison = buildEnvelope({
    eventType: 'ActivationRequested',
    correlationId: poisonActivationId,
    customerId,
    payload: { channel: 'web', planId: { poison: true }, simulateFailure: 'none' },
  });

  const startedAt = Date.now();
  const published = await publish(TOPICS.requested, customerId, poison);
  console.log(
    `[dlq-probe] mensaje envenenado publicado en ${TOPICS.requested}[${published.partition}] offset ${published.offset}`,
  );

  const billingDlq = await waitForDlqMessage(
    DLQ.requested,
    poison.eventId,
    GROUPS.billing,
    startedAt,
  );
  const provisioningDlq = await waitForDlqMessage(
    DLQ.requested,
    poison.eventId,
    GROUPS.provisioning,
    startedAt,
  );

  for (const [label, message] of [
    ['billing', billingDlq],
    ['provisioning', provisioningDlq],
  ]) {
    assertDlqHeaders(message, {
      eventId: poison.eventId,
      eventType: 'ActivationRequested',
      partition: published.partition,
      offset: published.offset,
      group: label === 'billing' ? GROUPS.billing : GROUPS.provisioning,
      dlqTopic: DLQ.requested,
    });

    check(
      message.headers.originTopic === TOPICS.requested,
      `la DLQ de ${label} no apunta al topic de origen`,
      message.headers,
    );
    check(
      message.value === JSON.stringify(poison),
      `la DLQ de ${label} no conservó el contenido del mensaje original`,
      { dlq: message.value, original: JSON.stringify(poison) },
    );
    check(
      message.key === customerId,
      `la DLQ de ${label} no conservó la key original`,
    );
    check(
      message.elapsedMs >= MIN_RETRY_MS,
      `la DLQ de ${label} apareció en ${message.elapsedMs} ms: no se respetaron las esperas 1s/2s/4s`,
      { elapsedMs: message.elapsedMs },
    );
  }

  // La transacción abortó: el eventId NO quedó marcado como procesado.
  check(
    (await countProcessed(billingDb(), poison.eventId)) === 0,
    'billing marcó como procesado un mensaje que terminó en la DLQ',
  );
  check(
    (await countProcessed(provisioningDb(), poison.eventId)) === 0,
    'provisioning marcó como procesado un mensaje que terminó en la DLQ',
  );

  // El offset se confirma: el mensaje no se queda reprocesándose para siempre.
  await waitForCommittedOffset(
    GROUPS.billing,
    TOPICS.requested,
    published.partition,
    published.offset + 1,
  );
  await waitForCommittedOffset(
    GROUPS.provisioning,
    TOPICS.requested,
    published.partition,
    published.offset + 1,
  );

  // Misma key = misma partición: si esto termina ACTIVE, la partición siguió.
  const activationId = await createActivation({ customerId });
  await waitForStatus(activationId, 'ACTIVE');

  const validEnvelope = await waitUntil(
    async () => {
      const matches = await scanTopic(TOPICS.requested, (c) =>
        isEvent(c, activationId, 'ActivationRequested'),
      );
      return matches[0];
    },
    TIMEOUT_MS,
    `el ActivationRequested válido de ${activationId}`,
  );

  check(
    validEnvelope.partition === published.partition,
    'la activación válida no cayó en la misma partición: no prueba que la partición siguió',
    { particionEnvenenada: published.partition, particionValida: validEnvelope.partition },
  );
  check(
    (await scanTopic(DLQ.requested, (c) => c.parsed?.correlationId === activationId))
      .length === 0,
    'la activación válida posterior terminó en la DLQ',
  );

  return {
    customerId,
    poisonEventId: poison.eventId,
    partition: published.partition,
    offset: published.offset,
    billingDlqMs: billingDlq.elapsedMs,
    provisioningDlqMs: provisioningDlq.elapsedMs,
    billingReason: billingDlq.headers.reason,
    provisioningReason: provisioningDlq.headers.reason,
    activationId,
  };
}

async function probeTechnicalFailureInAggregator(activationId, customerId) {
  // correlationId no es string: el filtro por _id de la saga revienta dentro de
  // la transacción de runOnce.
  const poison = buildEnvelope({
    eventType: 'BillingFailed',
    correlationId: { poison: true },
    customerId,
    payload: { reason: 'dlq-probe' },
  });

  const startedAt = Date.now();
  const published = await publish(TOPICS.billing, customerId, poison);
  console.log(
    `[dlq-probe] mensaje envenenado publicado en ${TOPICS.billing}[${published.partition}] offset ${published.offset}`,
  );

  const dlqMessage = await waitForDlqMessage(
    DLQ.billing,
    poison.eventId,
    GROUPS.activation,
    startedAt,
  );

  assertDlqHeaders(dlqMessage, {
    eventId: poison.eventId,
    eventType: 'BillingFailed',
    partition: published.partition,
    offset: published.offset,
    group: GROUPS.activation,
    dlqTopic: DLQ.billing,
  });
  check(
    dlqMessage.headers.originTopic === TOPICS.billing,
    'la DLQ del agregador no apunta a billing.events',
    dlqMessage.headers,
  );
  check(
    dlqMessage.elapsedMs >= MIN_RETRY_MS,
    `la DLQ del agregador apareció en ${dlqMessage.elapsedMs} ms: no se respetaron las esperas`,
    { elapsedMs: dlqMessage.elapsedMs },
  );

  check(
    (await countProcessed(activationDb(), poison.eventId)) === 0,
    'activation_api marcó como procesado un mensaje que terminó en la DLQ',
  );
  check(
    (await getActivation(activationId))?.status === 'ACTIVE',
    'el mensaje envenenado cambió el estado de la activación',
  );

  await waitForCommittedOffset(
    GROUPS.activation,
    TOPICS.billing,
    published.partition,
    published.offset + 1,
  );

  // Un evento válido en la misma partición se procesa: la partición siguió.
  const before = await getActivation(activationId);
  const valid = buildEnvelope({
    eventType: 'BillingAccountCreated',
    correlationId: activationId,
    customerId,
    payload: { billingAccountId: `bil-${activationId}`, planId: PLAN_ID },
  });
  const validPublished = await publish(TOPICS.billing, customerId, valid);

  await waitUntil(
    async () => (await countProcessed(activationDb(), valid.eventId)) === 1,
    TIMEOUT_MS,
    `que activation_api procese el evento válido posterior (${valid.eventId})`,
  );

  const after = await getActivation(activationId);
  check(
    after.history.length === before.history.length + 1,
    'el evento válido posterior no se registró en el historial',
    { antes: before.history.length, despues: after.history.length },
  );
  check(
    validPublished.partition === published.partition,
    'el evento válido no cayó en la misma partición que el envenenado',
  );

  return {
    poisonEventId: poison.eventId,
    partition: published.partition,
    offset: published.offset,
    dlqMs: dlqMessage.elapsedMs,
    reason: dlqMessage.headers.reason,
  };
}

async function probeBusinessFailuresDoNotReachDlq() {
  const billingCustomer = `probe-dlq-biz-billing-${Date.now()}`;
  const billingActivation = await createActivation({
    customerId: billingCustomer,
    simulateFailure: 'billing',
  });
  await waitForStatus(billingActivation, 'FAILED');

  const provisioningCustomer = `probe-dlq-biz-provisioning-${Date.now()}`;
  const provisioningActivation = await createActivation({
    customerId: provisioningCustomer,
    simulateFailure: 'provisioning',
  });
  await waitForStatus(provisioningActivation, 'FAILED');

  await waitUntil(
    async () =>
      (await countEvents(TOPICS.billing, billingActivation, 'BillingFailed')) === 1,
    TIMEOUT_MS,
    'el BillingFailed del fallo simulado',
  );
  await waitUntil(
    async () =>
      (await countEvents(
        TOPICS.provisioning,
        provisioningActivation,
        'ProvisioningFailed',
      )) === 1,
    TIMEOUT_MS,
    'el ProvisioningFailed del fallo simulado',
  );

  for (const [topic, activationId] of [
    [DLQ.requested, billingActivation],
    [DLQ.requested, provisioningActivation],
    [DLQ.activation, billingActivation],
    [DLQ.activation, provisioningActivation],
  ]) {
    const matches = await scanTopic(
      topic,
      (c) => c.parsed?.correlationId === activationId,
    );
    check(
      matches.length === 0,
      `un fallo de negocio (${activationId}) terminó en ${topic}`,
      matches.map((m) => m.headers),
    );
  }

  return {
    billingActivation,
    provisioningActivation,
    dlqEntries: 0,
  };
}

// Escenario 4: notification-service con Mailpit caído. El envío SMTP es el
// fallo técnico real; después se re-publica el mensaje de la DLQ y se comprueba
// que la notificación FAILED se retoma y se manda.
async function probeNotificationSmtpFailure() {
  const customerId = `probe-dlq-mail-${Date.now()}`;
  const recipient = `${customerId}@demo.local`;

  console.log('[dlq-probe] deteniendo mailpit para forzar el fallo de SMTP');
  dockerCompose('stop', 'mailpit');
  await waitForMailpit(false, 'esperando que Mailpit se detenga');

  const startedAt = Date.now();
  const activationId = await createActivation({ customerId });
  // La activación no depende del email: termina ACTIVE igual.
  await waitForStatus(activationId, 'ACTIVE');

  const dlqMessage = await waitForDlqEvent(
    DLQ.activation,
    (c) =>
      c.headers.consumerGroup === GROUPS.notification &&
      c.parsed?.correlationId === activationId &&
      c.parsed?.eventType === 'ActivationCompleted',
    `activation.events.dlq reciba el ActivationCompleted de ${activationId} (grupo ${GROUPS.notification})`,
  );
  const dlqMs = Date.now() - startedAt;

  check(
    dlqMessage.headers.eventType === 'ActivationCompleted',
    'la DLQ de notification no registra el eventType',
    dlqMessage.headers,
  );
  check(
    dlqMessage.headers.originTopic === TOPICS.activation,
    'la DLQ de notification no apunta a activation.events',
    dlqMessage.headers,
  );
  check(
    dlqMessage.headers.attempts === EXPECTED_ATTEMPTS,
    `la DLQ de notification no registra ${EXPECTED_ATTEMPTS} intentos`,
    dlqMessage.headers,
  );
  check(
    typeof dlqMessage.headers.reason === 'string' &&
      dlqMessage.headers.reason.length > 0,
    'la DLQ de notification no tiene motivo',
    dlqMessage.headers,
  );
  check(
    dlqMs >= MIN_RETRY_MS,
    `la DLQ de notification apareció en ${dlqMs} ms: no se respetaron las esperas`,
    { dlqMs },
  );

  // La notificación quedó registrada y auditable: FAILED, no SENT.
  const failed = await waitForNotification(
    activationId,
    'ActivationCompleted',
    'FAILED',
  );
  check(
    typeof failed.error === 'string' && failed.error.length > 0,
    'la notificación FAILED no guardó el error del envío',
    failed,
  );

  // Vuelve Mailpit y se reprocesa el mensaje de la DLQ: la notificación se
  // retoma (mismo _id, sin chocar con el índice único) y se manda una vez.
  console.log('[dlq-probe] levantando mailpit y reprocesando el mensaje de la DLQ');
  dockerCompose('start', 'mailpit');
  await waitForMailpit(true, 'esperando que Mailpit vuelva');
  await waitForSmtp();

  await publish(
    TOPICS.activation,
    dlqMessage.key,
    JSON.parse(dlqMessage.value),
  );

  const sent = await waitForNotification(
    activationId,
    'ActivationCompleted',
    'SENT',
  );
  check(
    sent._id.equals(failed._id),
    'el reproceso creó otra notificación en vez de retomar la existente',
    { original: String(failed._id), reprocesada: String(sent._id) },
  );

  const emails = await waitUntil(
    async () => {
      const count = await countEmailsTo(recipient);
      return count > 0 ? count : undefined;
    },
    TIMEOUT_MS,
    `el email de la notificación retomada (${recipient})`,
  );
  check(
    emails === 1,
    `el reproceso mandó ${emails} emails en vez de uno`,
    { recipient },
  );

  // Un mensaje válido después del fallo se procesa normalmente.
  const nextCustomerId = `${customerId}-ok`;
  const nextActivationId = await createActivation({
    customerId: nextCustomerId,
  });
  await waitForStatus(nextActivationId, 'ACTIVE');
  await waitForNotification(nextActivationId, 'ActivationCompleted', 'SENT');

  const nextEmails = await waitUntil(
    async () => {
      const count = await countEmailsTo(`${nextCustomerId}@demo.local`);
      return count > 0 ? count : undefined;
    },
    TIMEOUT_MS,
    `el email de la activación posterior (${nextActivationId})`,
  );
  check(
    nextEmails === 1,
    `la activación posterior mandó ${nextEmails} emails en vez de uno`,
  );

  return {
    activationId,
    dlqMs,
    attempts: dlqMessage.headers.attempts,
    reason: dlqMessage.headers.reason,
    notificationError: failed.error,
    resumedNotificationId: String(sent._id),
    emails,
    nextActivationId,
    nextEmails,
  };
}

// -----------------------------------------------------------------------------
// Main
// -----------------------------------------------------------------------------
async function main() {
  console.log(`[dlq-probe] API: ${API_URL}`);
  console.log(`[dlq-probe] Kafka: ${KAFKA_BROKERS.join(',')}`);

  await waitForApi();
  await admin.connect();
  await producer.connect();
  await billingClient.connect();
  await provisioningClient.connect();
  await activationClient.connect();
  await notificationClient.connect();

  try {
    console.log(
      '[dlq-probe] Escenario 1: fallo técnico en billing y provisioning (transaction rollback + DLQ)',
    );
    const services = await probeTechnicalFailureInServices();
    console.log(
      `[dlq-probe] Escenario 1 OK: DLQ de billing en ${services.billingDlqMs} ms, de provisioning en ${services.provisioningDlqMs} ms, activación válida posterior ${services.activationId} ACTIVE`,
    );

    console.log(
      '[dlq-probe] Escenario 2: fallo técnico en activation-api (DLQ y partición que sigue)',
    );
    const aggregator = await probeTechnicalFailureInAggregator(
      services.activationId,
      services.customerId,
    );
    console.log(
      `[dlq-probe] Escenario 2 OK: DLQ en ${aggregator.dlqMs} ms`,
    );

    console.log(
      '[dlq-probe] Escenario 3: simulateFailure no genera entradas en la DLQ',
    );
    const business = await probeBusinessFailuresDoNotReachDlq();
    console.log('[dlq-probe] Escenario 3 OK');

    console.log(
      '[dlq-probe] Escenario 4: fallo de SMTP en notification (DLQ y reproceso desde la DLQ)',
    );
    const notification = await probeNotificationSmtpFailure();
    console.log(
      `[dlq-probe] Escenario 4 OK: DLQ en ${notification.dlqMs} ms y notificación ${notification.resumedNotificationId} enviada al reprocesar`,
    );

    console.log(
      '\n[dlq-probe] OK: reintentos con backoff y DLQ verificados (4 escenarios).',
    );
    console.log(
      JSON.stringify({ services, aggregator, business, notification }, null, 2),
    );
  } finally {
    // Si el escenario 4 falló con Mailpit detenido, dejarlo arriba: el resto de
    // la demo (y `pnpm smoke`) lo necesita.
    try {
      dockerCompose('start', 'mailpit');
    } catch {
      console.error(
        '[dlq-probe] AVISO: no se pudo volver a levantar mailpit; ejecutar `docker compose start mailpit`',
      );
    }
    await producer.disconnect().catch(() => undefined);
    await admin.disconnect().catch(() => undefined);
    await billingClient.close().catch(() => undefined);
    await provisioningClient.close().catch(() => undefined);
    await activationClient.close().catch(() => undefined);
    await notificationClient.close().catch(() => undefined);
  }
}

main().catch((error) => fail(String(error), error));
