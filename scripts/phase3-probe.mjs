// =============================================================================
// phase3-probe.mjs — Aceptación de Fase 3 (cierre de fase)
// =============================================================================
// Uso:
//   pnpm phase3:probe
//   API_URL=http://localhost:3000 pnpm phase3:probe
//
// Requiere el compose levantado:
//   docker compose up -d --build
//
// Qué comprueba (los tres escenarios son DIRIGIDOS: no reproducen el historial
// entero, así que son rápidos y funcionan igual en un stack limpio y en uno
// que ya tiene historia):
//
//   1. Una REENTREGA no duplica nada. Se republica el sobre original (mismo
//      eventId, misma key) de los tres eslabones de la cadena —
//      ActivationRequested, BillingAccountCreated y ActivationCompleted — y se
//      comprueba que no aparece una segunda cuenta, ni una segunda orden, ni un
//      segundo email, ni una segunda entrada en el historial, ni un segundo
//      evento en el log de CRM. Cada reentrega viene seguida de un CANARIO
//      (una activación real con el mismo customerId, o sea la misma key y la
//      misma partición): Kafka consume una partición en orden, así que cuando
//      los efectos del canario se ven, las reentregas ya fueron procesadas.
//      El canario es lo que hace la prueba concluyente: el offset confirmado
//      no alcanza, porque el consumidor confirma por lotes.
//
//   2. Un fallo TÉCNICO termina en <topic>.dlq con los headers x-dlq-*, no
//      queda marcado como procesado y NO bloquea la partición: un mensaje
//      válido publicado después, en la misma partición, se procesa normal.
//
//   3. Un fallo de NEGOCIO (simulateFailure) NO va a la DLQ: termina FAILED
//      con su evento de fallo y cero entradas en las DLQ.
//
// Qué NO cubre este probe (cada probe cubre una parte de la fase):
//   · pnpm smoke            → escenarios 1 y 2 de la demo (UI, email, compensación)
//   · pnpm ws:probe         → el canal WebSocket (CORS, orden de snapshots)
//   · pnpm idempotency:probe → los 8 escenarios de idempotencia, en detalle
//   · pnpm dlq:probe        → la DLQ de los 4 consumidores (incluido SMTP caído)
//   · pnpm crm:probe        → el replay de CRM (pesado: reprocesa todo el historial)
//
// La aceptación completa de Fase 3 es la SUMA de los probes. Este es el que
// resume el flujo completo en un comando rápido.
//
// Los topics están duplicados en libs/contracts/src/topics.ts y en
// docker/create-topics.sh: si cambian allá, hay que actualizarlos acá.
// =============================================================================

import { randomUUID } from 'node:crypto';
import { MongoClient } from 'mongodb';
import {
  countEvents,
  createProbeKit,
  findEvent,
} from './lib/probe-kit.mjs';

const API_URL = (process.env.API_URL ?? 'http://localhost:3000').replace(
  /\/$/,
  '',
);
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
const MAILPIT_URL = (process.env.MAILPIT_URL ?? 'http://localhost:8025').replace(
  /\/$/,
  '',
);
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
const CRM_MONGO_URI =
  process.env.CRM_MONGO_URI ??
  'mongodb://localhost:27017/crm_analytics?replicaSet=rs0&directConnection=true';

const TIMEOUT_MS = Number(process.env.PHASE3_PROBE_TIMEOUT_MS ?? 180_000);
const PLAN_ID = 'PHASE3-PROBE';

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
  crm: 'crm-analytics-svc',
};

const kit = createProbeKit({
  prefix: 'phase3-probe',
  apiUrl: API_URL,
  kafkaBrokers: KAFKA_BROKERS,
  timeoutMs: TIMEOUT_MS,
});
const { check, waitUntil } = kit;

// -----------------------------------------------------------------------------
// Mongo
// -----------------------------------------------------------------------------

const billingClient = new MongoClient(BILLING_MONGO_URI);
const provisioningClient = new MongoClient(PROVISIONING_MONGO_URI);
const activationClient = new MongoClient(ACTIVATION_MONGO_URI);
const notificationClient = new MongoClient(NOTIFICATION_MONGO_URI);
const crmClient = new MongoClient(CRM_MONGO_URI);

const billingDb = () => billingClient.db();
const provisioningDb = () => provisioningClient.db();
const activationDb = () => activationClient.db();
const notificationDb = () => notificationClient.db();
const crmDb = () => crmClient.db();

async function countProcessed(db, eventId) {
  return db.collection('processed_events').countDocuments({ eventId });
}

async function countEventLog(eventId) {
  return crmDb().collection('event_log').countDocuments({ eventId });
}

// -----------------------------------------------------------------------------
// Mailpit
// -----------------------------------------------------------------------------

// El destinatario es el mismo que arma notification-service.
function emailRecipient(customerId) {
  const normalized = customerId
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9._-]/g, '-');
  return `${normalized.length > 0 ? normalized : 'cliente'}@demo.local`;
}

async function searchEmails(recipient) {
  const query = encodeURIComponent(`to:"${recipient}"`);
  const response = await fetch(
    `${MAILPIT_URL}/api/v1/search?query=${query}`,
    { signal: AbortSignal.timeout(5_000) },
  );
  check(
    response.ok,
    `Mailpit respondió ${response.status} al buscar ${recipient}`,
  );
  const body = await response.json().catch(() => ({}));
  return body.messages ?? [];
}

// Los emails de una activación: el asunto lleva el activationId, así que se
// distinguen de los de las otras activaciones del mismo cliente.
function emailsOfActivation(messages, activationId) {
  return messages.filter((message) =>
    String(message.Subject ?? '').includes(activationId),
  );
}

// -----------------------------------------------------------------------------
// Estado de una activación
// -----------------------------------------------------------------------------

// Todos los mensajes de la activación en los 3 topics donde aparece.
//
// `exclude` deja afuera los mensajes que publicó el propio probe: cuando se
// reentrega un sobre, esa copia vive en el topic y contarla como "el
// consumidor publicó dos veces" sería un falso positivo. Lo que se quiere
// contar es lo que publicó el SERVICIO, no lo que publicó la prueba.
async function scanActivationTopics(activationId, exclude = new Set()) {
  const belongs = (c) =>
    c.parsed?.correlationId === activationId &&
    !exclude.has(`${c.topic}:${c.partition}:${c.offset}`);

  const [billing, provisioning, activation] = await Promise.all([
    kit.scanTopic(TOPICS.billing, belongs),
    kit.scanTopic(TOPICS.provisioning, belongs),
    kit.scanTopic(TOPICS.activation, belongs),
  ]);

  return { billing, provisioning, activation };
}

// La foto completa del efecto de una activación: topics, Mongo, historial y
// emails. Es lo que se compara antes y después de la reentrega.
async function readState(activationId, customerId, messages) {
  const activation = await kit.getActivation(activationId);
  const emails = await searchEmails(emailRecipient(customerId));

  return {
    status: activation?.status,
    historyLength: activation?.history?.length ?? 0,
    historyTypes: (activation?.history ?? []).map((h) => h.eventType),
    updatedAt: activation?.updatedAt,
    billingCreated: countEvents(
      messages.billing,
      activationId,
      'BillingAccountCreated',
    ),
    provisioningCompleted: countEvents(
      messages.provisioning,
      activationId,
      'ProvisioningCompleted',
    ),
    activationCompleted: countEvents(
      messages.activation,
      activationId,
      'ActivationCompleted',
    ),
    accounts: await billingDb()
      .collection('billing_accounts')
      .countDocuments({ activationId }),
    orders: await provisioningDb()
      .collection('provisioning_orders')
      .countDocuments({ activationId }),
    notifications: await notificationDb()
      .collection('notifications')
      .countDocuments({ activationId }),
    emails: emailsOfActivation(emails, activationId).length,
  };
}

// -----------------------------------------------------------------------------
// Escenario 1: una reentrega no duplica nada
// -----------------------------------------------------------------------------

async function probeDuplicateDoesNotDuplicate() {
  const startedAt = Date.now();
  const customerId = `phase3-dup-${Date.now()}`;
  const activationId = await kit.createActivation({
    customerId,
    planId: PLAN_ID,
  });
  await kit.waitForStatus(activationId, 'ACTIVE');

  const beforeMessages = await scanActivationTopics(activationId);
  const before = await readState(activationId, customerId, beforeMessages);

  check(
    before.status === 'ACTIVE',
    'la activación de prueba no terminó ACTIVE',
    before,
  );
  check(
    before.billingCreated === 1 &&
      before.provisioningCompleted === 1 &&
      before.activationCompleted === 1,
    'la cadena de la activación no tiene un evento de cada tipo',
    before,
  );
  check(
    before.accounts === 1 &&
      before.orders === 1 &&
      before.notifications === 1,
    'la activación no tiene 1 cuenta, 1 orden y 1 notificación',
    before,
  );
  check(
    before.emails === 1,
    `la activación tiene ${before.emails} emails en vez de 1`,
    before,
  );

  // Los tres sobres originales de la cadena.
  const requestedMessages = await kit.scanTopic(
    TOPICS.requested,
    (c) => c.parsed?.correlationId === activationId,
  );
  const requested = findEvent(
    requestedMessages,
    activationId,
    'ActivationRequested',
  );
  const billingCreated = findEvent(
    beforeMessages.billing,
    activationId,
    'BillingAccountCreated',
  );
  const provisioningCompleted = findEvent(
    beforeMessages.provisioning,
    activationId,
    'ProvisioningCompleted',
  );
  const activationCompleted = findEvent(
    beforeMessages.activation,
    activationId,
    'ActivationCompleted',
  );

  for (const [label, message] of [
    ['ActivationRequested', requested],
    ['BillingAccountCreated', billingCreated],
    ['ProvisioningCompleted', provisioningCompleted],
    ['ActivationCompleted', activationCompleted],
  ]) {
    check(
      message !== undefined,
      `no se encontró el sobre original de ${label}`,
      { activationId },
    );
  }

  // Las REENTREGAS: el mismo sobre, byte a byte (mismo eventId, misma key).
  // Es lo que hace Kafka cuando entrega dos veces el mismo mensaje.
  const reentregas = [
    { topic: TOPICS.requested, message: requested },
    { topic: TOPICS.billing, message: billingCreated },
    { topic: TOPICS.activation, message: activationCompleted },
  ];

  // Las copias que publica la prueba se marcan para no contarlas después como
  // si las hubiera publicado el servicio.
  const publicadasPorLaPrueba = new Set();

  for (const { topic, message } of reentregas) {
    const published = await kit.republishRaw(
      topic,
      message.key,
      message.value,
    );
    publicadasPorLaPrueba.add(
      `${topic}:${published.partition}:${published.offset}`,
    );
    console.log(
      `[phase3-probe] reentrega de ${message.parsed.eventType} (eventId=${message.parsed.eventId}) en ${topic}[${published.partition}] offset ${published.offset}`,
    );
  }

  // El CANARIO: una activación real con el MISMO customerId (misma key, misma
  // partición) creada DESPUÉS de las reentregas. Kafka consume una partición
  // en orden, así que cuando los efectos del canario están visibles, las
  // reentregas ya fueron procesadas. Sin esto, el probe solo probaría que el
  // offset se confirmó, y el offset se confirma por lotes.
  const canaryId = await kit.createActivation({
    customerId,
    planId: PLAN_ID,
  });
  await kit.waitForStatus(canaryId, 'ACTIVE');

  // El canario también prueba que las reentregas no bloquearon nada: si una
  // reentrega hubiera trabado la partición, el canario no habría terminado.
  await waitUntil(
    async () =>
      (await notificationDb()
        .collection('notifications')
        .countDocuments({
          activationId: canaryId,
          eventType: 'ActivationCompleted',
          status: 'SENT',
        })) === 1,
    TIMEOUT_MS,
    `que el canario ${canaryId} termine notificado`,
  );

  // CRM también tiene que haber pasado por las reentregas (las descarta por
  // el índice único eventId_unique) antes que por los eventos del canario.
  // Los eventos del canario están después de las reentregas en sus topics, así
  // que tenerlos en el log prueba que CRM ya pasó por las copias.
  const canaryTrace = await waitUntil(
    async () => {
      const docs = await crmDb()
        .collection('event_log')
        .find({ correlationId: canaryId })
        .toArray();
      const types = docs.map((d) => d.eventType);
      const completo =
        types.includes('ActivationRequested') &&
        types.includes('BillingAccountCreated') &&
        types.includes('ActivationCompleted');
      return completo ? docs : undefined;
    },
    TIMEOUT_MS,
    `que CRM registre la traza del canario ${canaryId}`,
  );

  // Ahora sí: las reentregas ya fueron procesadas por todos los consumidores.
  const afterMessages = await scanActivationTopics(
    activationId,
    publicadasPorLaPrueba,
  );
  const after = await readState(activationId, customerId, afterMessages);

  check(
    after.billingCreated === 1,
    'la reentrega volvió a publicar BillingAccountCreated',
    { antes: before.billingCreated, despues: after.billingCreated },
  );
  check(
    after.provisioningCompleted === 1,
    'la reentrega volvió a publicar ProvisioningCompleted',
    {
      antes: before.provisioningCompleted,
      despues: after.provisioningCompleted,
    },
  );
  check(
    after.activationCompleted === 1,
    'la reentrega volvió a publicar ActivationCompleted',
    { antes: before.activationCompleted, despues: after.activationCompleted },
  );
  check(
    after.accounts === 1 && after.orders === 1,
    'la reentrega duplicó la cuenta o la orden',
    { antes: before, despues: after },
  );
  check(
    after.notifications === 1,
    'la reentrega duplicó la notificación',
    { antes: before.notifications, despues: after.notifications },
  );
  check(
    after.emails === 1,
    `la reentrega mandó ${after.emails} emails en vez de 1`,
    { antes: before.emails, despues: after.emails },
  );
  check(
    after.historyLength === before.historyLength &&
      after.historyTypes.join('>') === before.historyTypes.join('>'),
    'la reentrega cambió el historial de la activación',
    { antes: before.historyTypes, despues: after.historyTypes },
  );
  check(
    after.updatedAt === before.updatedAt,
    'la reentrega reescribió la activación (cambió el updatedAt)',
    { antes: before.updatedAt, despues: after.updatedAt },
  );
  check(
    after.status === before.status,
    'la reentrega cambió el estado de la activación',
    { antes: before.status, despues: after.status },
  );

  // Un documento por eventId en processed_events (índice único).
  for (const [label, db, eventId] of [
    ['billing', billingDb(), requested.parsed.eventId],
    ['provisioning', provisioningDb(), requested.parsed.eventId],
    ['activation_api', activationDb(), billingCreated.parsed.eventId],
    ['activation_api', activationDb(), provisioningCompleted.parsed.eventId],
  ]) {
    const count = await countProcessed(db, eventId);
    check(
      count === 1,
      `${label}.processed_events tiene ${count} documentos para ${label === 'activation_api' ? eventId : 'el ActivationRequested'} (se esperaba 1)`,
      { eventId, count },
    );
  }

  // Y en el log de CRM tampoco puede haber dos filas del mismo evento.
  for (const [label, message] of [
    ['ActivationRequested', requested],
    ['BillingAccountCreated', billingCreated],
    ['ProvisioningCompleted', provisioningCompleted],
    ['ActivationCompleted', activationCompleted],
  ]) {
    const count = await countEventLog(message.parsed.eventId);
    check(
      count === 1,
      `crm_analytics.event_log tiene ${count} filas para ${label} (se esperaba 1)`,
      { eventId: message.parsed.eventId, count },
    );
  }

  return {
    activationId,
    canaryId,
    canaryTrace: canaryTrace.map((d) => d.eventType),
    reentregas: reentregas.length,
    duplicados: 0,
    emails: after.emails,
    historial: after.historyLength,
    ms: Date.now() - startedAt,
  };
}

// -----------------------------------------------------------------------------
// Escenario 2: un fallo técnico termina en la DLQ y no bloquea la partición
// -----------------------------------------------------------------------------

// Espera el mensaje de la DLQ de un eventId y un grupo. Se cuenta POR eventId
// (nunca por cantidad total de mensajes): un replay reprocesa el mismo poison
// y agrega otra copia a la DLQ con el mismo eventId.
async function waitForDlqMessage(dlqTopic, eventId, group, startedAt) {
  let found;
  await waitUntil(
    async () => {
      const matches = await kit.scanTopic(
        dlqTopic,
        (c) =>
          c.headers.eventId === eventId && c.headers.consumerGroup === group,
      );
      found = matches[0];
      return found;
    },
    TIMEOUT_MS,
    `${dlqTopic} reciba eventId=${eventId} del grupo ${group}`,
  );

  return { ...found, elapsedMs: Date.now() - startedAt };
}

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
    headers.originTopic === TOPICS.requested,
    `la DLQ ${dlqTopic} no apunta al topic de origen`,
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

async function probeTechnicalFailureGoesToDlq() {
  const startedAt = Date.now();
  const customerId = `phase3-dlq-${Date.now()}`;
  const poison = {
    eventId: `evt-${randomUUID()}`,
    eventType: 'ActivationRequested',
    version: 1,
    occurredAt: new Date().toISOString(),
    correlationId: `act-phase3-poison-${randomUUID().slice(0, 6)}`,
    customerId,
    source: 'phase3-probe',
    // planId no castea a string: el updateOne del efecto revienta DENTRO de
    // la transacción de runOnce. La transacción aborta, así que el eventId no
    // queda marcado como procesado.
    payload: { channel: 'web', planId: { poison: true }, simulateFailure: 'none' },
  };

  const published = await kit.publish(TOPICS.requested, customerId, poison);
  console.log(
    `[phase3-probe] mensaje envenenado publicado en ${TOPICS.requested}[${published.partition}] offset ${published.offset}`,
  );

  // Los dos grupos que consumen activation.requested tienen que mandarlo a la
  // DLQ: cada uno con sus headers.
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

  for (const [group, message] of [
    [GROUPS.billing, billingDlq],
    [GROUPS.provisioning, provisioningDlq],
  ]) {
    assertDlqHeaders(message, {
      eventId: poison.eventId,
      eventType: 'ActivationRequested',
      partition: published.partition,
      offset: published.offset,
      group,
      dlqTopic: DLQ.requested,
    });

    check(
      message.value === JSON.stringify(poison),
      `la DLQ de ${group} no conservó el contenido del mensaje original`,
      { dlq: message.value, original: JSON.stringify(poison) },
    );
    check(
      message.key === customerId,
      `la DLQ de ${group} no conservó la key original`,
    );
    check(
      message.elapsedMs >= MIN_RETRY_MS,
      `la DLQ de ${group} apareció en ${message.elapsedMs} ms: no se respetaron las esperas 1s/2s/4s`,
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

  // Un mensaje VÁLIDO después, en la misma partición (misma key), se procesa:
  // la partición no quedó bloqueada.
  const activationId = await kit.createActivation({
    customerId,
    planId: PLAN_ID,
  });
  await kit.waitForStatus(activationId, 'ACTIVE');

  const validMessages = await kit.scanTopic(
    TOPICS.requested,
    (c) => c.parsed?.correlationId === activationId,
  );
  const valid = findEvent(validMessages, activationId, 'ActivationRequested');

  check(
    valid !== undefined && valid.partition === published.partition,
    'la activación válida no cayó en la misma partición que el envenenado: no prueba que la partición siguió',
    {
      particionEnvenenada: published.partition,
      particionValida: valid?.partition,
    },
  );
  check(
    (await kit.scanTopic(DLQ.requested, (c) => c.parsed?.correlationId === activationId))
      .length === 0,
    'la activación válida posterior terminó en la DLQ',
  );

  return {
    poisonEventId: poison.eventId,
    partition: published.partition,
    offset: published.offset,
    billingDlqMs: billingDlq.elapsedMs,
    provisioningDlqMs: provisioningDlq.elapsedMs,
    reason: billingDlq.headers.reason,
    activationId,
    ms: Date.now() - startedAt,
  };
}

// -----------------------------------------------------------------------------
// Escenario 3: un fallo de negocio no va a la DLQ
// -----------------------------------------------------------------------------

async function probeBusinessFailureDoesNotReachDlq() {
  const startedAt = Date.now();
  const customerId = `phase3-biz-${Date.now()}`;
  const activationId = await kit.createActivation({
    customerId,
    planId: PLAN_ID,
    simulateFailure: 'billing',
  });
  await kit.waitForStatus(activationId, 'FAILED');

  const billingMessages = await kit.scanTopic(
    TOPICS.billing,
    (c) => c.parsed?.correlationId === activationId,
  );
  check(
    countEvents(billingMessages, activationId, 'BillingFailed') === 1,
    'el fallo de negocio no publicó exactamente un BillingFailed',
    { activationId },
  );

  // Cero entradas en las DLQ para esta activación. Las cuatro DLQ se leen en
  // paralelo: son cuatro escaneos cortos y no hace falta esperarlos en fila.
  const dlqMatches = await Promise.all(
    Object.values(DLQ).map(async (dlqTopic) => ({
      dlqTopic,
      matches: await kit.scanTopic(
        dlqTopic,
        (c) => c.parsed?.correlationId === activationId,
      ),
    })),
  );

  for (const { dlqTopic, matches } of dlqMatches) {
    check(
      matches.length === 0,
      `un fallo de negocio (${activationId}) terminó en ${dlqTopic}`,
      matches.map((m) => m.headers),
    );
  }

  return {
    activationId,
    billingFailed: 1,
    dlqEntries: 0,
    ms: Date.now() - startedAt,
  };
}

// -----------------------------------------------------------------------------
// Main
// -----------------------------------------------------------------------------

async function main() {
  console.log(`[phase3-probe] API: ${API_URL}`);
  console.log(`[phase3-probe] Kafka: ${KAFKA_BROKERS.join(',')}`);
  console.log(`[phase3-probe] Mongo: ${BILLING_MONGO_URI}`);

  await kit.waitForApi();
  await kit.admin.connect();
  await kit.producer.connect();
  await billingClient.connect();
  await provisioningClient.connect();
  await activationClient.connect();
  await notificationClient.connect();
  await crmClient.connect();

  const resumen = [];

  try {
    console.log(
      '[phase3-probe] Escenario 1: una reentrega no duplica cuenta, orden, email ni historial',
    );
    const duplicado = await probeDuplicateDoesNotDuplicate();
    resumen.push({
      escenario: '1. reentrega sin duplicados',
      ms: duplicado.ms,
    });
    console.log(
      `[phase3-probe] Escenario 1 OK (${duplicado.ms} ms): ${duplicado.reentregas} reentregas sobre ${duplicado.activationId}, 0 duplicados`,
    );

    console.log(
      '[phase3-probe] Escenario 2: un fallo técnico termina en la DLQ sin bloquear la partición',
    );
    const dlq = await probeTechnicalFailureGoesToDlq();
    resumen.push({ escenario: '2. fallo técnico -> DLQ', ms: dlq.ms });
    console.log(
      `[phase3-probe] Escenario 2 OK (${dlq.ms} ms): DLQ de billing en ${dlq.billingDlqMs} ms y de provisioning en ${dlq.provisioningDlqMs} ms; la partición ${dlq.partition} siguió`,
    );

    console.log(
      '[phase3-probe] Escenario 3: un fallo de negocio no va a la DLQ',
    );
    const negocio = await probeBusinessFailureDoesNotReachDlq();
    resumen.push({ escenario: '3. fallo de negocio sin DLQ', ms: negocio.ms });
    console.log(
      `[phase3-probe] Escenario 3 OK (${negocio.ms} ms): ${negocio.activationId} FAILED y 0 entradas en las DLQ`,
    );

    const total = resumen.reduce((sum, r) => sum + r.ms, 0);
    console.log('\n[phase3-probe] Resumen:');
    for (const r of resumen) {
      console.log(
        `[phase3-probe]   ${r.escenario.padEnd(30)} ${String(r.ms).padStart(7)} ms  OK`,
      );
    }
    console.log(
      `[phase3-probe]   ${'total'.padEnd(30)} ${String(total).padStart(7)} ms`,
    );
    console.log(
      '\n[phase3-probe] OK: aceptación de Fase 3 verificada (3 escenarios).',
    );
    console.log(
      JSON.stringify({ duplicado, dlq, negocio, totalMs: total }, null, 2),
    );
  } finally {
    await kit.producer.disconnect().catch(() => undefined);
    await kit.admin.disconnect().catch(() => undefined);
    await billingClient.close().catch(() => undefined);
    await provisioningClient.close().catch(() => undefined);
    await activationClient.close().catch(() => undefined);
    await notificationClient.close().catch(() => undefined);
    await crmClient.close().catch(() => undefined);
  }
}

main().catch((error) => kit.fail(String(error), error));
