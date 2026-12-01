// =============================================================================
// smoke-test.mjs — Prueba de aceptación de la Fase 2
// =============================================================================
// Uso:
//   pnpm smoke
//   API_URL=http://localhost:3000 MAILPIT_URL=http://localhost:8025 pnpm smoke
//   UI_URL=http://localhost:5173 pnpm smoke
//   SMOKE_SKIP_UI=1 pnpm smoke        (desarrollo local sin el container demo-ui)
//
// Requiere el compose levantado:
//   docker compose up -d --build
//
// Qué comprueba:
//   RNF-01: la UI compilada se sirve en :5173 (bundle de Vite, no el dev server).
//
//   Escenario 1 — camino feliz:
//     - POST /activations responde 202 con PENDING (RF-02).
//     - Termina ACTIVE con billing y provisioning OK (RF-04, RF-05).
//     - Historial: ActivationRequested -> BillingAccountCreated ->
//       ProvisioningCompleted -> ActivationCompleted.
//     - Email de bienvenida en Mailpit, una sola vez (RF-07).
//
//   Escenario 2 — fallo y compensación:
//     - simulateFailure=provisioning termina FAILED con provisioning FAILED.
//     - Historial: ProvisioningFailed -> ActivationFailed -> BillingAccountCancelled.
//     - La compensación se EXIGE: provisioning espera 1-3 s antes de fallar y
//       billing crea la cuenta sin demora, así que la cuenta existe y se anula.
//     - Email de error en Mailpit con planId, servicio que falló y motivo.
//
// No consulta Mongo: eso acoplaría el script al CLI de Docker. La cuenta
// CANCELLED se verifica a mano con mongosh.
// =============================================================================

const API_URL = (process.env.API_URL ?? "http://localhost:3000").replace(/\/$/, "");
const MAILPIT_URL = (process.env.MAILPIT_URL ?? "http://localhost:8025").replace(/\/$/, "");
const UI_URL = (process.env.UI_URL ?? "http://localhost:5173").replace(/\/$/, "");
const SKIP_UI = process.env.SMOKE_SKIP_UI === "1";

// 60 s: en un arranque en frío Kafka puede tardar ~20 s en dejar listo el
// group coordinator y los consumidores se reintentan solos.
const TIMEOUT_MS = Number(process.env.SMOKE_TIMEOUT_MS ?? 60_000);
// nginx arranca rápido; este margen cubre un `up` recién terminado.
const UI_TIMEOUT_MS = Number(process.env.SMOKE_UI_TIMEOUT_MS ?? 15_000);
const POLL_MS = 500;
const DUPLICATE_WINDOW_MS = 1_000;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function fail(message, details) {
  console.error(`\n[smoke] ERROR: ${message}`);
  if (details !== undefined) {
    console.error(JSON.stringify(details, null, 2));
  }
  process.exit(1);
}

function expectIncludes(haystack, needle, label) {
  if (!String(haystack ?? "").includes(needle)) {
    fail(`el ${label} no contiene "${needle}"`, { contenido: haystack });
  }
}

const historyTypes = (activation) =>
  (activation.history ?? []).map((entry) => entry.eventType);

// El destinatario lo construye notification-service: minúsculas y solo
// [a-z0-9._-]. El smoke usa ids ya en minúsculas, pero se replica igual para
// que un cambio en esa normalización rompa acá y no en la bandeja.
function emailRecipient(customerId) {
  const localPart = customerId
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9._-]/g, "-");
  return `${localPart || "cliente"}@demo.local`;
}

async function waitForApi() {
  const started = Date.now();
  while (Date.now() - started < TIMEOUT_MS) {
    try {
      // GET de un id inexistente: si la API responde 404, ya está escuchando.
      const response = await fetch(`${API_URL}/activations/smoke-ready`);
      if (response.status === 404) return;
    } catch {
      // La API todavía no acepta conexiones: reintentar.
    }
    await sleep(POLL_MS);
  }
  fail(`la API no respondió en ${TIMEOUT_MS} ms (${API_URL})`);
}

async function waitForMailpit() {
  const started = Date.now();
  while (Date.now() - started < TIMEOUT_MS) {
    try {
      const response = await fetch(`${MAILPIT_URL}/api/v1/messages?limit=1`);
      if (response.ok) return;
    } catch {
      // Mailpit todavía no escucha: reintentar.
    }
    await sleep(POLL_MS);
  }
  fail(`Mailpit no respondió en ${TIMEOUT_MS} ms (${MAILPIT_URL})`);
}

async function checkUi() {
  if (SKIP_UI) {
    console.log("[smoke] UI: chequeo salteado (SMOKE_SKIP_UI=1)");
    return;
  }

  const started = Date.now();
  while (Date.now() - started < UI_TIMEOUT_MS) {
    try {
      const response = await fetch(`${UI_URL}/`);
      if (response.ok) {
        const html = await response.text();
        if (!html.includes('id="root"')) {
          fail("la UI no devolvió el index.html de la app", { url: UI_URL });
        }
        if (html.includes("/src/main.tsx")) {
          fail("la UI está sirviendo el index.html de desarrollo (/src/main.tsx)");
        }
        if (!/\/assets\/[^"]+\.js/.test(html)) {
          fail("la UI no referencia un bundle compilado en /assets/*.js");
        }
        console.log(`[smoke] UI: ${UI_URL} sirve el bundle compilado`);
        return;
      }
    } catch {
      // nginx todavía no escucha: reintentar.
    }
    await sleep(POLL_MS);
  }
  fail(`la UI no respondió en ${UI_TIMEOUT_MS} ms (${UI_URL})`);
}

async function createActivation(body) {
  let response;
  try {
    response = await fetch(`${API_URL}/activations`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    });
  } catch (error) {
    fail("no se pudo conectar con POST /activations", {
      customerId: body.customerId,
      error: String(error),
    });
  }

  const created = await response.json().catch(() => undefined);

  if (response.status !== 202) {
    fail(`POST /activations devolvió ${response.status}, se esperaba 202`, created);
  }
  if (!created?.activationId || created.status !== "PENDING") {
    fail("la respuesta no tiene activationId y status PENDING", created);
  }

  return created;
}

async function getActivation(activationId) {
  const response = await fetch(`${API_URL}/activations/${activationId}`);
  if (!response.ok) return undefined;
  return response.json();
}

// Espera a que GET /activations/:id cumpla una condición. Nunca asume que el
// estado final llega junto con el primer evento: la compensación puede tardar
// una vuelta de Kafka más.
async function waitForActivation(activationId, predicate, expectation) {
  const started = Date.now();
  let last;

  while (Date.now() - started < TIMEOUT_MS) {
    try {
      const activation = await getActivation(activationId);
      if (activation) {
        last = activation;
        if (predicate(activation)) return activation;
      }
    } catch {
      // La API puede estar reiniciándose: reintentar.
    }
    await sleep(POLL_MS);
  }

  fail(
    `la activación ${activationId} no cumplió "${expectation}" en ${TIMEOUT_MS} ms`,
    last,
  );
}

async function searchMessages(recipient) {
  const query = encodeURIComponent(`to:"${recipient}"`);
  const response = await fetch(`${MAILPIT_URL}/api/v1/search?query=${query}`);
  if (!response.ok) {
    fail(`Mailpit respondió ${response.status} al buscar ${recipient}`, {
      url: `${MAILPIT_URL}/api/v1/search?query=${query}`,
    });
  }
  const body = await response.json().catch(() => ({}));
  return body.messages ?? [];
}

async function getMessage(messageId) {
  const response = await fetch(
    `${MAILPIT_URL}/api/v1/message/${encodeURIComponent(messageId)}`,
  );
  if (!response.ok) {
    fail(`Mailpit respondió ${response.status} al leer el mensaje ${messageId}`);
  }
  return response.json();
}

// Exige exactamente un email para el destinatario. La dirección es única por
// corrida, así que los mensajes viejos no cuentan; el chequeo repetido tras una
// ventana corta detecta un duplicado que llegue justo después del primero.
async function waitForSingleEmail(recipient, label) {
  const started = Date.now();

  while (Date.now() - started < TIMEOUT_MS) {
    const messages = await searchMessages(recipient);

    if (messages.length > 1) {
      fail(`Mailpit tiene ${messages.length} mensajes para ${recipient} (${label}); se esperaba uno`, {
        asuntos: messages.map((message) => message.Subject),
      });
    }

    if (messages.length === 1) {
      await sleep(DUPLICATE_WINDOW_MS);
      const after = await searchMessages(recipient);
      if (after.length !== 1) {
        fail(`el email de ${label} se duplicó en ${recipient}`, {
          cantidad: after.length,
        });
      }
      return messages[0];
    }

    await sleep(POLL_MS);
  }

  fail(`no llegó el email de ${label} a ${recipient} en ${TIMEOUT_MS} ms`);
}

async function runHappyScenario() {
  console.log("\n[smoke] Escenario 1 — camino feliz");
  const customerId = `c-smoke-happy-${Date.now()}`;
  const recipient = emailRecipient(customerId);

  const created = await createActivation({ customerId, planId: "FLOW-FULL" });
  console.log(`[smoke] Activación creada: ${created.activationId} (${created.status})`);

  const activation = await waitForActivation(
    created.activationId,
    (current) => current.status === "ACTIVE" || current.status === "FAILED",
    "estado final ACTIVE o FAILED",
  );

  if (activation.status !== "ACTIVE") {
    fail(`la activación terminó en ${activation.status}, se esperaba ACTIVE`, activation);
  }
  if (activation.steps?.billing?.status !== "OK") {
    fail("billing no quedó en OK", activation.steps);
  }
  if (activation.steps?.provisioning?.status !== "OK") {
    fail("provisioning no quedó en OK", activation.steps);
  }

  const types = historyTypes(activation);
  const expectedEvents = [
    "ActivationRequested",
    "BillingAccountCreated",
    "ProvisioningCompleted",
    "ActivationCompleted",
  ];
  const missing = expectedEvents.filter((eventType) => !types.includes(eventType));
  if (missing.length > 0) {
    fail(`faltan eventos en el historial: ${missing.join(", ")}`, activation.history);
  }
  if (types.at(-1) !== "ActivationCompleted") {
    fail("ActivationCompleted no es el último evento del historial", activation.history);
  }

  const summary = await waitForSingleEmail(recipient, "bienvenida");
  const message = await getMessage(summary.ID);
  expectIncludes(message.Subject, activation.activationId, "asunto del email de bienvenida");
  expectIncludes(message.Text, "FLOW-FULL", "cuerpo del email de bienvenida");
  expectIncludes(message.Text, "ACTIVE", "cuerpo del email de bienvenida");

  console.log(`[smoke] Escenario 1 OK: ACTIVE, ${types.length} eventos, email "${message.Subject}"`);

  return {
    activationId: activation.activationId,
    status: activation.status,
    steps: activation.steps,
    history: types,
    email: { to: recipient, subject: message.Subject },
  };
}

async function runFailureScenario() {
  console.log("\n[smoke] Escenario 2 — fallo de provisioning y compensación");
  const customerId = `c-smoke-failure-${Date.now()}`;
  const recipient = emailRecipient(customerId);

  const created = await createActivation({
    customerId,
    planId: "FLOW-FULL",
    simulateFailure: "provisioning",
  });
  console.log(`[smoke] Activación creada: ${created.activationId} (${created.status})`);

  const failed = await waitForActivation(
    created.activationId,
    (current) => current.status === "FAILED",
    "estado FAILED",
  );

  if (failed.steps?.provisioning?.status !== "FAILED") {
    fail("provisioning no quedó en FAILED", failed.steps);
  }
  // Si billing no hubiera creado la cuenta, la compensación sería un tombstone
  // y no habría BillingAccountCancelled. La espera de provisioning (1-3 s) hace
  // que la cuenta exista siempre; si esto falla, el escenario dejó de ser
  // determinista y hay que revisar el orden cross-topic, no relajar el smoke.
  if (failed.steps?.billing?.status !== "OK") {
    fail("billing no había creado la cuenta antes del fallo de provisioning", failed.steps);
  }

  // La compensación llega una vuelta de Kafka después del FAILED.
  const activation = await waitForActivation(
    created.activationId,
    (current) => historyTypes(current).includes("BillingAccountCancelled"),
    "BillingAccountCancelled en el historial",
  );

  const types = historyTypes(activation);
  const expectedEvents = ["ProvisioningFailed", "ActivationFailed", "BillingAccountCancelled"];
  const missing = expectedEvents.filter((eventType) => !types.includes(eventType));
  if (missing.length > 0) {
    fail(`faltan eventos en el historial: ${missing.join(", ")}`, activation.history);
  }
  if (types.at(-1) !== "BillingAccountCancelled") {
    fail("BillingAccountCancelled no es el último evento del historial", activation.history);
  }
  if (activation.status !== "FAILED") {
    fail(`la compensación cambió el status a ${activation.status}, se esperaba FAILED`, activation);
  }

  const summary = await waitForSingleEmail(recipient, "error");
  const message = await getMessage(summary.ID);
  expectIncludes(message.Subject, activation.activationId, "asunto del email de error");
  expectIncludes(message.Text, "FLOW-FULL", "cuerpo del email de error");
  expectIncludes(message.Text, "provisioning", "cuerpo del email de error");
  expectIncludes(message.Text, "simulateFailure=provisioning", "cuerpo del email de error");

  console.log(`[smoke] Escenario 2 OK: FAILED con compensación, ${types.length} eventos, email "${message.Subject}"`);

  return {
    activationId: activation.activationId,
    status: activation.status,
    steps: activation.steps,
    history: types,
    email: { to: recipient, subject: message.Subject },
  };
}

await waitForApi();
await waitForMailpit();
await checkUi();

const happy = await runHappyScenario();
const failure = await runFailureScenario();

console.log(
  JSON.stringify(
    {
      scenarios: {
        happy,
        failure,
      },
    },
    null,
    2,
  ),
);
console.log("\n[smoke] OK: Fase 2 verificada (UI + 2 escenarios + emails).");
