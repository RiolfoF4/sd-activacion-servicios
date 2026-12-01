# Phase 2 Plan — Visible

**Status:** complete — increment 5 verified (2026-12-01)
**Current phase:** 2
**Next increment:** none — Phase 2 closed; Phase 3 is a separate plan
**Baseline:** Phase 1 verified; increments 1, 2, 3, 4 and 5 verified.

## Scope

Phase 2 makes the activation flow visible end to end:

- RF-01: UI form to create an activation with `customerId`, `planId`, and optional `simulateFailure`.
- RF-06: compensation when billing or provisioning fails.
- RF-07: notification emails through Mailpit (Mailhog-compatible).
- RF-08: live timeline over WebSocket.
- RNF-01: the whole stack starts with `docker compose up`.

Out of scope for this phase:

- RF-10 (`crm-analytics`, replay).
- Full idempotency with `processed_events`, retries, and DLQ (RNF-03/RNF-04).
- Demo scenarios 3–5.
- Transactional outbox, Schema Registry, OpenTelemetry.

No new Kafka topics are needed. `activation.requested`, `billing.events`, `provisioning.events`, `activation.events`, and their DLQs already exist.

> **Deviation from the spec:** the POC specifies Mailhog. We use Mailpit instead because Mailhog is unmaintained. Mailpit is a drop-in for this use case (SMTP `1025`, web UI `8025`), has a maintained multi-arch image, and exposes a stable API (`/api/v1/messages`). The deviation is documented in the root README.

## Working agreement

- One session per increment, in the order below.
- Explain the concept first, then implement in small steps.
- The owner makes commits. At most, propose files and a commit message.
- Each increment ends with a concrete verification and an updated Handoff section.
- Keep `AGENTS.md` in sync with the repo state.

## Decisions

| Decision | Choice | Why |
|---|---|---|
| Increment order | Backend first: notification → compensation → WebSocket → UI → packaging | The UI is built once, with the final event set. |
| Notifications | Separate `notification-service` + Mailpit | Same consumer pattern as billing/provisioning; Mailpit is a maintained drop-in for the spec's Mailhog inbox. |
| Compensation | Billing consumes `activation.events` and keeps a `CANCELLED` tombstone in `billing_accounts` per `activationId` | Covers the race where `ActivationFailed` arrives before billing creates the account; the existing upsert ignores a late `ActivationRequested`. |
| Cancellation payload | `BillingAccountCancelledPayload = { billingAccountId, planId, reason }` | Self-contained event for the timeline, logs and future CRM consumers. |
| WebSocket payload | Full activation snapshot, broadcast to all clients | Simple and robust; the UI filters by `activationId` and can always fall back to `GET`. |
| REST and WebSocket contract | One `ActivationSnapshot` shape for both (`activationId`, `customerId`, `planId`, `status`, `simulateFailure`, `steps`, `history`, `updatedAt`) | The UI reads the same shape from `GET` and from `activation.updated`, with no `_id`/`activationId` duality. The REST response changes (`_id` and `createdAt` are dropped) and `scripts/smoke-test.mjs` logs `activation.activationId` instead of `activation._id`. |
| CORS origins | Fixed list shared by HTTP and Socket.IO (`http://localhost:5173`, `http://127.0.0.1:5173`) | Both the Vite dev server and the Compose UI use `5173`. Gateway decorator options are evaluated at import time, before `ConfigModule` loads `.env`, so an env-driven origin list would require a custom `IoAdapter`. Revisit if another origin is needed. |
| WebSocket verification | `scripts/ws-probe.mjs` with `socket.io-client` as a root devDependency; happy and failure scenarios | Repeatable, covers `FAILED` and compensation, and reusable in the increment 5 smoke. |
| UI to API | Direct call to `:3000` with CORS, no nginx proxy | Fewer moving parts; CORS is also needed for local Vite development. |
| Simulated inbox | Mailpit instead of Mailhog | Mailhog is unmaintained; Mailpit keeps the same ports and SMTP behavior, and its API is used by the smoke test. |
| Error email content | Add `planId` to `ActivationFailedPayload` | The failure email is as informative as the welcome one; a one-field contract addition. |
| Phase 2 idempotency | Unique indexes and `upsert` only | Full redelivery guarantees belong to Phase 3. |
| UI packaging | Dedicated `apps/demo-ui/Dockerfile` (Vite build → nginx) | The root Dockerfile ends in a Node runtime; the UI ends in nginx. Separate files keep both lifecycles readable. |
| UI static serving | `nginx:1.30.8-alpine`, listens on `80`; Compose publishes `5173:80` | The browser origin stays `localhost:5173`, so the CORS allowlist does not change. |
| UI API URL | `VITE_API_URL` build arg (default `http://localhost:3000`) | Vite bakes env at build time; runtime injection would need an entrypoint and a templated `config.js`. Changing it requires a rebuild, documented in the README. |
| Smoke scope | One `pnpm smoke`: UI bundle check + both scenarios + Mailpit; compensation required; no Mongo access | The acceptance test stays one command. `BillingAccountCancelled` is deterministic because provisioning waits 1–3 s while billing creates the account immediately. Mongo checks stay manual to avoid coupling the script to the Docker CLI. |

## Increments

### 1. Notification + Mailpit — done

**Objective:** every finished activation produces a visible email.

**Changes:**

- Add Mailpit to `docker-compose.yml` (`axllent/mailpit:v1.34.0`): SMTP `1025`, web UI `8025`. The image ships its own healthcheck.
- Create `apps/notification-service` following the billing-service pattern:
  - Kafka consumer group `notification-svc`.
  - Mongo database `notification`.
  - Consumer for `activation.events`.
- Process only `ActivationCompleted` and `ActivationFailed`; ignore other event types.
- Store one document per `{ activationId, eventType }` in the `notifications` collection, with a unique index.
- Send the email with `nodemailer` to Mailpit:
  - Welcome email for `ActivationCompleted`.
  - Error email for `ActivationFailed`, including `planId`, `failedService`, and `reason`.
  - Simulated recipient: `<customerId>@demo.local`.
- Add the new app's `package.json` to the root `Dockerfile` install stage.
- Add the service to Compose with `SMTP_HOST=mailpit`, `SMTP_PORT=1025`, `SMTP_FROM=no-reply@demo.local`, and its Mongo/Kafka env vars.

**Verification:**

- Happy path: activation ends `ACTIVE`, welcome email appears in Mailpit, notification document is `SENT`.
- Failure path: activation ends `FAILED`, error email appears in Mailpit.
- No duplicate email for the same `{ activationId, eventType }`.

**Concepts to learn:** fan-out, consumer groups, DB per service, SMTP as an external system, idempotency with a unique index.

**Known limitation:** the notification document is inserted before sending. If SMTP fails, the document stays `FAILED` and is not retried until Phase 3.

### 2. Compensation — done

**Objective:** a failure never leaves an orphan billing account.

**Changes:**

- Add `BillingAccountCancelledPayload` to `libs/contracts`.
- Billing consumes `activation.events`:
  - On `ActivationFailed`, cancel an existing `CREATED` account and publish `BillingAccountCancelled`.
  - If the account does not exist yet, store a cancellation marker by `activationId`.
- `handleActivationRequested` checks the marker so a late request does not create an account for a failed activation.
- `activation-api` records `BillingAccountCancelled` in the activation history instead of ignoring it.

**Verification:** provisioning failure produces `ProvisioningFailed`, `ActivationFailed`, and `BillingAccountCancelled`; the billing account is `CANCELLED` in Mongo; the error email still arrives.

**Concepts to learn:** saga compensation, ordering across different topics, idempotent cancellation, race conditions.

### 3. WebSocket — done

**Objective:** the API pushes activation state instead of the UI polling.

**Decisions:** see the phase-level table (REST/WebSocket contract, CORS origins, WebSocket verification). Sequence diagrams: `docs/diagrams/incremento-3-websocket.md`.

**Changes:**

- Add `@nestjs/websockets` and `@nestjs/platform-socket.io` 12.1.3 (same minor as the installed `@nestjs/common`/`@nestjs/core` 12.1.3) and `socket.io` ^4.8.4 to `apps/activation-api`. Add `socket.io-client` ^4.8.4 as a root devDependency and a `ws:probe` root script.
- Add `apps/activation-api/src/config/cors.ts` with the shared origin list; apply it to HTTP (`app.enableCors`) and to Socket.IO (`@WebSocketGateway({ cors })`).
- Add `apps/activation-api/src/activations/activations.snapshot.ts`: the `ActivationSnapshot` type and the `toActivationSnapshot(document)` mapper. Dates are ISO strings; `createdAt` is not part of the snapshot.
- Add `apps/activation-api/src/activations/activations.gateway.ts`: a gateway that broadcasts `activation.updated` to all clients, logs connect/disconnect, and guards a not-yet-initialized server so a WebSocket failure cannot break the saga.
- Add `apps/activation-api/src/activations/activations.publisher.ts`: the provider between the service and the gateway, so the service never imports Socket.IO.
- Emit after every persisted change in `ActivationsService`: creation (`PENDING`), step result (`IN_PROGRESS`), completion (`ACTIVE`), failure (`FAILED`), and history-only events (cancellation or late result). `recordHistoryOnly` changes from `updateOne` to `findOneAndUpdate` to return the updated document.
- `GET /activations/:id` returns the same snapshot as the WebSocket event.
- Add `scripts/ws-probe.mjs`: connects before the POST (so the `PENDING` snapshot is not missed), filters by `activationId`, and checks snapshot order, final state, history, CORS headers and the final `GET`.

**Emission points:**

| When | Method | Status | History |
|---|---|---|---|
| Creation | `create()` | `PENDING` | `ActivationRequested` |
| Step result | `registerStepResult()` | `IN_PROGRESS` | + step event |
| Both steps OK | `completeActivationIfReady()` | `ACTIVE` | + `ActivationCompleted` |
| Failure | `failActivation()` | `FAILED` | + `ActivationFailed` |
| Late result | `registerStepResult()` (late path) | unchanged | + step result and event |
| History only | `recordHistoryOnly()` | unchanged | + `BillingAccountCancelled` or a duplicate event |

**Verification:**

- `pnpm --filter @poc/activation-api build` and `lint` pass.
- `pnpm ws:probe` receives, in order: `PENDING` -> `IN_PROGRESS` -> `ACTIVE` for the happy path, and `PENDING` -> `IN_PROGRESS` -> `FAILED` for `simulateFailure=provisioning`; the last snapshot matches `GET /activations/:id`.
- `pnpm smoke` stays green.
- CORS: the HTTP preflight and the Socket.IO handshake answer with `access-control-allow-origin` for `http://localhost:5173`.

**Known limitations:** `BillingAccountCancelled` only reaches the timeline when billing had already created the `CREATED` account (otherwise billing stores a tombstone and publishes nothing), so the probe warns instead of failing when it is missing; a Kafka redelivery can duplicate a history entry and emit an extra snapshot (Phase 3); a single `activation-api` instance only (no Socket.IO Redis adapter); snapshots emitted while no client is connected are not replayed, so the UI must `GET` on mount and on reconnect.

**Concepts to learn:** WebSocket vs REST, gateways, push vs pull, reconnect behavior, why `GET` stays as the source of truth.

### 4. React UI

**Objective:** the demo screen.

**Changes:**

- Create `apps/demo-ui` with Vite + React + TypeScript + `socket.io-client`.
- Form with `customerId`, `planId`, and `simulateFailure`.
- Activation list, status badges, per-step badges, and a live timeline.
- Load the initial state with `GET /activations/:id`; update from `activation.updated`.
- Refetch on socket reconnect.
- Links to Mailpit and Kafka UI for the demo.

**Verification:** scenarios 1 and 2 run from the browser and the timeline updates live.

**Concepts to learn:** React state/effects, socket lifecycle, server truth, CORS, development vs production build.

**Implemented (2026-11-26):**

- `apps/demo-ui` runs with Vite 8 + React 19 + Tailwind 4 + `socket.io-client`; fixed dev port `5173` with `strictPort` (the CORS allowlist in `apps/activation-api/src/config/cors.ts` only knows `localhost:5173` and `127.0.0.1:5173`).
- `ActivationSnapshot`, `ActivationStatus` and the step/history types moved to `libs/contracts/src/activation.ts`; the API and the UI share them (RNF-07). The UI imports them with `import type` only, because contracts is CommonJS and must not be bundled by Vite.
- The UI keeps the ids it created in `localStorage` (`poc.activations.v1`, max 30) because the API has no list endpoint; the detail always comes from `GET /activations/:id`. Activations created by `pnpm smoke` or `pnpm ws:probe` are ignored, so the demo list stays clean.
- Timeline: the snapshot only stores `{ eventType, at }`, so service, topic and outcome are derived locally in `src/lib/events.ts` with an exhaustive `Record<EventType, EventMeta>` (a new event type breaks the build until the UI knows how to show it). No invented offsets, partitions or per-event descriptions.
- Billing `CANCELLED` is derived from `BillingAccountCancelled` in the history; the backend still leaves the step in `OK` (no backend change).
- Late step results: when a service reports after the saga already closed (`simulateFailure=billing` fails billing at once while provisioning completes ~3 s later), the aggregator now stores `steps.<service>` without changing `status` and only if that step is still missing; the activation stays `FAILED` and the UI shows the real `OK`/`FAILED` with its time instead of "SIN RESULTADO". The change is in `registerStepResult()` (`recordLateStepResult`); a redelivery does not overwrite an existing step and falls back to the history-only path.
- `GET` after `POST` fixes the race where the `PENDING` snapshot arrives before the POST response; a snapshot older by `updatedAt` never overwrites a newer one; on reconnect every tracked id is refetched and ids that return 404 are dropped.
- The form only blocks during the POST, not until the saga ends. No `StrictMode` (it would open two sockets and duplicate connections in the API log). Links to Kafka UI (`:8080`) and Mailpit (`:8025`) are external, no embedded tabs.

**Verification (2026-11-26):** `pnpm --filter @poc/demo-ui build` (`tsc --noEmit` + `vite build`) passes. In the browser (`http://localhost:5173`): scenario 1 reached `ACTIVE` with both steps `OK` and 4 events; scenario 2 (`simulateFailure=provisioning`) reached `FAILED` with billing `ANULADA`, `ProvisioningFailed` -> `ActivationFailed` -> `BillingAccountCancelled` and 5 events; Mailpit showed both emails; stopping `activation-api` flipped the header to "Sin conexión" and starting it again reconnected and refetched the two activations by `GET`. `pnpm smoke` and `pnpm ws:probe` stayed green, and the smoke/probe activations did not appear in the UI list.

**Late-result verification (2026-11-30):** a new `simulateFailure=billing` activation showed provisioning "SIN RESULTADO" right after `ActivationFailed` and, ~3 s later, `OK` at the time `ProvisioningCompleted` arrived, with the activation still `FAILED`. Mongo ended with `steps.billing: FAILED` and `steps.provisioning: OK`; the log line was `Resultado tardío de provisioning registrado sin cambiar el status: OK`. `pnpm smoke` and `pnpm ws:probe` stayed green (the probe's failure scenario is `provisioning`, so this path is covered by the manual run).

### 5. Packaging, smoke, and documentation — done

**Objective:** the whole stack starts with one command and the demo is repeatable.

**Changes:**

- Add a multi-stage Dockerfile for the UI (pnpm build → nginx) and the Compose service on `5173`.
- Set `VITE_API_URL` at build time.
- Extend the smoke test with both Phase 2 scenarios, including Mailpit API checks.
- Add `docs/runbook.md` and `docs/demo-script.md`. *(Dropped before closing: the README covers setup and limits, and separate operational docs would not be maintained.)*
- Create the root `README.md` (it does not exist yet): setup, architecture, demo flow, and the Mailpit deviation from the spec.

**Verification:** `docker compose down -v && docker compose up -d --build`, then smoke and a timed two-scenario demo.

**Concepts to learn:** production builds, static serving, build-time env vars, healthchecks, end-to-end tests.

**Implemented (2026-12-01):**

- `apps/demo-ui/Dockerfile`: build stage `node:24.21.0-bookworm-slim` + pnpm (same pinned versions as the root Dockerfile) that copies every workspace manifest so `pnpm install --frozen-lockfile` is valid, builds `@poc/contracts` and then `@poc/demo-ui` (`tsc --noEmit` + `vite build`), and a runtime stage `nginx:1.30.8-alpine`. The build context is the repo root; only `dist/` reaches the runtime image.
- `apps/demo-ui/nginx.conf`: listens on `80`, SPA fallback (`try_files $uri $uri/ /index.html`), `/assets/` with a one-year immutable cache and `index.html` with `no-cache`.
- `docker-compose.yml`: `demo-ui` service with `5173:80`, `build.args.VITE_API_URL` (`${VITE_API_URL:-http://localhost:3000}`), `depends_on: activation-api` and a `wget` healthcheck. The UI does not use `container_name`/`init`, consistent with the other app services.
- `scripts/smoke-test.mjs` rewritten: it now checks API, Mailpit and the UI bundle, then runs scenario 1 and scenario 2 with unique recipients (`c-smoke-happy-<ts>`, `c-smoke-failure-<ts>`). It requires exactly one email per recipient (with a short duplicate window), requires `BillingAccountCancelled` as the last event, and asserts the email subject/body. `SMOKE_SKIP_UI=1` skips the UI check; `UI_URL` and `MAILPIT_URL` are overridable.
- Root `README.md`: quickstart, ports, verification, architecture, local development, configuration, decisions and limits. It is the only entry point; the runbook and demo script written first were removed as unmaintainable extras.
- `AGENTS.md` updated: repo state, commands, Compose UI, smoke coverage and gotchas (build-time env, nginx image, port `5173` shared with Vite dev).

**Verification (2026-12-01):**

- `docker compose down` then `docker compose up -d --build` built the five images and started everything: `kafka`, `mongo` and `mailpit` healthy, `kafka-init`/`mongo-init` exited (0), apps running, `demo-ui` healthy.
- `pnpm smoke` green three times (twice on the running stack, once on the clean stack): scenario 1 `ACTIVE` with 4 events and the welcome email; scenario 2 `FAILED` with 5 events ending in `BillingAccountCancelled` and the error email. `pnpm ws:probe` green with `cancellationObserved: true`.
- UI served by nginx: `GET /` returns the built bundle (`/assets/index-*.js`), `/assets/` is `immutable`, an unknown path returns the SPA fallback, and the bundle contains the baked `localhost:3000`. A browser run created an activation from the built UI and received `PENDING` → `IN_PROGRESS` → `ACTIVE` over the WebSocket.
- Mongo (`billing.billing_accounts`) showed the failed activations as `CANCELLED` with `cancellationReason: activation failed in provisioning: simulateFailure=provisioning`; Mailpit's API returned the four expected messages for the smoke/probe recipients.
- Docs trimmed on 2026-12-01 after owner review: `docs/runbook.md` and `docs/demo-script.md` were deleted and the README condensed (the setup, limits and commands live in one place).

## Definition of Done

- [x] `docker compose up -d --build` starts the whole stack from scratch.
- [x] Scenario 1: timeline shows `ActivationRequested`, `BillingAccountCreated`, `ProvisioningCompleted`, `ActivationCompleted`; status `ACTIVE`; welcome email in Mailpit.
- [x] Scenario 2: timeline shows `ProvisioningFailed`, `ActivationFailed`, `BillingAccountCancelled`; status `FAILED`; billing account `CANCELLED`; error email in Mailpit.
- [x] The UI reconnects and recovers state with `GET`.
- [x] `pnpm smoke` covers both scenarios.
- [x] The root `README.md` documents setup, verification, architecture and limits.
- [ ] The flow can be explained without reading the code. *(Human task, not a code artifact.)*

## Handoff

- Repo state: Phase 1 plus **all Phase 2 increments (1–5)**; `docs/plan-fase-2.md` is closed. `notification-service` consumes `activation.events` with group `notification-svc`, stores one document per `{ activationId, eventType }` in `notification.notifications` (unique compound index), and sends the email with `nodemailer` to Mailpit. `ActivationFailedPayload` includes `planId`. `apps/demo-ui` ships as an nginx image (`apps/demo-ui/Dockerfile` + `nginx.conf`) published on `5173:80`; Compose starts it with the rest and `VITE_API_URL` is baked at build time. The root `README.md` documents setup, architecture, decisions and limits.
- Compensation: `billing-service` also consumes `activation.events` with group `billing-svc`. On `ActivationFailed` it cancels a `CREATED` account with a status-guarded update, publishes `BillingAccountCancelled` (`{ billingAccountId, planId, reason }`) to `billing.events`, or stores a `CANCELLED` tombstone in `billing.billing_accounts` when the account does not exist yet. The existing `updateOne(... upsert)` in `handleActivationRequested` ignores a late request when the tombstone exists. `activation-api` records `BillingAccountCancelled` only in the activation history; `steps` and `status` do not change.
- Increment 1 verification (2026-11-25): happy path reached `ACTIVE` with the welcome email and document `SENT`; `simulateFailure=provisioning` reached `FAILED` with the error email (`planId`, `failedService`, `reason`); deleting the consumer-group offsets replayed both events without new emails; `pnpm smoke` stayed green.
- Increment 2 verification (2026-11-25): `pnpm smoke` stayed green. `simulateFailure=provisioning` ended `FAILED` with history `ProvisioningFailed` -> `ActivationFailed` -> `BillingAccountCancelled`, billing account `CANCELLED` in Mongo, error email in Mailpit, and billing logs showing the cancellation. A synthetic `ActivationFailed` published before a late `ActivationRequested` created only the `CANCELLED` tombstone; the late request was ignored and no `BillingAccountCreated` was published. A repeated `ActivationFailed` did not publish a second `BillingAccountCancelled`.
- Increment 3 verification (2026-11-25): `pnpm ws:probe` connected before the POST and received the snapshots in order — happy path `PENDING` -> `IN_PROGRESS` -> `IN_PROGRESS` -> `ACTIVE` with history `ActivationRequested` -> `BillingAccountCreated` -> `ProvisioningCompleted` -> `ActivationCompleted`; failure path `PENDING` -> `IN_PROGRESS` -> `IN_PROGRESS` -> `FAILED` -> `FAILED`, where the last snapshot adds `BillingAccountCancelled` to the history without changing the status. CORS answered `access-control-allow-origin: http://localhost:5173` on the HTTP preflight (204) and on the Socket.IO handshake (200). The last snapshot matched `GET /activations/:id`, and `pnpm smoke` stayed green. `GET /activations/:id` now returns the same snapshot shape as the WebSocket event (`activationId` instead of `_id`), and `scripts/smoke-test.mjs` logs `activation.activationId`.
- Increment 4 verification (2026-11-26): `apps/demo-ui` (Vite + React + Tailwind, port `5173`) runs against the real API and socket. Scenario 1 from the browser: `ACTIVE`, billing and provisioning `OK`, history `ActivationRequested` -> `BillingAccountCreated` -> `ProvisioningCompleted` -> `ActivationCompleted`, welcome email in Mailpit. Scenario 2 (`simulateFailure=provisioning`): `FAILED`, billing shown as `ANULADA` (derived from `BillingAccountCancelled`), history with `ProvisioningFailed` -> `ActivationFailed` -> `BillingAccountCancelled`, billing account `CANCELLED` in Mongo, error email in Mailpit. Stopping `activation-api` showed "Sin conexión"; starting it again reconnected and refetched the tracked activations with `GET`. `pnpm smoke` and `pnpm ws:probe` stayed green and their activations were not listed in the UI (the list only tracks ids created by the UI). `libs/contracts/src/activation.ts` now owns `ActivationSnapshot`/`ActivationStatus` and the step/history types, shared by the API and the UI. Late results: `registerStepResult()` now stores a result that arrives after the saga closed (`ACTIVE`/`FAILED`) in `steps` without changing `status`, only when that step is still missing; verified with `simulateFailure=billing` (billing fails in ~20 ms, provisioning completes ~3 s later): the activation stays `FAILED`, Mongo ends with `steps.billing: FAILED` and `steps.provisioning: OK`, and the UI shows both steps. A redelivery does not overwrite the step and falls back to history-only.
- Increment 5 verification (2026-12-01): `docker compose down` + `docker compose up -d --build` built five images and started the stack (Kafka, Mongo and Mailpit healthy; init jobs exited 0; apps running; `demo-ui` healthy). `pnpm smoke` passed three times — scenario 1 `ACTIVE` with 4 events and welcome email, scenario 2 `FAILED` with 5 events ending in `BillingAccountCancelled` and the error email — and `pnpm ws:probe` passed with `cancellationObserved: true`. nginx served the built bundle (`/assets/*.js`, immutable cache, SPA fallback, baked `localhost:3000`), and a browser run from the built UI received `PENDING` → `IN_PROGRESS` → `ACTIVE` over the socket. Mongo showed the failed activations as `CANCELLED` with the provisioning cancellation reason, and Mailpit's API returned exactly the expected emails for the unique smoke/probe recipients.
- Known limitations: no `processed_events`, retries or DLQ (Phase 3); a redelivered `BillingAccountCancelled` could append a duplicate history entry; if publishing the cancellation fails after the account is marked `CANCELLED`, there is no retry; cross-topic ordering can still produce a `BillingAccountCreated` after a cancellation in a rare race, but the account ends `CANCELLED`; the notification document is inserted before sending, so an SMTP failure leaves it `FAILED` without retry until Phase 3; the push channel works with a single `activation-api` instance (no Socket.IO Redis adapter) and does not replay snapshots emitted while no client was connected. The UI list lives in `localStorage` per browser (no server-side list endpoint); the Compose UI occupies `5173`, so Vite dev requires `docker compose stop demo-ui`; the UI loads Google Fonts and falls back to system fonts without internet.
- Next step: Phase 3 (not started). Scope from the spec: `processed_events` idempotency, retries with backoff and DLQ, `crm-analytics`, and demo scenarios 3–5. No Phase 3 plan exists yet; read `AGENTS.md` before starting it.
- Baseline commands: `docker compose up -d --build`, `pnpm smoke`, `pnpm ws:probe`; the demo runs from <http://localhost:5173> with Kafka UI (<http://localhost:8080>) and Mailpit (<http://localhost:8025>).

## References

- `README.md`
- `docs/TP8_POC_Activacion_de_Servicios_con_Kafka.md`
- `docs/diagrams/incremento-3-websocket.md`
- `AGENTS.md`
