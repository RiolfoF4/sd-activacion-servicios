# Plan de Fase 3 — Robusta

**Estado:** **completa** — incrementos 1, 2, 3, 4, 5 y 6 verificados (2026-12-02)
**Fase:** 3
**Línea base:** Fase 2 completa y verificada (2026-12-01); `pnpm smoke` y `pnpm ws:probe` verdes.
**Próximo paso:** Fase 4 opcional (outbox transaccional, Schema Registry, OpenTelemetry). No está planificada en este archivo.
**Fuente de verdad:** este archivo. Cada sesión actualiza su sección, el handoff y `AGENTS.md`.

## Alcance

La Fase 3 cierra la brecha entre "la demo funciona" y "el flujo es robusto ante reentregas y fallos técnicos". Cubre:

- **RNF-03:** cada consumidor es idempotente por `eventId` (`processed_events`, índice único, TTL 7 días).
- **RNF-04:** reintentos con espera creciente y DLQ `<topic>.dlq`; un mensaje roto no bloquea la partición.
- **RF-10:** `crm-analytics` consume los 4 topics de negocio, guarda `event_log` y puede reprocesar desde el inicio.
- **Escenarios 3, 4 y 5:** servicio caído, escalado de billing y replay con un consumidor nuevo (`loyalty`).
- **Criterios de aceptación:** reenvío sin duplicados, mensaje inválido a la DLQ sin frenar el flujo y trazabilidad por `correlationId`.

**Fuera de alcance (Fase 4 o nunca):** outbox transaccional, Schema Registry, OpenTelemetry, autenticación, alta disponibilidad, rediseño de la UI y endpoint HTTP de listado/CRM. La publicación sigue siendo "guardar y publicar" después del commit: un crash entre ambos puede perder el evento resultante; el outbox lo resuelve en Fase 4.

## Cómo usar este plan

Cada incremento se trabaja en una sesión distinta:

1. Leer `AGENTS.md`, la sección del incremento y el handoff anterior.
2. Correr la línea base: `docker compose ps`, `pnpm smoke`, `pnpm ws:probe`.
3. Explicar el concepto y el plan en lenguaje llano antes de tocar código.
4. Implementar en pasos chicos, verificar el DoD y actualizar el handoff + `AGENTS.md`.
5. El owner hace los commits; no se stagea ni se pushea.

**Reglas de la fase:**

- `pnpm smoke` y `pnpm ws:probe` deben quedar verdes al cerrar cada incremento.
- No se agregan topics de negocio: las DLQ ya existen en `docker/create-topics.sh`.
- No se cambia el contrato `ActivationSnapshot` ni la UI salvo que el incremento lo pida explícitamente.
- Los fallos de negocio (`simulateFailure`) no son fallos técnicos y nunca van a la DLQ.
- Las decisiones técnicas se toman en la sesión y se registran en la tabla de decisiones del incremento.
- `AGENTS.md` es el resumen operativo del repo; este plan es el detalle de la fase. Al cerrar cada incremento, actualizar ambos.

## Decisiones de fase

| Decisión | Elección | Por qué |
|---|---|---|
| Orden | Idempotencia → reintentos/DLQ → consumidores nuevos → demos/cierre | Cada incremento deja el flujo más seguro antes de sumar consumidores. |
| Idempotencia | `processed_events` por servicio, `eventId` único, TTL 7 días | RNF-03 y retención de topics. |
| Reintentos/DLQ | 3 reintentos con espera 1s/2s/4s (4 intentos); luego DLQ por topic | RNF-04; los headers identifican el grupo que falló. Resuelto en el incremento 3: se lee "falla 3 veces" como 3 reintentos después del original. |
| `crm-analytics` | Consume los 4 topics de negocio, no publica, sin HTTP | RF-10; la traza se consulta por `correlationId` en `event_log`. |
| `loyalty` | App real `apps/loyalty-service`, perfil Compose `loyalty`, grupo nuevo | Escenario 5 de la spec; no arranca en el `up` normal. |
| DLQ en la demo | Script/probe repetible; sin opción en la UI | No contamina el contrato de negocio. |
| Escenarios 3–5 | README + handoff del incremento 5; sin doc aparte | Menos documentación que mantener; el README ya es el punto de entrada. |
| Aceptación | `pnpm phase3:probe` separado de `smoke`; la aceptación completa es la **suma** de los probes | `smoke` sigue enfocado en el flujo 1–2; la verificación de duplicados y DLQ es repetible. `phase3:probe` es el resumen rápido y dirigido; el replay pesado queda en `crm:probe`, que se corre aparte. |

## Incrementos

### 1. Idempotencia en billing y provisioning

**Estado:** completado (2026-12-02).

**Objetivo:** que un evento reentregado no produzca un segundo efecto ni un segundo resultado. Hoy billing y provisioning se apoyan en `activationId` (upsert e índice único), pero no recuerdan qué `eventId` procesaron. En particular, un `ActivationRequested` duplicado con `simulateFailure=billing` o `simulateFailure=provisioning` vuelve a publicar el fallo.

**Contexto mínimo:**

- **Billing:** `apps/billing-service/src/billing/billing.service.ts`. Consume `activation.requested` y `activation.events` con el grupo `billing-svc`. En `handleActivationRequested` hace un `updateOne(... upsert)` sobre `billing_accounts` (único por `activationId`) y publica `BillingAccountCreated`; con `simulateFailure=billing` publica `BillingFailed` sin crear documento. En `handleActivationFailed` cancela la cuenta o crea un tombstone `CANCELLED`.
- **Provisioning:** `apps/provisioning-service/src/provisioning/provisioning.service.ts`. Consume `activation.requested` con el grupo `provisioning-svc`; espera 1–3 s, hace upsert en `provisioning_orders` y publica `ProvisioningCompleted`; con `simulateFailure=provisioning` publica `ProvisioningFailed` sin documento.
- **Contratos:** cada sobre ya trae `eventId` (`libs/contracts/src/envelope.ts`); `TOPICS` y `dlq()` están en `topics.ts`.
- **Infra:** Mongo es un replica set de un nodo (`rs0`), así que hay transacciones disponibles. `docker/create-topics.sh` ya crea las DLQ; no hacen falta topics nuevos.
- **Estado actual:** no existe `processed_events`. La idempotencia es parcial y el camino de fallo simulado no deja rastro antes de publicar.

**Qué tiene que quedar (resultado observable):**

- Cada servicio registra en su propia base los `eventId` ya procesados, con `eventId` único y TTL de 7 días (`processed_events`).
- Un evento con un `eventId` ya registrado se descarta antes de repetir el trabajo: se loguea y se confirma el offset, sin ejecutar el efecto ni publicar un resultado.
- El registro de idempotencia y el efecto en Mongo quedan consistentes: si el efecto falla, el evento no queda marcado como procesado.
- El registro también se escribe en los caminos de fallo simulado, donde no hay documento de negocio.
- Un duplicado de `ActivationRequested` con `simulateFailure=billing` no publica un segundo `BillingFailed`; idem provisioning con `ProvisioningFailed`.
- Un duplicado de `ActivationFailed` en billing no publica un segundo `BillingAccountCancelled` ni vuelve a tocar la cuenta.
- Un duplicado exitoso no crea una segunda cuenta/orden ni publica un segundo resultado.
- Los upserts por `activationId` se mantienen como segunda defensa.
- No se agrega idempotencia al POST HTTP ni a los productores: es solo de consumidores.

**Fuera de alcance:**

- Reintentos y DLQ (incremento 3). Acá no cambia qué pasa cuando el handler lanza una excepción; solo se evita repetir un evento ya procesado.
- La idempotencia del agregador `activation-api` (incremento 2).
- Cambios en `libs/contracts`, topics, UI o `activation-api`.
- Outbox transaccional (Fase 4).

**Decisiones para tomar y registrar en la sesión:**

- ¿La lógica común nace como `libs/kafka-toolkit` o se implementa en cada servicio y se extrae después?
- ¿Cómo se garantiza la consistencia entre el registro y el efecto de Mongo?
- ¿Dónde y cómo se escribe el registro en los caminos de fallo simulado, que no tienen documento de negocio?
- ¿Cómo se detecta y descarta un duplicado, y qué se loguea (eventId, grupo, topic, offset)?
- ¿Cómo se prueba el duplicado de forma repetible: script, Kafka UI o prueba de integración?
- ¿Se conservan los upserts por `activationId` tal cual?
- ¿Se agregan tests unitarios de la lógica de idempotencia? (Recomendado si nace la librería.)

**Decisiones tomadas (2026-12-02):**

| Pregunta | Elección | Por qué |
|---|---|---|
| Lógica común | Nueva `libs/kafka-toolkit` | Reutilizable en los incrementos 2 y 3; una sola implementación y un solo test. |
| Consistencia | Transacción de Mongo para registro + efecto | Todo o nada: si el efecto falla, el evento no queda marcado. El replica set `rs0` ya existía para esto. |
| Fallos simulados | El registro se escribe igual, dentro de la misma transacción, aunque no haya documento de negocio | Sin cuenta/orden, el `eventId` es el único ancla posible. |
| Detección | Insert contra el índice único `eventId`; duplicate key = descartar y confirmar el offset | No depende de una lectura previa y sobrevive a la carrera entre dos entregas simultáneas. |
| Log del descarte | `eventId`, `eventType`, `topic`, `consumerGroup`, `partition`, `offset` | Permite rastrear la reentrega en Kafka UI y en los logs. |
| Prueba del duplicado | `pnpm idempotency:probe` (KafkaJS + driver de Mongo) | Repetible, sin depender de la UI ni de pasos manuales. |
| Tests | Test unitario del helper puro (`run-once.ts`) | La atomicidad real de Mongo la cubre el probe; el test fija la semántica duplicate/effect/error. |
| Guardas existentes | Se conservan los upserts por `activationId` y las guardas por estado | Segunda defensa y evitan carreras entre eventos distintos de la misma activación. |
| Tipos de evento | Solo se registran los que el servicio atiende | Billing ignora `ActivationCompleted`: se loguea y no se marca como procesado. |

**Implementado:**

- `libs/kafka-toolkit`: `processed_events` (índice único `eventId_unique`, TTL `processedAt_ttl` de 604800 s y `correlationId_lookup`), `runOnce` (insert + efecto en la misma sesión/transacción), `hasProcessed` (chequeo barato previo), `ProcessedEventsService` (envoltorio Nest con la conexión, el modelo y `KAFKA_GROUP_ID`) y `KafkaToolkitModule`. La lógica pura vive en `run-once.ts` y tiene spec propio.
- Un duplicate key **del insert de idempotencia** descarta el evento y confirma el offset. Un duplicate key **del efecto de negocio** (por ejemplo, `ActivationRequested` y `ActivationFailed` de la misma activación en paralelo) no se traga: se reintenta la transacción hasta 5 veces, porque Mongo la aborta y en el reintento el documento ajeno ya está confirmado.
- `billing-service`: los dos handlers pasan por `runOnce`; el `publish` ocurre después del commit. Si el efecto no tiene nada que publicar (cuenta ya creada, tombstone, cuenta ya cancelada), devuelve `null` y no publica. El `isDuplicateKey` local desapareció: la carrera la resuelve el reintento de `runOnce`.
- `provisioning-service`: `hasProcessed` se consulta **antes** de la espera de 1–3 s para no repetir trabajo simulado; la espera queda fuera de la transacción; después, `runOnce` hace el upsert de la orden y publica tras el commit.
- Los consumidores arman los metadatos desde `KafkaContext` (`topic`, `partition`, `offset`, `eventId`, `eventType`, `correlationId`, `customerId`).
- `pnpm idempotency:probe` cubre los cuatro casos del DoD y verifica índices, documentos, offsets confirmados de los grupos y `cancelledAt`.

**Verificación (2026-12-02):**

- `pnpm --filter @poc/kafka-toolkit test` → 5 tests verdes.
- Build y lint de `@poc/kafka-toolkit`, `@poc/billing-service` y `@poc/provisioning-service` → sin errores.
- `pnpm smoke` y `pnpm ws:probe` → verdes con el código nuevo.
- `pnpm idempotency:probe` → 4 escenarios verdes: camino feliz (1 cuenta, 1 orden, 1 resultado de cada uno), `simulateFailure=billing` (1 `BillingFailed`), `simulateFailure=provisioning` (1 `ProvisioningFailed`) y `ActivationFailed` duplicado (1 `BillingAccountCancelled`, `cancelledAt` sin cambios). En los cuatro, `processed_events` tiene exactamente un documento por `eventId`.
- Mongo: `eventId_unique` (unique) y `processedAt_ttl` (`expireAfterSeconds: 604800`) presentes en `billing` y `provisioning`.
- Logs: `billing-service` y `provisioning-service` registran los descartes con la palabra `descartado`.

**Verificación / DoD:**

- Reenviar el mismo `ActivationRequested` (mismo `eventId`) con `simulateFailure=billing` deja un solo `BillingFailed` en `billing.events`.
- Reenviar el mismo `ActivationRequested` con `simulateFailure=provisioning` deja un solo `ProvisioningFailed`.
- Reenviar el mismo `ActivationRequested` sin fallo no crea una segunda cuenta/orden ni publica un segundo `BillingAccountCreated`/`ProvisioningCompleted`.
- Reenviar el mismo `ActivationFailed` deja un solo `BillingAccountCancelled` y la cuenta `CANCELLED` una sola vez.
- `billing.processed_events` y `provisioning.processed_events` tienen un documento por `eventId` procesado; el duplicado aparece en el log como descartado.
- `pnpm smoke` y `pnpm ws:probe` siguen verdes.
- Build y lint de ambos servicios pasan.

**Conceptos para aprender:**

- Entrega at-least-once y por qué el consumidor debe ser idempotente.
- `eventId` vs `activationId`: el primero identifica el mensaje; el segundo, el agregado.
- Índice único, TTL, consistencia entre registro y efecto, y por qué no es lo mismo que outbox.
- Diferencia entre un fallo de negocio (`simulateFailure`) y un fallo técnico.

**Handoff para el incremento 2:**

- **Qué quedó implementado:** `libs/kafka-toolkit` con `processed_events` por servicio, `runOnce` transaccional y `hasProcessed`. Billing y provisioning ya no repiten efecto ni publicación ante un `eventId` repetido, tampoco en los caminos de `simulateFailure`.
- **Dónde vive la lógica común:** `libs/kafka-toolkit` (`run-once.ts` puro + `processed-events.service.ts` Nest + schema/módulo). Se importa como `@poc/kafka-toolkit`; el `Dockerfile` la compila antes que la app y `pnpm deploy` la incluye.
- **Cómo se construye localmente:** `pnpm --filter @poc/contracts build && pnpm --filter @poc/kafka-toolkit build` antes de compilar o levantar billing/provisioning.
- **Cómo se prueba un duplicado:** `pnpm idempotency:probe` (reenvía el mismo sobre con el mismo `eventId` a `activation.requested`/`activation.events` y compara topics, Mongo y offsets). La salida incluye los 4 escenarios y sus conteos.
- **Limitación que queda:** la publicación ocurre después del commit y no hay outbox; un crash entre ambos pierde el resultado. La idempotencia evita duplicados, no pérdidas (Fase 4).
- **Qué espera el agregador:** nada nuevo. `activation-api` sigue consumiendo `billing.events`, `provisioning.events` y `activation.events` igual que en Fase 2; el incremento 2 debe aplicarle el mismo `runOnce` para las reentregas de resultados.
- **Estado de la verificación:** `pnpm smoke` y `pnpm ws:probe` verdes; `pnpm idempotency:probe` verde (4 escenarios); build/lint de las tres piezas sin errores; 5 tests unitarios en la librería.

### 2. Idempotencia en activation-api

**Estado:** completado (2026-12-02).

**Objetivo:** que un resultado de billing o provisioning reentregado no duplique el historial ni cambie el estado de una activación. El agregador ya tiene guardas de estado, pero una reentrega de `BillingAccountCreated`, `ProvisioningCompleted`, `BillingFailed`, `ProvisioningFailed` o `BillingAccountCancelled` puede agregar una entrada repetida al historial.

**Contexto mínimo:**

- `apps/activation-api/src/activations/activations.consumer.ts` consume `billing.events` y `provisioning.events` con el grupo `activation-api`.
- `activations.service.ts`: `handleBillingResult` / `handleProvisioningResult`; `registerStepResult` (status `IN_PROGRESS`), `recordLateStepResult` (saga ya cerrada) y `recordHistoryOnly` (`BillingAccountCancelled` o duplicados).
- `activations.schema.ts`: colección `activations`, `_id = activationId`, historial `{ eventType, at }`. No existe `processed_events` en `activation_api`.
- `ActivationsPublisher` emite `activation.updated` después de cada cambio persistido; una reentrega sin cambio persistido no debe emitir un snapshot extra.
- La Fase 2 dejó documentado que una reentrega puede duplicar una entrada del historial.

**Qué tiene que quedar (resultado observable):**

- `activation_api.processed_events` registra cada `eventId` procesado, con índice único y TTL de 7 días.
- Un resultado duplicado se descarta antes de tocar el documento: no agrega historial, no cambia `status`, no emite snapshot; se loguea y se confirma el offset.
- `BillingAccountCancelled` se registra una sola vez en el historial.
- Los resultados tardíos (saga ya `ACTIVE`/`FAILED`) siguen guardando el paso si falta, sin reabrir la saga; un duplicado de ese mismo resultado no agrega una segunda entrada.
- Un evento de una activación inexistente se loguea y se descarta; la sesión decide si queda marcado como procesado para no reintentarlo.
- El contrato `ActivationSnapshot` y el canal WebSocket no cambian.
- Las guardas de estado actuales se mantienen como segunda defensa.

**Fuera de alcance:**

- Reintentos y DLQ (incremento 3).
- Cambios en la UI o en el contrato del snapshot.
- Outbox.
- Idempotencia del POST HTTP.

**Decisiones para tomar y registrar en la sesión:**

- ¿Se reutiliza la lógica común del incremento 1 o se implementa aparte?
- ¿Cómo se garantiza la consistencia entre el historial/estado y el registro de idempotencia?
- ¿Un evento de una activación inexistente se marca como procesado o se deja para un reintento?
- ¿Cómo se verifica que un duplicado no emite snapshot? (logs del publisher, `pnpm ws:probe`, una prueba dirigida).
- ¿Cómo se prueba la reentrega de cada tipo de resultado?
- ¿Se conservan las guardas de estado tal cual?

**Decisiones tomadas (2026-12-02):**

| Pregunta | Elección | Por qué |
|---|---|---|
| Lógica común | Se reutiliza `@poc/kafka-toolkit` (`ProcessedEventsService` + `runOnce`) | Una sola implementación; el agregador usa el mismo `processed_events` con índice único y TTL. `activation-api` suma la dependencia `workspace:*` y `KafkaToolkitModule`. |
| Consistencia | Registro de idempotencia + efecto de la saga en una transacción de Mongo | El historial, `steps` y `status` cambian todo o nada. La transacción usa la misma sesión que el registro. |
| Publicación | Snapshots y `ActivationCompleted`/`ActivationFailed` se emiten **después** del commit | Evita avisar de algo que la transacción no confirmó; mantiene la regla de Fase 2. Un crash entre commit y publish sigue perdiendo el aviso (outbox, Fase 4). |
| Snapshots de un mismo evento | El efecto devuelve **la lista** de snapshots persistidos (paso `IN_PROGRESS` y, si cierra, el terminal) y se emiten en orden | Conserva el orden `PENDING -> IN_PROGRESS -> terminal` que exige `pnpm ws:probe`, sin relajar el probe. El cliente ve un `IN_PROGRESS` que en Mongo ya está superado por milisegundos; el `updatedAt` final ordena la UI. |
| Activación inexistente | El `eventId` se marca como procesado, se loguea `WARN` y se descarta | El documento se guarda antes de publicar `ActivationRequested`: si falta, Kafka y Mongo están desalineados. En el incremento 3 (reintentos) marcarlo evita reintentar sin fin. |
| Tipos que el agregador no atiende | No se registran como procesados | Igual que en el incremento 1: `processed_events` cubre solo lo que el servicio ejecuta. |
| Guardas de estado | Se mantienen (`status IN [PENDING, IN_PROGRESS]`, `steps.X $exists: false`, transiciones guardadas por estado) | Segunda defensa ante eventos distintos de la misma activación. |
| Cómo se prueba | Se extiende `pnpm idempotency:probe` con 4 escenarios nuevos (8 en total) y `ACTIVATION_MONGO_URI` | Repetible y sin pasos manuales; compara historial, `steps`, `status`, `updatedAt`, topics y `processed_events`. |
| Snapshots de un duplicado | Se verifica por ausencia de escritura: si `updatedAt` no cambió, no hubo snapshot | El publisher solo emite después de un cambio persistido. |

**Implementado:**

- `apps/activation-api/package.json`: dependencia `@poc/kafka-toolkit: workspace:*`; `ActivationsModule` importa `KafkaToolkitModule`. El `Dockerfile` ya compilaba la librería antes que cada app, así que no cambió.
- `activations.consumer.ts`: arma `ProcessedEventMetadata` (`eventId`, `eventType`, `topic`, `correlationId`, `customerId`, `partition`, `offset`) desde `KafkaContext` y se lo pasa al service, igual que en billing/provisioning.
- `activations.service.ts`: `processResult` envuelve el efecto en `processedEvents.runOnce`; todos los `findOneAndUpdate` reciben `{ session }`. El efecto devuelve `ActivationEffect { snapshots, publication? }` y la publicación (snapshots por WebSocket y evento de resultado a `activation.events`) ocurre después del commit. `registerStepResult`/`recordLateStepResult`/`recordHistoryOnly` pasaron a `applyStepResult`/`applyLateStepResult`/`applyHistoryOnly`; `failActivation` y `completeActivationIfReady` ya no publican: devuelven el snapshot y la publicación.
- Un duplicado se descarta antes del efecto: no agrega historial, no cambia `status`/`steps`, no emite snapshot y no republica `ActivationCompleted`/`ActivationFailed`.
- `scripts/idempotency-probe.mjs`: agrega `ACTIVATION_MONGO_URI`, verifica los índices en `activation_api` y suma los escenarios 5–8 (duplicado de `BillingAccountCreated`/`ProvisioningCompleted`, de `ProvisioningFailed`, de `BillingAccountCancelled` y de un resultado tardío). Compara `updatedAt` para probar que no hubo escritura y cuenta los resultados publicados antes/después.
- `README.md` (líneas de estado y límites): el agregador ya no figura como no idempotente.

**Verificación (2026-12-02):**

- `pnpm --filter @poc/activation-api build` y `lint` → sin errores. `format` solo falla por `test/**/*.ts` inexistente (condición previa del repo, no por este cambio).
- `pnpm ws:probe` → verde: se sigue recibiendo `PENDING -> IN_PROGRESS -> ACTIVE` y `PENDING -> IN_PROGRESS -> FAILED`, con `updatedAt` e historial monotónicos y el último snapshot igual al `GET`.
- `pnpm smoke` → verde: camino feliz `ACTIVE` con 4 eventos y fallo de provisioning `FAILED` con compensación y un email por escenario.
- `pnpm idempotency:probe` → verde dos corridas seguidas, 8 escenarios:
  - (5) reenviar el mismo `BillingAccountCreated` y `ProvisioningCompleted` deja una entrada de cada uno, `status` `ACTIVE`, `updatedAt` sin cambios, un solo `ActivationCompleted` y un documento por `eventId`.
  - (6) reenviar `ProvisioningFailed` no agrega historial, no republica `ActivationFailed` y deja `status` `FAILED` con `updatedAt` intacto.
  - (7) reenviar `BillingAccountCancelled` deja una sola entrada y no cambia el `status`.
  - (8) con `simulateFailure=billing`, el resultado tardío de provisioning queda una vez en `steps` (`OK`) y en el historial, la saga sigue `FAILED` y su reentrega no cambia nada.
- `activation_api.processed_events`: índices `eventId_unique` (unique), `processedAt_ttl` (604800 s) y `correlationId_lookup` presentes; 1 documento por evento.
- Logs: `activation-api` registra los descartes como `Evento <tipo> descartado: eventId=... ya procesado (topic=..., grupo=activation-api, partition=..., offset=...)`.
- Activación inexistente: un `BillingAccountCreated` con `correlationId` inventado se loguea como `no existe la activación ...`, queda en `processed_events` y no crea nada.

**Verificación / DoD:**

- [x] Reenviar el mismo `BillingAccountCreated` y el mismo `ProvisioningCompleted` deja una sola entrada de cada uno y no cambia el `status`.
- [x] Reenviar `BillingFailed`/`ProvisioningFailed` no agrega historial ni vuelve a disparar `ActivationFailed`.
- [x] Reenviar `BillingAccountCancelled` deja una sola entrada y no cambia el `status`.
- [x] Un resultado tardío se guarda una sola vez en `steps` y en el historial; la saga sigue cerrada.
- [x] `activation_api.processed_events` tiene un documento por evento; el duplicado aparece como descartado en el log.
- [x] `pnpm smoke` y `pnpm ws:probe` siguen verdes.
- [x] Build y lint de `activation-api` pasan.

**Conceptos para aprender:**

- Idempotencia en un agregador de saga.
- Diferencia entre "evento repetido" y "resultado tardío".
- Historial como efecto de negocio y por qué no debe crecer con reentregas.
- Guardas de estado vs registro de eventos procesados.

**Handoff para el incremento 3:**

- **Colección y criterio:** `activation_api.processed_events`, provista por `@poc/kafka-toolkit`: índice único `eventId_unique`, TTL `processedAt_ttl` (7 días) y `correlationId_lookup`. El `consumerGroup` es `activation-api` (`KAFKA_GROUP_ID`). Un `eventId` repetido se descarta antes del efecto.
- **Qué hace un duplicado:** no toca `activations`, no emite `activation.updated` y no republica `ActivationCompleted`/`ActivationFailed`. Se loguea `descartado` con topic, grupo, partición y offset, y el offset se confirma.
- **Cómo se prueba:** `pnpm idempotency:probe` (escenarios 5–8) reenvía el sobre original con el mismo `eventId` a `billing.events` o `provisioning.events`, espera el commit del grupo `activation-api` y compara historial, `steps`, `status`, `updatedAt`, los resultados en `activation.events` y `processed_events`. Manual: `docker compose logs activation-api | Select-String descartado` y `db.getSiblingDB('activation_api').processed_events.find()`.
- **WebSocket:** el orden observable no cambió; `pnpm ws:probe` sigue verde. Los snapshots de un mismo evento se emiten desde `processResult`, después del commit, en el orden en que se persistieron.
- **Limitaciones para reintentos/DLQ:** `runOnce` propaga cualquier excepción técnica, así que hoy un fallo del efecto deja el mensaje sin confirmar y el transporte de Nest decide qué hacer; el incremento 3 define los reintentos y la DLQ. Un evento que va a la DLQ no debería quedar en `processed_events` (hoy no queda, porque la transacción aborta). Un evento de activación inexistente SÍ queda marcado como procesado: la decisión evita loops y hay que respetarla al reprocesar.
- **Estado de la verificación:** `pnpm smoke`, `pnpm ws:probe` e `pnpm idempotency:probe` verdes; build y lint de `activation-api` sin errores.

### 3. Reintentos con backoff y DLQ

**Estado:** completado (2026-12-02).

**Objetivo:** que un fallo técnico no pierda el mensaje ni bloquee la partición. Cada consumidor reintenta, y si sigue fallando publica el mensaje original en `<topic>.dlq` con el error en los headers y continúa. Los fallos de negocio (`simulateFailure`) no son fallos técnicos y nunca van a la DLQ.

**Contexto mínimo:**

- Consumidores actuales: `activation-api` (`billing.events`, `provisioning.events`), `billing` (`activation.requested`, `activation.events`), `provisioning` (`activation.requested`) y `notification` (`activation.events`).
- Los cuatro usan el transporte Kafka de Nest (`@EventPattern`, `connectMicroservice` en `main.ts`, `subscribe.fromBeginning`, `postfixId: ''`). El commit de offsets lo maneja el transporte; la sesión debe verificar cómo se comporta un throw y evitar reintentos duplicados.
- `docker/create-topics.sh` ya crea `<topic>.dlq` para los cuatro topics. Auto-create está deshabilitado.
- `processed_events` existe desde los incrementos 1 y 2. La notificación todavía inserta el documento antes de enviar y, si SMTP falla, lo deja `FAILED` sin reintento.
- `kafkajs` ya es dependencia directa de las apps consumidoras; el root no lo tiene. La sesión decide cómo publicar a la DLQ.
- La spec dice "reintenta 3 veces" (§09) y "falla 3 veces" (RNF-04). El plan adopta 3 reintentos con espera 1s/2s/4s (4 intentos) y la sesión lo registra; si se prefiere 3 intentos totales, se ajusta y se anota.

**Qué tiene que quedar (resultado observable):**

- Un fallo técnico se reintenta hasta 3 veces con espera creciente (1s, 2s, 4s).
- Si el último intento falla, el mensaje original se publica en `<topic>.dlq` con headers que permitan ubicarlo: motivo, topic de origen, partición, offset y grupo consumidor.
- Después de la DLQ, el consumidor continúa con el siguiente mensaje; la partición no queda bloqueada.
- Un mensaje que va a la DLQ no queda marcado como procesado, para permitir un reproceso manual; la sesión define cómo evitar un loop si se vuelve a publicar.
- Los fallos de negocio (`simulateFailure=billing`/`provisioning`) siguen publicando `BillingFailed`/`ProvisioningFailed` y no generan entradas en la DLQ.
- La notificación reintenta el envío SMTP: si SMTP se recupera dentro de los reintentos, el email se envía y queda `SENT`; si no, el evento va a `activation.events.dlq` y la notificación queda en un estado consistente (`FAILED` o el que defina la sesión).
- Si la publicación a la DLQ falla, el mensaje no se pierde: no se confirma el offset o se reintenta la publicación; la sesión elige el mecanismo.
- La lógica es uniforme en todos los consumidores; no queda ninguno sin reintentos/DLQ.

**Fuera de alcance:**

- Outbox transaccional.
- Reproceso automático desde la DLQ (es manual).
- Nuevos topics de negocio.
- Cambios en la UI.

**Decisiones para tomar y registrar en la sesión:**

- ¿Cómo se integra el reintento con el commit de offsets de Nest/KafkaJS?
- ¿Cómo se inyecta un fallo técnico reproducible para la verificación?
- ¿La lógica común vive en `libs/kafka-toolkit` o en otro lugar?
- ¿Qué forma tiene el mensaje de DLQ y qué headers lleva?
- ¿Un mensaje que va a la DLQ se marca en `processed_events`? (Recomendado: no.)
- ¿Cómo interactúa el claim de `notification` con los reintentos y con un reproceso?
- ¿Qué pasa si falla la publicación a la DLQ?
- ¿3 reintentos (4 intentos) o 3 intentos totales?

**Decisiones tomadas (2026-12-02):**

| Pregunta | Elección | Por qué |
|---|---|---|
| Commit de offsets | El reintento vive **dentro** del handler. Si termina bien (aunque haya ido a la DLQ), Nest resuelve y kafkajs confirma el offset y sigue con el próximo mensaje. Si la publicación a la DLQ falla, se lanza y el offset **no** se confirma. | Es la única forma de no bloquear la partición sin perder el mensaje. Nest confirma el offset cuando el handler retorna; un throw deja el mensaje sin confirmar. |
| Lógica común | `libs/kafka-toolkit`: `retry.ts` y `dlq.ts` puros (con specs), `DlqPublisherService` y `KafkaConsumerGuard` (Nest). | Una sola implementación y un solo test para los cuatro consumidores; `KafkaToolkitModule` ya estaba importado en tres apps. |
| Forma del mensaje DLQ | Se conservan key, value y headers originales y se agregan `x-dlq-reason`, `x-dlq-error-name`, `x-dlq-origin-topic`, `x-dlq-origin-partition`, `x-dlq-origin-offset`, `x-dlq-consumer-group`, `x-dlq-attempts`, `x-dlq-event-id`, `x-dlq-event-type` y `x-dlq-failed-at`. El motivo se trunca a 1000 caracteres. | La DLQ es re-publicable a mano y, como varios grupos comparten el topic, los headers dicen qué grupo falló y dónde estaba el mensaje. |
| 3 reintentos vs 3 intentos | 3 reintentos con espera 1s/2s/4s = **4 intentos totales** (`DEFAULT_RETRY_DELAYS_MS = [1000, 2000, 4000]`). | Lectura de "falla 3 veces" (RNF-04) compatible con "reintenta 3 veces" (§09); el intento original no cuenta como reintento. |
| `processed_events` y DLQ | Un mensaje que termina en la DLQ **no** se marca como procesado: la transacción de `runOnce` aborta y el `eventId` no queda. | Permite el reproceso manual. Se evita el loop porque re-publicar un mensaje que sigue roto lo vuelve a mandar a la DLQ, no lo reintenta en silencio. |
| Claim de notification | La reserva es reclamable: un documento `PENDING`/`FAILED` se retoma (mismo `_id`, sin chocar con el índice único), un `SENT` se ignora. Un envío fallido se marca `FAILED` y se **relanza** para que el guard reintente. | El reintento del guard y el reproceso desde la DLQ no duplican la fila ni el email; un envío exitoso no se repite. |
| Falla al publicar la DLQ | `DlqPublisherService` reintenta la publicación 1s/2s; si igual falla, el guard lanza. | Sin DLQ no hay forma de confirmar el offset sin perder el mensaje; kafkajs detiene el consumidor y, al reiniciar, el mensaje se reentrega. |
| Fallo técnico reproducible | `planId: { poison: true }` (CastError de Mongoose dentro de la transacción) para billing/provisioning, `correlationId: { poison: true }` para el agregador, y Mailpit detenido para notification. | No toca el código de producción y es repetible desde `pnpm dlq:probe`. |
| `KafkaContext.getMessage()` | Devuelve el mensaje **ya parseado** por Nest (`KafkaParser`): `value` es un objeto y `key` un string, no los bytes crudos. `buildDlqRecord` vuelve a serializar con `JSON.stringify`. | KafkaJS solo acepta `Buffer`/`string`/`null`. El contenido se conserva; el formato exacto (espacios, orden de claves) puede diferir del productor original. |

**Implementado:**

- `libs/kafka-toolkit/src/retry.ts`: `retryWithBackoff` puro con `DEFAULT_RETRY_DELAYS_MS = [1000, 2000, 4000]`, `errorMessage`/`errorName` y el hook `onBeforeAttempt` (heartbeat antes de cada intento). `retry.spec.ts` cubre la secuencia de esperas, el resultado del primer éxito y el relanzamiento del último error.
- `libs/kafka-toolkit/src/dlq.ts`: `DLQ_HEADERS`, `dlqTopicFor`, `buildDlqRecord`, `encodeBody` y `MAX_DLQ_REASON_LENGTH`. `dlq.spec.ts` cubre headers, motivo truncado y el value ya parseado por Nest.
- `libs/kafka-toolkit/src/dlq-publisher.service.ts`: producer `kafkajs` propio (no el de Nest), `allowAutoTopicCreation: false`, conexión lazy. `kafka-consumer-guard.service.ts`: `KafkaConsumerGuard.run(event, context, operation)` reintenta, manda heartbeat y publica en `<topic>.dlq`; si la publicación falla, relanza.
- `KafkaToolkitModule` e `index.ts` exportan el guard y el publisher; `kafkajs` es dependencia directa de la librería.
- `billing.consumer.ts` (`ActivationRequested`, `ActivationFailed`), `provisioning.consumer.ts` (`ActivationRequested`) y `activations.consumer.ts` (`BillingResult`, `ProvisioningResult`) envuelven su handler con el guard; el handler ya es re-entrante por `runOnce`.
- `notification.service.ts`: claim reclamable (`PENDING`/`FAILED` se retoman, `SENT` se ignora), `markFailed` con `status: { $ne: 'SENT' }` y relanzamiento del error de envío; `notification.consumer.ts` usa el guard. `notification.module.ts` importa `KafkaToolkitModule` y el manifiesto suma `@poc/kafka-toolkit`.
- `scripts/dlq-probe.mjs` + script raíz `dlq:probe`: 4 escenarios (billing+provisioning, agregador, fallos de negocio sin DLQ y notification con Mailpit caído + reproceso desde la DLQ).

**Verificación (2026-12-02):**

- `pnpm --filter @poc/kafka-toolkit test` → **3 suites, 17 tests** verdes (retry, dlq y `runOnce`).
- Build de `contracts`, `kafka-toolkit`, `billing-service`, `provisioning-service`, `activation-api` y `notification-service` → sin errores; `lint` de las cinco apps y de la librería → sin errores.
- `pnpm dlq:probe` → verde, 4 escenarios:
  - **Billing y provisioning:** un `ActivationRequested` con `planId: { poison: true }` revienta dentro de la transacción de `runOnce`; la DLQ de `billing-svc` aparece en 13 529 ms y la de `provisioning-svc` en 22 298 ms (incluyen cola). Los logs muestran `Intento 1/4 falló; reintento en 1000 ms`, `… 2000 ms` y `… 4000 ms`.
  - **Agregador:** un `BillingFailed` con `correlationId` no-string va a `billing.events.dlq` en 13 648 ms; no cambia el estado de la activación y un evento válido posterior se procesa.
  - **Notification:** con Mailpit detenido, el `ActivationCompleted` va a `activation.events.dlq` (73 327 ms) y la notificación queda `FAILED`; al volver Mailpit, re-publicar el mensaje de la DLQ retoma la **misma** notificación (`_id` igual), la marca `SENT` y manda **un** email.
  - **Fallos de negocio:** `simulateFailure=billing` y `simulateFailure=provisioning` terminan `FAILED` con su evento de fallo y **0** entradas en la DLQ.
- Headers reales en `activation.events.dlq` (grupo `notification-svc`): `x-dlq-reason = connect EHOSTUNREACH 172.19.0.3:1025`, `x-dlq-error-name = Error`, `x-dlq-origin-topic = activation.events`, `x-dlq-origin-partition = 2`, `x-dlq-origin-offset = 27`, `x-dlq-consumer-group = notification-svc`, `x-dlq-attempts = 4`, `x-dlq-event-type = ActivationCompleted`. En `activation.requested.dlq`: `x-dlq-error-name = CastError`, `x-dlq-attempts = 4`.
- `processed_events` del evento en la DLQ → **0** documentos en `billing` y en `activation_api`.
- Offsets confirmados más allá del mensaje envenenado (`billing-svc` `activation.requested` → `0:31 1:27 2:35`), y una activación válida publicada después con la misma key termina `ACTIVE`.
- `pnpm smoke`, `pnpm ws:probe` y `pnpm idempotency:probe` verdes después del cambio.

**Verificación / DoD:**

- [x] Inyectar un fallo técnico reproducible en un consumidor con efecto en Mongo: el log muestra los 3 reintentos con esperas ~1s/2s/4s, el mensaje original aparece en `<topic>.dlq` con los headers y un mensaje válido publicado después se procesa normalmente.
- [x] Repetir la prueba en `notification` con SMTP caído: se ven los reintentos y el evento termina en `activation.events.dlq`; al volver Mailpit, el reproceso desde la DLQ manda el email.
- [x] `simulateFailure=billing` y `simulateFailure=provisioning` siguen terminando `FAILED` con compensación y sin entradas en la DLQ.
- [x] Un evento ya procesado sigue sin duplicar efectos (idempotencia de los incrementos 1–2).
- [x] La DLQ se ve en Kafka UI; `pnpm smoke` y `pnpm ws:probe` siguen verdes.
- [x] Build y lint de las apps tocadas pasan.

**Conceptos para aprender:**

- Reintentos, backoff y diferencias entre fallo transitorio y permanente.
- DLQ, mensaje envenenado y bloqueo de partición.
- Commit de offsets y relación con el reintento.
- Cómo se combinan idempotencia y reintentos.

**Handoff para el incremento 4:**

- **Dónde vive la lógica:** `@poc/kafka-toolkit`. `KafkaConsumerGuard.run({ topic, eventId, eventType }, context, () => efecto)` es el único punto que hay que usar al sumar un consumidor (`crm-analytics`). Reintenta 3 veces (1s/2s/4s) y publica en `<topic>.dlq` con headers `x-dlq-*`. El efecto tiene que ser **re-entrante** porque el guard lo repite.
- **Requisito para un consumidor nuevo:** que `KafkaToolkitModule` esté importado (ya lo está en billing, provisioning, activation-api y notification) y que el handler sea idempotente por `eventId` (o reclamable) para que el reintento no duplique efectos.
- **Cómo se inyecta y verifica un fallo técnico:** `pnpm dlq:probe` usa `planId: { poison: true }` (CastError en billing/provisioning), `correlationId: { poison: true }` (agregador) y Mailpit detenido (notification). Un consumidor nuevo se prueba igual: un payload que haga fallar el cast dentro de su efecto, y se observa el reintento + la DLQ.
- **Seguro de reprocesar:** un mensaje en la DLQ cuyo efecto es idempotente (billing/provisioning/agregador usan `runOnce`; notification retoma `PENDING`/`FAILED`). Se re-publica el `value` original al topic de origen y el consumidor lo vuelve a procesar. Un evento ya en `processed_events` se descarta.
- **Requiere intervención:** un mensaje que sigue fallando técnicamente (vuelve a la DLQ), un evento de activación inexistente (el agregador lo marca como procesado y lo descarta; hay que corregir el desalineo Mongo/Kafka) y cualquier fallo de la publicación a la DLQ (el consumidor se detiene sin confirmar el offset: reiniciar el servicio).
- **Estado de la notificación:** `notifications` tiene `status` `PENDING`/`SENT`/`FAILED`. Un `SENT` es un duplicado y se ignora; `PENDING`/`FAILED` se retoman. Un envío fallido deja `FAILED` con `error` y el evento en `activation.events.dlq`.
- **Estado de las DLQ:** `activation.requested.dlq`, `billing.events.dlq`, `provisioning.events.dlq` y `activation.events.dlq`, creadas por `docker/create-topics.sh`. Varios grupos comparten topic: el header `x-dlq-consumer-group` dice cuál falló. `crm-analytics` consume los mismos topics de negocio y **no** las DLQ.
- **Estado de la verificación:** `pnpm dlq:probe`, `pnpm smoke`, `pnpm ws:probe` e `pnpm idempotency:probe` verdes; build y lint de todo lo tocado sin errores.

### 4. crm-analytics

**Estado:** completado (2026-12-02).

**Objetivo:** sumar un consumidor nuevo que registre todos los eventos sin tocar a los demás y que pueda reprocesar el historial desde el inicio. Es la demostración de RF-10 y de la trazabilidad por `correlationId`.

**Contexto mínimo:**

- No existe `apps/crm-analytics-service`. La spec lo describe como un consumidor de todos los topics que no publica nada.
- Topics de negocio: `activation.requested`, `billing.events`, `provisioning.events`, `activation.events`, todos con 3 particiones y retención de 7 días.
- Cada servicio tiene su propia base y su propio grupo. `crm-analytics` debe tener su base (`crm_analytics`) y su grupo, y no leer bases ajenas.
- El root `Dockerfile` construye cualquier app con `--build-arg APP=<dir>`; hay que sumar el manifiesto nuevo para que `pnpm install --frozen-lockfile` lo vea.
- La app no expone HTTP: se observa por Mongo, logs y Kafka UI.
- Reutiliza el patrón de idempotencia/reintentos/DLQ de los incrementos 1–3.

**Qué tiene que quedar (resultado observable):**

- `apps/crm-analytics-service` consume los 4 topics de negocio con un grupo propio y `fromBeginning: true`.
- Guarda cada evento una sola vez en `event_log`, con `eventId` único, índice por `correlationId` y datos para ubicarlo: `eventType`, `customerId`, `source`, `occurredAt`, `receivedAt`, topic, partición y offset.
- Un evento duplicado o un replay no duplica entradas en `event_log`.
- No publica nada y no modifica el flujo existente.
- Usa el mismo comportamiento de reintentos/DLQ: un evento que falla técnicamente va a `<topic>.dlq` y no bloquea la partición.
- El grupo aparece en Kafka UI y se puede ver su lag.
- No consume las DLQ; son para inspección manual.
- No hay HTTP ni UI.

**Fuera de alcance:**

- Endpoint HTTP o pantalla para consultar CRM.
- Publicar eventos.
- Consumir las DLQ.
- Agregaciones analíticas, métricas o dashboards.
- Cambios en los servicios existentes.

**Decisiones para tomar y registrar en la sesión:**

- Nombre exacto de la base, la colección y el grupo.
- ¿Alcanza con el índice único de `event_log` o también se usa `processed_events`? (Recomendado: `event_log` único, documentado.)
- ¿Cómo se ordena una traza entre topics, si Kafka no garantiza orden entre ellos? (Recomendado: ordenar por `occurredAt`/`receivedAt` y documentarlo.)
- ¿Se registran también las DLQ? (Recomendado: no.)
- ¿Cómo se hace el replay: grupo nuevo o reset de offsets?
- ¿Qué se loguea por evento para que la demo sea legible?

**Decisiones tomadas (2026-12-02):**

| Pregunta | Elección | Por qué |
|---|---|---|
| Base, colección y grupo | Base `crm_analytics`, colección `event_log`, grupo y client id `crm-analytics-svc`. | Sigue la convención de los demás consumidores (`billing-svc`, `provisioning-svc`, `notification-svc`): una base por servicio y un grupo propio. |
| Idempotencia | **Solo** el índice único `eventId_unique` de `event_log`. Sin `processed_events`. | CRM hace una única escritura por evento: el insert de un documento ya es atómico y el índice único es la barrera. Un `processed_events` sería una segunda barrera para el mismo efecto (y una transacción que no aporta nada). El duplicado se detecta con `isDuplicateKey` de `@poc/kafka-toolkit` y se descarta. |
| Orden de la traza | `occurredAt` (reloj del productor) y, a empate, `receivedAt` (reloj del consumidor). Índice `correlationId_trace` que cubre ese orden. | Kafka solo garantiza orden **dentro** de una partición. Entre topics no hay orden, así que la traza se ordena con los relojes y no con la llegada. `occurredAt` es el reloj de negocio; `receivedAt` desempata. |
| ¿Se registran las DLQ? | **No.** CRM no se suscribe a ningún `<topic>.dlq`. | La DLQ es para inspección y reproceso manual. Un evento que va a la DLQ no está en `event_log` (la escritura falló) y se puede reprocesar re-publicando el `value` al topic de origen: el índice único evita el duplicado si ya se había registrado. |
| Mecánica de replay | Las dos: grupo nuevo (con `fromBeginning: true`) o **reset de offsets** del grupo a `earliest`. El reset exige que el grupo no tenga miembros activos, así que hay que detener el servicio antes. | Con grupo nuevo se lee todo el historial retenido (7 días) sin tocar el estado; con el reset se reprocesa el mismo grupo. En los dos casos el índice único garantiza que no se duplique nada. `pnpm crm:probe` usa el reset. |
| Qué se loguea por evento | `Evento registrado: <tipo> (activación=..., eventId=..., source=..., topic=..., partition=..., offset=...)` en INFO y `Evento duplicado descartado: <tipo> (...)` en WARN. | Una línea por evento con su ubicación exacta en Kafka: la demo es legible y el `eventId`/`correlationId` permiten seguir el rastro en Mongo. |

**Implementado:**

- `apps/crm-analytics-service`: app NestJS sin HTTP (`main.ts` solo arranca el microservicio Kafka, sin `listen()`), con `ConfigModule` + `MongooseModule`.
- `src/analytics/event-log.schema.ts`: esquema `event_log` (`eventId`, `eventType`, `version`, `correlationId`, `customerId`, `source`, `occurredAt`, `receivedAt`, `topic`, `partition`, `offset`, `payload`) con los índices `eventId_unique` (único), `correlationId_lookup` y `correlationId_trace`. `model.init()` en `onModuleInit` garantiza que el índice existe antes de consumir.
- `src/analytics/analytics.service.ts`: `record()` inserta el evento y, si el insert choca con `eventId_unique`, lo descarta con `isDuplicateKey` (WARN `Evento duplicado descartado`). Cualquier otro error se propaga para que el guard reintente.
- `src/analytics/analytics.consumer.ts`: cuatro `@EventPattern` (`activation.requested`, `billing.events`, `provisioning.events`, `activation.events`) con un camino común que arma `{ topic, partition, offset }` y envuelve el registro con `KafkaConsumerGuard.run(...)`.
- `src/analytics/analytics.module.ts`: importa `KafkaToolkitModule` (guard + DLQ) y `MongooseModule.forFeature`.
- Infra: `Dockerfile` copia el manifiesto nuevo y acepta `APP=crm-analytics-service`; `docker-compose.yml` suma el servicio (base `crm_analytics`, grupo `crm-analytics-svc`, `depends_on` de kafka/mongo); `pnpm-lock.yaml` con el importer nuevo.
- `scripts/crm-probe.mjs` + script raíz `crm:probe`: 6 escenarios repetibles (índices, camino feliz, camino fallido, traza por `correlationId`, replay sin duplicar y sin publicar, fallo técnico a DLQ y grupo en Kafka).

**Verificación (2026-12-02):**

- `pnpm --filter @poc/crm-analytics-service build` y `lint` → sin errores (oxlint `--type-aware`).
- `docker compose up -d --build` → `crm-analytics-service` `running`; el grupo `crm-analytics-svc` aparece en Kafka UI con sus 12 particiones (4 topics × 3) y lag 0.
- Índices reales en `crm_analytics.event_log`: `eventId_unique` (unique), `correlationId_lookup`, `correlationId_trace`.
- `pnpm crm:probe` → **verde, 6 escenarios**:
  - **Camino feliz** (`act-b2b5e1`): `ActivationRequested > BillingAccountCreated > ProvisioningCompleted > ActivationCompleted`, cada uno **exactamente una vez** y con el mismo `correlationId`.
  - **Camino fallido** (`act-3dc38d`): `ActivationRequested > BillingAccountCreated > ProvisioningFailed > ActivationFailed > BillingAccountCancelled`, 5 eventos, cada uno una vez.
  - **Traza por `correlationId`:** la consulta ordenada por `occurredAt`/`receivedAt` reconstruye la historia de la saga (`occurredAt`: `04:46:15.307Z` → `04:46:18.066Z`).
  - **Replay:** el probe resetea los offsets del grupo a `earliest` (**verificando que el reset quedó aplicado**), levanta el servicio y **espera a que el replay termine** (lag 0 en las 12 particiones + los descartes en el log del container) antes de medir. Resultado: **621 documentos antes y 621 después**, **722 duplicados descartados**, 0 eventos nuevos y ningún `eventId` repetido.
  - **No publica:** los log-end-offsets de los 4 topics de negocio no se movieron durante el replay.
  - **Fallo técnico → DLQ:** un `BillingAccountCreated` con `occurredAt: { poison: true }` (CastError de Mongoose) terminó en `billing.events.dlq` en 13 443 ms con `x-dlq-consumer-group = crm-analytics-svc`, `x-dlq-attempts = 4` y el `reason` real; **no** quedó en `event_log` y un evento válido posterior en la misma partición se registró normal.
  - **Grupo en Kafka:** `crm-analytics-svc` suscrito exactamente a los 4 topics de negocio (ninguna DLQ), 12 particiones, lag 0.
- **El probe es reentrante:** se puede correr varias veces seguidas. Cada corrida vuelve a resetear los offsets y a reprocesar todo el historial (corrida 1: 611 → 611 docs; corrida 2: 621 → 621 docs; corrida 3: 663 → 663 docs; las tres verdes **con un log de container de 2.1 MB**, que es justamente el caso que antes reventaba el buffer).
- **Los mensajes que no quedan en `event_log` son los envenenados a propósito:** con 619 mensajes en los topics había 520 documentos; la diferencia son 8 mensajes que el servicio rechaza (5 `BillingFailed` del `dlq:probe` con `correlationId` inválido y 3 `BillingAccountCreated` del `crm-probe` con `occurredAt` inválido, que van a la DLQ) y ~91 re-publicaciones del mismo `eventId` que el índice único descarta. No hay eventos perdidos.
- Regresión: `pnpm smoke`, `pnpm ws:probe`, `pnpm idempotency:probe` y `pnpm dlq:probe` siguen verdes con el servicio nuevo en el stack (el `dlq:probe` mantiene sus 4 escenarios: DLQ de billing/provisioning en 13 631 ms, del agregador con `x-dlq-error-name = CastError`, notification con Mailpit caído y **0** entradas de DLQ en los fallos de negocio).
- Estado final de la colección después de todas las corridas: `event_log` con **0 `eventId` repetidos** en todas las corridas.

**Verificación / DoD:**

- [x] Una activación feliz y una fallida dejan en `event_log` todos sus eventos, exactamente una vez, con el mismo `correlationId`.
- [x] Una consulta por `correlationId` reconstruye la traza completa (con el orden documentado).
- [x] Repetir el consumo (reset de offsets o grupo nuevo) no duplica entradas.
- [x] `crm-analytics` no publica: el flujo, `pnpm smoke` y `pnpm ws:probe` no cambian.
- [x] `docker compose up -d --build` lo levanta con el resto; Kafka UI muestra su grupo.
- [x] Build y lint de la app nueva pasan.

> **Corrección del probe (2026-12-02):** la primera versión del `crm-probe` chequeaba el log del container apenas levantaba el servicio, sin esperar a que terminara el replay. Era una carrera y el probe fallaba de forma intermitente aunque la app estuviera bien. Ahora el escenario 4 (a) resetea los offsets con la API de admin de kafkajs y **verifica** que el reset quedó aplicado (si no, reintenta y falla con diagnóstico), (b) **espera** a que el grupo termine de reprocesar (lag 0 en las 12 particiones y los descartes en el log) y (c) asserta el **invariante** —nada duplicado, nada perdido, cada `eventId` previo sigue estando una vez—, que es el assert duro. El conteo de líneas del log pasó a ser parte de la espera, no un assert dependiente del timing. El diagnóstico de un timeout dice qué particiones quedaron atrás, los offsets confirmados y cuántos descartes hay en el log.
>
> **Segunda corrección del probe (2026-12-02):** la lectura del log era completa (`docker compose logs crm-analytics-service`) y `execFileSync` tiene un `maxBuffer` de 1 MB por defecto: en un container con muchas horas de vida el comando moría con `spawnSync docker ENOBUFS` y el probe no llegaba a medir nada (reproducible: el log del container llegó a 2.1 MB). Ahora se lee **solo la ventana del replay** (`docker compose logs --since <inicio del replay> --tail 20000`), con un `maxBuffer` acotado (8 MB): ni se lee la historia del container ni se rompe el buffer. Además `fail()` ya no se rompe a sí mismo: serializa los detalles sin `JSON.stringify` directo (un `Error` tiene referencias circulares y `JSON.stringify` tiraba `Converting circular structure to JSON`, tapando el mensaje real del fallo) y escribe con `writeSync` para que el mensaje del error no se pierda al salir.
>
> La app no se tocó en ninguna de las dos correcciones: el problema era del probe. Se comprobó que los únicos mensajes sin documento en `event_log` son los envenenados que van a la DLQ a propósito.

**Conceptos para aprender:**

- Fan-out y consumer groups independientes.
- `fromBeginning`, replay y diferencia entre "leer todo" y "reprocesar sin duplicar".
- Log de eventos y trazabilidad por `correlationId`.
- Orden por partición vs orden entre topics.

**Handoff para el incremento 5:** *(tomado y completado el 2026-12-02; se conserva como registro de lo que dejó el incremento 4)*

- Base `crm_analytics`, colección `event_log`, grupo `crm-analytics-svc`.
- El índice único `eventId_unique` es la idempotencia; no hay `processed_events` ni transacciones.
- Traza: `db.getSiblingDB('crm_analytics').event_log.find({correlationId}).sort({occurredAt:1,receivedAt:1})`.
- Replay: grupo nuevo o reset de offsets a `earliest` con el servicio detenido (`pnpm crm:probe` lo automatiza); en ambos casos no duplica.
- Limitaciones: no registra las DLQ, `event_log` no tiene TTL y el orden entre topics es por relojes, no por Kafka.
- **Resolución:** `loyalty-service` repite el mismo molde (base propia, grupo propio, `fromBeginning: true`, idempotencia por índice único sin `processed_events`) y agrega lo que CRM no tenía: el perfil de Compose `loyalty` y el replay del historial completo. Ver la sección 5.

### 5. loyalty-service y escenarios 3–5

**Estado:** completado (2026-12-02).

**Objetivo:** demostrar las propiedades operativas de Kafka con un consumidor nuevo y tres escenarios: servicio caído (lag), escalado de billing (particiones y consumer group) y replay del historial (grupo nuevo desde el inicio).

**Contexto mínimo:**

- No existe `apps/loyalty-service`. La spec lo usa solo en el escenario 5, con `docker compose --profile loyalty up -d loyalty-service`.
- `activation.events` contiene `ActivationCompleted` y `ActivationFailed`; la demo busca un efecto simple y observable por activación completada.
- `crm-analytics` ya demostró que se puede sumar un consumidor; loyalty agrega el perfil de Compose y el replay desde el inicio.
- `docker compose down` borra el estado de Kafka y Mongo; es la forma de resetear la demo.
- El README es el lugar donde quedan los comandos y los resultados esperados de los escenarios 3–5 (no hay doc operativo aparte).

**Qué tiene que quedar (resultado observable):**

- `apps/loyalty-service` es una app mínima con su propio grupo, su propia base (`loyalty`) y `fromBeginning: true`; consume `activation.events` y otorga puntos por cada `ActivationCompleted`.
- No publica, no expone HTTP y no arranca con el `docker compose up` normal: solo con el perfil `loyalty`.
- Es idempotente: una activación completada otorga puntos una sola vez, incluso si el evento se reentrega.
- Usa el patrón de reintentos/DLQ de los incrementos anteriores.
- **Escenario 3:** con notification detenido, se crean 3 activaciones; Kafka UI muestra el lag de `notification-svc`; al levantar notification, llegan los 3 emails sin duplicados.
- **Escenario 4:** con billing escalado a 2 instancias, se crean 3 activaciones con 3 `customerId` distintos; Kafka UI muestra las 3 particiones repartidas y todas terminan exactamente una vez; después se vuelve a 1 instancia.
- **Escenario 5:** con historial ya generado y loyalty sin estado previo, al levantar el perfil procesa todo el historial de `activation.events` desde el inicio y otorga los puntos; los demás servicios no se enteran.
- El README documenta los comandos, lo que se debe observar y cómo limpiar/resetear entre corridas.

**Fuera de alcance:**

- UI o HTTP para loyalty.
- Nuevos topics de negocio.
- Cambiar los escenarios 1–2.
- Un documento de demo separado.
- Automatizar los escenarios 3–5 (son operativos; el README los guía).

**Decisiones para tomar y registrar en la sesión:**

- ¿Qué topic consume loyalty y qué significa "puntos" en la demo? (Recomendado: `activation.events` / `ActivationCompleted`, un contador simple por cliente y activación.)
- ¿Base, colección y grupo?
- ¿La idempotencia se apoya en `processed_events` o en un índice único por activación/cliente?
- ¿Cómo se demuestra el replay de forma limpia: base/grupo nuevo o reset de offsets?
- ¿Cómo se muestra el resultado: Mongo, logs o Kafka UI?
- ¿Qué comandos exactos van al README para los escenarios 3, 4 y 5, y cómo se limpia?
- ¿Loyalty queda fuera de `pnpm smoke`? (Recomendado: sí, es un perfil de demo.)

**Decisiones tomadas (2026-12-02):**

| Pregunta | Elección | Por qué |
|---|---|---|
| Topic y evento | Consume `activation.events` y otorga puntos **solo** con `ActivationCompleted` | Es el evento que significa "servicio activado". `ActivationFailed` se ignora (como billing ignora `ActivationCompleted`): no hay efecto que hacer y no queda registrado como procesado. |
| Qué son "puntos" | **100 puntos** por activación completada; una fila por activación en `loyalty.points_awards` | Número redondo y legible de un vistazo en la demo. El total de un cliente es la suma de sus filas: un contador materializado por cliente serían dos escrituras y una transacción, y no aporta a la demo. |
| Base, colección y grupo | Base `loyalty`, colección `points_awards`, grupo y client id `loyalty-svc` | Sigue la convención de los demás consumidores (`billing-svc`, `provisioning-svc`, `notification-svc`, `crm-analytics-svc`): una base por servicio y un grupo propio. |
| Idempotencia | **Solo** el índice único `activationId_unique` de `points_awards`. **Sin** `processed_events` | La regla de negocio es "una activación otorga puntos una sola vez", así que la barrera es la activación, no el mensaje: hasta dos `ActivationCompleted` distintos de la misma activación no pueden dar dos premios. Una sola escritura + índice único = insert atómico; un `processed_events` sería una segunda barrera para el mismo efecto (y una transacción que no aporta nada). |
| Replay | Grupo **nuevo** (`fromBeginning: true`) + base vacía; para repetir, borrar la base **y** el grupo | Un grupo sin offsets arranca en `earliest` y lee todo el historial retenido. Si solo se borra Mongo, el offset ya está confirmado y no se reprocesa nada; si solo se borra el grupo, el índice único descarta todo y no se ve el replay "en limpio". |
| Cómo se muestra el resultado | Mongo (`loyalty.points_awards`), logs (una línea por premio y una por descarte) y Kafka UI (grupo + lag) | No hay HTTP ni UI para loyalty (fuera de alcance). Los tres canales ya existen en la demo. |
| Qué va al README | Una sola sección "Escenarios 3–5 (guion de la demo)" con los comandos exactos, qué observar y cómo limpiar | Decisión de fase: sin documento operativo aparte. El estado general, la arquitectura y los límites del README los actualiza el incremento 6 (los revisa el owner a mano). |
| Loyalty en `pnpm smoke` | **Fuera** | Es un perfil de demo que no arranca en el `up` normal; `smoke` tiene que seguir siendo el criterio de aceptación del flujo 1–2 y no puede depender de un perfil opcional. |
| Reintentos y DLQ | `KafkaConsumerGuard` del `@poc/kafka-toolkit`, como los otros cuatro consumidores | Un fallo técnico (payload inválido) se reintenta 3 veces (1s/2s/4s) y, si persiste, termina en `activation.events.dlq` con los headers `x-dlq-*` del grupo `loyalty-svc`. El premio es re-entrante porque el índice único descarta el segundo intento. |

**Implementado:**

- `apps/loyalty-service`: app NestJS sin HTTP (`main.ts` solo arranca el microservicio Kafka, sin `listen()`), con `ConfigModule` + `MongooseModule`.
- `src/loyalty/point-award.schema.ts`: colección `points_awards` (`customerId`, `activationId`, `eventId`, `eventType`, `planId`, `points`, `awardedAt`, `topic`, `partition`, `offset`, `payload`) con los índices `activationId_unique` (único) y `customerId_lookup`. `model.init()` en `onModuleInit` garantiza que el índice existe antes de consumir.
- `src/loyalty/loyalty.service.ts`: `award()` inserta el premio y, si el insert choca con `activationId_unique`, lo descarta con `isDuplicateKey` (WARN `Puntos ya otorgados, duplicado descartado`). Cualquier otro error se propaga para que el guard reintente.
- `src/loyalty/loyalty.consumer.ts`: un `@EventPattern(TOPICS.activationEvents)`; ignora `ActivationFailed` y envuelve el premio con `KafkaConsumerGuard.run(...)`.
- `src/loyalty/loyalty.module.ts`: importa `KafkaToolkitModule` (guard + DLQ) y `MongooseModule.forFeature`.
- Infra: `Dockerfile` copia el manifiesto nuevo y acepta `APP=loyalty-service`; `docker-compose.yml` suma el servicio con `profiles: ["loyalty"]` (base `loyalty`, grupo `loyalty-svc`, `depends_on` de kafka/mongo); `pnpm-lock.yaml` con el importer nuevo.
- `README.md`: sección nueva "Escenarios 3–5 (guion de la demo)" con los comandos, qué observar y cómo limpiar/resetear. No se tocó el estado general, la arquitectura ni los límites (eso es del incremento 6).

**Verificación (2026-12-02):**

- `pnpm --filter @poc/loyalty-service build` y `lint` → sin errores (oxlint `--type-aware`).
- `docker compose config --services` **sin** perfil → no lista `loyalty-service`; **con** `--profile loyalty` → sí. `docker compose up -d` no creó ningún container de loyalty; `docker compose --profile loyalty up -d loyalty-service` lo dejó `running`.
- **Escenario 3 (servicio caído):** con `notification-service` detenido, el grupo `notification-svc` quedó **sin miembros activos** y con `LAG` 1 en cada una de las 3 particiones de `activation.events` (3 en total). Al volver a levantarlo, el lag bajó a 0 y llegó **1 email por activación** (3 en total, sin duplicados).
- **Escenario 4 (escalado):** con `--scale billing-service=2` el grupo `billing-svc` mostró **2 miembros** con 3 particiones cada uno (las 6 de `activation.requested` + `activation.events` repartidas entre los dos). Los 3 `customerId` del ejemplo cayeron en **3 particiones distintas** de `activation.requested` (los log-end-offset pasaron de 74/71/74 a 75/72/75) y las 3 activaciones terminaron `ACTIVE` con historial completo y **1** cuenta en `billing.billing_accounts` cada una. Al volver a `--scale billing-service=1`, el único consumidor recuperó las 6 particiones.
- **Escenario 5 (replay):** con el grupo `loyalty-svc` nuevo y la base vacía, loyalty leyó **todo** el historial retenido de `activation.events` (offsets 62/63/69 = log-end, lag 0) y dejó **87 premios para 87 activaciones distintas**: exactamente los 87 `ActivationCompleted` que habían registrado notification y `crm-analytics`. Los demás servicios no cambiaron (mismo número de notificaciones, de cuentas y de filas en `event_log`).
- **Idempotencia:** re-publicado en `activation.events` el `ActivationCompleted` original de `act-035826` (mismo `eventId`), el log mostró `Puntos ya otorgados, duplicado descartado` y `points_awards` siguió con **87** filas (1 para esa activación).
- **Replay repetido:** borrado el grupo `loyalty-svc` (offsets) y vuelto a levantarlo con la base intacta → reprocesó todo el historial otra vez, descartó cada copia repetida (el topic tiene 96 `ActivationCompleted` para 88 activaciones distintas: 80 aparecen 1 vez y 8 aparecen 2 veces) y el total de premios quedó en **87** (87 activaciones distintas), sin duplicar.
- **Reintentos y DLQ:** un `ActivationCompleted` con `planId: { poison: true }` (error de validación de Mongoose) mostró `Intento 1/4 ... 1000 ms`, `2/4 ... 2000 ms`, `3/4 ... 4000 ms` y terminó en `activation.events.dlq` con `x-dlq-consumer-group = loyalty-svc`, `x-dlq-attempts = 4`, `x-dlq-error-name = ValidationError` y el origen (topic/partition/offset). No quedó ningún premio para ese evento. (El mensaje envenenado lo consumieron también los demás grupos del topic: es justamente el fan-out — notification lo registró y CRM lo guardó en `event_log`.)
- **Reset del replay (procedimiento corregido el 2026-12-02, por un hallazgo del owner):** el README mandaba dropear la base **antes** de borrar el grupo. Eso falla con `GroupNotEmptyException: The group is not empty` —parar el contenedor no implica salir del grupo: el consumidor sigue figurando como miembro ~15 s— y, si ya se dropeó la base, deja el peor estado posible (base vacía + offsets confirmados → el replay no reprocesa nada y parece que loyalty no funciona). Orden correcto y **verificado ejecutando el bloque del README**: parar → esperar `Consumer group 'loyalty-svc' has no active members.` → borrar el grupo → dropear la base → levantar. En la corrida de verificación el grupo recién quedó sin miembros en el **intento 8** (~14 s de espera), el `--delete` respondió `Deletion of requested consumer groups ('loyalty-svc') was successful.` y, tras levantar el servicio, el replay volvió a trabajar: **102 premios para 102 activaciones distintas (10.200 puntos)** y lag 0 en las 3 particiones (offsets 71/72/78 = log-end).
- **Lag 0 ≠ "el replay terminó" (hallazgo del owner, 2026-12-02):** en esa misma corrida, a los **3 segundos** del arranque el grupo ya mostraba **lag 0 con 97 premios**, y la corrida terminó con **102**. Los offsets y el log-end (`activation.events` 71/72/78) eran los mismos en las dos mediciones: el consumidor **confirma los offsets por lote**, así que el lag puede llegar a 0 un instante antes de que terminen los últimos efectos (un mensaje con backoff 1s/2s/4s). El criterio correcto para dar el replay por terminado es que **el número de filas se estabilice** (contar dos veces con unos segundos de diferencia) y recién después mirar el lag; así queda escrito en el README. El cruce con CRM de esa corrida dio **103 `ActivationCompleted` distintos vs 102 premios**: la diferencia es exactamente **1**, el mensaje envenenado `inc5-poison-*` (`planId: {poison: true}`) que loyalty rechaza (validación de Mongoose) → 4 intentos (1s/2s/4s) → `activation.events.dlq` con `x-dlq-consumer-group: loyalty-svc`, `x-dlq-attempts: 4` y `x-dlq-error-name: ValidationError`, **sin premio**. El fan-out lo consumieron también notification (que lo manda por email) y CRM (que lo registra en `event_log`). Ojo: **cada replay reprocesa ese poison y agrega otra copia a la DLQ** (mismo `eventId`, distinto `x-dlq-failed-at`), así que un probe tiene que contar la DLQ **por `eventId`/origen**, nunca por cantidad total de mensajes.
- Regresión: `pnpm smoke` y `pnpm ws:probe` verdes con `loyalty-service` en el stack. `pnpm idempotency:probe` también verde.
- **Hallazgo ajeno a este incremento (para el cierre de fase):** `pnpm crm:probe` **pasa** con todos sus asserts verdes (975 duplicados descartados en el replay, sin duplicados ni pérdidas, DLQ ok, grupo `crm-analytics-svc` con lag 0 y los topics de negocio sin cambios), pero **excede su timeout por defecto de 120 s**: hay que correrlo con `CRM_PROBE_TIMEOUT_MS=420000`. La causa no es loyalty: el historial de la demo acumuló **29 mensajes envenenados** (`activation.requested` 9, `billing.events` 19, `activation.events` 1) y en cada replay el guard los reintenta con backoff 1s/2s/4s (~7 s cada uno) antes de mandarlos otra vez a la DLQ. Como el consumidor de Nest procesa las particiones de a una, el replay tarda ~3–5 min. Cada corrida de `dlq:probe` y de `crm:probe` deja un poison nuevo en el topic, así que el problema se auto-acelera con cada corrida.

**Verificación / DoD:**

- [x] `docker compose up -d` no levanta loyalty; `docker compose --profile loyalty up -d loyalty-service` sí.
- [x] Escenario 3: el lag se ve en Kafka UI y los 3 emails llegan al levantar notification, exactamente una vez.
- [x] Escenario 4: Kafka UI muestra 2 consumidores de billing con las 3 particiones repartidas; las 3 activaciones terminan bien y no hay cuentas duplicadas; se puede volver a 1 instancia.
- [x] Escenario 5: loyalty procesa el historial desde el inicio, otorga una vez por activación completada y no afecta a los demás servicios.
- [x] Los comandos y resultados esperados de los 3 escenarios están en el README.
- [x] `pnpm smoke` y `pnpm ws:probe` siguen verdes.
- [x] Build y lint de la app nueva pasan.

**Conceptos para aprender:**

- Consumer lag: la diferencia entre lo escrito y lo consumido; por qué apagar un servicio no pierde mensajes.
- Consumer group, particiones y rebalanceo: por qué escalar a 2 instancias reparte particiones en vez de duplicar trabajo, y por qué no se puede escalar más que particiones.
- `fromBeginning` / `auto.offset.reset=earliest`: qué pasa con un grupo nuevo y por qué hay que borrar el offset para repetir el replay.
- Fan-out: cada grupo recibe su propia copia del mismo mensaje.
- Perfiles de Compose: por qué un consumidor de demo no arranca por defecto.

**Handoff para el incremento 6:**

- **Topic, base y efecto de loyalty:** `activation.events` → `ActivationCompleted` → 100 puntos en `loyalty.points_awards` (una fila por activación), grupo `loyalty-svc`, base `loyalty`.
- **Idempotencia:** índice único `activationId_unique` (una activación, un premio). **No** hay `processed_events` en loyalty, igual que en CRM.
- **Perfil de Compose:** `docker compose --profile loyalty up -d loyalty-service`. El `up` normal no lo levanta.
- **Reset del replay:** parar el servicio → **esperar a que el grupo no tenga miembros activos** (`--describe --group loyalty-svc --members` → `Consumer group 'loyalty-svc' has no active members.`; parar el contenedor no alcanza) → **borrar el grupo `loyalty-svc`** (los offsets) → **después** dropear la base `loyalty` → volver a levantar. Con solo uno de los dos resets el replay no arranca desde el principio, y con el orden inverso un `--delete` fallido deja base vacía + offsets confirmados.
- **Comandos de los escenarios 3–5:** están en el README, sección "Escenarios 3–5 (guion de la demo)". Los tres fueron ejecutados y observados el 2026-12-02 (lag 3 → 0 con 3 emails; 2 consumidores de billing con las 6 particiones repartidas y 3 activaciones `ACTIVE` sin cuentas duplicadas; replay del historial con 87 premios para 87 activaciones).
- **Limitaciones que quedan:** no hay HTTP ni UI para loyalty ni para el CRM; `points_awards` no tiene TTL; el total por cliente es una agregación, no un contador materializado; el replay depende de un grupo/base sin estado previo; el estado general del README (arquitectura, límites, roadmap) todavía no menciona ni a CRM ni a loyalty.
- **Pendiente para el cierre (ajeno al incremento 5):** `pnpm crm:probe` ya no entra en su timeout por defecto de 120 s porque el historial tiene 29 mensajes envenenados que cada replay reintenta con ~7 s de backoff (ver la verificación de arriba). Dos salidas posibles: subir el `CRM_PROBE_TIMEOUT_MS` por defecto o hacer que el probe no deje un poison nuevo en el topic en cada corrida. No se tocó `scripts/crm-probe.mjs` porque es del incremento 4.
- **Lo que falta para cerrar la fase:** `pnpm phase3:probe` (no existe todavía), actualizar el estado/arquitectura/límites del README y de `AGENTS.md`, y dejar el plan con estado "completa".

### 6. Cierre de Fase 3

**Estado:** completado (2026-12-02).

**Objetivo:** que la fase sea demostrable y repetible desde cero, y que el repo lo refleje. La aceptación de Fase 3 no puede depender de pasos manuales no documentados.

**Contexto mínimo:**

- Todos los incrementos anteriores implementados y verificados.
- `pnpm smoke` cubre los escenarios 1–2 y sigue siendo la aceptación base.
- La Fase 3 agrega duplicados y DLQ, que no están en `smoke`; el plan los separa en `pnpm phase3:probe`.
- README y AGENTS.md deben quedar en el estado final; las sesiones anteriores actualizaron lo suyo, pero el cierre agrega el probe, los escenarios y el estado completo de la fase.
- Los escenarios 3–5 se documentan en el README (decisión de fase).
- `docker compose down` + `docker compose up -d --build` es el arranque limpio.

**Qué tiene que quedar (resultado observable):**

- `pnpm phase3:probe` verifica de forma repetible: un evento reentregado no duplica cuenta/orden/email/historial y un mensaje técnicamente fallido termina en la DLQ sin bloquear el flujo.
- El probe no requiere pasos manuales y falla con un mensaje claro si algo no se cumple.
- `pnpm smoke` y `pnpm ws:probe` siguen verdes.
- README: estado Fase 3, arquitectura con `crm-analytics` y loyalty, consumers por topic, comandos de los escenarios 3–5, límites (outbox, email at-least-once, una sola instancia de `activation-api`, reproceso manual de DLQ).
- AGENTS.md: estado del repo (Fase 1 + 2 + 3), comandos nuevos, gotchas (`processed_events`, reintentos/DLQ, perfil loyalty, probe), limitaciones y próximo paso (Fase 4 opcional).
- El plan queda con estado "completa" y el handoff final.
- Un stack limpio ejecuta los 5 escenarios en menos de 15 minutos.
- El owner puede explicar el flujo sin leer el código. *(Tarea humana.)*

**Fuera de alcance:**

- Outbox, Schema Registry, OpenTelemetry, autenticación.
- Cambios de UI no pedidos.
- Reproceso automático de DLQ.
- Agregar escenarios nuevos fuera de 1–5.

**Decisiones para tomar y registrar en la sesión:**

- ¿Cómo inyecta y consume el probe los eventos duplicados y el mensaje fallido? (KafkaJS, HTTP, Mongo, Kafka UI no interactivo).
- ¿Qué asserts exactos hacen falta para duplicados y DLQ?
- ¿El probe requiere un stack limpio o funciona sobre uno ya usado?
- ¿Cuánto detalle va en README y cuánto en AGENTS.md para no duplicar?
- ¿Se agrega algún comando de reset o de ayuda a la demo?

**Decisiones tomadas (2026-12-02):**

| Pregunta | Elección | Por qué |
|---|---|---|
| Cómo se inyecta y consume el duplicado | El probe re-publica el **sobre original** (mismo `eventId`, misma key) con KafkaJS y después compara topics, Mongo, Mailpit y `processed_events` | Es la reentrega real que hace Kafka: no simula nada y no toca código de producción. Publicar un evento nuevo con el mismo contenido no probaría idempotencia. |
| Qué asserts exactos hacen falta | Duplicado: 1 cuenta, 1 orden, 1 notificación, 1 email, historial y `updatedAt` sin cambios, 1 `BillingAccountCreated`/`ProvisioningCompleted`/`ActivationCompleted`, 1 fila por `eventId` en `processed_events` y en `event_log`. DLQ: headers `x-dlq-*` completos, `attempts = 4`, ≥7 s, 0 filas en `processed_events`, y un evento válido posterior en la misma partición que sí se procesa. Negocio: `FAILED` con 1 `BillingFailed` y **0** entradas en las 4 DLQ | Cada assert mira un efecto observable en un servicio distinto, así que un falso positivo (contar la copia del propio probe, por ejemplo) no puede pasar inadvertido. |
| ¿Stack limpio o stack usado? | **Los dos.** El probe es **dirigido**: no reproduce el historial, solo publica lo que necesita | Un probe que reprocesa todo el historial es lento en un stack con historia (minutos) y depende del timeout. Uno dirigido corre en ~1 min y da el mismo veredicto en un stack recién creado y en uno con cientos de mensajes. |
| Cómo se prueba que la reentrega ya se procesó | Con un **canario**: una activación real con el **mismo `customerId`** (misma key → misma partición) publicada *después* de las reentregas | El consumidor confirma los offsets **por lote**: un offset avanzado no prueba que el handler terminó. Kafka consume una partición en orden, así que cuando los efectos del canario se ven, las reentregas ya se procesaron. Es la prueba concluyente. |
| Cómo se evita contar la copia del propio probe | El probe anota `topic:partition:offset` de cada mensaje que publica y excluye esos offsets al contar | El mensaje re-publicado es un mensaje real del topic: contarlo como "el consumidor publicó dos veces" es un falso positivo (pasó en la primera corrida). |
| ¿`phase3:probe` incluye `crm:probe`? | **No.** La aceptación completa de Fase 3 es la **suma** de los probes; `phase3:probe` es el resumen rápido y dirigido | `crm:probe` hace el replay pesado: reprocesa todo el historial y cada poison acumulado le suma ~7 s de reintentos (con 29 poisons: 3–5 min). Encadenarlo dentro del probe de cierre duplicaría el trabajo y rompería el criterio de "todo en menos de 15 minutos". Cada probe se puede correr y leer por separado, que además es más útil para debuggear. |
| Reutilización de helpers | Nueva `scripts/lib/probe-kit.mjs` con la libreta compartida (API, Kafka, Mongo, esperas, escaneo de topics con headers `x-dlq-*`) | El probe nuevo la usa. Los probes de los incrementos 1–4 conservan sus copias locales: pertenecen a incrementos cerrados y tocarlos agregaría riesgo sin valor para el cierre. |
| Poison del escenario de DLQ | `planId: { poison: true }` en `activation.requested` (CastError de Mongoose) | Es el mismo fallo reproducible que usa `dlq:probe`, y **no** rompe a CRM (que lo registra sin reintentar), así que no empeora el replay de CRM. |
| Timeout de `crm:probe` | Sube de 120 s a **600 s** (`CRM_PROBE_TIMEOUT_MS`) y el probe imprime el **censo de poisons** | El replay reprocesa todo el historial y cada mensaje envenenado vuelve a pagar los 3 reintentos (1s/2s/4s). Con 29 poisons acumulados el replay tarda 3–5 min: el probe se caía por timeout aunque todos sus asserts fueran verdes. Con el censo, el operador entiende por qué tardó. |
| ¿Cuánto detalle en README y cuánto en AGENTS.md? | README = el detalle (estado, arquitectura con CRM y loyalty, tabla de consumidores por topic, qué cubre cada probe, comandos exactos de los escenarios 3–5, límites). AGENTS.md = el resumen operativo para el que llega después | Es la decisión de fase: el README es la entrada del repo y `AGENTS.md` no debe duplicar los bloques largos. |
| ¿Se agrega algún comando de reset o de ayuda? | No. El README documenta el reset del replay de loyalty (borrar el grupo **antes** de dropear la base) y el caso borde de "el grupo no existe" | Un script de reset agregaría una superficie más que mantener para algo que se usa una vez por corrida de demo. |

**Implementado:**

- `scripts/lib/probe-kit.mjs` (nuevo): `createProbeKit({ prefix, apiUrl, kafkaBrokers, timeoutMs, pollMs })` devuelve `fail`/`check`/`sleep`/`waitUntil`/`waitUntilOrFail`, el cliente Kafka con `scanTopic` (que siempre interpreta los headers `x-dlq-*`), `publish`/`republishRaw`, `waitForCommittedOffset` y los helpers de API (`waitForApi`, `createActivation`, `getActivation`, `waitForStatus`). Suma `safeDetails`/`formatDetails` para que un error con referencias circulares no tape el mensaje real.
- `scripts/phase3-probe.mjs` (nuevo): 3 escenarios dirigidos.
  - **Escenario 1 — reentrega sin duplicados:** crea una activación real, re-publica los sobres originales de `ActivationRequested`, `BillingAccountCreated` y `ActivationCompleted` (mismo `eventId`, misma key), y después publica el **canario**. Compara antes/después: 1 cuenta en `billing.billing_accounts`, 1 orden en `provisioning.provisioning_orders`, 1 notificación, **1** email en Mailpit, historial y `updatedAt` sin cambios, 1 resultado por evento en los topics, 1 fila por `eventId` en `processed_events` (billing, provisioning y `activation_api`) y en `crm_analytics.event_log`. Excluye del conteo los offsets que el propio probe publicó.
  - **Escenario 2 — fallo técnico a la DLQ:** publica un `ActivationRequested` con `planId: { poison: true }` y espera a que aparezca en `activation.requested.dlq` para los grupos `billing-svc` y `provisioning-svc`, con los headers `x-dlq-*` (motivo, error, origen, grupo, `attempts = 4`, `eventId`, `eventType`) y **≥7 s** de espera acumulada (1s+2s+4s). Verifica que el `eventId` **no** quedó en `processed_events` y que un mensaje válido publicado después en la misma partición se procesa normal (la partición no quedó bloqueada).
  - **Escenario 3 — fallo de negocio sin DLQ:** `simulateFailure=billing` termina `FAILED` con exactamente 1 `BillingFailed` y **0** entradas en las 4 DLQ.
  - Imprime un resumen por escenario con su duración y un JSON final con los conteos.
- `package.json`: script raíz `phase3:probe`.
- `scripts/crm-probe.mjs`: timeout por defecto 120 s → **600 s**, censo de poisons (`crmPoisonReason` + `countCrmPoison`) impreso antes de empezar y incluido en el diagnóstico de timeout del replay.
- `README.md`: reescrito al estado de Fase 3 completa — estado, arranque, tabla de probes con qué verifica cada uno y cuánto tarda, criterios de "la aceptación completa es la suma de los probes", escenarios 3–5 con los comandos exactos (incluido el reset del replay con el orden correcto y el caso borde del grupo inexistente), arquitectura (mermaid + tabla de topics y consumidores), desarrollo local, configuración, decisiones y límites (outbox, email at-least-once, reproceso manual de DLQ, una sola instancia de `activation-api`, `event_log` y `points_awards` sin TTL, lag 0 ≠ "terminó", roadmap de Fase 4).
- `AGENTS.md`: estado del repo (Fase 1 + 2 + 3 completas), el comando `phase3:probe` y los nuevos, los gotchas del cierre (canario en vez de offset, no contar la copia propia, censo de poisons, lag 0 ≠ terminó) y una sección de limitaciones y próximo paso (Fase 4 opcional).

**Verificación (2026-12-02):**

- `pnpm phase3:probe` → **verde, 3 escenarios**, en los dos estados del stack:
  - **Stack usado** (cientos de mensajes, ~29 poisons, `event_log` con 947 documentos, logs de container de MB): 3 reentregas → 0 duplicados, 1 email, historial de 4 entradas; DLQ de billing en 12 210 ms y de provisioning en 19 130 ms; fallo de negocio `FAILED` con 0 entradas en las DLQ. **Total: 61 s.**
  - **Stack limpio** (`docker compose down` + `docker compose up -d --build`): mismos 3 escenarios verdes. **Total: 64 s.**
- `pnpm crm:probe` → **verde** con el timeout nuevo: en el stack limpio el censo dijo `1 mensajes que CRM no puede procesar (billing.events: 1) ... suman al menos ~7 s` y el replay dejó **80 documentos antes y 80 después** (93 duplicados descartados), 0 eventos nuevos y los log-end-offsets de los 4 topics de negocio sin moverse. En el stack usado (947 documentos, 19 poisons) el replay también fue verde.
- **Los seis probes, en el stack limpio** (`docker compose down` + `docker compose up -d --build`): `smoke` **verde** (2 escenarios: `ACTIVE` con email y `FAILED` con compensación y email) en 6,9 s; `ws:probe` **verde** (CORS + orden de snapshots `PENDING → IN_PROGRESS → terminal` en los dos escenarios) en 11,7 s; `idempotency:probe` **verde, 8 escenarios** en 127,5 s; `dlq:probe` **verde, 4 escenarios** en 266,6 s (DLQ de billing 12 519 ms, de provisioning 18 730 ms, del agregador 12 055 ms y de notification 62 880 ms con el reproceso manual que manda **1** email); `crm:probe` **verde, 6 escenarios** en 378,9 s; `phase3:probe` **verde, 3 escenarios** en 63,6 s. **Total: ~8 min** (muy por debajo del criterio de 15 min).
- **Los escenarios 1–5, ejecutados y observados sobre el stack limpio:**
  - **1 y 2 (vía `pnpm smoke`):** camino feliz `ACTIVE` con 4 eventos y email "Tu servicio está activo (...)"; fallo de provisioning `FAILED` con 5 eventos (incluida la compensación `BillingAccountCancelled`) y email de error.
  - **3 (servicio caído):** con `notification-service` detenido, el grupo `notification-svc` mostró **LAG 1 en cada una de las 3 particiones** de `activation.events` (3 en total); al levantarlo, el lag bajó a 0 y llegó **1 email por cliente** (3 emails, sin duplicados).
  - **4 (escalado):** con `--scale billing-service=2` el grupo `billing-svc` mostró **2 miembros con 3 particiones cada uno** (las 6 de `activation.requested` + `activation.events`); las 3 activaciones con `customerId` distintos terminaron **ACTIVE** con el historial completo y **1** documento en `billing.billing_accounts` cada una. Al volver a `--scale billing-service=1`, el único consumidor recuperó las 6 particiones.
  - **5 (replay):** con el grupo `loyalty-svc` nuevo y la base vacía, loyalty leyó **todo** el historial retenido de `activation.events` (lag 0 en las 3 particiones) y dejó **16 premios para 16 activaciones distintas**, exactamente los 16 `ActivationCompleted` que registró notification. El log mostró `Puntos ya otorgados, duplicado descartado` para la reentrega que dejó el `dlq:probe`.
- **El reset del replay, ejecutado con el bloque del README y con el orden correcto** (parar → esperar `Consumer group 'loyalty-svc' has no active members.` → borrar el grupo → dropear la base → levantar): el `--delete` respondió `Deletion of requested consumer groups ('loyalty-svc') was successful.`; el replay volvió a trabajar y el conteo se **estabilizó en 16** (16 → 8 s → 16) con lag 0 en las 3 particiones.
- **El caso borde del grupo inexistente, verificado:** repetir el `--delete` sobre un grupo ya borrado responde `Error: Deletion of some consumer groups failed: * Group 'loyalty-svc' could not be deleted due to: ... GroupIdNotFoundException: The group id does not exist.` y el `--describe` responde `... GroupIdNotFoundException: Group loyalty-svc not found.` No es un problema: los offsets ya estaban borrados y se sigue adelante. **Ojo:** el texto exacto depende de la versión de Kafka; el README muestra la salida real de este repo.
- `docker compose down` + `docker compose up -d --build` → **90 s**: kafka/mongo/mailpit `healthy`, `kafka-init`/`mongo-init` `exited (0)`, las 5 apps Nest `running`, `demo-ui` `healthy`, `crm-analytics-service` presente y `loyalty-service` **solo** con `--profile loyalty`.
- **Ojo con `docker compose down` y el perfil:** el container de loyalty **sobrevive** al `down` sin perfil (Compose no lo ve sin `--profile loyalty`), así que sigue corriendo contra el Kafka y el Mongo nuevos. Para un stack realmente limpio: `docker compose --profile loyalty rm -sf loyalty-service`.
- **Lints y builds:** `lint` (oxlint `--type-aware`) verde en las 7 apps y en `kafka-toolkit`; `@poc/contracts` no tiene script `lint` (su equivalente es `check`, que pasa); `pnpm --filter @poc/kafka-toolkit test` → **17/17** tests; `pnpm --filter @poc/demo-ui build` → verde; el `docker compose up -d --build` compila contratos, toolkit y las 5 apps sin errores.

**Verificación / DoD:**

- [x] `pnpm phase3:probe` verde en un stack limpio y en uno ya usado.
- [x] `docker compose down` + `docker compose up -d --build`: kafka/mongo/mailpit healthy, init jobs exited (0), las apps corriendo, `demo-ui` healthy y `crm-analytics` presente; loyalty solo con perfil.
- [x] Escenarios 1–5 ejecutados y observados; 3–5 documentados en el README; duración total <15 min.
- [x] `pnpm smoke` y `pnpm ws:probe` verdes.
- [x] README, AGENTS.md y este plan reflejan la Fase 3; no queda texto que diga "Fase 3 sin plan" ni "sin reintentos/DLQ".
- [x] Build y lint de las apps tocadas pasan.

**Conceptos para aprender:**

- Prueba de aceptación vs prueba unitaria: el probe no prueba una función, prueba una propiedad del sistema completo.
- Verificación repetible de idempotencia y DLQ: por qué una prueba dirigida es más útil que una que reprocesa todo.
- Por qué "el offset avanzó" no es una prueba, y cómo reemplazarla con un orden real (canario).
- Documentación como parte del DoD: el README es la primera puerta del repo.
- Arranque limpio y diferencia entre "funciona en mi stack" y "funciona desde cero".

**Handoff final:**

- **Estado final del repo:** Fase 1 + Fase 2 + Fase 3 completas y verificadas. Los seis comandos de aceptación (`smoke`, `ws:probe`, `idempotency:probe`, `dlq:probe`, `crm:probe`, `phase3:probe`) verdes; `phase3:probe` es el resumen de Fase 3 y tarda ~1 min en stack limpio y usado.
- **Qué se puede mostrar en la demo:** el camino feliz con email y actualización en vivo por WebSocket, el fallo de negocio con compensación (`BillingAccountCancelled`), el lag de un consumidor caído, el reparto de particiones al escalar billing, el replay del historial con un consumidor nuevo (loyalty) y las DLQ con sus headers.
- **Qué no se puede mostrar:** alta disponibilidad, autenticación, el push entre varias instancias de `activation-api`, ni el reproceso automático de la DLQ.
- **Limitaciones conocidas:** sin outbox (la idempotencia evita duplicados, no pérdidas); email at-least-once; reproceso de DLQ manual; una sola instancia de `activation-api` (sin adapter de Socket.IO); `event_log` y `points_awards` sin TTL; el orden entre topics es por relojes, no por Kafka; la UI solo lista las activaciones creadas en ese navegador; Mongo es un replica set de un nodo.
- **Candidatos de Fase 4 (opcional, no planificada aquí):** outbox transaccional (elimina la ventana commit→publish), Schema Registry (contratos versionados) y OpenTelemetry (trazas distribuidas). También quedan sobre la mesa: adapter de Socket.IO para varias instancias, política de retención de `event_log`/`points_awards` y reproceso automático de la DLQ.

## Definición de Terminado de la fase

- [x] Cada consumidor que hace efectos de negocio tiene `processed_events`; reenviar un evento procesado no duplica cuentas, órdenes, historial ni emails. (CRM y loyalty no lo necesitan: su barrera es un índice único.)
- [x] Un fallo técnico se reintenta 3 veces (1s/2s/4s), termina en `<topic>.dlq` con el error en headers y no bloquea la partición.
- [x] `crm-analytics` guarda cada evento una sola vez y puede reprocesar el historial desde el inicio.
- [x] `loyalty` arranca con perfil propio, lee desde el inicio y no afecta a los demás consumidores.
- [x] Los escenarios 3, 4 y 5 se ejecutan y se observan en Kafka UI/Mongo.
- [x] La traza de una activación se reconstruye por `correlationId`.
- [x] `docker compose up -d --build` levanta todo (loyalty solo con perfil) y `pnpm smoke`/`pnpm ws:probe` están verdes.
- [x] `pnpm phase3:probe` está verde y cubre duplicados + DLQ (en stack limpio y en stack usado).
- [x] `README.md` y `AGENTS.md` reflejan la Fase 3; este plan queda cerrado.
- [ ] El owner puede explicar el flujo sin leer el código. *(Tarea humana.)*

## Riesgos y límites conocidos

- **Falta de outbox:** un crash entre el efecto en Mongo y la publicación puede perder el evento resultante. Fase 4.
- **Email at-least-once:** un crash después de enviar y antes de marcar `SENT` puede duplicar un email; el reenvío de un evento ya procesado no.
- **DLQ compartida:** varios grupos consumen el mismo topic; los headers deben decir qué grupo falló. El reproceso es manual.
- **Replay de loyalty:** depende de un grupo/base sin estado previo; si ya corrió, hay que resetear offsets o usar un grupo nuevo.
- **Escenario 4:** para ver particiones repartidas hacen falta 3 `customerId` distintos.
- **Mensaje inválido:** un JSON malformado puede fallar antes del handler; la prueba de DLQ debe usar un fallo técnico reproducible.
- **Sin UI para CRM/loyalty/DLQ:** la observación es Mongo, logs y Kafka UI.
- **Una sola instancia de activation-api:** el WebSocket sigue sin adapter; el escalado del escenario 4 es solo de billing.
- **Sin tests de integración automatizados:** el helper de idempotencia y el reintento/DLQ tienen tests unitarios, pero la atomicidad real de Mongo, los offsets y los topics se verifican con `smoke`, `ws:probe`, `idempotency:probe`, `dlq:probe`, `crm:probe` y `phase3:probe`.
- **La DLQ se acumula entre corridas:** cada replay reprocesa los poisons y agrega otra copia (mismo `eventId`). Los probes cuentan por `eventId`/origen, no por cantidad total.
- **Publicación sin outbox:** la idempotencia evita duplicados, no pérdidas por crash entre commit y publish.

## Handoff

- **Estado del repo:** **Fases 1, 2 y 3 completas y verificadas** (2026-12-02). Los seis comandos de aceptación verdes: `pnpm smoke`, `pnpm ws:probe`, `pnpm idempotency:probe`, `pnpm dlq:probe`, `pnpm crm:probe` y `pnpm phase3:probe`; UI en <http://localhost:5173>, Kafka UI en <http://localhost:8080>, Mailpit en <http://localhost:8025>.
- **Línea base:** `docker compose up -d --build` (90 s) levanta todo y los seis probes pasan en ~8 min en total.
- **Decisiones confirmadas por el owner (2026-12-02):** los probes de los incrementos 1–4 **conservan sus helpers locales** y no se migran a `scripts/lib/probe-kit.mjs`. La libreta queda disponible para los probes nuevos: unificar no cambia ninguna conducta observable y obligaría a re-verificar probes de incrementos ya cerrados.
- **Nuevo en el incremento 1:** `libs/kafka-toolkit` (`processed_events`, `runOnce` transaccional, `hasProcessed`, `KafkaToolkitModule`), wiring en billing y provisioning, `pnpm idempotency:probe`, 5 tests unitarios en la librería, `@poc/kafka-toolkit` en el `Dockerfile` y en los manifiestos de los workspaces.
- **Nuevo en el incremento 2:** `activation-api` usa el mismo toolkit: `activation_api.processed_events`, `runOnce` envolviendo el efecto de la saga (`activations` con `{ session }`) y publicación de snapshots + resultado después del commit. `pnpm idempotency:probe` pasa a 8 escenarios (4 de billing/provisioning + 4 del agregador: resultados felices, fallo, `BillingAccountCancelled` y resultado tardío) y verifica también los índices en `activation_api`.
- **Nuevo en el incremento 3:** `retry.ts` y `dlq.ts` puros + `DlqPublisherService` + `KafkaConsumerGuard` en `@poc/kafka-toolkit` (17 tests); los cuatro consumidores envuelven su handler con el guard; la notificación retoma `PENDING`/`FAILED` y relanza el fallo de envío; `pnpm dlq:probe` con 4 escenarios. La DLQ conserva key/value/headers y agrega `x-dlq-*`; un mensaje en la DLQ no queda en `processed_events`.
- **Nuevo en el incremento 4:** `apps/crm-analytics-service` (sin HTTP, sin productores) consume los 4 topics de negocio con el grupo `crm-analytics-svc` y `fromBeginning: true`, y escribe una fila por evento en `crm_analytics.event_log`. Su idempotencia es **solo** el índice único `eventId_unique` (sin `processed_events`): el duplicado se descarta con `isDuplicateKey`. Traza por `correlationId` ordenada por `occurredAt`/`receivedAt`. `pnpm crm:probe` con 6 escenarios (índices, feliz, fallido, traza, replay sin duplicar ni publicar, fallo técnico a DLQ y grupo en Kafka).
- **Nuevo en el incremento 5:** `apps/loyalty-service` (sin HTTP, sin productores) consume `activation.events` con el grupo `loyalty-svc` y `fromBeginning: true`, y otorga 100 puntos por cada `ActivationCompleted` en `loyalty.points_awards`. Su idempotencia es **solo** el índice único `activationId_unique` (sin `processed_events`): una activación, un premio, aunque el mensaje se reentregue o se reprocese el historial. Vive en el **perfil de Compose `loyalty`**: el `up` normal no lo levanta. El README suma la sección "Escenarios 3–5 (guion de la demo)" con los comandos, qué observar y cómo limpiar/resetear; los tres escenarios se ejecutaron y observaron (lag 3 → 0 con 3 emails; 2 consumidores de billing con las 6 particiones repartidas y 3 activaciones `ACTIVE` sin cuentas duplicadas; replay del historial con 87 premios para 87 activaciones).
- **Nuevo en el incremento 6 (cierre):** `scripts/lib/probe-kit.mjs` (libreta compartida de helpers de probes) y `scripts/phase3-probe.mjs` + script raíz `phase3:probe`: 3 escenarios dirigidos (reentrega sin duplicados, fallo técnico a la DLQ sin bloquear la partición, fallo de negocio sin DLQ), verdes en ~1 min tanto en stack limpio como usado. El `crm-probe` sube su timeout por defecto a 600 s y muestra el censo de poisons. README y `AGENTS.md` reescritos al estado final de Fase 3.
- **Limitaciones que siguen:** un crash entre commit y publish pierde el resultado (outbox, Fase 4); si la publicación a la DLQ falla, el consumidor se detiene sin confirmar el offset hasta reiniciar; el reproceso desde la DLQ es manual; `event_log` no tiene TTL; CRM no registra las DLQ y el orden entre topics es por relojes, no por Kafka; `points_awards` no tiene TTL y el total por cliente es una agregación, no un contador materializado; el replay de loyalty depende de un grupo/base sin estado previo; no hay HTTP ni UI para CRM ni para loyalty; **una sola instancia de `activation-api`** (el WebSocket no tiene adapter de Socket.IO).
- **Cómo probar el duplicado:** `pnpm phase3:probe` (resumen de Fase 3) o `pnpm idempotency:probe` (detalle por consumidor). Manual: `docker compose exec mongo mongosh` sobre `billing.processed_events`, `provisioning.processed_events` y `activation_api.processed_events`, y `docker compose logs activation-api | Select-String descartado`.
- **Cómo probar la DLQ:** `pnpm dlq:probe` inyecta fallos técnicos reproducibles y verifica reintentos, `<topic>.dlq`, headers, offsets y reproceso. Manual: `docker compose logs -f billing-service provisioning-service activation-api notification-service | Select-String "KafkaConsumerGuard"` y Kafka UI. **Contar la DLQ por `eventId`/origen, nunca por cantidad total**: cada replay reprocesa el poison y agrega otra copia (mismo `eventId`, distinto `x-dlq-failed-at`).
- **Cómo probar CRM:** `pnpm crm:probe` (desde la raíz: detiene y vuelve a levantar el container). Manual: `docker compose exec mongo mongosh --quiet --eval "db.getSiblingDB('crm_analytics').event_log.find({correlationId:'<id>'}).sort({occurredAt:1,receivedAt:1}).pretty()"` y `docker compose logs crm-analytics-service | Select-String "Evento duplicado descartado"`.
- **Cómo probar loyalty y los escenarios 3–5:** el README, sección "Escenarios 3–5 (guion de la demo)". Manual: `docker compose --profile loyalty up -d loyalty-service`, `docker compose exec mongo mongosh --quiet --eval "db.getSiblingDB('loyalty').points_awards.find().sort({awardedAt:1}).pretty()"` y `docker compose logs loyalty-service | Select-String "Puntos otorgados"`.
- **Próximo paso:** Fase 4 **opcional** (outbox transaccional, Schema Registry, OpenTelemetry). No está planificada: hay que abrir un plan nuevo si se decide arrancar.
- **Mantenimiento del plan:** cada sesión actualiza la sección de su incremento con lo implementado, las decisiones tomadas y el DoD verificado; luego actualiza este handoff y `AGENTS.md`.

## Referencias

- `AGENTS.md`
- `README.md`
- `docs/TP8_POC_Activacion_de_Servicios_con_Kafka.md`
- `docs/plan-fase-2.md`
- `docs/diagrams/incremento-3-websocket.md`
