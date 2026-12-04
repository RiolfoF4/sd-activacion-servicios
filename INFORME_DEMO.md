# Informe de Demostración - POC Activación de Servicios con Kafka

**Ingeniería en Sistemas de Información**  
**Sistemas Distribuidos - 2026**

# 1. Resumen
Esta POC demuestra que la activación de un plan de servicios puede resolverse mediante coreografía basada en eventos con Apache Kafka, sin llamadas directas entre servicios (sin HTTP/RPC entre ellos). Un cliente contrata un plan desde una UI en React, lo cual dispara facturación, aprovisionamiento, notificación y registro en CRM, coordinados exclusivamente por eventos en Kafka.

## Estado del proyecto
- Fases completadas: 1 (Base), 2 (Visible), 3 (Robusta) - todas verificadas
- Fase 4 (Opcional): Outbox transaccional, Schema Registry, OpenTelemetry - no implementada

## Stack tecnológico
| Componente | Tecnología |
|---|---|
| Mensajería | Apache Kafka (modo KRaft, 1 broker, 3 particiones/topic) |
| Servicios | NestJS + `@nestjs/microservices` (transporte Kafka) |
| Frontend | React + Vite + `socket.io-client` (WebSocket) |
| Persistencia | MongoDB (replica set `rs0`, 1 nodo, una base por servicio) |
| Observabilidad | Kafka UI (kafbat), Mailpit (email simulado) |
| Entorno | Docker Compose |
| Monorepo | pnpm workspaces (`libs/contracts`, `libs/kafka-toolkit`) |

## Requerimientos cubiertos
| ID | Requerimiento | Verificado en |
|---|---|---|
| RF-01 | UI para crear la activación (cliente, plan, modo de fallo) | Escenarios 1–4; `pnpm smoke` |
| RF-02 | `POST /activations` → `202` con `activationId`, estado `PENDING` | Escenarios 1–5; `pnpm smoke` |
| RF-03 | `ActivationRequested` publicado al crear la activación | `pnpm smoke`, `pnpm idempotency:probe` |
| RF-04 | Billing y provisioning procesan en paralelo y publican su resultado | Escenarios 1–2 |
| RF-05 | Ambos OK → `ACTIVE` + `ActivationCompleted` | Escenario 1; `pnpm smoke` |
| RF-06 | Algún fallo → `FAILED` + `ActivationFailed`; billing compensa | Escenario 2; `pnpm smoke`, `pnpm phase3:probe` |
| RF-07 | Email por cada `ActivationCompleted` / `ActivationFailed` | Escenarios 1–3; `pnpm smoke` |
| RF-08 | Timeline en vivo vía WebSocket | Escenarios 1–5; `pnpm ws:probe` |
| RF-09 | `GET /activations/:id` con estado e historial | Escenarios 1–5; `pnpm smoke`, `pnpm ws:probe` |
| RF-10 | CRM registra todos los eventos y puede reprocesar el historial | `pnpm crm:probe` |
| RNF-01 | Todo el entorno con `docker compose up` (excepto `loyalty-service`, perfil `loyalty`) | Sección 2; escenarios 1–5 |
| RNF-02 | Los eventos de un cliente se ordenan por `customerId` (clave de partición) | Sección 2; escenario 4 |
| RNF-03 | Un evento repetido no produce efectos duplicados | `pnpm idempotency:probe`, `pnpm phase3:probe` |
| RNF-04 | Un mensaje que falla 3 veces va a la DLQ y no bloquea la partición | `pnpm dlq:probe`, `pnpm phase3:probe` |
| RNF-05 | Un servicio caído y reincorporado procesa los pendientes sin perderlos | Escenario 3 |
| RNF-06 | Todos los eventos llevan `correlationId`; la traza se sigue punta a punta | `pnpm crm:probe`; sección 2 |
| RNF-07 | Contratos compartidos y versionados (`libs/contracts`, campo `version`) | Sección 9 (Decisiones técnicas) |

## Criterios de aceptación de la POC
- [x] `docker compose up` levanta todo sin pasos manuales (excepto `loyalty-service`, que vive en el perfil `loyalty`)
- [x] Los 5 escenarios del guion se ejecutan de punta a punta en menos de 15 minutos
- [x] Reenviar un evento procesado no genera duplicados (cuentas, órdenes, emails, historial)
- [x] Un mensaje inválido termina en DLQ y no bloquea la partición
- [x] Todos los eventos de una activación se rastrean por `correlationId`

Las siguientes secciones documentan cada escenario del guion con evidencias visuales y logs.

# 2. Arquitectura
`activation-api` es el único punto de entrada HTTP, todos los demás servicios reaccionan a eventos en Kafka.

```mermaid
flowchart TD
    UI[Demo UI - nginx :5173] -->|POST /activations| API[activation-api :3000]
    API -->|activation.updated| UI
    API -->|ActivationRequested| K[(Kafka)]
    K --> B[billing-service]
    K --> P[provisioning-service]
    B -->|billing.events| K
    P -->|provisioning.events| K
    K --> API
    API -->|activation.events| K
    K --> N[notification-service]
    K --> C[crm-analytics-service]
    K --> L[loyalty-service - perfil loyalty]
    N -->|SMTP| M[Mailpit :8025]

    subgraph MG[MongoDB - replica set rs0]
        DBA[(activation_api)]
        DBB[(billing)]
        DBP[(provisioning)]
        DBN[(notification)]
        DBC[(crm_analytics)]
        DBL[(loyalty)]
    end

    API -.-> DBA
    B -.-> DBB
    P -.-> DBP
    N -.-> DBN
    C -.-> DBC
    L -.-> DBL
```

## Componentes
- **Demo UI (React + Vite).** Formulario "Contratar plan" con cliente, plan y selector para forzar fallo en billing o provisioning. Muestra la timeline de eventos de cada activación, recibida por WebSocket.
- **activation-api (NestJS).** Expone `POST /activations` y `GET /activations/:id`, guarda la activación y publica `ActivationRequested`. Consume los resultados de billing y provisioning, mantiene el estado de la saga y publica `ActivationCompleted` o `ActivationFailed`. Un `@WebSocketGateway` envía cada cambio a la UI.
- **billing-service.** Consume `ActivationRequested` y crea la cuenta de facturación simulada. Consume `ActivationFailed` para anular la cuenta (compensación).
- **provisioning-service.** Consume `ActivationRequested` y simula el aprovisionamiento con retardo de 1 a 3 segundos. Puede fallar a pedido.
- **notification-service.** Consume `activation.events` y envía el email de bienvenida o de error a Mailpit.
- **crm-analytics-service.** Consume los 4 topics de negocio, guarda un log de eventos y no publica nada. Demuestra que se puede sumar un consumidor sin tocar a los demás.
- **loyalty-service.** Consume `activation.events`, otorga 100 puntos por activación completada y no publica nada. Vive en el perfil de Compose `loyalty`.
- **MongoDB.** Una base por servicio: `activation_api`, `billing`, `provisioning`, `notification`, `crm_analytics`, `loyalty`. Ningún servicio lee la base de otro.
- **Kafka UI.** Herramienta para mostrar topics, mensajes, particiones y lag de consumer groups en vivo.

## Arranque y accesos locales
El stack base se levanta con un único comando (`loyalty-service` se inicia aparte en el escenario 5 mediante su perfil):

```bash
docker compose up -d --build
```

| Servicio | Acceso local |
|---|---|
| Demo UI | `http://localhost:5173` |
| API REST / WebSocket | `http://localhost:3000/activations` |
| Kafka UI | `http://localhost:8080` |
| Mailpit (bandeja SMTP) | `http://localhost:8025` |

## Topics y contratos
Todos los topics tienen 3 particiones, retención de 7 días y clave `customerId`. Los eventos comparten un sobre común con `eventId`, `eventType`, `version`, `occurredAt`, `correlationId` (es el `activationId`), `customerId`, `source` y `payload`.

| Topic | Eventos | Productor | Consumidores (consumer group) |
|---|---|---|---|
| `activation.requested` | `ActivationRequested` | `activation-api` | `billing-svc`, `provisioning-svc`, `crm-analytics-svc` |
| `billing.events` | `BillingAccountCreated`, `BillingFailed`, `BillingAccountCancelled` | `billing-service` | `activation-api`, `crm-analytics-svc` |
| `provisioning.events` | `ProvisioningCompleted`, `ProvisioningFailed` | `provisioning-service` | `activation-api`, `crm-analytics-svc` |
| `activation.events` | `ActivationCompleted`, `ActivationFailed` | `activation-api` | `notification-svc`, `billing-svc`, `crm-analytics-svc`, `loyalty-svc` |
| `<topic>.dlq` | Mensajes que fallaron 3 reintentos | El consumidor que falló | Inspección manual en Kafka UI |

Cada topic de negocio tiene su topic hermano `.dlq`. El mensaje conserva key, value y headers originales y agrega headers `x-dlq-*` (`reason`, `error-name`, `origin-topic`, `origin-partition`, `origin-offset`, `consumer-group`, `attempts`, `event-id`, `event-type`, `failed-at`) que identifican qué grupo falló y de dónde vino el mensaje.

Ejemplo del sobre común (`ActivationRequested`):

```json
{
  "eventId": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "eventType": "ActivationRequested",
  "version": 1,
  "occurredAt": "2026-09-27T16:40:00Z",
  "correlationId": "act-0001",
  "customerId": "C-1234",
  "source": "activation-api",
  "payload": {
    "planId": "FLOW-FULL",
    "channel": "web",
    "simulateFailure": "none"
  }
}
```

# 3. Escenario 1 - Camino feliz
Contratar un plan sin forzar fallos (`simulateFailure: none`). La activación debe terminar `ACTIVE` con 4 eventos en la timeline y email de bienvenida.

**Resultado en la UI:** Timeline con 4 eventos en orden: `ActivationRequested` (azul) → `BillingAccountCreated` → `ProvisioningCompleted` → `ActivationCompleted` (verdes). Estado final `ACTIVE`.
> **[Captura: Demo UI - formulario completado + timeline con 4 eventos]**

**Email en Mailpit:** Asunto "Tu servicio está activo (act-XXXXX)".
> **[Captura: Mailpit - email de bienvenida]**

**MongoDB** (`activation_api.activations`): Documento con `status: "ACTIVE"`, `steps.billing.status: "OK"`, `steps.provisioning.status: "OK"`, historial de 4 entradas.

**Kafka UI:** Topics con mensajes, consumer groups `billing-svc`, `provisioning-svc`, `activation-api`, `notification-svc`, `crm-analytics-svc` todos con lag 0.
> **[Captura: Kafka UI - topics y consumer groups con lag 0]**

> **Nota de ejecución:** Los escenarios 1 a 4 se ejecutan en secuencia sin resetear el stack, acumulando historial en Kafka y MongoDB. El escenario 5 (loyalty) aprovecha ese historial y lo reprocesa completo al levantarse. Para repetir la demo desde cero: `docker compose --profile loyalty rm -sf loyalty-service && docker compose down && docker compose up -d --build`.

# 4. Escenario 2 - Fallo y compensación
Contratar un plan forzando fallo en provisioning (`simulateFailure: provisioning`). La activación debe terminar `FAILED` con compensación (`BillingAccountCancelled`) y email de error.

**Resultado en la UI:** Timeline con 5 eventos: `ActivationRequested` → `BillingAccountCreated` → `ProvisioningFailed` → `ActivationFailed` → `BillingAccountCancelled`. Estado final `FAILED`.
> **[Captura: Demo UI - timeline con 5 eventos (rojo en ProvisioningFailed y ActivationFailed, naranja en BillingAccountCancelled)]**

**Email en Mailpit:** Asunto "No pudimos activar tu servicio (act-XXXXX)".
> **[Captura: Mailpit - email de error]**

**MongoDB:** `activation_api.activations` con `status: "FAILED"`, `steps.provisioning.status: "FAILED"`, historial de 5 entradas. `billing.billing_accounts` con `status: "CANCELLED"`.
> **[Captura: MongoDB - documento activación FAILED y cuenta CANCELLED]**

# 5. Escenario 3 - Servicio caído
Detener `notification-service`, crear 3 activaciones (con `simulateFailure: none`) y volver a levantar el servicio. Los mensajes se acumulan en Kafka (lag) y se procesan al reiniciar, sin duplicados.

**Ejecución:**
```bash
docker compose stop notification-service
# crear 3 activaciones desde la Demo UI
docker compose start notification-service
```

**Kafka UI (durante la caída):** Consumer group `notification-svc` sin miembros, lag total de 3 en `activation.events` (offsets detenidos respecto al log-end-offset).
> **[Captura: Kafka UI - consumer group notification-svc con lag total 3]**

**Kafka UI (tras reinicio):** Lag 0 en las 3 particiones, offsets avanzados.
> **[Captura: Kafka UI - consumer group notification-svc con lag 0]**

**Mailpit:** 3 emails de bienvenida, uno por cada activación, sin duplicados.
> **[Captura: Mailpit - 3 emails de bienvenida]**

**Logs `notification-service`:** Procesamiento de los 3 mensajes pendientes al reiniciar.
> **[Captura: Terminal - logs notification-service procesando mensajes acumulados]**

# 6. Escenario 4 - Escalar billing
Escalar `billing-service` a 2 instancias y crear 3 activaciones con `customerId` distintos. Kafka debe repartir las 6 particiones asignadas al grupo (3 de `activation.requested` + 3 de `activation.events`) entre los 2 consumidores, y cada activación debe terminar `ACTIVE` con una sola cuenta en billing, sin duplicados.

**Ejecución:** `docker compose up -d --scale billing-service=2`

**Kafka UI (2 instancias):** Consumer group `billing-svc` con 2 miembros y las 6 particiones repartidas entre ambos (la captura muestra la asignación exacta por partición).
> **[Captura: Kafka UI - consumer group billing-svc con 2 miembros y particiones repartidas]**

**MongoDB (`billing.billing_accounts`):** 3 documentos, uno por activación, todos con `status: "CREATED"`, sin duplicados.
> **[Captura: MongoDB - 3 cuentas billing creadas, una por activación]**

**UI:** 3 activaciones con estado `ACTIVE`, cada una con su timeline completa.
> **[Captura: Demo UI - 3 activaciones ACTIVE]**

**Volver a 1 instancia:** `docker compose up -d --scale billing-service=1` → el único consumidor recupera las 6 particiones (3 de `activation.requested` + 3 de `activation.events`).
> **[Captura: Kafka UI - consumer group billing-svc con 1 miembro y 6 particiones]**

# 7. Escenario 5 - Nuevo consumidor (loyalty)
Levantar `loyalty-service` (perfil de Compose `loyalty`) con historial previo en `activation.events`. El servicio debe reprocesar todo el historial desde el inicio (`fromBeginning: true`), otorgar 100 puntos por cada `ActivationCompleted` y no duplicar premios aunque el evento se reentregue.

**Ejecución:** `docker compose --profile loyalty up -d loyalty-service`

**MongoDB (`loyalty.points_awards`):** Un documento por cada `ActivationCompleted` del historial. En un stack limpio tras los escenarios 1–4 son 7 activaciones completadas y 7 premios de 100 pts. Si se ejecutaron probes antes, habrá más. No hay duplicados aunque el topic tenga eventos repetidos.
> **[Captura: MongoDB - coleccion points_awards con un premio por activación completada]**

**Kafka UI:** Consumer group `loyalty-svc` con lag 0 en las 3 particiones de `activation.events` (offsets = log-end-offset).
> **[Captura: Kafka UI - consumer group loyalty-svc con lag 0]**

**Logs `loyalty-service`:** "Puntos otorgados: 100 para ..." por cada evento, y "Puntos ya otorgados, duplicado descartado" para reentregas.
> **[Captura: Terminal - logs loyalty-service con otorgados y descartados]**

**Idempotencia:** Re-publicar un `ActivationCompleted` ya procesado no genera un segundo premio (índice único `activationId_unique` en `points_awards`).
> **[Captura: Terminal - log "Puntos ya otorgados, duplicado descartado"]**

**Replay limpio (opcional):** Para repetir el replay desde cero:
```
docker compose --profile loyalty stop loyalty-service
# esperar a que el grupo no tenga miembros activos:
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group loyalty-svc --members
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group loyalty-svc
docker compose exec mongo mongosh --eval "db.getSiblingDB('loyalty').dropDatabase()"
docker compose --profile loyalty up -d loyalty-service
```

# 8. Verificación automatizada (probes)
La POC incluye 6 probes automatizados que validan los requerimientos funcionales y no funcionales. Cada probe es un script independiente que se ejecuta contra el stack levantado.

| Probe | Comando | Qué verifica | Tiempo aprox. |
|---|---|---|---|
| **Smoke** | `pnpm smoke` | UI servida (bundle en `:5173`), escenario 1 (camino feliz `ACTIVE` + email bienvenida) y escenario 2 (fallo provisioning `FAILED` + compensación + email error) | ~15 s |
| **WebSocket** | `pnpm ws:probe` | CORS preflight y handshake Socket.IO, orden de snapshots (`PENDING` → `IN_PROGRESS` → terminal), último snapshot = `GET /activations/:id` | ~10 s |
| **Idempotencia** | `pnpm idempotency:probe` | 8 escenarios: Duplicados en billing, provisioning y agregador (camino feliz, fallo billing, fallo provisioning, resultado tardío). Verifica `processed_events`, historial, `updatedAt`, topics, Mongo | ~1-2 min |
| **Reintentos/DLQ** | `pnpm dlq:probe` | 4 consumidores: Fallo técnico (CastError) → 3 reintentos 1s/2s/4s → DLQ con headers `x-dlq-*`, sin `processed_events`, partición sigue. SMTP caído → DLQ + reproceso manual. Fallo negocio (`simulateFailure`) → 0 DLQ | ~2-3 min |
| **CRM** | `pnpm crm:probe` | `event_log` con índice único `eventId`, traza por `correlationId` ordenada `occurredAt`/`receivedAt`, replay (reset offsets) sin duplicar ni publicar, DLQ técnico, grupo en Kafka con lag 0 | ~1-5 min |
| **Fase 3** | `pnpm phase3:probe` | Resumen dirigido: Reentrega sin duplicados (canario), fallo técnico → DLQ sin bloquear partición, fallo negocio → 0 DLQ. Funciona en stack limpio y usado | ~1 min |

**Total verificación completa:** ~6–12 minutos (según el historial acumulado en el stack).

Los probes se ejecutaron y validaron manualmente en entorno local (stack limpio y stack con historial acumulado). Los scripts de verificación están disponibles en el repositorio (`scripts/*.mjs`).

# 9. Decisiones técnicas
- **Idempotencia por `eventId` (billing, provisioning, activation-api):** Cada consumidor registra `eventId` en `processed_events` (índice único + TTL 7 días) dentro de la misma transacción MongoDB que el efecto. Duplicado → descarte + confirmar offset. CRM y Loyalty usan índice único (`eventId_unique`, `activationId_unique`) sin `processed_events`.
- **Reintentos con backoff y DLQ:** 3 reintentos 1s/2s/4s vía `KafkaConsumerGuard` en los 4 consumidores principales (`billing-service`, `provisioning-service`, `activation-api`, `notification-service`), y reutilizado también por `crm-analytics-service` y `loyalty-service`. Fallo final → mensaje original a `<topic>.dlq` con headers `x-dlq-*` (`reason`, `error-name`, `origin-*`, `consumer-group`, `attempts=4`, `event-id`, `event-type`, `failed-at`). Offset confirmado tras intento final. Fallos de negocio (`simulateFailure`) nunca van a DLQ.
- **Coreografía con agregador:** `activation-api` es el único que conoce el estado global. Billing y provisioning reaccionan solos y publican resultado. El agregador decide `ACTIVE`/`FAILED` y publica evento final. Billing compensa consumiendo `ActivationFailed`. El desacople permite añadir CRM y Loyalty sin tocar servicios existentes.
- **MongoDB replica set de un nodo (`rs0`):** Necesario para transacciones multi-documento (idempotencia atómica). No da HA.
- **Librería compartida `kafka-toolkit`:** `runOnce`, `processedEvents`, `KafkaConsumerGuard`, `DlqPublisherService` en `libs/kafka-toolkit` (importado desde `dist/`). Evita duplicar lógica en los 6 servicios.
- **Contratos en `libs/contracts`:** Única fuente de verdad (tipos, sobre, topics, `createEnvelope`). Versionado via campo `version`.
- **Una sola instancia `activation-api` (WebSocket en memoria):** Socket.IO sin adapter. Escalarlo rompería el push en vivo. El escalado del escenario 4 es solo `billing-service`.

# 10. Desviaciones respecto de la spec (TP8)
- **Mailpit en lugar de Mailhog:** La spec (sección 03) propone Mailhog. Está sin mantenimiento desde 2020. Se usó Mailpit, que mantiene la misma API (SMTP 1025, UI 8025) y está activo. Los probes y el smoke consumen su API HTTP (`/api/v1/messages`).
- **CRM consume los 4 topics de negocio, no "todos los topics":** La spec (sección 04) indica que `crm-analytics-service` consume todos los topics. En la implementación consume `activation.requested`, `billing.events`, `provisioning.events` y `activation.events`. Los topics `.dlq` no los consume ningún consumidor automático (el reproceso es manual, ver Limitaciones).

# 11. Limitaciones conocidas
- **Sin outbox transaccional:** La publicación ocurre después del commit de Mongo. Un crash entre ambos pierde el evento resultante. La idempotencia evita duplicados, no pérdidas.
- **Email at-least-once:** Un crash después de enviar el email y antes de marcar `SENT` puede duplicar el email. La reentrega de un evento ya procesado no lo duplica.
- **Reproceso de DLQ manual:** Nadie consume los topics `.dlq`. Para reintentar hay que re-publicar el `value` original en el topic de origen. Un mensaje que sigue roto vuelve a la DLQ y cada replay agrega otra copia (mismo `eventId`).
- **Una sola instancia de `activation-api`:** El canal WebSocket no tiene adapter de Socket.IO. Con dos instancias cada una tiene su propio server y el consumer group reparte particiones.
- **`event_log` (CRM) y `points_awards` (loyalty) sin TTL:** Son logs de auditoría/ledger de demo y crecen con el historial retenido (7 días de Kafka).
- **Orden entre topics no garantizado por Kafka:** La traza de CRM se ordena por `occurredAt` (reloj del productor) y, a empate, `receivedAt` (reloj del consumidor).
- **Lag 0 no siempre significa "terminó":** El consumidor confirma offsets por lote, un replay con reintentos puede mostrar lag 0 un instante antes de terminar los últimos efectos.
- **La UI solo lista activaciones creadas en ese navegador:** No hay endpoint de listado server-side.
- **Sin autenticación ni alta disponibilidad:** Mongo es replica set de un nodo (`rs0`), usado para transacciones, no para HA.

# 12. Conclusiones
La POC demuestra que una arquitectura basada en coreografía de eventos con Kafka resuelve la activación de servicios de forma robusta y desacoplada. Los 5 escenarios del guion se ejecutan correctamente, la verificación automatizada (6 probes) valida idempotencia, reintentos/DLQ, replay y trazabilidad, y el stack completo se levanta con un solo comando. Las limitaciones documentadas (outbox, HA, TTL, etc.) quedan como trabajo futuro opcional (Fase 4).
