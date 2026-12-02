# POC - Activación de Servicios con Kafka

**POC de Sistemas Distribuidos:** contratar un plan se resuelve publicando un evento en Kafka, sin que ningún servicio llame a otro. La UI muestra el avance en vivo y la compensación cuando algo falla.

**Estado:** Fases 1, 2 y 3 completas. La arquitectura de la spec está en [`docs/TP8_POC_Activacion_de_Servicios_con_Kafka.md`](docs/TP8_POC_Activacion_de_Servicios_con_Kafka.md).

## Arranque

Requisitos: Docker con Compose v2 y los puertos `3000`, `5173`, `8080`, `8025`, `1025`, `9092` y `27017` libres.

```bash
docker compose up -d --build
docker compose ps
```

| Servicio | URL |
|---|---|
| Demo UI | <http://localhost:5173> |
| API REST | <http://localhost:3000/activations> |
| Kafka UI | <http://localhost:8080> |
| Mailpit | <http://localhost:8025> |

Mongo escucha en `localhost:27017` y Kafka en `localhost:9092` (solo desde el host). `docker compose down` borra todo el estado (Kafka y Mongo no usan volúmenes). Es la forma de resetear la demo.

**Un detalle del reset:** `docker compose down` **no** elimina el container de loyalty, porque vive en el perfil `loyalty` y sin `--profile loyalty` Compose no lo detecta. Queda corriendo contra el Kafka y el Mongo nuevos. Para un stack realmente limpio:

```bash
docker compose --profile loyalty rm -sf loyalty-service
docker compose down
docker compose up -d --build
```

`crm-analytics-service` arranca con el `up` normal. `loyalty-service` **no** arranca con el `up` normal: vive en el perfil de Compose `loyalty` y se levanta aparte (ver el escenario 5).

## Verificación

```bash
pnpm install
pnpm smoke              # aceptación: UI, camino feliz y fallo con compensación
pnpm ws:probe           # CORS y snapshots por WebSocket
pnpm idempotency:probe  # duplicados por eventId: topics, Mongo y offsets
pnpm dlq:probe          # reintentos con backoff, DLQ y reproceso manual
pnpm crm:probe          # log de eventos de CRM y replay desde el inicio
pnpm phase3:probe       # aceptación de Fase 3: reentrega, DLQ y fallo de negocio
```

| Probe | Qué verifica | Tiempo aprox. |
|---|---|---|
| `smoke` | Los escenarios 1 y 2 de la demo: el camino feliz termina `ACTIVE` con su email de bienvenida y `simulateFailure=provisioning` termina `FAILED` con `BillingAccountCancelled` y su email de error. También que la UI sirva el bundle compilado. | ~15 s |
| `ws:probe` | El canal WebSocket: los CORS del preflight y del handshake, y el orden de los snapshots (`PENDING` → `IN_PROGRESS` → terminal) con el último snapshot igual al `GET`. | ~10 s |
| `idempotency:probe` | La idempotencia por `eventId` en detalle: 8 escenarios sobre billing, provisioning y el agregador (duplicados del camino feliz, de los caminos de fallo y del resultado tardío). | ~1–2 min |
| `dlq:probe` | Los reintentos con backoff y la DLQ de los cuatro consumidores: los headers `x-dlq-*`, que el mensaje no quede en `processed_events`, que la partición siga, y el reproceso manual desde la DLQ (incluye el caso de SMTP caído). | ~2–3 min |
| `crm:probe` | `crm-analytics`: el `event_log`, la traza por `correlationId`, el replay desde el inicio (resetea los offsets y reprocesa todo el historial) y la DLQ del grupo de CRM. | ~1–5 min (depende del historial) |
| `phase3:probe` | La aceptación de Fase 3 en un comando: una reentrega no duplica cuenta, orden, email ni historial; un fallo técnico termina en `<topic>.dlq` con sus headers y no bloquea la partición; y un fallo de negocio nunca va a la DLQ. | ~1 min |

## Arquitectura

```mermaid
flowchart TD
    UI[Demo UI · nginx :5173] -->|POST /activations| API[activation-api :3000]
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
    K --> L[loyalty-service · perfil loyalty]
    N -->|SMTP| M[Mailpit :8025]

    subgraph MG[MongoDB · replica set rs0]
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

- `activation-api` es el único punto de entrada HTTP y el agregador de la saga; expone Socket.IO en el mismo puerto.
- `billing-service` y `provisioning-service` reaccionan en paralelo a `ActivationRequested`; billing además anula la cuenta cuando la activación falla.
- `notification-service` consume `activation.events` y manda el email de resultado.
- `crm-analytics-service` consume los 4 topics de negocio, guarda un log de eventos y **no publica nada**.
- `loyalty-service` consume `activation.events`, otorga 100 puntos por activación completada y **no publica nada**. Vive en el perfil `loyalty`.
- Los seis servicios comparten el mismo `mongod` (replica set `rs0`), pero cada uno escribe en su propia base: `activation_api`, `billing`, `provisioning`, `notification`, `crm_analytics` y `loyalty`. Ninguno lee la de otro.

| Topic | Eventos | Productor | Consumidores |
|---|---|---|---|
| `activation.requested` | `ActivationRequested` | activation-api | billing, provisioning, crm-analytics |
| `billing.events` | `BillingAccountCreated`, `BillingFailed`, `BillingAccountCancelled` | billing | activation-api, crm-analytics |
| `provisioning.events` | `ProvisioningCompleted`, `ProvisioningFailed` | provisioning | activation-api, crm-analytics |
| `activation.events` | `ActivationCompleted`, `ActivationFailed` | activation-api | notification, billing, crm-analytics, loyalty |

Todos con 3 particiones, retención de 7 días y clave `customerId`. Los tipos y nombres viven en `libs/contracts`, que es la única fuente de verdad.

Cada topic de negocio tiene un topic hermano `.dlq` (`activation.requested.dlq`, `billing.events.dlq`, `provisioning.events.dlq`, `activation.events.dlq`). **Ningún consumidor se suscribe a las DLQ**, son para inspección y reproceso manual. El mensaje conserva key, value y headers originales y agrega los headers `x-dlq-*` (`reason`, `error-name`, `origin-topic`, `origin-partition`, `origin-offset`, `consumer-group`, `attempts`, `event-id`, `event-type`, `failed-at`), que dicen qué grupo falló y de dónde vino.

## Desarrollo local

`@poc/contracts` y `@poc/kafka-toolkit` resuelven a `dist/`, así que hay que compilarlos antes de levantar cualquier app.

```bash
pnpm --filter @poc/contracts build
pnpm --filter @poc/kafka-toolkit build
docker compose up -d kafka kafka-init mongo mongo-init kafka-ui mailpit

pnpm --filter @poc/activation-api start:dev     # copiar su .env.example a .env
```

La UI de desarrollo usa el mismo `5173` que el container, así que hay que liberarlo antes:

```bash
docker compose stop demo-ui
pnpm --filter @poc/demo-ui dev
```

Una instancia local no debe correr junto a su equivalente de Compose, comparten `KAFKA_GROUP_ID` y Kafka reparte las particiones entre ambas.

## Configuración

Cada app lee `KAFKA_BROKERS`, `KAFKA_CLIENT_ID`, `KAFKA_GROUP_ID` y `MONGO_URI`; `activation-api` además `PORT` y `notification-service` `SMTP_HOST`, `SMTP_PORT` y `SMTP_FROM`. En el host los `.env.example` ya traen `localhost:9092` y `localhost:27017`; Compose inyecta `kafka:19092` y `mongo:27017`.

`VITE_API_URL` se embebe en el bundle al construir la imagen: si cambia, hay que reconstruir con `docker compose build demo-ui`.

## Decisiones

- **Mailpit en lugar de Mailhog** (desviación de la spec): Mailhog está sin mantenimiento y Mailpit mantiene los puertos `1025`/`8025` y expone una API estable.
- **UI servida por nginx:** el build de Vite se copia a una imagen `nginx:alpine`; no corre Node en el container.
- **Una sola instancia de `activation-api`:** el canal WebSocket vive en memoria, sin adapter de Socket.IO.
- **Idempotencia por `eventId` en los consumidores que hacen efectos de negocio:** billing, provisioning y `activation-api` registran cada `eventId` procesado en `processed_events` (índice único + TTL de 7 días) dentro de la misma transacción que el efecto. CRM y loyalty no necesitan esa colección: escriben **una sola fila por evento** y su barrera es el índice único (`eventId_unique` y `activationId_unique`).
- **Reintentos dentro del handler:** un fallo técnico se reintenta 3 veces con espera 1s/2s/4s y, si sigue fallando, el mensaje original va a `<topic>.dlq`. El offset se confirma recién después, así que un mensaje roto no bloquea la partición.

## Límites

- **Sin outbox:** la publicación del resultado pasa después del commit de Mongo. Un crash entre ambos puede perder el evento. La idempotencia evita duplicados, no pérdidas. (Outbox transaccional, Fase 4.)
- **Email at-least-once:** un crash después de enviar el email y antes de marcar `SENT` puede duplicar el email. La reentrega de un evento ya procesado no lo duplica.
- **El reproceso de la DLQ es manual:** nadie consume los topics `.dlq`. Para reintentar hay que republicar el `value` original en el topic de origen. Un mensaje que sigue roto vuelve a la DLQ, y cada replay reprocesa el poison y agrega otra copia (mismo `eventId`). Por eso hay que **contar la DLQ por `eventId`/origen, nunca por cantidad total de mensajes**.
- **Una sola instancia de `activation-api`:** el canal WebSocket no tiene adapter de Socket.IO, así que con dos instancias cada una tiene su propio server y el consumidor reparte las particiones entre las dos. El escalado del escenario 4 es solo de billing.
- **`event_log` (CRM) no tiene TTL:** es un log de auditoría y crece con el historial retenido. `points_awards` (loyalty) tampoco: es un ledger de demo.
- **El orden entre topics no lo garantiza Kafka:** la traza de CRM se ordena por `occurredAt` (reloj del productor) y, a empate, por `receivedAt` (reloj del consumidor).
- **Lag 0 no siempre significa "terminó":** el consumidor confirma los offsets por lote, así que un replay con reintentos puede mostrar lag 0 un instante antes de que terminen los últimos efectos. Para comprobar que un replay terminó, mirá que el número de filas se estabilice.
- **La UI solo lista las activaciones creadas en ese navegador** (no hay endpoint de listado).
- **Sin autenticación ni alta disponibilidad:** mongo es un replica set de un nodo.

Roadmap: Fase 4 opcional (outbox transaccional, Schema Registry, OpenTelemetry).