# POC — Activación de Servicios con Kafka

POC de Sistemas Distribuidos: contratar un plan se resuelve publicando un evento en Kafka, sin que ningún servicio llame a otro. La UI muestra el avance en vivo y la compensación cuando algo falla.

**Estado:** Fase 1 y Fase 2 completas; Fase 3 en curso (incrementos 1 y 2: idempotencia en billing, provisioning y `activation-api`). La arquitectura completa está en [`docs/TP8_POC_Activacion_de_Servicios_con_Kafka.md`](docs/TP8_POC_Activacion_de_Servicios_con_Kafka.md).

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

## Verificación

```bash
pnpm install
pnpm smoke        # aceptación: UI, camino feliz y fallo con compensación
pnpm ws:probe     # CORS y snapshots por WebSocket
pnpm idempotency:probe  # duplicados por eventId: topics, Mongo y offsets
```

`pnpm smoke` exige que `http://localhost:5173` sirva el bundle compilado, que el camino feliz termine `ACTIVE` con su email de bienvenida y que `simulateFailure=provisioning` termine `FAILED` con `BillingAccountCancelled` y su email de error, buscando ambos en Mailpit.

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
    N -->|SMTP| M[Mailpit :8025]

    subgraph MG[MongoDB · replica set rs0]
        DBA[(activation_api)]
        DBB[(billing)]
        DBP[(provisioning)]
        DBN[(notification)]
    end

    API -.-> DBA
    B -.-> DBB
    P -.-> DBP
    N -.-> DBN
```

- `activation-api` es el único punto de entrada HTTP y el agregador de la saga; expone Socket.IO en el mismo puerto.
- `billing-service` y `provisioning-service` reaccionan en paralelo a `ActivationRequested`; billing además anula la cuenta cuando la activación falla.
- `notification-service` consume `activation.events` y manda el email de resultado.
- Los cuatro servicios comparten el mismo `mongod` (replica set `rs0`), pero cada uno escribe en su propia base: `activation_api`, `billing`, `provisioning` y `notification`. Ninguno lee la de otro.

| Topic | Eventos | Productor | Consumidores |
|---|---|---|---|
| `activation.requested` | `ActivationRequested` | activation-api | billing, provisioning |
| `billing.events` | `BillingAccountCreated`, `BillingFailed`, `BillingAccountCancelled` | billing | activation-api |
| `provisioning.events` | `ProvisioningCompleted`, `ProvisioningFailed` | provisioning | activation-api |
| `activation.events` | `ActivationCompleted`, `ActivationFailed` | activation-api | notification, billing |

Todos con 3 particiones, retención de 7 días y clave `customerId`. Los tipos y nombres viven en `libs/contracts`, que es la única fuente de verdad.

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

Una instancia local no debe correr junto a su equivalente de Compose: comparten `KAFKA_GROUP_ID` y Kafka reparte las particiones entre ambas.

## Configuración

Cada app lee `KAFKA_BROKERS`, `KAFKA_CLIENT_ID`, `KAFKA_GROUP_ID` y `MONGO_URI`; `activation-api` además `PORT` y `notification-service` `SMTP_HOST`, `SMTP_PORT` y `SMTP_FROM`. En el host los `.env.example` ya traen `localhost:9092` y `localhost:27017`; Compose inyecta `kafka:19092` y `mongo:27017`.

`VITE_API_URL` se embebe en el bundle al construir la imagen: si cambia, hay que reconstruir con `docker compose build demo-ui`.

## Decisiones

- **Mailpit en lugar de Mailhog** (desviación de la spec): Mailhog está sin mantenimiento y Mailpit mantiene los puertos `1025`/`8025` y expone una API estable.
- **UI servida por nginx:** el build de Vite se copia a una imagen `nginx:alpine`; no corre Node en el container.
- **Una sola instancia de `activation-api`:** el canal WebSocket vive en memoria, sin adapter de Socket.IO.

## Límites

- Billing, provisioning y el agregador `activation-api` son idempotentes por `eventId` (`processed_events` + transacción): una reentrega no repite el efecto, el historial ni el resultado de la saga.
- Sin reintentos ni DLQ (incremento 3): un fallo técnico no se reintenta y no hay `<topic>.dlq`.
- Si falla SMTP o la publicación de `BillingAccountCancelled`, no hay reintento.
- La UI solo lista las activaciones creadas en ese navegador (no hay endpoint de listado).
- Sin autenticación ni alta disponibilidad.

Roadmap: Fase 3 (idempotencia completa, reintentos y DLQ, `crm-analytics`) y Fase 4 opcional (outbox, Schema Registry, OpenTelemetry).
