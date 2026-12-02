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

## Escenarios 3–5 (guion de la demo)

Estos tres escenarios son **operativos**: se ejecutan a mano sobre el stack ya
levantado (`docker compose up -d --build`) y muestran las propiedades de Kafka
más allá del camino feliz. Cada uno termina con su comando de limpieza.

Para ver el lag o el reparto de particiones desde la línea de comandos (son los
mismos datos que muestra Kafka UI en **Consumers → \<grupo>**):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group <grupo>
```

### Escenario 3 — servicio caído (lag)

Kafka no pierde mensajes: si un consumidor está apagado, los eventos quedan en
el topic y el grupo acumula *lag* hasta que vuelve.

```bash
# 1. Apagar el consumidor de email
docker compose stop notification-service

# 2. Crear 3 activaciones (una por cliente)
curl -s -X POST http://localhost:3000/activations -H "Content-Type: application/json" -d '{"customerId":"demo-cliente-1","planId":"FLOW-FULL"}'
curl -s -X POST http://localhost:3000/activations -H "Content-Type: application/json" -d '{"customerId":"demo-cliente-2","planId":"FLOW-FULL"}'
curl -s -X POST http://localhost:3000/activations -H "Content-Type: application/json" -d '{"customerId":"demo-cliente-3","planId":"FLOW-FULL"}'

# 3. Ver el lag acumulado del grupo notification-svc
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group notification-svc

# 4. Encender notification: procesa lo pendiente
docker compose start notification-service
```

**Qué se observa**

- Con notification apagado, el grupo `notification-svc` aparece **sin miembros
  activos** y con `LAG` 1 en cada una de las 3 particiones de
  `activation.events` (3 en total). Ese es el lag en Kafka UI → Consumers →
  `notification-svc`. Los tres `customerId` del ejemplo caen en particiones
  distintas (la partición sale de un hash de la key), así que el lag se ve
  repartido y no todo en una sola partición.
- Al volver a levantarlo, el lag baja a 0 y llegan **3 emails, uno por
  activación y sin duplicados** (Mailpit: <http://localhost:8025>; el
  destinatario de cada uno es `<customerId>@demo.local`).

**Limpieza**: `docker compose start notification-service` (ya quedó arriba). No
deja estado pendiente: las 3 activaciones y sus emails se quedan y sirven de
historial para el escenario 5.

### Escenario 4 — escalado horizontal de billing

Un *consumer group* reparte las particiones entre sus miembros: cada partición
la consume **un solo** miembro, y por eso se conserva el orden de los mensajes
de un mismo cliente (la key es el `customerId`).

```bash
# 1. Escalar billing a 2 instancias
docker compose up -d --scale billing-service=2

# 2. Ver los 2 consumidores y cuántas particiones tiene cada uno
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group billing-svc --members

# 3. Crear 3 activaciones con 3 clientes distintos
curl -s -X POST http://localhost:3000/activations -H "Content-Type: application/json" -d '{"customerId":"demo-esc4-1","planId":"FLOW-FULL"}'
curl -s -X POST http://localhost:3000/activations -H "Content-Type: application/json" -d '{"customerId":"demo-esc4-2","planId":"FLOW-FULL"}'
curl -s -X POST http://localhost:3000/activations -H "Content-Type: application/json" -d '{"customerId":"demo-esc4-3","planId":"FLOW-FULL"}'

# 4. Volver a 1 instancia
docker compose up -d --scale billing-service=1
```

**Qué se observa**

- `billing-svc` muestra **2 miembros** y las 6 particiones que consume
  (`activation.requested` + `activation.events`, 3 cada una) repartidas entre
  los dos. En Kafka UI se ve lo mismo en Consumers → `billing-svc`.
- Las 3 activaciones terminan `ACTIVE` (GET `/activations/:id`) con el historial
  completo `ActivationRequested > BillingAccountCreated > ProvisioningCompleted > ActivationCompleted`.
- Los tres `customerId` del ejemplo caen en particiones distintas de
  `activation.requested`, así que los 2 consumidores reparten el trabajo de
  verdad (cada partición la toma uno solo).
- No hay cuentas duplicadas: cada `activationId` tiene **1** documento en
  `billing.billing_accounts`.
- Al volver a 1 instancia, el único consumidor recupera las 6 particiones.

**Limpieza**: `docker compose up -d --scale billing-service=1`.

### Escenario 5 — un consumidor nuevo que lee todo el historial (`loyalty`)

`loyalty-service` es un consumidor de demo que otorga **100 puntos** por cada
`ActivationCompleted`. Tiene su propio grupo (`loyalty-svc`) y su propia base
(`loyalty`), y **no** arranca con el `docker compose up` normal: vive en el
perfil de Compose `loyalty`.

```bash
# 1. Levantar el perfil. La primera vez procesa TODO el historial de activation.events
docker compose --profile loyalty up -d loyalty-service

# 2. Ver los puntos otorgados (una fila por activación completada)
docker compose exec mongo mongosh --quiet --eval "db.getSiblingDB('loyalty').points_awards.find().sort({awardedAt:1}).limit(10).pretty()"

# 3. Ver el log del servicio
docker compose logs -f loyalty-service
```

**Qué se observa**

- El grupo `loyalty-svc` aparece en Kafka UI con sus 3 particiones de
  `activation.events` y lag 0: leyó **todo** el historial retenido (7 días)
  desde el inicio, sin que los demás servicios se enteren (no llega ningún
  email nuevo, no se crea ninguna cuenta nueva).
- `loyalty.points_awards` tiene **una fila por activación completada**, con
  `points: 100`. Los puntos de un cliente son la suma de sus filas:
  ```bash
  docker compose exec mongo mongosh --quiet --eval "db.getSiblingDB('loyalty').points_awards.find({customerId:'demo-esc4-3'}).pretty()"
  ```
- Si el mismo evento se procesa otra vez (reentrega o replay), el índice único
  `activationId_unique` descarta el duplicado y no se otorgan puntos dos veces:
  el log muestra `Puntos ya otorgados, duplicado descartado`.

**Limpieza / reset para repetir el replay**: hay que borrar **los dos**
estados, el de Mongo y el offset del grupo. Si se borra solo uno, el replay no
vuelve a empezar desde el principio.

**El orden importa**: primero se borran los offsets (el grupo) y después la
base. Si el borrado del grupo falla y la base ya estaba dropeada, el replay no
reprocesa nada (los offsets siguen confirmados) y parece que loyalty no
funciona.

```bash
# 1. Parar loyalty
docker compose --profile loyalty stop loyalty-service

# 2. Esperar a que el contenedor haya SALIDO del grupo. Parar el contenedor no
#    alcanza: Kafka puede seguir viéndolo como miembro un instante más y el
#    borrado del grupo falla con "GroupNotEmptyException: The group is not empty".
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group loyalty-svc --members

#    Cuando ya no queden miembros, el comando tiene que decir:
#      Consumer group 'loyalty-svc' has no active members.
#    Si todavía aparece una fila con un CONSUMER-ID, esperá unos segundos y
#    repetí el comando hasta que salga ese mensaje.
#
#    Si el grupo NO existe (porque ya se había borrado en una corrida anterior
#    y el servicio no volvió a arrancar), el comando dice:
#      Consumer group 'loyalty-svc' does not exist.
#    En ese caso seguí adelante: los offsets ya están borrados y el paso 3 no
#    hace falta (el `--delete` no aplica sobre un grupo inexistente).

# 3. Borrar el grupo: se pierden los offsets y el consumidor vuelve a arrancar
#    desde el principio del topic
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --delete --group loyalty-svc

#    Tiene que responder: Deletion of requested consumer groups ('loyalty-svc') was successful.
#    Si dice que el grupo no existe, no hay nada que borrar: seguí adelante.

# 4. Recién ahora borrar la base de loyalty
docker compose exec mongo mongosh --quiet --eval "db.getSiblingDB('loyalty').dropDatabase()"

# 5. Volver a levantarlo: reprocesa todo el historial y vuelve a otorgar los puntos
docker compose --profile loyalty up -d loyalty-service
```

**Cómo comprobar que el replay funcionó**: el número de premios tiene que
**estabilizarse**: contá, esperá unos segundos y volvé a contar. Si las dos
veces da lo mismo, el replay terminó. Recién ahí mirá el lag.

El motivo: el consumidor **confirma los offsets por lote**, así que el lag
puede llegar a 0 un instante antes de que terminen los últimos efectos (por
ejemplo, un mensaje que se reintenta con backoff 1s/2s/4s). Con el criterio
viejo ("premios > 0 y lag 0") se podía dar el replay por terminado con 97
premios de 102.

```bash
# 1. Contar los premios
docker compose exec mongo mongosh --quiet --eval "db.getSiblingDB('loyalty').points_awards.countDocuments()"

# 2. Esperar unos segundos y contar OTRA vez: tiene que dar lo mismo
docker compose exec mongo mongosh --quiet --eval "db.getSiblingDB('loyalty').points_awards.countDocuments()"

# 3. Con el número estable, mirar el lag
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group loyalty-svc
```

Un contraste extra: el total de premios tiene que coincidir con la cantidad de
activaciones completadas que registró `notification` (o CRM), salvo los
mensajes envenenados que loyalty rechaza y que van a la DLQ con
`x-dlq-consumer-group: loyalty-svc`:

```bash
docker compose exec mongo mongosh --quiet --eval "db.getSiblingDB('notification').notifications.countDocuments({eventType:'ActivationCompleted'})"
```

Para dejar el stack como estaba: `docker compose --profile loyalty stop
loyalty-service` (la base y el grupo se borran con los comandos de arriba).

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
