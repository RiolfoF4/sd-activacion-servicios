# POC — Activación de Servicios con Kafka

POC de Sistemas Distribuidos: contratar un plan se resuelve publicando un evento en Kafka, sin que ningún servicio llame a otro. La UI muestra el avance en vivo y la compensación cuando algo falla.

**Estado:** Fases 1, 2 y 3 completas. La arquitectura de la spec está en [`docs/TP8_POC_Activacion_de_Servicios_con_Kafka.md`](docs/TP8_POC_Activacion_de_Servicios_con_Kafka.md) y el detalle de la Fase 3 (robustez ante reentregas y fallos técnicos) en [`docs/plan-fase-3.md`](docs/plan-fase-3.md).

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

**Un detalle del reset:** `docker compose down` **no** saca el container de loyalty, porque vive en el perfil `loyalty` y sin `--profile loyalty` Compose ni lo ve. Queda corriendo contra el Kafka y el Mongo nuevos. Si querés un stack realmente limpio:

```bash
docker compose --profile loyalty rm -sf loyalty-service
docker compose down
docker compose up -d --build
```

`crm-analytics-service` arranca con el `up` normal. `loyalty-service` **no**: vive en el perfil de Compose `loyalty` y se levanta aparte (ver el escenario 5).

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

Todos necesitan el stack levantado (`docker compose up -d --build`).

| Probe | Qué verifica | Tiempo aprox. |
|---|---|---|
| `smoke` | Los escenarios 1 y 2 de la demo: el camino feliz termina `ACTIVE` con su email de bienvenida y `simulateFailure=provisioning` termina `FAILED` con `BillingAccountCancelled` y su email de error. También que la UI sirva el bundle compilado. | ~15 s |
| `ws:probe` | El canal WebSocket: los CORS del preflight y del handshake, y el orden de los snapshots (`PENDING` → `IN_PROGRESS` → terminal) con el último snapshot igual al `GET`. | ~10 s |
| `idempotency:probe` | La idempotencia por `eventId` en detalle: 8 escenarios sobre billing, provisioning y el agregador (duplicados del camino feliz, de los caminos de fallo y del resultado tardío). | ~1–2 min |
| `dlq:probe` | Los reintentos con backoff y la DLQ de los cuatro consumidores: los headers `x-dlq-*`, que el mensaje no quede en `processed_events`, que la partición siga, y el reproceso manual desde la DLQ (incluye el caso de SMTP caído). | ~2–3 min |
| `crm:probe` | `crm-analytics`: el `event_log`, la traza por `correlationId`, el **replay** desde el inicio (resetea los offsets y reprocesa todo el historial) y la DLQ del grupo de CRM. | ~1–5 min (depende del historial) |
| `phase3:probe` | La aceptación de Fase 3 en un comando: una reentrega no duplica cuenta, orden, email ni historial; un fallo técnico termina en `<topic>.dlq` con sus headers y **no bloquea la partición**; y un fallo de negocio nunca va a la DLQ. | ~1 min |

**La aceptación completa de Fase 3 es la suma de los probes**, no uno solo:

- `phase3:probe` es el resumen **rápido y dirigido**: no reproduce el historial, así que corre en verde igual en un stack limpio y en uno que ya tiene historia (cientos de mensajes, DLQ con mensajes viejos, containers con logs acumulados).
- `crm:probe` es el que exige el **replay pesado**: reprocesa todo el historial y por eso tiene su propio timeout (`CRM_PROBE_TIMEOUT_MS`, 600 s por defecto). Cada mensaje envenenado que quedó en los topics lo reintenta 3 veces (1s/2s/4s) durante el replay, así que en un stack con historia puede tardar varios minutos. El probe imprime el censo de esos mensajes para que se entienda por qué.
- `dlq:probe` e `idempotency:probe` son los que muestran el detalle de cada consumidor.

Los probes aceptan sobrescribir sus destinos por variables de entorno: `API_URL`, `MAILPIT_URL`, `UI_URL`, `KAFKA_BROKERS`, las URIs de Mongo (`BILLING_MONGO_URI`, `PROVISIONING_MONGO_URI`, `ACTIVATION_MONGO_URI`, `NOTIFICATION_MONGO_URI`, `CRM_MONGO_URI`) y el timeout de cada uno (`SMOKE_TIMEOUT_MS`, `WS_PROBE_TIMEOUT_MS`, `IDEMPOTENCY_TIMEOUT_MS`, `DLQ_PROBE_TIMEOUT_MS`, `CRM_PROBE_TIMEOUT_MS`, `PHASE3_PROBE_TIMEOUT_MS`).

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

- Con notification apagado, el grupo `notification-svc` muestra **LAG 1 en cada una
  de las 3 particiones** de `activation.events` (3 en total). Ese es el lag en
  Kafka UI → Consumers → `notification-svc`. Los tres `customerId` del ejemplo
  caen en particiones distintas (la partición sale de un hash de la key), así que
  el lag se ve repartido y no todo en una sola partición.
  Ojo: durante los primeros segundos después de `docker compose stop` el grupo
  todavía puede listar el consumidor anterior como miembro (Kafka tarda ~15 s en
  sacarlo); el lag es el dato que importa.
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
#    y el servicio no volvió a arrancar), el comando falla con:
#      Error: Executing consumer group command failed due to
#      org.apache.kafka.common.errors.GroupIdNotFoundException: Group loyalty-svc not found.
#    En ese caso seguí adelante: los offsets ya están borrados y el paso 3 no
#    hace falta (el `--delete` no aplica sobre un grupo inexistente).

# 3. Borrar el grupo: se pierden los offsets y el consumidor vuelve a arrancar
#    desde el principio del topic
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --delete --group loyalty-svc

#    Tiene que responder: Deletion of requested consumer groups ('loyalty-svc') was successful.
#    Si el grupo ya no existe, responde:
#      Error: Deletion of some consumer groups failed:
#      * Group 'loyalty-svc' could not be deleted due to: ... GroupIdNotFoundException: The group id does not exist.
#    Eso no es un problema: seguí adelante (los offsets ya estaban borrados).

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

Cada topic de negocio tiene un topic hermano `.dlq` (`activation.requested.dlq`, `billing.events.dlq`, `provisioning.events.dlq`, `activation.events.dlq`). **Ningún consumidor se suscribe a las DLQ**: son para inspección y reproceso manual. El mensaje conserva key, value y headers originales y agrega los headers `x-dlq-*` (`reason`, `error-name`, `origin-topic`, `origin-partition`, `origin-offset`, `consumer-group`, `attempts`, `event-id`, `event-type`, `failed-at`), que dicen qué grupo falló y de dónde vino.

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
- **Sin autenticación ni alta disponibilidad.** Mongo es un replica set de un nodo.

Roadmap: Fase 4 opcional (outbox transaccional, Schema Registry, OpenTelemetry).
