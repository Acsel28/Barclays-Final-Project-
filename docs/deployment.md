# Local deployment and operations

This guide deploys the existing Kafka processing application locally. It does not
claim production certification or high availability.

## Runtime components

| Component | Runtime role | Compose service |
| --- | --- | --- |
| Apache Kafka 3.8.0 | Single-node KRaft broker and event topics | `kafka` |
| CouchDB 3.5.3 | Trade, confirmation, exception, work-item, audit and idempotency documents | `couchdb` |
| Spring Boot 4.1.2 / Java 21 backend | All Kafka business consumer groups, outbox publisher and existing REST API | `backend` |
| Spring Boot trade producer | Existing producer API and JSONL CLI sender | `trade-producer` |
| Replay service | DLQ inspection and controlled replay | `replay-service` |
| React/Vite frontend | Existing user interface; run on host | not containerized |
| DLQ harness | Synthetic retry/DLQ utility, not a business dependency | optional `harness` profile |
| Contract/common libraries | Shared code only | Maven modules, not services |

```mermaid
flowchart TD
  Producer[trade-producer] --> T0[(trade.raw)]
  Replay[replay-service] --> T0
  T0 --> I[Backend: ingestion-group]
  I --> T1[(trade.accepted)] --> E[Backend: enrichment-group]
  E --> T2[(trade.enriched)] --> S[Backend: stp-group]
  S --> T3[(stp.validated)]
  T3 -->|PASS| C[Backend: confirmation-group] --> TC[(confirmation.generated)]
  T3 -->|FAIL| X[Backend: exception-group] --> TX[(exception.created)]
  TX --> CL[Backend: classification-group] --> TCL[(exception.classified)]
  TCL --> WI[Backend: workitem-group] --> TW[(workitem.linked)]
  CL -. existing COMPLIANCE_REVIEW rule .-> MR[(manual.review.required)]
  I -. permanent failure .-> DLQ[(deadletter.trade)]
  E -. permanent failure .-> DLQ
  S -. permanent failure .-> DLQ
  C -. permanent failure .-> DLQ
  X -. permanent failure .-> DLQ
  CL -. permanent failure .-> DLQ
  WI -. permanent failure .-> DLQ
  DLQ --> Replay
  Backend[Backend] <--> DB[(CouchDB)]
```

The side event `manual.review.required` is emitted only when the existing
`COMPLIANCE_REVIEW` classification rule applies. It does not start another
consumer or create another work item.

## Prerequisites and environment

- Docker Desktop / Docker Engine with Compose v2 and enough memory for Kafka,
  CouchDB and three JVM services.
- Java 21 and Node.js/npm for host-side Maven tests and the frontend.
- `curl`, Python 3 and Git.

From the repository root:

```sh
cp infra/.env.example infra/.env
```

Edit `infra/.env`. `COUCHDB_USER` and `COUCHDB_PASSWORD` are required. Set a
private local password. Do not commit `infra/.env`. If reusing an existing
`barclays_couchdb_data` volume, use the credentials already stored in that
CouchDB installation; changing the environment variables does not rotate the
user password stored in the database. `COUCHDB_URL` inside Compose is
`http://couchdb:5984`; host tools reach `http://localhost:5984`.

Other `.env.example` values are local ports, the frontend origin and optional
tool ports. The backend, producer and replay service use container DNS names
(`kafka:29092`, `couchdb:5984`) internally. Host CLI programs use
`localhost:9092`. Kafka's host listener advertises the configured
`KAFKA_ADVERTISED_HOST` and port; its internal listener advertises `kafka:29092`.

## Build and start

From `infra/`:

```sh
docker compose --env-file .env config
docker compose --env-file .env up --build -d
docker compose --env-file .env ps
```

Compose builds the backend, producer and replay service from their existing
Dockerfiles plus the new backend Dockerfile. CouchDB startup is followed by the
existing create-if-missing database initializer. Kafka startup is followed by
the existing idempotent topic initializer. Application containers depend on
these one-shot initialization services completing successfully; there are no
fixed startup sleeps.

The existing CouchDB named volume is reused exactly: `barclays_couchdb_data`.
The database-only Compose file still uses the same container name, image setting
and named volume. Stop that deployment before starting the integrated one; never
run competing CouchDB containers against separate data stores.

```sh
# If the database-only stack is active, stop its CouchDB service first.
docker compose -f ../database/docker-compose.yml stop couchdb
# Then start the integrated stack from infra/.
docker compose --env-file .env up --build -d
```

`stop` preserves the volume. Do not use `down -v`, `docker volume rm`, or a
database reset command. Safe shutdown is `docker compose stop`; `docker compose
down` without `-v` also preserves named volumes.

The Compose definition creates the ten contract topics with three partitions,
replication factor one and contract retention (7 days for trade topics, 14 days
for exception pipeline topics, 30 days for DLQ). Single-broker settings are for
local development and are not an HA configuration.

## Health and readiness

```sh
curl -fsS http://localhost:8080/actuator/health/liveness
curl -fsS http://localhost:8080/actuator/health/readiness
curl -fsS http://localhost:8080/api/v1/health/couchdb
curl -fsS http://localhost:8090/actuator/health
curl -fsS http://localhost:8085/actuator/health
```

Backend readiness includes bounded Kafka broker and CouchDB checks. Liveness
only reports whether the process is alive. The legacy CouchDB endpoint remains
available. Actuator exposes health and info, not environment/configuration values.

Optional read-only Kafka UI:

```sh
docker compose --env-file .env --profile tools up -d kafka-ui
```

The repository's existing Prometheus/Grafana configuration is retained as an
optional profile (`observability`). Set a local `GRAFANA_PASSWORD` in `.env`
before enabling it:

```sh
docker compose --env-file .env --profile observability up -d prometheus grafana
```

The synthetic retry/DLQ harness is optional and not part of the business flow:

```sh
docker compose --env-file .env --profile harness up -d dlq-harness
```

## End-to-end demonstration

The producer's existing JSONL CLI is used; the demo script creates temporary
phase-0 JSON envelopes and does not edit CouchDB documents. It needs the stack
above and the producer image. Run from the repository root:

```sh
python3 scripts/demo-pipeline.py
```

The script uses bounded polling of the public backend APIs and covers:

1. **PASS:** supported FX option and counterparty produce confirmation
   `CNF-{tradeId}-1`, plus published trade/enrichment/STP/confirmation outbox
   events.
2. **FAIL:** unsupported template becomes an exception, classification and
   deterministic `WI-{exceptionId}` work item.
3. **Manual review:** the existing `compliance review flag` counterparty
   reference exercises the current `COMPLIANCE_REVIEW` rule and
   `manual.review.required` side event.
4. **AMEND:** the same PASS trade advances to version 2; version 1 confirmation
   becomes superseded only after the new confirmation succeeds.
5. **CANCEL:** the version 2 trade becomes cancelled, its confirmation remains
   retrievable with cancelled status, and no confirmation is generated by the
   cancellation.

The script prints the generated trade IDs for API inspection. It does not
automatically delete demo records. Re-running it generates fresh IDs. Use a
separate local volume if disposable demo data is needed; do not reset a shared
volume.

## Inspecting events and CouchDB

List topics:

```sh
docker compose --env-file .env exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Inspect a topic (the consumer is read-only and starts at the latest offset):

```sh
docker compose --env-file .env exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
  --topic trade.raw --from-beginning --property print.key=true --property print.headers=true
```

For generated events, substitute `confirmation.generated`, `exception.created`,
`exception.classified`, `workitem.linked`, `manual.review.required`, or
`deadletter.trade`. Consuming from beginning can print retained historical
events; avoid displaying real/sensitive payloads (the demo uses synthetic data).

CouchDB Fauxton is at `http://localhost:5984/_utils/`. Authenticate with the
local credentials from `.env`. Backend database names are `trades`,
`confirmations`, `exceptions`, `workitems`, `audit`, and `idempotency`; startup
also preserves the existing `reference_data` database. Existing backend
repositories scan document collections and do not require Mango indexes or
design documents for the implemented paths. The old `database/indexes` JSON
files are not applied by this backend and do not match current query behavior;
they are intentionally not installed by deployment initialization.

## Frontend and REST compatibility

In another terminal:

```sh
cd frontend
cp .env.example .env.local
npm install
npm run dev
```

The frontend calls `http://localhost:8080/api/v1` by default. The REST trade
submission endpoint remains synchronous for existing clients. New event-driven
trade intake is available through the producer and Kafka topic. All existing GET
APIs, dashboard and PDF endpoints remain available.

## Automated tests

Run the seven-module reactor from the repository root:

```sh
bash backend/mvnw -f pom.xml test
```

The backend Testcontainers tests use temporary Kafka and CouchDB containers and
disposable databases. They need Docker and do not use the local named volume.
For a targeted backend test run, use:

```sh
bash backend/mvnw -f pom.xml -pl backend -am -Dtest=KafkaCouchDbPipelineIntegrationTests -Dsurefire.failIfNoSpecifiedTests=false test
```

## Delivery, recovery and limits

- Kafka consumers and outbox publishers provide at-least-once delivery. A send
  may be published more than once if Kafka acknowledges before the CouchDB
  published-state update; deterministic event identity and downstream
  idempotency reconcile duplicates.
- CouchDB `_rev` compare-and-swap protects one document per write. It does not
  provide atomic transactions across trade, confirmation, exception or work-item
  documents. Existing deterministic records and reconciliation support recovery
  from covered partial-write boundaries.
- Unit, reactor, Testcontainers and Phase 4 lifecycle tests cover the scenarios
  named in their test code. They do not prove every arbitrary power-loss or
  network partition boundary in a deployed environment.
- `exception.created`, `exception.classified`, `workitem.linked`, and
  `manual.review.required` remain PROPOSED phase-0 schemas. Deployment uses their
  current provisional implementation format pending formal approval.
- A single local Kafka broker has no broker-level redundancy. Do not use these
  local settings as production deployment sizing or security guidance.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Compose reports unset CouchDB credentials | Copy `infra/.env.example` to `infra/.env` and set both required values. |
| CouchDB reports unauthorized with an existing volume | Use that volume's existing credentials; changing Compose env does not rotate persisted users. |
| Backend readiness is DOWN | Inspect `docker compose logs backend couchdb kafka`; confirm the initialization services completed. |
| Kafka clients in containers cannot connect | Containers must use `kafka:29092`; host programs use `localhost:9092`. |
| Topic initializer fails | Check Kafka health and logs; it is safe to rerun with `docker compose up kafka-init`. |
| Docker build cannot resolve Maven artifacts | Check network/DNS or Maven Central access, then rerun the build; no local installed contract JAR is required by the reactor build. |
| Host port is occupied | Change the corresponding port in `infra/.env` and recreate only the service; do not remove data volumes. |
| Old CouchDB container blocks integrated startup | Stop the database-only Compose service, then start the integrated stack using the same named volume. |
