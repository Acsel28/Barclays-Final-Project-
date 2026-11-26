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
  WI -. existing COMPLIANCE_REVIEW rule .-> MR[(manual.review.required)]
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
if [ ! -f infra/.env ]; then cp infra/.env.example infra/.env; fi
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
Dockerfiles including the backend Dockerfile. CouchDB startup is followed by the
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
available. Actuator exposes health, info, metrics and Prometheus, not environment/configuration values. Health and Prometheus remain public; application APIs require a session.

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

The existing loader uses the producer JSONL CLI and preserves event/business IDs on normal reruns. An explicit fresh run changes IDs/dates for a new workload. Run from the repository root:

```powershell
python scripts/seed-loader.py --smoke --verify
python scripts/seed-loader.py --all --fresh-run --verify
python scripts/seed-loader.py --rate-test --rate 30 --fresh-run
```

The six scenarios in `KafkaCouchDbPipelineIntegrationTests` exercise the actual backend with disposable Kafka/CouchDB, including PASS, FAIL, compliance review, AMEND, CANCEL, duplicate reconciliation, paper confirmation/PDF and HTTP sessions. These automated scenarios are distinct from the historical parse-only harness tests.

For manual checks, confirm both methods with valid contract terms and active counterparty/product/template references. Inspect deterministic `CNF-{tradeId}-{version}` confirmations and linked exception/work-item outcomes. Amendments retain earlier snapshots; cancellations retain history. Do not reset shared databases, offsets or volumes to rehearse.

The loader's HTTP session helper uses `BACKEND_USERNAME` / `BACKEND_PASSWORD` (default demo USER account) for API polling. Changing Docker's demo account variables does not automatically change those host-side credentials.

## Inspecting events and CouchDB

List topics:

```sh
docker compose --env-file .env exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Inspect a topic (the consumer is read-only and starts at the earliest retained offset):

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
also preserves the existing `reference_data` database. Backend repositories use point/keyed reads, the outbox changes feed and some full-collection API/analytics reads; the implemented paths do not require Mango indexes or design documents. The old `database/indexes` JSON
files are not applied by this backend and do not match current query behavior;
they are intentionally not installed by deployment initialization.

## Frontend and REST compatibility

In another terminal:

```sh
cd frontend
if [ ! -f .env.local ]; then cp .env.example .env.local; fi
npm install
npm run dev
```

The frontend calls `http://localhost:8080/api/v1` by default. The REST trade
submission endpoint remains synchronous for existing clients. New event-driven
trade intake is available through the producer and Kafka topic. All existing GET
APIs, dashboard and PDF endpoints remain available after authentication. Both roles see the same Kafka trades, without per-user filtering. `ELECTRONIC` and `PAPER` support STP; electronic preview adds simulated SWIFT text, while paper PDFs append acceptance/signature fields.

Default local accounts are `user` / `DemoUser123!` (`USER`) and `admin` / `DemoAdmin123!` (`SYSTEM_ADMIN`). Configure `DEMO_USER_USERNAME`, `DEMO_USER_PASSWORD`, `DEMO_ADMIN_USERNAME`, `DEMO_ADMIN_PASSWORD` in `infra/.env`. Password values are BCrypt-hashed at startup or may be raw BCrypt hashes (single-quote hashes in `.env`). `BACKEND_APPLICATION_JSON` supplies a complete `app.auth.users` array for additional accounts; a host-run backend uses `SPRING_APPLICATION_JSON`. Only `USER` and `SYSTEM_ADMIN` are supported. Accounts are configuration-based and take effect on restart.

Sessions expire after 30 minutes without requests and are invalidated on logout or backend restart. Keep all browser URLs on the same hostname, normally `localhost`. Replay validates the backend session through `BACKEND_SESSION_URL` (Compose uses `http://backend:8080/api/v1/auth/session`) and fails closed when validation is unavailable. Authentication does not run in Kafka consumers.

For direct API use, acquire a cookie and CSRF token, log in, then obtain the rotated token. PowerShell example:

```powershell
$csrf = Invoke-RestMethod http://localhost:8080/api/v1/auth/csrf -SessionVariable session
Invoke-WebRequest http://localhost:8080/api/v1/auth/login -Method Post -WebSession $session -Headers @{'X-CSRF-TOKEN'=$csrf.token} -Body @{username='admin';password='DemoAdmin123!'} -ContentType 'application/x-www-form-urlencoded' | Out-Null
$auth = Invoke-RestMethod http://localhost:8080/api/v1/auth/session -WebSession $session
Invoke-RestMethod http://localhost:8080/api/v1/trades -WebSession $session
```

Use `$auth.csrfToken` as `X-CSRF-TOKEN` on backend/replay mutations. Replay POSTs require `SYSTEM_ADMIN`; both roles can GET all data. Login/logout/session endpoints live under `/api/v1/auth`; replay overview, DLQ, history and monitoring live under `/api/replay` on port 8085. Invalid/absent authentication returns 401; forbidden role or CSRF returns 403. Replay audit uses the authenticated principal. Workflow audit currently records `DEMO_ANALYST`, and state/audit are separate writes; do not describe this as complete authenticated or immutable audit coverage.

## Automated tests

Run the root multi-module reactor from the repository root:

```sh
mvn -B install
```

The backend Testcontainers tests use temporary Kafka and CouchDB containers and
disposable databases. They need Docker and do not use the local named volume.
For a targeted backend test run, use:

```sh
mvn -pl backend -am "-Dtest=KafkaCouchDbPipelineIntegrationTests" "-Dsurefire.failIfNoSpecifiedTests=false" test
```

CI (`.github/workflows/ci.yml`) runs Java 21 `mvn -B install` on push/pull request with Docker-backed integration tests, a 15-minute job timeout and seven-day Surefire report artifacts. It does not currently build/test the frontend or build/publish Docker images. Run frontend checks separately with `npm run build` and `npm run test:api`; script regression tests use `python scripts/test_seed_loader.py` without publishing data.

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
- Business duplicates with new message IDs reconcile against persisted trade/version/terms; independent trade IDs are not merged. Claims and idempotency survive restart, but replay history/audit and its inferred success state do not.
- Classification and work-item linkage are implemented; K-Means and explained recommendations run outside STP and cache snapshots (default 600 seconds). Similarity restricts historical peers by product/currency; scores are not probabilities.
- The 10-second timer measures first backend intake to persisted confirmation/exception, excluding raw-topic pre-consumption wait, PDF and frontend time. A 30/s producer rate is not proof of 27.78 completed outcomes/s or one million/day.
- A single local Kafka broker has no broker-level redundancy. Do not use these
  local settings as production deployment sizing or security guidance.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Compose reports unset CouchDB credentials | Copy `infra/.env.example` to `infra/.env` and set both required values. |
| CouchDB reports unauthorized with an existing volume | Use that volume's existing credentials; changing Compose env does not rotate persisted users. |
| API returns 401 / replay returns 403 | Sign in, retain cookies and current CSRF token; replay needs SYSTEM_ADMIN. |
| Backend readiness is DOWN | Inspect `docker compose logs backend couchdb kafka`; confirm the initialization services completed. |
| Kafka clients in containers cannot connect | Containers must use `kafka:29092`; host programs use `localhost:9092`. |
| Topic initializer fails | Check Kafka health and logs; it is safe to rerun with `docker compose up kafka-init`. |
| Docker build cannot resolve Maven artifacts | Check network/DNS or Maven Central access, then rerun the build; no local installed contract JAR is required by the reactor build. |
| Host port is occupied | Change the corresponding port in `infra/.env` and recreate only the service; do not remove data volumes. |
| Old CouchDB container blocks integrated startup | Stop the database-only Compose service, then start the integrated stack using the same named volume. |
