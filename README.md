# Barclays Trade Confirmation & Exception Management Platform

A post-trade operations platform that follows a synthetic trade from Kafka intake to a stored confirmation or an actionable exception. It brings automated processing, investigation, controlled recovery and operational analytics into one React interface.

The business problem is straightforward: a confirmation must accurately reflect the agreed trade terms, while incomplete reference data, unsupported confirmation methods or technical failures need different responses. This project automates the eligible path and gives operators the context to investigate the rest.

Built as an educational capstone using synthetic data, the current live workflow supports **FX options**. The objective is to demonstrate reliable event-driven processing and explainable operational decisions, with observable latency and recovery behavior.

## Technology stack

| Area | Technologies |
| --- | --- |
| Backend | Java 21, Spring Boot 4.1.2, Spring Kafka, REST APIs |
| Frontend | React 19, TypeScript, Vite 8, Axios, Recharts |
| Messaging and storage | Apache Kafka 3.8.0 (KRaft), Apache CouchDB 3.5.3 |
| Documents and analytics | Apache PDFBox 3, Java-based K-Means clustering, explainable recommendations and similar-trade ranking |
| Deployment and monitoring | Docker Compose, Actuator, Micrometer, Prometheus, Grafana |
| Tests | JUnit, Mockito, Testcontainers, frontend API checks |

## Architecture and workflow

```mermaid
flowchart TB
    Loader["Synthetic dataset loader"] --> Producer["Trade producer :8090"]
    Producer --> Raw[("trade.raw")]
    Raw --> Ingest

    subgraph Backend["Spring Boot backend :8080"]
        Ingest["Validate contract and headers; claim message"]
        Enrich["Resolve counterparty, product and template references"]
        STP["Evaluate STP eligibility"]
        Confirm["Persist versioned confirmation"]
        Exception["Persist business exception"]
        Classify["Classify issue and recommend owner/action"]
        Work["Link work item"]
        API["Trade, confirmation, workflow and PDF APIs"]
        ML["K-Means, recommendations and similar trades"]
        Outbox["Durable outbox publisher"]
        Ingest -->|trade.accepted| Enrich
        Enrich -->|trade.enriched| STP
        STP -->|"stp.validated: PASS"| Confirm
        STP -->|"stp.validated: FAIL"| Exception
        Exception -->|exception.created| Classify
        Classify -->|exception.classified| Work
    end

    Confirm --> Confirmed[("confirmation.generated")]
    Work --> Linked[("workitem.linked")]
    Work -->|COMPLIANCE_REVIEW only| Review[("manual.review.required")]
    Backend <--> DB[("CouchDB: business records, references, claims and outbox intents")]
    DB -. "Changed trade documents" .-> Outbox
    Outbox -. "Publishes the topic events shown above" .-> Kafka["Kafka broker :9092 / :29092"]
    Backend -. "Permanent errors or exhausted technical retries" .-> DLQ[("deadletter.trade")]
    DLQ --> Replay["DLQ inspection and replay service :8085"]
    Replay -->|"Approved replay to original topic"| Kafka
    UI["React operations UI :5173"] --> API
    UI --> ML
    UI --> Replay
    Producer -. metrics .-> Prom["Prometheus :9090 (optional)"]
    Backend -. metrics .-> Prom
    Replay -. metrics .-> Prom
    Prom --> Grafana["Grafana :3001 (optional)"]
```

Arrows labelled with topic names represent **Kafka hops**, not direct service calls. The business stages run as separate consumer groups inside the same backend application. Stage output intents are stored in trade documents and published by the outbox after persistence. The broker node summarizes that shared publication mechanism.

1. **Intake:** validate the FpML-inspired JSON contract and matching Kafka headers, then acquire a persistent processing claim.
2. **Enrichment and STP:** resolve active counterparty/product/template references. STP approval requires successful enrichment, an electronic confirmation method, and the contract rules in `StpContractRules`: mandatory economics, valid ISO currencies, positive amounts, consistent dates, a recognised bank party, a supported jurisdiction, and currencies/strike consistent with the underlier. The rules are configured under `app.stp.*` and never read the clock, so redelivered events get the same decision.
3. **Outcome:** persist a confirmation for a passing trade, or record and classify a business exception with its operational guidance and linked work item. Compliance-review cases also emit a manual-review event.
4. **Recovery:** permanent ingestion errors go to DLQ; transient failures receive bounded retries before DLQ recovery. Operators inspect the cause and request replay only when permitted.
5. **Operations:** the UI reads persisted results, supports workflow updates and PDF downloads, and exposes clustering, recommendations and monitoring.

## What makes this project distinctive

| Capability | Implementation detail and value |
| --- | --- |
| Trade lifecycle, not just message ingestion | `NEW_TRADE`, `AMEND` and `CANCEL` events use trade/version rules. Confirmations retain contract-term snapshots so later changes do not silently alter the confirmed economics. |
| Business investigation versus technical recovery | Business exceptions enter classification and work-item workflows. Malformed events and exhausted technical failures enter DLQ, where replay eligibility is checked separately. |
| Durable recovery across Kafka and CouchDB | Persistent claims, leases and fencing tokens protect processing ownership; deterministic document/event identities support duplicate reconciliation. Outbox discovery uses CouchDB's changes feed, with bounded parallelism across trades and sequential publication within each trade. |
| Useful confirmation documents | PDF exports include confirmation references, counterparties, economic and non-economic terms. Rendering happens on download, outside the Kafka processing path. |
| Explainable analytics | Deterministic K-Means groups stored trade profiles. Recommendations combine business rules, recurring issues, cluster patterns and recorded resolutions from similar earlier trades. Similarity comparisons restrict peers to the same product and currency; amount features are normalized within each currency. |
| Measurements with a defined boundary | End-to-end latency runs from first backend Kafka intake to persisted confirmation or exception. Execution timers, Kafka delivery wait and outbox residence help distinguish fast listeners from slow overall processing. |

## Key features

- Searchable trade views, lifecycle details, processing status and operational dashboards.
- Persisted confirmations and downloadable PDF documents.
- Classified exceptions, manual-review queues, linked work items, status changes, comments and workflow audit history.
- Real-data DLQ inspection, individual/batch replay, duplicate-request protection and retry limits.
- Exception clustering, similar trades and recommendations with reasons and relevant historical notes.
- System Monitoring and optional Grafana dashboards for service health, Kafka activity, latency, throughput and failures.

## Assumptions and scope

- **Synthetic, local development:** FpML-inspired JSON is a simplified contract, not full FpML XML. The project does not connect to real counterparties, settlement networks or an external issue tracker.
- **Reference-driven eligibility:** active CouchDB reference records and the implemented validators determine outcomes. Dataset scenario labels describe test intent; they do not guarantee a particular exception or successful confirmation.
- **Kafka is the normal intake path:** the UI is an operations console. The existing synchronous REST trade-submission API remains available for compatibility and has its own processing behavior.
- **Human review remains necessary:** recommendations rank operational attention. Relevance and similarity scores are not calibrated failure probabilities, regulatory decisions or automatic remediation.
- **Performance goals are targets:** the 10-second STP SLA, one-million-trades/day design volume and 100,000/hour peak target require workload-specific validation. A short local demonstration does not establish sustained capacity or production readiness.

## Design tradeoffs and current limits

| Decision | Benefit | Tradeoff / limit |
| --- | --- | --- |
| Kafka delivery with a CouchDB outbox | Durable stage handoff without introducing another datastore or distributed transaction manager. | Delivery remains at-least-once; duplicates are possible. CouchDB provides document-level consistency, not cross-document transactions, so reconciliation and idempotency remain necessary. |
| One backend application with multiple consumer groups | Keeps local deployment manageable while separating processing stages and allowing partition-aware concurrency. | Stages share JVM/database resources. The current three-partition topics limit useful consumer parallelism per group; adding replicas alone cannot remove every bottleneck. |
| Single broker and single CouchDB instance | Simple, repeatable Docker Desktop setup with preserved local volumes. | This deployment is not highly available and is intended for trusted local development. |
| Cached, in-process analytics | No external ML service, model download or extra infrastructure; analytics stays outside the STP path. | Snapshots can lag current data for up to the default ten-minute cache interval; refresh explicitly after loading trades. Clusters describe the available dataset rather than predicting future outcomes. |
| Lightweight replay tracking | Supports eligibility checks, bounded replay counts and operator feedback with a small service. | Replay history and replay audit are in memory and reset on service restart. A publish acknowledgement alone does not prove business processing succeeded; inspect the resulting trade and fresh failures. |
| Separate workflow audit and pipeline evidence | Workflow changes have CouchDB audit records; claims, outbox state and correlation IDs support pipeline investigation. | Automatic Kafka confirmation processing does not currently create a separate CouchDB audit event for every stage. Replay audit has a different storage lifetime from workflow audit. |
| Explicit latency components | Shows execution and waiting without including frontend rendering or producer-side pacing in the STP boundary. | Outbox residence, listener time and database calls can overlap. Their averages or percentiles must not be added as an exact latency decomposition; Kafka timestamp-to-listener delay also includes transport/client buffering. |

## Prerequisites

- Git and Docker Desktop running **Linux containers**, with Docker Compose v2.
- Node.js **22.12+** and npm for the frontend.
- Python **3.10+** for the dataset loader; it uses only the standard library.
- **JDK 21** with `JAVA_HOME` set for host-side Java tests or IntelliJ development. Docker builds the application services without a host JDK or Maven installation.

Clone this repository and open PowerShell in its root directory. All commands below run from that directory unless shown otherwise. Use the default ports for the simplest setup.

## Setup and running

### 1. Configure the environment

Copy examples only when local files do not already exist:

```powershell
if (!(Test-Path infra/.env)) { Copy-Item infra/.env.example infra/.env }
if (!(Test-Path frontend/.env.local)) { Copy-Item frontend/.env.example frontend/.env.local }
```

Edit `infra/.env`:

```dotenv
COMPOSE_PROJECT_NAME=barclays
COUCHDB_USER=local-admin
COUCHDB_PASSWORD=replace-with-your-local-password
FRONTEND_ORIGIN=http://localhost:5173
```

Keep the remaining example values. If reusing CouchDB, retain its existing credentials and the volume `barclays_couchdb_data`. The Compose file supplies container addresses and credentials to the backend; **`backend/.env` is not required for this deployment**.

Ensure `frontend/.env.local` contains:

```dotenv
VITE_API_BASE_URL=http://localhost:8080/api/v1
VITE_REPLAY_API_BASE_URL=http://localhost:8085/api/replay
VITE_USE_MOCK_DATA=false
```

If you enable Grafana later, also replace `GRAFANA_PASSWORD` in `infra/.env`. Keep local environment files out of Git. If you change host ports, update the corresponding frontend settings; the dataset loader's readiness check currently assumes backend port 8080.

### 2. Start the integrated Docker stack

**Existing database-only installation only:** do not start both Compose stacks. If `database/docker-compose.yml` currently owns `barclays-couchdb`, first remove that stack's container while retaining its named volume:

```powershell
docker compose --env-file database/.env -f database/docker-compose.yml down
```

Do not add `-v`. The integrated stack reuses the same CouchDB volume. Stop any host/IntelliJ backend using port 8080 before starting the containerized backend.

Start the core services:

```powershell
docker compose --env-file infra/.env -f infra/docker-compose.yml up -d --build
docker compose --env-file infra/.env -f infra/docker-compose.yml ps -a
docker compose --env-file infra/.env -f infra/docker-compose.yml logs kafka-init couchdb-init
Invoke-RestMethod http://localhost:8080/actuator/health/readiness
Invoke-RestMethod http://localhost:8080/api/v1/health/couchdb
```

Wait for backend readiness to report `UP`. The CouchDB check reports application/database connectivity. If startup is incomplete, inspect:

```powershell
docker compose --env-file infra/.env -f infra/docker-compose.yml logs --tail 100 backend kafka-init couchdb-init
```

Compose automatically pulls infrastructure images, builds the backend/producer/replay services, and runs these one-time initializers before starting the backend:

- **`kafka-init`:** creates the ten pipeline/DLQ topics with three partitions, preserving existing topics.
- **`couchdb-init`:** creates `trades`, `exceptions`, `confirmations`, `workitems`, `reference_data`, `audit` and `idempotency`; inserts missing enrichment references from `database/seed/enrichment-reference-data.json` while preserving existing IDs.

Successful initializer containers show **Exited (0)**; this is expected. No separate database Compose startup, manual topic creation or additional reference seed is needed.

**Analytics data:** no separate analytics seed is required; process trades below, then refresh the model in **Exception Analytics**. Historical JSON fixtures exist in `database/seed/analytics-v1/`, but `database/seed-analytics.ps1` is not present in this checkout and is not a startup step.

### 3. Start the frontend

In a separate PowerShell terminal:

```powershell
Push-Location frontend
npm install
npm run dev
```

Open **http://localhost:5173**. Keep this terminal running; restart Vite after changing its environment file. The backend is already running in Docker; do not start a second copy in IntelliJ.

### 4. Submit synthetic trades

In another terminal at the project root:

```powershell
# Small smoke test with observed API statuses
python scripts/seed-loader.py --smoke --verify

# Optional: submit the entire bundled synthetic dataset
python scripts/seed-loader.py --all --verify-all
```

The loader publishes through the existing producer/Kafka path and assigns fresh IDs per run, preserving intentional duplicates. It does not reset databases/topics or automatically replay DLQ records.

**Current fixture note:** despite its filename, `dataset/trades-500.jsonl` contains **493 records**, matching the loader's current count check. Scenario labels are test inputs, not guaranteed backend outcomes. API verification covers selected scenarios; inspect exceptions and DLQ separately. Raw invalid events are published without application headers and may therefore be rejected for missing headers or be absent from the replay index. This script is a demonstration loader, not a sustained-throughput benchmark.

### 5. Optional monitoring tools

These services are not required for core processing:

```powershell
docker compose --env-file infra/.env -f infra/docker-compose.yml --profile tools --profile observability up -d kafka-ui prometheus grafana
```

Prometheus scrapes the backend, producer and replay service every 15 seconds. Grafana provisions the **Trade Pipeline (Phase 7)** dashboard automatically; process trades before expecting latency observations. Anonymous Grafana access is read-only; admin login uses `admin` and the configured password for a fresh Grafana volume.

## Service access

Default host URLs/ports; optional services require the profiles above:

| Service | Address |
| --- | --- |
| Frontend | http://localhost:5173 |
| Backend APIs | http://localhost:8080/api/v1/trades, `/confirmations`, `/exceptions`, `/work-items`, `/audit`, `/analytics/clusters`, `/analytics/recommendations` |
| Backend health / metrics | http://localhost:8080/actuator/health/readiness ; http://localhost:8080/actuator/prometheus |
| CouchDB Fauxton | http://localhost:5984/_utils/ ; sign in with the CouchDB credentials |
| Kafka broker | `localhost:9092` (host); `kafka:29092` (containers) |
| Producer API | http://localhost:8090/api/producer/run (`POST`); `/actuator/health` for health |
| Replay API | http://localhost:8085/api/replay/overview; `/history` for replay audit |
| Kafka UI (optional, read-only) | http://localhost:8089 |
| Prometheus targets (optional) | http://localhost:9090/targets |
| Grafana (optional) | http://localhost:3001 |

## Verification and tests

After submitting trades:

1. Check **All Trades / Processing Status** and inspect stored outcomes in CouchDB.
2. Open **Confirmations**, download a PDF and verify its trade details.
3. Inspect **Exceptions**, manual review and linked work items; status/comment actions produce workflow audit records.
4. Inspect **DLQ & Replay**. Replay only entries allowed by the service after resolving the cause; permanent errors remain blocked. Confirm the resulting trade outcome rather than treating a publish acknowledgement as successful processing.
5. Refresh **Exception Analytics** after loading data. Check **System Monitoring**, Prometheus target health and Grafana latency/throughput observations.

Optional automated checks, from the project root (Docker Desktop and JDK 21 required for Java integration tests):

```powershell
.\backend\mvnw.cmd test
Push-Location frontend
npm run test:api
npm run build
Pop-Location
```

The Maven command runs the multi-module tests, including disposable Kafka/CouchDB integration tests. Frontend API checks use test fixtures; use the UI/API steps above to verify the running deployment.

## Stop the system

Stop Vite with **Ctrl+C**, then stop Docker services while retaining containers and data:

```powershell
docker compose --env-file infra/.env -f infra/docker-compose.yml --profile tools --profile observability stop
```

To remove containers/networks while retaining named volumes instead:

```powershell
docker compose --env-file infra/.env -f infra/docker-compose.yml --profile tools --profile observability down
```

Do not use `down -v` or delete `barclays_couchdb_data` when preserving data.


## Demo login and confirmation methods

Both `ELECTRONIC` and `PAPER` are eligible for STP when all other validation and reference checks pass. Method matching ignores case and surrounding whitespace. Paper confirmation PDFs retain the acceptance/signature page; electronic previews retain the separate simulated SWIFT section. Existing failed trades are not silently reprocessed by this change.

The frontend requires a backend session. Both roles see the same global trades and all existing pages. Only `SYSTEM_ADMIN` may submit individual or batch DLQ replay requests, including direct requests to port 8085. Other workflow features remain available to both roles.

Additional accounts require configuration and backend restart, not registration or a new database. To supply a complete account list, set `BACKEND_APPLICATION_JSON` in `infra/.env` as a single line; include the demo accounts if they should remain available:

REST clients must first `GET /api/v1/auth/csrf`, retain the session cookie, then `POST /api/v1/auth/login` with URL-encoded username/password and `X-CSRF-TOKEN`. After login, `GET /api/v1/auth/session` returns username, roles and the current `csrfToken`; use that token on mutating backend/replay requests. Unauthenticated APIs return 401; disallowed replay/CSRF requests return 403. Existing API response contracts are otherwise unchanged. The existing seed/load tools acquire cookies automatically. Set host environment variables `BACKEND_USERNAME` and `BACKEND_PASSWORD` when using non-default accounts; defaults are the demo USER account. Optional load-test replay requires SYSTEM_ADMIN credentials in those variables. The Kafka producer and consumers are unaffected.

Replay validates the backend-owned session over HTTP (`BACKEND_SESSION_URL`, default `http://localhost:8080/api/v1/auth/session`; Compose supplies `http://backend:8080/api/v1/auth/session`). It fails closed if session validation is unavailable. No authentication or extra database lookup is added to Kafka listeners. Health/readiness and Prometheus endpoints remain unauthenticated for existing monitoring.