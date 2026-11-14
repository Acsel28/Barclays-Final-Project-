# Barclays Trade Confirmation & Exception Management Platform

A college project for validating and enriching synthetic trades, applying
straight-through processing (STP) rules, generating PDF confirmations, and
managing exceptions, work items and audit history. Java-based K-Means clustering
and explainable recommendations support operational review.

**Stack:** React + TypeScript + Vite, Spring Boot 4.1.2 / Java 21, Apache Kafka,
and CouchDB. Kafka is the normal intake path for new trades. The existing REST
`POST /api/v1/trades` remains available with its prior synchronous behavior for
compatibility. The current live STP workflow supports FX options; the optional
seed includes synthetic historical examples across additional product families.

## Architecture

~~~mermaid
flowchart LR
    Producer["Producer / replay"] --> Raw[("trade.raw")]
    Raw --> Backend["Spring Boot backend :8080"]
    Backend --> DB[("CouchDB")]
    Backend --> Accepted[("trade.accepted")] --> Backend
    Backend --> Enriched[("trade.enriched")] --> Backend
    Backend --> Validated[("stp.validated")] --> Backend
    Validated -->|PASS| Confirmed[("confirmation.generated")]
    Validated -->|FAIL| Created[("exception.created")] --> Classified[("exception.classified")]
    Classified --> Linked[("workitem.linked")]
    Classified -. "COMPLIANCE_REVIEW only" .-> Review[("manual.review.required")]
    Backend -. permanent failure .-> DLQ[("deadletter.trade")] --> Replay["Replay service"]
    UI["React frontend :5173"] -->|REST API| Backend
    Backend --> Analytics["Dashboard / analytics / audit APIs"]
~~~

## Current APIs

Base URL: **http://localhost:8080/api/v1**. Paths below are relative to this URL.
JSON responses generally use **{success, message, data}**; PDF downloads return
**application/pdf**, and the health endpoint returns its own status object.

| Method | Path | Purpose |
| --- | --- | --- |
| GET | /health/couchdb | Check backend-to-CouchDB connectivity |
| GET | /dashboard/summary | Trade totals and STP rate |
| GET | /dashboard/analytics | Counts by product and processing status |
| POST | /trades | Submit and process a trade |
| GET | /trades | List, search, filter, sort and optionally paginate trades |
| GET | /trades/{tradeId} | Trade details and current status |
| GET | /confirmations | List confirmations |
| GET | /confirmations/{confirmationId} | Confirmation details |
| GET | /confirmations/{confirmationId}/document | Download confirmation PDF |
| GET | /exceptions | List, search, filter and optionally paginate exceptions |
| GET | /exceptions/summary | Counts by category, priority and status |
| GET | /exceptions/{exceptionId} | Exception details |
| PUT | /exceptions/{id}/status | Update exception status and notes |
| GET | /work-items | List work items |
| GET | /work-items/{workItemId} | Work item details |
| PUT | /work-items/{id}/status | Update status and resolution notes |
| POST | /work-items/{id}/comments | Add a comment |
| GET | /audit | List audit events |
| GET | /audit/{tradeId} | Recorded trade history |
| GET | /analytics/clusters | Cached cluster summaries and assignments |
| POST | /analytics/clusters/refresh?k=3 | Refresh clustering; k must be 2-10 |
| GET | /analytics/clusters/{id}/trades | Paginated cluster members |
| GET | /analytics/trades/{tradeId}/cluster | Individual cluster assignment |
| GET | /analytics/recommendations | Ranked recommendations |
| GET | /analytics/recommendations/summary | Recommendation statistics |
| GET | /analytics/trades/{tradeId}/similar | Similar earlier trades |

Trade queries support **search, productType, processingStatus/status,
confirmationStatus, tradeDateFrom, tradeDateTo, sortBy, direction, page, size**.
Exception queries support **search, category, priority/severity, status,
assignedQueue, page, size**. Recommendation queries support **tradeId, type,
priority, page, size**; similar trades accept **limit** (1-20).
Cluster members accept **modelVersion, page, size**.

Pagination is zero-based, with page sizes of 1-200. Existing trade/exception list
calls without page/size return arrays. Status update bodies use
**{status, notes?}**; comments use **{content, author}**.
There are currently no backend Kafka DLQ/replay endpoints.

## Integrated Kafka deployment

The local Compose deployment runs Kafka, one CouchDB instance, the business
backend, producer and replay service. The frontend remains a host-side Vite app;
shared contract libraries and the optional DLQ harness are not required runtime
services. The manual-review topic is an emitted side event, not a new processing
group.

```sh
cp infra/.env.example infra/.env
# Set a local CouchDB password in infra/.env, then:
cd infra
docker compose --env-file .env up --build -d
curl -fsS http://localhost:8080/actuator/health/readiness
cd ..
python3 scripts/demo-pipeline.py
```

The deployment reuses CouchDB's existing named volume `barclays_couchdb_data`.
Shutdown with `docker compose stop` or `docker compose down`; never use `down -v`.
The full deployment, demo scenarios, topic/database inspection, testing, known
limits and troubleshooting are in the [deployment guide](docs/deployment.md).

Kafka delivery is at-least-once, not exactly-once. Deterministic IDs and
persistent idempotency reconcile business effects; CouchDB does not provide
cross-document transactions. The downstream exception/classification/work-item/
manual-review event schemas remain PROPOSED and are provisional implementation
formats, not formal approvals.

## Start locally

Prerequisites: **Docker Desktop running**, **JDK 21** (set JAVA_HOME), **Node.js/npm**,
and **Git Bash** for the existing first-time database initialization script.
Use separate terminals for the backend and frontend. Commands below use PowerShell
unless marked otherwise; start from the project root.

### 1. CouchDB and seed data

~~~powershell
cd database
if (!(Test-Path .env)) { Copy-Item .env.example .env }
~~~

Set **COUCHDB_USER** and **COUCHDB_PASSWORD** in database/.env before first startup.
Keep existing settings if already configured.

~~~powershell
docker pull apache/couchdb:3.5.3
docker compose up -d
docker compose ps
~~~

Open **http://localhost:5984/_utils/** and sign in with those credentials.
Complete **Single Node Setup** if prompted.

On first setup, run the existing initializer **in Git Bash, from database/**:

~~~bash
bash init/init-databases.sh
~~~

This creates **trades, exceptions, confirmations, workitems, reference_data, audit**.
If they already exist, the initializer preserves them.

Back in **PowerShell, from database/**:

~~~powershell
.\seed-analytics.ps1 -ValidateOnly
.\seed-analytics.ps1
~~~

The seed inserts 72 synthetic trades plus linked exceptions, work items,
confirmations, audit and reference records. It is safe to rerun: existing and
edited records are preserved. Reopen Fauxton to inspect the populated databases.
CouchDB health is also available at **http://localhost:5984/_up**.

### 2. Spring Boot backend (Java 21)

Ideally use IntelliJ Idea for running the backend.
In a new PowerShell terminal, from the project root:

~~~powershell
cd backend
if (!(Test-Path .env)) { Copy-Item .env.example .env }
java -version
~~~

Set backend/.env to match the running database:

~~~properties
COUCHDB_URL=http://localhost:5984
COUCHDB_USER=your_database_user
COUCHDB_PASSWORD=your_database_password
FRONTEND_ORIGIN=http://localhost:5173
~~~

Run using the included Maven wrapper:

~~~powershell
.\mvnw.cmd spring-boot:run
~~~

Check **http://localhost:8080/api/v1/health/couchdb** in your browser or another terminal:

~~~powershell
Invoke-RestMethod http://localhost:8080/api/v1/health/couchdb
~~~

A successful response reports **application: UP** and **database: UP**.
This checks connectivity; the database initializer and seed steps are still required.

### 3. React frontend

In another PowerShell terminal, from the project root:

~~~powershell
cd frontend
if (!(Test-Path .env.local)) { Copy-Item .env.example .env.local }
~~~

Ensure frontend/.env.local contains:

~~~properties
VITE_API_BASE_URL=http://localhost:8080/api/v1
VITE_USE_MOCK_DATA=false
~~~

~~~powershell
npm i
npm run dev
~~~

Open **http://localhost:5173**. Restart Vite after changing environment values.
For clustering, open **Exception Analytics > Refresh model** after seeding.
Recommendations appear on Dashboard and Trade Detail. Snapshots are cached for
10 minutes by default; scores are operational rankings, not probabilities.

For further implementation and verification details, see
[backend/IMPLEMENTATION_SUMMARY.md](backend/IMPLEMENTATION_SUMMARY.md) and
[database/README.md](database/README.md) and
[docs/deployment.md](docs/deployment.md).
