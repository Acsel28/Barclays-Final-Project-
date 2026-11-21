# Apache CouchDB Setup Guide

For the integrated Kafka deployment, follow [the deployment guide](../docs/deployment.md).
It starts one CouchDB container and reuses this file's `barclays_couchdb_data`
named volume. The database-only Compose file is an alternative and must be stopped
before the integrated stack starts; do not run both CouchDB services at once.
The application database initializer is create-if-missing and never resets data.

This guide explains how to set up and run Apache CouchDB for the Barclays Trade Processing System.

The database environment uses Docker Compose so that every team member can run the same CouchDB version and configuration independently on their machine.

## 1. Technology Stack

- **Database:** Apache CouchDB 3.5.3
- **Containerization:** Docker Desktop
- **Database Administration:** Fauxton
- **Database Communication:** CouchDB REST API
- **Backend Integration:** Java Spring Boot
- **Default CouchDB Port:** 5984

## 2. Prerequisites

Install the following software before proceeding:

1. Docker Desktop: https://www.docker.com/products/docker-desktop/
2. Git: https://git-scm.com/downloads
3. Visual Studio Code: https://code.visualstudio.com/

After installation, open PowerShell and verify:

```powershell
docker --version
docker compose version
git --version
```

Make sure Docker Desktop is running before proceeding.

## 3. Clone the Repository

Navigate to the database directory:

```powershell
cd Barclays-Trade-Project/database
```

The database directory should contain:

```text
database/
│
├── docker-compose.yml
├── .env.example
├── .gitignore
│
├── init/
│   └── init-databases.sh
│
├── seed/
│   ├── counterparties.json
│   ├── currencies.json
│   └── products.json
│
└── indexes/
    ├── trades-indexes.json
    ├── exceptions-indexes.json
    └── confirmations-indexes.json
```

## 4. Configure Environment Variables

Create your local environment file by copying `.env.example`.

Run in PowerShell:

```powershell
Copy-Item .env.example .env
```

Open `.env` and configure your credentials:

```env
COUCHDB_USER=trade_admin
COUCHDB_PASSWORD=your_strong_local_password

COUCHDB_PORT=5984
COUCHDB_IMAGE=apache/couchdb:3.5.3
```

**Important:**

- Each developer can use their own local password.
- Never commit `.env` to GitHub.
- `.env.example` is committed to GitHub as the configuration template.
- The backend must use the same local credentials as the database.

## 5. Start CouchDB Using Docker Compose

Make sure you are inside the `database` directory.

Pull the CouchDB Docker image:

```powershell
docker compose pull
```

Start CouchDB:

```powershell
docker compose up -d
```

Check whether the container is running:

```powershell
docker ps
```

Expected container:

```text
CONTAINER NAME: barclays-couchdb
IMAGE: apache/couchdb:3.5.3
PORT: 5984
STATUS: Up
```

Check CouchDB logs:

```powershell
docker compose logs -f couchdb
```

Press `Ctrl + C` to exit the log view. This does not stop the container.

## 6. Verify CouchDB Installation

Open the following URL in your browser:

http://localhost:5984/_utils/

This opens the CouchDB Fauxton administration interface.

Log in using:

```text
Username: trade_admin
Password: Your password from .env
```

If this is the first setup, complete the Single Node Setup in Fauxton if prompted.

You can also verify CouchDB using PowerShell:

```powershell
$envFile = Get-Content .env

$credentials = @{}

foreach ($line in $envFile) {
    if ($line -match '^\s*([^#][^=]*)=(.*)$') {
        $credentials[$matches[1].Trim()] = $matches[2].Trim()
    }
}

$user = $credentials["COUCHDB_USER"]
$password = $credentials["COUCHDB_PASSWORD"]

$pair = "${user}:${password}"

$encoded = [Convert]::ToBase64String(
    [Text.Encoding]::ASCII.GetBytes($pair)
)

$headers = @{
    Authorization = "Basic $encoded"
}

Invoke-RestMethod `
    -Uri "http://localhost:5984/_up" `
    -Headers $headers
```

Expected response:

```json
{
  "status": "ok"
}
```

## 7. Initialize Application Databases

The project uses the following logical CouchDB databases. The runtime initializer
creates all of them idempotently, including the persistent idempotency database.

| Database | Purpose |
|---|---|
| trades | Stores trade information and processing status |
| exceptions | Stores validation and matching exceptions |
| confirmations | Stores generated trade confirmations |
| workitems | Stores operational tasks and assignments |
| reference_data | Stores counterparties, currencies, products and templates |
| audit | Stores business event history and lifecycle changes |
| idempotency | Persistent consumer claims, leases and completion status |

Run the database initialization script from the `database` directory.

If using Git Bash:

```bash
chmod +x init/init-databases.sh
./init/init-databases.sh
```

Alternatively, create the databases directly using PowerShell:

```powershell
$databases = @(
    "trades",
    "exceptions",
    "confirmations",
    "workitems",
    "reference_data",
    "audit"
)

foreach ($db in $databases) {

    try {
        Invoke-RestMethod `
            -Method Put `
            -Uri "http://localhost:5984/$db" `
            -Headers $headers

        Write-Host "Created database: $db" -ForegroundColor Green
    }
    catch {
        if ($_.Exception.Response.StatusCode.value__ -eq 412) {
            Write-Host "Database already exists: $db" -ForegroundColor Yellow
        }
        else {
            throw
        }
    }
}
```

The `412` response means the database already exists. This is normal when running the initialization process again.

Verify database creation:

```powershell
Invoke-RestMethod `
    -Uri "http://localhost:5984/_all_dbs" `
    -Headers $headers
```

Expected application databases:

```text
trades
exceptions
confirmations
workitems
reference_data
audit
```

## 8. Insert Mock Reference Data

The project uses mock reference data for trade validation and enrichment.

The reference data includes:

- Counterparties
- Currencies
- Products
- Confirmation templates (as these are added)

The seed files are located in:

```text
database/seed/
├── counterparties.json
├── currencies.json
└── products.json
```

### 8.1 Insert Counterparties

```powershell
$docs = Get-Content "./seed/counterparties.json" -Raw |
    ConvertFrom-Json

$body = @{
    docs = @($docs)
} | ConvertTo-Json -Depth 30

Invoke-RestMethod `
    -Method Post `
    -Uri "http://localhost:5984/reference_data/_bulk_docs" `
    -Headers $headers `
    -ContentType "application/json" `
    -Body $body
```

### 8.2 Insert Currencies

```powershell
$docs = Get-Content "./seed/currencies.json" -Raw |
    ConvertFrom-Json

$body = @{
    docs = @($docs)
} | ConvertTo-Json -Depth 30

Invoke-RestMethod `
    -Method Post `
    -Uri "http://localhost:5984/reference_data/_bulk_docs" `
    -Headers $headers `
    -ContentType "application/json" `
    -Body $body
```

### 8.3 Insert Products

```powershell
$docs = Get-Content "./seed/products.json" -Raw |
    ConvertFrom-Json

$body = @{
    docs = @($docs)
} | ConvertTo-Json -Depth 30

Invoke-RestMethod `
    -Method Post `
    -Uri "http://localhost:5984/reference_data/_bulk_docs" `
    -Headers $headers `
    -ContentType "application/json" `
    -Body $body
```

**Important:** CouchDB bulk insertion can partially succeed. Inspect the response for individual document errors.

Do not blindly rerun seed insertion if the documents already exist. Existing IDs require their latest `_rev` for updates. For a fresh development database, seed insertion should be performed only once.

## 9. Create Database Indexes

Indexes improve the performance of commonly used queries.

The project uses Mango indexes for filtering trades, exceptions and confirmations.

### 9.1 Create Trade Index

```powershell
$index = @{
    index = @{
        fields = @(
            "document_type",
            "lifecycle_status"
        )
    }
    name = "trades-by-status"
    type = "json"
} | ConvertTo-Json -Depth 10

Invoke-RestMethod `
    -Method Post `
    -Uri "http://localhost:5984/trades/_index" `
    -Headers $headers `
    -ContentType "application/json" `
    -Body $index
```

### 9.2 Create Exception Index

```powershell
$index = @{
    index = @{
        fields = @(
            "document_type",
            "status",
            "severity"
        )
    }
    name = "exceptions-by-status-severity"
    type = "json"
} | ConvertTo-Json -Depth 10

Invoke-RestMethod `
    -Method Post `
    -Uri "http://localhost:5984/exceptions/_index" `
    -Headers $headers `
    -ContentType "application/json" `
    -Body $index
```

### 9.3 Create Confirmation Index

```powershell
$index = @{
    index = @{
        fields = @(
            "document_type",
            "status"
        )
    }
    name = "confirmations-by-status"
    type = "json"
} | ConvertTo-Json -Depth 10

Invoke-RestMethod `
    -Method Post `
    -Uri "http://localhost:5984/confirmations/_index" `
    -Headers $headers `
    -ContentType "application/json" `
    -Body $index
```

To inspect indexes:

```powershell
Invoke-RestMethod `
    -Uri "http://localhost:5984/trades/_index" `
    -Headers $headers
```

## 10. Test Database Operations

After initialization, perform the following test.

### 10.1 Insert a Test Trade

```powershell
$trade = @{
    _id = "TRADE-TEST-001"
    document_type = "trade"
    trade_id = "TRADE-TEST-001"
    lifecycle_status = "RECEIVED"
    counterparty = @{
        counterparty_id = "CP-001"
        name = "ABC Bank"
    }
    product = @{
        type = "INTEREST_RATE_SWAP"
        currency = "USD"
    }
} | ConvertTo-Json -Depth 10

Invoke-RestMethod `
    -Method Put `
    -Uri "http://localhost:5984/trades/TRADE-TEST-001" `
    -Headers $headers `
    -ContentType "application/json" `
    -Body $trade
```

### 10.2 Retrieve the Test Trade

```powershell
Invoke-RestMethod `
    -Uri "http://localhost:5984/trades/TRADE-TEST-001" `
    -Headers $headers
```

The trade document should be returned successfully.

### 10.3 Query Trades by Status

```powershell
$query = @{
    selector = @{
        document_type = "trade"
        lifecycle_status = "RECEIVED"
    }
    limit = 50
} | ConvertTo-Json -Depth 10

Invoke-RestMethod `
    -Method Post `
    -Uri "http://localhost:5984/trades/_find" `
    -Headers $headers `
    -ContentType "application/json" `
    -Body $query
```

### 10.4 Verify Reference Data

```powershell
Invoke-RestMethod `
    -Uri "http://localhost:5984/reference_data/_all_docs?include_docs=true" `
    -Headers $headers
```

You should see the inserted counterparties, currencies and products.

## 11. Backend Integration Configuration

The Spring Boot backend should connect to CouchDB using environment variables.

Configure the following variables in your backend environment:

```env
COUCHDB_URL=http://localhost:5984
COUCHDB_USER=trade_admin
COUCHDB_PASSWORD=your_local_password
```

Example `application.yml`:

```yaml
couchdb:
  url: ${COUCHDB_URL:http://localhost:5984}
  username: ${COUCHDB_USER}
  password: ${COUCHDB_PASSWORD}

  databases:
    trades: trades
    exceptions: exceptions
    confirmations: confirmations
    workitems: workitems
    reference-data: reference_data
    audit: audit
```

When the backend is running directly on the host machine, use:

```text
http://localhost:5984
```

When the backend is running inside Docker Compose alongside CouchDB, use:

```text
http://couchdb:5984
```

Here, `couchdb` must be the CouchDB service name on the same Docker network.

The backend should communicate with CouchDB through Spring Boot repositories and services. The frontend must not access CouchDB directly.

## 12. Common Docker Commands

Run these commands from the `database` directory.

### Start CouchDB

```powershell
docker compose up -d
```

### Stop CouchDB

```powershell
docker compose stop
```

### Restart CouchDB

```powershell
docker compose restart
```

### View logs

```powershell
docker compose logs -f couchdb
```

### Check container status

```powershell
docker compose ps
```

### Stop and remove the container

```powershell
docker compose down
```

**Important:** `docker compose down` preserves the named database volume.

Do not run the following command unless you intentionally want to delete all locally persisted CouchDB data:

```powershell
docker compose down -v
```

## 13. Troubleshooting

| Problem | Solution |
|---|---|
| Docker command not recognized | Install Docker Desktop and restart the terminal. |
| Docker daemon unavailable | Start Docker Desktop. |
| Port 5984 already in use | Change `COUCHDB_PORT` in `.env`, for example to 5985. |
| Authentication failure (401) | Verify username and password in `.env`. |
| Database already exists (412) | Database is already initialized. |
| Database not found (404) | Run the database initialization script. |
| Container exits unexpectedly | Check `docker compose logs couchdb`. |
| Data disappears after restart | Verify that the named Docker volume is mounted correctly. |
| Revision conflict (409) | Retrieve the latest document and `_rev` before updating. |
| Backend cannot connect | Verify the CouchDB URL and Docker network configuration. |

If you change the CouchDB administrator password after the Docker volume has already been initialized, changing `.env` alone will not necessarily change the credentials stored in that existing database. Follow the CouchDB administrator password update procedure instead.

## 14. Database Architecture

The project maintains six logical CouchDB databases:

```text
Apache CouchDB
│
├── trades
│   └── Trade documents and lifecycle status
│
├── exceptions
│   └── Validation failures and matching discrepancies
│
├── confirmations
│   └── ISDA / SWIFT confirmation metadata
│
├── workitems
│   └── Operational tasks and assignments
│
├── reference_data
│   └── Counterparties, currencies and products
│
└── audit
    └── Business events and lifecycle history
```

## 15. Important Development Guidelines

1. Use the agreed JSON document structures for all database operations.
2. Use unique document IDs for trades, exceptions, confirmations and work items.
3. Preserve the latest `_rev` when updating existing documents.
4. Record important business state transitions in the audit database.
5. Avoid modifying or deleting historical audit records.
6. Use Mango indexes for frequently executed queries.
7. Do not expose CouchDB credentials to the frontend.
8. Do not commit `.env`, database files or credentials to GitHub.
9. Do not manually change shared schemas without informing the backend team.
10. Keep database initialization, seed data and index definitions version-controlled.

## 16. Expected Final Setup

After completing all the steps, every developer should have:

- A running CouchDB Docker container.
- Fauxton accessible at `http://localhost:5984/_utils/`.
- Six initialized application databases.
- Mock reference data loaded into `reference_data`.
- Required Mango indexes created.
- Successful trade insertion and retrieval.
- A persistent database volume.
- Configuration ready for Spring Boot integration.

## 17. Quick Setup Summary

For subsequent runs, once Docker Desktop is installed and `.env` is configured:

```powershell
# Navigate to database
cd database

# Start CouchDB
docker compose up -d

# Verify container
docker compose ps

# Open Fauxton
Start-Process "http://localhost:5984/_utils/"
```

For a fresh setup, additionally run database initialization, seed insertion and index creation as described above.

**The same database configuration and setup scripts are maintained in GitHub so that all team members can reproduce the development environment independently.**

---

**End of CouchDB Setup Guide**

For any database setup or integration issues, coordinate with the database layer owner.
## Analytics demonstration seed (optional, additive)

From the repository root, after the existing databases have been initialized:

~~~powershell
.\database\seed-analytics.ps1 -ValidateOnly
.\database\seed-analytics.ps1
~~~

The loader reads database/.env, accepts COUCHDB_URL or COUCH_URL (defaults to
http://localhost:5984), and inserts only the SEED-ANALYTICS-V1- cohort.
An optional -DatabaseUrl http://localhost:5984 overrides the URL.
There are 72 trades, 36 exceptions, 36 work items, 35 confirmations, 84 audit
records, and 14 companion reference records. Existing seed files are unchanged.
A create-only PUT never supplies _rev, so existing or user-edited documents
are preserved. The loader checks relationships before writing; interrupted runs
can be rerun. No documents are deleted and no migration is required.

These are explicitly synthetic imported historical examples, including product
families beyond the current live FX-option STP scope. They do not claim to have
passed the running processor. Stored exceptions and resolution notes document
the intended investigation examples. Jurisdiction is used as the geographical
feature; it is not treated as verified counterparty country.

Set VITE_USE_MOCK_DATA=false, open Exception Analytics, and click Refresh model.
The snapshot is cached for ten minutes by default. The existing dashboard and
trade-detail pages show real recommendations from that snapshot.

Verify create-only behavior without touching CouchDB:

~~~powershell
python database/tests/verify_seed_safety.py
~~~

This test uses a local HTTP stub, not the configured database. No Python runtime
is needed to run the application or its ML; Python is used only by this optional test.


## Kafka enrichment references

Run powershell -ExecutionPolicy Bypass -File database/seed-enrichment.ps1 from the project root
after database initialization (or use -ValidateOnly to check the JSON without connecting).
Integrated Compose initialization loads the same seed/enrichment-reference-data.json.
Seeding only creates missing IDs; it never overwrites existing records or changes analytics-v1 seeds.

Enrichment reads reference_data directly by _id, without caching.
Records require document_type (counterparty, product, or confirmation_template) and active: true.
Products must belong to product_type: FX_OPTION; templates must specify the requested product_type.
Use the logical party/product/template identifier as _id. New active counterparties and FX_OPTION
templates are recognized immediately; missing, disabled or mismatched references fail enrichment.
Database connectivity/authentication failures follow the existing Kafka retry/DLQ path.


The outbox scan default is now 1s (OUTBOX_POLL_INTERVAL remains an override).
The existing Grafana Trade Pipeline dashboard adds backend intake-to-persisted-outcome
p50/p95/p99, mean and percentage within 10 seconds, split by CONFIRMATION/EXCEPTION.
The timer excludes producer-to-broker queueing and frontend refresh delay; it ends at
the successful confirmation/exception save, before later notification/classification work.
The existing ingestion receipt retains the intake timestamp across normal retries/restarts.
Metrics are emitted on document creation, so duplicate deliveries do not add samples;
telemetry failures cannot fail the trade. Counts can therefore be incomplete across crashes.
