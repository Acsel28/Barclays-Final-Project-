# Running and demonstrating the integration

## What changed

The original React layout, colors, charts, cards, tables, and mock dataset are retained.
The existing API adapter now uses Axios in backend mode, unwraps Spring Boot
ApiResponse envelopes, maps CouchDB documents to frontend types, deduplicates
concurrent reads, exposes errors, and keeps mock mutations isolated.
Outdated responses cannot replace newer filter/detail results.

Connected screens: dashboard, trades and trade details, processing status,
confirmations and their details, exceptions and their details, manual investigation
queue, exception analytics, work items and the new work item details/comments screen,
and audit. Monitoring preserves existing metrics with explicit demo labels.
The previously missing audit, work item detail, DLQ and monitoring routes now open.

The backend retains its packages, repositories, CouchDB and existing trade workflow.
WorkflowService adds validated persistent exception/work item updates and comments,
timestamps and audit events. It uses the loaded CouchDB revision for updates.
404, 409, validation and unavailable-database errors receive useful HTTP responses.
The work item repository now uses the existing initializer's workitems database
instead of the incorrect work_items name. Design documents are excluded from lists.
Duplicate trade IDs are rejected before restarting a processing workflow.

## Environment and commands

Prerequisites: Node/npm, Java 21 or newer, Docker Desktop (for CouchDB).
Run commands from the indicated folder in separate terminals.

1. Start CouchDB from the repository root:

   powershell:
   cd database
   # If .env is missing:
   Copy-Item .env.example .env
   # Edit credentials, then:
   docker compose up -d

   Follow database/README.md for single-node setup and initialization.
   With Git Bash available, from the repository root:
   bash database/init/init-databases.sh

   Existing databases must include trades, exceptions, confirmations, workitems,
   audit and reference_data. No backend data is automatically seeded.
   If you previously used the erroneous work_items database, existing records there
   are not migrated; the backend now follows the project's workitems database.

2. Start the backend:

   powershell:
   cd backend
   # Only if .env is missing:
   Copy-Item .env.example .env
   # Set COUCHDB_URL, COUCHDB_USER, COUCHDB_PASSWORD to your database settings.
   # FRONTEND_ORIGIN defaults to http://localhost:5173.
   .\mvnw.cmd spring-boot:run

   Backend: http://localhost:8080
   Database check: http://localhost:8080/api/v1/health/couchdb

3. Start the frontend:

   powershell:
   cd frontend
   Copy-Item .env.example .env.local
   npm install
   npm run dev

   Open http://localhost:5173. Vite uses strict port 5173 to match backend CORS.

Frontend environment variables:

- VITE_API_BASE_URL=http://localhost:8080/api/v1 (include the API prefix).
- VITE_USE_MOCK_DATA=false (default). Set true for explicit offline demonstration.

Restart Vite after changing environment values. Backend mode never silently falls
back to mock data or reports a failed write as successful. Mock mode displays a
badge and uses the original in-memory dataset; demo mutations reset on full reload.
Backend mode displays a source notice explaining demo-only metrics and unsupported
operations. No credentials belong in VITE variables.

## API paths used

All paths below are relative to /api/v1. Existing responses stay wrapped as
{success, message, data}.

| Method | Path | Use |
| --- | --- | --- |
| GET | /dashboard/summary | Trade totals, confirmed count and STP rate |
| GET | /trades | Trades, current state charts and related confirmation data |
| GET | /trades/{id} | Trade details |
| POST | /trades | Actual existing processing/confirmation or exception workflow |
| GET | /exceptions | Exception lists, analytics, related records |
| GET | /exceptions/{id} | Exception details |
| PUT | /exceptions/{id}/status | New persistent status/notes update |
| GET | /confirmations | Confirmation lists and trade relationships |
| GET | /confirmations/{id} | Confirmation details/content |
| GET | /work-items | Work items and exception relationships |
| GET | /work-items/{id} | Work item details |
| PUT | /work-items/{id}/status | New persistent status/resolution update |
| POST | /work-items/{id}/comments | New persistent comment |
| GET | /audit | Audit list and processing histories |
| GET | /audit/{tradeId} | Trade processing history |

Status PUT bodies: {status, notes?}.
Comment POST body: {content, author}.
Trade POST uses the existing TradeRequest schema; Submit Trade provides a sample.

Existing list endpoints return entire collections, not server-paged DTOs.
The adapter filters the complete result before pagination, so totals and analytics
are accurate for these collections. No invented query parameter contract is used.
This is appropriate for the college demo, not a large production database.

Exception transitions:
OPEN -> IN_PROGRESS; IN_PROGRESS -> OPEN or RESOLVED;
RESOLVED -> IN_PROGRESS or CLOSED; CLOSED is terminal.
Saving the current status is permitted for notes.
Work items additionally support IN_PROGRESS -> PENDING_APPROVAL ->
IN_PROGRESS or RESOLVED. Exception and work item statuses are independent.
Manual review means investigation of OPEN/IN_PROGRESS exceptions; it does not
approve trades or create confirmations.

## Presentation workflow

1. Open Dashboard. With an empty database it correctly shows zero totals.
2. Open All Trades -> Submit Trade. Submit the supplied valid FX option.
3. Open its detail -> processing timeline -> related confirmation. The confirmation
   content comes from the backend; the existing generator labels it SIMULATED.
4. Submit a second trade using a fresh sample. Change counterparty partyId from
   PTY-CP-101 to UNKNOWN. This uses the real backend exception workflow.
5. Open the related exception, inspect root cause and recommendation, and update
   OPEN -> IN_PROGRESS with notes.
6. Follow View Work Item. Add a comment, refresh the browser, and inspect it again.
7. Update the work item OPEN -> IN_PROGRESS -> RESOLVED with resolution notes.
   Resolve the exception separately when appropriate.
8. Open Audit Trail and filter EXCEPTION or WORK_ITEM to inspect status/comment
   audit records. Return to Dashboard and refresh to see the revised open count.
9. Try search, category/queue/status filters, and pagination with enough records.
10. Stop the backend and refresh a screen to see the error/retry state.
    For offline mock demonstrations, set VITE_USE_MOCK_DATA=true and restart Vite.

## Verification performed

- npm install: passed, zero reported vulnerabilities.
- npm run build: passed; Vite reports a non-blocking large bundle warning.
- npm run lint: passed without warnings/errors.
- npm run test:api: passed in backend and mock modes using a controlled Axios
  adapter. Covers DTO mapping, filters/search, pagination, related records,
  KPI/audit data, errors and failed writes leaving mock records unchanged.
- backend .\mvnw.cmd test: six tests passed (context startup plus five workflow
  regression tests). Repositories are mocked for workflow tests.
- Spring Boot HTTP server started successfully on port 8080 and was stopped after
  verification.
- Live HTTP failure checks: unavailable CouchDB returned 503 with a meaningful
  message; a blank comment returned 400 validation errors.

No CouchDB service was running locally during verification. Successful real
database reads/writes, browser interactions and visual rendering were not tested
end to end. Run the presentation flow above with your initialized database.

## Remaining limitations

- No Kafka DLQ/replay endpoints exist in this backend. Backend mode shows this
  explicitly. Mock mode offers clearly labelled simulated replay.
- No separate review approval/rejection or trade-reprocessing API exists.
  Resolving a record does not regenerate a confirmation.
- Operational latency/throughput metrics remain clearly labelled demo values.
  Processing charts show current states, not invented historical stage totals.
- Original raw/normalized envelopes and enriched-field provenance are not stored
  by the backend. Those sections remain available with absence information;
  real enrichment notes and recorded processing audit events are displayed.
- Party names and field-level reference status are not returned; party IDs are
  available. Existing backend confirmation generation is a simulated textual
  document, not production document delivery.
- Assignment/due dates are displayed when present; no assignment editor or
  standalone work item creation endpoint was added. Failed trades already create
  work items through the existing service.
- CouchDB writes across trade, exception, work item and audit databases are not
  transactional. A later failure can leave earlier documents persisted. An audit
  write failure is reported as a failed operation; refresh records before retrying.
- No authentication was added. Comment author input and DEMO_ANALYST audit actor
  are demo metadata, not authenticated identities.
- The unrelated pre-existing deletion of the project PDF was left untouched.
