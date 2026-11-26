# Operational Demo & Presentation Rehearsal Guide

This runbook guides operators and presenters through the end-to-end rehearsal of the Barclays Trade Confirmation & Exception Management platform, covering non-destructive baseline preparation, pipeline execution, real-time observability verification, forced failure injection, and dead-letter replay.

---

## 1. Pre-Flight Clean-State Checklist

Keep existing records and offsets. The original clean-state heading does not require an empty database or DLQ. From the project root, configure `infra/.env` and start the integrated stack:

```bash
docker compose -f infra/docker-compose.yml --profile observability up -d --build
docker compose -f infra/docker-compose.yml ps
curl -fsS http://localhost:8080/actuator/health/readiness
curl -fsS http://localhost:8090/actuator/health
curl -fsS http://localhost:8085/actuator/health
```

Use actual readiness, not a fixed startup sleep. Do not run `make clean`, volume deletion or offset resets. Frontend: copy its environment example only if needed, then `npm install` and `npm run dev` from `frontend/`. Login at port 5173 as configured USER or SYSTEM_ADMIN; both see all global trades. The navbar shows the friendly role and logout is in the sidebar footer, including collapsed icon access.

Grafana is at port 3001, with local anonymous Viewer and admin password from `GRAFANA_PASSWORD`. Check `Trade Pipeline (Phase 7)` and the Prometheus targets rather than assume a populated dataset.


---

## 2. Step-by-Step Demonstration Flow

### Step 1: Baseline High-Throughput STP Run (500 trades @ 50/s)

The heading retains the old 500-at-50/s scenario; its recorded 49.7/s and millisecond timings were **harness delivery-to-parse observations**, not a full STP benchmark. For the backend, the intended paced command is:

```bash
python scripts/seed-loader.py --rate-test --rate 30 --fresh-run
```

**What to point out:**
- Backend latency starts at first backend Kafka intake and ends at persisted confirmation/exception; it excludes prior raw-topic wait, later work-item processing, PDF and browser time.
- Compare actual persisted outcomes, duplicates and DLQ, producer pacing and committed lag. Rate-based throughput is not the cumulative total and 30 input messages/s does not prove 27.78 completed outcomes/s.
- Valid ELECTRONIC and PAPER methods both qualify when all contract/reference checks pass. Electronic preview adds simulated MT 305-style text; paper PDF appends acceptance/signatures without legal or SWIFT compliance claims.


---

### Step 2: Idempotency Gate Verification (Duplicate Suppression)

Normal loader reruns preserve payloads and event/business IDs; `--fresh-run` intentionally creates a new workload. Once the dataset guard mismatch is resolved, use ordinary reruns for duplicate testing, not fresh identities:

```bash
python scripts/seed-loader.py --all --verify
python scripts/seed-loader.py --all --verify
```

**What to point out:**
- Persistent message/stage claims and CouchDB revisions/leases/fencing protect exact redelivery; unchanged trade identity/version/terms reconcile even under a new message ID.
- Compare confirmation/work-item counts and snapshots, not just a harness duplicate counter. Different trade IDs remain separate trades.
- AMEND and CANCEL retain their legitimate lifecycle rules. Delivery remains at least once; no cross-system exactly-once transaction is claimed.


---

### Step 3: Unrecoverable Malformed Data (Immediate DLQ Routing)

Use an existing permanent DLQ entry or, in a disposable harness exercise, the MALFORMED scenario described in `replay-demo.md`. Do not assume the first retained DLQ entry belongs to this rehearsal.

**What to point out:**
- Permanent malformed/header/contract failures skip retries and keep original payload diagnostics.
- DLQ details show `failedStage`, `failedByService`, `errorType`, `retryCount` and original topic/partition/offset. The failing service may be backend or optional harness; distinguish them.
- The frontend DLQ page requires login for both roles. SYSTEM_ADMIN replay of a permanent entry remains rejected with 422; USER replay is forbidden with 403 before eligibility checks.


---

### Step 4: Transient Retry Resilience & Head-of-Line Blocking Isolation

Use controlled failures only in the optional/disposable harness described in `replay-demo.md`, rather than interrupt a working shared database. Transient retries use 1s/2s/4s backoff; permanent failures do not.

**What to point out:**
- Observe attempts and eventual persistence or DLQ instead of promising a zero DLQ rate for arbitrary failures.
- Blocking retries can stall a partition; dedicated retry topics are future scope and do not guarantee zero waiting or a fixed latency.
- The old 21s p95 example belongs to the recorded harness workload, not a current backend result. Authentication is outside the Kafka listener path.


---

### Step 5: Dead-Letter Inspection & Controlled Replay Demo

Login as SYSTEM_ADMIN and inspect an actual transient DLQ record through the existing `/dlq` UI. Correct its cause, confirm an individual/batch replay and inspect refreshed status. Direct APIs are `POST /api/replay/{messageId}` and `POST /api/replay/batch` on port 8085; there is no `/reprocess` route.

For direct calls, use backend cookie login and current `X-CSRF-TOKEN` as shown in `deployment.md` / `replay-demo.md`. The existing load tool can authenticate with host `BACKEND_USERNAME` / `BACKEND_PASSWORD` for optional replay, but replaying a VALID-only workload does not create a transient failure.

**What to point out:**
- USER sees the same DLQ/data/pages but cannot replay. SYSTEM_ADMIN is still subject to permanent-error restrictions, duplicate prevention and replay limits.
- Replay audit uses the signed-in principal, not an arbitrary `replayedBy` query value.
- Published means sent to Kafka; verify the stored trade outcome. No newer DLQ after 30s is an inference, not terminal success. Replay history/audit reset on service restart.
- Inspect deterministic classification, owner/action/priority and linked mock work item for a business exception. K-Means and similar historical resolutions explain suggestions, not calibrated probabilities.
- Workflow audit exists but stamps `DEMO_ANALYST`; full automatic transition audit and atomic state/audit persistence are not implemented.


---

## 3. Fallback & Troubleshooting FAQ

| Symptom | Cause | Remediation |
|---|---|---|
| Port collision on 8090, 8091, 8085 | Residual local process running | Identify the owning container/process and stop only the intended service; preserve volumes |
| `deadletter.trade` retains old records | Kafka topic persisted on volume | Retain history; filter by newly generated message IDs and failed service |
| Prometheus shows targets `DOWN` | Containers starting up | Check readiness, configured backend/producer/replay targets and `capstone-net` connectivity |
| Grafana shows "No Data" | Dashboard time window too narrow | Check actual metric samples/outcome counts and service restarts; cumulative SLA panels need completed outcomes, not artificial zeros |
