# Operational Demo & Presentation Rehearsal Guide

This runbook guides operators and presenters through the end-to-end rehearsal of the Barclays Trade Confirmation & Exception Management platform, covering clean-state preparation, pipeline execution, real-time observability verification, forced failure injection, and dead-letter replay.

---

## 1. Pre-Flight Clean-State Checklist

Before initiating any demonstration, guarantee that all state is clean and no residual offsets or in-memory caches exist:

```bash
# 1. Stop all containers and wipe existing Kafka volumes
make clean

# 2. Spin up the infrastructure, services, and observability stack
make up-obs

# 3. Wait 10 seconds for Kafka, Prometheus, and Grafana to initialize
sleep 10

# 4. Verify endpoint health across all 3 services
curl -s http://localhost:8090/actuator/health | jq .status   # trade-producer -> "UP"
curl -s http://localhost:8091/actuator/health | jq .status   # dlq-harness    -> "UP"
curl -s http://localhost:8085/actuator/health | jq .status   # replay-service -> "UP"
```

Verify that Grafana is accessible at `http://localhost:3001` (Credentials: `admin` / `admin`) and that the dashboard **"Trade Pipeline (Phase 7)"** is present and receiving data from the `prometheus` datasource.

---

## 2. Step-by-Step Demonstration Flow

### Step 1: Baseline High-Throughput STP Run (500 trades @ 50/s)

Demonstrate steady-state STP performance against configured throughput targets:

```bash
# Run 500 VALID trades at 50 msg/s
python3 scripts/load-test.py --scenario VALID --count 500 --rate 50 --label valid
```

**What to point out:**
- **Terminal output:** Shows effective throughput ~49.7 msg/s with p50 ~10.4 ms and p95 ~16.4 ms.
- **Grafana dashboard:**
  - `trades.produced` matches `trades.consumed` with 0 retries and 0 DLQ.
  - Latency panels reflect sub-20ms delivery to parse success.

---

### Step 2: Idempotency Gate Verification (Duplicate Suppression)

Demonstrate resilience against network re-transmissions and duplicate message delivery:

```bash
# Re-send the exact same 500 messageIds (2 passes)
python3 scripts/load-test.py --scenario VALID --count 500 --rate 50 --label duplicate --passes 2
```

**What to point out:**
- **Terminal output:** 100% duplicate detection (`trades.duplicates.ignored = 500/500`).
- **Structured logs (`dlq-harness`):**
  ```bash
  docker logs dlq-harness | grep "Duplicate ignored" | head -5
  ```
  Shows contract §6 enforcement: duplicate `messageId` entries are discarded without reprocessing or generating duplicate trade confirmations.

---

### Step 3: Unrecoverable Malformed Data (Immediate DLQ Routing)

Demonstrate that poison pills and unparseable JSON do not block consumer queues or retry endlessly:

```bash
python3 scripts/load-test.py --scenario MALFORMED --count 20 --rate 20 --label malformed
```

**What to point out:**
- **Zero retry loops:** All 20 malformed records are detected and immediately dispatched to `deadletter.trade`.
- **Diagnostic headers:** Inspect dead-letter metadata:
  ```bash
  curl -s http://localhost:8085/api/replay/dlq | jq '.[0]'
  ```
  Highlight named headers:
  - `failedStage`: `INGESTION`
  - `failedByService`: `dlq-harness`
  - `errorType`: `PERMANENT`
  - `retryCount`: `"0"`
  - `originalTopic`: `trade.raw`

---

### Step 4: Transient Retry Resilience & Head-of-Line Blocking Isolation

Demonstrate transient error handling and backoff behavior:

```bash
# Run 60 SIMULATE_TIMEOUT trades at 20 msg/s
python3 scripts/load-test.py --scenario SIMULATE_TIMEOUT --count 60 --rate 20 --label timeout-retry --drain-timeout 90
```

**What to point out:**
- **0% DLQ Leakage:** All 60 trades retry after 1s backoff and complete successfully on attempt 2.
- **Head-of-line blocking explanation:** Point out that p95 rises to ~21s due to partition pauses during backoff, justifying the non-blocking retry topic strategy documented in `docs/scaling.md`.

---

### Step 5: Dead-Letter Inspection & Controlled Replay Demo

Demonstrate operator remediation and deterministic replay:

```bash
# 1. Inspect un-replayed DLQ entries
curl -s http://localhost:8085/api/replay/dlq | jq 'map({messageId, errorType, replayed})'

# 2. Attempt replay of PERMANENT record (expect clean 422 rejection)
PERM_ID=$(curl -s http://localhost:8085/api/replay/dlq | jq -r '.[] | select(.errorType=="PERMANENT") | .messageId' | head -1)
curl -s -X POST "http://localhost:8085/api/replay/reprocess" \
     -H "Content-Type: application/json" \
     -d "{\"messageIds\": [\"$PERM_ID\"]}" | jq .

# 3. Trigger a TRANSIENT failure and replay it successfully
# (Execute replay sample demo)
python3 scripts/load-test.py --scenario VALID --count 50 --rate 25 --label demo-replay --replay-sample 2
```

**What to point out:**
- PERMANENT entries cannot be blindly replayed (`NOT_REPLAYABLE=1`, 422 HTTP).
- TRANSIENT entries get stamped with `replayedBy=operator`, `replayCount=1`, and republished to `trade.raw` with original payload integrity preserved.

---

## 3. Fallback & Troubleshooting FAQ

| Symptom | Cause | Remediation |
|---|---|---|
| Port collision on 8090, 8091, 8085 | Residual local process running | `kill -9 $(lsof -t -i:8090,8091,8085)` then restart |
| `deadletter.trade` retains old records | Kafka topic persisted on volume | Run `make clean && make up-obs` |
| Prometheus shows targets `DOWN` | Containers starting up | Wait 5-10s; verify `capstone-net` network is bridged |
| Grafana shows "No Data" | Dashboard time window too narrow | Set time window to "Last 15 minutes" and auto-refresh to "5s" |
