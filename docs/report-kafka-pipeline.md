# Barclays Capstone Report: Event-Driven Kafka Pipeline & Resilient Exception Architecture

**Author:** Antigravity / Engineering Team  
**System:** Barclays Trade Confirmation & Exception Management Platform  
**Architecture Domain:** High-Throughput Event Streaming, Ingestion Resilience & Operational Recovery  

---

## 1. Executive Summary & Design Tenets

The Trade Confirmation & Exception Management platform processes over-the-counter (OTC) and standardized FX/derivates transactions across distributed lifecycle stages. Financial market regulations (Dodd-Frank, EMIR) and strict straight-through processing (STP) mandates require that trade processing systems guarantee:
1. **At-Least-Once Delivery with Exactly-Once Processing Semantics (Idempotency)**.
2. **Deterministic Diagnostic Lineage on Exception Routing**.
3. **Head-of-Line Blocking Protection during Transient System Degradation**.
4. **Governed, Operator-Audited Dead-Letter Reprocessing**.

The platform is implemented on Spring Boot 3.3.5 and Apache Kafka 3.8.0, utilizing a contract-driven event model with structured JSON envelopes, Kafka header propagation, multi-stage idempotency gates, and Prometheus/Grafana observability.

---

## 2. Event Contract & Pipeline Topology

### 2.1 Topic Partitioning and Key Design
To enforce strict temporal ordering for all lifecycle revisions (`NEW_TRADE`, `AMEND`, `CANCEL`), events are partitioned strictly by **`tradeId`** on business topics:
- `trade.raw`: External front-office trade capture.
- `trade.accepted`: Ingestion-validated trade payloads.
- `trade.enriched`: Counterparty and standing settlement instructions (SSI) linked.
- `stp.validated`: Business eligibility and economic validation cleared.
- `confirmation.generated`: Final electronic confirmation dispatched to counterparty.
- `deadletter.trade`: Stage-agnostic exception quarantine.

For unparseable payloads where `tradeId` is absent (such as malformed JSON), the system falls back to `messageId` to ensure even broker distribution while isolating poison pills.

### 2.2 Kafka Header Propagation
Headers carry envelope metadata out-of-band, preserving raw payload immutability across stages:
- **Universal Headers:** `messageId`, `correlationId`, `eventType`, `schemaVersion`, `createdTimestamp`, `stage`.
- **Diagnostic DLQ Headers:** `failedStage`, `failedByService`, `errorType` (`TRANSIENT` vs `PERMANENT`), `errorClass`, `errorMessage`, `retryCount`, `firstFailureTs`, `originalTopic`, `originalPartition`, `originalOffset`.
- **Audit Replay Headers:** `replayId`, `replayCount`, `replayedBy`.

---

## 3. Resilient Error Handling & Idempotency Architecture

### 3.1 Two-Tier Error Classification
The platform implements explicit exception separation in `ErrorHandlerFactory`:
- **Permanent Exceptions (`PermanentProcessingException`, `DeserializationException`):**
  Unrecoverable structural defects (malformed JSON, missing mandatory fields). These skip retries entirely (`retryCount=0`) and are dispatched immediately to `deadletter.trade` with `errorType=PERMANENT`.
- **Transient Exceptions (`TransientProcessingException`):**
  Temporary downstream network timeouts or resource contention. Handled via exponential backoff (1s, 2s, 4s = 7s maximum). If retries exhaust, records transition to `deadletter.trade` with `retryCount=3` and `errorType=TRANSIENT`.

### 3.2 Contract §6 Idempotency Filter
The ingestion layer implements an atomic, stage-aware idempotency gate:
- Records entering `TradeRawListener` invoke `idempotency.tryAcquire(idemKey, Stages.INGESTION)`.
- If an event is currently `IN_FLIGHT` or already `COMPLETED`, subsequent deliveries are dropped immediately (`trades.duplicates.ignored`).
- When a terminal parse occurs, the trade is marked `COMPLETED`. If processing fails, the gate registers `markFailed` to permit safe retries.

---

## 4. Empirical Benchmark Validation (Phase 7 Load Results)

Empirical verification was conducted against the 500-trade canonical dataset and synthetic edge-case workloads on Apache Kafka 3.8.0:

```
+---------------------------------------------------------------------------------------------------+
| Scenario          | Produced | Consumed | Retried | DLQ | Dups | DLQ %  | p50 (ms) | p95 (ms) | Tput/s  |
+-------------------+----------+----------+---------+-----+------+--------+----------+----------+---------+
| VALID (Baseline)  |   500    |   500    |    0    |  0  |  0   |  0.0%  |  10.4 ms |  16.4 ms | 49.7/s  |
| DUPLICATE (Pass 2)|   500    |   500    |    0    |  0  | 500  |  0.0%  |   n/a    |   n/a    | 49.9/s  |
| MALFORMED         |    20    |    20    |    0    | 20  |  0   | 100.0% |   n/a    |   n/a    | 19.5/s  |
| SIMULATE_TIMEOUT  |    60    |   120    |   60    |  0  |  0   |  0.0%  | 9735 ms  | 20997 ms | 19.8/s  |
+---------------------------------------------------------------------------------------------------+
```

### Analysis:
1. **Low Ingestion Overhead:** Steady-state ingestion delivers sub-17ms p95 latency at 50 msg/s with zero dropped records.
2. **Perfect Deduplication:** 100% of re-transmitted records (500/500) were suppressed by the idempotency gate.
3. **Zero-Retry Poison Pill Quarantine:** 20/20 malformed payloads were dead-lettered without executing unnecessary retry loops.
4. **Head-of-Line Blocking Demonstration:** The 60-record timeout run experienced p95 latency inflation to 21.0s, illustrating the trade-off of in-band partition blocking and motivating non-blocking retry queues for high-volume production tiers.

---

## 5. Automated Verification & Enterprise Testcontainers

The test strategy incorporates two automated layers:
1. **Isolated Broker Mocking:** Fast embedded Kafka unit and regression suites.
2. **Enterprise End-to-End Suite (`FullPipelineIntegrationTest`):**
   - Spins up a real `apache/kafka:3.8.0` container via Testcontainers.
   - Feeds the full 500-record canonical dataset (`trades.jsonl`) into `trade.raw`.
   - Asserts ground truth from `expected_outcomes.csv`:
     - 453 successful/terminal parsed trades.
     - 25 duplicate records filtered out.
     - 22 malformed records routed to `deadletter.trade` with full diagnostic headers.
   - Features a live transient retry-exhaustion test that dynamically toggles `HarnessFlags.setExhaust(true)`, validates 3 exponential retries, and confirms DLQ delivery with `RETRY_COUNT=3` and `ERROR_TYPE=TRANSIENT`.

The entire build and test pipeline passes cleanly in Maven and GitHub Actions CI in under 40 seconds.
