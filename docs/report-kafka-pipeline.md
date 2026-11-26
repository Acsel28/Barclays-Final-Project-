# Barclays Capstone Report: Event-Driven Kafka Pipeline & Resilient Exception Architecture

**Author:** Engineering Team\
**System:** Barclays Trade Confirmation & Exception Management Platform  
**Architecture Domain:** High-Throughput Event Streaming, Ingestion Resilience & Operational Recovery  

---

## 1. Executive Summary & Design Tenets

The Trade Confirmation & Exception Management platform processes synthetic FX-option events in an educational local deployment. It does not execute real trades or assert Dodd-Frank, EMIR, SWIFT or legal-document compliance. Its design aims for:
1. **At-least-once delivery with persistent duplicate reconciliation**, not a distributed exactly-once transaction.
2. **Diagnostic lineage on failure routing**, with original event identity and failure evidence.
3. **Bounded transient retries and controlled recovery**, with blocking-retry latency as a known trade-off.
4. **Role-restricted dead-letter replay**, with explicit in-memory replay/audit limitations.

The business backend uses Java 21 / Spring Boot 4.1.2; producer, replay and harness use their existing Spring Boot 3.3.5 modules. Kafka 3.8.0 and CouchDB support persisted outcomes and recovery state. React presents global operations views, with Prometheus/Grafana monitoring.


---

## 2. Event Contract & Pipeline Topology

### 2.1 Topic Partitioning and Key Design
To enforce strict temporal ordering for all lifecycle revisions (`NEW_TRADE`, `AMEND`, `CANCEL`), events are partitioned strictly by **`tradeId`** on business topics:
- `trade.raw`: Synthetic event intake through the producer/loader.
- `trade.accepted`: Ingestion-validated trade payloads.
- `trade.enriched`: Counterparty, enabled product and template reference results; no full SSI service.
- `stp.validated`: PASS or FAIL with contract/reference/method evidence. Both PAPER and ELECTRONIC are eligible.
- `confirmation.generated`: Persisted versioned confirmation outcome; no external counterparty dispatch.
- `exception.created`, `exception.classified`, `workitem.linked`: Persisted business investigation and mock work-item linkage.
- `manual.review.required`: Compliance-review side event emitted during work-item linkage.
- `deadletter.trade`: Stage-agnostic exception quarantine.

For unparseable payloads where `tradeId` is absent (such as malformed JSON), the system falls back to `messageId` to retain keyed diagnostic delivery; this does not guarantee even partition load.

### 2.2 Kafka Header Propagation
Headers carry envelope metadata out-of-band, preserving the original payload for investigation; downstream events contain stage-specific outputs:
- **Universal Headers:** `messageId`, `correlationId`, `eventType`, `schemaVersion`, `createdTimestamp`, `stage`.
- **Diagnostic DLQ Headers:** `failedStage`, `failedByService`, `errorType` (`TRANSIENT` vs `PERMANENT`), `errorClass`, `errorMessage`, `retryCount`, `firstFailureTs`, `originalTopic`, `originalPartition`, `originalOffset`.
- **Audit Replay Headers:** `replayId`, `replayCount`, `replayedBy`.

---

## 3. Resilient Error Handling & Idempotency Architecture

### 3.1 Two-Tier Error Classification

The backend uses `KafkaIngestionConfig` and stage-specific permanent/transient ingestion exceptions. The shared `ErrorHandlerFactory` remains used by the synthetic harness; they are not the same listener implementation.
- **Permanent failures:** malformed contracts, mismatched headers/keys and incompatible lifecycle versions skip retries and go to `deadletter.trade`.
- **Transient failures:** database/processing failures receive three retries with 1s/2s/4s backoff before DLQ. Seven seconds is backoff alone, not a total recovery deadline. DLQ publication must be acknowledged before handling is completed.
- **Business STP failures:** create persisted, deterministic exceptions, classification evidence, recommended queues/actions and linked mock work items rather than treating every failed rule as a technical DLQ event.

### 3.2 Contract §6 Idempotency Filter

Backend claims are persistent CouchDB documents keyed by message identity and stage, with payload hashes, leases, ownership and fencing tokens. Completed deliveries reconcile; active ownership cannot simply be discarded as a duplicate. Expired claims/failed work follow guarded recovery.

Different message IDs carrying unchanged business trade identity/version/terms also reconcile without extra confirmations. Changed terms require valid lifecycle updates. The loader preserves identities by default; `--fresh-run` is intentionally a new workload. Different trade IDs remain independent.

Business state and output intents are persisted before input acknowledgement. The outbox discovers changes, publishes in order within each trade, waits for broker acknowledgement and persists publication flags. Partial bulk failures and revision conflicts remain visible; cross-document/Kafka operations are not atomic.

Sessions/BCrypt/CSRF protect HTTP APIs outside Kafka processing. USER and SYSTEM_ADMIN see the same data/pages; replay POSTs require SYSTEM_ADMIN and use the authenticated actor. The navbar shows only a friendly role; logout is in the sidebar footer with an icon when collapsed.


---

## 4. Empirical Benchmark Validation (Phase 7 Load Results)

The following historical Phase 7 harness observations are retained from `phase-7-results.md`. They measure delivery-to-parse latency and producer-call rate, not backend confirmation/exception persistence or current dataset validation:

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
1. **Low Ingestion Overhead:** The recorded harness run observed 16.4 ms p95 to parse success; this is not the backend STP SLA.
2. **Observed Harness Deduplication:** 100% of re-transmitted records (500/500) were suppressed by the idempotency gate.
3. **Zero-Retry Poison Pill Quarantine:** 20/20 malformed payloads were dead-lettered without executing unnecessary retry loops.
4. **Head-of-Line Blocking Demonstration:** The 60-record timeout run experienced p95 latency inflation to 21.0s, illustrating the trade-off of in-band partition blocking and motivating non-blocking retry queues for high-volume production tiers.

---

Backend NFR metrics (`trade_processing_e2e_seconds_*`) measure first backend intake to persisted confirmation/exception, including required interstage waits but excluding raw-topic pre-consumption wait, PDF and frontend rendering. Cumulative histograms preserve finite-run results; rates and fetch lag are different diagnostics. No current 10-second/27.78 outcomes-per-second compliance claim follows from the table.

Electronic preview adds read-only simulated MT 305-style text based on snapshots; PAPER PDFs append academic acceptance/signature fields. No SWIFT transmission or legally executed agreement is asserted. Deterministic classification, Java K-Means and explained recommendations use recorded priority, age, recurrence and comparable historical resolutions. Scores are not probabilities; explicit difficulty scoring is not established. Work items are local, not external tickets.

Workflow audit is persisted but currently stamps `DEMO_ANALYST`; separate writes cannot guarantee full audit under every failure. Automatic Kafka transitions do not all create separate audit rows. Replay history/audit are in memory and success is inferred after a window without a newer DLQ entry.

## 5. Automated Verification & Enterprise Testcontainers

The test strategy incorporates two automated layers:
1. **Unit/regression tests:** Contract rules, references, classification, documents, claims, outbox, authentication and API integration.
2. **Harness suite (`FullPipelineIntegrationTest`):**
   - Spins up a real `apache/kafka:3.8.0` container via Testcontainers.
   - Feeds the full 500-record canonical dataset (`trades.jsonl`) into `trade.raw`.
   - Asserts ground truth from `expected_outcomes.csv`:
     - 453 successful/terminal parsed trades.
     - 25 duplicate records filtered out.
     - 22 malformed records routed to `deadletter.trade` with full diagnostic headers.
   - Features a live transient retry-exhaustion test that dynamically toggles `HarnessFlags.setExhaust(true)`, validates 3 exponential retries, and confirms DLQ delivery with `RETRY_COUNT=3` and `ERROR_TYPE=TRANSIENT`.

Backend `KafkaCouchDbPipelineIntegrationTests` separately covers real Kafka/CouchDB, lifecycle/idempotency/recovery, paper PDF and shared authenticated visibility.

CI runs Java 21 `mvn -B install` with Docker-backed tests and seven-day Surefire artifacts on push/pull request. The 15-minute timeout is a limit, not an observed duration. CI does not currently run frontend checks or build/publish images. No successful CI run is asserted here.
