# Production Scaling, Partitioning & Operational Strategy

This document details the production scaling architecture, partition topology, sizing calculations, failure domain isolation, and operational trade-offs for the Barclays Trade Confirmation & Exception Management platform. The Phase 7 figures below are historical harness measurements, not evidence of present backend capacity. Production topologies and retry-topic options are future design considerations, not deployed infrastructure.

---

## 1. Verified Benchmark Baseline (Phase 7)

The recorded Phase 7 harness results (`docs/phase-7-results.md`) measure producer-call throughput and delivery-to-parse latency. They exclude confirmation/exception persistence and cannot size the full backend:

| Metric | Measured Baseline | Conditions |
|---|---|---|
| **Steady-State Throughput** | **49.7 msg/sec** (configured 50/s) | 500 VALID trades, rate=50/s, send window=10.1s |
| **End-to-End Latency (p50)** | **10.4 ms** | Producer send timestamp to Ingestion parse success |
| **End-to-End Latency (p95)** | **16.4 ms** | Historical p95 only; no p99 bound established here |
| **Idempotency Gate Accuracy** | **100% duplicate suppression** | 500 / 500 duplicate messageIds dropped in second pass |
| **Permanent Exception Handling** | **100% zero-retry DLQ routing** | 20 / 20 MALFORMED records dead-lettered immediately with `reason=PERMANENT` |
| **Transient Retry Reliability** | **0% DLQ on transient recovery** | 60 / 60 `SIMULATE_TIMEOUT` retried once and succeeded without DLQ leakage |
| **Head-of-Line Blocking Impact** | **p95 = 7.0 s @ 20 msg/s** vs **p95 = 2.70 s @ 3 msg/s** | Demonstrates partition blocking during sequential 1s backoff |

---

## 2. Partition Strategy & Key Design

### 2.1 Partition Key Selection: `tradeId`
- **Contract Rule (§6):** Kafka records on business topics (`trade.raw`, `trade.accepted`, `trade.enriched`, `stp.validated`) are partitioned strictly by **`tradeId`**.
- **Exception Fallback:** For unparseable JSON payloads where `tradeId` cannot be extracted, the producer falls back to `messageId` as the key (e.g. `Scenario.MALFORMED`).

### 2.2 Strict Per-Trade Ordering & Out-of-Order Mitigations
- Lifecycle events use `NEW_TRADE`, `AMEND`, `CANCEL`; Kafka ordering is per partition, not a global timestamp-order guarantee.
- Partitioning by `tradeId` guarantees that all state transitions for a given trade are routed to the **same partition**, preserving Kafka's per-partition FIFO ordering.
- **Out-of-order lifecycle events** (such as `OUT_OF_ORDER_AMEND`, where version 2 arrives before version 1):
  - Ingestion rejects incompatible versions or missing ancestor state as permanent ingestion failures routed to DLQ. It does not automatically create a business exception for every lifecycle conflict.

### 2.3 Partition Count Calculation for 10,000 msg/s

The heading describes a hypothetical stretch workload, not the project's requirement. Actual targets are **1,000,000/day** (11.57/s average) and **100,000/hour** (27.78/s). No present full-pipeline capacity is established by the old 49.7/s producer/harness measurement.

1. **Measure real service demand:** time first backend intake through persisted confirmation/exception, and separately measure raw-topic backlog and committed-offset lag. The backend timer excludes wait before intake.
2. **Size empirically:** estimate partitions from measured sustainable per-consumer throughput and workload-specific headroom. Do not invert a median end-to-end latency to claim per-thread capacity; asynchronous waits, database contention and retries matter.
3. **Current topology:** all ten topics default to **3 partitions**, replication factor **1**, one broker and one CouchDB instance. Seven business consumer groups run within one backend with default concurrency **3**. Adding replicas beyond available partitions does not add active consumers per group. Multi-broker RF=3 and additional partitions are untested future options, not a chosen production size.

`seed-loader.py --rate-test --rate 30 --fresh-run` is the full-backend paced-load path.

---

## 3. Transient Retries & Head-of-Line Blocking Isolation

### 3.1 The Head-of-Line Problem with `DefaultErrorHandler`
- As measured in Phase 7, when transient errors occur (such as downstream service timeouts or DB lock contention), Spring Kafka's `DefaultErrorHandler` retries locally on the consumer thread using exponential backoff (1s, 2s, 4s).
- During this 7s backoff window, the consumer thread pauses partition consumption (`SeekUtils.seekOrRecover`).

### 3.2 Production Remedy: Non-Blocking Retry Topics
To achieve high-throughput resilience without partition stalling, enterprise production should adopt **non-blocking retry topics**:

```
+---------------+
|   trade.raw   | ---> Consumer (Attempt 1)
+---------------+          |
                           | Transient Failure
                           v
              +--------------------------+
              |   trade.raw.retry-1s     | ---> Retry Consumer 1 (delay 1s)
              +--------------------------+          |
                                                    | Transient Failure
                                                    v
                                       +--------------------------+
                                       |   trade.raw.retry-2s     | ---> Retry Consumer 2 (delay 2s)
                                       +--------------------------+          |
                                                                             | Transient Failure
                                                                             v
                                                                +--------------------------+
                                                                |   trade.raw.retry-4s     |
                                                                +--------------------------+
                                                                             |
                                                                             | Max Exhausted (3)
                                                                             v
                                                                +--------------------------+
                                                                |     deadletter.trade     |
                                                                +--------------------------+
```

- **Potential benefits and limits (not implemented):**
  - Retry topics could separate failed deliveries from normal consumption, but would add topics, coordination and lifecycle-ordering risks.
  - The current v1 uses blocking retries and has no retry-topic services.
  - No zero-wait or fixed p95 guarantee follows from this design; measure it before adoption.

---

## 4. Consumer Group Sizing & Scaling Limits

### 4.1 Sizing Equation
- **Max Active Consumers per Group:** Constrained by partition count ($N_{\text{consumers}} \le N_{\text{partitions}}$).
- **Concurrency Setting:** `factory.setConcurrency(C)` creates $C$ consumer threads per replica.
  - If a service replica runs with concurrency 3, and a topic has 12 partitions:
    $$\text{Optimal Replicas} = \frac{12}{3} = 4\text{ pods}$$
  - Running a 5th pod results in idle consumer threads with zero partition assignments.

### 4.2 Rebalance Mitigation
- In high-throughput Kafka deployments, stop-the-world partition rebalances can trigger cascading consumer lag.
- **Future tuning examples, not enforced deployment settings:**
  - `partition.assignment.strategy`: `org.apache.kafka.clients.consumer.CooperativeStickyAssignor` (migrates only affected partitions rather than revoking all).
  - `max.poll.interval.ms`: 300,000 ms (5 minutes) to accommodate transient downstream pauses without triggering accidental group ejection.
  - `session.timeout.ms`: 45,000 ms; `heartbeat.interval.ms`: 15,000 ms.

---

## 5. Storage Tiering & State Persistence (CouchDB vs Redis)

| Capability | In-Memory (Harness / Replay) | CouchDB (Current Backend) | Redis (Future Option Only) |
|---|---|---|---|
| **Primary Role** | Harness dedupe; replay history/audit and DLQ projection | Trades, confirmations, exceptions, work items, references, workflow audit and persistent stage claims | Not installed or used |
| **Write Latency** | Not measured here | Workload-specific; HTTP bulk latency is per request, not per document | Not measured |
| **Query Pattern** | Process-local state | Point/revision-aware writes, keyed `_all_docs`, `_changes`; some API/analytics full-collection reads | No implementation |
| **TTL Expiration** | State lost on restart | Lease expiry is checked by application logic; compaction is not TTL | No implementation |
| **High Availability** | None | Single-node local deployment; no failover evidence | No implementation |

**Architecture Decision:**
- The backend's existing persistent `messageId` + stage claims use leases, ownership/fencing and CouchDB revisions. Unchanged business `tradeId`/version/terms reconcile even with a different message ID; legitimate AMEND/CANCEL and controlled retries remain distinct.
- Normal dataset reruns retain payloads/IDs; `--fresh-run` deliberately creates new workload identities. Different business trade IDs are not merged by economic similarity.
- Outbox intents are durable with trade state. Keyed reference reads, conditional claim writes, bounded idempotency coalescing (default 2 ms), batched publication marking and 250 ms polling reduce redundant I/O while retaining per-document success checks and acknowledgement ordering.
- There is no Redis L1 filter or cross-document/Kafka atomic transaction. Replay audit/history remain in memory; workflow audit is stored separately and not guaranteed for every automatic Kafka transition.


---

## 6. Integration Test Suite Scope & CI Considerations

- **Harness tests:** `FullPipelineIntegrationTest` uses Kafka Testcontainers and the producer's separate 500-record `trades.jsonl`/`expected_outcomes.csv`. It validates parse, duplicate and technical retry/DLQ behaviour, not CouchDB confirmation persistence.
- **Backend tests:** `KafkaCouchDbPipelineIntegrationTests` uses disposable Kafka and CouchDB, covering persisted outcomes, business duplicates, claim races/recovery, lifecycle events, compliance routing, both confirmation methods, PDF and real HTTP session/shared-visibility checks. `SecurityTests` and replay `ReplaySecurityTest` cover session/role/CSRF restrictions. Test definitions are not claims that a particular CI run passed.
- **CI:** `.github/workflows/ci.yml` runs on push/pull request, uses Temurin Java 21 and `mvn -B install`, with `DOCKER_HOST=unix:///var/run/docker.sock`, `DOCKER_API_VERSION=1.44` and a 15-minute job timeout. Surefire reports are uploaded even after failures and retained seven days. There is no guaranteed runtime/non-flakiness, frontend job or Docker-image publication step.
- **Separate frontend/script checks:** `npm run build`, `npm run test:api`, and `python scripts/test_seed_loader.py`. No full browser test or current throughput result is implied by CI configuration.
