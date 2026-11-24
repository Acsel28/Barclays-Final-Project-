# My Part: Kafka & Event Pipeline (Member 1 + Member 2) + Docker/DevOps

> **Instructions for the AI reading this:** First read `01_PROJECT_CONTEXT.md` (full project background). This file describes **only my responsibilities** and a detailed, step-by-step plan to complete them. I own BOTH Member 1 and Member 2 roles (the whole Kafka/event pipeline), and afterwards Docker/Compose/DevOps. Help me implement, explain, debug, and present this part. Give runnable code and commands, keep it simple enough for a capstone MVP, and flag anything that depends on other members' work. I am Tanay, a Computer Engineering student, so explain concepts briefly when they are new.

> **CONTRACT STATUS (v1.0 frozen):** `phase-0.md` is the binding contract. This plan predates the freeze. Where they differ, `phase-0.md` wins. Known deltas: **3** local partitions (not 6), **no retry topics** in v1 (in-process backoff 1s/2s/4s), **10** topics (no `trade.raw.retry.*`), replay goes to `originalTopic` (not always `trade.raw`), and idempotency blocks only on `COMPLETED`.

---

## 1. My scope (from the team split)

**Member 1 + 2: Kafka & Event Pipeline**
1. Set up Apache Kafka and Kafka topics.
2. Build the synthetic trade event producer.
3. Implement event publishing/consuming flow.
4. Handle retries, DLQ and replay.
5. Ensure event flow and idempotency.

**After Kafka:** Docker / Docker Compose, basic DevOps setup, deployment integration.

I do **not** own: schema validation/enrichment/STP/confirmation logic (M3), exception classification/work items (M4), CouchDB design/persistence (M5), React UI (M6). But I provide the backbone they all plug into.

## 2. What I must deliver (checklist)

- [ ] Kafka running locally (KRaft mode, Docker) with all topics created automatically
- [ ] **Event contract document** (envelope, headers, topic list, keys, schemas) shared with all members **in week 1**
- [ ] Synthetic trade producer (Java/Spring Boot or standalone CLI) generating **≥500 trades** with a labelled expected-outcome file
- [ ] Shared Kafka library/module (producer/consumer config, envelope classes, error handler, idempotency helper) that M3/M4 import
- [ ] Retry + DLQ (`deadletter.trade`) with diagnostic headers (in-process backoff in v1; no retry topics)
- [ ] Replay service (REST API + optional CLI) for controlled replay
- [ ] Idempotency design + implementation (dedupe on `messageId`)
- [ ] Observability: Kafka metrics, consumer lag, correlation IDs in logs
- [ ] `docker-compose.yml` for the whole system (Kafka, CouchDB, backend services, frontend, Kafka UI)
- [ ] Dockerfiles, `.env`, health checks, Makefile/scripts, basic CI (GitHub Actions)
- [ ] Integration test for event flow + load test with p50/p95 numbers
- [ ] Written scaling explanation (partitions, consumer groups, 1M/day, 100k/hr)
- [ ] My section of the README + engineering report + demo script

## 3. Architecture of my pipeline

```
 Producer (synthetic generator)
      │  key = tradeId, header: messageId, correlationId, eventType, schemaVersion
      ▼
 trade.raw ──► Ingestion Consumer (M3 service, uses my shared lib)
                  │ success                │ failure
                  ▼                        ▼
            trade.accepted        in-process retry 1s/2s/4s
                  │                        │ (exhausted)
                  ▼                        ▼
           trade.enriched           deadletter.trade
                  │                        │
                  ▼             Replay API (M6 button) ──► originalTopic
            stp.validated ──ok──► confirmation.generated
                  └──fail──► exception.created ─► exception.classified ─► workitem.linked
                                                └► manual.review.required
```

Retry and DLQ apply to **every** consumer stage, not only the first.

## 4. Topic design

| Topic | Producer | Consumer | Key | Partitions (local / design) | Retention |
|---|---|---|---|---|---|
| `trade.raw` | My producer, Replay | Ingestion (M3) | `tradeId` | 3 / 48 | 7d |
| `trade.accepted` | Ingestion | Enrichment | `tradeId` | 3 / 48 | 7d |
| `trade.enriched` | Enrichment | STP rules | `tradeId` | 3 / 48 | 7d |
| `stp.validated` | STP rules | Confirmation gen, Exception svc | `tradeId` | 3 / 48 | 7d |
| `confirmation.generated` | Confirmation gen | Persistence/UI feed | `tradeId` | 3 / 48 | 7d |
| `exception.created` | Exception svc (M4) | Classifier | `tradeId` | 3 / 24 | 14d |
| `exception.classified` | Classifier | Work-item linker | `tradeId` | 3 / 24 | 14d |
| `workitem.linked` | Linker | Persistence/UI | `tradeId` | 3 / 12 | 14d |
| `manual.review.required` | Classifier | UI/manual queue | `tradeId` | 3 / 12 | 14d |
| `deadletter.trade` | Error handler | Replay service | `tradeId` | 3 | 30d |

**Why key = `tradeId`:** all events for one trade land in the same partition → ordering per trade (NEW_TRADE before AMEND/CANCEL) while still scaling across trades.
**Local settings:** replication factor 1 (single broker). **Design doc:** RF=3, `min.insync.replicas=2`, `acks=all`.

## 5. Event envelope & headers (contract for everyone)

Value = the FpML-inspired JSON from the project context. Kafka **headers** carry processing metadata so payloads stay clean:

| Header | Meaning |
|---|---|
| `messageId` | Unique message id (idempotency key) |
| `correlationId` | Trace id across all stages, used in logs |
| `eventType` | NEW_TRADE, AMEND, CANCEL |
| `schemaVersion` | `capstone-fpml-json-1.0` |
| `stage` | Pipeline stage that last handled it |
| `retryCount` | Number of retries so far |
| `firstFailureTs` | ISO timestamp of first failure |
| `errorClass`, `errorMessage` | Exception class + short message |
| `originalTopic`, `originalPartition`, `originalOffset` | Where it came from (for DLQ/replay) |
| `failedByService` | Which service failed |
| `replayId`, `replayCount` | Present only on replayed messages |

Internal topics reuse the same `messageHeader` + `trade` body plus the stage's output block (e.g. `stpResult`, `exception`, `confirmation`). This is frozen in `phase-0.md` §4; a change is a version bump.

## 6. Implementation plan (phased)

### Phase 0: Contract first (days 1-2)
1. Write `docs/event-contract.md`: topic table, keys, headers, JSON examples, error/DLQ format, idempotency rule.
2. Review with M3, M4, M5, M6. Freeze v1.

### Phase 1: Kafka up locally (days 2-4)
1. Docker Compose with Kafka in **KRaft mode** (no ZooKeeper) + Kafka UI (provectus `kafka-ui`, or redpanda-console not needed).
2. `kafka-init` one-shot container (or Spring `NewTopic` beans) that creates every topic.
3. Verify with `kafka-topics.sh`, `kafka-console-producer/consumer`.

Sample compose snippet (adjust image tags to what is current):
```yaml
services:
  kafka:
    image: apache/kafka:3.8.0
    container_name: kafka
    ports: ["9092:9092"]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,INTERNAL://:29092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,INTERNAL://kafka:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1"]
      interval: 10s
      retries: 10
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    ports: ["8089:8080"]
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092
    depends_on: [kafka]
```
Containers talk via `kafka:29092`; host apps use `localhost:9092`. (Common gotcha: advertised listeners.)

### Phase 2: Shared Kafka library `capstone-events-common` (days 4-7)
A Maven/Gradle module the other members depend on:
- `TradeEnvelope`, header constants, topic-name constants (single source of truth).
- `KafkaProducerConfig`: `enable.idempotence=true`, `acks=all`, `retries`, `max.in.flight.requests.per.connection=5`, `linger.ms=5`, `compression.type=lz4`.
- `KafkaConsumerConfig`: `enable.auto.commit=false`, `AckMode.RECORD` (or MANUAL), `isolation.level=read_committed`, `auto.offset.reset=earliest`, `max.poll.records` tuned.
- `ErrorHandler` config (see Phase 4).
- `IdempotencyService` interface (see Phase 5).
- MDC filter/interceptor putting `correlationId` into logs.
- Use JSON serializer (Jackson) with `JsonDeserializer` wrapped in `ErrorHandlingDeserializer` so **malformed JSON doesn't poison the partition**.

### Phase 3: Synthetic trade producer (days 5-9)
Standalone Spring Boot app or CLI (`trade-producer`):
- Generators for FX Option (or chosen product) with Faker/own random utilities, seeded for reproducibility (`--seed 42`).
- **Scenario mix (≥500 records)**, each labelled in `expected_outcomes.csv` (`messageId, scenario, expectedOutcome, expectedExceptionCategory`):

| Scenario | Share | Expected outcome | Maps to exception category |
|---|---|---|---|
| Valid trade | ~50% | STP → confirmation | n/a |
| Missing strike / notional / premium | 8% | exception | Missing economic data |
| Unknown counterparty / instrument / jurisdiction | 8% | exception | Missing static/reference data |
| No template / template-product mismatch | 6% | exception | Template issue |
| Ineligible client/product | 6% | exception | Business rule failure |
| Enrichment timeout simulation (flag `simulateTimeout`) | 4% | retry → success or DLQ | Technical processing failure |
| Duplicate messageId | 5% | dropped as duplicate (audited) | Technical (duplicate) |
| Economic discrepancy vs counterparty view | 4% | exception | Counterparty/matching dispute |
| Malformed JSON | 4% | DLQ | Technical (parse failure) |
| Delayed event (old `createdTimestamp`) | 3% | processed, flagged SLA risk | n/a |
| Out-of-order AMEND before NEW | 2% | retry/exception | Technical |

- Modes: `--count 500`, `--rate 50/s`, `--burst 5000`, `--scenario missing_strike`, `--file trades.jsonl` (replay from file), `--loop`.
- Optional: REST endpoint `POST /producer/run` so M6's demo/UI can trigger a batch (note: UI must **not** create individual trades; triggering a synthetic batch is a demo control, not trade entry. Mention this in docs).
- Output the generated `trades.jsonl` and `expected_outcomes.csv` into `/data` for M5 and testers.

### Phase 4: Retry, DLQ (days 8-12)
Recommended approach: **Spring Kafka `DefaultErrorHandler` + `DeadLetterPublishingRecoverer`** (or `@RetryableTopic` for non-blocking retries).

Error classification:
| Error type | Action |
|---|---|
| Deserialization/malformed, schema-fatal | **No retry → DLQ immediately** |
| Business/validation failure (expected, e.g. missing strike) | **Not an error for Kafka**: M3/M4 emit exception events normally |
| Transient (timeout, DB/CouchDB 503, network) | Retry with backoff: 1s → 2s → 4s (in-process `DefaultErrorHandler`; no retry topics in v1) |
| Retries exhausted | DLQ with diagnostic headers |

Rules:
- `retryCount` header incremented; after 3 → `deadletter.trade`.
- DLQ message keeps original payload **unchanged** + diagnostic headers (§5).
- Use `ExponentialBackOff` or retry-topic delays; avoid blocking a partition for long (prefer non-blocking retries for high volume, blocking `DefaultErrorHandler` is fine for MVP and simpler to explain).
- **No silent loss**: every record ends up in exactly one of: success output topic, exception topic, DLQ. Log + count each.

### Phase 5: Idempotency (days 10-14)
Delivery is **at-least-once**, so consumers must be idempotent → "effectively-once".

- **Idempotency key:** `messageId` (+ `stage`). Business key `tradeId + eventType + version` as secondary check.
- **Producer side:** `enable.idempotence=true` prevents duplicates from producer retries. (Optional stretch: Kafka transactions for consume-process-produce, `transactional.id`.)
- **Consumer side:** before processing, `IdempotencyService.tryAcquire(messageId, stage)`:
  - Store in CouchDB (M5) as doc `_id = "idem::{stage}::{messageId}"`. A create returns **409 Conflict** if it exists → duplicate → skip + audit `DUPLICATE_IGNORED`.
  - Doc statuses: `IN_PROGRESS`, `COMPLETED`, `FAILED`. **Only `COMPLETED` blocks**; `IN_PROGRESS` and `FAILED` allow reprocessing (a crashed consumer must not cause Kafka redelivery to be dropped). Deterministic output IDs make the duplicate work harmless.
  - Alternative for quick MVP: in-memory/Redis-free `ConcurrentHashMap` + persisted fallback; but document the CouchDB approach for the scalability story.
- **Output writes** (trades, confirmations, exceptions) should be **upserts keyed by deterministic IDs** (e.g., `confirmation::{tradeId}::{version}`) so reprocessing doesn't create duplicates.
- Ordering: same key → same partition; use `eventType` + version check to reject stale amendments.

### Phase 6: Replay (days 12-16)
Replay service (Spring Boot, REST) consumed by M6's replay screen:

| Endpoint | Purpose |
|---|---|
| `GET /api/replay/dlq?status=&from=&to=&page=` | List DLQ messages (reads `deadletter.trade` + stored metadata from CouchDB) |
| `GET /api/replay/dlq/{messageId}` | View payload + diagnostic headers |
| `POST /api/replay/{messageId}` | Replay one message to its `originalTopic` (the topic the failed stage was reading) |
| `POST /api/replay/batch` | Replay by filter (error class, time window, category), with max batch size |
| `GET /api/replay/history` | Replay audit history |

Replay safety rules:
1. Only **replayable** error classes (transient/reference-data-fixed). Malformed payloads need correction first (optional "edit payload and replay" stretch).
2. Add headers `replayId`, `replayCount` (max e.g. 3), `replayedBy`, keep original `messageId`.
3. Idempotency check allows reprocessing when previous status is `FAILED`.
4. Write an **audit event** (`REPLAY_REQUESTED`, `REPLAY_PUBLISHED`) via M5's audit API and a replay-history record.
5. Rate limit batch replay (backpressure).
6. Alternative simple approach: stateless replay by **seeking consumer offsets** (`kafka-consumer-groups.sh --reset-offsets`) for dev only; document it but implement REST replay for the demo.

### Phase 7: Observability (days 14-17)
- Spring Boot Actuator + Micrometer → `/actuator/metrics`, `/actuator/prometheus`.
- Metrics: messages produced/consumed, processing latency (end-to-end from `createdTimestamp`), retry count, DLQ count, duplicates ignored, consumer lag.
- Structured JSON logs with `correlationId`, `messageId`, `tradeId`, `stage`.
- Optional: Prometheus + Grafana containers in Compose (stretch) and Kafka UI for lag.
- **STP SLA measurement:** record `t_intake` (producer timestamp) and `t_done` (confirmation or exception recorded) → compute p50/p95; target **≤10 s**.

### Phase 8: Docker, Compose & DevOps (days 15-22, after Kafka)
**Compose services:** `kafka`, `kafka-ui`, `kafka-init`, `couchdb` (+ init script for DBs, M5), `trade-producer`, `trade-processing-service` (M3), `exception-service` (M4), `replay-service` (mine), `frontend` (M6, nginx), optional `prometheus`, `grafana`.

Tasks:
- Multi-stage **Dockerfiles** (Maven build → JRE 17 slim runtime), non-root user, healthcheck using `/actuator/health`.
- `docker-compose.yml` with `depends_on: condition: service_healthy`, named volumes, shared network, env via `.env` (`KAFKA_BOOTSTRAP`, `COUCHDB_URL`, `COUCHDB_USER`, `COUCHDB_PASSWORD`).
- Profiles: `docker compose --profile infra up` (only Kafka+CouchDB for local dev) vs `--profile full`.
- `Makefile`/scripts: `make up`, `make down`, `make topics`, `make seed`, `make load-test`, `make logs`.
- **CI (GitHub Actions):** build, unit tests, Testcontainers integration tests, build images.
- Config consistency: one `application-docker.yml` convention; secrets not committed (`.env.example`).
- Deployment doc: how to start from a clean machine in <10 minutes.

### Phase 9: Testing & performance (days 17-24)
- **Unit tests:** envelope (de)serialization, error classifier, idempotency service, retry policy.
- **Integration test (required by spec):** Testcontainers (Kafka + CouchDB) → produce valid/missing-data/malformed/duplicate trades → assert outcomes match `expected_outcomes.csv`; assert malformed → DLQ; assert replay works; assert duplicates ignored.
- **Load test:** producer at 50/s, 200/s, burst 5,000; record p50/p95 latency, throughput, consumer lag, CPU/mem. Compare to targets.
- **Chaos-lite:** stop CouchDB mid-run → retries → recovery; stop a consumer → lag grows → recovers, no loss.

## 7. Scaling & NFR explanation (for the report)

- 1,000,000/day ≈ **11.6 msg/s average**; 100,000/hour ≈ **27.8 msg/s average**. Even 10x peaks (≈300 msg/s) are comfortable for Kafka; the bottleneck is realistically CouchDB writes and enrichment lookups.
- Partitions bound consumer parallelism: 48 partitions → up to 48 consumers per group per stage. Key by `tradeId` retains ordering.
- Consumer groups per stage (`ingestion-group`, `enrichment-group`, `stp-group`, ...), independent scaling and replay.
- Backpressure: bounded `max.poll.records`, pause/resume, batch writes to CouchDB (`_bulk_docs`), concurrency per listener container.
- Reliability: RF=3, `min.insync.replicas=2`, `acks=all`, idempotent producer, manual commit after processing, DLQ.
- Local proof is on a subset; state the extrapolation limits honestly.

## 8. Interfaces and what I need from others

| From | I need | I provide |
|---|---|---|
| M3 | Their consumer/stage logic to wire onto topics; which errors are transient | Shared lib, topics, error handler, producer, test data |
| M4 | Event payload shapes for `exception.*`, `workitem.linked`, `manual.review.required` | Topics + retry/DLQ coverage for those stages |
| M5 | CouchDB URL/creds, idempotency + audit + DLQ-metadata doc APIs | Replay audit events, DLQ records, `expected_outcomes.csv`, seed trades |
| M6 | Their replay/DLQ screen needs | REST API (`/api/replay/*`) + OpenAPI spec, CORS config |

## 9. Suggested repo layout (my parts)

```
/infra
  docker-compose.yml
  .env.example
  kafka/create-topics.sh
  prometheus/ grafana/   (optional)
/libs/capstone-events-common      # envelope, configs, error handler, idempotency
/services/trade-producer          # synthetic generator
/services/replay-service          # DLQ list + replay APIs
/data/trades.jsonl  /data/expected_outcomes.csv  /data/reference/*.json
/docs/event-contract.md  /docs/kafka-design.md  /docs/scaling.md  /docs/demo-script.md
/.github/workflows/ci.yml
Makefile
```

## 10. Suggested timeline (adjust to deadline)

| Week | Focus | Exit criteria |
|---|---|---|
| 1 | Contract + Kafka + topics + shared lib skeleton | Others can publish/consume sample messages |
| 2 | Producer + scenario dataset + consumer config + retry/DLQ | 500 trades flow into `trade.raw`; malformed go to DLQ |
| 3 | Idempotency + replay API + metrics | Duplicates ignored; replay from DLQ works end-to-end |
| 4 | Full Docker Compose + CI + integration tests | `docker compose up` runs whole system |
| 5 | Load test, scaling doc, demo script, polish | p50/p95 numbers, report section, rehearsed demo |

## 11. Demo script (my portion)

1. `docker compose up` → show Kafka UI with all topics.
2. Run producer: 500 mixed trades → watch topics fill and lag drain.
3. Show a **duplicate** message ignored (audit event).
4. Show a **malformed** message in `deadletter.trade` with diagnostic headers.
5. Show a **transient failure** (stop CouchDB) → retries → recovery.
6. Fix cause → **replay** from DLQ (UI button / API) → message processed; show replay audit entry.
7. Show metrics: p50/p95 end-to-end latency, throughput, DLQ count, lag.
8. Explain scaling to 1M/day.

## 12. Risks & mitigations

| Risk | Mitigation |
|---|---|
| Others block on my contract | Freeze v1 contract in week 1; ship a stub producer + shared lib early |
| Advertised-listener/networking issues in Docker | Two listeners (host + internal), documented |
| Poison messages stall consumers | `ErrorHandlingDeserializer` + immediate DLQ for non-retryable |
| Duplicate side effects on replay | Deterministic IDs + idempotency statuses |
| Local resource limits (RAM) | Single broker, small heap (`KAFKA_HEAP_OPTS`), profiles for partial stacks |
| Scope creep (exactly-once, Prometheus) | Treat as stretch; MVP = at-least-once + idempotent consumers |

## 13. Key design decisions to state in the report

1. Kafka (KRaft) over RabbitMQ/Pulsar → replay + durable log.
2. Key by `tradeId` → per-trade ordering.
3. At-least-once + idempotent consumers (effectively-once) over full exactly-once transactions (stretch).
4. Business failures become **domain events**, technical failures become **retry → DLQ**.
5. Non-blocking retry topics (design) vs blocking retries (MVP simplicity).
6. DLQ keeps the original payload untouched; diagnostics in headers.

## 14. Prompts I can use with an AI after sharing both files

- "Create the full `docker-compose.yml` with Kafka (KRaft), Kafka UI, topic init, and CouchDB, with health checks."
- "Write the Spring Boot `capstone-events-common` module: producer/consumer config, envelope, DefaultErrorHandler with DLQ and backoff."
- "Write the synthetic FX Option trade generator with the scenario mix in §6 Phase 3 and an expected_outcomes.csv."
- "Implement the `IdempotencyService` backed by CouchDB with 409-conflict handling and FAILED-status reprocessing."
- "Implement the replay REST API (§6 Phase 6) with audit events and replay limits."
- "Write a Testcontainers integration test that checks outcomes against expected_outcomes.csv."
- "Write the Dockerfile (multi-stage) and GitHub Actions workflow for my services."
- "Help me write the scaling section of the engineering report using the numbers in §7."
- "Quiz me / help me prepare to explain my Kafka design in the viva/demo."
