# Kafka Backend Integration — Technical Handover

**Repository:** Barclays Trade Confirmation and Exception Management Platform
**Branch examined:** `kafka-backend-integration`
**Implementation baseline:** Phase 5 commit `043c7bd` (`Add integrated Kafka deployment and operational documentation`)
**Contract reference:** [`phase-0.md`](phase-0.md), which still labels v1.0 as a draft and identifies downstream exception schemas as proposed.

This document describes the behavior found in source at the implementation baseline. It distinguishes implemented code from the draft contract, illustrative examples, and any formal approvals that remain outstanding.

## 1. Executive Overview

The application manages trades from intake through enrichment, straight-through processing (STP), confirmation generation, or exception handling and operations work-item creation. Before Kafka integration, the backend accepted a REST `TradeRequest` and ran the processing path synchronously in `TradeService.process()`.

Kafka was added to separate the processing stages into independently consuming groups while retaining CouchDB as the business persistence system. The backend's listeners orchestrate the existing business rules and repositories. For new event-driven processing, the pipeline now uses `trade.raw`, then emits stage events through Kafka. Persistent idempotency records, document revision checks, embedded output intents, bounded retries and a dead-letter topic address redelivery and partial publication failures.

The original REST path remains present and synchronous for compatibility. The Kafka path is a separate intake path and does not invoke `TradeService.process()`. The checked-in frontend's submit form still calls the REST endpoint; it has not been changed to submit through the producer or Kafka. The producer service and the five-scenario Phase 5 script provide the Kafka intake/demo path.

Delivered capabilities include:

- Framework-neutral event DTOs and topic/header/stage constants shared by Java 17 and Java 21 modules.
- Backend consumers for ingestion, enrichment, STP, confirmation, exception creation, exception classification and work-item linking.
- A conditional `manual.review.required` side event driven by the existing compliance classification rule.
- Persistent CouchDB-backed idempotency claims and per-stage lease/fencing metadata.
- Outbox intents embedded in trade documents, with asynchronous publication and restart scanning.
- NEW, AMEND and CANCEL lifecycle handling on Kafka-originated trades, including version snapshots and confirmation reconciliation.
- Local Docker Compose deployment, create-if-missing Kafka topic and CouchDB database initialization, readiness probes and a runnable demo.

This is a local/capstone deployment, not a production certification or high-availability design.

## 2. Original System vs Integrated Architecture

### Original synchronous system

`TradeController.submit()` receives `POST /api/v1/trades` and calls `TradeService.process()`. That method checks for an existing trade ID, maps the request to the legacy backend model, calls `ValidationService`, then `EnrichmentService` and `StpValidationService`. A failed path persists an exception and work item and records audit. A passing path saves STP status, generates a confirmation, saves the terminal trade status and records audit. These calls are synchronous in one request, but the CouchDB operations are multiple HTTP document writes, not a transaction.

### Integrated Kafka system

The Kafka listeners live in the existing Spring Boot backend on port 8080. The consumer groups run as parts of that application; they are not seven additional backend microservices. Each stage stores its business state through existing backend repositories/services and records its outgoing Kafka message as a pending intent. `TradeAcceptedOutboxPublisher` scans the `trades` database and publishes pending intents to the configured topics.

```mermaid
flowchart LR
  Frontend[React / Vite<br/>host process] -->|existing REST reads and submit| API[Spring Boot backend<br/>port 8080]
  UIProducer[trade-producer<br/>port 8090 or CLI] -->|trade.raw, key tradeId| RAW[(Kafka trade.raw)]
  Replay[replay-service<br/>port 8085] -->|replay to original topic| RAW
  RAW --> I[Backend ingestion-group]
  I -->|trade + pending accepted intent| DB[(CouchDB)]
  DB --> PUB[Backend embedded outbox publisher]
  PUB --> ACCEPTED[(trade.accepted)] --> E[Backend enrichment-group]
  E -->|enrichment + intent| DB
  DB --> PUB
  PUB --> ENRICHED[(trade.enriched)] --> S[Backend stp-group]
  S -->|STP result + intent| DB
  DB --> PUB
  PUB --> STP[(stp.validated)]
  STP -->|PASS| C[Backend confirmation-group]
  C -->|confirmation + intent| DB
  STP -->|FAIL| X[Backend exception-group]
  X -->|exception + intent| DB
  X --> CLASS[Backend classification-group]
  CLASS -->|classification + intent| DB
  CLASS -->|COMPLIANCE_REVIEW only| MR[(manual.review.required)]
  CLASS --> WI[Backend workitem-group]
  WI -->|work item/link + intent| DB
  DB --> PUB
  PUB --> CNF[(confirmation.generated)]
  PUB --> EXC[(exception.created)]
  PUB --> ECLASS[(exception.classified)]
  PUB --> WILINK[(workitem.linked)]
  PUB --> MR
  API <-->|business documents and reads| DB
  anyStage[Backend consumer error handler] --> DLQ[(deadletter.trade)]
  DLQ --> Replay
```

### Component responsibilities

| Component | Actual responsibility |
| --- | --- |
| Spring Boot backend | Existing REST APIs, business services, all seven Kafka business consumer groups, CouchDB repositories, persistent idempotency and the embedded outbox publisher. Boot 4.1.2 / Java 21. |
| Kafka broker | Local Apache Kafka 3.8.0 KRaft broker; event transport, topic retention and partition ordering by key. |
| CouchDB | Existing business databases plus `idempotency`; trades remain the authoritative owner for lifecycle state and embedded outbox intents. |
| `capstone-events-contract` | Plain Java DTOs and constants with Java 17 target bytecode; shared by services without imposing a Spring Kafka runtime. |
| `capstone-events-common` | Spring/Kafka adapters, error handling, header/logging helpers and an in-memory idempotency example used by Boot 3.3.5 producer/harness/replay modules. The Boot 4 backend uses its own configuration and persistent idempotency implementation. |
| Trade producer | Independent Boot 3.3.5 / Java 17 API and CLI for sending generated or JSONL events to `trade.raw`. It is a demo/producer utility, not the backend's REST trade API. |
| Replay service | Independent Boot 3.3.5 / Java 17 service indexing `deadletter.trade` in memory and replaying eligible messages to their original topic. |
| DLQ harness | Optional test/demo application with a separate group that simulates failures and retry/DLQ handling. It is not a business-processing dependency. |
| Frontend | React/TypeScript/Vite host application. It reads backend APIs and its current submit component calls the synchronous REST trade endpoint. It is not containerized in the integrated Compose file. |

The root Maven reactor contains six listed modules under the `capstone-parent` aggregator: the contract library, common library, producer, DLQ harness, replay service and backend. These are seven build reactor projects when the root `capstone-parent` aggregator itself is counted. Only backend, producer, replay, and optionally the DLQ harness are runtime processes; the two libraries and parent are not deployed containers.

## 3. Phase-by-Phase Implementation

### Phase 1 — Shared Event Contracts

`libs/capstone-events-contract` owns `Topics`, `EventHeaders`, `Stages`, `EventType`, `MessageHeader`, and the event records in `com.capstone.events.model`. `TradeMessage.Trade.version` serializes as JSON `version`; it is not renamed to `tradeVersion` on the trade wire object. Its economics use `BigDecimal`, and dates use `LocalDate`.

The module POM sets compiler release 17; the Phase 1 compatibility verification inspected compiled contract class files and confirmed Java 17 major version 61. The contract is a plain Java artifact with Jackson/Jackson Java-time support for its records and test-scoped test libraries. It has no Spring Boot, Spring Kafka, Kafka client, Micrometer, or logging runtime dependency. Phase 1 introduced it separately from `capstone-events-common`, so Java 17 and Java 21 services can consume the same DTO/constants artifact.

Topics, header names and stages are constants in the contract. Header metadata and message body are both validated at listener boundaries. The input `TradeMessage.MessageHeader` contains `messageId`, `correlationId`, `eventType`, `schemaVersion`, and `createdTimestamp`. Later typed event headers generally contain message ID, correlation ID, schema version and timestamp; `eventType` is preserved as a Kafka header. The Kafka `stage` is also a header, not a field in the trade DTO.

### Phase 2 — Kafka Ingestion and Reliability Foundation

#### Phase 2A — Maven and Kafka configuration

Commit `18322e9` integrated the backend POM into the root Maven reactor, added the contract artifact dependency and Spring Boot-managed Kafka dependency, and added the minimal Kafka configuration. The backend remains Boot 4.1.2 / Java 21. `spring.kafka` uses `StringSerializer`/`StringDeserializer`; JSON is parsed explicitly by listeners, avoiding arbitrary Kafka type-header deserialization. Auto-commit is off and the listener acknowledgment mode is `manual_immediate`.

#### Phase 2B-1 — Ingestion boundary

Commit `0303977` added `TradeMessageMapper` and `TradeIngestionService` as an ingestion-only boundary. The mapper checks required envelope and structural trade fields, requires a nonblank trade ID and an explicit version, requires NEW version 1, and rejects null party entries rather than silently dropping them. It maps the exact contract terms to `Trade.contractTradeDetails` and also creates a legacy `Double` projection in `tradeDetails` for old readers. The projection is not the canonical Kafka financial representation.

The separate REST method remains `TradeService.process()` and is not routed through this ingestion boundary. In the later lifecycle implementation, `TradeIngestionService.ingestKafka(...)` gained the event-specific NEW/AMEND/CANCEL semantics described in Phase 4.

#### Phase 2B-2 — Persistent idempotency

Commit `55b8b13` added `IdempotencyRecord`, `IdempotencyRepository`, `CouchDbIdempotencyRepository` and `IdempotencyService`. The record ID is `idem::{stage}::{messageId}` in the dedicated `idempotency` database. The record stores state (`IN_PROGRESS`, `COMPLETED`, `FAILED`), payload hash, owner ID, lease expiry, attempt count, fencing token, timestamps and diagnostic.

Claims are acquired/reclaimed by reading the latest record and saving with its current CouchDB `_rev`; an HTTP 409 triggers a bounded reread and state reconciliation. A claim increments attempts and fencing token on initial acquisition/reacquisition. A payload hash mismatch is a permanent identity conflict. Active `IN_PROGRESS` is reported as in progress, not as completed. `renew`, `complete`, and `fail` require the live owner, token, matching hash and live lease. Default lease duration is 60 seconds, configured by `IDEMPOTENCY_LEASE_DURATION`.

`IdempotencyLeaseHeartbeat` renews at roughly one third of the lease interval and exposes a guard checked before persistence. Business records also carry stage-specific fencing metadata where applicable. The idempotency record alone does not fence writes to other CouchDB documents; each business service must verify its lease and stored fence/status/revision as part of its own persistence coordination.

#### Phase 2B-3 — `trade.raw` ingestion, outbox and DLQ

Commit `85cbb4c` added the first complete raw-ingestion path. `TradeRawIngestionListener` consumes `trade.raw` in `ingestion-group`, parses the String value, validates the event and required metadata headers, checks key/body trade ID, hashes the original UTF-8 payload with SHA-256, claims `INGESTION`, and calls `TradeIngestionService`. It does not call the full REST `TradeService.process()` workflow. A successful NEW event persists the trade and `trade.accepted` intent in one create-only trade-document write. A duplicate trade ID cannot overwrite the existing trade.

The listener acknowledges only after durable trade/outbox processing and idempotency completion, or a previously completed duplicate. Active claims, transient repository failures and retryable CAS contention are thrown back to the listener error handler. Permanent input faults and conflicts are routed to the DLQ after no retry or bounded retry as configured.

`TradeAcceptedOutboxPublisher` polls CouchDB pages using a batch limit and cursor, sends each pending intent synchronously to Kafka, then marks that intent published with a revision-safe update. A send may have succeeded even if the subsequent state update fails, so publication is at least once. A restart can scan persisted pending intents again. Phase 2B-3's later correction preserves the first processing failure time across retry attempts; `firstFailureTs` is not replaced by the final recovery time.

### Phase 3 — Business Processing Pipeline

All business listeners are components inside the existing backend. They use distinct consumer groups and the persistent idempotency service. The downstream service boundary validates record body, Kafka headers, topic key and required state before applying stage behavior. Each output intent uses `tradeId` as Kafka key and is persisted before publication.

| Stage | Input / group | Listener and stage coordinator | Business service | Durable result and output | Focused test references |
| --- | --- | --- | --- | --- | --- |
| 3A Enrichment | `trade.accepted` / `enrichment-group` | `TradeAcceptedEnrichmentListener`, `TradeEnrichmentService` | `EnrichmentService.enrichContract(...)` | Adds enrichment issues/fence/hash and `trade.enriched` intent to the existing trade document. | `TradeAcceptedEnrichmentListenerTests`, `TradeEnrichmentServiceTests`, `TradeEnrichedOutboxFactoryTests` |
| 3B STP | `trade.enriched` / `stp-group` | `TradeEnrichedStpValidationListener`, `TradeStpValidationService` | `StpValidationService.validateContract(...)` | Stores PASS/FAIL and reasons plus `stp.validated` intent in the trade. | `TradeEnrichedStpValidationListenerTests`, `TradeStpValidationServiceTests`, `TradeStpValidatedOutboxFactoryTests` |
| 3C Confirmation | `stp.validated` / `confirmation-group` | `TradeConfirmationListener`, `TradeDecisionStageService.confirm(...)` | `ConfirmationService.generateForKafka(...)` | Creates deterministic confirmation document, trade reference/status and `confirmation.generated` intent. PASS only. | `TradeDecisionListenerTests`, `TradeDecisionStageServiceTests`, `ConfirmationKafkaGenerationTests`, `ConfirmationCanonicalPdfTests` |
| 3D Exception | `stp.validated` / `exception-group` | `TradeExceptionCreationListener`, `TradeDecisionStageService.createException(...)` | `ExceptionService.createForKafka(...)` | Creates deterministic exception, trade reference/status and `exception.created` intent. FAIL only. | `TradeDecisionListenerTests`, `TradeDecisionStageServiceTests`, `ExceptionKafkaCreationTests`, `ExceptionCreatedSerializationTests` |
| 3E Classification | `exception.created` / `classification-group` | `ExceptionClassificationListener`, `ExceptionPipelineStageService.classify(...)` | `ExceptionService.classifyForKafka(...)` and existing classification rules | Updates internal category/queue/action/priority and source reason details; persists `exception.classified` intent in trade doc. | `ExceptionDownstreamListenerTests`, `ExceptionPipelineBusinessTests`, `ExceptionPipelineEventValidatorTests`, `ExceptionPipelineStageServiceTests` |
| 3F Work-item linking | `exception.classified` / `workitem-group` | `WorkItemLinkingListener`, `ExceptionPipelineStageService.linkWorkItem(...)` | `WorkItemService.createForKafka(...)` | Creates or reconciles deterministic work item, links exception, and persists `workitem.linked` intent. | `ExceptionDownstreamListenerTests`, `ExceptionPipelineBusinessTests`, `ExceptionPipelineStageServiceTests` |
| 3G Manual review | Side event from work-item stage | No consumer | Existing `COMPLIANCE_REVIEW` category test | Adds deterministic `manual.review.required` intent alongside work-item output. Does not create an additional work item. | `ExceptionDownstreamListenerTests`, `ExceptionPipelineOutboxFactoryTests` |

#### 3A — Enrichment

`TradeAcceptedEnrichmentListener` validates `trade.accepted`, computes the input payload hash and claims `ENRICHMENT`. `TradeEnrichmentService` calls `EnrichmentService.enrichContract()` on the phase-0 DTO, so this path reads parties/product/non-economic terms without projecting financial decimals into legacy doubles. Current MVP enrichment checks the supported counterparty IDs (`PTY-CP-101` through `103`), product `FX_OPTION`, and template `FX_OPTION_STANDARD`. It records a result with `counterpartyId`, `templateId`, `successful` and `issues`.

The `TradeEnrichedOutboxFactory` serializes `TradeEnrichedMessage` with the original trade contract and enrichment result. The trade document is reread and compared against canonical terms, message metadata and deterministic event content. Revisions are retried only up to a bounded count, then surfaced as transient failure. `trade.enriched` is emitted from the embedded outbox.

#### 3B — STP validation

`TradeEnrichedStpValidationListener` consumes the enriched DTO, validates its stage header and key, and claims `STP_VALIDATION`. `TradeStpValidationService` invokes `StpValidationService.validateContract()`. The existing rules return FAIL with enrichment issues if enrichment was unsuccessful; otherwise confirmation method must be `ELECTRONIC` for PASS. It stores an approval boolean and issue list on the trade, then creates the `stp.validated` intent in that same trade document. The factory maps text-only service reasons to `STP_VALIDATION_FAILED` reason codes and emits an empty reason list for PASS.

For failed STP, the trade stays `ENRICHED` until the exception stage owns the later status transition. STP does not itself create exceptions or work items.

#### 3C — Confirmation generation

`TradeConfirmationListener` accepts only STP PASS records. `TradeDecisionStageService.confirm()` verifies the stored trade version, terms, STP result and the persisted `stp.validated` intent. `ConfirmationService.generateForKafka()` uses the canonical contract terms and deterministic ID `CNF-{tradeId}-{version}`. The confirmation document stores a contract terms snapshot and exact decimal shadow. The output intent is attached to the trade document with the terminal trade status. If that deterministic confirmation already exists, its relationship, template and snapshot are verified instead of generating another business document. The service can regenerate a PDF document from the persisted confirmation/trade snapshot through the existing confirmation document endpoint; PDF bytes are generated for download rather than treated as a cross-document transaction.

After the new confirmation and outbox intent are durable, the repository marks older generated Kafka confirmation documents `SUPERSEDED`. If a later version fails STP, the older confirmation remains generated because superseding is tied to successful confirmation, not amendment receipt.

#### 3D — Exception creation

`TradeExceptionCreationListener` accepts only STP FAIL records. The decision stage verifies the event matches the stored contract trade and STP intent. `ExceptionService.createForKafka()` uses existing reason classification to choose the internal category and deterministic ID `EXC-{tradeId}-{tradeVersion}-{wireCategory}`. It creates an exception document with evidence, category, trade/version and deterministic content validation. `ExceptionCreatedOutboxFactory` builds the proposed wire event and embeds the outbox intent in the trade document. This stage does not create a work item; classification and linking follow in separate groups.

The exception wire category mapping is centralized in `ExceptionCategoryWireMapper`: `MISSING_STATIC_REFERENCE_DATA` becomes `MISSING_REFERENCE_DATA`; exact existing contract category names are used where available; `INVALID_TRADE_DATA`, `PROCESSING_DELAY`, `CURRENCY_AMOUNT_DISCREPANCY`, `DOCUMENTATION_ISSUE`, `COMPLIANCE_REVIEW` and `WORKFLOW_INCONSISTENCY` use the existing generic `BUSINESS_RULE_FAILURE` wire category while retaining the internal category in the `details` diagnostic prefix. This is implemented against a proposed schema and is not formal team approval.

#### 3E — Exception classification

`ExceptionClassificationListener` consumes `exception.created` and claims `CLASSIFICATION`. The stage service checks event details against the persisted exception evidence and applies `ExceptionService.classify()` to the exact internal evidence rather than classifying the generic wire fallback. `ExceptionService.classifyForKafka()` sets the internal source reason code/details, owner queue, recommended action and priority, with payload hash/fencing checks and revision retries. A deterministic `exception.classified` intent is then added to the trade's outbox. This listener does not create a work item.

Current classification conditions include compliance/review flag, technical processing failure, delay/overdue, workflow inconsistency, amount/currency discrepancy, invalid terms, template, documentation, reference/counterparty and missing required data. The actual rule ordering and action/queue mapping are in `ExceptionService.classify()` and should be checked there before changing policy.

#### 3F — Work-item linking

`WorkItemLinkingListener` consumes `exception.classified` and claims `WORKITEM_LINKING`. It verifies the event's classification fields against the persisted exception, then calls `WorkItemService.createForKafka()`. Kafka work-item IDs are deterministic `WI-{exceptionId}`. Existing work items are checked for matching exception/trade relationships and payload hash; an existing item's title, assignment, status, comments or other fields are not overwritten. The exception is linked with revision-safe update, and `workitem.linked` is stored as a pending trade outbox intent.

Work item creation and exception linkage are separate CouchDB writes; if the process fails between them, deterministic IDs and relationship reconciliation are the recovery mechanism, not a multi-document transaction.

#### 3G — Manual review side event

The current manual-review trigger is not an invented numeric threshold: `ExceptionPipelineStageService.linkWorkItem()` checks whether the persisted internal category is exactly `COMPLIANCE_REVIEW`. When true, the same stage persists an additional deterministic `MR-{exceptionId}` `manual.review.required` event intent and includes the already-created work-item ID. It does not create a second work item and no backend listener consumes the manual-review topic. This event schema remains proposed.

## 4. Complete Kafka Event Pipeline

### PASS path

```mermaid
flowchart LR
  A[trade.raw<br/>producer/replay] --> B[ingestion-group<br/>structural mapping]
  B -->|trade.accepted| C[enrichment-group<br/>EnrichmentService]
  C -->|trade.enriched| D[stp-group<br/>StpValidationService]
  D -->|PASS| E[stp.validated]
  E --> F[confirmation-group<br/>ConfirmationService]
  F --> G[(confirmation.generated)]
  B -. durable state/outbox .-> DB[(CouchDB)]
  C -. durable state/outbox .-> DB
  D -. durable state/outbox .-> DB
  F -. confirmation and trade/outbox .-> DB
```

### FAIL path

```mermaid
flowchart LR
  A[trade.raw] --> B[ingestion-group]
  B -->|trade.accepted| C[enrichment-group]
  C -->|trade.enriched| D[stp-group]
  D -->|FAIL with reason codes/messages| E[stp.validated]
  E --> F[exception-group<br/>ExceptionService]
  F -->|exception.created| G[classification-group<br/>ExceptionService rules]
  G -->|exception.classified| H[workitem-group<br/>WorkItemService]
  H --> I[(workitem.linked)]
  G -. only category COMPLIANCE_REVIEW .-> J[(manual.review.required)]
  B -. errors .-> DLQ[(deadletter.trade)]
  C -. errors .-> DLQ
  D -. errors .-> DLQ
  F -. errors .-> DLQ
  G -. errors .-> DLQ
  H -. errors .-> DLQ
```

`manual.review.required` is a conditional side event that shares the work-item stage's durable write/retry lifecycle. It is not a separate required processing stage. A PASS event is ignored by the exception consumer and cannot produce an exception; a FAIL event is rejected by the confirmation path and cannot generate a confirmation.

### Topic inventory

The table below combines phase-0 intent with consumers/producers present in this repository. “No in-repository consumer” means the topic is published for external integration/UI/persistence use; it is not silently backed by a consumer in this backend.

| Topic | Producer in implementation | Consumer in implementation | Contract event / purpose |
| --- | --- | --- | --- |
| `trade.raw` | trade-producer, replay-service | backend `ingestion-group`; optional DLQ harness has its own group | New, amendment or cancellation input using `TradeMessage`. |
| `trade.accepted` | backend `ingestion-group` outbox | backend `enrichment-group` | Structurally accepted and persisted trade; business validation happens later. |
| `trade.enriched` | backend `enrichment-group` outbox | backend `stp-group` | Contract terms plus current enrichment outcome. |
| `stp.validated` | backend `stp-group` outbox | backend `confirmation-group` and `exception-group` | STP PASS/FAIL with reasons. |
| `confirmation.generated` | backend `confirmation-group` outbox | No in-repository consumer; external persistence/status subscribers are described by phase-0 | Confirmation result notification. |
| `exception.created` | backend `exception-group` outbox | backend `classification-group` | Proposed M4 exception event. |
| `exception.classified` | backend `classification-group` outbox | backend `workitem-group` | Proposed classification event. |
| `workitem.linked` | backend `workitem-group` outbox | No in-repository consumer; external persistence/UI subscribers are described by phase-0 | Proposed work-item relationship event. |
| `manual.review.required` | backend `workitem-group` outbox, only for `COMPLIANCE_REVIEW` | No in-repository consumer | Proposed review side event. |
| `deadletter.trade` | backend error recovery for any business consumer; harness can also publish test failures | replay-service `replay-group`; optional harness tooling | Original failed record plus frozen diagnostics and Spring DLT headers. |

The draft contract specifies three local partitions per topic, replication factor one and 7/14/30 day retention by topic class. The optional Phase 5 topic initializer creates exactly these ten topics with those settings on a single broker. The phase-0 production sizing row (48 partitions, RF 3, min ISR 2) is a design target, not the local Compose configuration.

## 5. Event Contracts and Message Structure

### Headers and keys

`tradeId` is the Kafka record key wherever the body contains it. This keeps one trade's events ordered within the partition of each topic; Kafka does not provide a global transaction/order across different topics. The raw-ingestion listener permits a missing record key when a valid body trade ID is present, but rejects a nonmatching provided key. For unparseable input the DLQ key falls back to the `messageId` header when the input record key is null.

The frozen metadata headers in `EventHeaders` are:

| Header | Meaning in implementation |
| --- | --- |
| `messageId` | Source identity retained through the pipeline and paired with stage for idempotency. |
| `correlationId` | Preserved across event records to relate stage activity. |
| `eventType` | `NEW_TRADE`, `AMEND` or `CANCEL`, describing the trade lifecycle event. Topic identifies the processing event. |
| `schemaVersion` | `capstone-fpml-json-1.0` for current contract payloads. |
| `stage` | Stage that wrote/handled the record, such as `INGESTION`, `ENRICHMENT`, `STP_VALIDATION`, `CONFIRMATION`, `EXCEPTION_CREATION`, `CLASSIFICATION`, or `WORKITEM_LINKING`. |
| `createdTimestamp` | Current code passes the original trade event timestamp through later outbox bodies/headers. `OutboxIntent.createdAt` separately records when the local intent was created. The distinction between source-event time and newly published-event time still needs formal contract clarification. |
| `simulateTimeout` | Test-only Kafka header; removed by replay. It is not a body field. |

Listeners parse body JSON as a String with the application's Jackson mapper, then validate schema, required event fields, stage headers and header/body metadata agreement. Backend consumers do not trust Kafka type headers. The raw trade body uses `version`; `tradeVersion` appears in downstream exception/work-item representations where those DTOs define an association to a trade version.

### Representative trade event

This is the phase-0 `TradeMessage` shape; financial fields are JSON numbers on the Kafka wire. Do not replace `version` with `tradeVersion`:

```json
{
  "messageHeader": {
    "messageId": "MSG-000123",
    "correlationId": "CORR-10123",
    "eventType": "NEW_TRADE",
    "schemaVersion": "capstone-fpml-json-1.0",
    "createdTimestamp": "2026-01-15T10:30:00Z"
  },
  "trade": {
    "tradeId": "TRD-10123",
    "version": 1,
    "sourceSystemTradeId": "SRC-77881",
    "productType": "FX_OPTION",
    "tradeDate": "2026-01-15",
    "effectiveDate": "2026-01-17",
    "maturityDate": "2026-04-17",
    "parties": [
      {"partyRole": "BANK", "partyId": "PTY-BANK-001"},
      {"partyRole": "COUNTERPARTY", "partyId": "PTY-CP-101"}
    ],
    "economics": {
      "notionalAmount": 1000000.000000000123,
      "notionalCurrency": "USD",
      "buySell": "BUY",
      "optionType": "CALL",
      "strike": 1.085,
      "underlier": "EUR/USD",
      "premiumAmount": 12000,
      "premiumCurrency": "USD"
    },
    "nonEconomicTerms": {
      "jurisdiction": "GENERIC",
      "confirmationMethod": "ELECTRONIC",
      "templateHint": "FX_OPTION_STANDARD"
    }
  }
}
```

Required Kafka metadata is carried in headers as well as the trade event body. The backend SHA-256 hash is over the original Kafka String encoded as UTF-8, not over a reserialized DTO. Thus payload formatting changes under a reused message ID count as a payload identity conflict.

### Actual enrichment serialization

`TradeEnrichedMessage` currently defines `enrichment` as `counterpartyId`, `templateId`, `successful`, and `issues`. This is the current DTO/factory output. The illustrative enrichment block in `phase-0.md` instead shows `counterpartyName`, `templateId`, `stpEligible` and `fieldProvenance`. These examples are not field-for-field identical; the source DTO is what this implementation serializes. Team/contract owners should reconcile the §4.1 example before treating the exact enrichment fields as frozen.

```json
{
  "messageHeader": {"messageId":"MSG-000123","correlationId":"CORR-10123","eventType":"NEW_TRADE","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},
  "trade": {"tradeId":"TRD-10123","version":1,"productType":"FX_OPTION"},
  "enrichment": {"counterpartyId":"PTY-CP-101","templateId":"FX_OPTION_STANDARD","successful":true,"issues":[]}
}
```

The shortened `trade` object above is illustrative only; the actual DTO contains the full `TradeMessage.Trade` record.

### STP and downstream contract examples

The phase-0 STP result has `status` `PASS` or `FAIL`, and `reasons` is empty for PASS. In current factory output, FAIL reasons use code `STP_VALIDATION_FAILED` and preserve the rule text in `message`:

```json
{
  "messageHeader": {"messageId":"MSG-000123","correlationId":"CORR-10123","eventType":"NEW_TRADE","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},
  "trade": {"tradeId":"TRD-10123","version":1},
  "stpResult": {"status":"FAIL","reasons":[{"code":"STP_VALIDATION_FAILED","message":"No eligible confirmation template found: NO_TEMPLATE"}]}
}
```

The following `confirmation.generated` example is the phase-0 §4.3 DTO shape. Its body has no `eventType`; event metadata is also carried in Kafka headers:

```json
{"messageHeader":{"messageId":"MSG-000123","correlationId":"CORR-10123","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},"confirmation":{"confirmationId":"CNF-TRD-10123-1","tradeId":"TRD-10123","templateId":"FX_OPTION_STANDARD","format":"HTML","status":"GENERATED"}}
```

The next four examples are the current implementation baseline for **PROPOSED** §4.4/§4.5 schemas (omitted values are illustrative):

```json
{"messageHeader":{"messageId":"MSG-000123","correlationId":"CORR-10123","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},"exception":{"exceptionId":"EXC-TRD-10123-1-TEMPLATE_ISSUE","tradeId":"TRD-10123","tradeVersion":1,"category":"TEMPLATE_ISSUE","reasonCode":"STP_VALIDATION_FAILED","details":"STP_VALIDATION_FAILED: No eligible confirmation template found: NO_TEMPLATE","sourceStage":"STP_VALIDATION","detectedAt":"2026-01-15T10:30:03Z"}}
```

```json
{"messageHeader":{"messageId":"MSG-000123","correlationId":"CORR-10123","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},"classification":{"exceptionId":"EXC-TRD-10123-1-TEMPLATE_ISSUE","tradeId":"TRD-10123","tradeVersion":1,"category":"TEMPLATE_ISSUE","reasonCode":"STP_VALIDATION_FAILED","reason":"No eligible confirmation template found: NO_TEMPLATE","details":"STP_VALIDATION_FAILED: No eligible confirmation template found: NO_TEMPLATE","ownerQueue":"TEMPLATE_MAINTENANCE","action":"Review or create the appropriate confirmation template.","priority":"MEDIUM"}}
```

```json
{"messageHeader":{"messageId":"MSG-000123","correlationId":"CORR-10123","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},"workItem":{"workItemId":"WI-EXC-TRD-10123-1-TEMPLATE_ISSUE","exceptionId":"EXC-TRD-10123-1-TEMPLATE_ISSUE","tradeId":"TRD-10123","tradeVersion":1,"ownerQueue":"TEMPLATE_MAINTENANCE","priority":"MEDIUM","status":"OPEN"}}
```

```json
{"messageHeader":{"messageId":"MSG-000123","correlationId":"CORR-10123","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},"manualReview":{"manualReviewId":"MR-EXC-TRD-10123-1-BUSINESS_RULE_FAILURE","exceptionId":"EXC-TRD-10123-1-BUSINESS_RULE_FAILURE","tradeId":"TRD-10123","tradeVersion":1,"category":"COMPLIANCE_REVIEW","reason":"Counterparty reference not found: compliance review flag","workItemId":"WI-EXC-TRD-10123-1-BUSINESS_RULE_FAILURE"}}
```

The last four examples are the current implementation baseline described in phase-0 §4.4–§4.5. `exception.created`, `exception.classified`, `workitem.linked` and `manual.review.required` are explicitly **PROPOSED**, not formally approved. `exception.created` uses the proposed six-value wire vocabulary and the mapper described above. The classification/manual-review DTOs retain internal category information as currently implemented. Contract approval and any necessary versioning remain a team responsibility.

## 6. Persistent Idempotency and Concurrency

Kafka delivery is at least once. A consumer may finish CouchDB work and crash before committing its input offset, or the broker may redeliver after a rebalance. A stable ID alone is not enough to tell whether a prior attempt used the same payload, so each processing stage claims `(messageId, stage)` with a hash of the original input payload.

```mermaid
sequenceDiagram
  participant K as Kafka record
  participant L as Backend listener
  participant I as IdempotencyService
  participant C as CouchDB idempotency DB
  participant B as Business persistence
  L->>L: SHA-256(original UTF-8 payload)
  L->>I: claim(messageId, stage, hash, ownerId)
  I->>C: read idem::{stage}::{messageId}
  alt absent or FAILED/expired
    I->>C: create/update current _rev with IN_PROGRESS + owner + lease + token+1
    C-->>I: stored _rev
    I-->>L: ACQUIRED claim/fence
    loop while processing
      L->>I: renew(claim)
      I->>C: read latest _rev, check owner/token/live lease, extend
    end
    L->>B: stage write with expected revision/state and fence checks
    L->>I: complete(claim)
    I->>C: reread, verify live ownership, CAS COMPLETED
    L->>K: manual acknowledge
  else completed same hash
    I-->>L: ALREADY_COMPLETED
    L->>K: acknowledge duplicate
  else active lease / hash conflict / CAS race
    I-->>L: IN_PROGRESS / PAYLOAD_CONFLICT / RETRYABLE_CONTENTION
    L->>K: throw; retry handler retains offset
  end
```

### State and fencing details

- **Document ID:** `idem::{stage}::{messageId}`. The repository hardcodes the dedicated CouchDB database name `idempotency`.
- **States:** `IN_PROGRESS`, `COMPLETED`, `FAILED`.
- **Initial/renewed claim:** record includes owner ID, lease expiry, attempt count, payload hash, created/updated time, current fencing token and optional diagnostic. `IN_PROGRESS` with an unexpired lease returns `IN_PROGRESS`; it is not acknowledged as a duplicate.
- **Expired or failed retry:** the service reads the latest `_rev`, checks the payload hash/status/lease and saves a new `IN_PROGRESS` record with a new owner and incremented token/attempt. A CouchDB 409 restarts the bounded read/reconcile loop; it is not treated as a successful claim.
- **Payload mismatch:** a changed payload under the same message ID + stage is a permanent `PAYLOAD_CONFLICT`.
- **Lease renewal:** `IdempotencyLeaseHeartbeat` starts with a renewal and schedules renewals during the stage. Failure/stale ownership makes the guard false; stage services assert it immediately before business writes.
- **Complete/fail:** both reread latest revision and require matching owner, token, payload hash, `IN_PROGRESS`, and a still-live lease. After lease expiration, an owner cannot revive or complete its claim. Only the live current owner may transition.
- **Business-document fencing:** idempotency CAS does not atomically lock another document. Stage services also record/check stage fencing tokens, expected payload hashes, trade status/version and deterministic record identity in the appropriate trade, confirmation, exception or work-item write. CouchDB `_rev` protects an individual document save. A multi-document workflow remains reconcilable, not transactional.

An idempotency status may be `FAILED` because a worker crashed after writing business state but before completion. Reprocessing then invokes the stage's deterministic reconciliation path: it verifies a matching persisted result/outbox intent and completes instead of creating a second logical business record. A concurrent older worker is rejected when its lease guard is stale or a larger fencing token is found at the business write boundary.

## 7. Transactional Outbox and Event Publication

Despite the shorthand “embedded transactional outbox,” the implementation is CouchDB-compatible and does **not** use a database transaction spanning a trade and Kafka. Each event intent is embedded in the authoritative trade document (`Trade.OutboxIntent`) with:

- deterministic `eventId`;
- topic and Kafka key;
- serialized JSON payload;
- frozen Kafka metadata headers;
- intent `createdAt`;
- `PENDING`/`PUBLISHED` state;
- attempt count, last diagnostic and published timestamp.

For the regular pipeline events, factory event IDs follow `{messageId}::{stage}::{topic}`. The manual-review side event uses `MR-{exceptionId}`. These are outbox intent identifiers, separate from the deterministic business IDs such as `CNF-{tradeId}-{version}` and `WI-{exceptionId}`.

Where a stage owns the trade update and its output intent, it includes both in one trade-document save. CouchDB `_rev` acts as compare-and-swap: an update with an obsolete revision returns 409, and the service rereads/reconciles the document up to a bounded number of attempts.

`TradeAcceptedOutboxPublisher.poll()` runs on a configurable schedule (default five seconds). It calls `TradeRepository.findPage(cursor, batchSize)` (default batch 100), scans each trade's pending intents and publishes an allowlisted output topic with key equal to the trade ID. The send uses `KafkaTemplate<String,String>` and waits up to the configured send timeout. Only after Kafka acknowledges does `TradeOutboxService.markPublished()` perform a CouchDB update. A publish failure leaves the intent pending and records a bounded diagnostic if CouchDB can be updated. Publisher scan failures are logged; the cursor restarts from the beginning after exhaustion, allowing pending records to be rediscovered.

### Failure boundaries and guarantees

1. **Business trade save and intent save:** in the ingestion path they are one CouchDB create-only trade document operation. A crash after it but before idempotency completion is recovered through deterministic input identity and intent matching.
2. **Kafka publish fails:** intent remains pending and later polling retries it.
3. **Kafka acknowledges, CouchDB PUBLISHED update fails:** Kafka may receive the same event again on retry/restart. The design is at least once; downstream stage idempotency and deterministic output IDs reconcile duplicates.
4. **Multiple documents in a business stage:** confirmation document/trade doc, exception/trade doc, work-item/exception/trade documents and cancellation/confirmation documents cannot commit atomically. The system uses create-only IDs, revision-safe writes and explicit reread/reconciliation, but a partial state can exist until recovery finishes.
5. **Multiple outbox publishers:** the local implementation has an in-process polling guard per application instance, not a distributed publisher lease. Multiple backend replicas can race on the same PENDING intent and publish duplicates. The published-state `_rev` write prevents a lost state update but does not guarantee one Kafka send. Downstream idempotency is required.

Therefore, there is no exactly-once Kafka publication guarantee and no cross-document CouchDB atomicity guarantee.

## 8. Trade Lifecycle

The Kafka trade wire event is `TradeMessage` with lifecycle `messageHeader.eventType` and `trade.version`.

| Event | Required version | Implemented behavior |
| --- | --- | --- |
| `NEW_TRADE` | Explicit `version: 1` | Create-only document with the trade ID as CouchDB `_id`, canonical contract terms, compatibility projection, received state, lifecycle receipt, and pending `trade.accepted` intent. Existing ID is a conflict; it is never overwritten. |
| `AMEND` | Exactly current version + 1 | Requires an existing Kafka-originated non-cancelled trade. Writes a prior term/status/message snapshot to `tradeHistory`, replaces current contract terms, keeps same trade ID, clears current-version enrichment/STP/confirmation/exception markers and adds the next accepted intent. Historical confirmation and exception documents remain in their own databases. |
| `CANCEL` | Same version as current trade | Marks the trade `CANCELLED` without incrementing version, records lifecycle receipt and reconciles generated Kafka confirmations to `CANCELLED`. The phase-0 topic list has no `trade.cancelled` event, so cancellation currently has no separate Kafka output event. |

For each lifecycle message the trade document records message ID, event type, version, original payload hash, receipt time and completion state. A same-message/same-hash replay recovers the prior result; reuse of a message ID with altered content conflicts. A stale amendment or a version gap is rejected instead of replacing newer terms. An amendment after cancellation and a distinct duplicate cancellation message are rejected. Duplicate cancellation with the same receipt can complete its outstanding confirmation reconciliation.

The confirming group compares event terms/version and persisted trade state before writing. A CANCEL event cannot create a confirmation. If cancellation races a delayed earlier PASS event, the confirmation service rereads current trade status and terms around the deterministic confirmation write; a cancelled confirmation is marked `CANCELLED`, not removed. When version N+1 successfully confirms, only then are older still-`GENERATED` confirmations changed to `SUPERSEDED`. Historical confirmation documents remain queryable; their PDF endpoint uses the stored terms snapshot.

### Financial decimal precision

The contract's economics use `BigDecimal`. Legacy REST `TradeRequest` economics use `Double`, so Kafka ingestion retains both:

- `contractTradeDetails`: canonical Kafka terms;
- `tradeDetails`: compatibility projection for legacy REST readers;
- `contractFinancialDecimals`: string shadows for `economics.notionalAmount`, `economics.strike` and `economics.premiumAmount`.

CouchDB's JSON-number round trip can pass through IEEE-754 number handling and alter long decimal values. `ExactContractDecimals` stores each non-null exact amount as `BigDecimal.toPlainString()` and restores it when `Trade.getContractTradeDetails()` or `canonicalTerms()` reads the persisted object. Historical snapshots and confirmation snapshots use the same decimal companion design. The PDF export reads the confirmation's contract snapshot and formats `BigDecimal` with `toPlainString`; the REST confirmation path remains based on its legacy terms.

The legacy projection can therefore be lossy by design, but it is not the authoritative Kafka representation. Downstream Kafka services use canonical contract terms. Unit/serialization and real CouchDB integration tests exercise high-precision values.

## 9. Exception and Work-Item Processing

STP business failures are normal `stp.validated` FAIL events with coded reasons, not poison messages. `TradeDecisionStageService.createException()` maps reason messages to the existing `ExceptionService` category selection. The first reason code is the exception's `reasonCode`; details concatenate all STP code/message pairs. Internal evidence remains in the `TradeException` document.

Internal categories in `ExceptionCategory` are:

`MISSING_ECONOMIC_DATA`, `MISSING_STATIC_REFERENCE_DATA`, `TEMPLATE_ISSUE`, `BUSINESS_RULE_FAILURE`, `TECHNICAL_PROCESSING_FAILURE`, `INVALID_TRADE_DATA`, `PROCESSING_DELAY`, `CURRENCY_AMOUNT_DISCREPANCY`, `DOCUMENTATION_ISSUE`, `COMPLIANCE_REVIEW`, `WORKFLOW_INCONSISTENCY`, and `COUNTERPARTY_MATCHING_DISPUTE`.

The proposed `exception.created` wire mapping is exact where an allowed wire value exists. The agreed mapping `MISSING_STATIC_REFERENCE_DATA → MISSING_REFERENCE_DATA` is explicit. Six internal categories without their own listed wire value map to the proposed `BUSINESS_RULE_FAILURE` value, with `Internal category=<name>;` included in `details`. The original internal enum and evidence remain on the persisted exception. The provisional mapping and the broader proposed event schemas still need team approval.

Classification chooses an owner queue, action and priority using current `ExceptionService.classify()` rules. Example: a compliance/review flag becomes category `COMPLIANCE_REVIEW`, queue `OPERATIONS_REVIEW`, HIGH priority and the compliance assessment action; it is not treated as a confirmed violation. The exception's source reason code/details remain separate fields and are also emitted in proposed classification payloads.

For Kafka events the exception ID uses the wire category suffix, so a generic wire fallback yields an ID suffix `BUSINESS_RULE_FAILURE`; the persisted internal category and details distinguish the actual classification. Work-item ID is `WI-{exceptionId}`. The Kafka linking path reconciles an existing item without overwriting operational fields. The older REST `WorkItemService.createFor()` has separate legacy ID semantics and is intentionally preserved.

The work-item stage emits `manual.review.required` only when the already-persisted internal category is `COMPLIANCE_REVIEW`, linking the review side event to the same exception and work item. There is no manual-review consumer or second work-item creation path in this repository.

## 10. Retry, Dead-Letter Queue and Replay

### Backend retry and DLQ

`KafkaIngestionConfig` uses Spring Kafka `DefaultErrorHandler`, `ExponentialBackOffWithMaxRetries(3)`, 1 second initial backoff, multiplier 2 and 4 second max. This yields bounded retries with 1/2/4 second intervals before recovery. `PermanentIngestionException` is non-retryable; transient/infrastructure failures go through retries. After recovery the handler publishes to `deadletter.trade` using a synchronous Kafka send with a 10-second wait. The original String payload and input headers are retained; frozen diagnostic headers add retry count, first failure timestamp, root error information, source topic/partition/offset, service and stage. Spring DLT diagnostic headers are added as well.

If DLQ send fails, the recoverer throws rather than acknowledging the source record. Listener methods use manual acknowledgment and acknowledge after completed idempotency plus durable result/outbox. A completed duplicate can be acknowledged because its stage already completed. A failure in a later independent group does not undo a previously committed earlier stage.

The frozen diagnostic headers are `retryCount`, `firstFailureTs`, `errorClass`, `errorMessage` (truncated to 500 characters), `errorType` (`TRANSIENT`/`PERMANENT`), `originalTopic`, `originalPartition`, `originalOffset`, `failedByService`, and `failedStage`. The backend sets `failedByService=trade-backend`; stage-specific exceptions provide `failedStage`. Spring also attaches `kafka_dlt-*` framework headers. Replay strips those framework and previous diagnostic headers, preserves business headers, and adds `replayId`, `replayCount`, and `replayedBy`.

### Replay service

The replay service indexes DLQ messages from the topic into an in-memory `DlqIndex` and exposes:

| HTTP | Endpoint | Purpose |
| --- | --- | --- |
| GET | `/api/replay/dlq?page=&size=&errorType=` | Browse indexed DLQ entries. |
| GET | `/api/replay/dlq/{messageId}` | Inspect latest retained payload/diagnostic headers. |
| POST | `/api/replay/{messageId}` | Replay one eligible event. |
| POST | `/api/replay/batch` | Replay explicit message IDs (bounded batch). |
| GET | `/api/replay/history` | Read current-process in-memory replay audit. |

Replay republishes to `originalTopic`, not always `trade.raw`, preserves the original payload and business `messageId`, strips framework DLT and prior diagnostic/retry/test headers, and adds new `replayId`, `replayCount`, `replayedBy`. It refuses permanent entries, limits replay count to three and uses a 30 second in-flight heuristic to avoid rapid repeats. Its index/history are in-memory: restart reconstructs the index by rereading retained DLQ, but replay history itself is not durable CouchDB state. The v1 poison malformed payload is not replayable.

The optional DLQ harness is a demonstration/testing aid, not the production backend's error handler. Its `harnessExhaust` and `simulateTimeout` toggles can demonstrate retry/DLQ behavior. Do not run demo/reset scripts against a shared broker unless their effects are understood.

## 11. CouchDB Data Model

All backend repositories use the shared `CouchDbRepository`, an HTTP `RestClient` wrapper. CouchDB `_id` maps through `CouchDocument.id`; `_rev` is retained and sent back on update. A stale update receives HTTP 409 and stage services reread before bounded retry.

| Database / document | Main fields and relationships | Deterministic identity / revision use |
| --- | --- | --- |
| `trades` / `Trade` | Trade identity, lifecycle metadata, canonical and compatibility terms, status, enrichment/STP fields, confirmation/exception references, fencing/hash markers, historical term snapshots, lifecycle receipts and embedded outbox array. | `_id = tradeId`. This is authoritative trade/lifecycle/outbox document. Each update includes current `_rev`; NEW is create-only. |
| `confirmations` / `Confirmation` | Confirmation/trade IDs, template, status, content, generation time, version, output format, contract terms snapshot and exact decimal strings. | Kafka ID `CNF-{tradeId}-{version}`; deterministic create conflict reread/reconcile. `_rev` guards supersede/cancel updates. |
| `exceptions` / `TradeException` | Exception/trade/version IDs, category/subcategory, original evidence/description, source reason/detail, owner/action/priority/status, linked work-item ID and stage hashes/fences. | Kafka ID `EXC-{tradeId}-{version}-{wireCategory}`. Classification/link updates use revision-safe bounded rereads. |
| `workitems` / `WorkItem` | Work-item/exception/trade IDs, title, owner queue, priority, status, link hash/fence, timestamps, assignment/resolution/comments. | Kafka ID `WI-{exceptionId}`; existing operational fields are preserved during reconciliation. |
| `idempotency` / `IdempotencyRecord` | Message ID, stage, state, payload hash, owner, lease, attempts, fencing token, timestamps and diagnostic. | `_id = idem::{stage}::{messageId}`; dedicated repository/database and CAS. |
| `audit` / `AuditEvent` | Existing REST workflow audit entries and queryable audit data. | Written through `AuditRepository`; Kafka consumer progress is represented primarily by idempotency and outbox state, not by assuming each stage writes an audit event. |
| `reference_data` | Existing database initialized for the project; current MVP enrichment checks use configured in-code sample counterparties/templates. | Database is preserved/created; it is not currently the enrichment service's reference lookup source. |

Each outbox intent is embedded on `Trade`, not stored in a separate outbox database. The deployed initializer creates missing databases only and does not install the old `database/indexes/*.json` files as design documents. Existing repository queries scan `_all_docs` pages/collections and do not require those index files for implemented flows.

## 12. Docker Deployment Guide

### Configure and validate

From repository root, copy the example and set a local password:

```sh
cp infra/.env.example infra/.env
# Edit infra/.env: replace COUCHDB_PASSWORD; set GRAFANA_PASSWORD if using observability.
docker compose --env-file infra/.env -f infra/docker-compose.yml config --quiet
```

The `.env.example` includes ports and host settings, not credentials. `infra/.env` is ignored by Git. The same CouchDB volume as `database/docker-compose.yml` is named `barclays_couchdb_data`; use the existing CouchDB credentials if that volume already exists. Compose credentials do not rotate a persisted database user's password.

### Start, inspect, stop

```sh
docker compose --env-file infra/.env -f infra/docker-compose.yml up --build -d
docker compose --env-file infra/.env -f infra/docker-compose.yml ps
curl -fsS http://localhost:8080/actuator/health/liveness
curl -fsS http://localhost:8080/actuator/health/readiness
docker compose --env-file infra/.env -f infra/docker-compose.yml logs -f backend
docker compose --env-file infra/.env -f infra/docker-compose.yml stop
```

The broker is `apache/kafka:3.8.0`, CouchDB is `apache/couchdb:3.5.3`, backend image is built from `backend/Dockerfile` with Java 21, and producer/replay use their existing service Dockerfiles. Internal applications connect to `kafka:29092` and `http://couchdb:5984`; host clients connect to `localhost:9092` and `localhost:5984`. The Kafka listener configuration advertises a separate container listener and host listener.

`kafka-init` invokes `infra/kafka/create-topics.sh`; it waits for broker health and uses `--if-not-exists`. `couchdb-init` invokes `database/init/init-databases.sh`; it waits for CouchDB health and creates only absent DBs: `trades`, `exceptions`, `confirmations`, `workitems`, `reference_data`, `audit`, `idempotency`. Backend starts after both one-shot initializers succeed. These init paths are repeatable and non-destructive.

Safe stop is `docker compose stop`, or `docker compose down` without `-v`. Do **not** use `down -v`, `docker volume rm`, `make clean`, or `scripts/reset.sh` on a shared data set. The Makefile's `make clean` is explicitly destructive because it invokes Compose `down -v`; `make reset` also manipulates demo/test state. The integrated stack must not run beside another CouchDB container configured for a competing data volume.

### Health and operations

Backend Actuator exposes health/info only. Liveness contains process state; readiness adds bounded checks named `couchDb` and `kafkaBroker`. The legacy `/api/v1/health/couchdb` endpoint remains. The producer and replay service also expose their existing actuator endpoints. Compose health checks gate dependencies; no fixed sleep is used for service startup.

Optional Compose profiles: `tools` runs read-only Kafka UI on 8089; `harness` runs the DLQ harness on 8091; `observability` runs the repository's Prometheus/Grafana profile. The core business stack does not require those services. The React frontend is run on host with Vite and `.env.local`; its API base is `http://localhost:8080/api/v1`.

Inspect topics and records:

```sh
docker compose --env-file infra/.env -f infra/docker-compose.yml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
docker compose --env-file infra/.env -f infra/docker-compose.yml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
  --topic stp.validated --from-beginning --property print.key=true --property print.headers=true
```

Use Fauxton at `http://localhost:5984/_utils/` for CouchDB. The demo can be rerun safely with fresh IDs, but it leaves generated records in the DB. Use a disposable local volume if clean demo data is required.

## 13. End-to-End Demonstration

The checked-in `scripts/demo-pipeline.py` generates temporary JSONL events and invokes the producer image's CLI; it does not manually edit CouchDB. From repository root, after configuring `infra/.env` and starting Compose:

```sh
python3 scripts/demo-pipeline.py
# or `make demo` when infra/.env exists
```

It uses unique IDs on each run, submits through Kafka, and polls the public backend APIs with finite timeouts.

| Scenario | Input | Expected Kafka / persisted result | Script checks |
| --- | --- | --- | --- |
| Successful trade | NEW FX option, known party/template, high-precision amount | `trade.accepted`, `trade.enriched`, `stp.validated` PASS, `confirmation.generated`; trade CONFIRMED, `CNF-{id}-1`. | Exact decimal companion, all outbox entries PUBLISHED, confirmation details; no exception/work item. |
| Failed trade | NEW FX option with unsupported template | STP FAIL, `exception.created`, `exception.classified`, `workitem.linked`; trade EXCEPTION. | Exception reason/details, owner/priority, deterministic `WI-{exceptionId}`, relationships. |
| Compliance review | Counterparty reference `compliance review flag` with otherwise supported trade | Existing classifier yields COMPLIANCE_REVIEW and emits `manual.review.required` alongside normal workitem linkage. | Published manual-review event intent and published state; does not add a second work item. |
| Amendment | AMEND same PASS trade at version 2 with changed exact amount | Another pass pipeline and `CNF-{id}-2`; prior generated version 1 becomes SUPERSEDED only after V2 confirms. | Version and exact decimal value, V2 confirmation and V1 status. |
| Cancellation | CANCEL same trade carrying current version 2 | Trade becomes CANCELLED; generated V2 confirmation becomes CANCELLED; no version 3 confirmation. There is no separate cancellation topic. | Trade/confirmation APIs and absence of `CNF-{id}-3`. |

The script's source of verification is REST-visible persisted state and each trade's outbox `PUBLISHED` state. For an independent event inspection, consume the corresponding topic with the read-only command in the deployment guide or view topics in Kafka UI.

## 14. Testing and Verification

### Test layers

- **Contract unit/serialization tests:** constants, DTO JSON field names and downstream proposed event serialization under `libs/capstone-events-contract/src/test`.
- **Backend focused unit tests:** mapper validation, canonical decimal serialization, idempotency state/CAS outcomes, listener validation/ack behavior, outbox factories/publisher, STP rules, confirmation/exception/work-item business behavior and REST workflow regressions under `backend/src/test/java`.
- **Real Kafka + CouchDB integration:** `backend/src/test/java/com/barclays/trade/KafkaCouchDbPipelineIntegrationTests.java` starts Testcontainers Kafka 3.8.0 and CouchDB 3.3, creates disposable databases/topics, and runs three tests. The integration test's end-to-end method covers PASS, FAIL, manual review, AMEND, CANCEL, duplicate deliveries, published outbox state, canonical decimals, deterministic IDs and statuses. Other test methods cover persistent claim races/fencing and redelivery after trade/outbox persistence but before idempotency completion.
- **DLQ/retry integration:** DLQ harness module has `FullPipelineIntegrationTest` and `RetryDlqIntegrationTest`; these use Kafka Testcontainers to exercise the harness/retry path.
- **REST regression tests:** existing synchronous `TradeService` path is exercised by `TradeServiceRestWorkflowTests`; confirmation/exception controllers and document service tests continue validating compatibility.
- **Phase 5 deployed smoke demo:** `scripts/demo-pipeline.py` runs five cases through the actual Compose producer, broker, backend and CouchDB, then checks public API results and persisted outbox status.

### Recorded verification

The Phase 4 baseline and Phase 5 full root-reactor run recorded **220 tests: 0 failures, 0 errors, 0 skipped** across the six modules plus root parent reactor. Reported module totals were:

| Reactor project | Tests |
| --- | ---: |
| `capstone-events-contract` | 5 |
| `capstone-events-common` | 8 |
| `trade-producer` | 1 |
| `dlq-harness` | 3 |
| `replay-service` | 11 |
| `backend` | 192 |
| `capstone-parent` aggregator | 0 |
| **Total** | **220** |

The Phase 4 backend integration class contains 3 actual Kafka/CouchDB Testcontainers tests. The DLQ harness has 2 full-pipeline integration tests plus 1 retry/DLQ integration test; the run reports no skipped tests. Phase 5 deployment verification built the service images, validated Compose, started the integrated stack, observed Kafka/CouchDB/backend health, and ran all five demo scenarios.

These test counts and scenario results describe the recorded project verification, not a proof of every power-loss/network partition boundary. A dedicated fault-injection test exists for selected boundaries (including idempotency completion after durable ingestion and lease takeover); arbitrary hard-kill testing at every write/send/offset boundary is not represented as complete.

Re-run the reactor from repository root with Java 21 and Docker available for Testcontainers:

```sh
bash backend/mvnw -f pom.xml test
```

Do not use the production/local Compose CouchDB volume for tests; Testcontainers creates disposable databases and containers.

## 15. Design Decisions and Trade-offs

| Decision | Reason and trade-off |
| --- | --- |
| Separate Kafka stages | Makes each pipeline responsibility explicit and allows separate consumer groups, but creates asynchronous intermediate states and operational topics. |
| Existing backend owns CouchDB | Keeps business persistence with existing services/repositories and avoids duplicate persistence consumers or new deployables. |
| Framework-neutral shared contract | Allows Java 17 and Java 21 applications to share DTOs/constants without forcing all services onto one Spring Kafka version. |
| Persistent idempotency | Survives process restart unlike in-memory maps; requires lease, revision and payload-hash coordination. |
| Lease and fencing token | Resolves competing claims and stale ownership at the idempotency record. Business documents still need their own revision/status/fence validation. |
| Deterministic IDs | Makes retries/replays reconcile the same logical output. A conflicting payload under a stable ID is rejected instead of overwritten. |
| Embedded outbox | Avoids a second write between a trade mutation and its event intent where both fit in the trade document; CouchDB does not transact that document with Kafka. |
| At-least-once delivery | Correctly models Kafka redelivery and send/update ambiguity; downstream idempotency, not exactly-once claims, prevents repeated logical side effects. |
| Canonical exact decimals plus compatibility view | Keeps exact contract values for Kafka stages and PDFs while preserving older REST readers using legacy doubles. Both representations must not be independently mutated. |
| Keep REST synchronous path | Preserves existing API response behavior and clients. It also means the current frontend trade form remains a REST intake path and is not the same flow as the Kafka demonstration. |
| Single-node local Compose | Simple reproducible development; replication factor one and plaintext local listeners are not an HA/security deployment. |

## 16. Known Limitations and Outstanding Decisions

1. **Contract approval:** `phase-0.md` is still headed “DRAFT”; `exception.created` §4.4 and the three §4.5 events remain **PROPOSED**. The implementation baseline is not team approval. Confirm all proposed fields/enums and the internal-to-wire exception category mapping before declaring those schemas frozen.
2. **Timestamp semantics:** output factories pass the original trade `createdTimestamp` through downstream headers and body metadata. `OutboxIntent.createdAt` tracks local intent creation. The phase-0 description says producer timestamp and latency, but does not conclusively settle whether downstream messages should carry the original trade timestamp or each output event's own creation time. Current pass-through is behavior, not a formal contract decision.
3. **Enrichment example drift:** `TradeEnrichedMessage.Enrichment` currently uses `counterpartyId`, `templateId`, `successful`, `issues`; phase-0's illustrative block names `counterpartyName`, `templateId`, `stpEligible`, `fieldProvenance`. Align or explicitly accept the DTO/schema before external consumers rely on it.
4. **REST UI intake:** the frontend submit component still invokes `POST /api/v1/trades`, and that endpoint calls the full synchronous `TradeService.process()` method. The producer/demo provides Kafka intake, but no frontend routing change is included in this integration baseline.
5. **Multi-document recovery:** confirmation, exception, work-item, exception-link and cancellation operations can span documents. Deterministic reconciliation covers implemented retries but there is no CouchDB multi-document transaction.
6. **Publisher duplicates:** one process serializes its own polling loop, but there is no cross-replica publisher claim for embedded intents. Parallel backend replicas may publish the same pending event more than once. Downstream consumers are idempotent; this is at-least-once by design.
7. **Replay memory state:** DLQ index and replay history are in memory. Restart rebuilds the retained DLQ index but loses replay history; the 30-second in-flight rule is a local heuristic. Replay eligibility is not coordinated with backend CouchDB idempotency state, so it cannot authoritatively prove that a failed stage remains retryable before publishing.
8. **Local Compose security/capacity:** Kafka uses plaintext listeners and one broker/RF 1. Credentials are local environment variables. Production TLS/SASL, broker redundancy, secret management, scaling and measured capacity are not delivered here.
9. **No cancellation topic:** CANCEL updates CouchDB and invalidates generated confirmations but phase-0 has no `trade.cancelled` topic/event.
10. **No durable PDF object store:** PDF output is generated by the existing download service from stored confirmation snapshots; generated bytes are not separately archived by this integration.
11. **Not all crash boundaries are hard-kill tested:** Testcontainers cover the documented pipeline, concurrent claim/reclaim and selected redelivery recovery. Do not infer arbitrary crash-boundary proof from a passing suite.
12. **Reference-data implementation:** `reference_data` database is initialized, but the MVP `EnrichmentService` uses in-code supported values rather than reading that CouchDB database.

The first three items require contract/business-owner review before asserting schema-level approval. The remaining items are implementation/deployment limits to retain in operational planning.

## 17. Complete File and Module Reference

| Path | Responsibility |
| --- | --- |
| `pom.xml` | Root Maven reactor parent and module list. |
| `libs/capstone-events-contract/pom.xml` | Java 17 framework-neutral shared contract artifact. |
| `libs/capstone-events-contract/src/main/java/com/capstone/events/` | Topic/header/stage/event-type constants. |
| `libs/capstone-events-contract/src/main/java/com/capstone/events/model/` | Trade, STP, confirmation, exception, classification, work-item and manual review record DTOs. |
| `libs/capstone-events-common/` | Boot 3.3.5/Kafka common adapter utilities for producer, replay and harness. |
| `backend/src/main/java/com/barclays/trade/TradeApplication.java` | Spring Boot backend entry point. |
| `backend/src/main/resources/application.yml` | Backend port, Kafka String serialization, manual ack, CouchDB, outbox, idempotency and health configuration. |
| `backend/src/main/java/com/barclays/trade/config/KafkaIngestionConfig.java` | Shared backend error handler, bounded retry, DLQ recoverer and first-failure timestamp tracking. |
| `backend/src/main/java/com/barclays/trade/service/TradeRawIngestionListener.java` | `trade.raw` consumer, structural/event/header validation, claim, ingestion call and ack. |
| `backend/src/main/java/com/barclays/trade/service/TradeMessageMapper.java` | Contract-to-backend structural mapping and legacy compatibility projection. |
| `backend/src/main/java/com/barclays/trade/service/TradeIngestionService.java` | Kafka NEW/AMEND/CANCEL create/update, lifecycle receipts and cancellation recovery; separate from REST full workflow. |
| `backend/src/main/java/com/barclays/trade/service/TradeAcceptedOutboxFactory.java` | Serializes `trade.accepted` payload, frozen headers and deterministic event ID. |
| `backend/src/main/java/com/barclays/trade/service/TradeAcceptedEnrichmentListener.java` | `trade.accepted` listener and ENRICHMENT idempotency lifecycle. |
| `backend/src/main/java/com/barclays/trade/service/TradeEnrichmentService.java` | Business enrichment orchestration, trade revision checks and `trade.enriched` intent write. |
| `backend/src/main/java/com/barclays/trade/service/TradeEnrichedOutboxFactory.java` | Creates the implemented `TradeEnrichedMessage` DTO and its metadata. |
| `backend/src/main/java/com/barclays/trade/service/TradeEnrichedStpValidationListener.java` | `trade.enriched` listener and STP_VALIDATION idempotency lifecycle. |
| `backend/src/main/java/com/barclays/trade/service/TradeStpValidationService.java` | Existing STP rule invocation, expected state checks and `stp.validated` intent. |
| `backend/src/main/java/com/barclays/trade/service/TradeStpValidatedOutboxFactory.java` | Produces the phase-0 STP result DTO from existing rule outcomes. |
| `backend/src/main/java/com/barclays/trade/service/TradeConfirmationListener.java` | PASS-only confirmation consumer. |
| `backend/src/main/java/com/barclays/trade/service/TradeExceptionCreationListener.java` | FAIL-only exception consumer. |
| `backend/src/main/java/com/barclays/trade/service/StpValidatedEventValidator.java` | Validates STP envelope, result, schema, Kafka headers and key for both decision groups. |
| `backend/src/main/java/com/barclays/trade/service/TradeDecisionStageService.java` | STP result verification, decision routing, deterministic business record and trade outbox reconciliation. |
| `backend/src/main/java/com/barclays/trade/service/ConfirmationGeneratedOutboxFactory.java` | Builds the `confirmation.generated` contract body and intent. |
| `backend/src/main/java/com/barclays/trade/service/ExceptionCreatedOutboxFactory.java` | Builds proposed `exception.created` body and applies the wire-category mapper. |
| `backend/src/main/java/com/barclays/trade/service/ExceptionClassificationListener.java` | `exception.created` classification consumer. |
| `backend/src/main/java/com/barclays/trade/service/WorkItemLinkingListener.java` | `exception.classified` work-item consumer. |
| `backend/src/main/java/com/barclays/trade/service/ExceptionPipelineStageService.java` | Classification, deterministic work-item linking, review trigger and downstream intents. |
| `backend/src/main/java/com/barclays/trade/service/ExceptionPipelineEventValidator.java` | Validates proposed exception/classification messages and metadata at the downstream listener boundary. |
| `backend/src/main/java/com/barclays/trade/service/ExceptionPipelineOutboxFactory.java` | Builds proposed `exception.classified`, `workitem.linked` and `manual.review.required` intents. |
| `backend/src/main/java/com/barclays/trade/service/IdempotencyService.java` | Persistent claim, lease renewal, completion/failure and status transitions. |
| `backend/src/main/java/com/barclays/trade/service/IdempotencyLeaseHeartbeat.java` | Background active lease renewal guard for long processing. |
| `backend/src/main/java/com/barclays/trade/model/IdempotencyRecord.java` | CouchDB idempotency document model. |
| `backend/src/main/java/com/barclays/trade/repository/CouchDbIdempotencyRepository.java` | `idempotency` database mapping and `_rev` persistence. |
| `backend/src/main/java/com/barclays/trade/model/Trade.java` | Trade document, exact decimals, lifecycle history, status/fences and embedded outbox model. |
| `backend/src/main/java/com/barclays/trade/model/ExactContractDecimals.java` | Capture/restore exact decimal text around CouchDB JSON number persistence. |
| `backend/src/main/java/com/barclays/trade/repository/CouchDbRepository.java` | Shared CouchDB RestClient save/read/page operations. |
| `backend/src/main/java/com/barclays/trade/repository/TradeRepository.java` | `trades` database repository and paged publisher scan. |
| `backend/src/main/java/com/barclays/trade/service/TradeOutboxService.java` | Revision-safe outbox publication state/diagnostic update. |
| `backend/src/main/java/com/barclays/trade/service/TradeAcceptedOutboxPublisher.java` | Scheduled pending-intent discovery, Kafka send and post-ack state update. |
| `backend/src/main/java/com/barclays/trade/health/` | Bounded CouchDB and Kafka readiness indicators used by Actuator. |
| `backend/src/main/java/com/barclays/trade/service/ConfirmationService.java` | Legacy REST confirmation and deterministic Kafka confirmation generation/reconciliation. |
| `backend/src/main/java/com/barclays/trade/service/ConfirmationDocumentService.java` | On-demand PDF generation from confirmation snapshot or REST terms. |
| `backend/src/main/java/com/barclays/trade/service/ExceptionService.java` | Existing category classifier, REST exception behavior and Kafka exception/classification operations. |
| `backend/src/main/java/com/barclays/trade/service/ExceptionCategoryWireMapper.java` | Deterministic internal-to-proposed-wire category mapping. |
| `backend/src/main/java/com/barclays/trade/service/WorkItemService.java` | Existing REST behavior and deterministic Kafka work-item create/reconciliation. |
| `backend/src/main/java/com/barclays/trade/controller/TradeController.java` | Existing synchronous POST and trade GET endpoints. |
| `backend/src/main/java/com/barclays/trade/service/TradeService.java` | Original full synchronous REST processing path. |
| `backend/src/test/java/com/barclays/trade/KafkaCouchDbPipelineIntegrationTests.java` | Real Kafka/CouchDB E2E, lifecycle, duplicate, concurrency/fencing and selected recovery tests. |
| `services/trade-producer/` | Standalone producer API, generator and JSONL CLI. |
| `services/replay-service/` | DLQ index, replay REST API, replay decision and republisher. |
| `services/dlq-harness/` | Optional retry/DLQ demonstration harness. |
| `infra/docker-compose.yml` | Single integrated Kafka/CouchDB/backend/producer/replay deployment and optional profiles. |
| `infra/kafka/create-topics.sh` | Idempotent creation of ten local topics. |
| `database/init/init-databases.sh` | Waits for CouchDB and create-if-missing DB initialization. |
| `backend/Dockerfile` | Multi-stage root-reactor Java 21 backend image build. |
| `infra/.env.example` | Secret-free local configuration template. |
| `scripts/demo-pipeline.py` | Five-scenario deployed smoke demo using producer CLI and public APIs. |
| `docs/deployment.md` | Existing local deployment, health, demo, inspection and troubleshooting guide. |

## 18. Phase-by-Phase Commit History

History below is from the actual branch log (`git log --reverse 1bc195c^..HEAD`). Some commits group several related implementation tasks; the repository does not contain a distinct commit for every planning subphase.

| Commit | Subject | Phase mapping |
| --- | --- | --- |
| `1bc195c` | Separate framework-neutral Kafka event contracts | Phase 1: extracted DTOs/constants to framework-neutral Java 17 module. |
| `18322e9` | Add Kafka configuration foundation to backend | Phase 2A: reactor integration, contract dependency and Kafka config. |
| `0303977` | Add isolated trade ingestion service boundary | Phase 2B-1: mapper and ingestion-only service boundary. |
| `55b8b13` | Add persistent Kafka idempotency service | Phase 2B-2: CouchDB-backed claims, leases, fencing and tests. |
| `85cbb4c` | Add Kafka trade ingestion and accepted event outbox | Phase 2B-3 initial raw listener, accepted event and embedded publisher. |
| `1f904f8` | Add Kafka trade enrichment consumer and outbox | Phase 3A. |
| `4095eb0` | Add Kafka STP validation consumer and outbox | Phase 3B. |
| `89d2ff9` | Add Kafka confirmation and exception creation stages | Phase 3C and 3D. |
| `e1d3e05` | Add Kafka exception classification and work-item linking stages | Phase 3E, 3F and manual-review side event 3G. |
| `2714ad7` | Add Kafka end-to-end reliability and trade lifecycle support | Phase 4: lifecycle, CouchDB exact decimal preservation and Testcontainers integration. |
| `043c7bd` | Add integrated Kafka deployment and operational documentation | Phase 5: Compose deployment, readiness, database/topic init, demo and ops docs. |

The commit sequence shows the integration was implemented incrementally in the existing backend. The final implementation still carries forward draft/proposed contract status from `phase-0.md` rather than marking it formally frozen.

## 19. Final Handover Summary

To run locally: configure `infra/.env`, use the root Compose file, wait for backend readiness, then run `python3 scripts/demo-pipeline.py`. For automated verification, use `bash backend/mvnw -f pom.xml test` with Java 21 and Docker available. The existing frontend remains a host Vite process; its current trade form uses REST, while the Kafka pipeline's documented demonstration sends through the producer utility.

The core reliability model is: String JSON event + frozen metadata headers, persistent per-stage idempotency claim, business-service invocation, revision-aware CouchDB persistence, pending intent stored with the business record where possible, Kafka publish, post-ack published marker, idempotency completion and manual source acknowledgment. Reprocessing is expected. Deterministic IDs and reconciliation prevent duplicate logical records in covered paths; they do not make Kafka and CouchDB one transaction.

Before calling the wire contract frozen, teammates should review the proposed M4/M5 schemas, the current enrichment DTO/example mismatch, exception category mapping, and timestamp semantics. Before treating deployment as production-ready, separately design broker/database redundancy, authentication/TLS, managed secrets, distributed outbox publishing coordination and broader hard-crash fault injection. No production certification is claimed by this handover.
