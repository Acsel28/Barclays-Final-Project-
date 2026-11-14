# Event Contract v1.0 (DRAFT, freeze after team review)

**Project:** Trade Confirmation Exception Management Platform (college capstone, synthetic data only)
**Owner:** Tanay (Kafka & Event Pipeline)
**Audience:** M3 (trade processing), M4 (exceptions), M5 (CouchDB/data), M6 (frontend)
**Rule:** Everyone codes against this document. Changing a name, header or field after freeze means a version bump (v1.1) announced in the team chat.

---

## 1. Conventions

| Item | Rule |
|---|---|
| Format | JSON, UTF-8, `camelCase` field names |
| Timestamps | ISO-8601 UTC, e.g. `2026-01-15T10:30:00Z` |
| Dates | `YYYY-MM-DD` |
| ID formats | `MSG-000001`, `CORR-10001`, `TRD-10001`, `EXC-<tradeId>-<tradeVersion>-<category>`, `CNF-<tradeId>-<tradeVersion>`, `WI-<exceptionId>` |
| Schema version | `capstone-fpml-json-1.0` |
| Partition key | `tradeId` (all events of one trade stay in order). If the JSON is unparseable, use `messageId` from the header. |
| Broker | Apache Kafka (KRaft). Local: `localhost:9092`. Inside Docker: `kafka:29092` |
| Delivery | At-least-once. Consumers MUST be idempotent (section 6). |
| Constants | Topic, header and stage names live in the shared library (`Topics`, `EventHeaders`, `Stages`). No string literals in service code. |

## 2. Topics

Local setup: 1 broker, replication factor 1, **3 partitions per topic**. (Design target for the report: 48 partitions, RF 3, `min.insync.replicas=2`.)

| Topic | Produced by | Consumed by (group) | Key | Retention |
|---|---|---|---|---|
| `trade.raw` | Trade producer, Replay service | M3 Ingestion (`ingestion-group`) | tradeId | 7d |
| `trade.accepted` | M3 Ingestion | M3 Enrichment (`enrichment-group`) | tradeId | 7d |
| `trade.enriched` | M3 Enrichment | M3 STP rules (`stp-group`) | tradeId | 7d |
| `stp.validated` | M3 STP rules | M3 Confirmation (`confirmation-group`), M4 Exception service (`exception-group`) | tradeId | 7d |
| `confirmation.generated` | M3 Confirmation | M5 persistence / status APIs (`persistence-group`) | tradeId | 7d |
| `exception.created` | M4 Exception service (**single writer**) | M4 Classifier (`classification-group`) | tradeId | 14d |
| `exception.classified` | M4 Classifier | M4 Work-item linker (`workitem-group`) | tradeId | 14d |
| `workitem.linked` | M4 Work-item linker | M5 persistence (`persistence-group`) | tradeId | 14d |
| `manual.review.required` | M4 Classifier | M5 persistence / UI via API (`persistence-group`) | tradeId | 14d |
| `deadletter.trade` | Error handler (any consumer) | Replay service (`replay-group`) | tradeId or messageId | 30d |

Total: **10 topics**. No separate retry topics in v1 (retries are in-process with backoff, section 7).

M3 publishes `stp.validated` (PASS/FAIL) only. M4 is the **only** producer of `exception.created`: it turns a FAIL into an exception event. No other service writes that topic.

## 3. Kafka headers (frozen names)

Metadata travels in headers so the JSON body stays clean.

| Header | Set by | Example | Notes |
|---|---|---|---|
| `messageId` | Producer | `MSG-000123` | Idempotency key. Never changes, even on replay. |
| `correlationId` | Producer | `CORR-10123` | Same value on all downstream events of this trade. Goes into logs (MDC). |
| `eventType` | Producer | `NEW_TRADE` | `NEW_TRADE`, `AMEND`, `CANCEL` |
| `schemaVersion` | Producer | `capstone-fpml-json-1.0` | |
| `stage` | Each service | `ENRICHMENT` | Stage that last produced/handled the record |
| `createdTimestamp` | Producer | `2026-01-15T10:30:00Z` | Used for end-to-end latency (STP SLA) |
| `simulateTimeout` | Producer (test only) | `true` | Demo flag: consumer throws a transient error on first attempt |

`simulateTimeout` is a **Kafka header**, not a body field. It is test-only: set it to `true` to make the consumer throw one `TransientProcessingException` and exercise the retry path. Never set it in production or replay.

**Added only on DLQ records:**

| Header | Example |
|---|---|
| `retryCount` | `3` |
| `firstFailureTs` | `2026-01-15T10:30:04Z` |
| `errorClass` | `java.net.SocketTimeoutException` |
| `errorMessage` | `Enrichment lookup timed out` (truncate to 500 chars) |
| `errorType` | `TRANSIENT` or `PERMANENT` |
| `originalTopic` | `trade.accepted` |
| `originalPartition` | `1` |
| `originalOffset` | `4821` |
| `failedByService` | `enrichment-service` |
| `failedStage` | `ENRICHMENT` |

**Added only on replayed records:** `replayId` (UUID), `replayCount` (1..3), `replayedBy` (user or `system`).

**Framework headers:** Spring's `DeadLetterPublishingRecoverer` also attaches `kafka_dlt-original-topic`, `kafka_dlt-original-partition`, `kafka_dlt-original-offset`, `kafka_dlt-original-timestamp`, `kafka_dlt-original-timestamp-type`, `kafka_dlt-original-consumer-group`, `kafka_dlt-exception-fqcn`, `kafka_dlt-exception-cause-fqcn`, `kafka_dlt-exception-message`, and `kafka_dlt-exception-stacktrace`. Both sets are present on the wire. Services MUST read the frozen named headers above; `kafka_dlt-*` are framework details, not the contract.

## 4. Message bodies

All bodies are JSON. The trade section follows the FpML-inspired model from the spec.

### 4.1 `trade.raw` / `trade.accepted` / `trade.enriched`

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
      { "partyRole": "BANK", "partyId": "PTY-BANK-001" },
      { "partyRole": "COUNTERPARTY", "partyId": "PTY-CP-101" }
    ],
    "economics": {
      "notionalAmount": 1000000, "notionalCurrency": "USD",
      "buySell": "BUY", "optionType": "CALL", "strike": 1.085,
      "underlier": "EUR/USD", "premiumAmount": 12000, "premiumCurrency": "USD"
    },
    "nonEconomicTerms": {
      "jurisdiction": "GENERIC", "confirmationMethod": "ELECTRONIC",
      "templateHint": "FX_OPTION_STANDARD"
    }
  }
}
```

`trade.version` starts at `1` for `NEW_TRADE` and increments by `1` on each `AMEND`; `CANCEL` carries the last version. It is the deterministic suffix for `CNF`/`EXC` IDs, so reprocessing the same message overwrites the same document.

`trade.enriched` adds an `enrichment` block (M3 owns the exact fields):

```json
"enrichment": {
  "counterpartyName": "Example Capital Ltd",
  "templateId": "TPL-FX-OPT-001",
  "stpEligible": true,
  "fieldProvenance": { "counterpartyName": { "source": "REF_COUNTERPARTY", "type": "DERIVED", "timestamp": "2026-01-15T10:30:01Z" } }
}
```

### 4.2 `stp.validated`

Same `messageHeader` + `trade`, plus:

```json
"stpResult": { "status": "PASS", "reasons": [] }
```

On failure: `"status": "FAIL"`, `"reasons": [ { "code": "TEMPLATE_NOT_FOUND", "message": "No template for FX_OPTION/GENERIC" } ]`.
Confirmation service reads only `PASS`. Exception service reads only `FAIL`. Each ignores the other.

### 4.3 `confirmation.generated`

```json
{
  "messageHeader": { "messageId": "MSG-000123", "correlationId": "CORR-10123", "schemaVersion": "capstone-fpml-json-1.0", "createdTimestamp": "2026-01-15T10:30:03Z" },
  "confirmation": {
    "confirmationId": "CNF-TRD-10123-1",
    "tradeId": "TRD-10123",
    "templateId": "TPL-FX-OPT-001",
    "format": "HTML",
    "status": "GENERATED"
  }
}
```

### 4.4 `exception.created` (PROPOSED, M4 to confirm or edit)

```json
{
  "messageHeader": { "messageId": "MSG-000123", "correlationId": "CORR-10123", "schemaVersion": "capstone-fpml-json-1.0", "createdTimestamp": "2026-01-15T10:30:03Z" },
  "exception": {
    "exceptionId": "EXC-TRD-10123-1-MISSING_ECONOMIC_DATA",
    "tradeId": "TRD-10123",
    "tradeVersion": 1,
    "category": "MISSING_ECONOMIC_DATA",
    "reasonCode": "STRIKE_MISSING",
    "details": "economics.strike is required for FX_OPTION",
    "sourceStage": "STP_VALIDATION",
    "detectedAt": "2026-01-15T10:30:03Z"
  }
}
```

Allowed `category` values (MVP, 6 minimum): `MISSING_ECONOMIC_DATA`, `MISSING_REFERENCE_DATA`, `TEMPLATE_ISSUE`, `BUSINESS_RULE_FAILURE`, `TECHNICAL_PROCESSING_FAILURE`, `COUNTERPARTY_MATCHING_DISPUTE`.

**PROPOSED backend mapping note (does not approve or freeze this schema):** `MISSING_STATIC_REFERENCE_DATA` maps to `MISSING_REFERENCE_DATA`. The existing backend categories `INVALID_TRADE_DATA`, `PROCESSING_DELAY`, `CURRENCY_AMOUNT_DISCREPANCY`, `DOCUMENTATION_ISSUE`, `COMPLIANCE_REVIEW`, and `WORKFLOW_INCONSISTENCY` map to the defined generic `BUSINESS_RULE_FAILURE` wire category; their exact internal category is retained as an `Internal category=<name>;` prefix in the existing `details` field. The team must confirm or edit this mapping before treating §4.4 as approved.

IDs are deterministic: `exceptionId = EXC-<tradeId>-<tradeVersion>-<category>`, `workItemId = WI-<exceptionId>`. Reprocessing the same input MUST produce the same IDs so M5 upserts instead of duplicating.

### 4.5 `exception.classified`, `workitem.linked`, `manual.review.required` (PROPOSED, M4 to define)

Each carries `messageHeader` plus one block (`classification`, `workItem`, `manualReview`) with at least `exceptionId` and `tradeId`. `workItemId` MUST be `WI-<exceptionId>`; any manual-review ID MUST also be deterministic from the exception (e.g. `MR-<exceptionId>`). M4: please paste your final examples here.

**Implementation proposal (not approved/frozen):** current backend payloads for the proposed §4.5 topics are described below. These additive fields and enum choices require team review; this note does not approve or freeze the schemas.

`exception.classified`:
```json
{"messageHeader":{"messageId":"MSG-000123","correlationId":"CORR-10123","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},"classification":{"exceptionId":"EXC-TRD-10123-1-MISSING_ECONOMIC_DATA","tradeId":"TRD-10123","tradeVersion":1,"category":"MISSING_ECONOMIC_DATA","reasonCode":"STRIKE_MISSING","reason":"economics.strike is required","details":"STRIKE_MISSING: economics.strike is required","ownerQueue":"DATA_REMEDIATION","action":"Obtain missing trade information and verify it against the source record.","priority":"MEDIUM"}}
```

`workitem.linked`:
```json
{"messageHeader":{"messageId":"MSG-000123","correlationId":"CORR-10123","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},"workItem":{"workItemId":"WI-EXC-TRD-10123-1-MISSING_ECONOMIC_DATA","exceptionId":"EXC-TRD-10123-1-MISSING_ECONOMIC_DATA","tradeId":"TRD-10123","tradeVersion":1,"ownerQueue":"DATA_REMEDIATION","priority":"MEDIUM","status":"OPEN"}}
```

`manual.review.required` (emitted only for the existing `COMPLIANCE_REVIEW` rule):
```json
{"messageHeader":{"messageId":"MSG-000123","correlationId":"CORR-10123","schemaVersion":"capstone-fpml-json-1.0","createdTimestamp":"2026-01-15T10:30:00Z"},"manualReview":{"manualReviewId":"MR-EXC-TRD-10123-1-BUSINESS_RULE_FAILURE","exceptionId":"EXC-TRD-10123-1-BUSINESS_RULE_FAILURE","tradeId":"TRD-10123","tradeVersion":1,"category":"COMPLIANCE_REVIEW","reason":"Compliance review flag requires assessment","workItemId":"WI-EXC-TRD-10123-1-BUSINESS_RULE_FAILURE"}}
```

### 4.6 `deadletter.trade`

- **Value:** the original record bytes, unchanged (even if malformed).
- **Headers:** the original headers plus the DLQ headers from section 3.

## 5. Failure routing (the most important rule)

| Situation | Goes where | Retry? |
|---|---|---|
| JSON cannot be parsed | `deadletter.trade` (`errorType=PERMANENT`) | No |
| `tradeId` missing, so the record cannot be keyed or tracked | `deadletter.trade` (`PERMANENT`) | No |
| JSON parses but business data is wrong or missing (strike missing, unknown counterparty, no template, not STP-eligible, economics mismatch) | **Not an error.** Normal event: `exception.created` with a category | No |
| Duplicate `messageId` | Skipped and audited as `DUPLICATE_IGNORED` | No |
| Transient technical failure (timeout, CouchDB 5xx, network) | Retry up to 3 times, then `deadletter.trade` (`TRANSIENT`) | Yes |
| Unexpected exception | Retry up to 3 times, then `deadletter.trade` | Yes |

**Guarantee:** every record ends in exactly one of: an output topic, `exception.created`, or `deadletter.trade`. Nothing disappears silently.

## 6. Idempotency rule

1. **Key:** `messageId` + `stage`.
2. Before any side effect, every consumer calls `idempotencyService.tryAcquire(messageId, stage)`.
   - `false` **only** when the status is `COMPLETED`. This is the only duplicate signal.
   - `true` when absent, `IN_PROGRESS`, or `FAILED`: process it. `IN_PROGRESS` is **not** a lock. A consumer may crash after writing `IN_PROGRESS` and before `markCompleted`; if `IN_PROGRESS` blocked, Kafka's at-least-once redelivery would be silently dropped. Reprocessing is safe because output writes are deterministic upserts (rule 5).
3. On success call `markCompleted(messageId, stage)`. Later deliveries see `COMPLETED` and are skipped (audit `DUPLICATE_IGNORED`).
4. On failure call `markFailed(messageId, stage)` **best-effort, for audit/observability**. Correctness must not depend on it: if CouchDB is down and `markFailed` fails, the error handler must still retry or DLQ the record. Never swallow the original exception because bookkeeping failed.
5. Output documents use deterministic IDs so reprocessing overwrites instead of duplicating: `CNF-<tradeId>-<tradeVersion>`, `EXC-<tradeId>-<tradeVersion>-<category>`, `WI-<exceptionId>`.
6. Concurrent processing of the same `(messageId, stage)` is possible after a rebalance. It is harmless for the same reason (deterministic upserts). Do not add a distributed lock in v1.

```java
public interface IdempotencyService {
    boolean tryAcquire(String messageId, String stage);
    void markCompleted(String messageId, String stage);
    void markFailed(String messageId, String stage);
}
```

CouchDB document id (M5 implements): `idem::{stage}::{messageId}` with fields `status` (`IN_PROGRESS|COMPLETED|FAILED`) and `updatedAt`. A create that returns HTTP 409 means it already exists; read the doc and block only if `status=COMPLETED`.
For early development the shared library ships an in-memory implementation.

Stage names: `INGESTION`, `ENRICHMENT`, `STP_VALIDATION`, `CONFIRMATION`, `EXCEPTION_CREATION`, `CLASSIFICATION`, `WORKITEM_LINKING`.

## 7. Retry and DLQ settings

| Setting | Value |
|---|---|
| Retries before DLQ | 3 |
| Backoff | 1s, 2s, 4s |
| Non-retryable (straight to DLQ) | deserialization errors, `tradeId` missing |
| Producer | `acks=all`, `enable.idempotence=true` |
| Consumer | `enable.auto.commit=false`, offset committed after processing |
| Deserializer | **v1: `StringDeserializer`**. JSON parsing happens in the listener; parse failures throw `PermanentProcessingException` → straight to DLQ. (Stretch: `ErrorHandlingDeserializer` + `JsonDeserializer`.) |

**Deserialization rule (v1):** consumers MUST use `StringDeserializer`. JSON parsing happens in the listener, and parse failures throw `PermanentProcessingException` → straight to DLQ. Do NOT introduce typed deserializers in v1. If added later (stretch), wrap with `ErrorHandlingDeserializer` and swap the DLQ publisher to `KafkaTemplate<String, byte[]>` in `ErrorHandlerFactory`. With String end-to-end, the DLQ value is byte-identical to the original record.

`retryCount` on the DLQ record is `0` when the failure is `PERMANENT` (no retries) and `3` when a `TRANSIENT` failure exhausted its retries. The in-process `DefaultErrorHandler` blocks the partition for at most 7s (1s+2s+4s); this is the v1 MVP trade-off, not the production design.

## 8. Replay rule

- Replay service republishes to `originalTopic` (the topic the failed stage was reading), **not always `trade.raw`**. Replaying from `trade.raw` would be skipped by earlier stages that already completed.
- Keeps the same `messageId` and body. Adds `replayId`, `replayCount` (max 3), `replayedBy`.
- Allowed only if the status of `failedStage` is `FAILED` or absent. If `COMPLETED`, the API returns HTTP 409.
- `PERMANENT` errors (malformed JSON) are not replayable in v1.
- Every replay writes audit events `REPLAY_REQUESTED` and `REPLAY_PUBLISHED`.

## 9. APIs other members will call (Replay service)

| Endpoint | Purpose |
|---|---|
| `GET /api/replay/dlq?page=&size=&errorType=` | List DLQ messages |
| `GET /api/replay/dlq/{messageId}` | Payload and diagnostic headers |
| `POST /api/replay/{messageId}` | Replay one message |
| `POST /api/replay/batch` | Replay by filter (max 50) |
| `GET /api/replay/history` | Replay history |

Port `8085`, CORS allowed for `http://localhost:3000`. OpenAPI spec at `/v3/api-docs`.

## 10. Open questions (please answer within 24h of review)

| For | Question |
|---|---|
| M3 | Which failures do you classify as transient? Contract intent: M3 publishes `stp.validated` only (FAIL for business failures); M4 is the single writer of `exception.created`. Confirm, or propose a schema-fatal case that must bypass STP. |
| M4 | Confirm or edit the payloads in 4.4 and 4.5. |
| M5 | Who writes to CouchDB: each service through your API, or a consumer of the topics? Can you provide the idempotency and audit endpoints (interface now, implementation later)? |
| M6 | What fields and filters does your DLQ/replay screen need? |

## 11. Change process and sign-off

Reviewers reply "OK" or list changes. After everyone signs off, this becomes **v1.0 FROZEN**. Later changes need a version bump announced in the team chat.

| Member | Reviewed | Date |
|---|---|---|
| M3 | ☐ | |
| M4 | ☐ | |
| M5 | ☐ | |
| M6 | ☐ | |
