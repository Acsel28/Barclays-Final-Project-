# Project Context: Trade Confirmation Exception Management Platform

---

## 1. One-paragraph summary

A university **capstone** (educational, synthetic data only) to build an **event-driven post-trade platform**. Synthetic trade messages arrive on **Apache Kafka** (never via UI). Backend services (**Java / Spring Boot**) validate, enrich, and run **STP (straight-through-processing)** rules on each trade. If the trade passes, a **confirmation** is generated. If it fails, a structured **exception** is created, **classified** into a root-cause category, given a **recommendation** (owner queue, priority and recorded action), and linked to a **work item** (mock issue tracker). Business records and workflow audit are persisted in **Apache CouchDB**; replay history/audit remain in memory and automatic Kafka transitions do not all create separate audit records. A **React + TypeScript** operations UI shows dashboards, trade detail, exceptions, manual review, work items, replay, and audit history.

Spec document: "Trade Confirmation Exception Management Platform | Student Capstone Specification", v1.0, Barclays-branded but generic and externally shareable (no proprietary data).

**Current implementation:** Java 21 / Spring Boot 4.1.2 backend, Kafka 3.8.0, CouchDB 3.5.3, React 19 / TypeScript / Vite 8, PDFBox, Actuator/Micrometer, Prometheus and Grafana. Business stages are consumer groups in one backend, not independently deployed microservices. The normal intake is Kafka; a legacy synchronous REST submission API remains.

- `ELECTRONIC` and `PAPER` pass STP when contract and reference checks pass (case/whitespace-insensitive method checks). Kafka `StpContractRules` checks parties, economics, dates, currencies, FX terms and documentation.
- Versioned confirmation snapshots support read-only simulated SWIFT MT 305-style electronic preview and PDFs; only paper PDFs append academic acceptance/signature fields. Nothing is transmitted to SWIFT and no legal compliance is asserted.
- Persistent message/stage claims, leases/fences and business identity/version/terms comparisons protect against event and business duplicates. Durable outbox intents reconcile at-least-once publication; this is not a distributed exactly-once transaction.
- Spring Security sessions, BCrypt and CSRF protect application APIs. Both `USER` and `SYSTEM_ADMIN` see shared global data; replay POSTs require `SYSTEM_ADMIN`, including port 8085. Health/Prometheus remain public. Additional accounts are configuration-based, not self-registration.
- Deterministic classification, linked mock work items, K-Means clusters and explained recommendations/similar historical resolutions are implemented. Scores are not calibrated probabilities; explicit resolution-difficulty scoring remains a requirement gap.
- The specification below remains a requirements summary. Its targets are not achieved-result claims. The current dataset contains 500 records. Historical harness results do not establish backend STP SLA or peak capacity.

## 2. Business problem

Banks process huge volumes of post-trade confirmations. A confirmation must reflect agreed economic and non-economic terms. If trade data is incomplete, inconsistent, delayed, or no valid template matches, the trade becomes an **exception** needing investigation. The platform automates the happy path and makes the exception path structured, classified, and traceable.

## 3. Learning objectives

- Event-driven design: producers, consumers, topics, replay, dead-letter queues (DLQ), idempotency, audit trails.
- Model synthetic post-trade messages using **FpML-inspired JSON** (not full FpML XML).
- Java backend with clean service boundaries; React frontend for operational workflows.
- Exception taxonomy, recommendation rules, work-item linkage.
- Non-functional thinking: scalability, observability, resilience, security, auditability, performance.

## 4. Technology stack (decided in spec)

| Area | Choice | Why |
|---|---|---|
| Event streaming | **Apache Kafka** (Apache 2.0) | Durable log, replay, Java ecosystem. Alternatives noted: Pulsar, RabbitMQ, NATS JetStream, Artemis, RocketMQ. Redpanda NOT primary (BSL license). |
| NoSQL store | **Apache CouchDB** (Apache 2.0) | JSON-native, HTTP API, simple local deploy. MongoDB rejected as primary (SSPL not OSI-approved); FerretDB+Postgres is an alternative. |
| Backend | **Java / Spring Boot** | |
| Frontend | **React + TypeScript** | |
| Work items | **Mock issue tracker service** | Local generated IDs; no external dependency. |
| Deployment | **Docker Compose** (local) | Kafka, CouchDB and Java services; frontend runs on the host. |
| Observability | Metrics endpoint, structured logs, correlation IDs | |

## 5. Architecture (event flow)

```
Synthetic Trade Producer / Seed Loader
        │  FpML-inspired JSON events
        ▼
   Apache Kafka (event broker)
        │
        ▼
  Java Ingestion Service ──► CouchDB (raw trades + audit)
        │
        ▼
  Enrichment Service ◄── Mock Reference Data (instrument / counterparty / templates)
        │
        ▼
  STP Validation & Rules Engine
     ├── OK ──► Confirmation Generator ──► confirmation.generated
     └── Fail ─► Exception Service ─► Classification & Recommendation Engine
                                        ─► Work Item Linker (mock tracker)
                                        ─► Manual Review Queue
  Cross-cutting: Dead-letter queue ↔ Replay controls, Audit trail (immutable), Observability
  React + TypeScript Operations UI observes outcomes (does NOT create trades)
```

### Topics named in the spec

`trade.raw`, `trade.accepted`, `trade.enriched`, `stp.validated`, `confirmation.generated`, `exception.created`, `exception.classified`, `workitem.linked`, `manual.review.required`, `deadletter.trade`

(MVP minimum: **3 topics** = raw trades, processed outcomes, dead-letter. More are encouraged.)

## 6. Canonical message model (FpML-inspired JSON)

```json
{
  "messageHeader": {
    "messageId": "MSG-000001",
    "correlationId": "CORR-10001",
    "eventType": "NEW_TRADE",
    "schemaVersion": "capstone-fpml-json-1.0",
    "createdTimestamp": "2026-01-15T10:30:00Z"
  },
  "trade": {
    "tradeId": "TRD-10001",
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

**Modelling tips from spec:** separate identifiers from economics; mandatory vs optional depends on product (strike mandatory for options); record provenance for enriched fields (supplied / derived / defaulted + source + timestamp); explicit units and currencies; include `schemaVersion` and keep evolution backward-compatible; every new field needs a reason (validation, enrichment, confirmation, classification, audit, reporting).

## 7. Functional requirements

| ID | Requirement |
|---|---|
| FR1 | **Event intake** only via Kafka (or equivalent). No UI trade creation. |
| FR2 | **Schema validation**: JSON structure, mandatory IDs, party refs, product type, economic fields, lifecycle event type. |
| FR3 | **Persistence**: raw message, normalized trade, processing status, event history, audit trail, confirmation output, exceptions, work-item links. |
| FR4 | **Enrichment** from mock reference data: counterparty, instrument, template catalogue, product config, standing data. |
| FR5 | **STP validation**: can the trade go straight through to confirmation? |
| FR6 | **Confirmation generation**: simplified HTML/text/PDF-like output from a mock template. |
| FR7 | **Exception capture**: missing data, template gaps, business-rule failures, technical errors, matching issues. |
| FR8 | **Classification** into themes/sub-themes with confidence or reason-code evidence. |
| FR9 | **Recommendation**: next action, owner queue, difficulty, priority, whether replay may help. |
| FR10 | **Work-item linking**: defect, enhancement, data fix, template fix, manual review. |
| FR11 | **UI dashboards**: trade lifecycle, exceptions, aged items, root-cause themes, STP rate, replay queue, audit history. |
| FR12 | **Replay and DLQ**: controlled replay of failed messages; irrecoverable ones go to dead-letter topic with diagnostic context. |

## 8. Exception categories

| Category | Example trigger | Owner queue | Recommendation | MVP? |
|---|---|---|---|---|
| Missing economic data | strike/coupon/notional/premium missing | Data remediation | Find source field; replay after update | Yes |
| Missing static/reference data | counterparty/instrument/template eligibility/jurisdiction missing | Reference data | Fix reference record; retry enrichment | Yes |
| Template issue | no valid template / mismatch | Template maintenance | Create template work item | Yes |
| Business rule failure | client/product not STP-eligible | Operations review | Manual review or rule update | Yes |
| Technical processing failure | enrichment timeout, parse failure, duplicate event | Technology support | Retry/replay; DLQ if repeat | Yes |
| Counterparty/matching dispute | economic/non-economic discrepancy | Operations review | Compare terms; request correction | Yes |
| Legal/documentation gap | missing clause/bespoke wording | Specialist review | Route to specialist | Stretch |
| False-positive confirmable event | event wrongly marked confirmable | Rules owner | Tune classification rules | Stretch |

**Recommendation logic** must combine at least 4 inputs: operational impact, age/SLA risk, exception volume, resolution difficulty (optionally automation potential / confidence). MVP = transparent deterministic rules. Classification must be **explainable** (no black-box AI).

## 9. MVP scope

- ONE product family (e.g., FX Option or Equity-Swap-like).
- ≥3 Kafka topics (raw, processed outcomes, dead-letter); more welcome.
- CouchDB databases for trades, confirmations, exceptions, work items, reference data, audit events.
- Rule-based enrichment/validation using mock CSV/JSON reference data.
- ≥6 exception categories and ≥10 sample exception scenarios.
- Deterministic classification; mock work items with locally generated IDs.
- React dashboard: summary cards, trade detail, exception list, manual review screen.
- Audit trail + replay button for selected safe scenarios.
- Representative load test on a subset + written explanation of scaling toward NFRs.

## 10. Stretch goals

Multiple product families; partitioning strategy, consumer groups, exactly-once/effectively-once + idempotent writes; similarity clustering of exceptions; auto-commentary; self-healing (retry/replay policies); advanced dashboards (STP burn-down, SLA risk, aging, remediation progress); issue tracker integration; containerized integration + peak-burst performance tests; RBAC (operations user, supervisor, admin); optional PDF generation and document comparison.

## 11. Non-functional requirements

| NFR | Target | MVP demo expectation |
|---|---|---|
| End-to-end STP SLA | **10 s** intake → confirmation or exception recorded | Measure on local dataset, show **p50/p95** |
| Daily volume design | **1,000,000 trades/day** | Don't prove locally; document partitioning, consumers, persistence, backpressure |
| Peak hourly | **100,000/hour** | Demo smaller burst; explain extrapolation limits |
| Scalability | Horizontal consumer scaling, partition-aware | Document partition strategy + idempotency key |
| Resiliency | Retry, DLQ, replay, **no silent loss** | Show failed messages → DLQ → controlled replay |
| Auditability | Every status transition and manual action captured | Audit timeline in UI/API |
| Observability | Metrics, logs, traces / correlation IDs | Metrics endpoint + structured logs |
| Security | Role-aware UI/API, synthetic data only | Basic authN/authZ sufficient |

## 12. Delivery expectations

- Git repo with README, architecture notes, setup instructions, sample data.
- Docker Compose for Kafka, CouchDB and Java services; frontend runs on the host.
- Unit tests for validation/classification rules + ≥1 integration-style test for event flow.
- Demo script: happy path, missing data, template gap, technical failure, replay, work-item link, dashboard summary.
- Short engineering report: assumptions, trade-offs, MVP limitations, stretch roadmap.

## 13. Evaluation weights

| Dimension | Weight |
|---|---|
| Architecture and event flow (contracts, topics, boundaries, replay/DLQ, idempotency) | 20% |
| Backend implementation | 20% |
| Frontend and user workflow | 15% |
| Data modelling | 15% |
| Quality engineering (tests, observability, Docker, performance evidence) | 15% |
| Innovation and communication | 15% |

## 14. Sample datasets required

- **≥500 synthetic trades**: valid, missing-field, invalid-reference, missing-template, duplicate, malformed, delayed.
- **Mock reference data**: counterparties, instruments, product eligibility, template catalogue, SLA/priority config.
- **Expected-outcomes labelled set**: each sample marked STP / exception / dead-letter.
- **Dashboard seed data**: aged exceptions, root-cause categories, work-item statuses, replay history.

## 15. Guardrails

- Don't hard-code answers; rules must be inspectable and extendable.
- **No UI trade-entry screen**; intake is message-driven only.
- No real client/bank/trade/proprietary data.
- Don't overbuild workflow orchestration; keep work items generic/mockable.
- Classification must be explainable and supported by clear data modelling.

## 16. Team structure (6 members)

| Member | Area | Responsibilities |
|---|---|---|
| **1 + 2** | **Kafka & Event Pipeline** | Set up Kafka + topics; synthetic trade producer; publish/consume flow; retries, DLQ, replay; event flow + idempotency; then Docker/Docker Compose, basic DevOps, deployment integration |
| **3** | Backend: Trade Processing | Spring Boot; JSON/schema validation; enrichment; STP/business rules; confirmation generation; status APIs; API testing |
| **4** | Backend: Exception Management | Exception creation; 6+ categories; classification/root-cause; recommendation + priority; work-item linking; manual review/resolution; later analytics, SLA/aging, extra rules |
| **5** | CouchDB + Data Layer | CouchDB setup; document design (trades, exceptions, confirmations, work items, audit); mock reference data; persistence + audit trail; DB APIs; dashboard data; module testing + logging/monitoring |
| **6** | Frontend + Workflow | React+TS; ops dashboard; trade list/detail; exception dashboard/detail; manual review; work-item + replay screens; audit/history + filters; later polish, charts, demo prep |

## 17. Key interfaces between members (important dependencies)

- **M1+2 → M3**: Kafka topics, message envelope, consumer-group conventions, retry/DLQ headers.
- **M3 ↔ M4**: `stp.validated` failures trigger `exception.created`; M4 emits `exception.classified`, `workitem.linked`, `manual.review.required`.
- **All services ↔ M5**: persistence APIs, audit events, CouchDB doc shapes.
- **M6 → M1+2/M3/M4/M5**: replay API, DLQ listing, status APIs, exception/work-item APIs, audit timeline.
