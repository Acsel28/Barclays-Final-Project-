# Phase 7 — Observability

The original Phase 7 producer, harness and replay modules added three things: a Prometheus endpoint, Micrometer
business metrics, and structured JSON logs with MDC fields. Prometheus + Grafana
are optional (a visual layer over the same actuator data).

## Endpoints (all services)

| Service | Port | Health | Prometheus | Info |
|---|---:|---|---|---|
| backend | 8080 | `/actuator/health` (plus liveness/readiness) | `/actuator/prometheus` | `/actuator/info` |
| trade-producer | 8090 | `/actuator/health` | `/actuator/prometheus` | `/actuator/info` |
| dlq-harness | 8091 | `/actuator/health` | `/actuator/prometheus` | `/actuator/info` |
| replay-service | 8085 | `/actuator/health` | `/actuator/prometheus` | `/actuator/info` |

All are exposed via `management.endpoints.web.exposure.include`. The shared
registry adds `application="<spring.application.name>"` in the producer/harness/replay modules; do not assume that tag exists on all backend series. Health and Prometheus remain public; application APIs require session authentication.

## Metric reference

| Micrometer name | Type | Tags | Emitted by | Prometheus name |
|---|---|---|---|---|
| `trades.produced` | counter | `scenario` | producer `TradeSender` | `trades_produced_total` |
| `trades.consumed` | counter | `stage` | harness listener (per delivery, incl. retries) | `trades_consumed_total` |
| `trades.retried` | counter | `stage` | shared `ErrorHandlerFactory` | `trades_retried_total` |
| `trades.deadletter` | counter | `stage`, `reason=PERMANENT\|TRANSIENT` | shared `ErrorHandlerFactory` | `trades_deadletter_total` |
| `trades.duplicates.ignored` | counter | `stage` | harness listener | `trades_duplicates_ignored_total` |
| `trade.e2e.latency` | timer | `stage` | harness listener (parse success) | `trade_e2e_latency_seconds` + `_bucket`/`_count`/`_sum` |
| `replay.requests` | counter | `outcome` | replay service | `replay_requests_total` |
| `trade.processing.e2e` | histogram timer | `outcome=CONFIRMATION/EXCEPTION` | backend | `trade_processing_e2e_seconds_bucket`, `_count`, `_sum` |
| `trade.processing.stage` | histogram timer | `stage` | backend actual generation/persistence work | `trade_processing_stage_seconds_*` |
| `trade.processing.validation` | histogram timer | none | backend contract mapper | `trade_processing_validation_seconds_*` |
| `trade.outbox.residence` | histogram timer | `topic` | backend output intent to broker ack/durable flag | `trade_outbox_residence_seconds_*` |
| `trade.kafka.wait` | histogram timer | `stage` | backend first acquired downstream delivery | `trade_kafka_wait_seconds_*` |
| `replay.dlq.messages` / `replay.dlq.records` | gauges | none | replay in-memory index | `replay_dlq_messages` / `replay_dlq_records` |
| `spring.kafka.listener` | timer/histogram | stage/name/result where available | backend/replay listeners | `spring_kafka_listener_seconds_*` |

Notes:

- Prometheus appends `_total` to counters, so `trades.produced` is
  `trades_produced_total`.
- `trades.retried` counts **retry-triggering failures** (the initial failure and
  each retry that also failed). Spring Kafka does not notify the listener when a
  retry succeeds, so a `SIMULATE_TIMEOUT` record contributes 1, not 2.
- The harness timer publishes client-side p50/p95 gauges **and** a histogram, so
  both `trade_e2e_latency_seconds{quantile="0.5"}` and
  `histogram_quantile(0.5, rate(..._bucket[5m]))` work. The load-test script uses
  bucket deltas to get run-window percentiles.
- `trades.consumed` is per delivery, so it is larger than produced for retried
  records. Throughput in the results table is produced / producer-call seconds.

- Backend end-to-end timing starts at first raw consumption and ends at persisted confirmation/exception. Raw-topic wait before consumption, later classification/linking, PDF rendering and frontend time are outside that boundary. Duplicates/DLQ-only inputs do not add terminal business samples.
- The histogram includes a 10-second SLA bucket. Grafana uses cumulative buckets for finite-run p50/p95/p99, sum/count averages, within-10s percentages and breach counts; rate panels are windowed and naturally fall after a burst. Empty populations are not fabricated zeros. In-memory metric totals reset on restart, not lifetime database counts.
- Kafka fetch lag shown by Grafana differs from committed-offset lag collected by the seed loader. Outbox, execution and delivery-wait measurements overlap and cannot be added as an exact latency decomposition. Bulk write latency is per HTTP request; keyed POST reads are not writes.

## Structured logs

Producer, harness and replay have `logback-spring.xml` with `LogstashEncoder` and
`includeMdc=true`. Consumer threads get `correlationId` and `messageId` from
`CorrelationIdRecordInterceptor`; HTTP/replay and producer threads use
`MdcContext`. Example:

```json
{
  "@timestamp": "2026-10-31T10:22:33.152Z",
  "message": "OK tradeId=TRD-010000 productType=FX_OPTION messageId=MSG-000001",
  "logger_name": "com.capstone.harness.listener.TradeRawListener",
  "level": "INFO",
  "service": "dlq-harness",
  "correlationId": "CORR-10000",
  "messageId": "MSG-000001"
}
```

Kafka client loggers in those modules are set to `WARN`. The backend uses its existing Spring logging and key/value timing records containing message/trade/correlation IDs; it does not share that JSON encoder or provide a distributed trace server.

## Prometheus + Grafana (optional)

From the root, after setting `infra/.env` (including `GRAFANA_PASSWORD`):

```bash
docker compose -f infra/docker-compose.yml --profile observability up -d prometheus grafana
docker compose -f infra/docker-compose.yml --profile observability stop prometheus grafana
```

Prometheus scrapes `trade-producer:8090`, `backend:8080` and `replay-service:8085` every 15s on `capstone-net`; the optional harness is **not** a configured scrape target. Grafana at port 3001 provisions `Trade Pipeline (Phase 7)` with **16 panels** and datasource uid `prometheus`, URL `http://prometheus:9090`. Anonymous Viewer is enabled locally; administrator login uses `GRAFANA_PASSWORD`, not an assumed `admin/admin`.

Panels include service/request errors, listener time, backend persisted-outcome latency/throughput/totals, SLA buckets, fetch lag, DLQ index and replay outcomes. Published replay is not proven business success, listener errors are delivery attempts rather than distinct failed trades, and broker health is not implied by scrape `up`. The existing frontend System Monitoring also shows read-only application/Kafka activity via `/api/replay/monitoring`.


## Load test

```bash
python3 scripts/load-test.py --scenario VALID --count 500 --rate 50 --label valid
python3 scripts/load-test.py --scenario VALID --count 500 --rate 50 --label duplicate --passes 2
python3 scripts/load-test.py --scenario MALFORMED --count 20 --rate 20 --label malformed
python3 scripts/load-test.py --scenario SIMULATE_TIMEOUT --count 60 --rate 20 \
    --label timeout-retry --drain-timeout 90
# optional: replay the TRANSIENT DLQ entries and record outcomes
python3 scripts/load-test.py --scenario VALID --count 200 --rate 50 \
    --label valid-with-replay --replay-sample 5
```

These are **optional historical harness workloads**, not the full backend NFR test. Enable the `harness` profile to run them. Optional replay requires host `BACKEND_USERNAME` / `BACKEND_PASSWORD` for SYSTEM_ADMIN; the existing HTTP helper performs cookie/CSRF login. It does not bypass replay limits.

The script preflights `/actuator/health`, sends 3 throwaway records to prove the
consumer group is warm, calls `POST /api/harness/reset` (clears in-memory
idempotency and the run counters; Micrometer counters stay cumulative), snapshots
Prometheus and `/api/harness/stats`, triggers the producer REST call, waits for
the harness to drain (`parsed + parseFailures + duplicatesIgnored >= produced`),
then appends a row to [`phase-7-results.md`](phase-7-results.md). Use
`--no-warmup` / `--no-reset` to skip those steps. `make harness-reset` is the
same reset call for manual demos.

For current persisted-outcome testing, `python scripts/seed-loader.py --rate-test --rate 30 --fresh-run` paces the business pipeline and writes lag/measurement evidence. 

## Live verification (2026-10-31)

The following observations are historical. They describe the then-current harness scrape/dashboard configuration, not the current target list or sixteen-panel dashboard.

- `/actuator/health`, `/actuator/info`, `/actuator/metrics`,
  `/actuator/prometheus` respond on 8090, 8091, 8085.
- Producer counter: `trades_produced_total{application="trade-producer",
  scenario="VALID"}`; harness counters/timer:
  `trades_consumed_total`, `trades_retried_total`, `trades_deadletter_total`,
  `trades_duplicates_ignored_total`, `trade_e2e_latency_seconds_*`; replay:
  `replay_requests_total{outcome="PUBLISHED|NOT_REPLAYABLE"}`.
- JSON logs contain `service`, `correlationId`, `messageId`; replay adds
  `replayedBy`.
- `make up-obs`: Prometheus scrapes all 3 targets as `up`; Grafana provisions
  `Trade Pipeline (Phase 7)` with 6 panels and datasource uid `prometheus`.

## Demo reset

Keep existing topics, consumer offsets, CouchDB data and Docker volumes. Record a pre-run baseline and track new identities rather than purging prior DLQ records. `make clean` removes volumes and is not a safe shared-project rehearsal step.

Only the optional harness supports `POST /api/harness/reset` for its own process-local counters/idempotency. That is not a backend business reset. The normal seed loader preserves identities for duplicate tests; use `--fresh-run` explicitly for a new benchmark after resolving its record-count mismatch.


## Trade-offs and MVP limitations

- **30s in-flight window is an assumption.** `replay.in-flight-window-seconds`
  is tunable. It is not a verified universal completion deadline; a production
  deployment would derive it from measured p99 or replace it with a CouchDB-backed
  replay-status check.
- **Freshness tiebreak.** DLQ freshness uses the Kafka record timestamp
  (CreateTime from the DLQ producer); ties are broken by `(partition, offset)` so
  "latest" is deterministic even when two entries share a millisecond.
- **Persistence boundary.** Backend claims and business duplicate protection already use CouchDB with leases/fences/revision checks. Harness dedupe is process-local. Replay index rebuilds from retained events, but replay history/audit are lost on restart. Workflow audit persists separately, stamps `DEMO_ANALYST` and does not cover every automatic Kafka transition.
- **Consumer throughput is bounded by retries.** `DefaultErrorHandler` blocks the
  partition during the 1s/2s/4s backoff, so a large `SIMULATE_TIMEOUT` batch
  drains slowly. The 60-record row intentionally shows that head-of-line effect;
  use 9 records at 3/s for a pure retry-latency view.
- **Log volume.** JSON logs are larger than the old one-line pattern; Kafka
  loggers are at WARN and Prometheus scrapes only the app metrics.

## Report-ready wording

> In the historical parse-only harness test, a 500-record VALID run recorded 49.7
> producer messages/s (configured 50/s) with p50 10.4 ms and p95 16.4 ms delivery-to-parse latency,
> 0% DLQ, and 0% duplicates. Replaying the same 500 messageIds was 100% ignored
> by the idempotency gate. A 20-record MALFORMED run produced a 100% DLQ rate with
> `reason=PERMANENT`. A 60-record `SIMULATE_TIMEOUT` run produced 60
> retry-triggering failures and 0 DLQ records; its p95 of 21.0 s reflects
> sequential 1 s retry backoffs blocking a partition, not per-record handler
> overhead (at 3/s the same scenario measured p50 1.06 s / p95 2.70 s).
