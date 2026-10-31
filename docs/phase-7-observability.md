# Phase 7 — Observability

Phase 7 adds three things to every service: a Prometheus endpoint, Micrometer
business metrics, and structured JSON logs with MDC fields. Prometheus + Grafana
are optional (a visual layer over the same actuator data).

## Endpoints (all services)

| Service | Port | Health | Prometheus | Info |
|---|---:|---|---|---|
| trade-producer | 8090 | `/actuator/health` | `/actuator/prometheus` | `/actuator/info` |
| dlq-harness | 8091 | `/actuator/health` | `/actuator/prometheus` | `/actuator/info` |
| replay-service | 8085 | `/actuator/health` | `/actuator/prometheus` | `/actuator/info` |

All are exposed via `management.endpoints.web.exposure.include`. The shared
registry adds `application="<spring.application.name>"` to every series.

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

## Structured logs

Each service has `logback-spring.xml` with `LogstashEncoder` and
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

Kafka client loggers are set to `WARN` to keep the JSON stream readable.

## Prometheus + Grafana (optional)

```bash
make up-obs     # full stack + Prometheus :9090 + Grafana :3001 (admin/admin)
make obs-down   # stop only Prometheus/Grafana
```

Prometheus and Grafana are now the `observability` profile in the main
`infra/docker-compose.yml`. Prometheus scrapes `trade-producer:8090`,
`dlq-harness:8091`, and `replay-service:8085` over `capstone-net` every 15s.
Grafana auto-provisions the `Trade Pipeline (Phase 7)` dashboard (produced/
consumed rates, DLQ reasons, retries/duplicates, p50/p95, replay outcomes).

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

The script preflights `/actuator/health`, sends 3 throwaway records to prove the
consumer group is warm, calls `POST /api/harness/reset` (clears in-memory
idempotency and the run counters; Micrometer counters stay cumulative), snapshots
Prometheus and `/api/harness/stats`, triggers the producer REST call, waits for
the harness to drain (`parsed + parseFailures + duplicatesIgnored >= produced`),
then appends a row to [`phase-7-results.md`](phase-7-results.md). Use
`--no-warmup` / `--no-reset` to skip those steps. `make harness-reset` is the
same reset call for manual demos.

## Live verification (2026-10-31)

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

Earlier demo runs left records in `deadletter.trade` (the current state has been
purged). If the DLQ is not empty before a demo, run:

```bash
make clean && make up
```

`make clean` removes the Kafka volume; `make up` recreates the broker and
topics. Then restart the harness and replay service so their in-memory state is
empty too.

## Trade-offs and MVP limitations

- **30s in-flight window is an assumption.** `replay.in-flight-window-seconds`
  is tunable. 30s is chosen to exceed local p99 end-to-end latency; a production
  deployment would derive it from measured p99 or replace it with a CouchDB-backed
  replay-status check.
- **Freshness tiebreak.** DLQ freshness uses the Kafka record timestamp
  (CreateTime from the DLQ producer); ties are broken by `(partition, offset)` so
  "latest" is deterministic even when two entries share a millisecond.
- **In-memory state.** Idempotency, the DLQ index, and replay audit are
  in-memory v1. M5's CouchDB replaces the audit/idempotency stores.
- **Consumer throughput is bounded by retries.** `DefaultErrorHandler` blocks the
  partition during the 1s/2s/4s backoff, so a large `SIMULATE_TIMEOUT` batch
  drains slowly. The 60-record row intentionally shows that head-of-line effect;
  use 9 records at 3/s for a pure retry-latency view.
- **Log volume.** JSON logs are larger than the old one-line pattern; Kafka
  loggers are at WARN and Prometheus scrapes only the app metrics.

## Report-ready wording

> Under the local Docker Desktop stack, a 500-trade VALID run sustained 49.7
> trades/s (configured 50/s) with p50 10.4 ms and p95 16.4 ms end-to-end latency,
> 0% DLQ, and 0% duplicates. Replaying the same 500 messageIds was 100% ignored
> by the idempotency gate. A 20-record MALFORMED run produced a 100% DLQ rate with
> `reason=PERMANENT`. A 60-record `SIMULATE_TIMEOUT` run produced 60
> retry-triggering failures and 0 DLQ records; its p95 of 21.0 s reflects
> sequential 1 s retry backoffs blocking a partition, not per-record handler
> overhead (at 3/s the same scenario measured p50 1.06 s / p95 2.70 s).
